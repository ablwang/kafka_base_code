"""Apply Kafka snapshot and CDC events to the destination employees table."""

import json
import os
import time
from datetime import date

import psycopg
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata
from event_contract import validate_event_structure


DESTINATION_DSN = os.getenv("DESTINATION_DSN", "postgresql://postgres:postgres@localhost:5433/postgres") # connection to destination postgres
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = "bf_employee_cdc" # reading kafka topic
DLQ_TOPIC = "bf_employee_cdc_dlq" # setting DLQ topic
CONSUMER_GROUP = "employee-destination-sync" # setting a consumer group


def apply_event(connection: psycopg.Connection, event: dict) -> None:
    """ execute destination SQL based on event actions"""
    action = (event.get("action") or "").upper() # get actions
    emp_id = event.get("emp_id") 
    if emp_id is None:
        raise ValueError("CDC event is missing emp_id")

    employee_values = (
        event.get("first_name"),
        event.get("last_name"),
        event.get("dob"),
        event.get("city"),
        event.get("salary"),
    ) # a tuple, if empty return none, avoid key error

    if action == "DELETE": # deleting target employee
        connection.execute("DELETE FROM employees WHERE emp_id = %s", (emp_id,))
    elif action == "INSERT": # insert employee
        connection.execute(
            """INSERT INTO employees (emp_id, first_name, last_name, dob, city, salary)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (emp_id) DO NOTHING""", # if conflict, we do not double insert
            (emp_id, *employee_values),
        )
    elif action == "UPDATE": # update for current employee, if we cannot find the emp, update 0 rows
        connection.execute(
            """UPDATE employees SET
                   first_name = %s,
                   last_name = %s, dob = %s, city = %s, salary = %s
               WHERE emp_id = %s""",
            (*employee_values, emp_id),
        )
    elif action == "UPSERT": # used for snapshot, if does not exist we insert, if we do have then cover
        connection.execute(
            """INSERT INTO employees (emp_id, first_name, last_name, dob, city, salary)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (emp_id) DO UPDATE SET
                   first_name = EXCLUDED.first_name,
                   last_name = EXCLUDED.last_name,
                   dob = EXCLUDED.dob,
                   city = EXCLUDED.city,
                   salary = EXCLUDED.salary""",
            (emp_id, *employee_values),
        )
    else:
        raise ValueError(f"Unsupported CDC action: {action}")


def commit_message_offset(consumer: KafkaConsumer, message) -> None:
    """Commit only this processed message's partition position (next offset)."""
    topic_partition = next(
        tp for tp in consumer.assignment()
        if tp.topic == message.topic and tp.partition == message.partition
    )
    consumer.commit({topic_partition: OffsetAndMetadata(message.offset + 1, "")})


def validate_event(event: object) -> dict: #separate validation for custom validations
    """Apply consumer-side business rules after checking the shared structure."""
    event = validate_event_structure(event) # check on the structure before we load it into dest db
    emp_id = event["emp_id"]
    if emp_id < 0:
        raise ValueError("emp_id must not be negative")

    # A delete should remove the destination row even if the old values no
    # longer meet today's business rules.
    if event["action"].upper() == "DELETE":
        return event
    
    #custom rules
    dob = date.fromisoformat(str(event["dob"]))
    if dob.year >= 2007:
        raise ValueError("employee dob must be before 2007")
    if event["salary"] <= 10000:
        raise ValueError("salary must be greater than 10000")
    return event


def main() -> None:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        # setting offset
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest", # when current group does not have saved offset, read from the earliest
        enable_auto_commit=False, # no auto commit
        value_deserializer=lambda value: value, # keep the original bytes. if not, bad json can raise error before event loop, consumer cannot pack it into DLQ
    ) # create a consumer to subscribe topic
    dlq_producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS) # create a kafka producer inside of consumer for DLQ
    try:
        with psycopg.connect(DESTINATION_DSN) as connection: # connect to destination DB
            print(f"Consuming {KAFKA_TOPIC}; syncing destination employees")
            while True: # forever loop for consumer messages
                records = consumer.poll(timeout_ms=1000, max_records=1) # pull messages and max of 1 message
                for partition, messages in records.items():
                    for message in messages:
                        try:
                            event = validate_event(json.loads(message.value.decode("utf-8"))) # valid event format; decoding and use validate_event to check validation
                        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error: # if not valid, goes through dlq
                            dlq_record = {
                                "source_topic": message.topic,
                                "source_partition": message.partition,
                                "source_offset": message.offset,
                                "error": str(error), # why not valid
                                "raw_value": message.value.decode("utf-8", errors="replace"), # original message
                            }
                            # Advance the source offset only after DLQ acknowledges the record.
                            dlq_producer.send(
                                DLQ_TOPIC,
                                key=f"{message.topic}:{message.partition}:{message.offset}".encode("utf-8"),
                                value=json.dumps(dlq_record).encode("utf-8"),
                            ).get(timeout=30) # send to dlq as json
                            commit_message_offset(consumer, message) # commit only this original message's partition offset
                            print(f"Sent poison message to {DLQ_TOPIC}: {error}")
                            continue
                        # wait for DLQ to successfully write into Kafka
                        try:
                            with connection.transaction():
                                apply_event(connection, event) # writing it into destination
                            # Database commits before the Kafka offset.
                            commit_message_offset(consumer, message)
                            print(f"Applied {event['action']} emp_id={event['emp_id']}")
                        except Exception as error:
                            # Treat DB/network errors as retryable; do not commit the offset.
                            print(f"Retryable database/apply error; will retry message: {error}")
                            consumer.seek(partition, message.offset) # seek() will step back to the failed message in partition, wait
                            time.sleep(1)
    except KeyboardInterrupt:
        print("Consumer stopped")
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    main()
