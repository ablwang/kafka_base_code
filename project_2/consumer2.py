"""Apply Kafka snapshot and CDC events to the destination employees table."""

import json
import os
import time
from datetime import date

import psycopg
from kafka import KafkaConsumer, KafkaProducer


DESTINATION_DSN = os.getenv("DESTINATION_DSN", "postgresql://postgres:postgres@localhost:5433/postgres")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = "bf_employee_cdc"
DLQ_TOPIC = "bf_employee_cdc_dlq" # setting DLQ topic
CONSUMER_GROUP = "employee-destination-sync"


def apply_event(connection: psycopg.Connection, event: dict) -> None:
    action = (event.get("action") or "").upper()
    emp_id = event.get("emp_id")
    if emp_id is None:
        raise ValueError("CDC event is missing emp_id")

    employee_values = (
        event.get("first_name"),
        event.get("last_name"),
        event.get("dob"),
        event.get("city"),
        event.get("salary"),
    )

    if action == "DELETE":
        connection.execute("DELETE FROM employees WHERE emp_id = %s", (emp_id,))
    elif action == "INSERT":
        connection.execute(
            """INSERT INTO employees (emp_id, first_name, last_name, dob, city, salary)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (emp_id) DO NOTHING""",
            (emp_id, *employee_values),
        )
    elif action == "UPDATE":
        connection.execute(
            """UPDATE employees SET
                   first_name = %s,
                   last_name = %s, dob = %s, city = %s, salary = %s
               WHERE emp_id = %s""",
            (*employee_values, emp_id),
        )
    elif action == "UPSERT":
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


def validate_event(event: object) -> dict:
    """Reject malformed CDC payloads as poison messages before database work."""
    if not isinstance(event, dict):
        raise ValueError("CDC payload must be a JSON object")
    if event.get("emp_id") is None:
        raise ValueError("CDC event is missing emp_id")
    try:
        emp_id = int(event["emp_id"])
    except (TypeError, ValueError) as error:
        raise ValueError("emp_id must be an integer") from error
    if emp_id < 0:
        raise ValueError("emp_id must not be negative")

    action = (event.get("action") or "").upper()
    if action not in {"INSERT", "UPDATE", "DELETE", "UPSERT"}:
        raise ValueError(f"Unsupported CDC action: {event.get('action')}")

    # DELETE events carry the deleted row's old values; validate them too.
    try:
        dob = date.fromisoformat(str(event["dob"]))
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("dob must be a valid ISO date") from error
    if dob.year <= 2007:
        raise ValueError("employee dob must be after 2007")

    try:
        salary = int(event["salary"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("salary must be an integer") from error
    if salary <= 10000:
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
        value_deserializer=lambda value: value,
    )
    dlq_producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        with psycopg.connect(DESTINATION_DSN) as connection:
            print(f"Consuming {KAFKA_TOPIC}; syncing destination employees")
            while True:
                records = consumer.poll(timeout_ms=1000, max_records=1)
                for partition, messages in records.items():
                    for message in messages:
                        try:
                            event = validate_event(json.loads(message.value.decode("utf-8"))) # valid event format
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
                            consumer.commit() # send offset from the original message
                            print(f"Sent poison message to {DLQ_TOPIC}: {error}")
                            continue

                        try:
                            with connection.transaction():
                                apply_event(connection, event)
                            # Database commits before the Kafka offset.
                            consumer.commit()
                            print(f"Applied {event['action']} emp_id={event['emp_id']}")
                        except Exception as error:
                            # Treat DB/network errors as retryable; do not commit the offset.
                            print(f"Retryable database/apply error; will retry message: {error}")
                            consumer.seek(partition, message.offset)
                            time.sleep(1)
    except KeyboardInterrupt:
        print("Consumer stopped")
    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    main()
