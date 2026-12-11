"""Publish a source snapshot, then stream PostgreSQL CDC rows to Kafka."""

import json
import os
from pathlib import Path
import time

import psycopg
from kafka import KafkaProducer
from event_contract import SCHEMA_VERSION, validate_event_structure


SOURCE_DSN = os.getenv("SOURCE_DSN", "postgresql://postgres:postgres@localhost:5432/postgres") # connecting to source postgres
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = "bf_employee_cdc" # task writing into topic bf_employee_cdc
DLQ_TOPIC = "bf_employee_cdc_dlq"
POLL_SECONDS = 0.25 # check cdc table every 0.25 sec
STATE_PATH = Path(__file__).with_name("producer_state.json") #record offset file in json


def load_state() -> dict:
    """read producer last process, if no producer_state.json file, return "snapshot_done": False, "last_event_id": 0"""
    if STATE_PATH.exists():
        return json.loads(STATE_PATH.read_text(encoding="utf-8"))
    return {"snapshot_done": False, "last_event_id": 0} # snapshot records source DB's employees table; last_event_id records producer has successfully to which source CDC


def save_state(state: dict) -> None:
    """write producer state into local file, write temp file first then output producer_state.json"""
    temp_path = STATE_PATH.with_suffix(".tmp")
    temp_path.write_text(json.dumps(state), encoding="utf-8")
    temp_path.replace(STATE_PATH)


def make_producer() -> KafkaProducer:
    """Create kafka producer"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: str(key).encode("utf-8"), # changing employee id to kafka bytes
        value_serializer=lambda value: json.dumps(value, default=str).encode("utf-8"), # making dict to json, then UTF-8 bytes
        acks="all", # request broker check message has written into ISR
        retries=10,
    )


def send_invalid_event_to_dlq(
    producer: KafkaProducer, event: dict, error: ValueError, source_stage: str
) -> None:
    """Quarantine a structurally invalid event; return only after broker ack."""
    event_id = event.get("event_id", "unknown")
    dlq_record = {
        "source_topic": KAFKA_TOPIC,
        "source_partition": None,
        "source_offset": None,
        "source_stage": source_stage,
        "source_event_id": event_id,
        "error": str(error),
        "raw_value": json.dumps(event, default=str),
    }
    producer.send(
        DLQ_TOPIC,
        key=f"producer:{source_stage}:{event_id}",
        value=dlq_record,
    ).get(timeout=30)
    print(f"Sent structurally invalid {source_stage} event {event_id} to {DLQ_TOPIC}: {error}")


def publish_snapshot(connection: psycopg.Connection, producer: KafkaProducer, state: dict) -> None:
    """Publish a repeatable-read snapshot before beginning CDC polling."""
    with connection.transaction():
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY") # a repeatable read and read only for the current task, output the snapshot, the view will not change even we did any changes to the table in between
        watermark = connection.execute("SELECT COALESCE(MAX(event_id), 0) FROM emp_cdc").fetchone()[0] # get the max event-id form CDC table and only output the first column&row
        rows = connection.execute(
            "SELECT emp_id, first_name, last_name, dob, city, salary FROM employees ORDER BY emp_id" # find all the info from employees
        ).fetchall() # read the current employee table
        for emp_id, first_name, last_name, dob, city, salary in rows: # every employee has been putted into a python dict, so one snapshot
            event = {
                "schema_version": SCHEMA_VERSION, # check if the schema is what we have now in event_contract.py
                "event_id": f"snapshot:{emp_id}",
                "emp_id": emp_id,
                "first_name": first_name,
                "last_name": last_name,
                "dob": dob,
                "city": city,
                "salary": salary,
                "action": "UPSERT",
            } # upsert: if there is no such employee then insert, if already have, then update to the snapshot
            try:
                validate_event_structure(event) # check event shape/types before publishing
            except ValueError as error:
                send_invalid_event_to_dlq(producer, event, error, "snapshot")
                continue
            producer.send(KAFKA_TOPIC, key=emp_id, value=event).get(timeout=30) # using emp_id as key of the message, so same emp_id will be sent to same partition, keep the order of emp tasks
    producer.flush() # wait for the prducer buffer finished the work
    state["last_event_id"] = max(state["last_event_id"], watermark) # find the max of event_id as the watermark
    state["snapshot_done"] = True # save state as True for snapshot
    save_state(state)
    print(f"Snapshot published: {len(rows)} employees; CDC watermark={watermark}")


def publish_cdc_batch(connection: psycopg.Connection, producer: KafkaProducer, state: dict) -> int:
    """sending out the cdc of the tables"""
    rows = connection.execute(
        """SELECT event_id, emp_id, first_name, last_name, dob, city, salary, action
           FROM emp_cdc WHERE event_id > %s ORDER BY event_id LIMIT 500""", # only fetch the newest tasks
        (state["last_event_id"],), # %s for state["last_event_id"]
    ).fetchall()
    if not rows:
        return 0

    for event_id, emp_id, first_name, last_name, dob, city, salary, action in rows:
        event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": event_id,
            "emp_id": emp_id,
            "first_name": first_name,
            "last_name": last_name,
            "dob": dob,
            "city": city,
            "salary": salary,
            "action": action,
        } # every cdc record to json then send
        try:
            validate_event_structure(event) # check event shape/types before publishing
        except ValueError as error:
            # Advance only after the DLQ has durably accepted the invalid event.
            send_invalid_event_to_dlq(producer, event, error, "cdc")
            state["last_event_id"] = event_id
            save_state(state)
            continue
        producer.send(KAFKA_TOPIC, key=emp_id, value=event).get(timeout=30) # using emp_id to make sure that same emp_id is sent to the same partition
        state["last_event_id"] = event_id # update the last event id
        save_state(state)
    producer.flush()
    print(f"Published {len(rows)} CDC events; last event_id={state['last_event_id']}")
    return len(rows)


def main() -> None:
    state = load_state() # read the current state
    producer = make_producer() # create kafka producer
    try:
        with psycopg.connect(SOURCE_DSN, autocommit=True) as connection: # connect to the source db
            if not state["snapshot_done"]:
                publish_snapshot(connection, producer, state) # if snapshot_done is false, we call publish_snapshot()
            print(f"Polling emp_cdc from event_id {state['last_event_id']}")
            while True: # forever loop to scan and publish cdc batch
                try:
                    publish_cdc_batch(connection, producer, state)
                except Exception as error:
                    print(f"CDC poll/send failed; will retry: {error}")
                time.sleep(POLL_SECONDS) # wait 0.25 secs after every scan
    except KeyboardInterrupt:
        print("Producer stopped")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
