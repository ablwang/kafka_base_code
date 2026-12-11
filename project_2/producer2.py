"""Publish a source snapshot, then stream PostgreSQL CDC rows to Kafka."""

import json
import os
from pathlib import Path
import time

import psycopg
from kafka import KafkaProducer


SOURCE_DSN = os.getenv("SOURCE_DSN", "postgresql://postgres:postgres@localhost:5432/postgres")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = "bf_employee_cdc"
POLL_SECONDS = 0.25
STATE_PATH = Path(__file__).with_name("producer_state.json")


def load_state() -> dict:
    if STATE_PATH.exists():
        return json.loads(STATE_PATH.read_text(encoding="utf-8"))
    return {"snapshot_done": False, "last_event_id": 0}


def save_state(state: dict) -> None:
    temp_path = STATE_PATH.with_suffix(".tmp")
    temp_path.write_text(json.dumps(state), encoding="utf-8")
    temp_path.replace(STATE_PATH)


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, default=str).encode("utf-8"),
        acks="all",
        retries=10,
    )


def publish_snapshot(connection: psycopg.Connection, producer: KafkaProducer, state: dict) -> None:
    """Publish a repeatable-read snapshot before beginning CDC polling."""
    with connection.transaction():
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        watermark = connection.execute("SELECT COALESCE(MAX(event_id), 0) FROM emp_cdc").fetchone()[0]
        rows = connection.execute(
            "SELECT emp_id, first_name, last_name, dob, city, salary FROM employees ORDER BY emp_id"
        ).fetchall()
        for emp_id, first_name, last_name, dob, city, salary in rows:
            event = {
                "event_id": f"snapshot:{emp_id}",
                "emp_id": emp_id,
                "first_name": first_name,
                "last_name": last_name,
                "dob": dob,
                "city": city,
                "salary": salary,
                "action": "UPSERT",
            }
            producer.send(KAFKA_TOPIC, key=emp_id, value=event).get(timeout=30)
    producer.flush()
    state["last_event_id"] = max(state["last_event_id"], watermark)
    state["snapshot_done"] = True
    save_state(state)
    print(f"Snapshot published: {len(rows)} employees; CDC watermark={watermark}")


def publish_cdc_batch(connection: psycopg.Connection, producer: KafkaProducer, state: dict) -> int:
    rows = connection.execute(
        """SELECT event_id, emp_id, first_name, last_name, dob, city, salary, action
           FROM emp_cdc WHERE event_id > %s ORDER BY event_id LIMIT 500""",
        (state["last_event_id"],),
    ).fetchall()
    if not rows:
        return 0

    for event_id, emp_id, first_name, last_name, dob, city, salary, action in rows:
        event = {
            "event_id": event_id,
            "emp_id": emp_id,
            "first_name": first_name,
            "last_name": last_name,
            "dob": dob,
            "city": city,
            "salary": salary,
            "action": action,
        }
        producer.send(KAFKA_TOPIC, key=emp_id, value=event).get(timeout=30)
        state["last_event_id"] = event_id
        save_state(state)
    producer.flush()
    print(f"Published {len(rows)} CDC events; last event_id={state['last_event_id']}")
    return len(rows)


def main() -> None:
    state = load_state()
    producer = make_producer()
    try:
        with psycopg.connect(SOURCE_DSN, autocommit=True) as connection:
            if not state["snapshot_done"]:
                publish_snapshot(connection, producer, state)
            print(f"Polling emp_cdc from event_id {state['last_event_id']}")
            while True:
                try:
                    publish_cdc_batch(connection, producer, state)
                except Exception as error:
                    print(f"CDC poll/send failed; will retry: {error}")
                time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("Producer stopped")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
