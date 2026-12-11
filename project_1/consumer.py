"""Load employee messages from Kafka into PostgreSQL."""

import json
import os
import time

import psycopg
from kafka import KafkaConsumer


KAFKA_TOPIC = "employee_records"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
CONSUMER_GROUP = "employee-postgres-loader"
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://postgres:postgres@localhost:5434/postgres"
)


def create_tables(connection: psycopg.Connection) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            """CREATE TABLE IF NOT EXISTS department_employee (
                id SERIAL PRIMARY KEY,
                department VARCHAR(50) NOT NULL,
                department_division VARCHAR(255),
                position_title VARCHAR(255),
                hire_date VARCHAR(50),
                salary NUMERIC(12, 2) NOT NULL,
                record_id TEXT UNIQUE NOT NULL
            )"""
        )
        cursor.execute(
            """CREATE TABLE IF NOT EXISTS department_employee_salary (
                department VARCHAR(50) PRIMARY KEY,
                total_salary NUMERIC(14, 2) NOT NULL
            )"""
        )
        cursor.execute(
            """CREATE TABLE IF NOT EXISTS processed_employee_messages (
                record_id TEXT PRIMARY KEY
            )"""
        )
    connection.commit()


def persist_employee(connection: psycopg.Connection, employee: dict) -> None:
    """Idempotently insert one employee and update the department total."""
    record_id = employee["record_id"]
    department = employee["Department"]
    salary = int(employee["Salary"])
    with connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO processed_employee_messages (record_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING record_id",
            (record_id,),
        )
        if cursor.fetchone() is None:
            return  # A retried Kafka message was already committed to Postgres.

        cursor.execute(
            """INSERT INTO department_employee
               (department, department_division, position_title, hire_date, salary, record_id)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            (
                department,
                employee.get("Department Division"),
                employee.get("Position Title"),
                employee.get("Initial Hire Date"),
                salary,
                record_id,
            ),
        )
        cursor.execute(
            """INSERT INTO department_employee_salary (department, total_salary)
               VALUES (%s, %s)
               ON CONFLICT (department) DO UPDATE
               SET total_salary = department_employee_salary.total_salary + EXCLUDED.total_salary""",
            (department, salary),
        )


def run_consumer() -> None:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    try:
        with psycopg.connect(DATABASE_URL) as connection:
            create_tables(connection)
            print(f"Consuming {KAFKA_TOPIC}; writing to PostgreSQL")
            for message in consumer:
                try:
                    with connection.transaction():
                        persist_employee(connection, message.value)
                    # Commit offset only after the database transaction succeeds.
                    consumer.commit()
                    print(f"Loaded {message.value['record_id']}")
                except Exception as error:
                    print(f"Message failed; offset not committed and will be retried: {error}")
                    time.sleep(2)
    finally:
        consumer.close()


if __name__ == "__main__":
    run_consumer()
