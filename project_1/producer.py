"""Early Producer steps: read GCS employee CSVs and summarize salaries."""

import csv
from datetime import datetime
import io
import json
import math
from pathlib import Path
import time

from kafka import KafkaProducer
from google.cloud import storage


BUCKET_NAME = "kafka-course-demo-olivia"
GCS_PREFIX = "wang_yuer/input/"
KAFKA_TOPIC = "employee_records"
KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"
ALLOWED_DEPARTMENTS = {"ECC", "CIT", "EMS"}
MIN_HIRE_YEAR = 2010
POLL_INTERVAL_SECONDS = 5
STATE_FILE = Path(__file__).with_name("processed_files.json")


def list_input_csv_files() -> list[str]: # check the file names in the GCS
    """Return the GCS object names of CSV files in our input folder."""
    client = storage.Client()
    blobs = client.list_blobs(BUCKET_NAME, prefix=GCS_PREFIX)

    csv_object_names = [
        blob.name
        for blob in blobs
        if blob.name.lower().endswith(".csv")
    ]
    return csv_object_names


def summarize_department_salaries(object_name: str) -> dict[str, float]: # testing function, not used in the final version
    """Read a CSV from GCS and total employee salaries by department."""
    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(object_name)

    csv_text = blob.download_as_text(encoding="utf-8-sig")
    reader = csv.DictReader(io.StringIO(csv_text))
    department_totals: dict[str, float] = {}
    for row in reader:
        department = row["Department"].strip()
        salary = float(row["Salary"])
        department_totals[department] = department_totals.get(department, 0.0) + salary

    return department_totals


def transform_employee_row(row: dict[str, str]) -> dict[str, str | int] | None:
    """Filter one employee row and floor its salary; return None if invalid/out of scope."""
    if row.get("Department", "").strip() not in ALLOWED_DEPARTMENTS: #only capture the employee in that selected departments
        return None

    try:
        hire_date = datetime.strptime(row["Initial Hire Date"].strip(), "%d-%b-%Y")
        salary = float(row["Salary"]) # round salary down to a whole number
        if not math.isfinite(salary): # skip rows with invalid salaries
            return None
    except (KeyError, ValueError):
        return None

    if hire_date.year < MIN_HIRE_YEAR: # skips employees hired before 2010
        return None

    transformed = dict(row)
    transformed["Salary"] = math.floor(salary)
    return transformed


def send_csv_employee_records(object_name: str) -> int:
    """Send each qualifying transformed employee row from one GCS CSV to Kafka."""
    client = storage.Client()
    blob = client.bucket(BUCKET_NAME).blob(object_name)
    csv_text = blob.download_as_text(encoding="utf-8-sig") # download CSV as text
    reader = csv.DictReader(io.StringIO(csv_text)) # decoding by the header of the csv, and turning every row into a json, eg){"Department": "ECC", "Salary": "50000.50"}
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, # linking localhost:29092's kafka broker
        value_serializer=lambda record: json.dumps(record).encode("utf-8"), # turning csv to json so kafka can process
    )
    delivery_futures = []
    try:
        # CSV row 1 is the header, so the first employee record is on row 2.
        for csv_line_number, row in enumerate(reader, start=2):
            transformed_row = transform_employee_row(row) # calling tranformation logic
            if transformed_row is None:
                continue
            transformed_row["record_id"] = f"{object_name}:{csv_line_number}"
            delivery_futures.append(producer.send(KAFKA_TOPIC, value=transformed_row)) # using send() to send our message to a buffer zone and return a Future

        # Wait for each broker acknowledgment before declaring the file successful.
        for future in delivery_futures:
            future.get(timeout=30)
        print(f"Sent {len(delivery_futures)} employee records from {object_name} to {KAFKA_TOPIC}")
    finally:
        producer.close() # no matter successed or not, close producer to releaze network conn and internal memory
    return len(delivery_futures) # return the valid number of record, if it has been filtered then not count


def load_processed_files() -> set[str]:
    """Load names of GCS files that completed successfully in an earlier run."""
    if not STATE_FILE.exists():
        return set()
    return set(json.loads(STATE_FILE.read_text(encoding="utf-8")))


def save_processed_files(processed_files: set[str]) -> None: # use to record which file have been processed. output processed_files.json
    """Persist successful file names so restarts do not resend them."""
    STATE_FILE.write_text(json.dumps(sorted(processed_files), indent=2), encoding="utf-8")


def poll_gcs_forever() -> None:
    """Poll GCS repeatedly; retry files unless all Kafka sends are acknowledged."""
    processed_files = load_processed_files()
    print(f"Polling gs://{BUCKET_NAME}/{GCS_PREFIX} every {POLL_INTERVAL_SECONDS} seconds")

    while True: # forever loop
        try:
            for object_name in list_input_csv_files(): # search for the objects in GCS
                if object_name in processed_files: # skip already processed files
                    continue
                try: # wait untill all has sent to Future, we add the files as processed
                    count = send_csv_employee_records(object_name)
                    processed_files.add(object_name)
                    save_processed_files(processed_files)
                    print(f"Marked {object_name} complete ({count} records sent)")
                except Exception as error:
                    print(f"Processing failed for {object_name}; will retry: {error}") # if not written fully, it will process in the next time
        except Exception as error:
            print(f"GCS polling failed; will retry: {error}")

        time.sleep(POLL_INTERVAL_SECONDS) #setted at the top = 5 sec


if __name__ == "__main__":
    try:
        poll_gcs_forever()
    except KeyboardInterrupt:
        print("Producer stopped.")
