"""Small first-step test: connect to a GCS bucket and list one prefix."""

import os
import sys

from google.cloud import storage
from google.api_core.exceptions import Forbidden, NotFound


# Change these two values only if your bucket or folder name changes.
BUCKET_NAME = os.getenv("BUCKET_NAME", "kafka-course-demo-olivia")
PREFIX = os.getenv("GCS_PREFIX", "wang_yuer/input/")


def main() -> None:
    try:
        client = storage.Client()
        bucket = client.bucket(BUCKET_NAME)

        if not bucket.exists():
            print(f"ERROR: Bucket not found: gs://{BUCKET_NAME}")
            sys.exit(1)

        print(f"Connected successfully to: gs://{BUCKET_NAME}")
        print(f"Listing files in: gs://{BUCKET_NAME}/{PREFIX}")

        blobs = list(client.list_blobs(BUCKET_NAME, prefix=PREFIX))
        if not blobs:
            print("No files found. This is OK if the input folder is empty.")
            return

        for blob in blobs:
            print(f"- {blob.name} ({blob.size} bytes)")

    except Forbidden:
        print("ERROR: You are authenticated, but do not have permission for this bucket.")
        print("Ask for Storage Object Viewer or Storage Object Admin on the bucket.")
        sys.exit(1)
    except Exception as error:
        print(f"ERROR: Could not connect to GCS: {error}")
        print("Run: gcloud auth application-default login")
        sys.exit(1)


if __name__ == "__main__":
    main()
