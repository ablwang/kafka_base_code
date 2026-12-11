"""FastAPI endpoint for uploading employee CSV files to Google Cloud Storage."""

import os

from fastapi import FastAPI, File, HTTPException, UploadFile
from google.cloud import storage


BUCKET_NAME = "kafka-course-demo-olivia"
GCS_PREFIX = "wang_yuer/input/"

app = FastAPI()


@app.post("/upload")
async def upload_csv(file: UploadFile = File(...)) -> dict[str, str]:
    """Save one uploaded CSV under this student's GCS input prefix."""
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Please upload a CSV file.")

    object_name = f"{GCS_PREFIX}{os.path.basename(file.filename)}"
    try:
        client = storage.Client()
        bucket = client.bucket(BUCKET_NAME)
        blob = bucket.blob(object_name)
        blob.upload_from_file(file.file, content_type="text/csv") # writing file into GCS
    except Exception as error:
        raise HTTPException(status_code=500, detail=f"GCS upload failed: {error}") from error
    finally:
        await file.close()

    return {"message": "Upload successful", "gcs_path": f"gs://{BUCKET_NAME}/{object_name}"}
