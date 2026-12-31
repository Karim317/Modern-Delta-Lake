import os
import boto3
from botocore.exceptions import ClientError

BUCKET_NAME = "taxi-lakehouse"
LOCAL_FILE = "data/raw/yellow_tripdata_2025-01.parquet"
OBJECT_KEY = "raw/yellow_tripdata_2025-01.parquet"

client = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)

try:
    client.head_bucket(Bucket=BUCKET_NAME)
    print(f"Bucket verified: {BUCKET_NAME}")

    client.upload_file(
        LOCAL_FILE,
        BUCKET_NAME,
        OBJECT_KEY,
    )

    print("Upload successful!")
    print(f"Location: s3://{BUCKET_NAME}/{OBJECT_KEY}")

except ClientError as error:
    print("MinIO operation failed:", error)
    raise
