import boto3
from pathlib import Path

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOCAL_FILE = PROJECT_ROOT / "data" / "aws_upload" / "test.txt"

s3 = boto3.client("s3", region_name="ap-southeast-2")

s3.upload_file(
    str(LOCAL_FILE),
    BUCKET_NAME,
    "processed/test.txt"
)

print("File uploaded successfully!")
