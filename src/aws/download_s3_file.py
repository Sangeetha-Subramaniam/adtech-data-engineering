import boto3
from pathlib import Path

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

s3 = boto3.client("s3", region_name="ap-southeast-2")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DOWNLOAD_DIR = PROJECT_ROOT / "data" / "aws_download"

DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

s3.download_file(
    BUCKET_NAME,
    "raw/advertisers.csv",
    str(DOWNLOAD_DIR / "advertisers.csv")
)

print("File downloaded successfully!")
