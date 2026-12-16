import boto3

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

s3 = boto3.client("s3", region_name="ap-southeast-2")

response = s3.list_objects_v2(
    Bucket=BUCKET_NAME,
    Prefix="raw/"
)

print("Files available in S3:")

for obj in response.get("Contents", []):
    print(f"{obj['Key']} - {obj['Size']} bytes")
