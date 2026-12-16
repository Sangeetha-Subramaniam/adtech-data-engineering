from pyspark.sql import SparkSession

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

spark = (
    SparkSession.builder
    .appName("AdTech-S3-Integration")
    .config(
        "spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.5.0"
    )
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.auth.ProfileAWSCredentialsProvider"
    )
    .config(
        "spark.hadoop.fs.s3a.endpoint.region",
        "ap-southeast-2"
    )
    .getOrCreate()
)

print("Spark Version:", spark.version)

df = spark.read.option("header", True).csv(
    f"s3a://{BUCKET_NAME}/raw/advertisers.csv"
)

files = [
    "advertisers.csv",
    "campaigns.csv",
    "clicks.csv",
    "conversions.csv",
    "impressions.csv"
]

for file in files:
    path = f"s3a://{BUCKET_NAME}/raw/{file}"

    df = spark.read.option("header", True).csv(path)

    print(f"\nFile: {file}")
    print("Records:", df.count())
    print("Columns:", df.columns)

spark.stop()
