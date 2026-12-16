from pyspark.sql import SparkSession

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

spark = (
    SparkSession.builder
    .appName("AdTech-S3-Parquet-Validation")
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

files = ["advertisers", "campaigns", "clicks",
         "conversions", "impressions"]

for file in files:
    path = f"s3a://{BUCKET_NAME}/processed/{file}"

    df = spark.read.parquet(path)

    print(f"\n{file}: {df.count()} records")
    df.printSchema()

spark.stop()
