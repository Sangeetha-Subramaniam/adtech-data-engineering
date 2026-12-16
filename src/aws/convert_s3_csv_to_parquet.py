
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import DecimalType

BUCKET_NAME = "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"

spark = (
    SparkSession.builder
    .appName("AdTech-Silver-Layer-Transformation")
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

spark.sparkContext.setLogLevel("WARN")

files = [
    "advertisers",
    "campaigns",
    "clicks",
    "conversions",
    "impressions"
]

timestamp_format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"

for file in files:

    print(f"\n{'=' * 50}")
    print(f"Processing dataset: {file}")
    print(f"{'=' * 50}")

    input_path = f"s3a://{BUCKET_NAME}/raw/{file}.csv"
    output_path = f"s3a://{BUCKET_NAME}/silver/{file}"

    # Read Bronze CSV data
    source_df = (
        spark.read
        .option("header", True)
        .csv(input_path)
    )

    source_count = source_df.count()

    print(f"Source records: {source_count}")

    # Apply datatype conversions
    df = source_df

    if file == "campaigns":

        df = df.withColumn(
            "budget",
            col("budget").cast(DecimalType(18, 2))
        )

    elif file == "conversions":

        df = df.withColumn(
            "revenue",
            col("revenue").cast(DecimalType(18, 2))
        )

        df = df.withColumn(
            "conversion_timestamp",
            to_timestamp(
                col("conversion_timestamp"),
                timestamp_format
            )
        )

    elif file == "clicks":

        df = df.withColumn(
            "event_timestamp",
            to_timestamp(
                col("event_timestamp"),
                timestamp_format
            )
        )

    elif file == "impressions":

        df = df.withColumn(
            "event_timestamp",
            to_timestamp(
                col("event_timestamp"),
                timestamp_format
            )
        )


    # Validate datatype conversions
    invalid_condition = None

    if file == "campaigns":
        invalid_condition = (
            col("budget").isNull() &
            source_df["budget"].isNotNull()
        )

    elif file == "conversions":
        invalid_condition = (
            (
                col("revenue").isNull() &
                source_df["revenue"].isNotNull()
            ) |
            (
                col("conversion_timestamp").isNull() &
                source_df["conversion_timestamp"].isNotNull()
            )
        )

    elif file in ["clicks", "impressions"]:
        invalid_condition = (
            col("event_timestamp").isNull() &
            source_df["event_timestamp"].isNotNull()
        )

    if invalid_condition is not None:
        invalid_count = df.filter(invalid_condition).count()
    else:
        invalid_count = 0

    print(f"Invalid conversion records: {invalid_count}")

    if invalid_count > 0:
        raise ValueError(
            f"{file}: {invalid_count} datatype conversion failures. "
            "Silver write stopped."
        )
    # print(f"Invalid records: {invalid_count}")

    # Display resulting schema
    print(f"\nSilver schema for {file}:")
    df.printSchema()

    # Display sample records
    df.show(5, truncate=False)

    transformed_count = df.count()

    if source_count != transformed_count:
        raise ValueError(
            f"{file}: Record count mismatch! "
            f"Source={source_count}, Silver={transformed_count}"
        )

    print(f"Record count validation passed: {transformed_count}")

    # Write transformed data to Silver
    df.write.mode("overwrite").parquet(output_path)

    print(f"Silver output written: {output_path}")

    print(f"Source records: {source_count}")
    print(f"Invalid records: {invalid_count}")

spark.stop()

print("\nSilver layer transformation completed!")
