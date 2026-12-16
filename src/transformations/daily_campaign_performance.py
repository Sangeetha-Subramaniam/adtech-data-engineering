
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    countDistinct,
    sum as spark_sum,
    when,
    round as spark_round,
    to_date
)

BUCKET_NAME = (
    "adtech-data-lake-sangeetha-2026-786232561865-ap-southeast-2-an"
)

spark = (
    SparkSession.builder
    .appName("AdTech-Daily-Campaign-Performance")
    .master("local[*]")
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


def read_silver_parquet(dataset):
    path = f"s3a://{BUCKET_NAME}/silver/{dataset}"
    print(f"Reading Silver dataset: {path}")
    return spark.read.parquet(path)


# Read Silver datasets from S3
impressions_df = read_silver_parquet("impressions")
clicks_df = read_silver_parquet("clicks")
conversions_df = read_silver_parquet("conversions")


# Select required columns from impressions
impressions = impressions_df.select(
    "impression_id",
    "campaign_id",
    to_date(col("event_timestamp")).alias("impression_date")
)

# Select required columns from clicks
clicks = clicks_df.select(
    "click_id",
    "impression_id"
)

# Select required columns from conversions
conversions = conversions_df.select(
    "conversion_id",
    "click_id",
    "revenue"
)


# Join impressions with clicks
impression_clicks_df = impressions.join(
    clicks,
    on="impression_id",
    how="left"
)

# Join with conversions
joined_df = impression_clicks_df.join(
    conversions,
    on="click_id",
    how="left"
)

print("Joined records:", joined_df.count())


# Aggregate daily campaign performance
daily_metrics_df = (
    joined_df
    .groupBy("impression_date", "campaign_id")
    .agg(
        countDistinct("impression_id").alias("total_impressions"),
        countDistinct("click_id").alias("total_clicks"),
        countDistinct("conversion_id").alias("total_conversions"),
        spark_sum("revenue").alias("total_revenue")
    )
)


# Calculate CTR and conversion rate
daily_metrics_df = (
    daily_metrics_df
    .withColumn(
        "ctr",
        when(
            col("total_impressions") > 0,
            spark_round(
                col("total_clicks") / col("total_impressions") * 100,
                2
            )
        ).otherwise(0.0)
    )
    .withColumn(
        "conversion_rate",
        when(
            col("total_clicks") > 0,
            spark_round(
                col("total_conversions") / col("total_clicks") * 100,
                2
            )
        ).otherwise(0.0)
    )
    .orderBy("impression_date", "campaign_id")
)


print("\nDaily Campaign Metrics:")
daily_metrics_df.show(20, truncate=False)

total_records = daily_metrics_df.count()
print("Total Daily Campaign Records:", total_records)


# Write Gold layer locally
gold_output_path = "data/gold/daily_campaign_performance"

os.makedirs(gold_output_path, exist_ok=True)

daily_metrics_df.write \
    .mode("overwrite") \
    .parquet(gold_output_path)

print("\nDaily Campaign Performance successfully written to Gold!")
print("Output path:", gold_output_path)
print("Total records:", total_records)

spark.stop()
