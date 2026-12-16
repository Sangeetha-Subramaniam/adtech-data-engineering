
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    countDistinct,
    sum as spark_sum,
    when,
    round as spark_round
)


spark = (
    SparkSession.builder
    .appName("AdTech-Advertiser-Performance")
    .master("local[*]")
    .getOrCreate()
)


def read_silver_parquet(folder_path):
    return spark.read.parquet(folder_path)

advertisers_df = read_silver_parquet("data/silver/advertisers")
campaigns_df = read_silver_parquet("data/silver/campaigns")
impressions_df = read_silver_parquet("data/silver/impressions")
clicks_df = read_silver_parquet("data/silver/clicks")
conversions_df = read_silver_parquet("data/silver/conversions")

# Join campaigns with advertisers
campaign_advertiser_df = campaigns_df.join(
    advertisers_df,
    on="advertiser_id",
    how="inner"
)

impressions = impressions_df.select(
    "impression_id",
    "campaign_id"
)

clicks = clicks_df.select(
    "click_id",
    "impression_id"
)

conversions = conversions_df.select(
    "conversion_id",
    "click_id",
    "revenue"
)

impression_clicks_df = impressions.join(
    clicks,
    on="impression_id",
    how="left"
)

joined_df = impression_clicks_df.join(
    conversions,
    on="click_id",
    how="left"
)

print("Joined records:", joined_df.count())

advertiser_events_df = joined_df.join(
    campaign_advertiser_df,
    on="campaign_id",
    how="inner"
)

print("Advertiser Events Sample:")
advertiser_events_df.select(
    "advertiser_id",
    "advertiser_name",
    "campaign_id",
    "impression_id",
    "click_id",
    "conversion_id",
    "revenue"
).show(10, truncate=False)

print(
    "Advertiser Events Count:",
    advertiser_events_df.count()
)

advertiser_metrics_df = (
    advertiser_events_df
    .groupBy(
        "advertiser_id",
        "advertiser_name"
    )
    .agg(
        countDistinct("campaign_id").alias("total_campaigns"),
        countDistinct("impression_id").alias("total_impressions"),
        countDistinct("click_id").alias("total_clicks"),
        countDistinct("conversion_id").alias("total_conversions"),
        spark_sum("revenue").alias("total_revenue")
    )
)

advertiser_metrics_df = (
    advertiser_metrics_df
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
)

advertiser_metrics_df.show(truncate=False)

print(
    "Total Advertiser Records:",
    advertiser_metrics_df.count()
)

# Write Advertiser Performance to Gold Layer

gold_output_path = "data/gold/advertiser_performance"

os.makedirs(gold_output_path, exist_ok=True)

# Write Advertiser Performance to Gold Layer

gold_output_path = "data/gold/advertiser_performance"

advertiser_metrics_df.write \
    .mode("overwrite") \
    .parquet(gold_output_path)

print("\nAdvertiser Performance successfully written to Gold layer!")
print("Output path:", gold_output_path)

# Revenue Validation

print("\n========== REVENUE VALIDATION ==========")

# Original conversions revenue
source_revenue = conversions_df.agg(
    spark_sum("revenue").alias("total")
).first()["total"]

# Revenue after all joins
joined_revenue = advertiser_events_df.agg(
    spark_sum("revenue").alias("total")
).first()["total"]

# Conversion record counts
source_conversion_count = conversions_df.count()

joined_conversion_count = (
    advertiser_events_df
    .filter(col("conversion_id").isNotNull())
    .select("conversion_id")
    .distinct()
    .count()
)

print("Source Conversion Records:", source_conversion_count)
print("Joined Distinct Conversions:", joined_conversion_count)

print("Source Revenue:", source_revenue)
print("Joined Revenue:", joined_revenue)

if source_revenue == joined_revenue:
    print("Revenue Validation: PASSED")
else:
    print("Revenue Validation: FAILED - Revenue mismatch!")


spark.stop()