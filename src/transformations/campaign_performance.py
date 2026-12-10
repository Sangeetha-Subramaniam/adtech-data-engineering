import os
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds
from pyspark.sql.functions import when, round as spark_round

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    countDistinct,
    sum as spark_sum,
)


spark = (
    SparkSession.builder
    .appName("AdTech-Campaign-Performance")
    .master("local[*]")
    .getOrCreate()
)


def read_silver_parquet(folder_path):
    dataset = ds.dataset(
        folder_path,
        format="parquet",
        partitioning="hive"
    )
    pandas_df = dataset.to_table().to_pandas()
    return spark.createDataFrame(pandas_df)


# Read Silver datasets
impressions_df = read_silver_parquet("data/silver/impressions")
clicks_df = read_silver_parquet("data/silver/clicks")
conversions_df = read_silver_parquet("data/silver/conversions")
campaigns_df = read_silver_parquet("data/silver/campaigns")


# Select required columns and rename duplicate columns
impressions = impressions_df.select(
    "impression_id",
    "campaign_id",
    col("event_timestamp").alias("impression_timestamp"),
    col("event_date").alias("impression_date")
)

clicks = clicks_df.select(
    "click_id",
    "impression_id",
    col("event_timestamp").alias("click_timestamp"),
    col("event_date").alias("click_date")
)

conversions = conversions_df.select(
    "conversion_id",
    "click_id",
    col("conversion_timestamp"),
    col("event_date").alias("conversion_date"),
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

print("\nClean Joined Data:")
joined_df.show(5, truncate=False)


# Campaign-level aggregation
campaign_metrics_df = (
    joined_df
    .groupBy("campaign_id")
    .agg(
        countDistinct("impression_id").alias("total_impressions"),
        countDistinct("click_id").alias("total_clicks"),
        countDistinct("conversion_id").alias("total_conversions"),
        spark_sum("revenue").alias("total_revenue")
    )
)


# Add campaign details
campaign_performance_df = campaigns_df.join(
    campaign_metrics_df,
    on="campaign_id",
    how="left"
)


# Replace missing metrics with zero
campaign_performance_df = campaign_performance_df.fillna(
    0,
    subset=[
        "total_impressions",
        "total_clicks",
        "total_conversions",
        "total_revenue"
    ]
)

campaign_performance_df = (
    campaign_performance_df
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

print("\nCampaign Performance:")
campaign_performance_df.orderBy("campaign_id").show(
    20,
    truncate=False
)

print(
    "\nTotal Campaign Records:",
    campaign_performance_df.count()
)

# Write Campaign Performance to Gold Layer

gold_output_path = "data/gold/campaign_performance"

# Create output directory if it doesn't exist
os.makedirs(gold_output_path, exist_ok=True)

# Convert Spark DataFrame to Pandas DataFrame
campaign_pandas_df = campaign_performance_df.toPandas()

# Convert Pandas DataFrame to PyArrow Table
campaign_arrow_table = pa.Table.from_pandas(
    campaign_pandas_df,
    preserve_index=False
)

# Write Parquet file
pq.write_table(
    campaign_arrow_table,
    os.path.join(gold_output_path, "data.parquet")
)

print("\nCampaign Performance successfully written to Gold layer!")
print("Output path:", gold_output_path)


spark.stop()
