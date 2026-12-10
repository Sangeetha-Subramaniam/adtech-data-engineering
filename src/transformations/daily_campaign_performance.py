import pyarrow.dataset as ds
import os
import pyarrow as pa
import pyarrow.parquet as pq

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
    .appName("AdTech-Daily-Campaign-Performance")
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

impressions_df = read_silver_parquet("data/silver/impressions")
clicks_df = read_silver_parquet("data/silver/clicks")
conversions_df = read_silver_parquet("data/silver/conversions")

# Select required columns from impressions
impressions = impressions_df.select(
    "impression_id",
    "campaign_id",
    col("event_date").alias("impression_date")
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

joined_df.show(5, truncate=False)

daily_metrics_df = (
    joined_df
    .groupBy("impression_date", "campaign_id")
    .agg(
        countDistinct("impression_id").alias("total_impressions"),
        countDistinct("click_id").alias("total_clicks"),
        countDistinct("conversion_id").alias("total_conversions"),
        spark_sum("revenue").alias("total_revenue")
    )
    .orderBy("impression_date", "campaign_id")
)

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
)

daily_metrics_df.show(20, truncate=False)

print("Daily Campaign Metrics:")
daily_metrics_df.show(20, truncate=False)

print("Total Daily Campaign Records:", daily_metrics_df.count())

# Write Daily Campaign Performance to Gold Layer

gold_output_path = "data/gold/daily_campaign_performance"

os.makedirs(gold_output_path, exist_ok=True)

# Convert Spark DataFrame to Pandas
daily_pandas_df = daily_metrics_df.toPandas()

# Convert Pandas DataFrame to PyArrow Table
daily_arrow_table = pa.Table.from_pandas(
    daily_pandas_df,
    preserve_index=False
)

# Write Parquet file
pq.write_table(
    daily_arrow_table,
    os.path.join(gold_output_path, "data.parquet")
)

print("\nDaily Campaign Performance successfully written to Gold layer!")
print("Output path:", gold_output_path)

spark.stop()