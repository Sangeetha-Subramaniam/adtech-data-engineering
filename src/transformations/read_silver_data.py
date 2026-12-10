
import os
import pyarrow.dataset as ds
import pandas as pd
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AdTech-Silver-Data-Processing")
    .master("local[*]")
    .getOrCreate()
)

def read_silver_parquet(folder_path):
    dataset = ds.dataset(folder_path, format="parquet", partitioning="hive")
    table = dataset.to_table()
    pandas_df = table.to_pandas()
    return spark.createDataFrame(pandas_df)


advertisers_df = read_silver_parquet("data/silver/advertisers")
campaigns_df = read_silver_parquet("data/silver/campaigns")
impressions_df = read_silver_parquet("data/silver/impressions")
clicks_df = read_silver_parquet("data/silver/clicks")
conversions_df = read_silver_parquet("data/silver/conversions")

print("Advertisers:", advertisers_df.count())
print("Campaigns:", campaigns_df.count())
print("Impressions:", impressions_df.count())
print("Clicks:", clicks_df.count())
print("Conversions:", conversions_df.count())

print("\nImpressions Sample:")
impressions_df.show(5, truncate=False)

print("\nClicks Sample:")
clicks_df.show(5, truncate=False)

print("\nConversions Sample:")
conversions_df.show(5, truncate=False)

spark.stop()
