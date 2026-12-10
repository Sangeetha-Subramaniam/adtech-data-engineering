
import pyarrow.dataset as ds
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


spark = (
    SparkSession.builder
    .appName("AdTech-Event-Join")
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


# Join impressions with clicks
impression_clicks_df = impressions_df.join(
    clicks_df,
    on="impression_id",
    how="left"
)


# Join result with conversions
joined_df = impression_clicks_df.join(
    conversions_df,
    on="click_id",
    how="left"
)


print("Impressions count:", impressions_df.count())
print("Clicks count:", clicks_df.count())
print("Conversions count:", conversions_df.count())

print("Joined records:", joined_df.count())

print("\nJoined Data Sample:")
joined_df.show(10, truncate=False)

spark.stop()
