import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
import pyarrow as pa
import pyarrow.parquet as pq

# Create Spark session
spark = (
    SparkSession.builder
    .appName("AdTechSparkToParquet")
    .master("local[*]")
    .getOrCreate()
)

# Read Bronze clicks CSV
clicks_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/bronze/clicks")
)

# Display record count
print("Bronze Clicks Count:", clicks_df.count())

# Convert Spark DataFrame to Pandas
pandas_df = clicks_df.toPandas()

# Convert Pandas DataFrame to PyArrow Table
arrow_table = pa.Table.from_pandas(pandas_df)

# Write Parquet file
pq.write_table(
    arrow_table,
    "data/silver/clicks.parquet"
)

print("Silver Parquet file written successfully!")

spark.stop()