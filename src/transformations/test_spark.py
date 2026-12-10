from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AdTechDataEngineering") \
    .master("local[*]") \
    .getOrCreate()

print("Spark Version:", spark.version)

spark.stop()