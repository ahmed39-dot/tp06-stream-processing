import sys
print("Python:", sys.version, flush=True)

from pyspark.sql import SparkSession

print("Starting Spark...", flush=True)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("SparkTest")
    .getOrCreate()
)

print("Spark version:", spark.version, flush=True)

spark.range(5).show()

spark.stop()
print("Spark test completed!", flush=True)
