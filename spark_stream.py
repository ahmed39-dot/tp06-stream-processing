
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)

# 1. Create Spark Session

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("CampusRealTimeAnalytics")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.sql.session.timeZone", "UTC")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark Session created successfully!")

# 2. Define JSON Schema
schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

# 3. Read events from Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Convert Kafka value to JSON
json_events = raw.selectExpr(
    "CAST(value AS STRING) AS json"
)

# 5. Parse JSON and convert eventTime
parsed = (
    json_events
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
    .filter(col("event_ts").isNotNull())
)

# 6. Filter check-in events
checkins = parsed.filter(
    col("eventType") == "check-in"
)

# 7. Apply 2-minute watermark and 2-minute tumbling window
counts = (
    checkins
    .withWatermark("event_ts", "2 minutes")
    .groupBy(
        window(col("event_ts"), "2 minutes"),
        col("department")
    )
    .count()
)

# 8. Start streaming query
query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/watermark-2min")
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark Streaming started successfully!")

query.awaitTermination()
