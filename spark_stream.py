"""Kafka -> Spark Structured Streaming event-time aggregation for TP06."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import StructType, StructField, StringType

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "campus-events"
CHECKPOINT = "checkpoints/campus-events"
WINDOW_DURATION = "1 minute"
WATERMARK_DELAY = "30 seconds"
TRIGGER_INTERVAL = "5 seconds"

schema = StructType([
    StructField("studentId", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("timestamp", StringType(), True),
])

spark = (
    SparkSession.builder
    .appName("TP06-Campus-Checkins-Motaz-Ounissi")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("eventTime", to_timestamp(col("timestamp")))
    .filter(col("eventTime").isNotNull())
    .filter(col("eventType") == "check-in")
)

counts = (
    events.withWatermark("eventTime", WATERMARK_DELAY)
    .groupBy(window(col("eventTime"), WINDOW_DURATION), col("department"))
    .count()
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("department"),
        col("count").alias("check_ins"),
    )
)

query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

query.awaitTermination()
