from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from dotenv import load_dotenv
import os
load_dotenv()


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC  = os.getenv("TOPIC", "air_quality_raw")
CHECKPOINT_DIR = f"/opt/spark/checkpoints/{TOPIC}"

spark = (
    SparkSession.builder
    .appName("AQI-Kafka-Raw-Stream")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")  # switch to earliest only for debugging
        .load()
    )

    raw_df = kafka_df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value_json"),
    )

    print("=== Kafka stream dataframe created ===")
    raw_df.printSchema()

    query = (
        raw_df.writeStream
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .outputMode("append")
        .start()
    )

    print("=== Streaming query started ===")
    print("Query id:", query.id)
    print("Status:", query.status)

    query.awaitTermination()

except Exception as e:
    print("=== STREAM FAILED ===")
    print(repr(e))
    raise
