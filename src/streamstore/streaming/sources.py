"""Streaming sources."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streamstore.config import KAFKA_BOOTSTRAP, ORDERS_TOPIC
from streamstore.streaming.schemas import ORDER_SCHEMA


def read_orders(spark: SparkSession) -> DataFrame:
    """Kafka topic -> parsed, typed orders stream."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", ORDERS_TOPIC)
        .option("startingOffsets", "earliest")   # only used on the very first run
        .option("maxOffsetsPerTrigger", 1000)    # cap per micro-batch (backlog protection)
        .load()
    )

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("order"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )

    # from_json returns null for malformed JSON; drop those for now.
    valid = parsed.where(F.col("order").isNotNull())

    return (
        valid.select("order.*", "kafka_partition", "kafka_offset")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )