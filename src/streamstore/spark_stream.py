"""Spark Structured Streaming job for StreamStore (stage 1: read and parse)."""
import pyspark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, IntegerType, StringType, StructField, StructType,
)

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "orders"
CHECKPOINT_DIR = "checkpoints/orders_parsed"


KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

# Streaming jobs need an explicit schema: Spark cannot infer one from a
# stream that has not arrived yet, and inferring would hide schema drift.
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("event_time", StringType()),  
    StructField("customer", StructType([
        StructField("customer_id", StringType()),
        StructField("segment", StringType()),
        StructField("area", StringType()),
    ])),
    StructField("restaurant", StructType([
        StructField("restaurant_id", StringType()),
        StructField("name", StringType()),
        StructField("cuisine", StringType()),
        StructField("area", StringType()),
    ])),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType()),
        StructField("name", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", IntegerType()),
        StructField("quantity", IntegerType()),
    ]))),
    StructField("currency", StringType()),
    StructField("subtotal", IntegerType()),
    StructField("delivery_fee", IntegerType()),
    StructField("total_amount", IntegerType()),
    StructField("payment_method", StringType()),
    StructField("platform", StringType()),
    StructField("delivery_distance_km", DoubleType()),
    StructField("estimated_delivery_minutes", IntegerType()),
])


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("streamstore-orders")
        .master("local[*]")                              
        .config("spark.jars.packages", KAFKA_PACKAGE)    
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6") 
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_orders(spark: SparkSession) -> DataFrame:
    """Kafka topic -> parsed, typed orders stream. Reused by later stages."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")   
        .option("maxOffsetsPerTrigger", 1000)    
        .load()
    )

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("order"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )

    valid = parsed.where(F.col("order").isNotNull())

    return (
        valid.select("order.*", "kafka_partition", "kafka_offset")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )


def main() -> None:
    spark = create_spark()
    orders = read_orders(spark)

    preview = orders.select(
        "order_id",
        "event_time",
        F.col("restaurant.name").alias("restaurant"),
        F.col("customer.customer_id").alias("customer_id"),
        F.size("items").alias("n_items"),
        "total_amount",
        (F.col("subtotal") + F.col("delivery_fee") == F.col("total_amount")).alias("total_ok"),
        "kafka_partition",
        "kafka_offset",
    )

    query = (
        preview.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 20)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping stream")
        query.stop()


if __name__ == "__main__":
    main()