"""Job: print parsed orders to the console (sanity check)."""
from pyspark.sql import functions as F

from streamstore.config import CHECKPOINT_DIR
from streamstore.streaming.sources import read_orders
from streamstore.streaming.spark_session import create_spark


def main() -> None:
    spark = create_spark("streamstore-preview")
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
        .option("checkpointLocation", str(CHECKPOINT_DIR / "preview"))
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