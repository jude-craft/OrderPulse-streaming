"""Job: write every parsed order event to a Parquet data lake."""
from pyspark.sql import functions as F

from streamstore.config import CHECKPOINT_DIR, LAKE_ORDERS_PATH
from streamstore.streaming.sources import read_orders
from streamstore.streaming.spark_session import create_spark


def main() -> None:
    spark = create_spark("streamstore-lake")

    events = (
        read_orders(spark)
        .withColumn("event_date", F.to_date("event_time"))   # partition column (UTC)
        .withColumn("ingested_at", F.current_timestamp())    # when the lake received it
    )

    query = (
        events.coalesce(1)                                   # fewer, larger files per batch
        .writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", str(LAKE_ORDERS_PATH))
        .option("checkpointLocation", str(CHECKPOINT_DIR / "lake_orders"))
        .partitionBy("event_date")
        .trigger(processingTime="1 minute")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping stream")
        query.stop()


if __name__ == "__main__":
    main()