"""Job: event-time windowed aggregations with a watermark."""
import argparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streamstore.config import CHECKPOINT_DIR
from streamstore.streaming.sources import read_orders
from streamstore.streaming.spark_session import create_spark

WATERMARK = "2 minutes"   # how late an event may arrive and still be counted
WINDOW = "1 minute"


def sales_by_restaurant(orders: DataFrame) -> DataFrame:
    """Orders and gross order value per restaurant per 1-minute window."""
    return (
        orders
        .withWatermark("event_time", WATERMARK)
        .groupBy(
            F.window("event_time", WINDOW),
            F.col("restaurant.restaurant_id").alias("restaurant_id"),
            F.col("restaurant.name").alias("restaurant"),
        )
        .agg(
            F.count("*").alias("orders"),
            F.sum("total_amount").alias("gmv_kes"),
            F.round(F.avg("total_amount"), 0).alias("avg_order_kes"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "restaurant_id", "restaurant", "orders", "gmv_kes", "avg_order_kes",
        )
    )


def sales_by_item(orders: DataFrame) -> DataFrame:
    """Units sold and sales per item per 1-minute window."""
    return (
        orders
        .withWatermark("event_time", WATERMARK)
        .select(
            "event_time",
            F.col("restaurant.name").alias("restaurant"),
            F.explode("items").alias("item"),     # one row per line item
        )
        .groupBy(
            F.window("event_time", WINDOW),
            "restaurant",
            F.col("item.name").alias("item_name"),
            F.col("item.category").alias("category"),
        )
        .agg(
            F.sum("item.quantity").alias("units_sold"),
            F.sum(F.col("item.quantity") * F.col("item.unit_price")).alias("sales_kes"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "restaurant", "item_name", "category", "units_sold", "sales_kes",
        )
    )


QUERIES = {
    "restaurants": sales_by_restaurant,
    "items": sales_by_item,
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--query", choices=QUERIES, default="restaurants")
    args = parser.parse_args()

    spark = create_spark(f"streamstore-windows-{args.query}")
    result = QUERIES[args.query](read_orders(spark))

    query = (
        result.writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", False)
        .option("numRows", 30)
        .option("checkpointLocation", str(CHECKPOINT_DIR / f"windows_{args.query}"))
        .trigger(processingTime="10 seconds")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping stream")
        query.stop()


if __name__ == "__main__":
    main()