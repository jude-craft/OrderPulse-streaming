"""Job: windowed aggregates -> Postgres (upsert), the source for Grafana."""
from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from streamstore.config import CHECKPOINT_DIR
from streamstore.streaming.jobs.windows import sales_by_item, sales_by_restaurant
from streamstore.streaming.sinks.postgres import make_upsert_writer
from streamstore.streaming.sources import read_orders
from streamstore.streaming.spark_session import create_spark

TS = {"window_start", "window_end"}


def start_restaurant_sales(spark: SparkSession) -> StreamingQuery:
    writer = make_upsert_writer(
        table="restaurant_sales_1m",
        columns=["window_start", "window_end", "restaurant_id", "restaurant",
                 "orders", "gmv_kes", "avg_order_kes"],
        key_columns=["window_start", "restaurant_id"],
        ts_columns=TS,
    )
    return (
        sales_by_restaurant(read_orders(spark))
        .writeStream
        .queryName("restaurant_sales_to_postgres")
        .outputMode("update")
        .foreachBatch(writer)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "pg_restaurant_sales"))
        .trigger(processingTime="10 seconds")
        .start()
    )


def start_item_sales(spark: SparkSession) -> StreamingQuery:
    writer = make_upsert_writer(
        table="item_sales_1m",
        columns=["window_start", "window_end", "restaurant", "item_name",
                 "category", "units_sold", "sales_kes"],
        key_columns=["window_start", "restaurant", "item_name"],
        ts_columns=TS,
    )
    return (
        sales_by_item(read_orders(spark))
        .writeStream
        .queryName("item_sales_to_postgres")
        .outputMode("update")
        .foreachBatch(writer)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "pg_item_sales"))
        .trigger(processingTime="10 seconds")
        .start()
    )


def main() -> None:
    spark = create_spark("streamstore-postgres-sink")
    start_restaurant_sales(spark)
    start_item_sales(spark)
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping streams")
        for q in spark.streams.active:
            q.stop()


if __name__ == "__main__":
    main()