"""Run all streaming sinks in one Spark application (one JVM, one Spark UI)."""
from streamstore.streaming.jobs.lake import start_lake_sink
from streamstore.streaming.jobs.postgres import start_item_sales, start_restaurant_sales
from streamstore.streaming.spark_session import create_spark


def main() -> None:
    spark = create_spark("streamstore-pipeline")
    start_lake_sink(spark)
    start_restaurant_sales(spark)
    start_item_sales(spark)
    print("Pipeline running: " + ", ".join(q.name for q in spark.streams.active))

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping streams")
        for q in spark.streams.active:
            q.stop()


if __name__ == "__main__":
    main()