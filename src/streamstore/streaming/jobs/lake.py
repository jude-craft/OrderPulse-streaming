"""Lake sink: write every parsed order event to Parquet in the data lake."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streamstore.config import CHECKPOINT_DIR, LAKE_ORDERS_PATH
from streamstore.streaming.sources import read_orders
from streamstore.streaming.spark_session import create_spark


def start_lake_sink(spark: SparkSession) -> StreamingQuery:
    events = (
        read_orders(spark)
        .withColumn("event_date", F.to_date("event_time"))   
        .withColumn("ingested_at", F.current_timestamp())    
    )
    return (
        events.coalesce(1)                                   
        .writeStream
        .queryName("orders_to_lake")
        .format("parquet")
        .outputMode("append")
        .option("path", str(LAKE_ORDERS_PATH))
        .option("checkpointLocation", str(CHECKPOINT_DIR / "lake_orders"))
        .partitionBy("event_date")
        .trigger(processingTime="1 minute")
        .start()
    )


def main() -> None:
    spark = create_spark("streamstore-lake")
    query = start_lake_sink(spark)
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping stream")
        query.stop()


if __name__ == "__main__":
    main()