"""Spark session factory shared by all streaming jobs."""
import pyspark
from pyspark.sql import SparkSession

# The Kafka connector version must match PySpark exactly. Spark 4.x uses Scala 2.13.
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


def create_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")   # default 200 is overkill locally
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark