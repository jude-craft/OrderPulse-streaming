"""Spark session factory shared by all streaming jobs."""
import pyspark
from pyspark.sql import SparkSession

from streamstore import config

# The Kafka connector version must match PySpark exactly. Spark 4.x uses Scala 2.13.
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"


HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.5.0"


def create_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.jars.packages", f"{KAFKA_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", config.require("S3_ACCESS_KEY"))
        .config("spark.hadoop.fs.s3a.secret.key", config.require("S3_SECRET_KEY"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")   # bucket in the path, not the hostname
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.connection.timeout", "10000")            # ms
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")   # ms
        .config("spark.hadoop.fs.s3a.attempts.maximum", "2")
        .config("spark.hadoop.fs.s3a.retry.limit", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark