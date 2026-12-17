"""Spark session factory shared by all streaming jobs."""
import pyspark
from pyspark.sql import SparkSession

from streamstore import config

# The Kafka connector version must match PySpark exactly. Spark 4.x uses Scala 2.13.
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
# Only needed when the lake lives on S3. It must match PySpark's bundled Hadoop version.
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.5.0"

SPARK_TMP = config.DATA_DIR / "spark-tmp"      # on disk, unlike Fedora's RAM-backed /tmp


def create_spark(app_name: str) -> SparkSession:
    use_s3 = config.LAKE_BASE_URI.startswith("s3a://")
    SPARK_TMP.mkdir(parents=True, exist_ok=True)

    packages = [KAFKA_PACKAGE] + ([HADOOP_AWS_PACKAGE] if use_s3 else [])

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.local.dir", str(SPARK_TMP))
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        # More slack before Spark decides its own local executor has died
        .config("spark.executor.heartbeatInterval", "30s")
        .config("spark.network.timeout", "300s")
    )

    if use_s3:
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
            .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
            .config("spark.hadoop.fs.s3a.access.key", config.require("S3_ACCESS_KEY"))
            .config("spark.hadoop.fs.s3a.secret.key", config.require("S3_SECRET_KEY"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
            .config("spark.hadoop.fs.s3a.connection.establish.timeout", "15000")
            .config("spark.hadoop.fs.s3a.attempts.maximum", "2")
            .config("spark.hadoop.fs.s3a.retry.limit", "2")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark