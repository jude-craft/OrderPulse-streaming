"""Read-only access to the lake via DuckDB."""
import duckdb

from streamstore import config


def lake_connection() -> tuple[duckdb.DuckDBPyConnection, str]:
    """Return a DuckDB connection configured for the lake and the read_parquet() source."""
    con = duckdb.connect()
    uri = config.LAKE_ORDERS_PATH.replace("s3a://", "s3://")

    if uri.startswith("s3://"):
        access_key = config.require("S3_ACCESS_KEY")
        secret_key = config.require("S3_SECRET_KEY")
        endpoint = config.S3_ENDPOINT.split("://", 1)[1]
        con.install_extension("httpfs")
        con.load_extension("httpfs")
        con.sql(f"""
            CREATE OR REPLACE SECRET lake_s3 (
                TYPE s3,
                KEY_ID '{access_key}',
                SECRET '{secret_key}',
                ENDPOINT '{endpoint}',
                REGION 'us-east-1',
                URL_STYLE 'path',
                USE_SSL false
            )
        """)

    source = f"read_parquet('{uri}/*/*.parquet', hive_partitioning = true)"
    return con, source
