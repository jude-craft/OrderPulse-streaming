"""Quick look at the data lake using DuckDB."""
import duckdb

from streamstore.config import LAKE_ORDERS_PATH

print(duckdb.sql(f"""
    SELECT event_date, count(*) AS orders, sum(total_amount) AS gmv_kes
    FROM read_parquet('{LAKE_ORDERS_PATH}/*/*.parquet', hive_partitioning = true)
    GROUP BY event_date
    ORDER BY event_date
"""))