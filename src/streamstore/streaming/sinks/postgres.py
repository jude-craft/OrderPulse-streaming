"""Postgres upsert sink for use with foreachBatch."""
from typing import Callable

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streamstore import config


def _connect() -> psycopg.Connection:
    return psycopg.connect(
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT,
        dbname=config.POSTGRES_DB,
        user=config.POSTGRES_USER,
        password=config.require("POSTGRES_PASSWORD"),
    )


def make_upsert_writer(
    table: str,
    columns: list[str],
    key_columns: list[str],
    ts_columns: set[str],
) -> Callable[[DataFrame, int], None]:
    """Build a foreachBatch function that upserts each micro-batch into `table`."""
    placeholders = ["to_timestamp(%s)" if c in ts_columns else "%s" for c in columns]
    update_cols = [c for c in columns if c not in key_columns]
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}) "
        f"VALUES ({', '.join(placeholders)}) "
        f"ON CONFLICT ({', '.join(key_columns)}) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
        + ", updated_at = now()"
    )

    def write(batch_df: DataFrame, batch_id: int) -> None:
        # Send timestamps as epoch seconds so no timezone guessing happens
        # between Spark, Python and Postgres.
        selected = batch_df.select(
            *[F.unix_timestamp(c).alias(c) if c in ts_columns else F.col(c) for c in columns]
        )
        rows = [tuple(row) for row in selected.collect()]
        if not rows:
            return
        with _connect() as conn:          # commits on success, rolls back on error
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
        print(f"batch {batch_id}: upserted {len(rows)} rows into {table}")

    return write