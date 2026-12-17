"""Reconcile lake events against Postgres aggregates for settled (closed) windows."""
import time

import psycopg

from streamstore import config
from streamstore.lake_access import lake_connection

SETTLE_MINUTES = 5   # only compare windows older than this (past the 2-minute watermark)


def main() -> None:
    # Align to a minute boundary so only whole windows are compared
    cutoff = (int(time.time()) - SETTLE_MINUTES * 60) // 60 * 60

    with psycopg.connect(
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT,
        dbname=config.POSTGRES_DB,
        user=config.POSTGRES_USER,
        password=config.require("POSTGRES_PASSWORD"),
    ) as conn:
        pg_rows = conn.execute(
            """
            SELECT extract(epoch FROM window_start)::bigint, restaurant_id, orders, gmv_kes
            FROM restaurant_sales_1m
            WHERE extract(epoch FROM window_start) < %s
            """,
            (cutoff,),
        ).fetchall()

    if not pg_rows:
        print(f"No windows older than {SETTLE_MINUTES} minutes in Postgres yet. Wait and retry.")
        return

    pg = {(w, rid): (orders, gmv) for w, rid, orders, gmv in pg_rows}
    start = min(w for w, _ in pg)

    # Recompute the same aggregation from the raw events in the lake.
    # Epoch seconds avoid any timezone ambiguity between DuckDB, Spark and Postgres.
    con, source = lake_connection()
    lake_rows = con.sql(f"""
        SELECT CAST(floor(epoch(event_time) / 60) * 60 AS BIGINT) AS w,
               restaurant.restaurant_id AS rid,
               count(*) AS orders,
               sum(total_amount) AS gmv
        FROM {source}
        WHERE epoch(event_time) >= {start} AND epoch(event_time) < {cutoff}
        GROUP BY 1, 2
    """).fetchall()
    lake = {(w, rid): (orders, gmv) for w, rid, orders, gmv in lake_rows}

    keys = sorted(set(pg) | set(lake))
    diffs = [(k, lake.get(k), pg.get(k)) for k in keys if lake.get(k) != pg.get(k)]
    lake_orders = sum(v[0] for v in lake.values())
    pg_orders = sum(v[0] for v in pg.values())

    print(f"windows compared: {len(keys)} | matching: {len(keys) - len(diffs)} | different: {len(diffs)}")
    print(f"orders in lake: {lake_orders} | orders in Postgres: {pg_orders} "
          f"| late events dropped by watermark: {lake_orders - pg_orders}")
    for (w, rid), lake_val, pg_val in diffs[:10]:
        print(f"  {time.strftime('%H:%M', time.gmtime(w))} UTC {rid}: lake={lake_val} postgres={pg_val}")


if __name__ == "__main__":
    main()
