# OrderPulse: Real-Time Food Delivery Analytics

OrderPulse simulates a food-delivery platform in Nairobi (inspired by Glovo and Uber Eats) and processes its order events in real time. Orders flow through **Apache Kafka**, **Spark Structured Streaming** turns them into live 1-minute analytics, and a **Grafana** dashboard shows what is happening as it happens. Every raw event is also kept in a **Parquet data lake**, and an automated reconciliation check proves that both paths agree.

![OrderPulse Live Orders dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    P["Order simulator (Python)"] -->|"JSON events, keyed by restaurant_id"| K[("Kafka topic: orders, 3 partitions")]
    K --> S["Spark Structured Streaming"]
    S -->|"every event, Parquet, partitioned by date"| L[("Data lake: local folder or S3")]
    S -->|"1-minute windowed aggregates, upserted"| PG[("PostgreSQL")]
    PG --> G["Grafana live dashboard"]
    L -.->|"recompute from raw events"| R{{"reconcile.py"}}
    PG -.->|"compare"| R
```

- **Kafka** decouples the order producer from everything downstream and keeps a replayable log.
- **Spark** runs three independent streaming queries in one application, each with its own checkpoint: one writes raw events to the lake, two write aggregates to Postgres.
- **The lake** stores every parsed order. It is the source of truth and can be used to recompute any metric.
- **Postgres** holds small, query-friendly aggregate tables that Grafana reads with plain SQL.

## Highlights

- **Realistic event generator.** 8 fictional Nairobi restaurants with 50+ menu items, 300 customers in three segments, delivery distance and fees computed from coordinates, M-Pesa / card / cash payments, random (Poisson) arrival times, and 3% of events arriving 20-120 seconds late.
- **Event-time processing.** 1-minute tumbling windows with a 2-minute watermark, so late events are still counted correctly.
- **Idempotent sinks.** Postgres writes are upserts keyed on the window, so restarts and replays never create duplicates. The file sink's commit log gives the lake the same guarantee.
- **Proven correct.** A reconciliation script recomputes the aggregates from the raw events in the lake and compares them with Postgres. In a test run, **210 of 210 windows matched exactly** (4,637 orders on each side).
- **Reproducible.** All settings come from environment variables, secrets live in an untracked `.env`, and Grafana's data source and dashboard are provisioned from files.

## Tech stack

| Layer | Technology |
|---|---|
| Event broker | Apache Kafka (KRaft mode, no ZooKeeper), Kafka UI |
| Stream processing | Apache Spark 4.x Structured Streaming (PySpark) |
| Data lake | Parquet files, local folder by default, S3-compatible store (SeaweedFS) optional |
| Serving database | PostgreSQL |
| Dashboard | Grafana |
| Language and tooling | Python, `confluent-kafka`, `psycopg`, DuckDB (verification), `uv` |
| Infrastructure | Docker Compose |

## Order event

```json
{
  "order_id": "…",
  "event_time": "2026-12-08T10:15:30.123Z",
  "customer": {"customer_id": "C0042", "segment": "vip", "area": "Kilimani"},
  "restaurant": {"restaurant_id": "R002", "name": "Westlands Pizza Co.", "cuisine": "Italian", "area": "Westlands"},
  "items": [{"item_id": "R002-01", "name": "Margherita Pizza", "category": "Mains", "unit_price": 1100, "quantity": 2}],
  "currency": "KES",
  "subtotal": 2200, "delivery_fee": 160, "total_amount": 2360,
  "payment_method": "mpesa", "platform": "android",
  "delivery_distance_km": 3.2, "estimated_delivery_minutes": 41
}
```

Amounts are whole Kenyan shillings (integers, so sums never suffer floating-point errors).

## Project structure

```text
OrderPulse/
├── docker-compose.yml              # Kafka, Kafka UI, Grafana, SeaweedFS (optional S3 lake)
├── pyproject.toml / uv.lock        # dependencies, managed by uv
├── .env.example                    # settings template (copy to .env)
├── infra/
│   ├── postgres/                   # bootstrap.sql (role, database), init.sql (tables)
│   └── grafana/                    # provisioned data source and dashboard
├── scripts/
│   ├── shell_env.sh                # loads .env and psql variables into your shell
│   ├── check_lake.py               # row counts and duplicate check on the lake
│   └── reconcile.py                # lake vs Postgres correctness check
├── docs/                           # screenshots
└── src/streamstore/
    ├── config.py                   # all settings, read from environment variables
    ├── producers/                  # order_simulator.py, smoke_test.py
    ├── consumers/                  # order_tracker.py (plain Kafka consumer)
    └── streaming/
        ├── schemas.py              # order schema
        ├── spark_session.py        # Spark session factory
        ├── sources.py              # Kafka source and JSON parsing
        ├── sinks/postgres.py       # upsert sink for foreachBatch
        └── jobs/                   # preview, windows, lake, postgres, pipeline
```

The Python package keeps its original name, `streamstore`.

## Getting started

### Prerequisites

- Docker with Docker Compose
- [uv](https://docs.astral.sh/uv/), and a JDK (17 or 21) for Spark
- A running PostgreSQL server on `localhost:5432`
- About 8 GB of RAM. Close heavy apps while the pipeline runs (see Operational notes)

### 1. Configure

```bash
cp .env.example .env        # then edit .env and choose real passwords
uv sync
```

### 2. Start the infrastructure

```bash
docker compose up -d kafka grafana      # add kafka-ui if you want the Kafka web UI
```

### 3. Prepare PostgreSQL

```bash
source scripts/shell_env.sh
sudo -u postgres psql -v u="$POSTGRES_USER" -v pw="$POSTGRES_PASSWORD" -f - < infra/postgres/bootstrap.sql
psql -f infra/postgres/init.sql
```

The first command creates the role and database from your `.env` and is safe to rerun. The second creates the two aggregate tables.

### 4. Run the pipeline

In one terminal, start the order simulator (`--rate` is orders per second):

```bash
uv run python -m streamstore.producers.order_simulator --rate 3
```

In a second terminal, start Spark:

```bash
source scripts/shell_env.sh
uv run python -m streamstore.streaming.jobs.pipeline
```

Startup takes about 30-40 seconds. After that you will see `batch N: upserted ...` lines every 10 seconds.

### 5. Open the dashboard

Go to http://localhost:3000 and log in with the Grafana credentials from your `.env`. Open **OrderPulse Live Orders**, set the range to **Last 15 minutes**, and refresh to **5s**. Panels plot completed minutes only, so give it a minute or two to fill in.

## Verifying correctness

```bash
uv run python scripts/check_lake.py     # total_rows must equal unique_orders
uv run python scripts/reconcile.py      # run after about 8-10 minutes of data
```

`reconcile.py` recomputes per-minute, per-restaurant order counts and GMV from the raw events in the lake and compares them with Postgres for windows older than five minutes. Example output:

```text
windows compared: 210 | matching: 210 | different: 0
orders in lake: 4637 | orders in Postgres: 4637 | late events dropped by watermark: 0
```

If the watermark is tightened (for example to 30 seconds), the lake keeps late events that Postgres drops, and the last number shows how many.

## Configuration

| Variable | Purpose | Default |
|---|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | Database credentials | required |
| `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` | Grafana login | required |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | S3 credentials (needed by Compose, used only with an S3 lake) | required |
| `LAKE_BASE_URI` | Lake location, a local path or `s3a://bucket` | `data/lake` |
| `KAFKA_BOOTSTRAP` | Kafka address | `localhost:9092` |
| `ORDERS_TOPIC` | Topic name | `orders` |
| `POSTGRES_HOST` / `POSTGRES_PORT` / `POSTGRES_DB` | Database location | `localhost` / `5432` / `streamstore` |

## Design decisions

| Decision | Why |
|---|---|
| Messages keyed by `restaurant_id` | Kafka guarantees order only within a partition, so each restaurant's orders stay in sequence |
| Windows on event time with a 2-minute watermark | Windows reflect when orders happened, not when they arrived, and Spark can release old state |
| `update` output mode plus Postgres upserts | The dashboard updates live, and replays overwrite instead of duplicating |
| Lake stores every event, Postgres only aggregates | Kafka retention is short. The lake allows recomputing any metric, including events the watermark dropped |
| Money as integers | Exact sums |
| Timestamps sent to Postgres as epoch seconds | Avoids timezone mistakes between Spark, Python and the database |
| One Spark application for all three queries | One JVM instead of three, which matters on a small machine. Each query still has its own checkpoint |
| Settings via environment variables, secrets in `.env` | Nothing sensitive in code or git, and the same code runs against any environment |
| Reconciliation as a test | Proves the pipeline is correct, not just running |

## Operational notes

- **Reset everything.** Stop the producer and Spark, then delete the topic and the checkpoints together. Spark's checkpoint remembers Kafka offsets, so deleting only one side breaks the pipeline:

  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic orders
  rm -rf data/checkpoints data/lake data/spark-tmp
  psql -c "TRUNCATE restaurant_sales_1m, item_sales_1m;"
  ```

- **Low-memory machines.** Spark runs in local mode with two threads and a 1 GB heap, and writes its scratch files to disk (`data/spark-tmp`) instead of RAM. The local lake avoids loading the roughly 700 MB AWS SDK jar. Closing a browser and an editor before a run helps more than any setting.
- **After an unclean shutdown.** If the broker lost recent messages, Spark's checkpoint may point past the end of the log. Use the reset above.
- **S3 lake (optional).** Set `LAKE_BASE_URI=s3a://streamstore-lake`, start `seaweedfs`, and create the bucket. MinIO's community edition is no longer maintained, so SeaweedFS is used as the local S3-compatible store.

## Roadmap

- PostgreSQL as a Compose service, for one-command startup
- A curated "gold" layer: closed windows written to the lake as Parquet
- Order lifecycle events (placed, picked up, delivered) and delivery-time analytics through a stream-stream join
- Dead-letter handling for malformed events
- Schema validation (Avro or JSON Schema)
- Delta Lake or Iceberg for compaction and ACID table semantics

## Author

Built by Derick ([jude-craft](https://github.com/jude-craft)) as a hands-on data engineering project.