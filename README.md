# StreamStore: Real-Time Order Event Streaming with Apache Kafka

A local event-streaming demo inspired by the order pipelines behind apps like Uber Eats and Glovo. It shows how independent services can publish, transport, and consume live order events using **Apache Kafka (KRaft mode)**, **Docker Compose**, and **Python**.

## Features

- **Live order simulation:** Continuously generates randomized food-delivery orders (`order_id`, `user`, `item`, `quantity`, `unit_price`, and an event timestamp `ts`) and publishes them asynchronously to the `orders` topic.
- **Real-time tracking:** A separate consumer (group `order-tracker`) reads from `orders` and handles each order the moment it arrives.
- **Persistent local infrastructure:** A single-node Kafka broker running in KRaft mode (no ZooKeeper), with data stored in a named Docker volume. **Kafka UI** is included for browsing topics, partitions, offsets, and messages.

## Project Structure

```text
StreamStore/
├── docker-compose.yml              # Kafka (KRaft) broker, Kafka UI, persistent volume
├── pyproject.toml                  # Project metadata and dependencies (managed by uv)
├── uv.lock                         # Locked dependency versions
└── src/
    └── streamstore/
        ├── __init__.py
        ├── producer.py             # Sends a single test event
        ├── producer_continuous.py  # Continuous order simulator
        └── tracker.py              # Order consumer (order-tracker group)
```

## Tech Stack

| Layer | Tool |
|---|---|
| Event broker | Apache Kafka (`apache/kafka:latest`, KRaft mode) |
| Observability | Kafbat Kafka UI (`ghcr.io/kafbat/kafka-ui:latest`) |
| Language and client | Python with `confluent-kafka` |
| Containerization | Docker and Docker Compose |
| Dependency management | `uv` |

## Getting Started

### 1. Prerequisites

- Docker and Docker Compose
- `uv`

### 2. Start Kafka

```bash
docker compose up -d
```

| Service | Address |
|---|---|
| Kafka broker (from your machine) | `localhost:9092` |
| Kafka broker (inside the Docker network) | `kafka:29092` |
| Kafka UI | http://localhost:8080 |

### 3. Install dependencies

```bash
uv sync
```

### 4. Run the pipeline

Open two terminals in the project root.

**Terminal 1: start the order tracker (consumer)**

```bash
uv run python -m streamstore.tracker
```

**Terminal 2: start the continuous producer**

```bash
uv run python -m streamstore.producer_continuous
```

To send just one test event instead, run:

```bash
uv run python -m streamstore.producer
```

### 5. Stop or reset

```bash
# Stop the containers but keep your topic data
docker compose down

# Stop the containers and delete the stored Kafka data
docker compose down -v
```

## Key Engineering Lessons

- **Listener configuration in Docker:** Kafka needs separate `KAFKA_LISTENERS` (what it binds to, `0.0.0.0:9092` and `29092`) and `KAFKA_ADVERTISED_LISTENERS` (what clients are told to connect to). Host-side Python clients use `localhost:9092`, while containers such as Kafka UI use `kafka:29092`. Without this split, clients can reach the broker but fail on the address it hands back.
- **Stable storage and cluster identity:** Fixing the `CLUSTER_ID` and pointing `KAFKA_LOG_DIRS` at a named volume (`/var/lib/kafka/data`) keeps data safe and avoids cluster ID mismatch errors after restarts.
- **Message keys and ordering:** Setting `key=order["user"]` makes Kafka route all of one user's orders to the same partition. Kafka only guarantees ordering within a partition, so this preserves per-user order.
- **Asynchronous producing:** The producer batches messages for throughput. Calling `producer.poll(0)` in the loop serves delivery callbacks without blocking, and `producer.flush()` is saved for shutdown (in `finally`) so nothing is lost.
- **Designed for stream processing:** Numeric fields (`quantity`, `unit_price`) and an event-time timestamp (`ts`) are part of every event, so windowed aggregations and watermarking can be added later without changing the data format.

## Roadmap

- Add a processing layer (Spark Structured Streaming or Flink) for windowed metrics such as revenue per item per minute
- Write processed results to a sink (Postgres or a second Kafka topic such as `order-stats`)
- Create the topic with multiple partitions and run several tracker instances to observe consumer group rebalancing
- Introduce a schema (Avro or JSON Schema) to enforce event structure