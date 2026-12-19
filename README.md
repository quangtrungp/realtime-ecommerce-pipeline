# Realtime E-commerce Pipeline

A **near-real-time** e-commerce data pipeline. The project simulates order and payment events, streams them through Kafka, processes them in micro-batches with Spark Structured Streaming, stores data in MinIO and PostgreSQL, and then loads analytics tables.

## Architecture

```text
Event Generator
      │
      ▼
Kafka: order-events, payment-events
      │
      ▼
Spark Structured Streaming
      ├── MinIO: raw and cleaned Parquet
      └── PostgreSQL: staging
                 │
                 ▼
         Analytics procedures
                 │
                 ▼
       PostgreSQL analytics
```

Spark triggers a micro-batch every **5 seconds**. The producer generates and sends a batch of 5 orders every **10 seconds**, while the analytics loader runs every **60 seconds**. Data moves through the pipeline in small batches, so end-to-end latency depends on the schedule of each component.

## Components

- **Event generator** (`event_generator/`, `model_generator/`): creates order events and simulates payment attempts. It can inject duplicate, late, invalid, and out-of-order events.
- **Kafka** (`infrastructure/kafka/`): receives events on the `order-events` and `payment-events` topics.
- **Spark** (`infrastructure/spark/`): reads Kafka, parses event schemas, deduplicates by `event_id`, applies basic data filters, and writes micro-batches.
- **MinIO** (`infrastructure/minio/`): stores Parquet data in `raw` and `cleaned` areas for orders and payments.
- **PostgreSQL**: receives staging data and uses the stored procedures in `setup_postgres.sql` to populate dimension and fact tables.
- **Orchestration scripts** (`orchestration/`): run the producer and analytics procedures on a schedule. This project does not use Airflow.

## Requirements

- Docker and Docker Compose
- Python 3
- PostgreSQL accessible from Spark containers at `host.docker.internal:5432`
- An external Docker network named `data_network` shared by Kafka, MinIO, and Spark

Create the shared network before starting the services:

```bash
docker network create data_network
```

## Configuration

The Spark Compose file reads the following variables from the environment or a `.env` file in its Compose directory:

```dotenv
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadminpassword
MINIO_BUCKET=ecommerce
DATABASE=ecommerce
POSTGRES_USER=your_postgres_user
POSTGRES_PASSWORD=your_postgres_password
```

PostgreSQL must run on the host because Spark connects through `host.docker.internal`. Create the `ecommerce` database before running `setup_postgres.sql`. This script initializes schemas, tables, and stored procedures; **run it once on a new database**.

The MinIO Compose file currently uses `minioadmin` / `minioadminpassword`. Create a bucket matching `MINIO_BUCKET` (shown as `ecommerce` above) before Spark writes data.

## Start the services

Run each Compose stack from the project root:

```bash
docker compose -f infrastructure/kafka/docker-compose.yml up -d
docker compose -f infrastructure/minio/docker-compose.yaml up -d
docker compose -f infrastructure/spark/docker-compose.yml up -d --build
```

After creating the `ecommerce` database, initialize PostgreSQL once with `setup_postgres.sql`.

Install the Python dependencies needed by the producer and orchestration scripts in your environment, including `confluent-kafka`, `SQLAlchemy`, `psycopg2-binary`, and `python-dotenv`.

Start the Spark streaming job:

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/jobs/transform.py
```

Run the producer and analytics loader in separate terminals:

```bash
python orchestration/producer_runner.py
python orchestration/sql_runner.py
```

`process_analytics.py` reads PostgreSQL connection settings from `DB_USER`, `DB_PASSWORD`, `DB_HOST`, and `DB_NAME`. Set these variables in the environment where the script runs.

## Service endpoints

| Service | Address |
| --- | --- |
| Kafka broker from the host | `localhost:9092` |
| Kafka UI | `http://localhost:8083` |
| MinIO API | `http://localhost:9000` |
| MinIO Console | `http://localhost:9001` |
| Spark Master UI | `http://localhost:8090` |
| Spark Worker 1 UI | `http://localhost:8081` |
| Spark Worker 2 UI | `http://localhost:8082` |

## Output data

- MinIO: `order/raw`, `order/cleaned`, `payment/raw`, and `payment/cleaned`, partitioned by `batch_id`.
- PostgreSQL: staging data in the `staging` schema and analytics data in the `analytics` schema, including order/payment dimensions and order item, order event, and payment facts.

Spark stores streaming checkpoints in `infrastructure/spark/data/checkpoints`. Kafka and MinIO data are persisted in their respective directories under `infrastructure/`.

## Current limitations

- This is a near-real-time micro-batch pipeline, not synchronous per-event processing.
- Each producer run sends a batch of 5 orders, then waits 10 seconds before the next run.
- Analytics updates can lag by nearly a minute because stored procedures run every 60 seconds.
- Kafka runs as a single broker with replication factor 1, which is suitable for local development and demos.

## Alternative for this workload: Kafka consumer + Pandas

Spark demonstrates distributed stream processing, but it is not required by the workload currently generated by this project. The producer sends only a small batch of orders every 10 seconds, so running a Spark cluster adds operational and resource overhead without a meaningful processing benefit at this scale.

For a lightweight deployment, a Kafka consumer could poll the `order-events` and `payment-events` topics, convert each set of messages into a Pandas DataFrame, apply the transformations, and write to PostgreSQL and/or MinIO. Kafka consumer groups track topic offsets; the application should disable or carefully configure auto-commit and commit offsets only after the corresponding writes succeed. Since a failure after writing but before committing can cause messages to be consumed again, the sink should support idempotent writes, for example by enforcing uniqueness on `event_id`.

This alternative would be simpler for the current demo scale. Spark remains in this project to demonstrate Kafka integration with Spark Structured Streaming and to provide a path for workloads that need distributed processing. The choice reflects the project's learning and demonstration goals, rather than a current requirement for Spark's scale.
