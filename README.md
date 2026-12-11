# NYC Taxi Data-to-Insight

A local-first, open-source data platform for one month of NYC Yellow Taxi trips. PySpark and Delta Lake build Bronze, Silver, and Gold tables; Great Expectations validates the cleaned sample; DuckDB answers fixed SQL templates; Qdrant retrieves indexed summaries; Ollama writes grounded answers. FastAPI serves both the JSON API and a standalone HTML/CSS/JavaScript dashboard. Kafka streaming is an optional profile.

## Architecture

```mermaid
flowchart LR
  parquet[January 2024 Parquet] --> bronze[Delta Bronze]
  zones[Taxi zone CSV] --> bronzeZones[Delta Bronze zones]
  bronze --> silver[Cleaned Delta Silver]
  bronzeZones --> silver
  silver --> ge[Great Expectations]
  ge --> gold[Five Delta Gold tables]
  gold --> duckdb[DuckDB views]
  gold --> summaries[Row summaries and BGE embeddings]
  summaries --> qdrant[Qdrant cosine collection]
  browser[Browser] --> dashboard[FastAPI static dashboard]
  dashboard --> dashData[Dashboard data endpoint]
  dashData --> duckdb
  dashboard --> ask[FastAPI POST /ask]
  ask --> duckdb
  ask --> qdrant
  ask --> ollama[Ollama]
  parquet --> producer[Kafka producer]
  producer --> kafka[Kafka topic: trips]
  kafka --> consumer[Spark micro-batch consumer]
  consumer --> bronze
  consumer --> silver
  consumer --> gold
  consumer --> qdrant
```

## Data Flow

1. Download the January 2024 Yellow Taxi Parquet file and taxi-zone lookup CSV.
2. Write the unmodified trips and zones to Delta Bronze.
3. Filter invalid/out-of-month trips, derive pickup date/hour, trip duration, and tip percentage, then join pickup and dropoff zone names and boroughs into partitioned Silver.
4. Validate a bounded Silver sample with Great Expectations. The pipeline stops before Gold if Silver fails. A Bronze sample is also checked to demonstrate the raw-data failures.
5. Aggregate five Gold Delta tables with deterministic row IDs.
6. Register Gold tables with DuckDB for safe, fixed query templates.
7. Generate summaries and normalized BGE embeddings for monthly-zone, daily, borough, and hourly rows; upsert deterministic point IDs into Qdrant.
8. Serve dashboard aggregates and `/ask` from FastAPI. The browser uses same-origin JSON endpoints; no frontend framework or separate frontend service is required.

## Prerequisites

- Python 3.10 or newer.
- Java 17 for Spark 3.5.3.
- Docker Engine and Docker Compose v2 for Qdrant, MinIO, API, and optional Kafka services.
- GNU Make and Bash. On Windows, Git Bash plus a Make installation is convenient; the Python module commands below can be run directly without Make.
- Ollama for generated natural-language answers. Install it separately, then run `ollama pull llama3.2:3b`.
- About 8 GB RAM. Spark uses a 2 GB driver by default, processing is local, and embedding/index operations are batched.

The scripts expect to be run from this directory. Copy `.env.example` to `.env` and adjust values for your machine. The example MinIO credentials are for local development only; change them before exposing MinIO beyond localhost.

## Setup

Git Bash or another Bash shell:

```bash
cp .env.example .env
python -m pip install -r requirements.txt
bash scripts/download_data.sh
```

On Windows, install a Java 17 JDK and Hadoop `winutils.exe`, then set the paths in the same shell before running Spark:

```bash
export JAVA_HOME="/c/Program Files/Eclipse Adoptium/jdk-17"
export HADOOP_HOME="/c/hadoop"
export PYTHONPATH=.
```

Start Qdrant first because the final DAG stage indexes the Gold rows. Then run the complete batch pipeline, including validation and vector indexing:

```bash
docker compose up -d qdrant
python -m pipeline.pipeline_dag
```

Expected final log: `pipeline complete: Gold tables validated and 315 rows indexed` for the supplied January dataset. The exact index count follows the Gold row counts. The DAG skips downloads when non-empty local input files already exist.

Equivalent Make targets are `make setup`, `make download`, and `make pipeline`. To run individual stages after the pipeline has generated its inputs:

```bash
python -m pipeline.etl
python -m pipeline.validate
python -m pipeline.index
```

## Services and Dashboard

Start Qdrant, MinIO, bucket initialization, and the containerized API:

```bash
docker compose up -d --build
```

Open the dashboard at `http://localhost:8000`. It is served by FastAPI and includes date, month, and borough filters; trips, average fare, revenue, and active-zone KPIs; daily trips, top zones, hourly demand, and borough charts; plus an Ask-the-data form. The API docs are at `http://localhost:8000/docs`.

To run the API directly on the host instead of in Docker:

```bash
python -m uvicorn app.main:app --reload
```

The browser dashboard and API share that same host and port. While the dashboard is open, it refreshes dashboard data and service health every 15 seconds and preserves the selected filters. `GET /health` reports API, Qdrant, Ollama, Gold-table counts, and data availability. `GET /dashboard-data` returns chart and KPI data. `POST /ask` accepts `{"q":"..."}`.

Ollama runs outside Compose by default. Start Ollama on the host and ensure the configured model is present. The Compose API uses `host.docker.internal` to reach it. If Ollama is unavailable, SQL-backed questions still return exact query rows in degraded mode.

## Streaming

Run the batch pipeline first so the Bronze, zone, Silver, and Gold Delta tables exist. Then run:

```bash
make stream
```

The target starts Qdrant and a single-node Apache Kafka 3.9 KRaft broker under the `streaming` profile; KRaft does not require ZooKeeper. It runs the Spark consumer and Parquet producer in the Java 17 API container. The producer replays Parquet events at `STREAM_RATE`; the consumer polls bounded micro-batches, appends Bronze and Silver, recomputes affected Gold keys, and upserts changed supported rows to Qdrant. Stop the target with Ctrl+C; its trap stops the consumer container.

Useful `.env` settings include `STREAM_RATE`, `STREAM_TOPIC`, `STREAM_READ_BATCH_SIZE`, `STREAM_BATCH_SIZE`, `STREAM_POLL_TIMEOUT_MS`, `STREAM_GROUP_ID`, and `STREAM_OFFSET_RESET`. `STREAM_MAX_EVENTS` defaults to `0` (unlimited); set a positive value for a bounded producer run. The streaming consumer uses GE-style schema/range/set checks per micro-batch rather than running the full Great Expectations suite on every batch.

## Tests and Demo

Run all tests after building the data tables:

```bash
PYTHONPATH=. python -m pytest -q
bash tests/demo_queries.sh
```

The test suite covers health, request/response validation, supported routing, SQL-row citations, degraded Ollama mode, out-of-scope fallback, dashboard routes, the Silver quality report, and bounded producer behavior. The demo script sends the two sample questions to `http://localhost:8000` and then checks health.

## Example Queries

Top pickup zones:

```bash
curl -sS -X POST http://localhost:8000/ask \
  -H 'Content-Type: application/json' \
  -d '{"q":"What were the top 3 pickup zones by number of trips in January 2024?"}'
```

Average fare for a date:

```bash
curl -sS -X POST http://localhost:8000/ask \
  -H 'Content-Type: application/json' \
  -d '{"q":"What was the average fare on 2024-01-15?"}'
```

Example responses from the generated January Gold tables and Qdrant index (vector sources and confidence can vary slightly if the index/model changes):

```json
{
  "answer": "Top pickup zones were JFK Airport (136935 trips), Upper East Side South (135458), and Midtown Center (134964).",
  "sources": [
    "table: gold.zone_monthly_kpis",
    "row_id: 1b16c14c3dabfddc4bf6a54897021a353cd11c64f9b671d37c85c43c47f3cc9c",
    "row_id: 8070ce1f5d98886ccacb0deffe720dc5263bf249270bc5c62ff9f3b4c8f96d27",
    "row_id: 340c581b010d512a530872d8899d0aa747c744b860cf10fe01171317f074fdc0",
    "table: gold.daily_kpis",
    "row_id: c4a21db706b0b33b67b8ca17ea3a92ab09a8b14e9551947baecabb5f60b05a51",
    "row_id: a8d1cfe11c2595189b5ffad7dcce0d58348318c02c8d7c2e40f635399589ed9e",
    "row_id: 547f742c3ba492cc4e047eb19c0830c76f43605c54881cf15b195ce65dc90fe6",
    "row_id: 5672f4d6176e3926f968170110ad72b16866af209ddff3991b5b34b0565d7384",
    "row_id: 79a3bfb60a99a9d878527102fdd95196edc166c7809fc1e81da6cd615a87bf0b"
  ],
  "confidence": 0.885
}
```

```json
{
  "answer": "On January 15, 2024, there were 71483 trips with an average fare of $19.64.",
  "sources": [
    "table: gold.daily_kpis",
    "row_id: c30ab482aa0c14841550ca763d8eb66fa7da40bec9802b4fac1f20fbbd384474",
    "row_id: 547f742c3ba492cc4e047eb19c0830c76f43605c54881cf15b195ce65dc90fe6",
    "row_id: b7b0ce5748af80a4de4a088cfc9cda145d3794846bdb5b7e900bc31fa092bdd7",
    "row_id: b8f71a97f42e198f0af580f2eae3f1d1256fc8e3fc0956499e86064f263c1657",
    "row_id: c4a21db706b0b33b67b8ca17ea3a92ab09a8b14e9551947baecabb5f60b05a51"
  ],
  "confidence": 0.816
}
```

The source IDs above refer to rows in the corresponding Gold tables. The API emits SQL source rows first, then qualifying vector-retrieval rows.

## Great Expectations

The validator uses the Great Expectations 1.x fluent API (`gx.get_context()`, Pandas datasource/dataframe asset, whole-dataframe batch definition, `ExpectationSuite`, and `ValidationDefinition`). It validates a deterministic sample of up to 5,000 Silver rows and a Bronze sample of up to 5,000 rows, then writes `data/quality/results.json` atomically.

Silver checks include:

- Non-null pickup datetime, pickup location ID, and fare.
- Fare range 0–500, trip distance 0–100, and passenger count 1–6.
- Required Silver columns, including derived values and joined pickup/dropoff zones and boroughs.
- Pickup and dropoff borough values in the known taxi-zone set.

The Bronze sample is expected to fail checks because Bronze preserves raw data and does not have the cleaned/joined Silver schema. A failed Silver result raises and prevents Gold generation.

## Confidence and Query Design

The API uses fixed, allowlisted SQL templates; it does not ask the LLM to write SQL. User values such as limits, dates, boroughs, and zone names are validated and bound as query parameters. Routing handles top-N zones by trips/fare/revenue/tip, daily KPIs by date, busiest/quietest hour, borough comparison, zone lookup with fuzzy matching, and monthly totals.

Confidence is computed by the API, not generated by Ollama:

```text
0.5 * sql_hit + 0.3 * mean_top_similarity + 0.2 * numeric_grounding
```

`sql_hit` is 1 when the SQL query returned rows. `mean_top_similarity` is the mean of the top retrieved similarity scores (clamped to 0–1). `numeric_grounding` is the fraction of numbers in the answer that also appear in the exact SQL result rows. The final value is clamped to 0–1.

## DuckDB Gold Views

The DuckDB helper registers all available Gold Delta tables via `deltalake` to Arrow:

- `daily_kpis`
- `zone_daily_kpis`
- `zone_monthly_kpis`
- `hourly_demand`
- `borough_kpis`

Example direct query:

```sql
SELECT pickup_zone, borough, trips, avg_fare, row_id
FROM zone_monthly_kpis
ORDER BY trips DESC
LIMIT 3;
```

## Design Decisions and Limitations

- The pipeline targets January 2024 only and defaults to local Spark with an approximately 2 GB driver.
- Stable row IDs are SHA-256 hashes of each Gold table’s grouping keys. Qdrant point IDs are deterministic UUID5 values, making index reruns idempotent without deleting the collection.
- The embedding model is `BAAI/bge-small-en-v1.5`; query embeddings use the prefix `Represent this sentence for searching relevant passages: ` and are normalized.
- Qdrant indexes zone-monthly, daily, borough, and hourly summaries. `zone_daily_kpis` is used by the dashboard but is not vector-indexed.
- The dashboard is vanilla HTML/CSS/JavaScript served from FastAPI; charts are drawn on Canvas and use same-origin endpoints.
- MinIO and its bucket initializer are included as optional local infrastructure; the current batch ETL reads local files and does not write its Delta tables to MinIO.
- Streaming is a minimal at-least-once micro-batch design. A process failure after Delta writes but before Kafka offset commit can replay events; production deployments should add durable event deduplication and operational monitoring.
- Hourly demand is a month-level Gold aggregate, so its dashboard chart is not recalculated by date or borough filters.
- Natural-language generation requires Ollama. With Ollama down, SQL questions return exact SQL results as a degraded answer.

## From-Scratch Checklist

Run from the `nyc-rag` directory in Bash. On Windows, set Java and Hadoop paths in the same shell before running Spark.

```bash
cp .env.example .env
make setup
make download
docker compose up -d qdrant
export JAVA_HOME="/c/Program Files/Eclipse Adoptium/jdk-17"
export HADOOP_HOME="/c/hadoop"
export PYTHONPATH=.
make pipeline
docker compose up -d --build
make test
make demo
```

Expected checkpoints:

- `make download` prints `Downloaded NYC Yellow Taxi January 2024 data and zone lookup.`
- `make pipeline` reports Silver validation passed, Bronze sample validation failed as expected, all five Gold tables written, and a final indexed-row count.
- `docker compose up -d --build` starts the API and base services; `docker compose ps` shows them running/healthy after their startup checks.
- `make test` ends with all tests passing.
- `make demo` prints two `/ask` JSON responses and one `/health` response. If Ollama is unavailable, the answer field includes the SQL-result degraded response.
- Open `http://localhost:8000` to use the dashboard.

Optional streaming check, after the batch pipeline is complete and Docker can pull the Kafka images:

```bash
make stream
```

The target remains attached while it streams. Press Ctrl+C to stop the producer and consumer.

## Troubleshooting

- **Java/Spark:** use Java 17 and set `JAVA_HOME`; `create_spark()` installs the Delta Spark package with `configure_spark_with_delta_pip`.
- **Windows Spark:** install a compatible Hadoop `winutils.exe` and set `HADOOP_HOME`. If local Spark cannot overwrite existing Delta directories due to a Windows Hadoop native-library error, use a fresh `DELTA_DIR` or run the pipeline in the Java 17 Linux container.
- **Delta dependency download:** the first Spark run downloads Delta jars; allow network access to Maven repositories.
- **Ollama:** install and start Ollama on the host, then run `ollama pull llama3.2:3b`. From the Compose API, the host URL is `http://host.docker.internal:11434`.
- **Qdrant:** check `docker compose ps` and `http://localhost:6333/healthz`; the API health response reports Qdrant separately.
- **Kafka:** the single-node Kafka KRaft broker is profile-scoped; the containerized stream workers connect to `kafka:9092`. Run `make stream` only after batch ETL has created the required Delta tables; the target builds/runs Spark workers in the Java 17 API container.
- **Missing Gold data:** run `python -m pipeline.pipeline_dag` before starting the API or dashboard.
- **Make on Windows:** run from Git Bash with GNU Make installed, or invoke the documented `python -m ...` commands directly.
