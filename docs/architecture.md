# Architecture

The platform has a batch path for the January 2024 source files, a query/index path for the Gold tables, and an optional Kafka micro-batch path. FastAPI serves both the static browser dashboard and the `/ask` RAG endpoint.

```mermaid
flowchart LR
  tripFile[Yellow Taxi Parquet] --> bronze[Delta Bronze trips]
  zoneFile[Taxi zone CSV] --> bronzeZones[Delta Bronze zones]
  bronze --> silver[Filtered and enriched Delta Silver]
  bronzeZones --> silver
  silver --> validation[Great Expectations sample]
  validation --> gold[Five Delta Gold tables with stable row IDs]
  gold --> duckdb[DuckDB Arrow-backed views]
  gold --> embed[Per-row summaries and normalized BGE vectors]
  embed --> qdrant[Qdrant cosine collection]
  browser[Browser] --> app[FastAPI static dashboard]
  app --> dashData[Dashboard aggregates]
  dashData --> duckdb
  app --> ask[POST /ask]
  ask --> duckdb
  ask --> qdrant
  ask --> ollama[Ollama LLM]
  tripFile --> producer[Bounded Arrow Kafka producer]
  producer --> topic[Kafka trips topic]
  topic --> consumer[Spark micro-batch consumer]
  consumer --> bronze
  consumer --> silver
  consumer --> gold
  consumer --> qdrant
```

The batch orchestrator downloads missing inputs, invokes the Bronze/Silver/validation/Gold ETL, and indexes Gold rows only after Silver validation succeeds. The streaming consumer appends incoming source events, applies the same Silver transform and batch-level schema/range/set checks, merges aggregates for affected grouping keys, upserts supported Gold summaries, and commits Kafka offsets after processing.

The single-node Kafka KRaft broker is enabled only by the `streaming` Compose profile and does not require ZooKeeper. MinIO is provisioned for local experimentation and bucket initialization, but the current ETL uses local paths rather than object storage.
