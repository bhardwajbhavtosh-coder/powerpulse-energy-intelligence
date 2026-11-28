# PowerPulse — Real-Time Energy Intelligence

PowerPulse is a runnable data engineering project for energy telemetry. It pairs an operations dashboard with a Python event pipeline, SQLite bronze/silver/gold warehouse, anomaly signals, event-time handling, replay, REST endpoints, and optional Kafka/Redpanda integration. The core app uses Python 3.11+ and the standard library; Kafka support is an optional extra.

> Meter readings are simulated. The demo does not connect to physical meters or control grid equipment.

## Run the application

From the project root:

```bash
python --version
python -m backend.powerpulse.cli init
python -m backend.powerpulse.cli serve
```

Open **http://127.0.0.1:8000**. The server seeds an example dataset when the warehouse is empty. The dashboard reads metrics and pipeline health from the local Python API; the API also exposes site aggregates and anomaly signals. The browser falls back to its built-in telemetry simulation if opened directly as a file. Press `Ctrl+C` to stop the server.

To watch new meter events update the dashboard, use a second terminal from the project root:

```bash
python -m backend.powerpulse.cli simulate --count 40 --interval 0.5
```

Each event is validated, persisted, aggregated, and made available through the API. No pip install or cloud credentials are needed for the local pipeline.

## Data engineering features

- **Bronze → silver → gold:** bronze stores every raw attempt and its source; silver holds validated and deduplicated typed events; gold contains incrementally maintained 15-minute site demand aggregates.
- **Event time:** timestamps normalize to UTC; processing uses a 30-second watermark delay and 15-minute allowed lateness. Beyond-window events go to the dead-letter table; allowed late events correct aggregates.
- **Data quality:** versioned schema contract, strict fields and units, timestamp/time-zone checks, finite numeric values, sequence-gap counters, duplicate detection, and dead-letter reasons.
- **Idempotency and replay:** event UUID primary key in silver; bronze remains append-only. Replay is safe by default, and `--reset-derived` rebuilds derived tables from retained raw events.
- **Anomaly detection:** per-site/per-metric rolling median and median absolute deviation (robust Z-score) with severity and human-readable explanation.
- **Kafka adapter:** optional Kafka/Redpanda producer and consumer, partition keys by meter, manual offset commit after durable processing, and broker coordinates recorded in silver.
- **Operations:** bounded batch-ingest API, 10-second ingest rate, event freshness age, quality ratio, watermark, and layer counts.
- **Local durability:** SQLite WAL, foreign keys, indexes, database ignored by Git, and Docker Compose volume persistence.

## CLI cookbook

```bash
# Initialize the local SQLite warehouse
python -m backend.powerpulse.cli init

# Create a deterministic batch, including a demo demand spike
python -m backend.powerpulse.cli simulate --count 120 --seed 42

# Run a paced local telemetry simulation
python -m backend.powerpulse.cli simulate --count 40 --interval 0.5

# Ingest newline-delimited event JSON (update sample timestamps to current UTC first)
python -m backend.powerpulse.cli ingest data/sample_events.jsonl

# Inspect pipeline and table counts
python -m backend.powerpulse.cli report

# Replay original bronze inputs; already processed IDs are harmless duplicates
python -m backend.powerpulse.cli replay

# Rebuild silver, gold, anomaly, and dead-letter tables from bronze
python -m backend.powerpulse.cli replay --reset-derived
```

Add `--db path/to/file.db` **before** a subcommand to use a separate warehouse. `simulate --seed N` makes generated values repeatable.

## Optional Kafka / Redpanda

Point the adapter at a running Kafka-compatible broker. Install the optional client:

```bash
python -m pip install -e ".[kafka]"
```

Start the consumer first, then publish generated events from a second terminal:

```bash
python -m backend.powerpulse.cli consume-kafka --brokers localhost:9092 --topic energy.telemetry.v1 --from-beginning
python -m backend.powerpulse.cli publish-kafka --brokers localhost:9092 --topic energy.telemetry.v1 --count 120
```

The consumer uses at-least-once delivery with manual commit after each event is saved to silver or dead-letter storage. UUID deduplication makes redelivery safe. Configure broker TLS/SASL and ACLs for a real deployment; these local examples assume a trusted development broker.

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Service health and version |
| `GET` | `/api/metrics` | Current aggregate demand, carbon intensity, renewable share, anomaly count |
| `GET` | `/api/sites` | Latest site-level 15-minute aggregate windows |
| `GET` | `/api/signals` | Recent anomaly scores and explanations |
| `GET` | `/api/pipeline` | Layer counts, quality, event freshness, ingest rate, and watermark |
| `POST` | `/api/ingest` | One event or up to 5,000 JSON events |

The ingest API responds `202` if the whole batch is processed or `207` if some records are dead-lettered. Invalid payloads remain in bronze with a rejection reason. The local API has no authentication; keep it bound to localhost and do not expose it to the public internet.

## Data contract and warehouse

The event JSON Schema is at [`data/energy_event.schema.json`](data/energy_event.schema.json); stream semantics and SLO examples are in [`data/streaming_design.md`](data/streaming_design.md). Sample NDJSON is in [`data/sample_events.jsonl`](data/sample_events.jsonl); update its example timestamps to current UTC before ingestion so they fall within the configured lateness window.

SQLite stores `bronze_events`, `silver_events`, `dead_letter_events`, `gold_site_energy_15m`, `anomaly_signals`, and `pipeline_counters`. The SQL model in `sql/` illustrates a production warehouse/dbt transformation; local gold aggregates are maintained directly by the Python pipeline.

## Docker

```bash
docker compose up --build
```

Open **http://127.0.0.1:8000**. The named `powerpulse-data` volume retains the SQLite database across restarts.

## Production architecture path

The local implementation is executable without external infrastructure. A production evolution maps the same event contract to MQTT/edge buffering → Kafka or Redpanda → Flink event-time jobs → Iceberg bronze/silver/gold tables → a secured serving API. See [`data/streaming_design.md`](data/streaming_design.md) for partitioning, replay, schema evolution, data quality, and SLO guidance. This repository does not provision those production services.
