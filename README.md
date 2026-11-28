# PowerPulse — Real-Time Energy Intelligence

PowerPulse is a runnable, end-to-end data engineering demo for energy telemetry. It pairs a live operations dashboard with a Python ingestion and processing service, a persistent SQLite warehouse, anomaly signals, and replayable event history. It runs locally with **Python 3.11+ and no third-party runtime dependencies**.

> The included meter readings are simulated. This project does not connect to real meters or control grid equipment.

## Start the full project

From the repository root, open PowerShell, Terminal, or a shell:

```bash
python --version
python -m backend.powerpulse.cli init
python -m backend.powerpulse.cli serve
```

Open **http://127.0.0.1:8000**. The first start seeds an illustrative dataset into `data/powerpulse.db`; the dashboard then reads demand, carbon, renewable mix, site aggregates, and pipeline health from the Python API. The API and dashboard share the same origin. Press `Ctrl+C` to stop.

Want a fresh local virtual environment? `python -m venv .venv`, activate it, then optionally run `python -m pip install -e .` to install the `powerpulse` CLI. Without installing, the `python -m backend.powerpulse.cli ...` commands above work directly from the project root.

## Data-engineering features

- **Bronze → silver → gold:** immutable raw envelopes and broker coordinates; validated, typed, deduplicated silver events; incrementally maintained 15-minute site demand aggregates.
- **Event-time semantics:** UTC timestamps, a 30-second watermark delay, 15-minute allowed lateness, and dead-letter routing for records beyond the correction window.
- **Quality contracts:** versioned event schema, required-field and unit validation, finite numeric values, timestamp time-zone checks, sequence metadata, and counters for invalid, duplicate, and late events.
- **Idempotency and recovery:** event UUID primary key in silver; retries are safe; bronze retains every attempt; replay can rebuild derived tables without discarding raw input.
- **Anomaly detection:** rolling median and median absolute deviation (robust Z-score) per site and metric, with explained severity and baseline stored alongside each signal.
- **Operational API:** health, aggregate metrics, site windows, anomaly signals, pipeline counters, and a bounded batch-ingest endpoint.
- **Local persistence:** SQLite WAL mode, foreign keys, time-oriented indexes, and a database file that is ignored by Git.
- **Reproducible deployment:** standard-library-only service and Docker Compose option.

## CLI cookbook

```bash
# Generate a bounded deterministic batch (also creates an illustrative anomaly)
python -m backend.powerpulse.cli simulate --count 120

# Send generated meter events over time
python -m backend.powerpulse.cli simulate --count 40 --interval 0.5

# Ingest one JSON object per line
python -m backend.powerpulse.cli ingest data/sample_events.jsonl

# Inspect bronze/silver/gold, dead-letter, and anomaly counts
python -m backend.powerpulse.cli report

# Reprocess bronze safely; existing event IDs are recognized as duplicates
python -m backend.powerpulse.cli replay

# Rebuild silver, gold, signals, and dead-letter records from retained bronze
python -m backend.powerpulse.cli replay --reset-derived
```

`--db path/to/file.db` can precede any command to choose a separate warehouse. `simulate --seed N` makes generated values reproducible. A source event can include `source_partition` and `source_offset` for broker lineage.

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Service and version health |
| `GET` | `/api/metrics` | Current demand, carbon intensity, renewable share, and anomaly count |
| `GET` | `/api/sites` | Latest site-level 15-minute aggregates |
| `GET` | `/api/signals` | Recent scored anomaly signals and explanations |
| `GET` | `/api/pipeline` | Layer counts, quality ratio, late events, lag, and watermark |
| `POST` | `/api/ingest` | One event or a JSON array of up to 5,000 events |

Example ingest request:

```bash
curl -X POST http://127.0.0.1:8000/api/ingest \
  -H "Content-Type: application/json" \
  --data-binary @data/sample_event.json
```

`/api/ingest` responds with `202` when the batch is accepted, or `207` if one or more records are sent to the dead-letter table. Invalid records remain inspectable in bronze with a machine-readable rejection reason. This local demo API is intentionally unauthenticated; keep it bound to localhost and do not expose it to the public internet.

## Event contract and storage

The event contract lives in [`data/energy_event.schema.json`](data/energy_event.schema.json); processing policy and SLO examples are in [`data/streaming_design.md`](data/streaming_design.md). The Python service performs equivalent runtime validation and uses three compatible units per metric. Sample NDJSON is in [`data/sample_events.jsonl`](data/sample_events.jsonl).

The Python runtime writes `bronze_events`, `silver_events`, `dead_letter_events`, `gold_site_energy_15m`, `anomaly_signals`, and `pipeline_counters`. The SQL file in `sql/` is an illustrative warehouse/dbt-style model for a production silver source, while SQLite gold aggregates are maintained directly by the running pipeline.

## Run with Docker

```bash
docker compose up --build
```

Open **http://127.0.0.1:8000**. The named volume `powerpulse-data` retains the SQLite warehouse across container restarts.

## Production architecture path

The local service is deliberately executable without a cloud account. The production design maps the same contract and processing rules to MQTT/edge buffering → Kafka or Redpanda → Flink event-time jobs → Iceberg bronze/silver/gold tables → a secured serving API. See [`data/streaming_design.md`](data/streaming_design.md) for partitioning, replay, schema evolution, quality contracts, and SLO guidance. Production infrastructure and credentials are not bundled here.
