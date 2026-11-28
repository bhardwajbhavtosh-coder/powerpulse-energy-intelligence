# PowerPulse — Real-time Energy Intelligence

PowerPulse is an energy operations control room featuring live telemetry, anomaly detection, carbon-aware dispatch, and streaming pipeline observability.

## Run

Open `index.html` in a modern browser. The dashboard uses deterministic simulated meter events and requires no API keys or services.

## Data engineering architecture

The demo models an event-driven pipeline: meter sources, event-time watermarking, late-event handling, schema validation, deduplication, windowed aggregates, anomaly scoring, and a dead-letter queue. A production deployment can use MQTT and Kafka or Redpanda for ingest, Flink for stateful event-time processing, Iceberg on object storage for bronze/silver/gold lakehouse tables, and a serving API for dashboards. The UI surfaces throughput, consumer lag, watermark, quality, and pipeline health.
