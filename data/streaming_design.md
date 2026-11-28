# PowerPulse streaming design

## Event flow

```text
smart meters / inverter gateways
  -> MQTT edge gateway (device auth, local buffering)
  -> Kafka / Redpanda: energy.telemetry.v1 (key = site_id + meter_id)
  -> Flink: validate -> deduplicate -> event-time windows -> enrich -> score
  -> bronze (immutable raw) -> silver (conformed events) -> gold (site/grid aggregates)
  -> serving API -> PowerPulse dashboard
```

This repository ships a browser-only simulation of the serving view. It does not connect to physical devices, a broker, a model service, or an operational dispatch system.

## Processing guarantees

- **Event time:** 10-second tumbling demand windows, a 30-second watermark, and a 15-minute allowed-lateness correction interval. Late-but-allowed events update the aggregate; events beyond the correction interval go to `energy.telemetry.late.v1`.
- **Idempotency:** use `(source, event_id)` as the deduplication key with a 24-hour keyed-state TTL. Preserve source partition and offset for replay and audit.
- **Ordering:** partition by meter key. Never assume a global order across devices.
- **Delivery:** source ingestion is at-least-once. Idempotent sinks and deterministic aggregate keys make retries safe. Checkpoint state and sink transaction boundaries together.
- **Replay:** retain immutable bronze events and offsets; support bounded replay by event-time range into isolated versioned outputs before promotion.
- **Schema evolution:** validate against `energy_event.schema.json`; allow additive optional fields within a major version. Incompatible changes get a new topic/schema major version.

## Quality and anomaly contracts

1. Quarantine invalid schema, unknown site, invalid unit/metric pairs, non-finite values, and negative cumulative meter deltas; include the raw payload and a machine-readable rejection reason in the dead-letter record.
2. Detect duplicate IDs, sequence gaps, timestamp skew, freshness breaches, and per-site distribution drift. Keep quality dimensions separate from physical anomalies.
3. Score demand anomalies against a site/metric/weekday/15-minute baseline. Publish score, baseline version, features, and explanation with the signal; thresholds are configurable per site.
4. Track freshness, valid-event ratio, duplicate ratio, late-event ratio, correction volume, consumer lag, and watermark delay as first-class service indicators.
5. Keep alert transitions idempotent and auditable: `open -> acknowledged -> resolved`; retain model version and source event references.

## Lakehouse tables

- **Bronze:** append-only raw envelope, partitioned by ingestion date and source; retains original payload and broker coordinates.
- **Silver:** typed, deduplicated, unit-normalized meter events, partitioned by event date and region. Corrections carry source lineage and correction reason.
- **Gold:** 1-minute and 15-minute site/grid aggregates with demand, renewable contribution, carbon intensity, coverage, late correction count, and quality score.

Use Iceberg/Delta snapshot isolation and compaction; avoid over-partitioning by high-cardinality meter IDs. Apply retention separately to raw, normalized, and aggregate layers.

## Operational SLO examples

| Indicator | Example target | Action on breach |
| --- | --- | --- |
| End-to-end event freshness | p95 under 5 seconds | inspect edge buffer, broker lag, and watermark |
| Valid event ratio | above 99.9% | quarantine bad producer/schema; alert owner |
| Consumer lag | below 2 seconds | autoscale or inspect hot partitions |
| Aggregate completeness | above 99% expected intervals | mark dashboard values as partial; backfill |
| Late correction ratio | below 0.5% | investigate device clock drift or network buffering |

These targets are design examples, not measured production guarantees.
