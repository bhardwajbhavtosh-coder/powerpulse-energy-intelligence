"""Command line interface for ingesting, simulating, replaying, and serving data."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sys
import time
from typing import Any
from uuid import uuid4

from .pipeline import EnergyPipeline
from .server import serve
from .store import EventStore


SITES = [("RIVERSIDE-01", "western", .78), ("HARBOR-02", "coastal", 1.24), ("EASTSIDE-03", "central", .43), ("MERIDIAN-04", "western", .35)]


def make_event(site_id: str, region: str, metric: str, value: float, index: int, event_time: datetime | None = None) -> dict[str, Any]:
    stamp = (event_time or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    return {"event_id": str(uuid4()), "schema_version": "1.0.0", "event_time": stamp, "ingest_time": datetime.now(timezone.utc).isoformat(), "site_id": site_id, "meter_id": f"{site_id}-METER-01", "region": region, "metric": metric, "value": round(value, 4), "unit": {"active_power": "kW", "carbon_intensity": "gCO2/kWh", "renewable_fraction": "fraction"}[metric], "quality": "measured", "sequence_number": index}


def generate_batch(count: int, seed: int = 42) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    events = []
    for i in range(count):
        site, region, baseline = SITES[i % len(SITES)]
        slot = i // len(SITES)
        when = now - timedelta(seconds=(count // len(SITES) - slot) * 10)
        load = baseline * 1000 + rng.gauss(0, baseline * 35)
        if site == "MERIDIAN-04" and slot == max(1, count // 12):
            load *= 1.65
        events.append(make_event(site, region, "active_power", max(0, load), slot, when))
        if i % 4 == 0:
            events.append(make_event(site, region, "carbon_intensity", 218 + rng.gauss(0, 7), slot, when))
            events.append(make_event(site, region, "renewable_fraction", min(1, max(0, .64 + rng.gauss(0, .035))), slot, when))
    return sorted(events, key=lambda event: event["event_time"])


def _print_json(value: object) -> None:
    print(json.dumps(value, indent=2, allow_nan=False))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="powerpulse", description="PowerPulse streaming energy data platform")
    parser.add_argument("--db", default="data/powerpulse.db", help="SQLite warehouse path (default: data/powerpulse.db)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="Initialize the local SQLite warehouse")
    serve_cmd = commands.add_parser("serve", help="Run the dashboard and HTTP API")
    serve_cmd.add_argument("--host", default="127.0.0.1")
    serve_cmd.add_argument("--port", type=int, default=8000)
    serve_cmd.add_argument("--static-dir", default=".")
    sim = commands.add_parser("simulate", help="Generate deterministic sample meter telemetry")
    sim.add_argument("--count", type=int, default=120, help="Number of power readings")
    sim.add_argument("--interval", type=float, default=0, help="Seconds between events; 0 runs a bounded backfill")
    sim.add_argument("--seed", type=int, default=42)
    ingest = commands.add_parser("ingest", help="Ingest newline-delimited JSON events")
    ingest.add_argument("file", type=Path)
    replay = commands.add_parser("replay", help="Replay immutable bronze events (idempotent by default)")
    replay.add_argument("--reset-derived", action="store_true", help="Rebuild silver/gold/DLQ from bronze for a full replay")
    commands.add_parser("report", help="Print pipeline quality and storage counts")
    publish = commands.add_parser("publish-kafka", help="Publish generated telemetry to Kafka or Redpanda (optional extra)")
    publish.add_argument("--brokers", default="localhost:19092")
    publish.add_argument("--topic", default="energy.telemetry.v1")
    publish.add_argument("--count", type=int, default=120)
    publish.add_argument("--seed", type=int, default=42)
    consume = commands.add_parser("consume-kafka", help="Consume Kafka telemetry into the local warehouse")
    consume.add_argument("--brokers", default="localhost:19092")
    consume.add_argument("--topic", default="energy.telemetry.v1")
    consume.add_argument("--group-id", default="powerpulse-local-v1")
    consume.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args(argv)
    store = EventStore(args.db)
    pipeline = EnergyPipeline(store)
    if args.command == "publish-kafka":
        from .kafka_adapter import publish_events
        if args.count < 1 or args.count > 1_000_000:
            parser.error("--count must be between 1 and 1,000,000")
        delivered = publish_events(generate_batch(args.count, args.seed), args.brokers, args.topic)
        _print_json({"topic": args.topic, "delivered": delivered})
        return 0
    if args.command == "consume-kafka":
        from .kafka_adapter import consume_events
        consume_events(pipeline, args.brokers, args.topic, args.group_id, args.from_beginning)
        return 0
    if args.command == "init":
        print(f"Initialized warehouse at {store.path.resolve()}")
        return 0
    if args.command == "serve":
        serve(args.host, args.port, args.db, args.static_dir)
        return 0
    if args.command == "simulate":
        if args.count < 1 or args.count > 1_000_000:
            parser.error("--count must be between 1 and 1,000,000")
        events = generate_batch(args.count, args.seed)
        if args.interval > 0:
            totals = {"received": 0, "accepted": 0, "duplicates": 0, "dead_lettered": 0, "anomalies": 0}
            for event in events:
                result = pipeline.ingest_many([event], source="simulator")
                for key in totals:
                    totals[key] += result[key]
                time.sleep(args.interval)
            _print_json(totals)
        else:
            _print_json(pipeline.ingest_many(events, source="simulator"))
        return 0
    if args.command == "ingest":
        events = []
        with args.file.open(encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    print(f"Invalid JSON on line {line_number}: {exc}", file=sys.stderr)
                    return 2
        _print_json(pipeline.ingest_many(events, source=f"file:{args.file.name}"))
        return 0
    if args.command == "replay":
        if args.reset_derived:
            with store.connect() as conn:
                conn.execute("DELETE FROM anomaly_signals")
                conn.execute("DELETE FROM gold_site_energy_15m")
                conn.execute("DELETE FROM dead_letter_events")
                conn.execute("DELETE FROM silver_events")
                conn.execute("DELETE FROM pipeline_counters")
            print("Rebuilding derived tables from bronze…")
        _print_json(pipeline.replay_bronze())
        return 0
    if args.command == "report":
        with store.connect() as conn:
            rows = {table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for table in ("bronze_events", "silver_events", "dead_letter_events", "gold_site_energy_15m", "anomaly_signals")}
            counters = {row[0]: row[1] for row in conn.execute("SELECT counter_key,counter_value FROM pipeline_counters")}
        _print_json({"warehouse": str(store.path.resolve()), "tables": rows, "counters": counters})
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
