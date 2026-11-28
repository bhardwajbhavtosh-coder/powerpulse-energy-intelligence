"""SQLite bronze/silver/gold store with idempotency and quality metrics."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import sqlite3
from pathlib import Path
from typing import Any


SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS bronze_events (
  bronze_id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT,
  received_at TEXT NOT NULL,
  raw_json TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT 'api'
);
CREATE TABLE IF NOT EXISTS silver_events (
  event_id TEXT PRIMARY KEY,
  event_time TEXT NOT NULL,
  ingest_time TEXT NOT NULL,
  site_id TEXT NOT NULL,
  meter_id TEXT NOT NULL,
  region TEXT NOT NULL,
  metric TEXT NOT NULL,
  value REAL NOT NULL,
  unit TEXT NOT NULL,
  quality TEXT NOT NULL,
  sequence_number INTEGER,
  bronze_id INTEGER NOT NULL REFERENCES bronze_events(bronze_id),
  processed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_silver_time_site ON silver_events(event_time, site_id);
CREATE INDEX IF NOT EXISTS ix_silver_metric_time ON silver_events(metric, event_time);
CREATE TABLE IF NOT EXISTS dead_letter_events (
  dead_letter_id INTEGER PRIMARY KEY AUTOINCREMENT,
  bronze_id INTEGER NOT NULL REFERENCES bronze_events(bronze_id),
  reason TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS gold_site_energy_15m (
  window_start_utc TEXT NOT NULL,
  site_id TEXT NOT NULL,
  region TEXT NOT NULL,
  avg_demand_kw REAL NOT NULL,
  peak_demand_kw REAL NOT NULL,
  sample_count INTEGER NOT NULL,
  corrected_sample_count INTEGER NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(window_start_utc, site_id, region)
);
CREATE TABLE IF NOT EXISTS anomaly_signals (
  signal_id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE REFERENCES silver_events(event_id),
  site_id TEXT NOT NULL,
  region TEXT NOT NULL,
  metric TEXT NOT NULL,
  observed_value REAL NOT NULL,
  baseline_median REAL NOT NULL,
  robust_z_score REAL NOT NULL,
  severity TEXT NOT NULL,
  explanation TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_counters (
  counter_key TEXT PRIMARY KEY,
  counter_value INTEGER NOT NULL DEFAULT 0
);
"""


class EventStore:
    def __init__(self, path: str | Path = "data/powerpulse.db") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _initialize(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA)

    def increment(self, conn: sqlite3.Connection, key: str, amount: int = 1) -> None:
        conn.execute("INSERT INTO pipeline_counters(counter_key,counter_value) VALUES(?,?) ON CONFLICT(counter_key) DO UPDATE SET counter_value=counter_value+excluded.counter_value", (key, amount))

    def record_bronze(self, conn: sqlite3.Connection, event_id: str | None, raw: dict[str, Any], source: str) -> int:
        cur = conn.execute("INSERT INTO bronze_events(event_id,received_at,raw_json,source) VALUES(?,?,?,?)", (event_id, _now(), json.dumps(raw, separators=(",", ":"), sort_keys=True, allow_nan=False), source))
        return int(cur.lastrowid)

    @staticmethod
    def counter(conn: sqlite3.Connection, key: str) -> int:
        row = conn.execute("SELECT counter_value FROM pipeline_counters WHERE counter_key=?", (key,)).fetchone()
        return int(row[0]) if row else 0


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
