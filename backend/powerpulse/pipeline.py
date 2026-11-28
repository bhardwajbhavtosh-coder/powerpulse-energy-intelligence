"""Event-time processing, late-event policy, data quality, and anomaly scoring."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import math
import statistics
from typing import Any, Iterable

from .events import EnergyEvent
from .store import EventStore, _now


class EnergyPipeline:
    def __init__(self, store: EventStore, allowed_lateness: timedelta = timedelta(minutes=15), watermark_delay: timedelta = timedelta(seconds=30)) -> None:
        self.store = store
        self.allowed_lateness = allowed_lateness
        self.watermark_delay = watermark_delay

    def watermark(self) -> datetime | None:
        with self.store.connect() as conn:
            row = conn.execute("SELECT MAX(event_time) FROM silver_events").fetchone()
        if not row or not row[0]:
            return None
        return datetime.fromisoformat(row[0]) - self.watermark_delay

    def ingest(self, raw: dict[str, Any], source: str = "api") -> dict[str, Any]:
        event_id = raw.get("event_id") if isinstance(raw, dict) else None
        with self.store.connect() as conn:
            bronze_id = self.store.record_bronze(conn, str(event_id) if event_id is not None else None, raw if isinstance(raw, dict) else {"_raw": repr(raw)}, source)
            self.store.increment(conn, "received")
            try:
                event = EnergyEvent.from_dict(raw)
            except (TypeError, ValueError) as exc:
                self._dead_letter(conn, bronze_id, f"schema_validation: {exc}")
                self.store.increment(conn, "invalid")
                return {"status": "dead_letter", "bronze_id": bronze_id, "reason": str(exc)}
            if conn.execute("SELECT 1 FROM silver_events WHERE event_id=?", (event.event_id,)).fetchone():
                self.store.increment(conn, "duplicates")
                return {"status": "duplicate", "event_id": event.event_id, "bronze_id": bronze_id}
            latest = conn.execute("SELECT MAX(event_time) FROM silver_events").fetchone()[0]
            if latest:
                watermark = datetime.fromisoformat(latest) - self.watermark_delay
                if event.event_time < watermark - self.allowed_lateness:
                    self._dead_letter(conn, bronze_id, "event_time_exceeded_allowed_lateness")
                    self.store.increment(conn, "late_rejected")
                    return {"status": "dead_letter", "event_id": event.event_id, "bronze_id": bronze_id, "reason": "event_time_exceeded_allowed_lateness"}
            if event.sequence_number is not None:
                previous = conn.execute("SELECT MAX(sequence_number) FROM silver_events WHERE meter_id=?", (event.meter_id,)).fetchone()[0]
                if previous is not None and event.sequence_number > previous + 1:
                    self.store.increment(conn, "sequence_gaps", event.sequence_number - previous - 1)
            conn.execute("""INSERT INTO silver_events(event_id,event_time,ingest_time,site_id,meter_id,region,metric,value,unit,quality,sequence_number,bronze_id,processed_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""", (event.event_id,event.event_time.isoformat(),event.ingest_time.isoformat(),event.site_id,event.meter_id,event.region,event.metric,event.value,event.unit,event.quality,event.sequence_number,bronze_id,_now()))
            self.store.increment(conn, "accepted")
            self._update_gold(conn, event)
            signal = self._score_anomaly(conn, event)
            return {"status": "accepted", "event_id": event.event_id, "bronze_id": bronze_id, "anomaly": signal}

    def ingest_many(self, events: Iterable[dict[str, Any]], source: str = "batch") -> dict[str, Any]:
        results = [self.ingest(event, source=source) for event in events]
        return {"received": len(results), "accepted": sum(r["status"] == "accepted" for r in results), "duplicates": sum(r["status"] == "duplicate" for r in results), "dead_lettered": sum(r["status"] == "dead_letter" for r in results), "anomalies": sum(bool(r.get("anomaly")) for r in results), "results": results}

    def _dead_letter(self, conn, bronze_id: int, reason: str) -> None:
        conn.execute("INSERT INTO dead_letter_events(bronze_id,reason,created_at) VALUES(?,?,?)", (bronze_id,reason,_now()))

    def _update_gold(self, conn, event: EnergyEvent) -> None:
        if event.metric != "active_power":
            return
        window = event.event_time.replace(minute=(event.event_time.minute // 15) * 15, second=0, microsecond=0).isoformat()
        conn.execute("""INSERT INTO gold_site_energy_15m(window_start_utc,site_id,region,avg_demand_kw,peak_demand_kw,sample_count,corrected_sample_count,updated_at)
            SELECT ?,site_id,region,AVG(value),MAX(value),COUNT(*),SUM(CASE WHEN quality='corrected' THEN 1 ELSE 0 END),?
            FROM silver_events WHERE site_id=? AND region=? AND metric='active_power'
              AND event_time>=? AND event_time<? GROUP BY site_id,region
            ON CONFLICT(window_start_utc,site_id,region) DO UPDATE SET avg_demand_kw=excluded.avg_demand_kw,peak_demand_kw=excluded.peak_demand_kw,sample_count=excluded.sample_count,corrected_sample_count=excluded.corrected_sample_count,updated_at=excluded.updated_at""", (window,_now(),event.site_id,event.region,window,(event.event_time.replace(minute=(event.event_time.minute // 15)*15,second=0,microsecond=0)+timedelta(minutes=15)).isoformat()))

    def _score_anomaly(self, conn, event: EnergyEvent) -> dict[str, Any] | None:
        history = conn.execute("SELECT value FROM silver_events WHERE site_id=? AND metric=? AND event_id<>? ORDER BY event_time DESC LIMIT 30", (event.site_id,event.metric,event.event_id)).fetchall()
        values = [float(row[0]) for row in history]
        if len(values) < 8:
            return None
        baseline = statistics.median(values)
        mad = statistics.median(abs(value-baseline) for value in values)
        scale = 1.4826 * mad
        z_score = abs(event.value-baseline) / scale if scale > 1e-12 else (0.0 if math.isclose(event.value,baseline,rel_tol=.03,abs_tol=.001) else 4.0)
        if z_score < 3.5:
            return None
        severity = "high" if z_score >= 5 else "medium"
        explanation = f"Observed {event.value:g} {event.unit}; rolling median {baseline:.3f}, robust deviation {z_score:.2f}σ."
        conn.execute("INSERT OR IGNORE INTO anomaly_signals(event_id,site_id,region,metric,observed_value,baseline_median,robust_z_score,severity,explanation,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)", (event.event_id,event.site_id,event.region,event.metric,event.value,baseline,z_score,severity,explanation,_now()))
        self.store.increment(conn, "anomalies")
        return {"severity":severity,"robust_z_score":round(z_score,2),"baseline_median":round(baseline,3),"explanation":explanation}

    def replay_bronze(self, source_prefix: str | None = None) -> dict[str, Any]:
        with self.store.connect() as conn:
            query = "SELECT raw_json FROM bronze_events WHERE source NOT LIKE 'replay%'"
            params: tuple[Any, ...] = ()
            if source_prefix:
                query += " AND source LIKE ?"
                params = (source_prefix + "%",)
            query += " ORDER BY bronze_id"
            payloads = [json.loads(row[0]) for row in conn.execute(query, params)]
        return self.ingest_many(payloads, source="replay")
