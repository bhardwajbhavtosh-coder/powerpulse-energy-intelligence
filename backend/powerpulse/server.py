"""Small dependency-free HTTP API and static dashboard server."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlparse

from .pipeline import EnergyPipeline
from .store import EventStore


class PowerPulseHandler(BaseHTTPRequestHandler):
    server_version = "PowerPulse/1.0"

    def _json(self, payload: object, status: int = 200) -> None:
        body = json.dumps(payload, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _static(self, path: str) -> None:
        root: Path = self.server.static_dir  # type: ignore[attr-defined]
        relative = "index.html" if path in ("", "/") else path.lstrip("/")
        target = (root / relative).resolve()
        if root.resolve() not in target.parents and target != root.resolve():
            self._json({"error": "not found"}, 404)
            return
        if not target.is_file():
            self._json({"error": "not found"}, 404)
            return
        content_type = {".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".json": "application/json; charset=utf-8", ".md": "text/plain; charset=utf-8"}.get(target.suffix, "application/octet-stream")
        body = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        pipeline: EnergyPipeline = self.server.pipeline  # type: ignore[attr-defined]
        store: EventStore = self.server.store  # type: ignore[attr-defined]
        if path == "/health":
            return self._json({"status": "ok", "service": "powerpulse-api", "version": "1.0.0"})
        if path == "/api/metrics":
            with store.connect() as conn:
                demand = conn.execute("SELECT SUM(avg_demand_kw) FROM gold_site_energy_15m WHERE window_start_utc=(SELECT MAX(window_start_utc) FROM gold_site_energy_15m)").fetchone()[0]
                carbon = conn.execute("SELECT value FROM silver_events WHERE metric='carbon_intensity' ORDER BY event_time DESC LIMIT 1").fetchone()
                renew = conn.execute("SELECT value FROM silver_events WHERE metric='renewable_fraction' ORDER BY event_time DESC LIMIT 1").fetchone()
                anomalies = store.counter(conn, "anomalies") - store.counter(conn, "resolved_anomalies")
            return self._json({"demand_mw": round(float(demand or 0) / 1000, 3), "carbon_intensity": round(float(carbon[0] if carbon else 0), 1), "renewable_fraction": round(float(renew[0] if renew else 0) * 100, 1), "active_anomalies": max(anomalies, 0), "source": "python-sqlite-pipeline"})
        if path == "/api/sites":
            with store.connect() as conn:
                rows = conn.execute("""SELECT g.site_id,g.region,g.avg_demand_kw,g.peak_demand_kw,g.sample_count,
                    (SELECT AVG(value) FROM silver_events s WHERE s.site_id=g.site_id AND metric='renewable_fraction' AND event_time>=g.window_start_utc AND event_time<datetime(g.window_start_utc,'+15 minutes')) AS renewable_fraction,
                    g.window_start_utc FROM gold_site_energy_15m g WHERE g.window_start_utc=(SELECT MAX(window_start_utc) FROM gold_site_energy_15m) ORDER BY g.avg_demand_kw DESC""").fetchall()
            return self._json([dict(row) for row in rows])
        if path == "/api/signals":
            with store.connect() as conn:
                rows = conn.execute("SELECT signal_id,event_id,site_id,region,metric,observed_value,baseline_median,robust_z_score,severity,explanation,created_at FROM anomaly_signals ORDER BY created_at DESC LIMIT 50").fetchall()
            return self._json([dict(row) for row in rows])
        if path == "/api/pipeline":
            with store.connect() as conn:
                counters = {row[0]: row[1] for row in conn.execute("SELECT counter_key,counter_value FROM pipeline_counters")}
                bronze = conn.execute("SELECT COUNT(*) FROM bronze_events").fetchone()[0]
                silver = conn.execute("SELECT COUNT(*) FROM silver_events").fetchone()[0]
                dead = conn.execute("SELECT COUNT(*) FROM dead_letter_events").fetchone()[0]
                dupes = counters.get("duplicates", 0)
                invalid = counters.get("invalid", 0)
                latest_ingest = conn.execute("SELECT MAX(ingest_time) FROM silver_events").fetchone()[0]
                latest_event = conn.execute("SELECT MAX(event_time) FROM silver_events").fetchone()[0]
            accepted = counters.get("accepted", 0)
            received = counters.get("received", 0)
            quality = round(100 * (received - invalid) / max(received, 1), 2)
            freshness_lag_ms = 0
            if latest_event:
                from datetime import datetime, timezone
                freshness_lag_ms = max(0, int((datetime.now(timezone.utc) - datetime.fromisoformat(latest_event)).total_seconds() * 1000))
            from datetime import datetime, timedelta, timezone
            cutoff = (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat()
            with store.connect() as conn:
                recent_events = conn.execute("SELECT COUNT(*) FROM bronze_events WHERE received_at>=?", (cutoff,)).fetchone()[0]
            watermark = pipeline.watermark()
            return self._json({"bronze_events": bronze, "silver_events": silver, "dead_letter_events": dead, "received": received, "accepted": accepted, "duplicates": dupes, "invalid": invalid, "late_rejected": counters.get("late_rejected", 0), "sequence_gaps": counters.get("sequence_gaps", 0), "anomalies": counters.get("anomalies", 0), "schema_validation_percent": quality, "ingest_events_per_second_10s": round(recent_events / 10, 2), "event_freshness_lag_ms": freshness_lag_ms, "event_watermark": watermark.isoformat() if watermark else None, "latest_ingest_time": latest_ingest})
        self._static(path)

    def do_POST(self) -> None:  # noqa: N802
        if urlparse(self.path).path != "/api/ingest":
            return self._json({"error": "not found"}, 404)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 2_000_000:
                return self._json({"error": "body size must be between 1 byte and 2 MB"}, 413)
            payload = json.loads(self.rfile.read(length))
            events = payload if isinstance(payload, list) else [payload]
            if len(events) > 5000:
                return self._json({"error": "maximum batch size is 5000 events"}, 413)
            result = self.server.pipeline.ingest_many(events, source="http")  # type: ignore[attr-defined]
            status = 202 if result["dead_lettered"] == 0 else 207
            return self._json(result, status)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._json({"error": "request body must be valid JSON"}, 400)

    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[api] {self.address_string()} - {fmt % args}")


def serve(host: str, port: int, db: str, static_dir: str) -> None:
    store = EventStore(db)
    with store.connect() as conn:
        has_events = conn.execute("SELECT 1 FROM silver_events LIMIT 1").fetchone() is not None
    if not has_events:
        from .cli import generate_batch
        seeded = EnergyPipeline(store).ingest_many(generate_batch(120), source="demo-seed")
        print(f"Seeded demo warehouse: {seeded['accepted']} events accepted.")
    server = ThreadingHTTPServer((host, port), PowerPulseHandler)
    server.store = store  # type: ignore[attr-defined]
    server.pipeline = EnergyPipeline(store)  # type: ignore[attr-defined]
    server.static_dir = Path(static_dir).resolve()  # type: ignore[attr-defined]
    print(f"PowerPulse API and dashboard: http://{host}:{port}")
    print(f"SQLite warehouse: {store.path.resolve()}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\nPowerPulse stopped.")
    finally:
        server.server_close()
