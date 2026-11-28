"""Versioned energy-event contract and validation."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import math
from typing import Any
from uuid import UUID


METRIC_UNITS = {
    "active_power": {"kW"},
    "energy_import": {"kWh"},
    "energy_export": {"kWh"},
    "voltage": {"V"},
    "carbon_intensity": {"gCO2/kWh"},
    "renewable_fraction": {"fraction"},
}
REGIONS = {"western", "coastal", "central"}
QUALITIES = {"measured", "estimated", "corrected"}


@dataclass(frozen=True, slots=True)
class EnergyEvent:
    event_id: str
    schema_version: str
    event_time: datetime
    ingest_time: datetime
    site_id: str
    meter_id: str
    region: str
    metric: str
    value: float
    unit: str
    quality: str
    sequence_number: int | None = None
    source_partition: int | None = None
    source_offset: int | None = None
    metadata: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "EnergyEvent":
        if not isinstance(raw, dict):
            raise ValueError("event must be a JSON object")
        required = {"event_id", "schema_version", "event_time", "ingest_time", "site_id", "meter_id", "region", "metric", "value", "unit", "quality"}
        allowed = required | {"sequence_number", "source_partition", "source_offset", "metadata"}
        missing = sorted(required - raw.keys())
        if missing:
            raise ValueError("missing required fields: " + ", ".join(missing))
        extra = sorted(raw.keys() - allowed)
        if extra:
            raise ValueError("unknown fields: " + ", ".join(extra))
        if raw["schema_version"] != "1.0.0":
            raise ValueError("unsupported schema_version; expected 1.0.0")
        try:
            event_id = str(UUID(str(raw["event_id"])))
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("event_id must be a UUID") from exc
        event_time = _parse_time(raw["event_time"], "event_time")
        ingest_time = _parse_time(raw["ingest_time"], "ingest_time")
        site_id, meter_id = str(raw["site_id"]).strip(), str(raw["meter_id"]).strip()
        if not site_id or not meter_id:
            raise ValueError("site_id and meter_id must not be empty")
        region, metric, unit, quality = (str(raw[k]) for k in ("region", "metric", "unit", "quality"))
        if region not in REGIONS:
            raise ValueError(f"unknown region: {region}")
        if metric not in METRIC_UNITS:
            raise ValueError(f"unknown metric: {metric}")
        if unit not in METRIC_UNITS[metric]:
            raise ValueError(f"unit {unit!r} is invalid for metric {metric!r}")
        if quality not in QUALITIES:
            raise ValueError(f"unknown quality: {quality}")
        if isinstance(raw["value"], bool):
            raise ValueError("value must be numeric, not boolean")
        try:
            value = float(raw["value"])
        except (TypeError, ValueError) as exc:
            raise ValueError("value must be numeric") from exc
        if not math.isfinite(value):
            raise ValueError("value must be finite")
        if metric in {"active_power", "energy_import", "energy_export", "carbon_intensity", "voltage"} and value < 0:
            raise ValueError(f"{metric} cannot be negative")
        if metric == "renewable_fraction" and not 0 <= value <= 1:
            raise ValueError("renewable_fraction must be between 0 and 1")
        sequence = _optional_nonnegative_int(raw, "sequence_number")
        partition = _optional_nonnegative_int(raw, "source_partition")
        offset = _optional_nonnegative_int(raw, "source_offset")
        metadata = raw.get("metadata", {})
        if not isinstance(metadata, dict):
            raise ValueError("metadata must be an object")
        return cls(event_id, "1.0.0", event_time, ingest_time, site_id, meter_id, region, metric, value, unit, quality, sequence, partition, offset, metadata)


def _parse_time(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be an ISO-8601 string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _optional_nonnegative_int(raw: dict[str, Any], key: str) -> int | None:
    value = raw.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{key} must be a non-negative integer")
    return value
