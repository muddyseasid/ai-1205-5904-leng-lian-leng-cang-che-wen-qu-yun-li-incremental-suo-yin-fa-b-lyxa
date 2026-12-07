"""Validation logic for dual-zone thermal envelopes and half-open [start, end) windows."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

from .contracts import (
    VALID_OPS,
    DeltaRejectItem,
    HalfOpenWindow,
    ReeferDeltaRecord,
    ThermalZoneSpec,
)


class WindowValidationError(ValueError):
    """Raised when an operating time window violates half-open [start, end) invariants."""


def parse_iso_timestamp(raw_value: Any) -> tuple[float, str]:
    """Parse an ISO-8601 timestamp string into (epoch_seconds, normalized_utc_iso)."""
    if not isinstance(raw_value, str) or not raw_value.strip():
        raise WindowValidationError("timestamp must be a non-empty ISO-8601 string")
    text = raw_value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise WindowValidationError(f"invalid ISO-8601 timestamp: {raw_value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.timestamp(), dt_utc.isoformat()


def parse_half_open_window(start_raw: Any, end_raw: Any) -> HalfOpenWindow:
    """Parse and enforce half-open interval [start, end) where start < end."""
    start_ts, start_iso = parse_iso_timestamp(start_raw)
    end_ts, end_iso = parse_iso_timestamp(end_raw)
    if start_ts == end_ts:
        raise WindowValidationError(
            f"zero-length half-open window [{start_iso}, {end_iso}) is prohibited"
        )
    if start_ts > end_ts:
        raise WindowValidationError(
            f"inverted window start ({start_iso}) > end ({end_iso})"
        )
    return HalfOpenWindow(
        start_ts=start_ts,
        end_ts=end_ts,
        start_iso=start_iso,
        end_iso=end_iso,
    )


def _finite_float(raw: Any, field_name: str) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"{field_name} must be numeric")
    val = float(raw)
    if not math.isfinite(val):
        raise ValueError(f"{field_name} must be finite")
    return val


def _non_empty_str(raw: Any, field_name: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return raw.strip()


def validate_delta_payload(
    raw: dict[str, Any],
    zone_specs: dict[str, ThermalZoneSpec],
) -> tuple[ReeferDeltaRecord | None, DeltaRejectItem | None]:
    """Validate one raw capacity delta dictionary against thermal and half-open rules."""
    event_id = str(raw.get("event_id") or "unknown-event").strip()
    truck_id = str(raw.get("truck_id") or "unknown-truck").strip()

    try:
        event_id = _non_empty_str(raw.get("event_id"), "event_id")
        truck_id = _non_empty_str(raw.get("truck_id"), "truck_id")
        plate_no = _non_empty_str(raw.get("plate_no"), "plate_no")
        corridor = _non_empty_str(raw.get("corridor"), "corridor").upper()
        origin_hub = _non_empty_str(raw.get("origin_hub"), "origin_hub")
        dest_hub = _non_empty_str(raw.get("dest_hub"), "dest_hub")
        unit_model = _non_empty_str(raw.get("unit_model"), "unit_model")

        op = _non_empty_str(raw.get("op"), "op").upper()
        if op not in VALID_OPS:
            return None, DeltaRejectItem(event_id, truck_id, "INVALID_OP", f"unsupported op={op}")

        seq_raw = raw.get("seq_no")
        if isinstance(seq_raw, bool) or not isinstance(seq_raw, int) or seq_raw <= 0:
            return None, DeltaRejectItem(event_id, truck_id, "INVALID_SEQ", "seq_no must be positive int")

        zone_type = _non_empty_str(raw.get("zone_type"), "zone_type").upper()
        spec = zone_specs.get(zone_type)
        if spec is None:
            return None, DeltaRejectItem(event_id, truck_id, "UNKNOWN_ZONE", f"unsupported zone={zone_type}")

        temp_c = _finite_float(raw.get("temp_c"), "temp_c")
        compressor_bar = _finite_float(raw.get("compressor_bar"), "compressor_bar")
        capacity_kg = _finite_float(raw.get("capacity_kg"), "capacity_kg")
        available_kg = _finite_float(raw.get("available_kg"), "available_kg")
        distance_km = _finite_float(raw.get("distance_km"), "distance_km")

        if capacity_kg <= 0.0 or distance_km <= 0.0:
            return None, DeltaRejectItem(
                event_id, truck_id, "INVALID_CAPACITY", "capacity_kg and distance_km must be > 0"
            )
        if available_kg < 0.0 or available_kg > capacity_kg:
            return None, DeltaRejectItem(
                event_id,
                truck_id,
                "INVALID_AVAILABLE_KG",
                f"available_kg={available_kg} outside [0, {capacity_kg}]",
            )

        window = parse_half_open_window(raw.get("window_start"), raw.get("window_end"))

        if op == "UPSERT":
            if not (spec.min_temp_c <= temp_c <= spec.max_temp_c):
                return None, DeltaRejectItem(
                    event_id,
                    truck_id,
                    "THERMAL_EXCURSION",
                    f"{zone_type} temp_c={temp_c} outside [{spec.min_temp_c}, {spec.max_temp_c}]",
                )
            if compressor_bar < spec.min_compressor_bar:
                return None, DeltaRejectItem(
                    event_id,
                    truck_id,
                    "LOW_COMPRESSOR_PRESSURE",
                    f"compressor_bar={compressor_bar} < min={spec.min_compressor_bar}",
                )

        raw_tags = raw.get("tags") or []
        if not isinstance(raw_tags, list):
            return None, DeltaRejectItem(event_id, truck_id, "INVALID_TAGS", "tags must be a list")
        tags = tuple(str(item).strip() for item in raw_tags if str(item).strip())

        record = ReeferDeltaRecord(
            event_id=event_id,
            seq_no=seq_raw,
            op=op,
            truck_id=truck_id,
            plate_no=plate_no,
            corridor=corridor,
            origin_hub=origin_hub,
            dest_hub=dest_hub,
            zone_type=zone_type,
            temp_c=temp_c,
            compressor_bar=compressor_bar,
            capacity_kg=capacity_kg,
            available_kg=0.0 if op == "TOMBSTONE" else available_kg,
            distance_km=distance_km,
            window=window,
            unit_model=unit_model,
            tags=tags,
        )
        return record, None
    except WindowValidationError as exc:
        return None, DeltaRejectItem(event_id, truck_id, "INVALID_WINDOW", str(exc))
    except ValueError as exc:
        return None, DeltaRejectItem(event_id, truck_id, "MALFORMED_FIELD", str(exc))


def is_record_active_at(record: ReeferDeltaRecord, dispatch_iso: str) -> bool:
    """Check whether a record is active at dispatch_iso under half-open [start, end)."""
    if record.is_tombstone:
        return False
    ts, _ = parse_iso_timestamp(dispatch_iso)
    return record.window.contains_ts(ts)
