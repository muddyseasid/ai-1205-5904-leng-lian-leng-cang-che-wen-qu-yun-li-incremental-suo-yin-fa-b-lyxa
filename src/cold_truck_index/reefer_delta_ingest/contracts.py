"""Public contracts for dual-zone reefer capacity delta ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


VALID_OPS = frozenset({"UPSERT", "TOMBSTONE"})
VALID_ZONES = frozenset({"FREEZER_M18", "CHILLER_P2"})


@dataclass(frozen=True)
class ThermalZoneSpec:
    """Operating envelope for a reefer thermal compartment."""

    zone_type: str
    label: str
    target_temp_c: float
    min_temp_c: float
    max_temp_c: float
    min_compressor_bar: float


@dataclass(frozen=True)
class HalfOpenWindow:
    """Half-open dispatch operating interval [start_ts, end_ts)."""

    start_ts: float
    end_ts: float
    start_iso: str
    end_iso: str

    def contains_ts(self, ts: float) -> bool:
        """Return True iff ts falls inside [start_ts, end_ts)."""
        return self.start_ts <= ts < self.end_ts

    def overlaps(self, other: HalfOpenWindow) -> bool:
        """Return True iff two half-open intervals have positive intersection."""
        return max(self.start_ts, other.start_ts) < min(self.end_ts, other.end_ts)

    def duration_seconds(self) -> float:
        """Return positive duration of the window in seconds."""
        return self.end_ts - self.start_ts

    def to_dict(self) -> dict[str, Any]:
        """Serialize interval boundaries."""
        return {
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "start_iso": self.start_iso,
            "end_iso": self.end_iso,
        }


@dataclass(frozen=True)
class ReeferDeltaRecord:
    """Validated dual-zone capacity delta record."""

    event_id: str
    seq_no: int
    op: str
    truck_id: str
    plate_no: str
    corridor: str
    origin_hub: str
    dest_hub: str
    zone_type: str
    temp_c: float
    compressor_bar: float
    capacity_kg: float
    available_kg: float
    distance_km: float
    window: HalfOpenWindow
    unit_model: str
    tags: tuple[str, ...] = ()

    @property
    def composite_key(self) -> str:
        """Unique key per truck and thermal compartment (vehicle-zone weighting unit)."""
        return f"{self.truck_id}::{self.zone_type}"

    @property
    def shift_key(self) -> str:
        """Unique key for one dispatched shift: same truck + zone + one half-open window.

        Two adjacent shifts of the same truck/zone (e.g. an early and a noon departure
        published in one batch) share ``composite_key`` but differ in ``shift_key``,
        so the inverted index can hold and retrieve every shift independently.
        """
        return (
            f"{self.truck_id}::{self.zone_type}"
            f"@{self.window.start_iso}/{self.window.end_iso}"
        )

    @property
    def shift_id(self) -> str:
        """Compact human-readable shift identifier built from event and window start."""
        return f"{self.event_id}@{self.window.start_iso}"

    @property
    def is_tombstone(self) -> bool:
        """Return True if this delta logically deletes capacity."""
        return self.op == "TOMBSTONE"

    def to_dict(self) -> dict[str, Any]:
        """Serialize validated delta into a JSON-safe dictionary."""
        return {
            "event_id": self.event_id,
            "seq_no": self.seq_no,
            "op": self.op,
            "truck_id": self.truck_id,
            "plate_no": self.plate_no,
            "corridor": self.corridor,
            "origin_hub": self.origin_hub,
            "dest_hub": self.dest_hub,
            "zone_type": self.zone_type,
            "temp_c": self.temp_c,
            "compressor_bar": self.compressor_bar,
            "capacity_kg": self.capacity_kg,
            "available_kg": self.available_kg,
            "distance_km": self.distance_km,
            "window_start": self.window.start_iso,
            "window_end": self.window.end_iso,
            "unit_model": self.unit_model,
            "tags": list(self.tags),
        }


@dataclass(frozen=True)
class DeltaRejectItem:
    """Structured rejection entry for invalid or out-of-envelope deltas."""

    event_id: str
    truck_id: str
    reason_code: str
    detail: str

    def to_dict(self) -> dict[str, str]:
        """Serialize rejection metadata."""
        return {
            "event_id": self.event_id,
            "truck_id": self.truck_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class DeltaBatchResult:
    """Ingest output separating accepted deltas and rejected records."""

    accepted: tuple[ReeferDeltaRecord, ...] = field(default_factory=tuple)
    rejected: tuple[DeltaRejectItem, ...] = field(default_factory=tuple)

    @property
    def accepted_capacity_kg(self) -> float:
        """Sum of available_kg across accepted non-tombstone records."""
        return round(
            sum(rec.available_kg for rec in self.accepted if not rec.is_tombstone),
            3,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize batch ingestion summary."""
        return {
            "accepted_count": len(self.accepted),
            "rejected_count": len(self.rejected),
            "accepted_capacity_kg": self.accepted_capacity_kg,
            "accepted": [item.to_dict() for item in self.accepted],
            "rejected": [item.to_dict() for item in self.rejected],
        }
