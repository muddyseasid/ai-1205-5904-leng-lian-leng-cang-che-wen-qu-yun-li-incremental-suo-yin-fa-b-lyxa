"""Public contracts for immutable reefer segment packing and compaction."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord


@dataclass(frozen=True)
class WindowConflict:
    """Represents an overlapping operating window conflict for the same truck and zone."""

    composite_key: str
    kept_event_id: str
    conflicting_event_id: str
    kept_window: tuple[str, str]
    conflicting_window: tuple[str, str]

    def to_dict(self) -> dict[str, Any]:
        """Serialize conflict details."""
        return {
            "composite_key": self.composite_key,
            "kept_event_id": self.kept_event_id,
            "conflicting_event_id": self.conflicting_event_id,
            "kept_window": list(self.kept_window),
            "conflicting_window": list(self.conflicting_window),
        }


@dataclass(frozen=True)
class ImmutableSegment:
    """Immutable packed segment containing active records and surviving tombstones."""

    segment_id: str
    epoch_id: int
    tier: str
    records: tuple[ReeferDeltaRecord, ...]
    tombstones: dict[str, int] = field(default_factory=dict)
    min_seq_no: int = 0
    max_seq_no: int = 0
    checksum: str = ""

    @property
    def active_count(self) -> int:
        """Number of active non-tombstone records in the segment."""
        return sum(1 for rec in self.records if not rec.is_tombstone)

    @property
    def tombstone_count(self) -> int:
        """Number of logical tombstone markers retained in the segment."""
        return len(self.tombstones)

    @property
    def total_available_kg(self) -> float:
        """Total available payload across active records in this segment."""
        return round(
            sum(rec.available_kg for rec in self.records if not rec.is_tombstone),
            3,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize immutable segment for WAL storage and inspection."""
        return {
            "segment_id": self.segment_id,
            "epoch_id": self.epoch_id,
            "tier": self.tier,
            "active_count": self.active_count,
            "tombstone_count": self.tombstone_count,
            "total_available_kg": self.total_available_kg,
            "min_seq_no": self.min_seq_no,
            "max_seq_no": self.max_seq_no,
            "checksum": self.checksum,
            "tombstones": dict(self.tombstones),
            "records": [rec.to_dict() for rec in self.records],
        }


@dataclass(frozen=True)
class CompactionReport:
    """Result of compacting multiple immutable segments and incremental deltas."""

    segment: ImmutableSegment
    suppressed_resurrections: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[WindowConflict, ...] = field(default_factory=tuple)
    dropped_stale_events: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize compaction metrics and conflict audit."""
        return {
            "segment_id": self.segment.segment_id,
            "epoch_id": self.segment.epoch_id,
            "tier": self.segment.tier,
            "active_count": self.segment.active_count,
            "tombstone_count": self.segment.tombstone_count,
            "total_available_kg": self.segment.total_available_kg,
            "checksum": self.segment.checksum,
            "suppressed_resurrections": list(self.suppressed_resurrections),
            "dropped_stale_events": list(self.dropped_stale_events),
            "conflicts": [c.to_dict() for c in self.conflicts],
        }


def compute_segment_checksum(
    records: tuple[ReeferDeltaRecord, ...],
    tombstones: dict[str, int],
) -> str:
    """Compute canonical SHA-256 digest of segment records and tombstone map."""
    canonical = {
        "records": [rec.to_dict() for rec in records],
        "tombstones": sorted(tombstones.items()),
    }
    encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
