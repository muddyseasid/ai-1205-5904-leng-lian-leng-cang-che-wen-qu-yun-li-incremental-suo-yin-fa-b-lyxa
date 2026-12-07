"""Public contracts for thermal-zone, payload-bucket, and corridor inverted index."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord


def capacity_bucket_for_kg(available_kg: float) -> str:
    """Map available cargo mass into coarse inverted index capacity buckets."""
    if available_kg <= 0.0:
        return "EMPTY"
    if available_kg < 3000.0:
        return "LIGHT_0_3T"
    if available_kg < 8000.0:
        return "MEDIUM_3_8T"
    if available_kg < 14000.0:
        return "HEAVY_8_14T"
    return "MEGA_14T_PLUS"


@dataclass(frozen=True)
class IndexedReeferDoc:
    """Normalized document stored in an immutable generation inverted index."""

    doc_key: str
    record: ReeferDeltaRecord
    capacity_bucket: str
    tokens: tuple[str, ...]
    term_freqs: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        """Serialize indexed document metadata."""
        return {
            "doc_key": self.doc_key,
            "capacity_bucket": self.capacity_bucket,
            "tokens": list(self.tokens),
            "term_freqs": dict(self.term_freqs),
            "record": self.record.to_dict(),
        }


@dataclass(frozen=True)
class ZoneInvertedSnapshot:
    """Immutable inverted index view pinned to an epoch_id and config_hash."""

    epoch_id: int
    config_hash: str
    docs: dict[str, IndexedReeferDoc] = field(default_factory=dict)
    zone_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    corridor_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    bucket_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    term_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    doc_freq: dict[str, int] = field(default_factory=dict)
    avg_doc_len: float = 0.0

    @property
    def active_doc_count(self) -> int:
        """Number of active non-tombstone capacity entries in this snapshot."""
        return len(self.docs)

    @property
    def total_available_kg(self) -> float:
        """Total available payload across all indexed active documents."""
        return round(sum(doc.record.available_kg for doc in self.docs.values()), 3)

    def to_postings_dict(self) -> dict[str, Any]:
        """Serialize inverted postings summary for WAL persistence."""
        return {
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "active_doc_count": self.active_doc_count,
            "total_available_kg": self.total_available_kg,
            "avg_doc_len": round(self.avg_doc_len, 4),
            "zone_postings": {k: list(v) for k, v in self.zone_postings.items()},
            "corridor_postings": {k: list(v) for k, v in self.corridor_postings.items()},
            "bucket_postings": {k: list(v) for k, v in self.bucket_postings.items()},
            "term_postings": {k: list(v) for k, v in self.term_postings.items()},
            "doc_freq": dict(self.doc_freq),
        }
