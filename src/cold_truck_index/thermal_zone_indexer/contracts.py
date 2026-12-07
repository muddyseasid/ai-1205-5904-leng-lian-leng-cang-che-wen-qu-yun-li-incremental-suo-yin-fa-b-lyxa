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
    """Normalized document stored in an immutable generation inverted index.

    One document corresponds to one dispatched shift (``doc_key`` is the record's
    ``shift_key``). The vehicle-zone identity (``truck_id::zone_type``) is retained
    on the record for adjacent-shift grouping and vehicle-level weighting.
    """

    doc_key: str
    record: ReeferDeltaRecord
    capacity_bucket: str
    tokens: tuple[str, ...]
    term_freqs: dict[str, int]

    @property
    def shift_key(self) -> str:
        """Shift-level document key (truck + zone + half-open window)."""
        return self.record.shift_key

    @property
    def composite_key(self) -> str:
        """Vehicle-zone grouping key shared by all adjacent shifts of one truck."""
        return self.record.composite_key

    def to_dict(self) -> dict[str, Any]:
        """Serialize indexed document metadata."""
        return {
            "doc_key": self.doc_key,
            "shift_key": self.shift_key,
            "composite_key": self.composite_key,
            "capacity_bucket": self.capacity_bucket,
            "tokens": list(self.tokens),
            "term_freqs": dict(self.term_freqs),
            "record": self.record.to_dict(),
        }


@dataclass(frozen=True)
class ZoneInvertedSnapshot:
    """Immutable inverted index view pinned to an epoch_id and config_hash.

    The primary document corpus is shift-level (``docs`` / ``doc_freq``): every
    published early/noon shift is its own document and ``doc_freq[term]`` counts
    distinct shift documents, so every term satisfies ``doc_freq[term] <=
    active_doc_count``. A second, vehicle-zone caliber (``vehicle_doc_freq`` /
    ``vehicle_doc_count``) deduplicates dense schedules so one truck publishing
    many shifts cannot multiply a keyword's weight beyond the vehicle corpus size.
    """

    epoch_id: int
    config_hash: str
    docs: dict[str, IndexedReeferDoc] = field(default_factory=dict)
    zone_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    corridor_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    bucket_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    term_postings: dict[str, tuple[str, ...]] = field(default_factory=dict)
    doc_freq: dict[str, int] = field(default_factory=dict)
    avg_doc_len: float = 0.0
    vehicle_doc_freq: dict[str, int] = field(default_factory=dict)
    vehicle_doc_count: int = 0
    weight_basis: str = "shift"

    @property
    def active_doc_count(self) -> int:
        """Number of active shift documents in this snapshot (weighting corpus N)."""
        return len(self.docs)

    @property
    def total_available_kg(self) -> float:
        """Total available payload across all indexed active shift documents."""
        return round(sum(doc.record.available_kg for doc in self.docs.values()), 3)

    def term_document_count(self, term: str, basis: str = "shift") -> int:
        """Return the document frequency of ``term`` under the named weighting basis.

        Both calibers count each document at most once per term; the returned count
        is defensively clamped to the corpus total so a malformed snapshot can never
        produce ``df > N`` (which would invert BM25 IDF and distort ranking).
        """
        if basis == "vehicle_zone":
            raw = int(self.vehicle_doc_freq.get(term, 0))
            total = int(self.vehicle_doc_count)
        else:
            raw = int(self.doc_freq.get(term, 0))
            total = int(self.active_doc_count)
        return max(0, min(raw, total))

    def doc_freq_within_bounds(self) -> bool:
        """True iff every term df is <= the document total of its weighting caliber."""
        if any(df > self.active_doc_count for df in self.doc_freq.values()):
            return False
        if any(df > self.vehicle_doc_count for df in self.vehicle_doc_freq.values()):
            return False
        return True

    def weighting_invariants(self) -> tuple[str, ...]:
        """Return human-readable violations of the df <= N weighting invariant."""
        violations: list[str] = []
        total_shift = self.active_doc_count
        for term, df in self.doc_freq.items():
            if df > total_shift:
                violations.append(
                    f"shift doc_freq[{term!r}]={df} exceeds shift doc total={total_shift}"
                )
        total_vehicle = self.vehicle_doc_count
        for term, df in self.vehicle_doc_freq.items():
            if df > total_vehicle:
                violations.append(
                    f"vehicle doc_freq[{term!r}]={df} exceeds vehicle doc total={total_vehicle}"
                )
        return tuple(violations)

    def to_postings_dict(self) -> dict[str, Any]:
        """Serialize inverted postings summary for WAL persistence."""
        return {
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "active_doc_count": self.active_doc_count,
            "total_available_kg": self.total_available_kg,
            "avg_doc_len": round(self.avg_doc_len, 4),
            "weight_basis": self.weight_basis,
            "vehicle_doc_count": self.vehicle_doc_count,
            "zone_postings": {k: list(v) for k, v in self.zone_postings.items()},
            "corridor_postings": {k: list(v) for k, v in self.corridor_postings.items()},
            "bucket_postings": {k: list(v) for k, v in self.bucket_postings.items()},
            "term_postings": {k: list(v) for k, v in self.term_postings.items()},
            "doc_freq": dict(self.doc_freq),
            "vehicle_doc_freq": dict(self.vehicle_doc_freq),
        }
