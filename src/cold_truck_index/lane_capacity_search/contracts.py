"""Public contracts for multi-lane cold-chain capacity search and ranking."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LaneSearchQuery:
    """Query parameters for matching available intercity dual-zone reefer capacity."""

    query_id: str
    corridor: str | None = None
    zone_type: str | None = None
    min_capacity_kg: float = 0.0
    dispatch_at: str | None = None
    keywords: tuple[str, ...] = ()
    top_k: int = 10
    # Adjacent-shift retrieval: when a dispatch time anchors the query, expand the
    # covering shift(s) with the immediate neighboring shifts of the same truck+zone.
    include_adjacent_shifts: bool = False
    adjacent_radius: int = 1
    # Compatibility aliases accepted from raw API payloads / direct construction.
    include_adjacent: bool | None = None
    adjacent_shifts: bool | None = None
    with_adjacent: bool | None = None
    include_neighbor_shifts: bool | None = None
    adjacent_shift_radius: int | None = None
    neighbor_radius: int | None = None

    def __post_init__(self) -> None:
        """Normalize boolean/radius aliases onto the canonical fields."""
        flag = bool(self.include_adjacent_shifts)
        for alias in (
            self.include_adjacent,
            self.adjacent_shifts,
            self.with_adjacent,
            self.include_neighbor_shifts,
        ):
            if alias is not None:
                flag = flag or bool(alias)
        radius = int(self.adjacent_radius)
        for alias_radius in (self.adjacent_shift_radius, self.neighbor_radius):
            if alias_radius is not None:
                radius = max(radius, int(alias_radius))
        radius = max(0, min(radius, 10))
        # frozen dataclass: mutate via object.__setattr__
        object.__setattr__(self, "include_adjacent_shifts", flag)
        object.__setattr__(self, "adjacent_radius", radius)

    @property
    def adjacency_enabled(self) -> bool:
        """True when adjacent-shift expansion is requested."""
        return bool(self.include_adjacent_shifts)


@dataclass(frozen=True)
class LaneCandidateHit:
    """Ranked reefer capacity candidate with decomposed lane scores and probability."""

    rank: int
    truck_id: str
    plate_no: str
    corridor: str
    zone_type: str
    available_kg: float
    temp_c: float
    compressor_bar: float
    bm25_raw: float
    thermal_raw: float
    proximity_raw: float
    zscore_fusion: float
    rrf_fusion: float
    final_score: float
    softmax_prob: float
    # Shift scheduling identity and adjacency annotation (defaults keep old constructors
    # and serialized payloads backward compatible).
    shift_key: str = ""
    window_start: str = ""
    window_end: str = ""
    dispatch_departure_at: str = ""
    adjacent: bool = False
    adjacency_relation: str = "ON_TIME"
    adjacency_distance: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize ranked hit into JSON-safe dictionary."""
        return {
            "rank": self.rank,
            "truck_id": self.truck_id,
            "plate_no": self.plate_no,
            "corridor": self.corridor,
            "zone_type": self.zone_type,
            "available_kg": round(self.available_kg, 3),
            "temp_c": round(self.temp_c, 2),
            "compressor_bar": round(self.compressor_bar, 2),
            "bm25_raw": round(self.bm25_raw, 6),
            "thermal_raw": round(self.thermal_raw, 6),
            "proximity_raw": round(self.proximity_raw, 6),
            "zscore_fusion": round(self.zscore_fusion, 6),
            "rrf_fusion": round(self.rrf_fusion, 6),
            "final_score": round(self.final_score, 6),
            "softmax_prob": round(self.softmax_prob, 6),
            "shift_key": self.shift_key,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "departure_at": self.dispatch_departure_at or self.window_start,
            "adjacent": self.adjacent,
            "adjacency_relation": self.adjacency_relation,
            "adjacency_distance": self.adjacency_distance,
        }


@dataclass(frozen=True)
class LaneSearchResponse:
    """Search response pinned to active epoch_id and synchronized config_hash."""

    query_id: str
    epoch_id: int
    config_hash: str
    total_candidates: int
    hits: tuple[LaneCandidateHit, ...] = field(default_factory=tuple)
    degraded: bool = False
    degrade_reason: str | None = None
    softmax_sum: float = 0.0
    anchor_count: int = 0
    adjacent_count: int = 0
    adjacent_hits: tuple[LaneCandidateHit, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize response for CLI and HTTP API."""
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "total_candidates": self.total_candidates,
            "hit_count": len(self.hits),
            "anchor_count": self.anchor_count,
            "adjacent_count": self.adjacent_count,
            "degraded": self.degraded,
            "degrade_reason": self.degrade_reason,
            "softmax_sum": round(self.softmax_sum, 6),
            "hits": [hit.to_dict() for hit in self.hits],
            "adjacent_hits": [hit.to_dict() for hit in self.adjacent_hits],
        }
