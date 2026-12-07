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

    def to_dict(self) -> dict[str, Any]:
        """Serialize response for CLI and HTTP API."""
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "total_candidates": self.total_candidates,
            "hit_count": len(self.hits),
            "degraded": self.degraded,
            "degrade_reason": self.degrade_reason,
            "softmax_sum": round(self.softmax_sum, 6),
            "hits": [hit.to_dict() for hit in self.hits],
        }
