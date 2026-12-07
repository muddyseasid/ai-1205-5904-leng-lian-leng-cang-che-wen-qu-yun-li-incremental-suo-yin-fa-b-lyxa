"""Service for multi-lane reefer capacity search, config_hash sync, and batch scoring."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Sequence

from cold_truck_index.core.reefer_wal_engine import load_project_config
from cold_truck_index.reefer_delta_ingest.contracts import ThermalZoneSpec
from cold_truck_index.thermal_zone_indexer.contracts import ZoneInvertedSnapshot
from cold_truck_index.thermal_zone_indexer.service import (
    StaleGenerationSyncError,
    ThermalZoneIndexService,
)

from .capacity_matcher import rank_candidates_stateless
from .contracts import LaneSearchQuery, LaneSearchResponse


class LaneCapacitySearchService:
    """Executes single and batch capacity searches synchronized with active generation."""

    def __init__(
        self,
        index_service: ThermalZoneIndexService | None = None,
        zone_specs: dict[str, ThermalZoneSpec] | None = None,
    ) -> None:
        self._index_service = index_service or ThermalZoneIndexService()
        cfg = load_project_config("reefer_defaults.json")
        ranking_cfg = cfg.get("ranking", {})
        self.rrf_k = int(ranking_cfg.get("rrf_k", 60))
        self.temperature = float(ranking_cfg.get("softmax_temperature", 1.0))
        self.lane_weights: dict[str, float] = dict(ranking_cfg.get("lane_weights", {}))
        self.zone_specs = zone_specs if zone_specs is not None else self._load_zones(cfg)
        self._active_epoch: int = 0
        self._active_config_hash: str = "genesis"

    @staticmethod
    def _load_zones(cfg: dict[str, Any]) -> dict[str, ThermalZoneSpec]:
        specs: dict[str, ThermalZoneSpec] = {}
        for key, item in cfg.get("thermal_zones", {}).items():
            specs[key.upper()] = ThermalZoneSpec(
                zone_type=key.upper(),
                label=str(item["label"]),
                target_temp_c=float(item["target_temp_c"]),
                min_temp_c=float(item["min_temp_c"]),
                max_temp_c=float(item["max_temp_c"]),
                min_compressor_bar=float(item["min_compressor_bar"]),
            )
        return specs

    @property
    def active_config_hash(self) -> str:
        """Return currently synchronized generation config_hash."""
        return self._active_config_hash

    def apply_generation_config(self, epoch_id: int, config_hash: str) -> dict[str, Any]:
        """Receive generation config_hash broadcast from gen_pointer_switch."""
        self._active_epoch = epoch_id
        self._active_config_hash = config_hash
        return {
            "module": "lane_capacity_search",
            "epoch_id": epoch_id,
            "config_hash": config_hash,
        }

    def score_single(
        self,
        query: LaneSearchQuery,
        snapshot: ZoneInvertedSnapshot | None = None,
    ) -> LaneSearchResponse:
        """Rank capacity candidates for a single query (parity baseline for )."""
        target_snap = snapshot if snapshot is not None else self._index_service.active_snapshot
        if (
            self._active_config_hash != "genesis"
            and target_snap.config_hash != self._active_config_hash
        ):
            raise StaleGenerationSyncError(
                f"Search snapshot hash={target_snap.config_hash} "
                f"!= synced hash={self._active_config_hash}"
            )
        return rank_candidates_stateless(
            query=query,
            snapshot=target_snap,
            zone_specs=self.zone_specs,
            lane_weights=self.lane_weights,
            rrf_k=self.rrf_k,
            temperature=self.temperature,
        )

    def score_batch(
        self,
        queries: Sequence[LaneSearchQuery],
        snapshot: ZoneInvertedSnapshot | None = None,
    ) -> list[LaneSearchResponse]:
        """Rank a batch of queries identically to sequential score_single calls."""
        target_snap = snapshot if snapshot is not None else self._index_service.active_snapshot
        return [self.score_single(q, snapshot=target_snap) for q in queries]

    def search_adjacent_shifts(
        self,
        query: LaneSearchQuery,
        radius: int | None = None,
        snapshot: ZoneInvertedSnapshot | None = None,
    ) -> LaneSearchResponse:
        """Run a time-anchored search with same-truck/same-zone adjacent shifts expanded."""
        overrides: dict[str, Any] = {"include_adjacent_shifts": True}
        if radius is not None:
            overrides["adjacent_radius"] = int(radius)
        adjacent_query = replace(query, **overrides)
        return self.score_single(adjacent_query, snapshot=snapshot)
