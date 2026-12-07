"""Service managing active generation inverted index views and config_hash sync."""

from __future__ import annotations

from typing import Iterable

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord

from .contracts import IndexedReeferDoc, ZoneInvertedSnapshot
from .zone_inverted import (
    build_shift_supply_statistics,
    build_zone_inverted_snapshot,
    find_adjacent_shifts,
    intersect_postings,
    list_shift_documents,
    tokenize_lane_text,
)


class StaleGenerationSyncError(RuntimeError):
    """Raised when an index consumer reads against an out-of-sync config_hash."""


class ThermalZoneIndexService:
    """Maintains atomic generation snapshots of the dual-zone inverted index."""

    def __init__(self) -> None:
        self._active_snapshot: ZoneInvertedSnapshot = ZoneInvertedSnapshot(
            epoch_id=0,
            config_hash="genesis",
        )
        self._history: dict[int, ZoneInvertedSnapshot] = {0: self._active_snapshot}
        self._expected_config_hash: str = "genesis"

    @property
    def active_snapshot(self) -> ZoneInvertedSnapshot:
        """Return currently active generation snapshot."""
        return self._active_snapshot

    @property
    def active_config_hash(self) -> str:
        """Return currently synchronized config_hash."""
        return self._expected_config_hash

    def stage_snapshot(
        self,
        records: Iterable[ReeferDeltaRecord],
        epoch_id: int,
        config_hash: str,
    ) -> ZoneInvertedSnapshot:
        """Build and cache an immutable snapshot for epoch_id prior to pointer switch."""
        snapshot = build_zone_inverted_snapshot(records, epoch_id=epoch_id, config_hash=config_hash)
        self._history[epoch_id] = snapshot
        return snapshot

    def activate_generation(self, epoch_id: int, config_hash: str) -> ZoneInvertedSnapshot:
        """Atomically switch active index pointer and synchronize expected config_hash."""
        snap = self._history.get(epoch_id)
        if snap is None:
            raise KeyError(f"Snapshot for epoch_id={epoch_id} has not been staged")
        if snap.config_hash != config_hash:
            raise StaleGenerationSyncError(
                f"Snapshot epoch={epoch_id} hash={snap.config_hash} != broadcast {config_hash}"
            )
        self._active_snapshot = snap
        self._expected_config_hash = config_hash
        return snap

    def apply_generation_config(self, epoch_id: int, config_hash: str) -> dict[str, object]:
        """Receive generation config_hash broadcast from gen_pointer_switch."""
        if epoch_id in self._history:
            snap = self.activate_generation(epoch_id, config_hash)
            return {
                "module": "thermal_zone_indexer",
                "epoch_id": snap.epoch_id,
                "config_hash": snap.config_hash,
                "active_docs": snap.active_doc_count,
            }
        self._expected_config_hash = config_hash
        return {
            "module": "thermal_zone_indexer",
            "epoch_id": epoch_id,
            "config_hash": config_hash,
            "active_docs": self._active_snapshot.active_doc_count,
        }

    def query_postings(
        self,
        zone_type: str | None = None,
        corridor: str | None = None,
        min_capacity_kg: float = 0.0,
        expected_config_hash: str | None = None,
    ) -> list[IndexedReeferDoc]:
        """Retrieve candidate docs while verifying config_hash synchronization."""
        if (
            expected_config_hash is not None
            and self._active_snapshot.config_hash != expected_config_hash
        ):
            raise StaleGenerationSyncError(
                f"Active snapshot hash={self._active_snapshot.config_hash} "
                f"diverged from expected={expected_config_hash}"
            )
        return intersect_postings(
            self._active_snapshot,
            zone_type=zone_type,
            corridor=corridor,
            min_capacity_kg=min_capacity_kg,
        )

    @staticmethod
    def tokenize_query(text: str) -> tuple[str, ...]:
        """Tokenize search keywords consistently with document indexing."""
        return tokenize_lane_text(text)

    def shift_statistics(self) -> dict[str, object]:
        """Return per-time-period supply statistics and weighting-caliber diagnostics."""
        return build_shift_supply_statistics(self._active_snapshot)

    def list_shifts(
        self,
        zone_type: str | None = None,
        corridor: str | None = None,
    ) -> list[dict[str, object]]:
        """List all active shift documents in the active snapshot."""
        return list_shift_documents(self._active_snapshot, zone_type=zone_type, corridor=corridor)

    def query_adjacent_shifts(
        self,
        doc_key: str,
        radius: int = 1,
        zone_type: str | None = None,
        corridor: str | None = None,
        min_capacity_kg: float = 0.0,
        expected_config_hash: str | None = None,
    ) -> list[dict[str, object]]:
        """Find neighboring shifts of the same truck and temperature zone.

        Each returned item contains the shift document plus ``relation``
        (``PREVIOUS_SHIFT``/``NEXT_SHIFT``) and positional ``distance``.
        """
        if (
            expected_config_hash is not None
            and self._active_snapshot.config_hash != expected_config_hash
        ):
            raise StaleGenerationSyncError(
                f"Active snapshot hash={self._active_snapshot.config_hash} "
                f"diverged from expected={expected_config_hash}"
            )
        neighbors = find_adjacent_shifts(
            self._active_snapshot,
            doc_key=doc_key,
            radius=radius,
            zone_type=zone_type,
            corridor=corridor,
            min_capacity_kg=min_capacity_kg,
        )
        return [
            {
                "doc_key": doc.doc_key,
                "shift_key": doc.shift_key,
                "composite_key": doc.composite_key,
                "truck_id": doc.record.truck_id,
                "plate_no": doc.record.plate_no,
                "corridor": doc.record.corridor,
                "zone_type": doc.record.zone_type,
                "available_kg": round(doc.record.available_kg, 3),
                "window_start": doc.record.window.start_iso,
                "window_end": doc.record.window.end_iso,
                "relation": relation,
                "distance": distance,
            }
            for doc, relation, distance in neighbors
        ]
