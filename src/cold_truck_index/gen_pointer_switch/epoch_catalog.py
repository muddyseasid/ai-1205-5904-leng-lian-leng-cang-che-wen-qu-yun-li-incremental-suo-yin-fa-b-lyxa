"""SQLite WAL BEGIN IMMEDIATE optimistic-lock catalog for generation snapshots."""

from __future__ import annotations

import json
from typing import Any

from cold_truck_index.core.reefer_wal_engine import (
    OptimisticLockError,
    ReeferWalEngine,
    utc_now_iso,
)
from cold_truck_index.reefer_segment_pack.contracts import ImmutableSegment
from cold_truck_index.thermal_zone_indexer.contracts import ZoneInvertedSnapshot

from .contracts import EpochPointerState


STREAM_NAME = "intercity_reefer_capacity"


class EpochCatalogStore:
    """Manages SQLite WAL generation snapshots and CAS pointer updates."""

    def __init__(self, wal_engine: ReeferWalEngine, stream_name: str = STREAM_NAME) -> None:
        self.wal = wal_engine
        self.stream_name = stream_name

    def get_pointer(self) -> EpochPointerState:
        """Read current active generation pointer state."""
        row = self.wal.fetch_pointer(self.stream_name)
        return EpochPointerState(
            stream_name=str(row["stream_name"]),
            current_epoch=int(row["current_epoch"]),
            healthy_epoch=int(row["healthy_epoch"]),
            revision=int(row["revision"]),
            config_hash=str(row["config_hash"]),
            updated_at=str(row["updated_at"]),
        )

    def cas_switch_generation(
        self,
        expected_epoch: int,
        expected_revision: int,
        new_epoch: int,
        healthy_epoch: int,
        config_hash: str,
        parent_epoch: int,
        segment: ImmutableSegment,
        snapshot: ZoneInvertedSnapshot,
        status: str = "ACTIVE",
        healthy: bool = True,
    ) -> EpochPointerState:
        """Atomically persist generation snapshot and advance pointer via BEGIN IMMEDIATE."""
        now = utc_now_iso()
        segments_json = json.dumps(segment.to_dict(), ensure_ascii=False, sort_keys=True)
        postings_json = json.dumps(snapshot.to_postings_dict(), ensure_ascii=False, sort_keys=True)

        with self.wal.immediate_tx() as conn:
            cur = conn.execute(
                """
                UPDATE epoch_pointers
                   SET current_epoch = ?,
                       healthy_epoch = ?,
                       revision = revision + 1,
                       config_hash = ?,
                       updated_at = ?
                 WHERE stream_name = ?
                   AND current_epoch = ?
                   AND revision = ?
                """,
                (
                    new_epoch,
                    healthy_epoch,
                    config_hash,
                    now,
                    self.stream_name,
                    expected_epoch,
                    expected_revision,
                ),
            )
            if cur.rowcount != 1:
                actual = conn.execute(
                    "SELECT current_epoch, revision FROM epoch_pointers WHERE stream_name = ?",
                    (self.stream_name,),
                ).fetchone()
                actual_epoch = actual["current_epoch"] if actual else -1
                actual_rev = actual["revision"] if actual else -1
                raise OptimisticLockError(
                    f"CAS pointer conflict: expected (epoch={expected_epoch}, rev={expected_revision}) "
                    f"but WAL holds (epoch={actual_epoch}, rev={actual_rev})"
                )

            conn.execute(
                """
                INSERT OR REPLACE INTO generation_snapshots (
                    epoch_id, parent_epoch, config_hash, status, healthy,
                    segment_count, tombstone_count, total_available_kg,
                    segments_json, postings_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_epoch,
                    parent_epoch,
                    config_hash,
                    status,
                    1 if healthy else 0,
                    segment.active_count,
                    segment.tombstone_count,
                    segment.total_available_kg,
                    segments_json,
                    postings_json,
                    now,
                ),
            )

            if status == "ROLLED_BACK" and parent_epoch > 0:
                conn.execute(
                    "UPDATE generation_snapshots SET status = 'TAINTED', healthy = 0 WHERE epoch_id = ?",
                    (expected_epoch,),
                )

        return self.get_pointer()

    def load_snapshot_payload(self, epoch_id: int) -> dict[str, Any] | None:
        """Load stored segment JSON and metadata for a given epoch_id."""
        conn = self.wal.connect()
        try:
            row = conn.execute(
                "SELECT * FROM generation_snapshots WHERE epoch_id = ?",
                (epoch_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "epoch_id": int(row["epoch_id"]),
                "parent_epoch": row["parent_epoch"],
                "config_hash": str(row["config_hash"]),
                "status": str(row["status"]),
                "healthy": bool(row["healthy"]),
                "segment_count": int(row["segment_count"]),
                "tombstone_count": int(row["tombstone_count"]),
                "total_available_kg": float(row["total_available_kg"]),
                "segment": json.loads(row["segments_json"]),
                "created_at": str(row["created_at"]),
            }
        finally:
            conn.close()

    def list_generations(self, limit: int = 20) -> list[dict[str, Any]]:
        """List generation history ordered by epoch_id descending."""
        conn = self.wal.connect()
        try:
            rows = conn.execute(
                """
                SELECT epoch_id, parent_epoch, config_hash, status, healthy,
                       segment_count, tombstone_count, total_available_kg, created_at
                  FROM generation_snapshots
                 ORDER BY epoch_id DESC
                 LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [
                {
                    "epoch_id": int(r["epoch_id"]),
                    "parent_epoch": r["parent_epoch"],
                    "config_hash": str(r["config_hash"]),
                    "status": str(r["status"]),
                    "healthy": bool(r["healthy"]),
                    "segment_count": int(r["segment_count"]),
                    "tombstone_count": int(r["tombstone_count"]),
                    "total_available_kg": float(r["total_available_kg"]),
                    "created_at": str(r["created_at"]),
                }
                for r in rows
            ]
        finally:
            conn.close()

    def find_latest_healthy_epoch(self, before_epoch: int) -> int | None:
        """Locate the highest healthy generation strictly below before_epoch."""
        conn = self.wal.connect()
        try:
            row = conn.execute(
                """
                SELECT epoch_id
                  FROM generation_snapshots
                 WHERE healthy = 1 AND epoch_id < ?
                 ORDER BY epoch_id DESC
                 LIMIT 1
                """,
                (before_epoch,),
            ).fetchone()
            return int(row["epoch_id"]) if row is not None else None
        finally:
            conn.close()
