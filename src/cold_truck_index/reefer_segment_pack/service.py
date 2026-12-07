"""Service facade for packing, compacting, and persisting immutable reefer segments."""

from __future__ import annotations

import json
from typing import Iterable

from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine, utc_now_iso
from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord

from .contracts import CompactionReport, ImmutableSegment
from .segment_compactor import apply_fault_tombstones, compact_segments_and_deltas


class ReeferSegmentPackService:
    """Manages immutable segment packing, overlap checks, and WAL manifest storage."""

    def __init__(self, wal_engine: ReeferWalEngine | None = None) -> None:
        self._wal = wal_engine
        self._segments_by_epoch: dict[int, ImmutableSegment] = {}

    def pack_generation_segment(
        self,
        base_segments: Iterable[ImmutableSegment],
        incoming_records: Iterable[ReeferDeltaRecord],
        epoch_id: int,
        tier: str = "L1_COMPACTED",
        strict_overlap: bool = False,
    ) -> CompactionReport:
        """Compact base segments + incoming deltas into an immutable epoch segment."""
        seg_id = f"seg-epoch-{epoch_id:06d}"
        report = compact_segments_and_deltas(
            base_segments=base_segments,
            incoming_records=incoming_records,
            epoch_id=epoch_id,
            segment_id=seg_id,
            tier=tier,
            strict_overlap=strict_overlap,
        )
        self._segments_by_epoch[epoch_id] = report.segment
        if self._wal is not None:
            self._persist_manifest(report.segment)
        return report

    def revoke_keys_into_segment(
        self,
        source_segment: ImmutableSegment,
        faulted_keys: Iterable[str],
        fault_seq_no: int,
        new_epoch_id: int,
    ) -> ImmutableSegment:
        """Produce a fault-revoked immutable segment with tombstones applied."""
        seg_id = f"seg-epoch-{new_epoch_id:06d}"
        revoked_seg = apply_fault_tombstones(
            segment=source_segment,
            faulted_keys=faulted_keys,
            fault_seq_no=fault_seq_no,
            new_epoch_id=new_epoch_id,
            new_segment_id=seg_id,
        )
        self._segments_by_epoch[new_epoch_id] = revoked_seg
        if self._wal is not None:
            self._persist_manifest(revoked_seg)
        return revoked_seg

    def get_segment(self, epoch_id: int) -> ImmutableSegment | None:
        """Retrieve packed segment for epoch_id from cache."""
        return self._segments_by_epoch.get(epoch_id)

    def _persist_manifest(self, segment: ImmutableSegment) -> None:
        assert self._wal is not None
        payload_json = json.dumps(segment.to_dict(), ensure_ascii=False, sort_keys=True)
        now = utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO segment_manifests (
                    segment_id, epoch_id, tier, record_count, tombstone_count,
                    min_seq_no, max_seq_no, checksum, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    segment.segment_id,
                    segment.epoch_id,
                    segment.tier,
                    segment.active_count,
                    segment.tombstone_count,
                    segment.min_seq_no,
                    segment.max_seq_no,
                    segment.checksum,
                    payload_json,
                    now,
                ),
            )
