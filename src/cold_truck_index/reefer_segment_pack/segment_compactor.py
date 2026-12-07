"""Segment compaction with tombstone anti-resurrection and half-open overlap detection."""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord

from .contracts import (
    CompactionReport,
    ImmutableSegment,
    WindowConflict,
    compute_segment_checksum,
)


class OverlappingWindowConflictError(ValueError):
    """Raised when strict overlap mode detects conflicting active windows for a truck+zone."""


def _same_window(a: ReeferDeltaRecord, b: ReeferDeltaRecord) -> bool:
    return (
        a.window.start_ts == b.window.start_ts
        and a.window.end_ts == b.window.end_ts
    )


def compact_segments_and_deltas(
    base_segments: Iterable[ImmutableSegment],
    incoming_records: Iterable[ReeferDeltaRecord],
    epoch_id: int,
    segment_id: str,
    tier: str = "L1_COMPACTED",
    strict_overlap: bool = False,
) -> CompactionReport:
    """Merge immutable segments and deltas while preserving tombstones and checking overlaps."""
    all_records: list[ReeferDeltaRecord] = []
    tombstone_watermark: dict[str, int] = {}

    for seg in base_segments:
        all_records.extend(seg.records)
        for key, tomb_seq in seg.tombstones.items():
            prev = tombstone_watermark.get(key, 0)
            if tomb_seq > prev:
                tombstone_watermark[key] = tomb_seq

    for rec in incoming_records:
        all_records.append(rec)
        if rec.is_tombstone:
            prev = tombstone_watermark.get(rec.composite_key, 0)
            if rec.seq_no > prev:
                tombstone_watermark[rec.composite_key] = rec.seq_no

    # Sort descending by seq_no so newest version or tombstone is evaluated first
    ordered = sorted(all_records, key=lambda r: (r.seq_no, r.event_id), reverse=True)

    suppressed_resurrections: list[str] = []
    dropped_stale: list[str] = []
    conflicts: list[WindowConflict] = []
    accepted_by_key: dict[str, list[ReeferDeltaRecord]] = defaultdict(list)

    for rec in ordered:
        key = rec.composite_key
        tomb_seq = tombstone_watermark.get(key, 0)

        if rec.is_tombstone:
            # Tombstone watermark already recorded; do not emit active record
            continue

        if tomb_seq > 0 and rec.seq_no <= tomb_seq:
            suppressed_resurrections.append(rec.event_id)
            continue

        existing_list = accepted_by_key[key]
        skip_rec = False
        for kept in existing_list:
            if _same_window(kept, rec):
                # Newer seq_no for identical window already kept
                dropped_stale.append(rec.event_id)
                skip_rec = True
                break
            if kept.window.overlaps(rec.window):
                conflict = WindowConflict(
                    composite_key=key,
                    kept_event_id=kept.event_id,
                    conflicting_event_id=rec.event_id,
                    kept_window=(kept.window.start_iso, kept.window.end_iso),
                    conflicting_window=(rec.window.start_iso, rec.window.end_iso),
                )
                if strict_overlap:
                    raise OverlappingWindowConflictError(
                        f"Overlapping window conflict for {key}: "
                        f"{kept.event_id} vs {rec.event_id}"
                    )
                conflicts.append(conflict)
                skip_rec = True
                break

        if not skip_rec:
            existing_list.append(rec)

    final_records: list[ReeferDeltaRecord] = []
    for key in sorted(accepted_by_key):
        for rec in sorted(accepted_by_key[key], key=lambda r: (r.window.start_ts, r.seq_no)):
            final_records.append(rec)

    seqs = [r.seq_no for r in all_records]
    min_seq = min(seqs) if seqs else 0
    max_seq = max(seqs) if seqs else 0
    records_tuple = tuple(final_records)
    checksum = compute_segment_checksum(records_tuple, tombstone_watermark)

    packed = ImmutableSegment(
        segment_id=segment_id,
        epoch_id=epoch_id,
        tier=tier,
        records=records_tuple,
        tombstones=dict(sorted(tombstone_watermark.items())),
        min_seq_no=min_seq,
        max_seq_no=max_seq,
        checksum=checksum,
    )
    return CompactionReport(
        segment=packed,
        suppressed_resurrections=tuple(suppressed_resurrections),
        conflicts=tuple(conflicts),
        dropped_stale_events=tuple(dropped_stale),
    )


def apply_fault_tombstones(
    segment: ImmutableSegment,
    faulted_keys: Iterable[str],
    fault_seq_no: int,
    new_epoch_id: int,
    new_segment_id: str,
) -> ImmutableSegment:
    """Create a new immutable segment with faulted truck+zone keys tombstoned."""
    fault_set = {k for k in faulted_keys}
    updated_tombstones = dict(segment.tombstones)
    for key in fault_set:
        updated_tombstones[key] = max(updated_tombstones.get(key, 0), fault_seq_no)

    surviving = tuple(
        rec for rec in segment.records if rec.composite_key not in fault_set
    )
    max_seq = max(segment.max_seq_no, fault_seq_no)
    checksum = compute_segment_checksum(surviving, updated_tombstones)
    return ImmutableSegment(
        segment_id=new_segment_id,
        epoch_id=new_epoch_id,
        tier="L1_REVOKED",
        records=surviving,
        tombstones=dict(sorted(updated_tombstones.items())),
        min_seq_no=segment.min_seq_no,
        max_seq_no=max_seq,
        checksum=checksum,
    )
