"""Unit tests for reefer_segment_pack (M3) including  tombstone and overlap rules."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.reefer_segment_pack import (
    OverlappingWindowConflictError,
    ReeferSegmentPackService,
)


def _make_record(
    event_id: str,
    seq_no: int,
    op: str = "UPSERT",
    truck_id: str = "TRK-GD-91804",
    zone_type: str = "FREEZER_M18",
    available_kg: float = 9000.0,
    window_start: str = "2026-12-05T06:00:00+00:00",
    window_end: str = "2026-12-05T18:00:00+00:00",
):
    svc = ReeferDeltaIngestService()
    res = svc.ingest_batch(
        [
            {
                "event_id": event_id,
                "seq_no": seq_no,
                "op": op,
                "truck_id": truck_id,
                "plate_no": "粤B-91804冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": zone_type,
                "temp_c": -18.4 if zone_type == "FREEZER_M18" else 2.0,
                "compressor_bar": 13.5,
                "capacity_kg": 15000.0,
                "available_kg": available_kg,
                "distance_km": 1460.0,
                "window_start": window_start,
                "window_end": window_end,
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线"],
            }
        ]
    )
    assert len(res.accepted) == 1, res.rejected
    return res.accepted[0]


class TestReeferSegmentPack(unittest.TestCase):
    """Independent tests for immutable segment compaction, tombstones, and overlap checks."""

    def test_pack_single_segment_and_checksum_determinism(self) -> None:
        pack_a = ReeferSegmentPackService()
        pack_b = ReeferSegmentPackService()
        recs = [
            _make_record("e1", 1, available_kg=8000.0),
            _make_record("e2", 2, zone_type="CHILLER_P2", available_kg=4000.0),
        ]
        rep_a = pack_a.pack_generation_segment((), recs, epoch_id=1)
        rep_b = pack_b.pack_generation_segment((), list(reversed(recs)), epoch_id=1)
        self.assertEqual(rep_a.segment.active_count, 2)
        self.assertEqual(rep_a.segment.checksum, rep_b.segment.checksum)
        self.assertAlmostEqual(rep_a.segment.total_available_kg, 12000.0, places=3)

    def test_tombstone_prevents_resurrection_from_older_segment(self) -> None:
        """Older active record in base segment cannot resurrect after newer tombstone."""
        pack = ReeferSegmentPackService()
        ep1 = pack.pack_generation_segment((), [_make_record("e1", 10)], epoch_id=1)
        tomb = _make_record("t1", 20, op="TOMBSTONE", available_kg=0.0)
        ep2 = pack.pack_generation_segment([ep1.segment], [tomb], epoch_id=2)
        self.assertEqual(ep2.segment.active_count, 0)
        self.assertEqual(ep2.segment.tombstone_count, 1)
        self.assertIn("e1", ep2.suppressed_resurrections)

        # Even if an out-of-order older upsert seq=15 arrives later, tombstone seq=20 blocks it
        stale_upsert = _make_record("e-late-old", 15, available_kg=7000.0)
        ep3 = pack.pack_generation_segment([ep2.segment], [stale_upsert], epoch_id=3)
        self.assertEqual(ep3.segment.active_count, 0)
        self.assertIn("e-late-old", ep3.suppressed_resurrections)

    def test_overlapping_window_conflict_detected_and_strict_raises(self) -> None:
        """Overlapping half-open shifts for same truck+zone are detected and blocked."""
        pack = ReeferSegmentPackService()
        shift_a = _make_record(
            "shift-a",
            10,
            window_start="2026-12-05T06:00:00+00:00",
            window_end="2026-12-05T14:00:00+00:00",
        )
        shift_b_overlap = _make_record(
            "shift-b",
            11,
            window_start="2026-12-05T10:00:00+00:00",
            window_end="2026-12-05T18:00:00+00:00",
        )
        rep = pack.pack_generation_segment((), [shift_a, shift_b_overlap], epoch_id=1)
        self.assertEqual(rep.segment.active_count, 1)
        self.assertEqual(len(rep.conflicts), 1)
        self.assertEqual(rep.conflicts[0].conflicting_event_id, "shift-a")

        with self.assertRaises(OverlappingWindowConflictError):
            pack.pack_generation_segment(
                (), [shift_a, shift_b_overlap], epoch_id=2, strict_overlap=True
            )

    def test_adjacent_half_open_windows_do_not_conflict(self) -> None:
        pack = ReeferSegmentPackService()
        morning = _make_record(
            "shift-am",
            10,
            window_start="2026-12-05T06:00:00+00:00",
            window_end="2026-12-05T12:00:00+00:00",
        )
        afternoon = _make_record(
            "shift-pm",
            11,
            window_start="2026-12-05T12:00:00+00:00",
            window_end="2026-12-05T18:00:00+00:00",
        )
        rep = pack.pack_generation_segment((), [morning, afternoon], epoch_id=1, strict_overlap=True)
        self.assertEqual(rep.segment.active_count, 2)
        self.assertEqual(len(rep.conflicts), 0)

    def test_newer_seq_replaces_identical_window_capacity(self) -> None:
        pack = ReeferSegmentPackService()
        ep1 = pack.pack_generation_segment((), [_make_record("e1", 10, available_kg=9000.0)], epoch_id=1)
        ep2 = pack.pack_generation_segment(
            [ep1.segment], [_make_record("e2", 20, available_kg=6200.0)], epoch_id=2
        )
        self.assertEqual(ep2.segment.active_count, 1)
        self.assertAlmostEqual(ep2.segment.total_available_kg, 6200.0, places=3)
        self.assertIn("e1", ep2.dropped_stale_events)

    def test_revoke_keys_into_segment_adds_tombstone_and_persists_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = ReeferWalEngine(Path(tmp) / "seg.db")
            pack = ReeferSegmentPackService(wal_engine=wal)
            rep = pack.pack_generation_segment(
                (),
                [
                    _make_record("e1", 10, zone_type="FREEZER_M18", available_kg=8000.0),
                    _make_record("e2", 11, zone_type="CHILLER_P2", available_kg=3500.0),
                ],
                epoch_id=1,
            )
            revoked = pack.revoke_keys_into_segment(
                rep.segment,
                faulted_keys=["TRK-GD-91804::FREEZER_M18"],
                fault_seq_no=50,
                new_epoch_id=2,
            )
            self.assertEqual(revoked.active_count, 1)
            self.assertEqual(revoked.tombstone_count, 1)
            self.assertAlmostEqual(revoked.total_available_kg, 3500.0, places=3)


if __name__ == "__main__":
    unittest.main()
