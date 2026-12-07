"""Unit tests for gen_pointer_switch (M4) including  and ."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_truck_index.core.reefer_wal_engine import OptimisticLockError, ReeferWalEngine
from cold_truck_index.gen_pointer_switch import GenPointerSwitchService
from cold_truck_index.lane_capacity_search import LaneCapacitySearchService
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.reefer_reconcile_log import ReconcileJournalService
from cold_truck_index.reefer_segment_pack import ReeferSegmentPackService
from cold_truck_index.thermal_zone_indexer import ThermalZoneIndexService


def _build_stack(tmp_path: Path):
    wal = ReeferWalEngine(tmp_path / "gen.db")
    ingest = ReeferDeltaIngestService()
    index = ThermalZoneIndexService()
    pack = ReeferSegmentPackService(wal_engine=wal)
    search = LaneCapacitySearchService(index_service=index)
    reconcile = ReconcileJournalService(wal_engine=wal, journal_dir=tmp_path / "journals")
    pointer = GenPointerSwitchService(
        wal_engine=wal,
        index_service=index,
        segment_service=pack,
        search_service=search,
        reconcile_service=reconcile,
    )
    return wal, ingest, index, search, reconcile, pointer


def _sample_batch(seq_offset: int = 0, avail_kg: float = 9000.0):
    ingest = ReeferDeltaIngestService()
    return ingest.ingest_batch(
        [
            {
                "event_id": f"evt-{100 + seq_offset}",
                "seq_no": 100 + seq_offset,
                "op": "UPSERT",
                "truck_id": "TRK-GD-91804",
                "plate_no": "粤B-91804冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.5,
                "compressor_bar": 13.8,
                "capacity_kg": 14500.0,
                "available_kg": avail_kg,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线"],
            }
        ]
    )


class TestGenPointerSwitch(unittest.TestCase):
    """Independent tests for SQLite WAL optimistic locking and config_hash broadcast."""

    def test_wal_journal_mode_enabled(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal, *_ = _build_stack(Path(tmp))
            self.assertEqual(wal.fetch_journal_mode(), "wal")

    def test_publish_generation_advances_pointer_and_revision(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            *_, pointer = _build_stack(Path(tmp))
            r1 = pointer.publish_generation(_sample_batch(0, 9000.0), expected_epoch=0)
            self.assertEqual(r1.new_epoch, 1)
            self.assertEqual(r1.revision, 1)
            self.assertTrue(r1.reconciled)

            r2 = pointer.publish_generation(_sample_batch(10, 7200.0), expected_epoch=1)
            self.assertEqual(r2.new_epoch, 2)
            self.assertEqual(r2.revision, 2)
            self.assertAlmostEqual(r2.total_available_kg, 7200.0, places=3)

    def test_optimistic_lock_rejects_stale_epoch_and_stale_revision(self) -> None:
        """BEGIN IMMEDIATE CAS throws OptimisticLockError on stale epoch or revision."""
        with tempfile.TemporaryDirectory() as tmp:
            *_, pointer = _build_stack(Path(tmp))
            pointer.publish_generation(_sample_batch(0, 9000.0), expected_epoch=0, expected_revision=0)

            with self.assertRaises(OptimisticLockError):
                pointer.publish_generation(_sample_batch(1, 8000.0), expected_epoch=0, expected_revision=0)

            with self.assertRaises(OptimisticLockError):
                pointer.publish_generation(_sample_batch(2, 8000.0), expected_epoch=1, expected_revision=0)

    def test_config_hash_broadcast_syncs_three_modules(self) -> None:
        """Publishing generation broadcasts identical config_hash to 3 modules."""
        with tempfile.TemporaryDirectory() as tmp:
            _, _, index, search, reconcile, pointer = _build_stack(Path(tmp))
            receipt = pointer.publish_generation(_sample_batch(0, 9000.0), expected_epoch=0)
            self.assertEqual(len(receipt.broadcast_acks), 3)
            self.assertEqual(index.active_config_hash, receipt.config_hash)
            self.assertEqual(search.active_config_hash, receipt.config_hash)
            self.assertEqual(reconcile.active_config_hash, receipt.config_hash)

    def test_rollback_generation_marks_tainted_epoch_and_broadcasts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, ingest, index, search, reconcile, pointer = _build_stack(Path(tmp))
            pointer.publish_generation(_sample_batch(0, 9000.0), expected_epoch=0)
            pointer.publish_generation(_sample_batch(10, 5000.0), expected_epoch=1)

            healthy_records = _sample_batch(0, 9000.0).accepted
            rb = pointer.rollback_generation(
                target_healthy_epoch=1,
                restored_records=healthy_records,
                alarm_id="ALM-TEST-1",
                fault_code="COMP_PRESSURE_DROP",
                revoked_keys=(),
                expected_epoch=2,
                expected_revision=2,
            )
            self.assertEqual(rb.action, "ROLLBACK")
            self.assertEqual(rb.new_epoch, 3)
            self.assertEqual(rb.healthy_epoch, 1)
            self.assertEqual(index.active_config_hash, rb.config_hash)
            self.assertEqual(search.active_config_hash, rb.config_hash)
            self.assertEqual(reconcile.active_config_hash, rb.config_hash)

            gens = {g["epoch_id"]: g for g in pointer.list_generations()}
            self.assertEqual(gens[2]["status"], "TAINTED")
            self.assertFalse(gens[2]["healthy"])

    def test_find_latest_healthy_epoch_skips_tainted_generations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            *_, pointer = _build_stack(Path(tmp))
            pointer.publish_generation(_sample_batch(0, 9000.0), expected_epoch=0)
            pointer.publish_generation(_sample_batch(10, 5000.0), expected_epoch=1)
            pointer.rollback_generation(
                target_healthy_epoch=1,
                restored_records=_sample_batch(0, 9000.0).accepted,
                alarm_id="ALM-TEST-2",
                fault_code="EVAP_FROST_LOCK",
                revoked_keys=(),
            )
            # Before epoch 3, epoch 2 is tainted so latest healthy is 1
            self.assertEqual(pointer.find_latest_healthy_epoch(3), 1)


if __name__ == "__main__":
    unittest.main()
