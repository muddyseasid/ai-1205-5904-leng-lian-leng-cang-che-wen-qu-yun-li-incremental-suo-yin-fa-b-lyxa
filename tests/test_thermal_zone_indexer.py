"""Unit tests for thermal_zone_indexer (M2) including snapshot hash verification."""

from __future__ import annotations

import unittest

from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.thermal_zone_indexer import (
    StaleGenerationSyncError,
    ThermalZoneIndexService,
)


def _sample_docs():
    svc = ReeferDeltaIngestService()
    res = svc.ingest_batch(
        [
            {
                "event_id": "evt-1",
                "seq_no": 1,
                "op": "UPSERT",
                "truck_id": "TRK-GD-01",
                "plate_no": "粤B-01冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.5,
                "compressor_bar": 13.5,
                "capacity_kg": 15000.0,
                "available_kg": 9500.0,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线", "医药GSP"],
            },
            {
                "event_id": "evt-2",
                "seq_no": 2,
                "op": "UPSERT",
                "truck_id": "TRK-BJ-02",
                "plate_no": "京A-02冷",
                "corridor": "BJ-TJ",
                "origin_hub": "北京新发地冷链仓",
                "dest_hub": "天津东疆冷链港",
                "zone_type": "CHILLER_P2",
                "temp_c": 2.0,
                "compressor_bar": 11.2,
                "capacity_kg": 8000.0,
                "available_kg": 4500.0,
                "distance_km": 165.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "Carrier-Supra-850",
                "tags": ["果蔬鲜配"],
            },
            {
                "event_id": "evt-3",
                "seq_no": 3,
                "op": "TOMBSTONE",
                "truck_id": "TRK-SC-03",
                "plate_no": "川A-03冷",
                "corridor": "CD-CQ",
                "origin_hub": "成都冷链港",
                "dest_hub": "重庆冻品市场",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.0,
                "compressor_bar": 12.0,
                "capacity_kg": 10000.0,
                "available_kg": 0.0,
                "distance_km": 325.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-T-1080R",
                "tags": ["维保"],
            },
        ]
    )
    return res.accepted


class TestThermalZoneIndexer(unittest.TestCase):
    """Independent tests for dual-zone inverted index building and snapshot switching."""

    def setUp(self) -> None:
        self.index_svc = ThermalZoneIndexService()
        self.records = _sample_docs()

    def test_stage_and_activate_filters_tombstones(self) -> None:
        snap = self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="hash-ep1")
        self.assertEqual(snap.active_doc_count, 2)
        self.assertAlmostEqual(snap.total_available_kg, 14000.0, places=3)
        self.index_svc.activate_generation(epoch_id=1, config_hash="hash-ep1")
        self.assertEqual(self.index_svc.active_snapshot.epoch_id, 1)

    def test_inverted_postings_intersect_zone_corridor_and_capacity(self) -> None:
        self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="hash-ep1")
        self.index_svc.activate_generation(epoch_id=1, config_hash="hash-ep1")

        freezer_hits = self.index_svc.query_postings(zone_type="FREEZER_M18", corridor="SZ-SH")
        self.assertEqual(len(freezer_hits), 1)
        self.assertEqual(freezer_hits[0].record.truck_id, "TRK-GD-01")

        heavy_hits = self.index_svc.query_postings(min_capacity_kg=8000.0)
        self.assertEqual(len(heavy_hits), 1)
        self.assertEqual(heavy_hits[0].capacity_bucket, "HEAVY_8_14T")

    def test_cjk_and_ascii_tokenization_consistency(self) -> None:
        self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="hash-ep1")
        snap = self.index_svc.active_snapshot
        self.index_svc.activate_generation(epoch_id=1, config_hash="hash-ep1")
        snap = self.index_svc.active_snapshot
        self.assertIn("sz-sh", snap.term_postings)
        self.assertIn("冻品", snap.term_postings)
        q_tokens = self.index_svc.tokenize_query("SZ-SH 冻品干线")
        self.assertIn("sz-sh", q_tokens)
        self.assertIn("冻品", q_tokens)

    def test_activate_rejects_mismatched_config_hash(self) -> None:
        """Staged snapshot cannot activate with mismatched broadcast config_hash."""
        self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="hash-ep1")
        with self.assertRaises(StaleGenerationSyncError):
            self.index_svc.activate_generation(epoch_id=1, config_hash="hash-wrong")

    def test_query_rejects_stale_expected_config_hash(self) -> None:
        self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="hash-ep1")
        self.index_svc.activate_generation(epoch_id=1, config_hash="hash-ep1")
        with self.assertRaises(StaleGenerationSyncError):
            self.index_svc.query_postings(expected_config_hash="hash-old")

    def test_empty_config_hash_rejected_on_stage(self) -> None:
        with self.assertRaises(ValueError):
            self.index_svc.stage_snapshot(self.records, epoch_id=1, config_hash="")


if __name__ == "__main__":
    unittest.main()
