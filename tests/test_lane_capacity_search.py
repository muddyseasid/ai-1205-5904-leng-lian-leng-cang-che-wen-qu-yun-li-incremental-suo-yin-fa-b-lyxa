"""Unit tests for lane_capacity_search (M6) covering , , , ."""

from __future__ import annotations

import math
import unittest

from cold_truck_index.lane_capacity_search import (
    LaneCapacitySearchService,
    LaneSearchQuery,
)
from cold_truck_index.lane_capacity_search.capacity_matcher import (
    stable_softmax,
    zscore_normalize,
)
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.thermal_zone_indexer import (
    StaleGenerationSyncError,
    ThermalZoneIndexService,
)


def _build_search_service():
    ingest = ReeferDeltaIngestService()
    batch = ingest.ingest_batch(
        [
            {
                "event_id": "s-1",
                "seq_no": 1,
                "op": "UPSERT",
                "truck_id": "TRK-GD-01",
                "plate_no": "粤B-01冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.0,
                "compressor_bar": 14.5,
                "capacity_kg": 15000.0,
                "available_kg": 9000.0,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线", "医药GSP"],
            },
            {
                "event_id": "s-2",
                "seq_no": 2,
                "op": "UPSERT",
                "truck_id": "TRK-ZJ-02",
                "plate_no": "浙A-02冷",
                "corridor": "SZ-SH",
                "origin_hub": "杭州萧山冷链枢纽",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -21.5,
                "compressor_bar": 11.5,
                "capacity_kg": 15000.0,
                "available_kg": 11000.0,
                "distance_km": 185.0,
                "window_start": "2026-12-05T08:00:00+00:00",
                "window_end": "2026-12-05T20:00:00+00:00",
                "unit_model": "Carrier-Vector-1950",
                "tags": ["冻品干线"],
            },
            {
                "event_id": "s-3",
                "seq_no": 3,
                "op": "UPSERT",
                "truck_id": "TRK-SH-03",
                "plate_no": "沪A-03冷",
                "corridor": "SH-NJ",
                "origin_hub": "上海宝山冷链中心",
                "dest_hub": "南京江宁农产品园",
                "zone_type": "CHILLER_P2",
                "temp_c": 2.0,
                "compressor_bar": 12.2,
                "capacity_kg": 9000.0,
                "available_kg": 6000.0,
                "distance_km": 310.0,
                "window_start": "2026-12-05T08:00:00+00:00",
                "window_end": "2026-12-05T20:00:00+00:00",
                "unit_model": "Carrier-Supra-850",
                "tags": ["生鲜干线"],
            },
        ]
    )
    idx = ThermalZoneIndexService()
    idx.stage_snapshot(batch.accepted, epoch_id=1, config_hash="hash-search-1")
    idx.apply_generation_config(1, "hash-search-1")
    search = LaneCapacitySearchService(index_service=idx)
    search.apply_generation_config(1, "hash-search-1")
    return idx, search


class TestLaneCapacitySearch(unittest.TestCase):
    """Independent tests for multi-lane Z-Score/RRF fusion, stable Softmax, and parity."""

    def test_zscore_zero_std_and_heterogeneous_fusion(self) -> None:
        """Z-Score handles zero-std safely and fuses heterogeneous lane scales."""
        self.assertEqual(zscore_normalize([42.0, 42.0, 42.0]), [0.0, 0.0, 0.0])
        self.assertEqual(zscore_normalize([7.5]), [0.0])

        _, search = _build_search_service()
        resp = search.score_single(
            LaneSearchQuery(
                query_id="q-fuse",
                corridor="SZ-SH",
                zone_type="FREEZER_M18",
                min_capacity_kg=5000.0,
                dispatch_at="2026-12-05T10:00:00+00:00",
                keywords=("冻品干线", "医药GSP"),
            )
        )
        self.assertFalse(resp.degraded)
        self.assertEqual(resp.total_candidates, 2)
        self.assertAlmostEqual(resp.softmax_sum, 1.0, places=5)
        self.assertEqual(resp.hits[0].rank, 1)

    def test_stable_softmax_prevents_overflow_and_nan(self) -> None:
        """Stable Softmax handles extreme positive/negative logits without OverflowError."""
        extreme = stable_softmax([10000.0, 10001.0, -10000.0])
        self.assertEqual(len(extreme), 3)
        self.assertTrue(all(math.isfinite(p) for p in extreme))
        self.assertAlmostEqual(sum(extreme), 1.0, places=6)
        self.assertGreater(extreme[1], extreme[0])

        with_nan = stable_softmax([math.nan, 2.0, 2.0])
        self.assertTrue(all(math.isfinite(p) for p in with_nan))
        self.assertAlmostEqual(sum(with_nan), 1.0, places=6)

    def test_empty_recall_guard_returns_structured_degraded_response(self) -> None:
        """Empty or all-filtered recall returns degraded=True without exceptions."""
        _, search = _build_search_service()
        resp = search.score_single(
            LaneSearchQuery(
                query_id="q-empty",
                corridor="XJ-XZ",
                zone_type="FREEZER_M18",
                min_capacity_kg=50000.0,
            )
        )
        self.assertTrue(resp.degraded)
        self.assertEqual(resp.degrade_reason, "EMPTY_RECALL_CANDIDATES")
        self.assertEqual(resp.total_candidates, 0)
        self.assertEqual(resp.hits, ())
        self.assertEqual(resp.softmax_sum, 0.0)

    def test_half_open_end_boundary_excludes_expired_window(self) -> None:
        """ + dispatch_at == window_end yields empty recall cleanly."""
        _, search = _build_search_service()
        resp = search.score_single(
            LaneSearchQuery(
                query_id="q-boundary",
                corridor="SH-NJ",
                zone_type="CHILLER_P2",
                dispatch_at="2026-12-05T20:00:00+00:00",
            )
        )
        self.assertTrue(resp.degraded)
        self.assertEqual(resp.total_candidates, 0)

    def test_batch_vs_single_scoring_exact_parity(self) -> None:
        """score_batch matches sequential score_single bit-for-bit."""
        _, search = _build_search_service()
        queries = [
            LaneSearchQuery(
                query_id="q-1",
                corridor="SZ-SH",
                zone_type="FREEZER_M18",
                keywords=("医药GSP",),
            ),
            LaneSearchQuery(
                query_id="q-2",
                corridor="SH-NJ",
                zone_type="CHILLER_P2",
                keywords=("生鲜干线",),
            ),
            LaneSearchQuery(
                query_id="q-3",
                corridor="NO-SUCH",
                zone_type="FREEZER_M18",
            ),
        ]
        single_results = [search.score_single(q).to_dict() for q in queries]
        batch_results = [r.to_dict() for r in search.score_batch(queries)]
        self.assertEqual(batch_results, single_results)

    def test_stale_config_hash_mismatch_raises(self) -> None:
        _, search = _build_search_service()
        search.apply_generation_config(2, "hash-other")
        with self.assertRaises(StaleGenerationSyncError):
            search.score_single(LaneSearchQuery(query_id="q-stale"))


if __name__ == "__main__":
    unittest.main()
