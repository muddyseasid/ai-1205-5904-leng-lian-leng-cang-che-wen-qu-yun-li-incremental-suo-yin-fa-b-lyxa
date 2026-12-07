"""Unit tests for reefer_delta_ingest (M1) including  half-open windows."""

from __future__ import annotations

import math
import unittest

from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService


def _sample_record(**overrides):
    base = {
        "event_id": "evt-t1",
        "seq_no": 10,
        "op": "UPSERT",
        "truck_id": "TRK-GD-91804",
        "plate_no": "粤B-91804冷",
        "corridor": "SZ-SH",
        "origin_hub": "深圳平湖冷库",
        "dest_hub": "上海嘉定冷链港",
        "zone_type": "FREEZER_M18",
        "temp_c": -18.5,
        "compressor_bar": 13.4,
        "capacity_kg": 14000.0,
        "available_kg": 9000.0,
        "distance_km": 1460.0,
        "window_start": "2026-12-05T06:00:00+00:00",
        "window_end": "2026-12-05T18:00:00+00:00",
        "unit_model": "ThermoKing-SLXi-300",
        "tags": ["冻品干线"],
    }
    base.update(overrides)
    return base


class TestReeferDeltaIngest(unittest.TestCase):
    """Independent tests for dual-zone delta ingestion and half-open [start, end) parsing."""

    def setUp(self) -> None:
        self.svc = ReeferDeltaIngestService()

    def test_valid_dual_zone_upsert_accepted(self) -> None:
        res = self.svc.ingest_batch(
            [
                _sample_record(event_id="evt-f", zone_type="FREEZER_M18", temp_c=-18.0),
                _sample_record(
                    event_id="evt-c",
                    zone_type="CHILLER_P2",
                    temp_c=2.2,
                    compressor_bar=10.5,
                    available_kg=4500.0,
                ),
            ]
        )
        self.assertEqual(len(res.accepted), 2)
        self.assertEqual(len(res.rejected), 0)
        self.assertAlmostEqual(res.accepted_capacity_kg, 13500.0, places=3)

    def test_half_open_window_boundaries_and_zero_inverted_rejected(self) -> None:
        """[start, end) includes start, excludes end, rejects start==end and start>end."""
        res = self.svc.ingest_batch(
            [
                _sample_record(event_id="ok-win"),
                _sample_record(
                    event_id="zero-win",
                    window_start="2026-12-05T10:00:00+00:00",
                    window_end="2026-12-05T10:00:00+00:00",
                ),
                _sample_record(
                    event_id="inv-win",
                    window_start="2026-12-05T18:00:00+00:00",
                    window_end="2026-12-05T08:00:00+00:00",
                ),
            ]
        )
        self.assertEqual(len(res.accepted), 1)
        self.assertEqual(len(res.rejected), 2)
        self.assertTrue(all(r.reason_code == "INVALID_WINDOW" for r in res.rejected))

        rec = res.accepted[0]
        self.assertTrue(self.svc.check_active_window(rec, "2026-12-05T06:00:00+00:00"))
        self.assertTrue(self.svc.check_active_window(rec, "2026-12-05T17:59:59+00:00"))
        self.assertFalse(self.svc.check_active_window(rec, "2026-12-05T18:00:00+00:00"))

    def test_thermal_excursion_rejected_for_both_zones(self) -> None:
        res = self.svc.ingest_batch(
            [
                _sample_record(event_id="hot-freezer", zone_type="FREEZER_M18", temp_c=-11.0),
                _sample_record(event_id="hot-chiller", zone_type="CHILLER_P2", temp_c=6.5),
            ]
        )
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual([r.reason_code for r in res.rejected], ["THERMAL_EXCURSION", "THERMAL_EXCURSION"])

    def test_low_compressor_pressure_rejected(self) -> None:
        res = self.svc.ingest_batch(
            [_sample_record(event_id="low-bar", compressor_bar=6.2)]
        )
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual(res.rejected[0].reason_code, "LOW_COMPRESSOR_PRESSURE")

    def test_non_finite_and_negative_payload_rejected(self) -> None:
        res = self.svc.ingest_batch(
            [
                _sample_record(event_id="nan-kg", available_kg=math.nan),
                _sample_record(event_id="neg-kg", available_kg=-100.0),
                _sample_record(event_id="over-cap", available_kg=25000.0),
            ]
        )
        self.assertEqual(len(res.accepted), 0)
        self.assertEqual(len(res.rejected), 3)

    def test_tombstone_forces_zero_available_kg_and_inactive_window(self) -> None:
        res = self.svc.ingest_batch(
            [
                _sample_record(
                    event_id="tomb-1",
                    op="TOMBSTONE",
                    temp_c=-5.0,
                    compressor_bar=3.0,
                    available_kg=5000.0,
                )
            ]
        )
        self.assertEqual(len(res.accepted), 1)
        tomb = res.accepted[0]
        self.assertTrue(tomb.is_tombstone)
        self.assertEqual(tomb.available_kg, 0.0)
        self.assertFalse(self.svc.check_active_window(tomb, "2026-12-05T10:00:00+00:00"))

    def test_deserialize_records_raises_on_corrupt_entry(self) -> None:
        with self.assertRaises(ValueError):
            self.svc.deserialize_records([_sample_record(event_id="bad-op", op="MERGE")])


if __name__ == "__main__":
    unittest.main()
