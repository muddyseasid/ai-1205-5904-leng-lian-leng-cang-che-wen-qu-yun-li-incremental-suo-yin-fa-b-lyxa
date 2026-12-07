"""Unit tests for compressor_revoke_ops (M5) covering fault severity, fencing, and rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_truck_index.compressor_revoke_ops import (
    CompressorRevokeService,
    FaultAlarmEvent,
    StaleFencingEpochError,
)
from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine
from cold_truck_index.gen_pointer_switch import GenPointerSwitchService
from cold_truck_index.lane_capacity_search import LaneCapacitySearchService
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.reefer_reconcile_log import ReconcileJournalService
from cold_truck_index.reefer_segment_pack import ReeferSegmentPackService
from cold_truck_index.thermal_zone_indexer import ThermalZoneIndexService


def _setup_services(tmp_path: Path):
    wal = ReeferWalEngine(tmp_path / "revoke.db")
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
    revoke = CompressorRevokeService(
        wal_engine=wal,
        pointer_service=pointer,
        ingest_service=ingest,
    )
    return ingest, index, pointer, revoke


def _seed_two_epochs(ingest: ReeferDeltaIngestService, pointer: GenPointerSwitchService):
    b1 = ingest.ingest_batch(
        [
            {
                "event_id": "e-1",
                "seq_no": 1,
                "op": "UPSERT",
                "truck_id": "TRK-GD-91804",
                "plate_no": "粤B-91804冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.4,
                "compressor_bar": 13.8,
                "capacity_kg": 14500.0,
                "available_kg": 9200.0,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线"],
            },
            {
                "event_id": "e-2",
                "seq_no": 2,
                "op": "UPSERT",
                "truck_id": "TRK-GD-91804",
                "plate_no": "粤B-91804冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "CHILLER_P2",
                "temp_c": 2.0,
                "compressor_bar": 13.8,
                "capacity_kg": 7500.0,
                "available_kg": 4800.0,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["生鲜干线"],
            },
            {
                "event_id": "e-3",
                "seq_no": 3,
                "op": "UPSERT",
                "truck_id": "TRK-ZJ-51827",
                "plate_no": "浙A-51827冷",
                "corridor": "SZ-SH",
                "origin_hub": "杭州萧山冷链枢纽",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -19.8,
                "compressor_bar": 14.4,
                "capacity_kg": 15000.0,
                "available_kg": 10000.0,
                "distance_km": 185.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "Carrier-Vector-1950",
                "tags": ["冻品干线"],
            },
        ]
    )
    pointer.publish_generation(b1, expected_epoch=0)

    b2 = ingest.ingest_batch(
        [
            {
                "event_id": "e-4",
                "seq_no": 10,
                "op": "UPSERT",
                "truck_id": "TRK-GD-91804",
                "plate_no": "粤B-91804冷",
                "corridor": "SZ-SH",
                "origin_hub": "深圳平湖冷库",
                "dest_hub": "上海嘉定冷链港",
                "zone_type": "FREEZER_M18",
                "temp_c": -18.1,
                "compressor_bar": 13.0,
                "capacity_kg": 14500.0,
                "available_kg": 7600.0,
                "distance_km": 1460.0,
                "window_start": "2026-12-05T06:00:00+00:00",
                "window_end": "2026-12-05T18:00:00+00:00",
                "unit_model": "ThermoKing-SLXi-300",
                "tags": ["冻品干线"],
            }
        ]
    )
    pointer.publish_generation(b2, expected_epoch=1)


class TestCompressorRevokeOps(unittest.TestCase):
    """Independent tests for compressor fault revocation and stale commit fencing."""

    def test_critical_pressure_drop_triggers_rollback_and_revokes_faulted_zone(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ingest, index, pointer, revoke = _setup_services(Path(tmp))
            _seed_two_epochs(ingest, pointer)

            alarm = FaultAlarmEvent(
                alarm_id="ALM-CRIT-1",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="COMP_PRESSURE_DROP",
                observed_temp_c=-10.2,
                observed_pressure_bar=5.1,
                reported_at="2026-12-05T11:00:00+00:00",
            )
            order = revoke.process_fault_alarm(alarm, expected_epoch=2)
            self.assertEqual(order.status, "ROLLED_BACK")
            self.assertEqual(order.rollback_to_epoch, 1)
            self.assertEqual(order.new_epoch, 3)
            self.assertEqual(order.revoked_keys, ("TRK-GD-91804::FREEZER_M18",))
            # Chiller zone on same truck and healthy peer truck remain active
            self.assertEqual(index.active_snapshot.active_doc_count, 2)

    def test_stale_fencing_epoch_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ingest, _, pointer, revoke = _setup_services(Path(tmp))
            _seed_two_epochs(ingest, pointer)

            alarm = FaultAlarmEvent(
                alarm_id="ALM-STALE-1",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="COMP_PRESSURE_DROP",
                observed_temp_c=-10.2,
                observed_pressure_bar=5.1,
                reported_at="2026-12-05T11:00:00+00:00",
            )
            with self.assertRaises(StaleFencingEpochError):
                revoke.process_fault_alarm(alarm, expected_epoch=1)

    def test_revoke_on_uninitialized_epoch_zero_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            *_, revoke = _setup_services(Path(tmp))
            alarm = FaultAlarmEvent(
                alarm_id="ALM-EP0",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="COMP_PRESSURE_DROP",
                observed_temp_c=-12.0,
                observed_pressure_bar=6.0,
                reported_at="2026-12-05T11:00:00+00:00",
            )
            with self.assertRaises(StaleFencingEpochError):
                revoke.process_fault_alarm(alarm, expected_epoch=0)

    def test_advisory_alarm_logs_without_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ingest, _, pointer, revoke = _setup_services(Path(tmp))
            _seed_two_epochs(ingest, pointer)

            alarm = FaultAlarmEvent(
                alarm_id="ALM-ADV-1",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="DOOR_SENSOR_FLAP",
                observed_temp_c=-17.5,
                observed_pressure_bar=12.8,
                reported_at="2026-12-05T11:00:00+00:00",
            )
            order = revoke.process_fault_alarm(alarm, expected_epoch=2)
            self.assertEqual(order.severity, "ADVISORY")
            self.assertEqual(order.status, "LOGGED_NO_ROLLBACK")
            self.assertEqual(order.new_epoch, 2)

    def test_revoke_all_zones_removes_both_compartments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ingest, index, pointer, revoke = _setup_services(Path(tmp))
            _seed_two_epochs(ingest, pointer)

            alarm = FaultAlarmEvent(
                alarm_id="ALM-DUAL-1",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="POWER_INVERTER_TRIP",
                observed_temp_c=-12.0,
                observed_pressure_bar=4.5,
                reported_at="2026-12-05T11:00:00+00:00",
                revoke_all_zones=True,
            )
            order = revoke.process_fault_alarm(alarm, expected_epoch=2)
            self.assertEqual(len(order.revoked_keys), 2)
            self.assertEqual(index.active_snapshot.active_doc_count, 1)

    def test_list_revoke_orders_persisted_in_wal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ingest, _, pointer, revoke = _setup_services(Path(tmp))
            _seed_two_epochs(ingest, pointer)

            alarm = FaultAlarmEvent(
                alarm_id="ALM-PERSIST-1",
                truck_id="TRK-GD-91804",
                zone_type="FREEZER_M18",
                fault_code="THERMAL_EXCURSION_HIGH",
                observed_temp_c=-9.0,
                observed_pressure_bar=9.5,
                reported_at="2026-12-05T11:00:00+00:00",
            )
            revoke.process_fault_alarm(alarm, expected_epoch=2)
            orders = revoke.list_revoke_orders()
            self.assertEqual(len(orders), 1)
            self.assertEqual(orders[0]["alarm_id"], "ALM-PERSIST-1")


if __name__ == "__main__":
    unittest.main()
