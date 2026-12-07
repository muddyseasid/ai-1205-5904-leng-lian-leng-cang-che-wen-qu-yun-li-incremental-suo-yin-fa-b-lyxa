"""Regression tests for the five shift-schedule / weighting / load-reconcile requirements.

Covers:
  1. Route search returns adjacent shifts of the same truck + same temperature zone.
  2. Per-time-period (分班) supply statistics reflect each slot and truck density.
  3. Early and noon shifts published in one batch are each findable at their own time.
  4. A term's document frequency never exceeds the document total of its weighting basis.
  5. Publish and fault-revoke vouchers reconcile before/after load net changes
     (改载 and 撤单).
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine
from cold_truck_index.lane_capacity_search import LaneCapacitySearchService, LaneSearchQuery
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.reefer_reconcile_log import reconcile_load_between
from cold_truck_index.server import ReeferRuntimeContainer, create_server
from cold_truck_index.thermal_zone_indexer import (
    ThermalZoneIndexService,
    build_shift_supply_statistics,
    build_zone_inverted_snapshot,
    find_adjacent_shifts,
)


AM_START = "2026-12-06T06:00:00+00:00"
AM_END = "2026-12-06T12:00:00+00:00"
NOON_START = "2026-12-06T12:00:00+00:00"
NOON_END = "2026-12-06T18:00:00+00:00"
EVENING_START = "2026-12-06T18:00:00+00:00"
EVENING_END = "2026-12-07T00:00:00+00:00"
TRUCK = "TRK-SHIFT-01"


def shift_payload(
    event_id: str,
    seq_no: int,
    start: str,
    end: str,
    available_kg: float,
    truck_id: str = TRUCK,
    zone_type: str = "FREEZER_M18",
    tags=None,
    op: str = "UPSERT",
):
    return {
        "event_id": event_id,
        "seq_no": seq_no,
        "op": op,
        "truck_id": truck_id,
        "plate_no": "粤B-班次1冷",
        "corridor": "SZ-SH",
        "origin_hub": "深圳平湖冷库",
        "dest_hub": "上海嘉定冷链港",
        "zone_type": zone_type,
        "temp_c": -18.2 if zone_type == "FREEZER_M18" else 1.8,
        "compressor_bar": 13.6,
        "capacity_kg": 14500.0,
        "available_kg": available_kg,
        "distance_km": 1460.0,
        "window_start": start,
        "window_end": end,
        "unit_model": "ThermoKing-SLXi-300",
        "tags": tags or ["冻品干线", "医药GSP"],
    }


def _publish_two_shifts(tmp: Path) -> ReeferRuntimeContainer:
    container = ReeferRuntimeContainer(
        db_path=tmp / "shift.db",
        journal_dir=tmp / "journals",
    )
    result = container.publish_deltas(
        [
            shift_payload("evt-am", 1, AM_START, AM_END, 8000.0),
            shift_payload("evt-noon", 2, NOON_START, NOON_END, 7000.0),
        ],
        expected_epoch=0,
    )
    assert result["published"], result
    return container


class TestShiftAwareIndexAndDfBound(unittest.TestCase):
    """Requirements 3 & 4 at the index layer: shift documents and df <= N."""

    def test_same_batch_early_and_noon_become_independent_shift_docs(self) -> None:
        ingest = ReeferDeltaIngestService()
        batch = ingest.ingest_batch(
            [
                shift_payload("evt-am", 1, AM_START, AM_END, 8000.0),
                shift_payload("evt-noon", 2, NOON_START, NOON_END, 7000.0),
            ]
        )
        self.assertEqual(len(batch.accepted), 2)
        am, noon = batch.accepted
        self.assertEqual(am.composite_key, noon.composite_key)
        self.assertNotEqual(am.shift_key, noon.shift_key)

        snap = build_zone_inverted_snapshot(batch.accepted, epoch_id=1, config_hash="h-shift")
        self.assertEqual(snap.active_doc_count, 2)
        self.assertEqual(len(snap.docs), 2)
        windows = {doc.record.window.start_iso for doc in snap.docs.values()}
        self.assertEqual(windows, {AM_START, NOON_START})
        # Postings carry distinct shift keys (CJK text is indexed as unigrams/bigrams).
        self.assertEqual(len(set(snap.term_postings["冻品"])), 2)
        self.assertEqual(len(snap.term_postings["冻品"]), 2)
        self.assertEqual(len(snap.term_postings["干线"]), 2)

    def test_term_document_count_never_exceeds_weighting_document_total(self) -> None:
        ingest = ReeferDeltaIngestService()
        # Dense schedule: one truck+zone with 5 shifts sharing all keywords, plus a
        # second truck+zone with a single shift (two vehicle-zone weighting documents).
        sparse = shift_payload(
            "evt-s0", 1, AM_START, AM_END, 1000.0, truck_id="TRK-OTHER-02"
        )
        dense = [
            shift_payload(
                f"evt-dense-{i}",
                10 + i,
                f"2026-12-06T{6 + i:02d}:00:00+00:00",
                f"2026-12-06T{7 + i:02d}:00:00+00:00",
                5000.0 + i,
            )
            for i in range(5)
        ]
        batch = ingest.ingest_batch([sparse] + dense)
        snap = build_zone_inverted_snapshot(batch.accepted, epoch_id=1, config_hash="h-df")

        total_shift = snap.active_doc_count
        self.assertEqual(total_shift, 6)
        for term, df in snap.doc_freq.items():
            self.assertLessEqual(
                df,
                total_shift,
                f"shift df[{term!r}]={df} > N={total_shift}",
            )
            self.assertEqual(snap.term_document_count(term, "shift"), min(df, total_shift))

        # Vehicle-zone caliber deduplicates the dense truck's five shifts into one doc.
        self.assertEqual(snap.vehicle_doc_count, 2)
        for term, df in snap.vehicle_doc_freq.items():
            self.assertLessEqual(df, snap.vehicle_doc_count)
        self.assertEqual(snap.vehicle_doc_freq.get("冻品"), 2)
        self.assertEqual(snap.weighting_invariants(), ())
        self.assertTrue(snap.doc_freq_within_bounds())

    def test_bm25_idf_remains_non_negative_for_dense_shared_terms(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            container = _publish_two_shifts(Path(tmp))
            search = container.search_service
            query = LaneSearchQuery(
                query_id="q-df",
                corridor="SZ-SH",
                zone_type="FREEZER_M18",
                dispatch_at="2026-12-06T08:00:00+00:00",
                keywords=("冻品干线",),
                include_adjacent_shifts=False,
            )
            resp = search.score_single(query)
            self.assertFalse(resp.degraded)
            self.assertEqual(resp.total_candidates, 1)
            self.assertGreaterEqual(resp.hits[0].bm25_raw, 0.0)
            self.assertTrue(all(h.final_score == h.final_score for h in resp.hits))  # no NaN


class TestAdjacentShiftSearch(unittest.TestCase):
    """Requirement 1: same truck + same zone adjacent shifts are retrievable."""

    def test_service_adjacent_expansion_returns_neighbor_with_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            container = _publish_two_shifts(Path(tmp))
            search = container.search_service
            query = LaneSearchQuery(
                query_id="q-adj-am",
                corridor="SZ-SH",
                zone_type="FREEZER_M18",
                dispatch_at="2026-12-06T08:00:00+00:00",
                keywords=("冻品干线",),
                include_adjacent_shifts=True,
                adjacent_radius=1,
            )
            resp = search.score_single(query)
            self.assertFalse(resp.degraded)
            self.assertEqual(resp.anchor_count, 1)
            self.assertEqual(resp.adjacent_count, 1)
            self.assertEqual(resp.total_candidates, 2)

            by_window = {h.window_start: h for h in resp.hits}
            self.assertIn(AM_START, by_window)
            self.assertIn(NOON_START, by_window)
            anchor = by_window[AM_START]
            neighbor = by_window[NOON_START]
            self.assertFalse(anchor.adjacent)
            self.assertEqual(anchor.adjacency_relation, "ON_TIME")
            self.assertTrue(neighbor.adjacent)
            self.assertEqual(neighbor.adjacency_relation, "NEXT_SHIFT")
            self.assertEqual(neighbor.adjacency_distance, 1)
            # On-time anchor is ordered ahead of the expanded neighbor.
            self.assertEqual(resp.hits[0].window_start, AM_START)
            self.assertEqual([h.window_start for h in resp.adjacent_hits], [NOON_START])

    def test_query_alias_flags_enable_adjacency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            container = _publish_two_shifts(Path(tmp))
            query = LaneSearchQuery(
                query_id="q-alias",
                corridor="SZ-SH",
                zone_type="FREEZER_M18",
                dispatch_at="2026-12-06T13:00:00+00:00",
                adjacent_shifts=True,
            )
            resp = container.search_service.score_single(query)
            self.assertEqual(resp.adjacent_count, 1)
            self.assertEqual(resp.hits[0].window_start, NOON_START)
            prev = [h for h in resp.hits if h.adjacent][0]
            self.assertEqual(prev.adjacency_relation, "PREVIOUS_SHIFT")

    def test_container_search_defaults_to_adjacent_for_dispatch_queries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            container = _publish_two_shifts(Path(tmp))
            am = container.search_capacity(
                {
                    "query_id": "c-am",
                    "corridor": "SZ-SH",
                    "zone_type": "FREEZER_M18",
                    "dispatch_at": "2026-12-06T08:00:00+00:00",
                }
            )
            noon = container.search_capacity(
                {
                    "query_id": "c-noon",
                    "corridor": "SZ-SH",
                    "zone_type": "FREEZER_M18",
                    "dispatch_at": "2026-12-06T13:00:00+00:00",
                }
            )
            # Each departure moment finds its own covering shift...
            self.assertEqual(am["hits"][0]["window_start"], AM_START)
            self.assertEqual(noon["hits"][0]["window_start"], NOON_START)
            # ...and the adjacent same-truck/zone shift is present in both.
            self.assertIn(NOON_START, [h["window_start"] for h in am["hits"]])
            self.assertIn(AM_START, [h["window_start"] for h in noon["hits"]])

            strict = container.search_capacity(
                {
                    "query_id": "c-strict",
                    "corridor": "SZ-SH",
                    "zone_type": "FREEZER_M18",
                    "dispatch_at": "2026-12-06T08:00:00+00:00",
                    "include_adjacent_shifts": False,
                }
            )
            self.assertEqual(strict["total_candidates"], 1)
            self.assertEqual(strict["hits"][0]["window_start"], AM_START)

    def test_indexer_helper_lists_both_neighbors_for_three_shifts(self) -> None:
        ingest = ReeferDeltaIngestService()
        batch = ingest.ingest_batch(
            [
                shift_payload("e-am", 1, AM_START, AM_END, 8000.0),
                shift_payload("e-noon", 2, NOON_START, NOON_END, 7000.0),
                shift_payload("e-eve", 3, EVENING_START, EVENING_END, 6000.0),
            ]
        )
        snap = build_zone_inverted_snapshot(batch.accepted, 1, "h-3")
        noon_key = f"{TRUCK}::FREEZER_M18@{NOON_START}/{NOON_END}"
        neighbors = find_adjacent_shifts(snap, noon_key, radius=1)
        relations = [(doc.record.window.start_iso, relation, distance) for doc, relation, distance in neighbors]
        self.assertEqual(
            relations,
            [
                (AM_START, "PREVIOUS_SHIFT", 1),
                (EVENING_START, "NEXT_SHIFT", 1),
            ],
        )

        idx_svc = ThermalZoneIndexService()
        idx_svc.stage_snapshot(batch.accepted, epoch_id=1, config_hash="h-3")
        idx_svc.activate_generation(1, "h-3")
        via_service = idx_svc.query_adjacent_shifts(noon_key, radius=1)
        self.assertEqual({item["window_start"] for item in via_service}, {AM_START, EVENING_START})


class TestShiftPeriodStatistics(unittest.TestCase):
    """Requirement 2: 分班统计 reflects supply per time period and truck density."""

    def test_period_statistics_count_early_and_noon_supply(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            container = _publish_two_shifts(Path(tmp))
            stats = container.shift_statistics()
            periods = {p["period"]: p for p in stats["by_period"]}
            self.assertEqual(periods["MORNING"]["label"], "早班")
            self.assertEqual(periods["MORNING"]["shift_count"], 1)
            self.assertAlmostEqual(periods["MORNING"]["available_kg"], 8000.0, places=3)
            self.assertEqual(periods["NOON"]["label"], "午班")
            self.assertEqual(periods["NOON"]["shift_count"], 1)
            self.assertAlmostEqual(periods["NOON"]["available_kg"], 7000.0, places=3)
            self.assertEqual(stats["total_shifts"], 2)
            self.assertEqual(stats["total_trucks"], 1)
            self.assertEqual(stats["total_vehicle_zones"], 1)
            density = stats["truck_shift_density"]
            self.assertEqual(len(density), 1)
            self.assertEqual(density[0]["truck_id"], TRUCK)
            self.assertEqual(density[0]["shift_count"], 2)
            self.assertTrue(stats["weighting"]["shift_basis"]["within_bounds"])
            self.assertTrue(stats["weighting"]["vehicle_zone_basis"]["within_bounds"])
            self.assertEqual(stats["weighting"]["violations"], [])

            status = container.status_snapshot()
            self.assertIn("shift_statistics", status)
            shifts = container.list_shifts()
            self.assertEqual({s["window_start"] for s in shifts}, {AM_START, NOON_START})


class TestLoadReconciliationVouchers(unittest.TestCase):
    """Requirement 5: publish/revoke vouchers reconcile before/after load net changes."""

    def test_publish_modify_and_revoke_load_net_changes_are_auditable(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            container = _publish_two_shifts(tmp_path)

            ep1 = container.pointer_service.list_generations(limit=5)
            self.assertEqual(ep1[0]["epoch_id"], 1)
            v1 = container.reconcile_service.list_vouchers(limit=10)
            v1_latest = next(v for v in v1 if v["epoch_id"] == 1)
            self.assertTrue(v1_latest["reconciled"])
            lr1 = v1_latest["load_reconciliation"]
            self.assertTrue(lr1["conservation_ok"])
            self.assertEqual(lr1["before_load_kg"], 0.0)
            self.assertEqual(lr1["after_load_kg"], 15000.0)
            self.assertEqual(lr1["net_delta_kg"], 15000.0)
            self.assertEqual(len(lr1["changes"]), 2)
            # Atomic JSON voucher snapshot carries the same load audit.
            json_file = tmp_path / "journals" / f"{v1_latest['voucher_id']}.json"
            self.assertTrue(json_file.is_file())
            on_disk = json.loads(json_file.read_text(encoding="utf-8"))
            self.assertEqual(on_disk["load_reconciliation"]["net_delta_kg"], 15000.0)

            # 改载: same morning shift window, newer seq, 8000 -> 6200 (-1800).
            ep2 = container.publish_deltas(
                [shift_payload("evt-am-reload", 10, AM_START, AM_END, 6200.0)],
                expected_epoch=1,
            )
            self.assertTrue(ep2["published"])
            receipt2 = ep2["receipt"]
            self.assertEqual(receipt2["new_epoch"], 2)
            self.assertTrue(receipt2["reconciled"])
            lr2 = receipt2["load_reconciliation"]
            self.assertEqual(lr2["before_load_kg"], 15000.0)
            self.assertEqual(lr2["after_load_kg"], 13200.0)
            self.assertEqual(lr2["net_delta_kg"], -1800.0)
            self.assertEqual(lr2["updated_load_delta_kg"], -1800.0)
            update = [c for c in lr2["changes"] if c["change_kind"] == "LOAD_UPDATE"]
            self.assertEqual(len(update), 1)
            self.assertEqual(update[0]["before_available_kg"], 8000.0)
            self.assertEqual(update[0]["after_available_kg"], 6200.0)
            self.assertEqual(update[0]["delta_kg"], -1800.0)

            # Fault revoke of the truck+zone rolls back to healthy epoch 1 and strips
            # both of this truck's shifts; the voucher must show the net decrease.
            order = container.revoke_fault(
                {
                    "alarm_id": "ALM-SHIFT-1",
                    "truck_id": TRUCK,
                    "zone_type": "FREEZER_M18",
                    "fault_code": "COMP_PRESSURE_DROP",
                    "observed_temp_c": -10.5,
                    "observed_pressure_bar": 5.0,
                    "reported_at": "2026-12-06T09:00:00+00:00",
                },
                expected_epoch=2,
            )
            self.assertEqual(order["status"], "ROLLED_BACK")
            self.assertEqual(order["new_epoch"], 3)
            self.assertEqual(order["rollback_to_epoch"], 1)
            self.assertEqual(order["revoked_keys"], [f"{TRUCK}::FREEZER_M18"])
            # Before the rollback the active generation held AM=6200 (改载后) + noon=7000.
            self.assertEqual(order["load_before_kg"], 13200.0)
            self.assertEqual(order["load_after_kg"], 0.0)
            self.assertEqual(order["net_load_delta_kg"], -13200.0)
            self.assertEqual(order["revoked_load_kg"], 13200.0)
            rev_lr = order["load_reconciliation"]
            self.assertTrue(rev_lr["conservation_ok"])
            revoked_items = [c for c in rev_lr["changes"] if c["change_kind"] == "FAULT_REVOKED"]
            self.assertEqual({c["window_start"] for c in revoked_items}, {AM_START, NOON_START})
            self.assertAlmostEqual(
                sum(c["delta_kg"] for c in revoked_items), -13200.0, places=3
            )

            vouchers = container.reconcile_service.list_vouchers(limit=10)
            by_epoch = {v["epoch_id"]: v for v in vouchers}
            self.assertTrue(all(v["reconciled"] for v in vouchers),
                            [v["discrepancies"] for v in vouchers if not v["reconciled"]])
            revoke_voucher = by_epoch[3]
            self.assertEqual(revoke_voucher["epoch_ledger"]["action"], "ROLLBACK")
            self.assertEqual(revoke_voucher["epoch_ledger"]["prev_epoch"], 2)
            self.assertEqual(
                revoke_voucher["revoke_ledger"]["revoked_load_kg"], 13200.0
            )
            self.assertEqual(
                revoke_voucher["load_reconciliation"]["net_delta_kg"], -13200.0
            )

            # The faulted truck no longer appears in any time-anchored search.
            after = container.search_capacity(
                {
                    "query_id": "q-after",
                    "corridor": "SZ-SH",
                    "zone_type": "FREEZER_M18",
                    "dispatch_at": "2026-12-06T13:00:00+00:00",
                }
            )
            self.assertTrue(after["degraded"])
            self.assertEqual(after["total_candidates"], 0)

    def test_reconcile_helper_accepts_records_and_dicts(self) -> None:
        ingest = ReeferDeltaIngestService()
        batch = ingest.ingest_batch(
            [shift_payload("e1", 1, AM_START, AM_END, 8000.0)]
        )
        before = batch.accepted
        after_batch = ingest.ingest_batch(
            [shift_payload("e2", 2, AM_START, AM_END, 6200.0)]
        )
        recon = reconcile_load_between(before, after_batch.accepted, action="PUBLISH")
        self.assertEqual(recon.net_delta_kg, -1800.0)
        # Serialized dict form (WAL payloads) yields the same shift-keyed result.
        recon_dict = reconcile_load_between(
            [r.to_dict() for r in before],
            [r.to_dict() for r in after_batch.accepted],
        )
        self.assertEqual(recon_dict.net_delta_kg, -1800.0)
        self.assertEqual(recon_dict.changes[0].change_kind, "LOAD_UPDATE")

    def test_voucher_persisted_to_sqlite_with_load_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            wal = ReeferWalEngine(tmp_path / "v.db")
            from cold_truck_index.reefer_reconcile_log import (
                EpochLedgerEntry,
                IngestLedgerEntry,
                ReconcileJournalService,
                RevokeLedgerEntry,
                SegmentLedgerEntry,
            )

            svc = ReconcileJournalService(wal_engine=wal, journal_dir=tmp_path / "j")
            svc.apply_generation_config(1, "hash-load-1")
            recon = reconcile_load_between(
                [],
                ReeferDeltaIngestService().ingest_batch(
                    [shift_payload("e1", 1, AM_START, AM_END, 8000.0)]
                ).accepted,
            )

            voucher = svc.record_voucher(
                indexed_doc_count=1,
                indexed_capacity_kg=8000.0,
                ingest_ledger=IngestLedgerEntry(1, 0, 8000.0),
                segment_ledger=SegmentLedgerEntry("seg-1", 1, 0, 8000.0, "sha"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 0, 1, 1, 1, "hash-load-1"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
                load_reconciliation=recon,
            )
            self.assertTrue(voucher.reconciled)
            rows = svc.list_vouchers()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["load_reconciliation"]["net_delta_kg"], 8000.0)


class TestAdjacentShiftHttpApi(unittest.TestCase):
    """Live HTTP coverage for adjacency search and shift statistics routes."""

    def test_http_search_and_shift_stats_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            server, container = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "http_shift.db",
                journal_dir=Path(tmp) / "journals",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"

                def post(path: str, payload: dict) -> dict:
                    req = urllib.request.Request(
                        f"{base}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return json.loads(resp.read().decode("utf-8"))

                def get(path: str) -> dict:
                    with urllib.request.urlopen(f"{base}{path}", timeout=5) as resp:
                        return json.loads(resp.read().decode("utf-8"))

                pub = post(
                    "/api/v1/reefer/delta/publish",
                    {"deltas": [
                        shift_payload("evt-am", 1, AM_START, AM_END, 8000.0),
                        shift_payload("evt-noon", 2, NOON_START, NOON_END, 7000.0),
                    ], "expected_epoch": 0},
                )
                self.assertTrue(pub["published"])

                search = post(
                    "/api/v1/reefer/search",
                    {
                        "query_id": "http-adj",
                        "corridor": "SZ-SH",
                        "zone_type": "FREEZER_M18",
                        "dispatch_at": "2026-12-06T08:00:00+00:00",
                    },
                )
                self.assertEqual(search["anchor_count"], 1)
                self.assertEqual(search["adjacent_count"], 1)
                windows = [h["window_start"] for h in search["hits"]]
                self.assertEqual(windows[0], AM_START)
                self.assertIn(NOON_START, windows)

                stats = get("/api/v1/reefer/shift-stats")["shift_statistics"]
                periods = {p["period"]: p["shift_count"] for p in stats["by_period"]}
                self.assertEqual(periods["MORNING"], 1)
                self.assertEqual(periods["NOON"], 1)

                shifts = get("/api/v1/reefer/shifts?zone_type=FREEZER_M18")["shifts"]
                self.assertEqual(len(shifts), 2)

                routes = get("/routes")["routes"]
                paths = {r["path"] for r in routes}
                self.assertIn("/api/v1/reefer/shift-stats", paths)
                self.assertIn("/api/v1/reefer/shifts", paths)
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
