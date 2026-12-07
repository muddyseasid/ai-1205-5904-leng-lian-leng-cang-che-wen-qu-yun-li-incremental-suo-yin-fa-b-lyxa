"""End-to-end tests covering full workflow, CLI demo/degraded, and live ThreadingHTTPServer."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from cold_truck_index.cli import run_degraded, run_demo
from cold_truck_index.core.reefer_wal_engine import default_project_root
from cold_truck_index.server import ReeferRuntimeContainer, create_server


class TestEndToEndColdTruckIndex(unittest.TestCase):
    """End-to-end integration tests across all 7 modules, CLI, and live HTTP server."""

    def test_cli_demo_publishes_searches_and_rolls_back(self) -> None:
        result = run_demo()
        self.assertEqual(result["mode"], "demo")
        self.assertEqual(result["epoch1_publish"]["new_epoch"], 1)
        self.assertEqual(result["epoch2_publish"]["new_epoch"], 2)
        self.assertEqual(result["fault_revoke_order"]["new_epoch"], 3)
        self.assertEqual(result["fault_revoke_order"]["rollback_to_epoch"], 1)
        self.assertTrue(result["latest_voucher_reconciled"])

        before_trucks = [h["truck_id"] for h in result["search_before_fault"]["hits"]]
        after_trucks = [h["truck_id"] for h in result["search_after_fault"]["hits"]]
        self.assertIn("TRK-GD-91804", before_trucks)
        self.assertNotIn("TRK-GD-91804", after_trucks)
        self.assertIn("TRK-ZJ-51827", after_trucks)

    def test_cli_degraded_blocks_dirty_events_empty_recall_and_stale_epoch(self) -> None:
        result = run_degraded()
        self.assertEqual(result["mode"], "degraded")
        self.assertFalse(result["dirty_delta_outcome"]["published"])
        self.assertEqual(result["dirty_delta_outcome"]["ingest"]["rejected_count"], 4)
        self.assertTrue(result["empty_recall_outcome"]["degraded"])
        self.assertEqual(result["empty_recall_outcome"]["degrade_reason"], "EMPTY_RECALL_CANDIDATES")
        self.assertTrue(result["stale_fencing_blocked"])

    def test_config_hash_propagates_across_three_modules_on_publish_and_rollback(self) -> None:
        """Publish and rollback propagate config_hash across indexer, search, and reconcile."""
        data_dir = default_project_root() / "sample_data"
        base = json.loads((data_dir / "reefer_fleet_segments.json").read_text(encoding="utf-8"))
        deltas = json.loads((data_dir / "lane_dispatch_deltas.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            container = ReeferRuntimeContainer(
                db_path=Path(tmp) / "e2e_hash.db",
                journal_dir=Path(tmp) / "journals",
            )
            ep1 = container.publish_deltas(base["fleet_records"], expected_epoch=0)
            h1 = ep1["receipt"]["config_hash"]
            snap1 = container.status_snapshot()
            self.assertEqual(snap1["module_hashes"]["thermal_zone_indexer"], h1)
            self.assertEqual(snap1["module_hashes"]["lane_capacity_search"], h1)
            self.assertEqual(snap1["module_hashes"]["reefer_reconcile_log"], h1)

            ep2 = container.publish_deltas(deltas["deltas"], expected_epoch=1)
            h2 = ep2["receipt"]["config_hash"]
            self.assertNotEqual(h1, h2)
            snap2 = container.status_snapshot()
            self.assertEqual(snap2["module_hashes"]["thermal_zone_indexer"], h2)
            self.assertEqual(snap2["module_hashes"]["lane_capacity_search"], h2)
            self.assertEqual(snap2["module_hashes"]["reefer_reconcile_log"], h2)

            order = container.revoke_fault(deltas["fault_alarm_scenario"], expected_epoch=2)
            h3 = order["config_hash"]
            self.assertNotEqual(h2, h3)
            snap3 = container.status_snapshot()
            self.assertEqual(snap3["module_hashes"]["thermal_zone_indexer"], h3)
            self.assertEqual(snap3["module_hashes"]["lane_capacity_search"], h3)
            self.assertEqual(snap3["module_hashes"]["reefer_reconcile_log"], h3)

    def test_wal_restart_rehydrates_active_generation(self) -> None:
        data_dir = default_project_root() / "sample_data"
        base = json.loads((data_dir / "reefer_fleet_segments.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "restart.db"
            j_dir = Path(tmp) / "journals"
            c1 = ReeferRuntimeContainer(db_path=db_path, journal_dir=j_dir)
            pub = c1.publish_deltas(base["fleet_records"], expected_epoch=0)
            expected_hash = pub["receipt"]["config_hash"]

            # Cold-start second container pointing at the same SQLite WAL
            c2 = ReeferRuntimeContainer(db_path=db_path, journal_dir=j_dir)
            status = c2.status_snapshot()
            self.assertEqual(status["pointer"]["current_epoch"], 1)
            self.assertEqual(status["module_hashes"]["lane_capacity_search"], expected_hash)
            search_res = c2.search_capacity({"corridor": "SZ-SH", "zone_type": "FREEZER_M18"})
            self.assertEqual(search_res["epoch_id"], 1)
            self.assertEqual(search_res["total_candidates"], 2)

    def test_live_http_server_publish_search_revoke_and_generations(self) -> None:
        data_dir = default_project_root() / "sample_data"
        base = json.loads((data_dir / "reefer_fleet_segments.json").read_text(encoding="utf-8"))
        deltas = json.loads((data_dir / "lane_dispatch_deltas.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            server, _ = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "http_test.db",
                journal_dir=Path(tmp) / "journals",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{port}"

                with urllib.request.urlopen(f"{base_url}/healthz", timeout=3) as resp:
                    health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

                with urllib.request.urlopen(f"{base_url}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 5)

                ep1 = self._post_json(
                    f"{base_url}/api/v1/reefer/delta/publish",
                    {"deltas": base["fleet_records"], "expected_epoch": 0},
                )
                self.assertTrue(ep1["published"])
                self.assertEqual(ep1["receipt"]["new_epoch"], 1)

                # Conflict check over HTTP (409) when expected_epoch is stale
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    self._post_json(
                        f"{base_url}/api/v1/reefer/delta/publish",
                        {"deltas": deltas["deltas"], "expected_epoch": 0},
                    )
                self.assertEqual(ctx.exception.code, 409)

                ep2 = self._post_json(
                    f"{base_url}/api/v1/reefer/delta/publish",
                    {"deltas": deltas["deltas"], "expected_epoch": 1},
                )
                self.assertEqual(ep2["receipt"]["new_epoch"], 2)

                search_res = self._post_json(
                    f"{base_url}/api/v1/reefer/search",
                    {"corridor": "SZ-SH", "zone_type": "FREEZER_M18", "keywords": ["冻品干线"]},
                )
                self.assertEqual(search_res["epoch_id"], 2)
                self.assertEqual(search_res["total_candidates"], 2)

                revoke_res = self._post_json(
                    f"{base_url}/api/v1/reefer/fault/revoke",
                    {"alarm": deltas["fault_alarm_scenario"], "expected_epoch": 2},
                )
                self.assertEqual(revoke_res["status"], "ROLLED_BACK")
                self.assertEqual(revoke_res["new_epoch"], 3)

                with urllib.request.urlopen(f"{base_url}/api/v1/reefer/generations", timeout=3) as resp:
                    gens = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(gens["pointer"]["current_epoch"], 3)
                self.assertEqual(len(gens["generations"]), 3)
            finally:
                server.shutdown()
                server.server_close()

    def test_batch_search_over_http_matches_single_queries(self) -> None:
        data_dir = default_project_root() / "sample_data"
        base = json.loads((data_dir / "reefer_fleet_segments.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            server, _ = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "http_batch.db",
                journal_dir=Path(tmp) / "journals",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base_url = f"http://127.0.0.1:{port}"
                self._post_json(
                    f"{base_url}/api/v1/reefer/delta/publish",
                    {"deltas": base["fleet_records"], "expected_epoch": 0},
                )
                q1 = {"query_id": "hb-1", "corridor": "SZ-SH", "zone_type": "FREEZER_M18"}
                q2 = {"query_id": "hb-2", "corridor": "BJ-TJ", "zone_type": "CHILLER_P2"}
                s1 = self._post_json(f"{base_url}/api/v1/reefer/search", q1)
                s2 = self._post_json(f"{base_url}/api/v1/reefer/search", q2)
                batch = self._post_json(
                    f"{base_url}/api/v1/reefer/search",
                    {"queries": [q1, q2]},
                )
                self.assertEqual(batch["batch_size"], 2)
                self.assertEqual(batch["results"], [s1, s2])
            finally:
                server.shutdown()
                server.server_close()

    @staticmethod
    def _post_json(url: str, payload: dict) -> dict:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))


if __name__ == "__main__":
    unittest.main()
