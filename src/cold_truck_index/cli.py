"""Command-line interface for cold_truck_index (demo, degraded, publish-delta, revoke-fault)."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from cold_truck_index.compressor_revoke_ops import StaleFencingEpochError
from cold_truck_index.core.reefer_wal_engine import default_project_root
from cold_truck_index.server import ReeferRuntimeContainer


def _data_dir() -> Path:
    return Path(os.environ.get("REEFER_DATA_DIR", str(default_project_root() / "sample_data")))


def _load_json(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def run_demo() -> dict[str, Any]:
    """Run full dual-zone delta publish, search, compressor fault rollback, and reconcile flow."""
    data_dir = _data_dir()
    base_data = _load_json(data_dir / "reefer_fleet_segments.json")
    delta_data = _load_json(data_dir / "lane_dispatch_deltas.json")

    with tempfile.TemporaryDirectory(prefix="cold_truck_demo_") as tmpdir:
        tmp = Path(tmpdir)
        container = ReeferRuntimeContainer(
            db_path=tmp / "demo_cold_truck.db",
            journal_dir=tmp / "journals",
        )
        ep1 = container.publish_deltas(base_data["fleet_records"], expected_epoch=0)
        ep2 = container.publish_deltas(delta_data["deltas"], expected_epoch=1)

        search_before_fault = container.search_capacity(
            {
                "query_id": "demo-q-before",
                "corridor": "SZ-SH",
                "zone_type": "FREEZER_M18",
                "min_capacity_kg": 4000.0,
                "dispatch_at": "2026-12-05T11:00:00+00:00",
                "keywords": ["冻品干线", "医药GSP"],
                "top_k": 5,
            }
        )

        fault_order = container.revoke_fault(
            alarm_payload=delta_data["fault_alarm_scenario"],
            expected_epoch=2,
        )

        search_after_fault = container.search_capacity(
            {
                "query_id": "demo-q-after",
                "corridor": "SZ-SH",
                "zone_type": "FREEZER_M18",
                "min_capacity_kg": 4000.0,
                "dispatch_at": "2026-12-05T11:00:00+00:00",
                "keywords": ["冻品干线", "医药GSP"],
                "top_k": 5,
            }
        )

        status = container.status_snapshot()
        return {
            "mode": "demo",
            "epoch1_publish": ep1["receipt"],
            "epoch2_publish": ep2["receipt"],
            "search_before_fault": search_before_fault,
            "fault_revoke_order": fault_order,
            "search_after_fault": search_after_fault,
            "module_hashes": status["module_hashes"],
            "pointer": status["pointer"],
            "latest_voucher_reconciled": status["recent_vouchers"][0]["reconciled"],
        }


def run_degraded() -> dict[str, Any]:
    """Exercise dirty windows, thermal excursions, empty recall, and stale fencing protection."""
    data_dir = _data_dir()
    base_data = _load_json(data_dir / "reefer_fleet_segments.json")
    dirty_data = _load_json(data_dir / "dirty_reefer_events.json")

    with tempfile.TemporaryDirectory(prefix="cold_truck_degraded_") as tmpdir:
        tmp = Path(tmpdir)
        container = ReeferRuntimeContainer(
            db_path=tmp / "degraded_cold_truck.db",
            journal_dir=tmp / "journals",
        )
        ep1 = container.publish_deltas(base_data["fleet_records"], expected_epoch=0)
        dirty_publish = container.publish_deltas(dirty_data["dirty_deltas"], expected_epoch=1)
        empty_search = container.search_capacity(dirty_data["empty_recall_query"])

        stale_probe = dirty_data["stale_commit_probe"]
        stale_blocked = False
        stale_error = ""
        try:
            container.revoke_fault(
                alarm_payload={
                    "alarm_id": stale_probe["alarm_id"],
                    "truck_id": "TRK-GD-91804",
                    "zone_type": "FREEZER_M18",
                    "fault_code": "COMP_PRESSURE_DROP",
                    "observed_temp_c": -10.5,
                    "observed_pressure_bar": 5.0,
                    "reported_at": "2026-12-05T12:00:00+00:00",
                },
                expected_epoch=int(stale_probe["expected_epoch"]),
            )
        except StaleFencingEpochError as exc:
            stale_blocked = True
            stale_error = str(exc)

        return {
            "mode": "degraded",
            "baseline_epoch": ep1["receipt"]["new_epoch"],
            "dirty_delta_outcome": dirty_publish,
            "empty_recall_outcome": empty_search,
            "stale_fencing_blocked": stale_blocked,
            "stale_fencing_error": stale_error,
        }


def run_publish_delta(input_path: str, db_path: str | None, expected_epoch: int | None) -> dict[str, Any]:
    """CLI handler for publish-delta subcommand."""
    payload = _load_json(input_path)
    deltas = payload.get("deltas") or payload.get("fleet_records")
    if not isinstance(deltas, list):
        raise ValueError("Input JSON must contain a 'deltas' or 'fleet_records' array")
    container = ReeferRuntimeContainer(db_path=db_path)
    return container.publish_deltas(deltas, expected_epoch=expected_epoch)


def run_revoke_fault(input_path: str, db_path: str | None, expected_epoch: int | None) -> dict[str, Any]:
    """CLI handler for revoke-fault subcommand."""
    payload = _load_json(input_path)
    alarm = payload.get("fault_alarm_scenario") or payload.get("alarm") or payload
    container = ReeferRuntimeContainer(db_path=db_path)
    return container.revoke_fault(alarm_payload=alarm, expected_epoch=expected_epoch)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint supporting demo, degraded, publish-delta, and revoke-fault."""
    parser = argparse.ArgumentParser(
        prog="cold_truck_index.cli",
        description="Cold-chain reefer capacity incremental index & fault rollback CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run full publish -> search -> fault rollback demo")
    sub.add_parser("degraded", help="Run degraded edge-case validation & empty-recall probe")

    pub_p = sub.add_parser("publish-delta", help="Ingest delta JSON and publish generation")
    pub_p.add_argument("--input", required=True, help="Path to delta JSON file")
    pub_p.add_argument("--db", default=None, help="SQLite WAL database path")
    pub_p.add_argument("--expected-epoch", type=int, default=None, help="CAS expected epoch")

    rev_p = sub.add_parser("revoke-fault", help="Process compressor fault alarm and rollback")
    rev_p.add_argument("--input", required=True, help="Path to fault alarm JSON file")
    rev_p.add_argument("--db", default=None, help="SQLite WAL database path")
    rev_p.add_argument("--expected-epoch", type=int, default=None, help="Fencing expected epoch")

    args = parser.parse_args(argv)
    if args.command == "demo":
        output = run_demo()
    elif args.command == "degraded":
        output = run_degraded()
    elif args.command == "publish-delta":
        output = run_publish_delta(args.input, args.db, args.expected_epoch)
    elif args.command == "revoke-fault":
        output = run_revoke_fault(args.input, args.db, args.expected_epoch)
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
