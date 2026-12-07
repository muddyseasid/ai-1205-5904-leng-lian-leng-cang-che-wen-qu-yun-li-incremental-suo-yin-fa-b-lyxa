"""Stdlib ThreadingHTTPServer and runtime container for cold_truck_index."""

from __future__ import annotations

import argparse
import json
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from cold_truck_index.compressor_revoke_ops import (
    CompressorRevokeService,
    FaultAlarmEvent,
    StaleFencingEpochError,
)
from cold_truck_index.core.reefer_wal_engine import (
    OptimisticLockError,
    ReeferWalEngine,
)
from cold_truck_index.gen_pointer_switch import GenPointerSwitchService
from cold_truck_index.lane_capacity_search import (
    LaneCapacitySearchService,
    LaneSearchQuery,
)
from cold_truck_index.reefer_delta_ingest import ReeferDeltaIngestService
from cold_truck_index.reefer_reconcile_log import ReconcileJournalService
from cold_truck_index.reefer_segment_pack import (
    OverlappingWindowConflictError,
    ReeferSegmentPackService,
)
from cold_truck_index.thermal_zone_indexer import (
    StaleGenerationSyncError,
    ThermalZoneIndexService,
)


ROUTE_TABLE = [
    {"method": "GET", "path": "/healthz", "summary": "Service and WAL health probe"},
    {"method": "GET", "path": "/routes", "summary": "List available API routes"},
    {"method": "POST", "path": "/api/v1/reefer/delta/publish", "summary": "Ingest deltas and atomically switch generation"},
    {"method": "POST", "path": "/api/v1/reefer/fault/revoke", "summary": "Process compressor fault alarm and rollback"},
    {"method": "POST", "path": "/api/v1/reefer/search", "summary": "Single or batch multi-lane reefer capacity search"},
    {"method": "GET", "path": "/api/v1/reefer/generations", "summary": "Inspect WAL generation pointer, snapshots, and vouchers"},
    {"method": "GET", "path": "/api/v1/reefer/shift-stats", "summary": "Per-time-period shift supply statistics and weighting diagnostics"},
    {"method": "GET", "path": "/api/v1/reefer/shifts", "summary": "List active shifts with truck/zone/window identity"},
]


class ReeferRuntimeContainer:
    """Wires all 7 independent subsystem services over a shared SQLite WAL engine."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        journal_dir: str | Path | None = None,
    ) -> None:
        self.lock = threading.RLock()
        self.wal = ReeferWalEngine(db_path=db_path)
        self.ingest_service = ReeferDeltaIngestService()
        self.index_service = ThermalZoneIndexService()
        self.segment_service = ReeferSegmentPackService(wal_engine=self.wal)
        self.search_service = LaneCapacitySearchService(index_service=self.index_service)
        self.reconcile_service = ReconcileJournalService(
            wal_engine=self.wal,
            journal_dir=journal_dir,
        )
        self.pointer_service = GenPointerSwitchService(
            wal_engine=self.wal,
            index_service=self.index_service,
            segment_service=self.segment_service,
            search_service=self.search_service,
            reconcile_service=self.reconcile_service,
        )
        self.revoke_service = CompressorRevokeService(
            wal_engine=self.wal,
            pointer_service=self.pointer_service,
            ingest_service=self.ingest_service,
        )
        self._restore_active_generation_from_wal()

    def _restore_active_generation_from_wal(self) -> None:
        """Rehydrate in-memory snapshot and config_hash if WAL already holds an active epoch."""
        ptr = self.pointer_service.current_pointer()
        if ptr.current_epoch <= 0:
            return
        payload = self.pointer_service.load_snapshot_payload(ptr.current_epoch)
        if payload is None:
            return
        raw_records = payload["segment"]["records"]
        records = self.ingest_service.deserialize_records(raw_records)
        self.segment_service.pack_generation_segment(
            base_segments=(),
            incoming_records=records,
            epoch_id=ptr.current_epoch,
            tier=str(payload["segment"].get("tier", "L1_COMPACTED")),
        )
        self.index_service.stage_snapshot(
            records=records,
            epoch_id=ptr.current_epoch,
            config_hash=ptr.config_hash,
        )
        self.index_service.apply_generation_config(ptr.current_epoch, ptr.config_hash)
        self.search_service.apply_generation_config(ptr.current_epoch, ptr.config_hash)
        self.reconcile_service.apply_generation_config(ptr.current_epoch, ptr.config_hash)

    def publish_deltas(
        self,
        raw_deltas: list[dict[str, Any]],
        expected_epoch: int | None = None,
        strict_overlap: bool = False,
    ) -> dict[str, Any]:
        """Validate delta batch and atomically publish a new index generation."""
        with self.lock:
            ingest_res = self.ingest_service.ingest_batch(raw_deltas)
            if not ingest_res.accepted:
                return {
                    "published": False,
                    "reason": "NO_VALID_DELTAS",
                    "ingest": ingest_res.to_dict(),
                }
            receipt = self.pointer_service.publish_generation(
                ingest_result=ingest_res,
                expected_epoch=expected_epoch,
                strict_overlap=strict_overlap,
            )
            return {
                "published": True,
                "receipt": receipt.to_dict(),
                "ingest": {
                    "accepted_count": len(ingest_res.accepted),
                    "rejected_count": len(ingest_res.rejected),
                    "rejected": [r.to_dict() for r in ingest_res.rejected],
                },
            }

    def revoke_fault(
        self,
        alarm_payload: dict[str, Any],
        expected_epoch: int | None = None,
    ) -> dict[str, Any]:
        """Evaluate compressor fault alarm and execute fenced generation rollback."""
        with self.lock:
            alarm = FaultAlarmEvent(
                alarm_id=str(alarm_payload["alarm_id"]),
                truck_id=str(alarm_payload["truck_id"]),
                zone_type=str(alarm_payload["zone_type"]),
                fault_code=str(alarm_payload["fault_code"]),
                observed_temp_c=float(alarm_payload["observed_temp_c"]),
                observed_pressure_bar=float(alarm_payload["observed_pressure_bar"]),
                reported_at=str(alarm_payload["reported_at"]),
                reason=str(alarm_payload.get("reason", "")),
                revoke_all_zones=bool(alarm_payload.get("revoke_all_zones", False)),
            )
            order = self.revoke_service.process_fault_alarm(
                alarm=alarm,
                expected_epoch=expected_epoch,
            )
            return order.to_dict()

    def search_capacity(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute single or batch capacity search against active generation."""
        with self.lock:
            if "queries" in payload and isinstance(payload["queries"], list):
                queries = [self._parse_query(item, idx) for idx, item in enumerate(payload["queries"], 1)]
                responses = self.search_service.score_batch(queries)
                return {
                    "batch_size": len(responses),
                    "results": [resp.to_dict() for resp in responses],
                }
            query = self._parse_query(payload, 1)
            return self.search_service.score_single(query).to_dict()

    @staticmethod
    def _parse_query(item: dict[str, Any], idx: int) -> LaneSearchQuery:
        raw_kw = item.get("keywords") or []
        keywords = tuple(str(k) for k in raw_kw) if isinstance(raw_kw, list) else (str(raw_kw),)
        dispatch_at = str(item["dispatch_at"]) if item.get("dispatch_at") else None

        # Adjacent-shift expansion accepts several vocabulary aliases. A time-anchored
        # query surfaces same-truck/same-zone neighboring shifts by default so the route
        # interface can always answer "find the adjacent shifts"; callers may disable
        # it explicitly with any of the boolean aliases set to false.
        flag_keys = (
            "include_adjacent_shifts",
            "include_adjacent",
            "adjacent_shifts",
            "with_adjacent",
            "include_neighbor_shifts",
            "include_neighbors",
            "expand_adjacent",
            "expand_adjacent_shifts",
            "show_adjacent",
            "adjacent",
        )
        adjacency_flag: bool | None = None
        for key in flag_keys:
            if key in item and item[key] is not None:
                adjacency_flag = bool(item[key])
                break
        if adjacency_flag is None:
            adjacency_flag = dispatch_at is not None

        radius_keys = (
            "adjacent_radius",
            "adjacent_shift_radius",
            "neighbor_radius",
            "shift_radius",
            "adjacent_depth",
            "adjacent_limit",
            "max_adjacent_shifts",
        )
        radius = 1
        for key in radius_keys:
            if item.get(key) is not None:
                try:
                    radius = int(item[key])
                except (TypeError, ValueError):
                    radius = 1
                break

        return LaneSearchQuery(
            query_id=str(item.get("query_id") or f"q-{idx:03d}"),
            corridor=str(item["corridor"]) if item.get("corridor") else None,
            zone_type=str(item["zone_type"]) if item.get("zone_type") else None,
            min_capacity_kg=float(item.get("min_capacity_kg", 0.0)),
            dispatch_at=dispatch_at,
            keywords=keywords,
            top_k=int(item.get("top_k", 10)),
            include_adjacent_shifts=adjacency_flag,
            adjacent_radius=radius,
        )

    def shift_statistics(self) -> dict[str, Any]:
        """Per-period shift supply statistics for the active generation."""
        with self.lock:
            return self.index_service.shift_statistics()

    def list_shifts(
        self,
        zone_type: str | None = None,
        corridor: str | None = None,
    ) -> list[dict[str, Any]]:
        """List active shifts in the active generation."""
        with self.lock:
            return self.index_service.list_shifts(zone_type=zone_type, corridor=corridor)

    def status_snapshot(self) -> dict[str, Any]:
        """Return WAL pointer, module config_hashes, generations, and vouchers."""
        with self.lock:
            ptr = self.pointer_service.current_pointer()
            return {
                "pointer": ptr.to_dict(),
                "journal_mode": self.wal.fetch_journal_mode(),
                "module_hashes": {
                    "thermal_zone_indexer": self.index_service.active_config_hash,
                    "lane_capacity_search": self.search_service.active_config_hash,
                    "reefer_reconcile_log": self.reconcile_service.active_config_hash,
                },
                "generations": self.pointer_service.list_generations(limit=20),
                "recent_vouchers": self.reconcile_service.list_vouchers(limit=10),
                "recent_revokes": self.revoke_service.list_revoke_orders(limit=10),
                "shift_statistics": self.index_service.shift_statistics(),
            }


def make_handler_class(container: ReeferRuntimeContainer) -> type[BaseHTTPRequestHandler]:
    """Create a BaseHTTPRequestHandler bound to a ReeferRuntimeContainer."""

    class ReeferRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def _read_json_body(self) -> dict[str, Any]:
            raw_len = self.headers.get("Content-Length", "0")
            length = int(raw_len) if raw_len.isdigit() else 0
            if length <= 0:
                return {}
            data = self.rfile.read(length)
            parsed = json.loads(data.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON body must be an object")
            return parsed

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            if path == "/healthz":
                ptr = container.pointer_service.current_pointer()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "cold-truck-index",
                        "journal_mode": container.wal.fetch_journal_mode(),
                        "current_epoch": ptr.current_epoch,
                        "config_hash": ptr.config_hash,
                    },
                )
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": ROUTE_TABLE})
                return
            if path == "/api/v1/reefer/generations":
                self._send_json(HTTPStatus.OK, container.status_snapshot())
                return
            if path == "/api/v1/reefer/shift-stats":
                query = urlparse(self.path).query
                params = dict(pair.split("=", 1) for pair in query.split("&") if "=" in pair)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "shift_statistics": container.shift_statistics(),
                        "zone_type": params.get("zone_type"),
                        "corridor": params.get("corridor"),
                    },
                )
                return
            if path == "/api/v1/reefer/shifts":
                query = urlparse(self.path).query
                params = dict(pair.split("=", 1) for pair in query.split("&") if "=" in pair)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "shifts": container.list_shifts(
                            zone_type=params.get("zone_type"),
                            corridor=params.get("corridor"),
                        )
                    },
                )
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Route not found: {path}"})

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            try:
                body = self._read_json_body()
            except (ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                return

            try:
                if path == "/api/v1/reefer/delta/publish":
                    deltas = body.get("deltas")
                    if not isinstance(deltas, list):
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": "deltas list is required"})
                        return
                    expected_epoch = body.get("expected_epoch")
                    strict_overlap = bool(body.get("strict_overlap", False))
                    result = container.publish_deltas(
                        raw_deltas=deltas,
                        expected_epoch=int(expected_epoch) if expected_epoch is not None else None,
                        strict_overlap=strict_overlap,
                    )
                    status = HTTPStatus.OK if result["published"] else HTTPStatus.UNPROCESSABLE_ENTITY
                    self._send_json(status, result)
                    return

                if path == "/api/v1/reefer/fault/revoke":
                    expected_epoch = body.get("expected_epoch")
                    alarm_data = body.get("alarm", body)
                    result = container.revoke_fault(
                        alarm_payload=alarm_data,
                        expected_epoch=int(expected_epoch) if expected_epoch is not None else None,
                    )
                    self._send_json(HTTPStatus.OK, result)
                    return

                if path == "/api/v1/reefer/search":
                    result = container.search_capacity(body)
                    self._send_json(HTTPStatus.OK, result)
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Route not found: {path}"})
            except (OptimisticLockError, StaleFencingEpochError, StaleGenerationSyncError) as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
            except (KeyError, ValueError, OverlappingWindowConflictError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return ReeferRequestHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | Path | None = None,
    journal_dir: str | Path | None = None,
) -> tuple[ThreadingHTTPServer, ReeferRuntimeContainer]:
    """Instantiate a configured ThreadingHTTPServer and runtime container."""
    container = ReeferRuntimeContainer(db_path=db_path, journal_dir=journal_dir)
    handler_cls = make_handler_class(container)
    server = ThreadingHTTPServer((host, port), handler_cls)
    return server, container


def main(argv: list[str] | None = None) -> int:
    """Run HTTP server entrypoint."""
    parser = argparse.ArgumentParser(description="Cold Truck Index HTTP API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    parser.add_argument("--db", default=None)
    parser.add_argument("--journal-dir", default=None)
    args = parser.parse_args(argv)

    server, _ = create_server(
        host=args.host,
        port=args.port,
        db_path=args.db,
        journal_dir=args.journal_dir,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
