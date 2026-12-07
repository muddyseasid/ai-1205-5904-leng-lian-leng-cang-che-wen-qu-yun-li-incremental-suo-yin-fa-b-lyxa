"""Service handling compressor fault revocations, fencing checks, and rollback execution."""

from __future__ import annotations

import json
from typing import Any

from cold_truck_index.core.reefer_wal_engine import (
    ReeferWalEngine,
    load_project_config,
    utc_now_iso,
)
from cold_truck_index.gen_pointer_switch.service import GenPointerSwitchService
from cold_truck_index.reefer_delta_ingest.service import ReeferDeltaIngestService

from .contracts import FaultAlarmEvent, FaultRevokeOrder
from .fault_revoker import (
    build_revoked_record_set,
    evaluate_fault_severity,
    verify_fencing_token,
)


class CompressorRevokeService:
    """Processes compressor fault alarms and executes fenced rollback to healthy generation."""

    def __init__(
        self,
        wal_engine: ReeferWalEngine,
        pointer_service: GenPointerSwitchService,
        ingest_service: ReeferDeltaIngestService,
    ) -> None:
        self._wal = wal_engine
        self._pointer_service = pointer_service
        self._ingest_service = ingest_service
        policies = load_project_config("reefer_policies.json")
        self._fault_policy: dict[str, Any] = dict(policies.get("fault_revocation", {}))

    def process_fault_alarm(
        self,
        alarm: FaultAlarmEvent,
        expected_epoch: int | None = None,
    ) -> FaultRevokeOrder:
        """Verify fencing epoch, evaluate fault severity, rollback generation, and persist order."""
        pointer = self._pointer_service.current_pointer()
        fencing_epoch = verify_fencing_token(expected_epoch, pointer.current_epoch)
        assessment = evaluate_fault_severity(alarm, self._fault_policy)

        if not assessment.trigger_rollback:
            order = FaultRevokeOrder(
                alarm_id=alarm.alarm_id,
                truck_id=alarm.truck_id,
                zone_type=alarm.zone_type,
                fault_code=alarm.fault_code,
                severity=assessment.severity,
                fencing_epoch=fencing_epoch,
                prev_epoch=pointer.current_epoch,
                rollback_to_epoch=pointer.healthy_epoch,
                new_epoch=pointer.current_epoch,
                revoked_keys=(),
                config_hash=pointer.config_hash,
                voucher_id="",
                status="LOGGED_NO_ROLLBACK",
                created_at=utc_now_iso(),
            )
            self._persist_order(order)
            return order

        target_epoch = self._pointer_service.find_latest_healthy_epoch(pointer.current_epoch)
        if target_epoch is None:
            target_epoch = pointer.healthy_epoch if pointer.healthy_epoch > 0 else pointer.current_epoch

        snap_payload = self._pointer_service.load_snapshot_payload(target_epoch)
        if snap_payload is None:
            raise KeyError(f"Healthy rollback snapshot epoch={target_epoch} not found in WAL")

        raw_records = snap_payload["segment"]["records"]
        healthy_records = self._ingest_service.deserialize_records(raw_records)
        max_seq = int(snap_payload["segment"].get("max_seq_no", 0))
        restored_records, revoked_keys = build_revoked_record_set(
            healthy_records=healthy_records,
            alarm=alarm,
            max_seq_no=max_seq,
        )

        receipt = self._pointer_service.rollback_generation(
            target_healthy_epoch=target_epoch,
            restored_records=restored_records,
            alarm_id=alarm.alarm_id,
            fault_code=alarm.fault_code,
            revoked_keys=revoked_keys,
            expected_epoch=pointer.current_epoch,
            expected_revision=pointer.revision,
        )

        order = FaultRevokeOrder(
            alarm_id=alarm.alarm_id,
            truck_id=alarm.truck_id,
            zone_type=alarm.zone_type,
            fault_code=alarm.fault_code,
            severity=assessment.severity,
            fencing_epoch=fencing_epoch,
            prev_epoch=receipt.prev_epoch,
            rollback_to_epoch=target_epoch,
            new_epoch=receipt.new_epoch,
            revoked_keys=revoked_keys,
            config_hash=receipt.config_hash,
            voucher_id=receipt.voucher_id,
            status="ROLLED_BACK",
            created_at=utc_now_iso(),
            load_before_kg=receipt.load_before_kg,
            load_after_kg=receipt.load_after_kg,
            net_load_delta_kg=receipt.net_load_delta_kg,
            revoked_load_kg=receipt.revoked_load_kg,
            load_reconciliation=dict(receipt.load_reconciliation),
        )
        self._persist_order(order)
        return order

    def list_revoke_orders(self, limit: int = 20) -> list[dict[str, Any]]:
        """List persisted fault revocation orders from SQLite WAL."""
        conn = self._wal.connect()
        try:
            rows = conn.execute(
                "SELECT order_json FROM fault_revoke_orders ORDER BY rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [json.loads(r["order_json"]) for r in rows]
        finally:
            conn.close()

    def _persist_order(self, order: FaultRevokeOrder) -> None:
        payload = json.dumps(order.to_dict(), ensure_ascii=False, sort_keys=True)
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO fault_revoke_orders (
                    alarm_id, truck_id, zone_type, fault_code,
                    target_epoch, rollback_to_epoch, fencing_epoch,
                    status, order_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order.alarm_id,
                    order.truck_id,
                    order.zone_type,
                    order.fault_code,
                    order.new_epoch,
                    order.rollback_to_epoch,
                    order.fencing_epoch,
                    order.status,
                    payload,
                    order.created_at,
                ),
            )
