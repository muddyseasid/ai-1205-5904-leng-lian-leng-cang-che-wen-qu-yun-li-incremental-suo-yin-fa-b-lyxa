"""Service persisting four-ledger reconcile vouchers to SQLite WAL and atomic JSON snapshots."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from cold_truck_index.core.reefer_wal_engine import (
    ReeferWalEngine,
    atomic_write_json,
    default_project_root,
    load_project_config,
)

from .contracts import (
    EpochLedgerEntry,
    IngestLedgerEntry,
    ReconcileVoucher,
    RevokeLedgerEntry,
    SegmentLedgerEntry,
)
from .reconcile_journal import build_reconcile_voucher


class ReconcileJournalService:
    """Records four-ledger vouchers, enforces config_hash sync, and writes atomic JSON."""

    def __init__(
        self,
        wal_engine: ReeferWalEngine | None = None,
        journal_dir: str | Path | None = None,
    ) -> None:
        self._wal = wal_engine
        raw_dir = journal_dir if journal_dir is not None else os.environ.get("REEFER_LOG_DIR")
        if not raw_dir:
            raw_dir = str(default_project_root() / "var" / "journals")
        self.journal_dir = Path(raw_dir)
        policies = load_project_config("reefer_policies.json").get("reconcile", {})
        self.tolerance_kg = float(policies.get("tolerance_kg", 0.001))
        self.fsync_snapshot = bool(policies.get("fsync_snapshot", True))
        self._active_epoch: int = 0
        self._active_config_hash: str = "genesis"
        self._vouchers: list[ReconcileVoucher] = []

    @property
    def active_config_hash(self) -> str:
        """Return last config_hash acknowledged from gen_pointer_switch."""
        return self._active_config_hash

    def apply_generation_config(self, epoch_id: int, config_hash: str) -> dict[str, Any]:
        """Synchronize expected config_hash on generation pointer switch."""
        self._active_epoch = epoch_id
        self._active_config_hash = config_hash
        return {
            "module": "reefer_reconcile_log",
            "epoch_id": epoch_id,
            "config_hash": config_hash,
            "voucher_count": len(self._vouchers),
        }

    def record_voucher(
        self,
        indexed_doc_count: int,
        indexed_capacity_kg: float,
        ingest_ledger: IngestLedgerEntry,
        segment_ledger: SegmentLedgerEntry,
        epoch_ledger: EpochLedgerEntry,
        revoke_ledger: RevokeLedgerEntry,
        write_json_snapshot: bool = True,
        load_reconciliation: Any | dict[str, Any] | None = None,
    ) -> ReconcileVoucher:
        """Verify four ledgers, save to SQLite WAL, and atomically write JSON snapshot."""
        expected_hash = (
            self._active_config_hash
            if self._active_epoch == epoch_ledger.active_epoch and self._active_config_hash != "genesis"
            else epoch_ledger.config_hash
        )
        voucher_id = f"vch-ep{epoch_ledger.active_epoch:05d}-rev{epoch_ledger.revision:05d}"
        voucher = build_reconcile_voucher(
            voucher_id=voucher_id,
            indexed_doc_count=indexed_doc_count,
            indexed_capacity_kg=indexed_capacity_kg,
            ingest_ledger=ingest_ledger,
            segment_ledger=segment_ledger,
            epoch_ledger=epoch_ledger,
            revoke_ledger=revoke_ledger,
            expected_config_hash=expected_hash,
            tolerance_kg=self.tolerance_kg,
            load_reconciliation=load_reconciliation,
        )
        self._vouchers.append(voucher)

        if self._wal is not None:
            payload = json.dumps(voucher.to_dict(), ensure_ascii=False, sort_keys=True)
            with self._wal.immediate_tx() as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO reconcile_vouchers (
                        voucher_id, epoch_id, action, config_hash,
                        reconciled, voucher_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        voucher.voucher_id,
                        voucher.epoch_id,
                        voucher.epoch_ledger.action,
                        voucher.config_hash,
                        1 if voucher.reconciled else 0,
                        payload,
                        voucher.created_at,
                    ),
                )

        if write_json_snapshot:
            target = self.journal_dir / f"{voucher.voucher_id}.json"
            atomic_write_json(target, voucher.to_dict(), fsync=self.fsync_snapshot)
            latest_target = self.journal_dir / "latest_reconcile.json"
            atomic_write_json(latest_target, voucher.to_dict(), fsync=self.fsync_snapshot)

        return voucher

    def list_vouchers(self, limit: int = 20) -> list[dict[str, Any]]:
        """List recent reconcile vouchers from WAL or memory."""
        if self._wal is not None:
            conn = self._wal.connect()
            try:
                rows = conn.execute(
                    "SELECT voucher_json FROM reconcile_vouchers ORDER BY rowid DESC LIMIT ?",
                    (limit,),
                ).fetchall()
                return [json.loads(r["voucher_json"]) for r in rows]
            finally:
                conn.close()
        return [v.to_dict() for v in reversed(self._vouchers[-limit:])]
