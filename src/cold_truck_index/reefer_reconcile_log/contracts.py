"""Public contracts for four-ledger generation and fault-revocation reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class IngestLedgerEntry:
    """First ledger: delta stream ingest totals."""

    accepted_count: int
    rejected_count: int
    accepted_capacity_kg: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted_count": self.accepted_count,
            "rejected_count": self.rejected_count,
            "accepted_capacity_kg": round(self.accepted_capacity_kg, 3),
        }


@dataclass(frozen=True)
class SegmentLedgerEntry:
    """Second ledger: compacted immutable segment totals."""

    segment_id: str
    active_count: int
    tombstone_count: int
    compacted_available_kg: float
    checksum: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "active_count": self.active_count,
            "tombstone_count": self.tombstone_count,
            "compacted_available_kg": round(self.compacted_available_kg, 3),
            "checksum": self.checksum,
        }


@dataclass(frozen=True)
class EpochLedgerEntry:
    """Third ledger: WAL pointer switch and config_hash state."""

    action: str
    prev_epoch: int
    active_epoch: int
    healthy_epoch: int
    revision: int
    config_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "prev_epoch": self.prev_epoch,
            "active_epoch": self.active_epoch,
            "healthy_epoch": self.healthy_epoch,
            "revision": self.revision,
            "config_hash": self.config_hash,
        }


@dataclass(frozen=True)
class RevokeLedgerEntry:
    """Fourth ledger: compressor-fault revocation and rollback disposition."""

    alarm_id: str | None
    fault_code: str | None
    revoked_keys: tuple[str, ...] = ()
    rollback_target_epoch: int | None = None
    restored_capacity_kg: float = 0.0
    revoked_load_kg: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "alarm_id": self.alarm_id,
            "fault_code": self.fault_code,
            "revoked_keys": list(self.revoked_keys),
            "rollback_target_epoch": self.rollback_target_epoch,
            "restored_capacity_kg": round(self.restored_capacity_kg, 3),
            "revoked_load_kg": round(self.revoked_load_kg, 3),
        }


@dataclass(frozen=True)
class ReconcileVoucher:
    """Complete four-ledger reconciliation voucher for an epoch transition."""

    voucher_id: str
    epoch_id: int
    config_hash: str
    indexed_doc_count: int
    indexed_capacity_kg: float
    ingest_ledger: IngestLedgerEntry
    segment_ledger: SegmentLedgerEntry
    epoch_ledger: EpochLedgerEntry
    revoke_ledger: RevokeLedgerEntry
    reconciled: bool
    discrepancies: tuple[str, ...] = field(default_factory=tuple)
    created_at: str = ""
    load_reconciliation: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize complete voucher for WAL and atomic JSON persistence."""
        return {
            "voucher_id": self.voucher_id,
            "epoch_id": self.epoch_id,
            "config_hash": self.config_hash,
            "indexed_doc_count": self.indexed_doc_count,
            "indexed_capacity_kg": round(self.indexed_capacity_kg, 3),
            "ingest_ledger": self.ingest_ledger.to_dict(),
            "segment_ledger": self.segment_ledger.to_dict(),
            "epoch_ledger": self.epoch_ledger.to_dict(),
            "revoke_ledger": self.revoke_ledger.to_dict(),
            "reconciled": self.reconciled,
            "discrepancies": list(self.discrepancies),
            "created_at": self.created_at,
            "load_reconciliation": dict(self.load_reconciliation),
            "load_ledger": dict(self.load_reconciliation),
        }
