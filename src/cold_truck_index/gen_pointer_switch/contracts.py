"""Public contracts for generation pointer switching and config_hash broadcast."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class EpochPointerState:
    """Current active generation pointer and optimistic lock revision."""

    stream_name: str
    current_epoch: int
    healthy_epoch: int
    revision: int
    config_hash: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize WAL pointer state."""
        return {
            "stream_name": self.stream_name,
            "current_epoch": self.current_epoch,
            "healthy_epoch": self.healthy_epoch,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class GenerationSwitchReceipt:
    """Atomic switch receipt including module config_hash broadcast acknowledgements."""

    action: str
    prev_epoch: int
    new_epoch: int
    healthy_epoch: int
    revision: int
    config_hash: str
    segment_id: str
    active_docs: int
    total_available_kg: float
    broadcast_acks: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    voucher_id: str = ""
    reconciled: bool = True
    load_before_kg: float = 0.0
    load_after_kg: float = 0.0
    net_load_delta_kg: float = 0.0
    revoked_load_kg: float = 0.0
    load_reconciliation: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize generation switch receipt."""
        return {
            "action": self.action,
            "prev_epoch": self.prev_epoch,
            "new_epoch": self.new_epoch,
            "healthy_epoch": self.healthy_epoch,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "segment_id": self.segment_id,
            "active_docs": self.active_docs,
            "total_available_kg": round(self.total_available_kg, 3),
            "broadcast_acks": list(self.broadcast_acks),
            "voucher_id": self.voucher_id,
            "reconciled": self.reconciled,
            "load_before_kg": round(self.load_before_kg, 3),
            "load_after_kg": round(self.load_after_kg, 3),
            "net_load_delta_kg": round(self.net_load_delta_kg, 3),
            "revoked_load_kg": round(self.revoked_load_kg, 3),
            "load_reconciliation": dict(self.load_reconciliation),
            "load_ledger": dict(self.load_reconciliation),
        }


def compute_generation_config_hash(
    epoch_id: int,
    segment_checksum: str,
    policy_version: str,
    ranking_params: dict[str, Any],
) -> str:
    """Compute canonical SHA-256 config_hash shared across indexer, search, and reconcile."""
    payload = {
        "epoch_id": epoch_id,
        "segment_checksum": segment_checksum,
        "policy_version": policy_version,
        "ranking_params": ranking_params,
    }
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]
