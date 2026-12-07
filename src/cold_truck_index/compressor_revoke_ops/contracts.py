"""Public contracts for compressor fault detection, fencing, and revocation rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class FaultAlarmEvent:
    """Incoming compressor or thermal excursion telemetry alarm."""

    alarm_id: str
    truck_id: str
    zone_type: str
    fault_code: str
    observed_temp_c: float
    observed_pressure_bar: float
    reported_at: str
    reason: str = ""
    revoke_all_zones: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize alarm event."""
        return {
            "alarm_id": self.alarm_id,
            "truck_id": self.truck_id,
            "zone_type": self.zone_type,
            "fault_code": self.fault_code,
            "observed_temp_c": self.observed_temp_c,
            "observed_pressure_bar": self.observed_pressure_bar,
            "reported_at": self.reported_at,
            "reason": self.reason,
            "revoke_all_zones": self.revoke_all_zones,
        }


@dataclass(frozen=True)
class FaultSeverityAssessment:
    """Evaluated severity classification for a compressor/thermal alarm."""

    alarm_id: str
    severity: str
    trigger_rollback: bool
    reasons: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class FaultRevokeOrder:
    """Executed fault revocation and generation rollback order."""

    alarm_id: str
    truck_id: str
    zone_type: str
    fault_code: str
    severity: str
    fencing_epoch: int
    prev_epoch: int
    rollback_to_epoch: int
    new_epoch: int
    revoked_keys: tuple[str, ...]
    config_hash: str
    voucher_id: str
    status: str
    created_at: str
    load_before_kg: float = 0.0
    load_after_kg: float = 0.0
    net_load_delta_kg: float = 0.0
    revoked_load_kg: float = 0.0
    load_reconciliation: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize revocation order for API, CLI, and WAL storage."""
        return {
            "alarm_id": self.alarm_id,
            "truck_id": self.truck_id,
            "zone_type": self.zone_type,
            "fault_code": self.fault_code,
            "severity": self.severity,
            "fencing_epoch": self.fencing_epoch,
            "prev_epoch": self.prev_epoch,
            "rollback_to_epoch": self.rollback_to_epoch,
            "new_epoch": self.new_epoch,
            "revoked_keys": list(self.revoked_keys),
            "config_hash": self.config_hash,
            "voucher_id": self.voucher_id,
            "status": self.status,
            "created_at": self.created_at,
            "load_before_kg": round(self.load_before_kg, 3),
            "load_after_kg": round(self.load_after_kg, 3),
            "net_load_delta_kg": round(self.net_load_delta_kg, 3),
            "revoked_load_kg": round(self.revoked_load_kg, 3),
            "load_reconciliation": dict(self.load_reconciliation),
            "load_ledger": dict(self.load_reconciliation),
        }
