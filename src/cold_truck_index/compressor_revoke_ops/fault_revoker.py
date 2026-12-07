"""Compressor fault severity evaluation, fencing guard, and tombstone builder."""

from __future__ import annotations

from typing import Any

from cold_truck_index.reefer_delta_ingest.contracts import HalfOpenWindow, ReeferDeltaRecord

from .contracts import FaultAlarmEvent, FaultSeverityAssessment


class StaleFencingEpochError(RuntimeError):
    """Raised when a revocation or commit uses an outdated generation fencing token."""


def evaluate_fault_severity(
    alarm: FaultAlarmEvent,
    policy_cfg: dict[str, Any],
) -> FaultSeverityAssessment:
    """Assess whether compressor pressure or temperature breach requires rollback."""
    critical_codes = {str(c).upper() for c in policy_cfg.get("critical_fault_codes", ())}
    max_freezer = float(policy_cfg.get("max_freezer_temp_c", -15.0))
    max_chiller = float(policy_cfg.get("max_chiller_temp_c", 4.0))
    min_bar = float(policy_cfg.get("min_compressor_bar", 8.0))
    auto_rollback = bool(policy_cfg.get("auto_rollback_on_critical", True))

    reasons: list[str] = []
    if alarm.fault_code.upper() in critical_codes:
        reasons.append(f"critical_fault_code:{alarm.fault_code.upper()}")

    zone = alarm.zone_type.upper()
    if zone == "FREEZER_M18" and alarm.observed_temp_c > max_freezer:
        reasons.append(f"freezer_excursion:{alarm.observed_temp_c}>{max_freezer}")
    elif zone == "CHILLER_P2" and alarm.observed_temp_c > max_chiller:
        reasons.append(f"chiller_excursion:{alarm.observed_temp_c}>{max_chiller}")

    if alarm.observed_pressure_bar < min_bar:
        reasons.append(f"low_compressor_pressure:{alarm.observed_pressure_bar}<{min_bar}")

    if reasons:
        return FaultSeverityAssessment(
            alarm_id=alarm.alarm_id,
            severity="CRITICAL",
            trigger_rollback=auto_rollback,
            reasons=tuple(reasons),
        )
    return FaultSeverityAssessment(
        alarm_id=alarm.alarm_id,
        severity="ADVISORY",
        trigger_rollback=False,
        reasons=("within_critical_threshold",),
    )


def verify_fencing_token(expected_epoch: int | None, active_epoch: int) -> int:
    """Ensure incoming alarm/commit matches active generation epoch to block stale overwrites."""
    if active_epoch <= 0:
        raise StaleFencingEpochError("Cannot revoke against uninitialized generation epoch 0")
    if expected_epoch is not None and expected_epoch != active_epoch:
        raise StaleFencingEpochError(
            f"Stale fencing token: expected_epoch={expected_epoch} != active_epoch={active_epoch}"
        )
    return active_epoch


def build_revoked_record_set(
    healthy_records: tuple[ReeferDeltaRecord, ...],
    alarm: FaultAlarmEvent,
    max_seq_no: int,
) -> tuple[tuple[ReeferDeltaRecord, ...], tuple[str, ...]]:
    """Strip faulted truck/zone records from healthy snapshot and append tombstone markers."""
    target_zone = alarm.zone_type.upper()
    revoked_keys: list[str] = []
    surviving: list[ReeferDeltaRecord] = []
    tombstones: list[ReeferDeltaRecord] = []
    seq_cursor = max_seq_no + 1

    for rec in healthy_records:
        match_truck = rec.truck_id == alarm.truck_id
        match_zone = alarm.revoke_all_zones or (rec.zone_type == target_zone)
        if match_truck and match_zone:
            revoked_keys.append(rec.composite_key)
            tombstones.append(
                ReeferDeltaRecord(
                    event_id=f"tomb-{alarm.alarm_id}-{rec.zone_type}",
                    seq_no=seq_cursor,
                    op="TOMBSTONE",
                    truck_id=rec.truck_id,
                    plate_no=rec.plate_no,
                    corridor=rec.corridor,
                    origin_hub=rec.origin_hub,
                    dest_hub=rec.dest_hub,
                    zone_type=rec.zone_type,
                    temp_c=alarm.observed_temp_c,
                    compressor_bar=alarm.observed_pressure_bar,
                    capacity_kg=rec.capacity_kg,
                    available_kg=0.0,
                    distance_km=rec.distance_km,
                    window=HalfOpenWindow(
                        start_ts=rec.window.start_ts,
                        end_ts=rec.window.end_ts,
                        start_iso=rec.window.start_iso,
                        end_iso=rec.window.end_iso,
                    ),
                    unit_model=rec.unit_model,
                    tags=("FAULT_REVOKED", alarm.fault_code),
                )
            )
            seq_cursor += 1
        else:
            surviving.append(rec)

    return tuple(surviving + tombstones), tuple(sorted(set(revoked_keys)))
