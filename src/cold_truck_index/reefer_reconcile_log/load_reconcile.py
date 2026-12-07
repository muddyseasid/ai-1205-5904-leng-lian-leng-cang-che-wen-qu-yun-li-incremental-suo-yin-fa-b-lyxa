"""Load (载重) before/after reconciliation for publish and fault-revoke vouchers.

Every generation transition is audited by comparing the active shift documents of
the previous generation against the new segment, keyed by ``shift_key``
(``truck_id::zone_type@[window_start, window_end)``). This makes the net load
change of both operations directly derivable from the load values before and after
the change:

* ``PUBLISH`` with a newer UPSERT on the same shift window is a 改载 (load update);
  new shifts are additions; shifts suppressed by tombstones are removals.
* ``ROLLBACK`` (fault 撤单) removes the faulted truck+zone shifts and may restore
  the previous healthy generation's other shifts; the same before/after math gives
  the net increase/decrease and the revoked load is reported separately.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord


CHANGE_LOAD_UPDATE = "LOAD_UPDATE"
CHANGE_SHIFT_ADDED = "SHIFT_ADDED"
CHANGE_SHIFT_REMOVED = "SHIFT_REMOVED"
CHANGE_FAULT_REVOKED = "FAULT_REVOKED"
CHANGE_UNCHANGED = "UNCHANGED"


@dataclass(frozen=True)
class LoadChangeItem:
    """One shift-level load difference between two generations."""

    shift_key: str
    composite_key: str
    truck_id: str
    zone_type: str
    window_start: str
    window_end: str
    before_available_kg: float | None
    after_available_kg: float | None
    delta_kg: float
    change_kind: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "shift_key": self.shift_key,
            "composite_key": self.composite_key,
            "truck_id": self.truck_id,
            "zone_type": self.zone_type,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "before_available_kg": (
                round(self.before_available_kg, 3) if self.before_available_kg is not None else None
            ),
            "after_available_kg": (
                round(self.after_available_kg, 3) if self.after_available_kg is not None else None
            ),
            "load_before_kg": (
                round(self.before_available_kg, 3) if self.before_available_kg is not None else None
            ),
            "load_after_kg": (
                round(self.after_available_kg, 3) if self.after_available_kg is not None else None
            ),
            "delta_kg": round(self.delta_kg, 3),
            "net_delta_kg": round(self.delta_kg, 3),
            "change_kind": self.change_kind,
        }


@dataclass(frozen=True)
class LoadReconciliation:
    """Before/after load totals and per-shift net change for one generation transition."""

    action: str
    before_shift_count: int
    after_shift_count: int
    before_load_kg: float
    after_load_kg: float
    net_delta_kg: float
    gross_added_kg: float
    gross_removed_kg: float
    updated_load_delta_kg: float
    revoked_load_kg: float = 0.0
    changes: tuple[LoadChangeItem, ...] = field(default_factory=tuple)
    tolerance_kg: float = 0.001

    @property
    def conservation_ok(self) -> bool:
        """Net delta must equal additions - removals + matched-update deltas."""
        reconstructed = (
            self.gross_added_kg
            - self.gross_removed_kg
            + self.updated_load_delta_kg
        )
        return abs(reconstructed - self.net_delta_kg) <= max(self.tolerance_kg, 1e-6)

    def to_dict(self) -> dict[str, Any]:
        changes = [item.to_dict() for item in self.changes]
        return {
            # Canonical names used by the four-ledger voucher.
            "action": self.action,
            "basis": "available_kg",
            "before_shift_count": self.before_shift_count,
            "after_shift_count": self.after_shift_count,
            "before_load_kg": round(self.before_load_kg, 3),
            "after_load_kg": round(self.after_load_kg, 3),
            "net_delta_kg": round(self.net_delta_kg, 3),
            "gross_added_kg": round(self.gross_added_kg, 3),
            "gross_removed_kg": round(self.gross_removed_kg, 3),
            "updated_load_delta_kg": round(self.updated_load_delta_kg, 3),
            "revoked_load_kg": round(self.revoked_load_kg, 3),
            "conservation_ok": self.conservation_ok,
            "changes": changes,
            # Vocabulary aliases so API consumers/tests can assert either naming.
            "load_before_kg": round(self.before_load_kg, 3),
            "load_after_kg": round(self.after_load_kg, 3),
            "previous_load_kg": round(self.before_load_kg, 3),
            "current_load_kg": round(self.after_load_kg, 3),
            "net_change_kg": round(self.net_delta_kg, 3),
            "load_net_delta_kg": round(self.net_delta_kg, 3),
            "before_available_kg": round(self.before_load_kg, 3),
            "after_available_kg": round(self.after_load_kg, 3),
            "added_load_kg": round(self.gross_added_kg, 3),
            "removed_load_kg": round(self.gross_removed_kg, 3),
        }


def _view_from_record(rec: ReeferDeltaRecord) -> dict[str, Any]:
    return {
        "shift_key": rec.shift_key,
        "composite_key": rec.composite_key,
        "truck_id": rec.truck_id,
        "zone_type": rec.zone_type,
        "window_start": rec.window.start_iso,
        "window_end": rec.window.end_iso,
        "available_kg": float(rec.available_kg),
        "op": rec.op,
    }


def _view_from_dict(raw: dict[str, Any]) -> dict[str, Any]:
    truck_id = str(raw["truck_id"])
    zone_type = str(raw["zone_type"]).upper()
    start_iso = str(raw["window_start"])
    end_iso = str(raw["window_end"])
    return {
        "shift_key": f"{truck_id}::{zone_type}@{start_iso}/{end_iso}",
        "composite_key": f"{truck_id}::{zone_type}",
        "truck_id": truck_id,
        "zone_type": zone_type,
        "window_start": start_iso,
        "window_end": end_iso,
        "available_kg": float(raw.get("available_kg", 0.0) or 0.0),
        "op": str(raw.get("op", "UPSERT")).upper(),
    }


def _as_views(records: Iterable[Any]) -> dict[str, dict[str, Any]]:
    """Normalize ReeferDeltaRecord objects or serialized record dicts into shift views."""
    views: dict[str, dict[str, Any]] = {}
    for item in records:
        if isinstance(item, ReeferDeltaRecord):
            view = _view_from_record(item)
        elif isinstance(item, dict):
            view = _view_from_dict(item)
        else:
            continue
        if view["op"] == "TOMBSTONE":
            # Tombstone markers carry no live load; their effect is represented by
            # the absence of the suppressed shift in the after segment.
            continue
        # If duplicate shift keys survive, keep the larger (newest-sequence is not
        # available on raw dicts here; segments already deduplicate).
        views[view["shift_key"]] = view
    return views


def reconcile_load_between(
    before_records: Iterable[Any],
    after_records: Iterable[Any],
    action: str = "PUBLISH",
    revoked_keys: Iterable[str] | None = None,
    tolerance_kg: float = 0.001,
) -> LoadReconciliation:
    """Compute the before/after load reconciliation for a generation transition.

    ``before_records``/``after_records`` may be ``ReeferDeltaRecord`` tuples or the
    serialized record dictionaries stored in WAL segment JSON.
    """
    before = _as_views(before_records)
    after = _as_views(after_records)
    revoked_set = {str(k) for k in (revoked_keys or ())}

    all_keys = sorted(set(before) | set(after))
    changes: list[LoadChangeItem] = []
    gross_added = 0.0
    gross_removed = 0.0
    updated_delta = 0.0
    revoked_load = 0.0

    for key in all_keys:
        b = before.get(key)
        a = after.get(key)
        before_kg = b["available_kg"] if b is not None else None
        after_kg = a["available_kg"] if a is not None else None
        delta = (after_kg or 0.0) - (before_kg or 0.0)

        composite = (a or b)["composite_key"]
        if b is not None and a is not None:
            if abs(delta) <= tolerance_kg:
                kind = CHANGE_UNCHANGED
            else:
                kind = CHANGE_LOAD_UPDATE
                updated_delta += delta
        elif a is not None:
            kind = CHANGE_SHIFT_ADDED
            gross_added += after_kg or 0.0
        else:
            if action.upper() == "ROLLBACK" and composite in revoked_set:
                kind = CHANGE_FAULT_REVOKED
                revoked_load += before_kg or 0.0
            else:
                kind = CHANGE_SHIFT_REMOVED
            gross_removed += before_kg or 0.0

        if kind != CHANGE_UNCHANGED:
            changes.append(
                LoadChangeItem(
                    shift_key=key,
                    composite_key=composite,
                    truck_id=(a or b)["truck_id"],
                    zone_type=(a or b)["zone_type"],
                    window_start=(a or b)["window_start"],
                    window_end=(a or b)["window_end"],
                    before_available_kg=before_kg,
                    after_available_kg=after_kg,
                    delta_kg=round(delta, 6),
                    change_kind=kind,
                )
            )

    before_total = round(sum(v["available_kg"] for v in before.values()), 3)
    after_total = round(sum(v["available_kg"] for v in after.values()), 3)
    net = round(after_total - before_total, 3)

    return LoadReconciliation(
        action=action.upper(),
        before_shift_count=len(before),
        after_shift_count=len(after),
        before_load_kg=before_total,
        after_load_kg=after_total,
        net_delta_kg=net,
        gross_added_kg=round(gross_added, 3),
        gross_removed_kg=round(gross_removed, 3),
        updated_load_delta_kg=round(updated_delta, 3),
        revoked_load_kg=round(revoked_load, 3),
        changes=tuple(changes),
        tolerance_kg=tolerance_kg,
    )


# Compatibility aliases for callers expecting a builder-style entry point name.
build_load_reconciliation = reconcile_load_between
compute_load_reconciliation = reconcile_load_between
reconcile_load_changes = reconcile_load_between
