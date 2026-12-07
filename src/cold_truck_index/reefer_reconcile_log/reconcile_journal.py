"""Four-ledger reconciliation invariant verification and voucher construction."""

from __future__ import annotations

from cold_truck_index.core.reefer_wal_engine import utc_now_iso

from .contracts import (
    EpochLedgerEntry,
    IngestLedgerEntry,
    ReconcileVoucher,
    RevokeLedgerEntry,
    SegmentLedgerEntry,
)


def verify_four_ledgers(
    indexed_doc_count: int,
    indexed_capacity_kg: float,
    ingest_ledger: IngestLedgerEntry,
    segment_ledger: SegmentLedgerEntry,
    epoch_ledger: EpochLedgerEntry,
    revoke_ledger: RevokeLedgerEntry,
    expected_config_hash: str,
    tolerance_kg: float = 0.001,
) -> tuple[bool, tuple[str, ...]]:
    """Verify conservation and hash consistency across all four ledgers."""
    discrepancies: list[str] = []

    if indexed_doc_count != segment_ledger.active_count:
        discrepancies.append(
            f"doc_count mismatch: indexed={indexed_doc_count} vs segment={segment_ledger.active_count}"
        )

    kg_diff = abs(indexed_capacity_kg - segment_ledger.compacted_available_kg)
    if kg_diff > tolerance_kg:
        discrepancies.append(
            f"capacity_kg mismatch: indexed={indexed_capacity_kg:.3f} "
            f"vs segment={segment_ledger.compacted_available_kg:.3f}"
        )

    if epoch_ledger.config_hash != expected_config_hash:
        discrepancies.append(
            f"config_hash drift: epoch={epoch_ledger.config_hash} "
            f"vs expected={expected_config_hash}"
        )

    if not segment_ledger.checksum:
        discrepancies.append("segment_ledger missing sha256 checksum")

    if ingest_ledger.accepted_count < 0 or ingest_ledger.rejected_count < 0:
        discrepancies.append("ingest_ledger contains negative counts")

    if epoch_ledger.action in {"ROLLBACK", "CIRCUIT_BREAK"}:
        if revoke_ledger.rollback_target_epoch is None:
            discrepancies.append("rollback action missing rollback_target_epoch")
        elif revoke_ledger.rollback_target_epoch != epoch_ledger.healthy_epoch:
            discrepancies.append(
                f"rollback target mismatch: {revoke_ledger.rollback_target_epoch} "
                f"!= healthy_epoch={epoch_ledger.healthy_epoch}"
            )

    return len(discrepancies) == 0, tuple(discrepancies)


def build_reconcile_voucher(
    voucher_id: str,
    indexed_doc_count: int,
    indexed_capacity_kg: float,
    ingest_ledger: IngestLedgerEntry,
    segment_ledger: SegmentLedgerEntry,
    epoch_ledger: EpochLedgerEntry,
    revoke_ledger: RevokeLedgerEntry,
    expected_config_hash: str,
    tolerance_kg: float = 0.001,
) -> ReconcileVoucher:
    """Construct and validate a ReconcileVoucher."""
    ok, discrepancies = verify_four_ledgers(
        indexed_doc_count=indexed_doc_count,
        indexed_capacity_kg=indexed_capacity_kg,
        ingest_ledger=ingest_ledger,
        segment_ledger=segment_ledger,
        epoch_ledger=epoch_ledger,
        revoke_ledger=revoke_ledger,
        expected_config_hash=expected_config_hash,
        tolerance_kg=tolerance_kg,
    )
    return ReconcileVoucher(
        voucher_id=voucher_id,
        epoch_id=epoch_ledger.active_epoch,
        config_hash=epoch_ledger.config_hash,
        indexed_doc_count=indexed_doc_count,
        indexed_capacity_kg=round(indexed_capacity_kg, 3),
        ingest_ledger=ingest_ledger,
        segment_ledger=segment_ledger,
        epoch_ledger=epoch_ledger,
        revoke_ledger=revoke_ledger,
        reconciled=ok,
        discrepancies=discrepancies,
        created_at=utc_now_iso(),
    )
