"""Unit tests for reefer_reconcile_log (M7) covering four-ledger verification and atomic JSON."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine
from cold_truck_index.reefer_reconcile_log import (
    EpochLedgerEntry,
    IngestLedgerEntry,
    ReconcileJournalService,
    RevokeLedgerEntry,
    SegmentLedgerEntry,
)


class TestReeferReconcileLog(unittest.TestCase):
    """Independent tests for four-ledger reconciliation and atomic JSON snapshot writing."""

    def test_balanced_publish_voucher_reconciled_and_written_atomically(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            wal = ReeferWalEngine(tmp_path / "rec.db")
            journal = ReconcileJournalService(wal_engine=wal, journal_dir=tmp_path / "journals")
            journal.apply_generation_config(1, "hash-rec-1")

            voucher = journal.record_voucher(
                indexed_doc_count=5,
                indexed_capacity_kg=40200.0,
                ingest_ledger=IngestLedgerEntry(5, 0, 40200.0),
                segment_ledger=SegmentLedgerEntry("seg-001", 5, 0, 40200.0, "sha256-abc"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 0, 1, 1, 1, "hash-rec-1"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
            )
            self.assertTrue(voucher.reconciled)
            self.assertEqual(voucher.discrepancies, ())

            snap_file = tmp_path / "journals" / f"{voucher.voucher_id}.json"
            latest_file = tmp_path / "journals" / "latest_reconcile.json"
            self.assertTrue(snap_file.is_file())
            self.assertTrue(latest_file.is_file())
            loaded = json.loads(snap_file.read_text(encoding="utf-8"))
            self.assertEqual(loaded["voucher_id"], voucher.voucher_id)

    def test_capacity_mismatch_flags_discrepancy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            journal = ReconcileJournalService(journal_dir=Path(tmp) / "journals")
            voucher = journal.record_voucher(
                indexed_doc_count=3,
                indexed_capacity_kg=15000.0,
                ingest_ledger=IngestLedgerEntry(3, 0, 15000.0),
                segment_ledger=SegmentLedgerEntry("seg-002", 3, 0, 14500.0, "sha256-xyz"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 0, 1, 1, 1, "hash-rec-2"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
                write_json_snapshot=False,
            )
            self.assertFalse(voucher.reconciled)
            self.assertTrue(any("capacity_kg mismatch" in d for d in voucher.discrepancies))

    def test_doc_count_mismatch_flags_discrepancy(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            journal = ReconcileJournalService(journal_dir=Path(tmp) / "journals")
            voucher = journal.record_voucher(
                indexed_doc_count=4,
                indexed_capacity_kg=10000.0,
                ingest_ledger=IngestLedgerEntry(4, 0, 10000.0),
                segment_ledger=SegmentLedgerEntry("seg-003", 3, 1, 10000.0, "sha256-xyz"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 0, 1, 1, 1, "hash-rec-3"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
                write_json_snapshot=False,
            )
            self.assertFalse(voucher.reconciled)
            self.assertTrue(any("doc_count mismatch" in d for d in voucher.discrepancies))

    def test_config_hash_drift_detected_against_synced_hash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            journal = ReconcileJournalService(journal_dir=Path(tmp) / "journals")
            journal.apply_generation_config(2, "hash-expected")
            voucher = journal.record_voucher(
                indexed_doc_count=2,
                indexed_capacity_kg=8000.0,
                ingest_ledger=IngestLedgerEntry(2, 0, 8000.0),
                segment_ledger=SegmentLedgerEntry("seg-004", 2, 0, 8000.0, "sha256-123"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 1, 2, 2, 2, "hash-stale"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
                write_json_snapshot=False,
            )
            self.assertFalse(voucher.reconciled)
            self.assertTrue(any("config_hash drift" in d for d in voucher.discrepancies))

    def test_rollback_voucher_validates_target_healthy_epoch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            journal = ReconcileJournalService(journal_dir=Path(tmp) / "journals")
            journal.apply_generation_config(3, "hash-rb-3")
            bad = journal.record_voucher(
                indexed_doc_count=2,
                indexed_capacity_kg=8000.0,
                ingest_ledger=IngestLedgerEntry(2, 1, 8000.0),
                segment_ledger=SegmentLedgerEntry("seg-005", 2, 1, 8000.0, "sha256-rb"),
                epoch_ledger=EpochLedgerEntry("ROLLBACK", 2, 3, 1, 3, "hash-rb-3"),
                revoke_ledger=RevokeLedgerEntry("ALM-1", "COMP_PRESSURE_DROP", ("TRK-1::FREEZER_M18",), 2, 8000.0),
                write_json_snapshot=False,
            )
            self.assertFalse(bad.reconciled)
            self.assertTrue(any("rollback target mismatch" in d for d in bad.discrepancies))

    def test_list_vouchers_reads_persisted_wal_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            wal = ReeferWalEngine(tmp_path / "wal_vch.db")
            journal = ReconcileJournalService(wal_engine=wal, journal_dir=tmp_path / "journals")
            journal.apply_generation_config(1, "hash-1")
            journal.record_voucher(
                indexed_doc_count=1,
                indexed_capacity_kg=5000.0,
                ingest_ledger=IngestLedgerEntry(1, 0, 5000.0),
                segment_ledger=SegmentLedgerEntry("seg-1", 1, 0, 5000.0, "sha-1"),
                epoch_ledger=EpochLedgerEntry("PUBLISH", 0, 1, 1, 1, "hash-1"),
                revoke_ledger=RevokeLedgerEntry(None, None, (), None, 0.0),
            )
            rows = journal.list_vouchers()
            self.assertEqual(len(rows), 1)
            self.assertTrue(rows[0]["reconciled"])


if __name__ == "__main__":
    unittest.main()
