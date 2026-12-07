"""Generation pointer switch service with config_hash broadcast across 3 subsystems."""

from __future__ import annotations

from typing import Any, Iterable

from cold_truck_index.core.reefer_wal_engine import ReeferWalEngine, load_project_config
from cold_truck_index.lane_capacity_search.service import LaneCapacitySearchService
from cold_truck_index.reefer_delta_ingest.contracts import DeltaBatchResult, ReeferDeltaRecord
from cold_truck_index.reefer_reconcile_log.contracts import (
    EpochLedgerEntry,
    IngestLedgerEntry,
    RevokeLedgerEntry,
    SegmentLedgerEntry,
)
from cold_truck_index.reefer_reconcile_log.load_reconcile import reconcile_load_between
from cold_truck_index.reefer_reconcile_log.service import ReconcileJournalService
from cold_truck_index.reefer_segment_pack.contracts import ImmutableSegment
from cold_truck_index.reefer_segment_pack.service import ReeferSegmentPackService
from cold_truck_index.thermal_zone_indexer.service import (
    StaleGenerationSyncError,
    ThermalZoneIndexService,
)

from .contracts import (
    EpochPointerState,
    GenerationSwitchReceipt,
    compute_generation_config_hash,
)
from .epoch_catalog import EpochCatalogStore


class GenPointerSwitchService:
    """Coordinates optimistic-lock pointer switches and config_hash broadcasts."""

    def __init__(
        self,
        wal_engine: ReeferWalEngine,
        index_service: ThermalZoneIndexService,
        segment_service: ReeferSegmentPackService,
        search_service: LaneCapacitySearchService,
        reconcile_service: ReconcileJournalService,
    ) -> None:
        self.catalog = EpochCatalogStore(wal_engine)
        self.index_service = index_service
        self.segment_service = segment_service
        self.search_service = search_service
        self.reconcile_service = reconcile_service
        defaults = load_project_config("reefer_defaults.json")
        policies = load_project_config("reefer_policies.json")
        self.policy_version = str(policies.get("policy_version", "1.4.0"))
        self.ranking_params = dict(defaults.get("ranking", {}))

    def current_pointer(self) -> EpochPointerState:
        """Return current WAL pointer state."""
        return self.catalog.get_pointer()

    def _broadcast_config_hash(self, epoch_id: int, config_hash: str) -> tuple[dict[str, Any], ...]:
        """Broadcast config_hash to thermal_zone_indexer, lane_capacity_search, reefer_reconcile_log."""
        acks = (
            self.index_service.apply_generation_config(epoch_id, config_hash),
            self.search_service.apply_generation_config(epoch_id, config_hash),
            self.reconcile_service.apply_generation_config(epoch_id, config_hash),
        )
        for ack in acks:
            if ack.get("config_hash") != config_hash:
                raise StaleGenerationSyncError(
                    f"Module {ack.get('module')} acknowledged mismatched hash "
                    f"{ack.get('config_hash')} != {config_hash}"
                )
        return acks

    def _generation_records(self, epoch_id: int) -> tuple[Any, ...]:
        """Return active segment records (objects or WAL dicts) for a generation.

        Prefers the in-memory packed segment; falls back to the WAL snapshot payload
        so load reconciliation also works after a container restart.
        """
        if epoch_id <= 0:
            return ()
        segment = self.segment_service.get_segment(epoch_id)
        if segment is not None:
            return tuple(segment.records)
        payload = self.catalog.load_snapshot_payload(epoch_id)
        if payload is None:
            return ()
        return tuple(payload.get("segment", {}).get("records", ()))

    def publish_generation(
        self,
        ingest_result: DeltaBatchResult,
        expected_epoch: int | None = None,
        expected_revision: int | None = None,
        strict_overlap: bool = False,
    ) -> GenerationSwitchReceipt:
        """Compact deltas, stage inverted index, CAS switch WAL pointer, and broadcast config_hash."""
        pointer = self.catalog.get_pointer()
        exp_epoch = pointer.current_epoch if expected_epoch is None else expected_epoch
        exp_rev = pointer.revision if expected_revision is None else expected_revision
        new_epoch = pointer.current_epoch + 1

        base_segments: list[ImmutableSegment] = []
        if pointer.current_epoch > 0:
            prev_seg = self.segment_service.get_segment(pointer.current_epoch)
            if prev_seg is not None:
                base_segments.append(prev_seg)

        compaction = self.segment_service.pack_generation_segment(
            base_segments=base_segments,
            incoming_records=ingest_result.accepted,
            epoch_id=new_epoch,
            strict_overlap=strict_overlap,
        )
        segment = compaction.segment
        config_hash = compute_generation_config_hash(
            epoch_id=new_epoch,
            segment_checksum=segment.checksum,
            policy_version=self.policy_version,
            ranking_params=self.ranking_params,
        )
        snapshot = self.index_service.stage_snapshot(
            records=segment.records,
            epoch_id=new_epoch,
            config_hash=config_hash,
        )

        updated_ptr = self.catalog.cas_switch_generation(
            expected_epoch=exp_epoch,
            expected_revision=exp_rev,
            new_epoch=new_epoch,
            healthy_epoch=new_epoch,
            config_hash=config_hash,
            parent_epoch=pointer.current_epoch,
            segment=segment,
            snapshot=snapshot,
            status="ACTIVE",
            healthy=True,
        )

        acks = self._broadcast_config_hash(new_epoch, config_hash)

        load_reconciliation = reconcile_load_between(
            before_records=self._generation_records(pointer.current_epoch),
            after_records=segment.records,
            action="PUBLISH",
        )

        voucher = self.reconcile_service.record_voucher(
            indexed_doc_count=snapshot.active_doc_count,
            indexed_capacity_kg=snapshot.total_available_kg,
            ingest_ledger=IngestLedgerEntry(
                accepted_count=len(ingest_result.accepted),
                rejected_count=len(ingest_result.rejected),
                accepted_capacity_kg=ingest_result.accepted_capacity_kg,
            ),
            segment_ledger=SegmentLedgerEntry(
                segment_id=segment.segment_id,
                active_count=segment.active_count,
                tombstone_count=segment.tombstone_count,
                compacted_available_kg=segment.total_available_kg,
                checksum=segment.checksum,
            ),
            epoch_ledger=EpochLedgerEntry(
                action="PUBLISH",
                prev_epoch=pointer.current_epoch,
                active_epoch=updated_ptr.current_epoch,
                healthy_epoch=updated_ptr.healthy_epoch,
                revision=updated_ptr.revision,
                config_hash=config_hash,
            ),
            revoke_ledger=RevokeLedgerEntry(
                alarm_id=None,
                fault_code=None,
                revoked_keys=(),
                rollback_target_epoch=None,
                restored_capacity_kg=0.0,
                revoked_load_kg=0.0,
            ),
            load_reconciliation=load_reconciliation,
        )

        return GenerationSwitchReceipt(
            action="PUBLISH",
            prev_epoch=pointer.current_epoch,
            new_epoch=updated_ptr.current_epoch,
            healthy_epoch=updated_ptr.healthy_epoch,
            revision=updated_ptr.revision,
            config_hash=config_hash,
            segment_id=segment.segment_id,
            active_docs=snapshot.active_doc_count,
            total_available_kg=snapshot.total_available_kg,
            broadcast_acks=acks,
            voucher_id=voucher.voucher_id,
            reconciled=voucher.reconciled,
            load_before_kg=load_reconciliation.before_load_kg,
            load_after_kg=load_reconciliation.after_load_kg,
            net_load_delta_kg=load_reconciliation.net_delta_kg,
            revoked_load_kg=load_reconciliation.revoked_load_kg,
            load_reconciliation=load_reconciliation.to_dict(),
        )

    def rollback_generation(
        self,
        target_healthy_epoch: int,
        restored_records: Iterable[ReeferDeltaRecord],
        alarm_id: str,
        fault_code: str,
        revoked_keys: tuple[str, ...],
        expected_epoch: int | None = None,
        expected_revision: int | None = None,
    ) -> GenerationSwitchReceipt:
        """Switch pointer to a new rollback epoch restoring healthy capacity without faulted trucks."""
        pointer = self.catalog.get_pointer()
        exp_epoch = pointer.current_epoch if expected_epoch is None else expected_epoch
        exp_rev = pointer.revision if expected_revision is None else expected_revision
        new_epoch = pointer.current_epoch + 1

        records_tuple = tuple(restored_records)
        compaction = self.segment_service.pack_generation_segment(
            base_segments=(),
            incoming_records=records_tuple,
            epoch_id=new_epoch,
            tier="L1_ROLLBACK",
        )
        segment = compaction.segment
        config_hash = compute_generation_config_hash(
            epoch_id=new_epoch,
            segment_checksum=segment.checksum,
            policy_version=self.policy_version,
            ranking_params=self.ranking_params,
        )
        snapshot = self.index_service.stage_snapshot(
            records=segment.records,
            epoch_id=new_epoch,
            config_hash=config_hash,
        )

        updated_ptr = self.catalog.cas_switch_generation(
            expected_epoch=exp_epoch,
            expected_revision=exp_rev,
            new_epoch=new_epoch,
            healthy_epoch=target_healthy_epoch,
            config_hash=config_hash,
            parent_epoch=target_healthy_epoch,
            segment=segment,
            snapshot=snapshot,
            status="ROLLED_BACK",
            healthy=True,
        )

        acks = self._broadcast_config_hash(new_epoch, config_hash)

        load_reconciliation = reconcile_load_between(
            before_records=self._generation_records(pointer.current_epoch),
            after_records=segment.records,
            action="ROLLBACK",
            revoked_keys=revoked_keys,
        )

        voucher = self.reconcile_service.record_voucher(
            indexed_doc_count=snapshot.active_doc_count,
            indexed_capacity_kg=snapshot.total_available_kg,
            ingest_ledger=IngestLedgerEntry(
                accepted_count=len(records_tuple),
                rejected_count=len(revoked_keys),
                accepted_capacity_kg=segment.total_available_kg,
            ),
            segment_ledger=SegmentLedgerEntry(
                segment_id=segment.segment_id,
                active_count=segment.active_count,
                tombstone_count=segment.tombstone_count,
                compacted_available_kg=segment.total_available_kg,
                checksum=segment.checksum,
            ),
            epoch_ledger=EpochLedgerEntry(
                action="ROLLBACK",
                prev_epoch=pointer.current_epoch,
                active_epoch=updated_ptr.current_epoch,
                healthy_epoch=target_healthy_epoch,
                revision=updated_ptr.revision,
                config_hash=config_hash,
            ),
            revoke_ledger=RevokeLedgerEntry(
                alarm_id=alarm_id,
                fault_code=fault_code,
                revoked_keys=revoked_keys,
                rollback_target_epoch=target_healthy_epoch,
                restored_capacity_kg=segment.total_available_kg,
                revoked_load_kg=load_reconciliation.revoked_load_kg,
            ),
            load_reconciliation=load_reconciliation,
        )

        return GenerationSwitchReceipt(
            action="ROLLBACK",
            prev_epoch=pointer.current_epoch,
            new_epoch=updated_ptr.current_epoch,
            healthy_epoch=target_healthy_epoch,
            revision=updated_ptr.revision,
            config_hash=config_hash,
            segment_id=segment.segment_id,
            active_docs=snapshot.active_doc_count,
            total_available_kg=snapshot.total_available_kg,
            broadcast_acks=acks,
            voucher_id=voucher.voucher_id,
            reconciled=voucher.reconciled,
            load_before_kg=load_reconciliation.before_load_kg,
            load_after_kg=load_reconciliation.after_load_kg,
            net_load_delta_kg=load_reconciliation.net_delta_kg,
            revoked_load_kg=load_reconciliation.revoked_load_kg,
            load_reconciliation=load_reconciliation.to_dict(),
        )

    def list_generations(self, limit: int = 20) -> list[dict[str, Any]]:
        """List stored generation snapshots."""
        return self.catalog.list_generations(limit=limit)

    def load_snapshot_payload(self, epoch_id: int) -> dict[str, Any] | None:
        """Load stored generation snapshot payload from WAL."""
        return self.catalog.load_snapshot_payload(epoch_id)

    def find_latest_healthy_epoch(self, before_epoch: int) -> int | None:
        """Find previous healthy generation id below before_epoch."""
        return self.catalog.find_latest_healthy_epoch(before_epoch)
