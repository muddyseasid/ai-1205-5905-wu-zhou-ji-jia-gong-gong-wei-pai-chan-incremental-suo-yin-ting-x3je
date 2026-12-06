"""Service facade for M4 WAL optimistic epoch commit and multi-module hash broadcast."""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from cnc_spindle_index.axis_spec_inverted.service import AxisSpecInvertedService
from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore
from cnc_spindle_index.fixture_bitmap_seg.service import FixtureBitmapSegService
from cnc_spindle_index.machining_slot_query.service import MachiningSlotQueryService
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord, WorkcenterProfile
from cnc_spindle_index.mill_slot_stream.service import MillSlotStreamService
from cnc_spindle_index.shop_epoch_commit.contracts import (
    EpochCommitResult,
    EpochSnapshotRecord,
)
from cnc_spindle_index.shop_epoch_commit.epoch_ledger import EpochWalLedger
from cnc_spindle_index.shop_index_receipt.service import ShopIndexReceiptService


class ShopEpochCommitService:
    """Coordinates incremental slot ingestion, WAL epoch commit, and downstream hash broadcast."""

    def __init__(
        self,
        wal_store: CncWalStore,
        stream_service: MillSlotStreamService,
        axis_service: AxisSpecInvertedService,
        bitmap_service: FixtureBitmapSegService,
        query_service: MachiningSlotQueryService,
        receipt_service: ShopIndexReceiptService,
        policy_version: str = "2026.12-cnc-v1",
    ) -> None:
        self._wal_store = wal_store
        self._ledger = EpochWalLedger(wal_store)
        self._stream_service = stream_service
        self._axis_service = axis_service
        self._bitmap_service = bitmap_service
        self._query_service = query_service
        self._receipt_service = receipt_service
        self.policy_version = policy_version
        self.bootstrap_from_ledger()

    def bootstrap_from_ledger(self) -> EpochSnapshotRecord:
        """Load active epoch snapshot from SQLite WAL and synchronize all runtime modules."""
        snap = self._ledger.load_active_snapshot()
        slots = list(self._stream_service.reconstruct_slots(snap.slots).values())
        self.broadcast_epoch_refresh(
            epoch_id=snap.epoch_id,
            revision=snap.revision,
            config_hash=snap.config_hash,
            slots=slots,
        )
        return snap

    def broadcast_epoch_refresh(
        self,
        epoch_id: str,
        revision: int,
        config_hash: str,
        slots: Sequence[NormalizedSlotRecord],
    ) -> tuple[str, ...]:
        """Broadcast new epoch config_hash and rebuilt segments across downstream modules."""
        self._bitmap_service.rebuild_from_slots(slots)
        self._axis_service.refresh_epoch_binding(
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            slots=slots,
        )
        self._query_service.refresh_epoch_binding(
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
        )
        self._receipt_service.refresh_epoch_binding(
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
        )
        return ("axis_spec_inverted", "machining_slot_query", "shop_index_receipt")

    def current_meta(self) -> dict[str, Any]:
        """Read current WAL metadata row."""
        return self._wal_store.read_meta()

    def load_snapshot(self, epoch_id: str) -> EpochSnapshotRecord:
        """Read any historical epoch snapshot."""
        return self._ledger.load_snapshot_by_epoch(epoch_id)

    def find_latest_healthy_epoch(self, exclude_machine_id: str | None = None) -> EpochSnapshotRecord | None:
        """Locate most recent healthy epoch prior to the active one."""
        return self._ledger.find_latest_healthy_epoch(exclude_machine_id=exclude_machine_id)

    def list_epochs(self) -> list[dict[str, Any]]:
        """List committed and rolled-back epochs from WAL history."""
        return self._ledger.list_epochs()

    def commit_deltas(
        self,
        raw_workcenters: Iterable[dict[str, Any]],
        raw_deltas: Iterable[dict[str, Any]],
        expected_revision: int | None = None,
        strict_stream: bool = False,
    ) -> EpochCommitResult:
        """Ingest deltas, verify timeline exclusivity, commit WAL epoch, and broadcast config_hash."""
        workcenters = self._stream_service.load_workcenters(raw_workcenters)
        batch = self._stream_service.ingest_deltas(raw_deltas, workcenters, strict=strict_stream)

        active_snap = self._ledger.load_active_snapshot()
        current_slots = self._stream_service.reconstruct_slots(active_snap.slots)
        next_slots_map, canceled_ids, newly_locked = self._stream_service.apply_deltas_to_state(
            current_slots=current_slots,
            batch=batch,
            workcenters=workcenters,
        )

        quarantined = self._wal_store.list_quarantined_machines() | newly_locked
        surviving_slots = [
            slot for slot in next_slots_map.values() if slot.machine_id not in quarantined
        ]
        self._axis_service.validate_schedule_timelines(surviving_slots)

        target_rev = active_snap.revision if expected_revision is None else int(expected_revision)
        new_epoch_id, new_revision, parent_id, config_hash, receipt_id = (
            self._ledger.commit_epoch_optimistic(
                expected_revision=target_rev,
                next_slots=surviving_slots,
                workcenters=list(workcenters.values()),
                policy_version=self.policy_version,
                receipt_service=self._receipt_service,
                quarantined_machines=sorted(quarantined),
                status="COMMITTED",
                receipt_payload_extra={
                    "accepted_deltas": len(batch.accepted),
                    "rejected_deltas": len(batch.rejected),
                    "canceled_slot_ids": canceled_ids,
                },
            )
        )

        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=surviving_slots,
        )
        return EpochCommitResult(
            epoch_id=new_epoch_id,
            revision=new_revision,
            parent_epoch_id=parent_id,
            config_hash=config_hash,
            active_slot_count=len(surviving_slots),
            rejected_deltas=len(batch.rejected),
            canceled_slot_ids=tuple(canceled_ids),
            broadcast_modules=broadcasted,
            receipt_id=receipt_id,
        )

    def execute_rollback_commit(
        self,
        expected_revision: int,
        restored_slots: Sequence[NormalizedSlotRecord],
        workcenters: Sequence[WorkcenterProfile],
        quarantined_machines: Sequence[str],
        quarantine_record: dict[str, Any],
        target_epoch_id: str,
    ) -> tuple[str, int, str, str, str, tuple[str, ...]]:
        """Persist a spindle-fault rollback epoch under BEGIN IMMEDIATE and broadcast hash."""
        self._axis_service.validate_schedule_timelines(restored_slots)
        new_epoch_id, new_revision, parent_id, config_hash, receipt_id = (
            self._ledger.commit_epoch_optimistic(
                expected_revision=expected_revision,
                next_slots=restored_slots,
                workcenters=workcenters,
                policy_version=self.policy_version,
                receipt_service=self._receipt_service,
                quarantined_machines=quarantined_machines,
                status="ROLLED_BACK",
                receipt_payload_extra={
                    "rolled_back_to_epoch": target_epoch_id,
                    "faulted_machine_id": quarantine_record["machine_id"],
                    "fault_code": quarantine_record["fault_code"],
                    "ticket_id": quarantine_record["ticket_id"],
                },
                is_rollback=True,
                quarantine_record=quarantine_record,
            )
        )
        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=restored_slots,
        )
        return new_epoch_id, new_revision, parent_id, config_hash, receipt_id, broadcasted
