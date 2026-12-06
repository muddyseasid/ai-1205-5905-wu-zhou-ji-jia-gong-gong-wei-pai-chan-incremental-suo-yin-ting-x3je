"""Service facade for M4 WAL optimistic epoch commit and multi-module hash broadcast.

The commit path shares the durable machine availability state with retrieval:
locks (including streaming ``LOCK_SPINDLE`` events) and quarantine orders are
persisted across generations, and valid schedules targeting unavailable
machines are routed to the staging queue with a disposition and receipt trace
instead of being silently dropped or hard-rejected.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any, Iterable, Sequence

from cnc_spindle_index.axis_spec_inverted.service import AxisSpecInvertedService
from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore, utc_now_iso
from cnc_spindle_index.fixture_bitmap_seg.service import FixtureBitmapSegService
from cnc_spindle_index.machine_availability.availability_store import MachineAvailabilityLedger
from cnc_spindle_index.machine_availability.contracts import (
    AcceptanceResult,
    AvailabilityError,
    MachineAcceptanceRequest,
    MachineAcceptanceRecord,
    MachineHoldKind,
    MachineLockResult,
    MachineResumeResult,
    ScheduleDestination,
    StagedScheduleDisposition,
    StagedResolution,
    StagingStatus,
)
from cnc_spindle_index.machining_slot_query.service import MachiningSlotQueryService
from cnc_spindle_index.mill_slot_stream.contracts import (
    DeltaOp,
    NormalizedSlotRecord,
    SlotDeltaEvent,
    WorkcenterProfile,
)
from cnc_spindle_index.mill_slot_stream.service import MillSlotStreamService
from cnc_spindle_index.shop_epoch_commit.contracts import (
    EpochCommitResult,
    EpochSnapshotRecord,
    RevisionConflictError,
)
from cnc_spindle_index.shop_epoch_commit.epoch_ledger import EpochWalLedger
from cnc_spindle_index.shop_index_receipt.contracts import ReceiptEventType
from cnc_spindle_index.shop_index_receipt.service import ShopIndexReceiptService

VALID_UNAVAILABLE_POLICIES = ("stage", "reject")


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
        availability_service: Any | None = None,
    ) -> None:
        self._wal_store = wal_store
        self._ledger = EpochWalLedger(wal_store)
        self._availability_ledger = MachineAvailabilityLedger(wal_store)
        self._stream_service = stream_service
        self._axis_service = axis_service
        self._bitmap_service = bitmap_service
        self._query_service = query_service
        self._receipt_service = receipt_service
        self._availability_service = availability_service
        self.policy_version = policy_version
        self.bootstrap_from_ledger()

    def _refresh_availability_cache(self) -> None:
        """Refresh the shared in-process availability mirror after a durable transition."""
        if self._availability_service is not None:
            self._availability_service.refresh()

    def bootstrap_from_ledger(self) -> EpochSnapshotRecord:
        """Load active epoch snapshot from SQLite WAL and synchronize all runtime modules."""
        snap = self._ledger.load_active_snapshot()
        slots = list(self._stream_service.reconstruct_slots(snap.slots).values())
        # Defense-in-depth: never rebuild a candidate segment containing a machine
        # that still holds an active persistent lock or quarantine after restart.
        unavailable = self._wal_store.list_quarantined_machines()
        if unavailable:
            slots = [slot for slot in slots if slot.machine_id not in unavailable]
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

    # ----------------------------------------------------------- schedule commit

    def commit_deltas(
        self,
        raw_workcenters: Iterable[dict[str, Any]],
        raw_deltas: Iterable[dict[str, Any]],
        expected_revision: int | None = None,
        strict_stream: bool = False,
        unavailable_policy: str = "stage",
    ) -> EpochCommitResult:
        """Ingest deltas, enforce the shared availability gate, commit WAL epoch, and broadcast hash.

        UPSERTs targeting machines with active locks/quarantine are either routed
        to the persistent staging queue (default ``stage``) or rejected with a
        structured :class:`AvailabilityError` (``reject``). Streaming
        ``LOCK_SPINDLE`` events are persisted as cross-generation locks in the same
        atomic epoch transaction.
        """
        workcenters = self._stream_service.load_workcenters(raw_workcenters)
        batch = self._stream_service.ingest_deltas(raw_deltas, workcenters, strict=strict_stream)

        active_snap = self._ledger.load_active_snapshot()
        current_slots = self._stream_service.reconstruct_slots(active_snap.slots)

        persisted_unavailable = self._wal_store.list_quarantined_machines()
        lock_events = [event for event in batch.accepted if event.op == DeltaOp.LOCK_SPINDLE]
        newly_locked = {event.machine_id for event in lock_events}
        unavailable_final = persisted_unavailable | newly_locked

        deferred_events: list[SlotDeltaEvent] = []
        admitted_events: list[SlotDeltaEvent] = []
        for event in batch.accepted:
            if event.op == DeltaOp.UPSERT_SLOT and event.machine_id in unavailable_final:
                deferred_events.append(event)
            else:
                admitted_events.append(event)
        admitted_batch = replace(batch, accepted=tuple(admitted_events))

        policy = str(unavailable_policy or "stage").strip().lower()
        if policy not in VALID_UNAVAILABLE_POLICIES:
            raise AvailabilityError(
                "INVALID_UNAVAILABLE_POLICY",
                f"unsupported unavailable_policy '{unavailable_policy}'; expected one of {VALID_UNAVAILABLE_POLICIES}",
            )
        if deferred_events and policy == "reject":
            details = {
                "unavailable_machines": sorted(unavailable_final),
                "deferred_schedules": [
                {
                    "event_id": event.event_id,
                    "slot_id": event.slot_id,
                    "machine_id": event.machine_id,
                    "start_min": event.start_min,
                    "end_min": event.end_min,
                    "reason_code": "MACHINE_UNAVAILABLE",
                }
                for event in deferred_events
            ],
            }
            raise AvailabilityError(
                "MACHINE_UNAVAILABLE",
                f"{len(deferred_events)} valid schedule delta(s) target machine(s) under active lock/quarantine; "
                "unavailable_policy='reject' refuses the batch instead of staging it",
                details=details,
            )

        next_slots_map, canceled_ids, _applied_locked = self._stream_service.apply_deltas_to_state(
            current_slots=current_slots,
            batch=admitted_batch,
            workcenters=workcenters,
        )

        quarantined = unavailable_final
        surviving_slots = [
            slot for slot in next_slots_map.values() if slot.machine_id not in quarantined
        ]
        self._axis_service.validate_schedule_timelines(surviving_slots)

        now = utc_now_iso()
        lock_rows = [self._build_stream_lock_row(machine_id, lock_events, now) for machine_id in sorted(newly_locked)]
        staged_docs = [self._build_staged_doc(event, workcenters, now) for event in deferred_events]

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
                    "locked_machines": sorted(newly_locked),
                    "staged_count": len(staged_docs),
                    "staged_schedules": [self._staged_receipt_entry(doc) for doc in staged_docs],
                },
                machine_locks=lock_rows,
                staged_schedules=staged_docs,
            )
        )

        self._refresh_availability_cache()
        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=surviving_slots,
        )

        dispositions = tuple(
            StagedScheduleDisposition(
                staging_id=str(doc["staging_id"]),
                event_id=str(doc["event_id"]),
                slot_id=str(doc["slot_id"]),
                machine_id=str(doc["machine_id"]),
                start_min=int(doc["start_min"]),
                end_min=int(doc["end_min"]),
                reason_code=str(doc["reason_code"]),
                receipt_id=receipt_id,
            )
            for doc in staged_docs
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
            staged_schedules=dispositions,
            locked_machines=tuple(sorted(newly_locked)),
            unavailable_machines=tuple(sorted(quarantined)),
        )

    @staticmethod
    def _build_stream_lock_row(
        machine_id: str,
        lock_events: Sequence[SlotDeltaEvent],
        now: str,
    ) -> dict[str, Any]:
        related = [event for event in lock_events if event.machine_id == machine_id]
        return {
            "lock_id": f"LCK-{uuid.uuid4().hex[:10].upper()}",
            "machine_id": machine_id,
            "lock_kind": MachineHoldKind.STREAM_LOCK.value,
            "reason_code": DeltaOp.LOCK_SPINDLE.value,
            "source_ref": related[0].event_id if related else None,
            "status": "ACTIVE",
            "created_at": now,
        }

    def _build_staged_doc(
        self,
        event: SlotDeltaEvent,
        workcenters: dict[str, WorkcenterProfile],
        now: str,
    ) -> dict[str, Any]:
        slot_record = self._stream_service.materialize_event(event, workcenters[event.machine_id])
        holds = self._availability_ledger.active_holds_for_machine(event.machine_id)
        return {
            "staging_id": f"STG-{uuid.uuid4().hex[:10].upper()}",
            "event_id": event.event_id,
            "slot_id": event.slot_id,
            "machine_id": event.machine_id,
            "start_min": event.start_min,
            "end_min": event.end_min,
            "slot": slot_record.to_dict(),
            "reason_code": "MACHINE_UNAVAILABLE",
            "active_holds": holds,
            "status": StagingStatus.STAGED.value,
            "destination": ScheduleDestination.STAGING_QUEUE.value,
            "created_at": now,
        }

    @staticmethod
    def _staged_receipt_entry(doc: dict[str, Any]) -> dict[str, Any]:
        return {
            "staging_id": doc["staging_id"],
            "deferral_id": doc["staging_id"],
            "event_id": doc["event_id"],
            "slot_id": doc["slot_id"],
            "machine_id": doc["machine_id"],
            "start_min": doc["start_min"],
            "end_min": doc["end_min"],
            "reason_code": doc["reason_code"],
            "destination": doc["destination"],
            "destination_queue": "cnc_staged_schedules",
            "destination_endpoint": "/api/v1/cnc/slots/staging",
            "active_holds": doc.get("active_holds", []),
        }

    # ----------------------------------------------------------- rollback commit

    def execute_rollback_commit(
        self,
        expected_revision: int,
        restored_slots: Sequence[NormalizedSlotRecord],
        workcenters: Sequence[WorkcenterProfile],
        quarantined_machines: Sequence[str],
        quarantine_record: dict[str, Any],
        target_epoch_id: str,
        machine_locks: Sequence[dict[str, Any]] | None = None,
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
                machine_locks=machine_locks,
            )
        )
        self._refresh_availability_cache()
        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=restored_slots,
        )
        return new_epoch_id, new_revision, parent_id, config_hash, receipt_id, broadcasted

    # ----------------------------------------------------------- explicit lock

    def lock_machine_now(
        self,
        machine_id: str,
        reason_code: str = "MANUAL_LOCK",
        source_ref: str | None = None,
        expected_revision: int | None = None,
        lock_kind: MachineHoldKind = MachineHoldKind.MANUAL_LOCK,
    ) -> MachineLockResult:
        """Persist an explicit cross-generation machine lock and rebuild the candidate segment."""
        machine_id = str(machine_id or "").strip()
        if not machine_id:
            raise AvailabilityError("MISSING_MACHINE_ID", "machine_id is required to lock a workcenter")

        meta = self.current_meta()
        target_rev = int(meta["revision"]) if expected_revision is None else int(expected_revision)
        active_snap = self._ledger.load_active_snapshot()
        slots_map = self._stream_service.reconstruct_slots(active_snap.slots)
        evicted_slot_ids = tuple(
            sorted(slot_id for slot_id, slot in slots_map.items() if slot.machine_id == machine_id)
        )
        surviving_slots = [slot for slot in slots_map.values() if slot.machine_id != machine_id]
        self._axis_service.validate_schedule_timelines(surviving_slots)

        now = utc_now_iso()
        lock_id = f"LCK-{uuid.uuid4().hex[:10].upper()}"
        lock_row = {
            "lock_id": lock_id,
            "machine_id": machine_id,
            "lock_kind": lock_kind.value,
            "reason_code": str(reason_code or "MANUAL_LOCK").strip().upper(),
            "source_ref": source_ref,
            "status": "ACTIVE",
            "created_at": now,
        }
        quarantined = sorted(self._wal_store.list_quarantined_machines() | {machine_id})
        workcenters = list(self._stream_service.load_workcenters(active_snap.workcenters).values())

        new_epoch_id, new_revision, parent_id, config_hash, receipt_id = (
            self._ledger.commit_epoch_optimistic(
                expected_revision=target_rev,
                next_slots=surviving_slots,
                workcenters=workcenters,
                policy_version=self.policy_version,
                receipt_service=self._receipt_service,
                quarantined_machines=quarantined,
                status="MACHINE_LOCKED",
                receipt_payload_extra={
                    "lock_action": "MACHINE_LOCK",
                    "lock_id": lock_id,
                    "reason_code": lock_row["reason_code"],
                    "source_ref": source_ref,
                    "evicted_slot_ids": list(evicted_slot_ids),
                },
                machine_locks=[lock_row],
                receipt_event_type=ReceiptEventType.MACHINE_LOCK,
            )
        )
        self._refresh_availability_cache()
        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=surviving_slots,
        )
        lock_record = {
            **lock_row,
            "epoch_id": new_epoch_id,
            "revision": new_revision,
        }
        return MachineLockResult(
            lock=lock_record,
            machine_id=machine_id,
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            receipt_id=receipt_id,
            evicted_slot_ids=evicted_slot_ids,
            broadcast_modules=broadcasted,
        )

    # ----------------------------------------------------------- acceptance / resume

    def accept_machine_resume(self, request: MachineAcceptanceRequest) -> MachineResumeResult:
        """Record a maintenance acceptance and only resume the machine on a PASS verdict.

        A PASS closes the referenced quarantine order (or every active hold for the
        machine when no ticket is named), releases durable locks, reconciles staged
        schedules against committed windows, and commits a new RESUMED epoch so
        retrieval recomputes. A FAIL is persisted as an acceptance credential and the
        machine stays unavailable.
        """
        meta = self.current_meta()
        expected_rev = int(meta["revision"]) if request.expected_revision is None else int(request.expected_revision)

        ticket = None
        if request.ticket_id:
            ticket = self._availability_ledger.get_quarantine_ticket(request.ticket_id)
            if ticket is None:
                raise AvailabilityError(
                    "ACCEPTANCE_TICKET_NOT_FOUND",
                    f"quarantine ticket '{request.ticket_id}' does not exist",
                )
            if str(ticket["machine_id"]) != request.machine_id:
                raise AvailabilityError(
                    "ACCEPTANCE_MACHINE_MISMATCH",
                    f"ticket '{request.ticket_id}' belongs to '{ticket['machine_id']}', not '{request.machine_id}'",
                )
            if int(ticket["active"]) != 1:
                raise AvailabilityError(
                    "ACCEPTANCE_TICKET_INACTIVE",
                    f"ticket '{request.ticket_id}' is already closed by acceptance "
                    f"'{ticket.get('resume_acceptance_id') or '<unknown>'}'",
                )

        if request.result == AcceptanceResult.FAIL:
            return self._record_failed_acceptance(request, meta, expected_rev)
        return self._commit_pass_resume(request, expected_rev)

    def _record_failed_acceptance(
        self,
        request: MachineAcceptanceRequest,
        meta: dict[str, Any],
        expected_rev: int,
    ) -> MachineResumeResult:
        acceptance_id = f"ACPT-{uuid.uuid4().hex[:10].upper()}"
        now = utc_now_iso()
        current_unavailable = tuple(sorted(self._wal_store.list_quarantined_machines()))

        with self._wal_store.immediate_transaction() as conn:
            row = conn.execute(
                "SELECT revision, active_epoch_id, active_config_hash FROM cnc_epoch_meta WHERE id = 1"
            ).fetchone()
            actual_revision = int(row["revision"])
            if actual_revision != expected_rev:
                raise RevisionConflictError(expected_rev, actual_revision)
            epoch_id = str(row["active_epoch_id"])
            config_hash = str(row["active_config_hash"])

            acceptance_doc = {
                "acceptance_id": acceptance_id,
                "machine_id": request.machine_id,
                "ticket_id": request.ticket_id,
                "result": AcceptanceResult.FAIL.value,
                "inspector": request.inspector,
                "checklist": request.checklist,
                "note": request.note,
                "accepted_at": now,
                "epoch_id": epoch_id,
                "revision": actual_revision,
            }
            self._availability_ledger.insert_acceptance_in_tx(conn, acceptance_doc)
            rcpt = self._receipt_service.record_machine_acceptance_in_tx(
                conn=conn,
                epoch_id=epoch_id,
                revision=actual_revision,
                config_hash=config_hash,
                payload={
                    "event": "MACHINE_ACCEPTANCE",
                    "acceptance_id": acceptance_id,
                    "machine_id": request.machine_id,
                    "ticket_id": request.ticket_id,
                    "result": "FAIL",
                    "inspector": request.inspector,
                    "checklist": request.checklist,
                    "note": request.note,
                    "machine_remains_unavailable": request.machine_id in current_unavailable,
                    "remaining_unavailable_machines": list(current_unavailable),
                },
            )
            conn.execute(
                "UPDATE cnc_machine_acceptances SET receipt_id = ? WHERE acceptance_id = ?",
                (rcpt.receipt_id, acceptance_id),
            )

        record = MachineAcceptanceRecord(
            acceptance_id=acceptance_id,
            machine_id=request.machine_id,
            result=AcceptanceResult.FAIL.value,
            accepted_at=now,
            ticket_id=request.ticket_id,
            inspector=request.inspector,
            checklist=request.checklist,
            note=request.note,
            epoch_id=epoch_id,
            revision=actual_revision,
            receipt_id=rcpt.receipt_id,
        )
        return MachineResumeResult(
            machine_id=request.machine_id,
            resumed=False,
            acceptance=record.to_dict(),
            new_epoch_id=epoch_id,
            revision=actual_revision,
            config_hash=config_hash,
            receipt_id=rcpt.receipt_id,
            remaining_unavailable_machines=current_unavailable,
            broadcast_modules=(),
        )

    def _commit_pass_resume(
        self,
        request: MachineAcceptanceRequest,
        expected_rev: int,
    ) -> MachineResumeResult:
        now = utc_now_iso()
        acceptance_id = f"ACPT-{uuid.uuid4().hex[:10].upper()}"

        active_snap = self._ledger.load_active_snapshot()
        baseline_map = self._stream_service.reconstruct_slots(active_snap.slots)
        baseline_slots = list(baseline_map.values())
        machine_timeline = [slot for slot in baseline_slots if slot.machine_id == request.machine_id]

        pending_rows = self._availability_ledger.list_staged(
            machine_id=request.machine_id,
            status=StagingStatus.STAGED.value,
        )
        promoted_slots: list[NormalizedSlotRecord] = []
        resolutions: list[StagedResolution] = []
        for row in pending_rows:
            restored = self._stream_service.reconstruct_slots([row["slot"]])
            candidate = restored.get(str(row["slot_id"]))
            if candidate is None:
                continue
            overlapping = next(
                (
                    timeline_slot
                    for timeline_slot in machine_timeline
                    if self._stream_service.check_windows_overlap(
                        candidate.start_min,
                        candidate.end_min,
                        timeline_slot.start_min,
                        timeline_slot.end_min,
                    )
                ),
                None,
            )
            if overlapping is not None:
                resolutions.append(
                    StagedResolution(
                        staging_id=str(row["staging_id"]),
                        slot_id=candidate.slot_id,
                        machine_id=request.machine_id,
                        outcome=StagingStatus.CONFLICT.value,
                        conflict_with_slot_id=overlapping.slot_id,
                        conflict_window=(overlapping.start_min, overlapping.end_min),
                        detail=(
                            f"staged window [{candidate.start_min},{candidate.end_min}) overlaps "
                            f"committed slot {overlapping.slot_id} "
                            f"[{overlapping.start_min},{overlapping.end_min}); left for replanning"
                        ),
                    )
                )
                continue
            machine_timeline.append(candidate)
            promoted_slots.append(candidate)
            resolutions.append(
                StagedResolution(
                    staging_id=str(row["staging_id"]),
                    slot_id=candidate.slot_id,
                    machine_id=request.machine_id,
                    outcome=StagingStatus.PROMOTED.value,
                    promoted_slot_id=candidate.slot_id,
                    detail="window free at resume; promoted into the RESUMED epoch",
                )
            )

        committed_slots = baseline_slots + promoted_slots
        self._axis_service.validate_schedule_timelines(committed_slots)
        workcenters = list(self._stream_service.load_workcenters(active_snap.workcenters).values())

        acceptance_doc = {
            "acceptance_id": acceptance_id,
            "machine_id": request.machine_id,
            "ticket_id": request.ticket_id,
            "result": AcceptanceResult.PASS.value,
            "inspector": request.inspector,
            "checklist": request.checklist,
            "note": request.note,
            "accepted_at": now,
        }
        new_epoch_id, new_revision, parent_id, config_hash, receipt_id, tx_info = (
            self._ledger.commit_resume_optimistic(
                expected_revision=expected_rev,
                machine_id=request.machine_id,
                acceptance=acceptance_doc,
                resolutions=[item.to_dict() for item in resolutions],
                committed_slots=committed_slots,
                workcenters=workcenters,
                policy_version=self.policy_version,
                receipt_service=self._receipt_service,
            )
        )

        self._refresh_availability_cache()
        broadcasted = self.broadcast_epoch_refresh(
            epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            slots=committed_slots,
        )

        record = MachineAcceptanceRecord(
            acceptance_id=acceptance_id,
            machine_id=request.machine_id,
            result=AcceptanceResult.PASS.value,
            accepted_at=now,
            ticket_id=request.ticket_id,
            inspector=request.inspector,
            checklist=request.checklist,
            note=request.note,
            epoch_id=new_epoch_id,
            revision=new_revision,
            receipt_id=receipt_id,
        )
        return MachineResumeResult(
            machine_id=request.machine_id,
            resumed=True,
            acceptance=record.to_dict(),
            new_epoch_id=new_epoch_id,
            revision=new_revision,
            config_hash=config_hash,
            receipt_id=receipt_id,
            released_ticket_ids=tuple(tx_info["released_ticket_ids"]),
            released_lock_ids=tuple(tx_info["released_lock_ids"]),
            reconciled_staged_schedules=tuple(resolutions),
            remaining_unavailable_machines=tuple(tx_info["remaining_unavailable_machines"]),
            broadcast_modules=broadcasted,
        )
