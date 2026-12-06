"""Service facade for M5 CNC spindle fault quarantine and atomic epoch rollback."""

from __future__ import annotations

import uuid
from typing import Any

from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore, utc_now_iso
from cnc_spindle_index.fixture_bitmap_seg.service import FixtureBitmapSegService
from cnc_spindle_index.machine_availability.contracts import (
    MachineAcceptanceRequest,
    MachineResumeResult,
)
from cnc_spindle_index.mill_slot_stream.service import MillSlotStreamService
from cnc_spindle_index.shop_epoch_commit.contracts import EpochNotFoundError
from cnc_spindle_index.shop_epoch_commit.service import ShopEpochCommitService
from cnc_spindle_index.spindle_fault_rollback.contracts import (
    SpindleFaultAlarm,
    SpindleQuarantineTicket,
    SpindleRollbackError,
    SpindleRollbackResult,
)
from cnc_spindle_index.spindle_fault_rollback.spindle_revert import (
    build_quarantine_ticket,
    classify_fault_severity,
    isolate_faulted_machine_slots,
)


class SpindleFaultRollbackService:
    """Executes spindle alarm quarantine, epoch restoration, and downstream hash broadcast."""

    def __init__(
        self,
        wal_store: CncWalStore,
        stream_service: MillSlotStreamService,
        bitmap_service: FixtureBitmapSegService,
        epoch_service: ShopEpochCommitService,
        severity_map: dict[str, str] | None = None,
    ) -> None:
        self._wal_store = wal_store
        self._stream_service = stream_service
        self._bitmap_service = bitmap_service
        self._epoch_service = epoch_service
        self._severity_map = dict(severity_map) if severity_map else None

    def rollback_on_fault(self, alarm: SpindleFaultAlarm) -> SpindleRollbackResult:
        """Quarantine a faulted spindle, restore target healthy epoch, and broadcast new hash."""
        severity = classify_fault_severity(alarm, self._severity_map)
        meta = self._epoch_service.current_meta()
        expected_rev = int(meta["revision"]) if alarm.expected_revision is None else int(alarm.expected_revision)

        if alarm.target_epoch_id:
            try:
                target_snap = self._epoch_service.load_snapshot(alarm.target_epoch_id)
            except EpochNotFoundError as exc:
                raise SpindleRollbackError(
                    "TARGET_EPOCH_NOT_FOUND",
                    f"target_epoch_id '{alarm.target_epoch_id}' does not exist",
                ) from exc
        else:
            target_snap = self._epoch_service.find_latest_healthy_epoch(exclude_machine_id=alarm.machine_id)
            if target_snap is None:
                raise SpindleRollbackError(
                    "NO_HEALTHY_FALLBACK_EPOCH",
                    f"no healthy prior epoch available for rollback of '{alarm.machine_id}'",
                )

        # Tombstone faulted machine in current bitmap segment before atomic swap
        self._bitmap_service.quarantine_machine(alarm.machine_id)
        self._bitmap_service.compact_if_needed(force=False)

        quarantined = self._wal_store.list_quarantined_machines() | {alarm.machine_id.strip()}
        restored_slots_map = self._stream_service.reconstruct_slots(target_snap.slots)
        surviving_slots, evicted_slot_ids = isolate_faulted_machine_slots(
            restored_slots_map.values(),
            quarantined,
        )
        workcenters = list(self._stream_service.load_workcenters(target_snap.workcenters).values())
        ticket = build_quarantine_ticket(alarm, severity, target_snap.epoch_id)

        # Mirror the isolation order into the cross-generation lock registry so the
        # shared availability gate (commit admission + retrieval) sees the hold even
        # across restart; the ticket table remains the isolation-order ledger.
        mirror_lock = {
            "lock_id": f"LCK-{ticket.ticket_id.split('-', 1)[1]}",
            "machine_id": ticket.machine_id,
            "lock_kind": "QUARANTINE",
            "reason_code": ticket.fault_code,
            "source_ref": ticket.ticket_id,
            "status": "ACTIVE",
            "created_at": ticket.quarantined_at,
        }

        new_epoch_id, new_revision, parent_id, config_hash, receipt_id, broadcasted = (
            self._epoch_service.execute_rollback_commit(
                expected_revision=expected_rev,
                restored_slots=surviving_slots,
                workcenters=workcenters,
                quarantined_machines=sorted(quarantined),
                quarantine_record=ticket.to_dict(),
                target_epoch_id=target_snap.epoch_id,
                machine_locks=[mirror_lock],
            )
        )

        return SpindleRollbackResult(
            rolled_back_to_epoch=target_snap.epoch_id,
            new_epoch_id=new_epoch_id,
            revision=new_revision,
            parent_epoch_id=parent_id,
            config_hash=config_hash,
            quarantine_ticket=ticket,
            evicted_slot_ids=evicted_slot_ids,
            surviving_slot_count=len(surviving_slots),
            broadcast_modules=broadcasted,
            receipt_id=receipt_id,
        )

    def list_quarantine_tickets(self, active_only: bool = True) -> list[SpindleQuarantineTicket]:
        """List spindle quarantine isolation orders persisted in SQLite WAL."""
        sql = (
            "SELECT ticket_id, machine_id, fault_code, severity, target_epoch_id, quarantined_at "
            "FROM cnc_quarantined_spindles "
        )
        if active_only:
            sql += "WHERE active = 1 "
        sql += "ORDER BY rowid ASC"
        with self._wal_store.connect() as conn:
            rows = conn.execute(sql).fetchall()
        return [
            SpindleQuarantineTicket(
                ticket_id=str(r["ticket_id"]),
                machine_id=str(r["machine_id"]),
                fault_code=str(r["fault_code"]),
                severity=str(r["severity"]),
                target_epoch_id=str(r["target_epoch_id"]),
                quarantined_at=str(r["quarantined_at"]),
            )
            for r in rows
        ]

    def summary(self) -> dict[str, Any]:
        """Return active quarantine summary."""
        tickets = self.list_quarantine_tickets(active_only=True)
        return {
            "active_quarantine_count": len(tickets),
            "quarantined_machines": sorted({t.machine_id for t in tickets}),
            "tickets": [t.to_dict() for t in tickets],
        }

    def accept_machine_resume(self, request: MachineAcceptanceRequest) -> MachineResumeResult:
        """Record the post-repair inspection acceptance and resume order-taking on PASS.

        Thin facade over the epoch availability transition so callers already wired
        to the spindle rollback subsystem can close an isolation order with its
        required 复机验收记录.
        """
        return self._epoch_service.accept_machine_resume(request)

    def record_acceptance(self, payload: dict[str, Any]) -> MachineResumeResult:
        """Parse an acceptance request payload and execute the resume lifecycle."""
        return self.accept_machine_resume(MachineAcceptanceRequest.from_dict(payload))

    def resume_machine(self, payload: dict[str, Any]) -> MachineResumeResult:
        """Alias of :meth:`record_acceptance` emphasizing the machine-resumption action."""
        return self.record_acceptance(payload)
