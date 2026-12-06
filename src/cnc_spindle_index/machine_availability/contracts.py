"""Public contracts for M8 machine availability: durable locks, maintenance acceptance/resume, and staged schedules.

The subsystem is the single persistent availability state shared by the
schedule commit admission path (``shop_epoch_commit``) and the retrieval path
(``machining_slot_query``). Locks and quarantine orders survive epoch
generations and process restarts; a machine returns to order-taking only after
a PASS maintenance acceptance record is persisted.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class AvailabilityError(RuntimeError):
    """Raised when an availability transition or admission decision is invalid."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        self.code = code
        self.details: dict[str, Any] = details or {}
        super().__init__(f"[{code}] {message}")


class MachineHoldKind(str, Enum):
    """Origin kind of a persistent machine unavailability hold."""

    STREAM_LOCK = "STREAM_LOCK"
    MANUAL_LOCK = "MANUAL_LOCK"
    QUARANTINE = "QUARANTINE"


class HoldStatus(str, Enum):
    """Lifecycle status of a machine lock row."""

    ACTIVE = "ACTIVE"
    RELEASED = "RELEASED"


class AcceptanceResult(str, Enum):
    """Maintenance inspection verdict that gates machine resumption."""

    PASS = "PASS"
    FAIL = "FAIL"

    @classmethod
    def parse(cls, raw: Any) -> "AcceptanceResult":
        """Normalize tolerant caller spellings (PASS/ACCEPTED/合格/...)."""
        text = str(raw if raw is not None else "").strip().upper()
        if text in {"PASS", "PASSED", "ACCEPT", "ACCEPTED", "OK", "SUCCESS", "QUALIFIED", "合格", "验收通过", "复机"}:
            return cls.PASS
        if text in {"FAIL", "FAILED", "REJECT", "REJECTED", "NG", "UNQUALIFIED", "不合格", "验收不通过", "复验失败"}:
            return cls.FAIL
        raise AvailabilityError(
            "INVALID_ACCEPTANCE_RESULT",
            f"unsupported maintenance acceptance result '{raw}' (expected PASS or FAIL)",
        )


class StagingStatus(str, Enum):
    """Lifecycle status of a schedule diverted to the staging queue."""

    STAGED = "STAGED"
    PROMOTED = "PROMOTED"
    CONFLICT = "CONFLICT"
    CANCELLED = "CANCELLED"


class ScheduleDestination(str, Enum):
    """Where a schedule targeting an unavailable machine is routed."""

    STAGING_QUEUE = "STAGING_QUEUE"


@dataclass(frozen=True)
class MachineAcceptanceRequest:
    """Incoming maintenance acceptance (检修验收) request for one machine."""

    machine_id: str
    result: AcceptanceResult = AcceptanceResult.PASS
    ticket_id: str | None = None
    inspector: str = ""
    checklist: dict[str, Any] = field(default_factory=dict)
    note: str = ""
    expected_revision: int | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "MachineAcceptanceRequest":
        machine_id = str(raw.get("machine_id", "")).strip()
        if not machine_id:
            raise AvailabilityError("MISSING_MACHINE_ID", "machine_id is required for maintenance acceptance")
        result = AcceptanceResult.parse(raw.get("result", raw.get("acceptance_result", "PASS")))
        raw_ticket = raw.get("ticket_id")
        ticket_id = str(raw_ticket).strip() if raw_ticket is not None and str(raw_ticket).strip() else None
        expected = raw.get("expected_revision")
        checklist = raw.get("checklist")
        return cls(
            machine_id=machine_id,
            result=result,
            ticket_id=ticket_id,
            inspector=str(raw.get("inspector", raw.get("accepted_by", "")) or "").strip(),
            checklist=checklist if isinstance(checklist, dict) else {},
            note=str(raw.get("note", raw.get("operator_note", "")) or ""),
            expected_revision=int(expected) if expected is not None else None,
        )


@dataclass(frozen=True)
class MachineLockRecord:
    """Durable cross-generation machine lock row."""

    lock_id: str
    machine_id: str
    lock_kind: str
    reason_code: str
    status: str
    created_at: str
    source_ref: str | None = None
    epoch_id: str | None = None
    revision: int = 0
    released_at: str | None = None
    release_acceptance_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "lock_id": self.lock_id,
            "machine_id": self.machine_id,
            "lock_kind": self.lock_kind,
            "reason_code": self.reason_code,
            "source_ref": self.source_ref,
            "status": self.status,
            "created_at": self.created_at,
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "released_at": self.released_at,
            "release_acceptance_id": self.release_acceptance_id,
        }


@dataclass(frozen=True)
class MachineAcceptanceRecord:
    """Persisted maintenance acceptance / machine-resumption record (复机记录)."""

    acceptance_id: str
    machine_id: str
    result: str
    accepted_at: str
    ticket_id: str | None = None
    inspector: str = ""
    checklist: dict[str, Any] = field(default_factory=dict)
    note: str = ""
    epoch_id: str | None = None
    revision: int = 0
    receipt_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "acceptance_id": self.acceptance_id,
            "machine_id": self.machine_id,
            "ticket_id": self.ticket_id,
            "result": self.result,
            "inspector": self.inspector,
            "checklist": self.checklist,
            "note": self.note,
            "accepted_at": self.accepted_at,
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "receipt_id": self.receipt_id,
        }


@dataclass(frozen=True)
class StagedScheduleRecord:
    """A valid new schedule that could not be admitted because its machine was unavailable."""

    staging_id: str
    event_id: str
    slot_id: str
    machine_id: str
    start_min: int
    end_min: int
    slot_payload: dict[str, Any]
    reason_code: str
    active_holds: tuple[dict[str, Any], ...]
    created_at: str
    status: str = StagingStatus.STAGED.value
    destination: str = ScheduleDestination.STAGING_QUEUE.value
    resolved_at: str | None = None
    receipt_id: str | None = None
    promoted_slot_id: str | None = None
    conflict_with_slot_id: str | None = None
    conflict_window: tuple[int, int] | None = None
    resolution_note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "staging_id": self.staging_id,
            "deferral_id": self.staging_id,
            "event_id": self.event_id,
            "slot_id": self.slot_id,
            "machine_id": self.machine_id,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "reason_code": self.reason_code,
            "active_holds": list(self.active_holds),
            "status": self.status,
            "destination": self.destination,
            "destination_ref": {
                "queue": "cnc_staged_schedules",
                "endpoint": "/api/v1/cnc/slots/staging",
                "machine_id": self.machine_id,
                "staging_id": self.staging_id,
            },
            "created_at": self.created_at,
            "resolved_at": self.resolved_at,
            "receipt_id": self.receipt_id,
            "promoted_slot_id": self.promoted_slot_id,
            "conflict_with_slot_id": self.conflict_with_slot_id,
            "conflict_window": list(self.conflict_window) if self.conflict_window is not None else None,
            "resolution_note": self.resolution_note,
            "slot": self.slot_payload,
        }


@dataclass(frozen=True)
class StagedScheduleDisposition:
    """Per-delta routing disposition returned to the scheduler in the commit response."""

    staging_id: str
    event_id: str
    slot_id: str
    machine_id: str
    start_min: int
    end_min: int
    reason_code: str
    destination: str = ScheduleDestination.STAGING_QUEUE.value
    status: str = StagingStatus.STAGED.value
    receipt_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "staging_id": self.staging_id,
            "deferral_id": self.staging_id,
            "event_id": self.event_id,
            "slot_id": self.slot_id,
            "machine_id": self.machine_id,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "reason_code": self.reason_code,
            "status": self.status,
            "destination": self.destination,
            "destination_ref": {
                "queue": "cnc_staged_schedules",
                "endpoint": "/api/v1/cnc/slots/staging",
                "machine_id": self.machine_id,
                "staging_id": self.staging_id,
            },
            "receipt_id": self.receipt_id,
        }


@dataclass(frozen=True)
class StagedResolution:
    """Reconciliation outcome of one staged schedule when its machine resumes."""

    staging_id: str
    slot_id: str
    machine_id: str
    outcome: str
    promoted_slot_id: str | None = None
    conflict_with_slot_id: str | None = None
    conflict_window: tuple[int, int] | None = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "staging_id": self.staging_id,
            "slot_id": self.slot_id,
            "machine_id": self.machine_id,
            "outcome": self.outcome,
            "promoted_slot_id": self.promoted_slot_id,
            "conflict_with_slot_id": self.conflict_with_slot_id,
            "conflict_window": list(self.conflict_window) if self.conflict_window is not None else None,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class MachineResumeResult:
    """Outcome of a maintenance acceptance and the resulting machine resume epoch."""

    machine_id: str
    resumed: bool
    acceptance: dict[str, Any]
    new_epoch_id: str | None
    revision: int
    config_hash: str
    receipt_id: str
    released_ticket_ids: tuple[str, ...] = field(default_factory=tuple)
    released_lock_ids: tuple[str, ...] = field(default_factory=tuple)
    reconciled_staged_schedules: tuple[StagedResolution, ...] = field(default_factory=tuple)
    remaining_unavailable_machines: tuple[str, ...] = field(default_factory=tuple)
    broadcast_modules: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "machine_id": self.machine_id,
            "resumed": self.resumed,
            "acceptance": self.acceptance,
            "new_epoch_id": self.new_epoch_id,
            "epoch_id": self.new_epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "receipt_id": self.receipt_id,
            "released_ticket_ids": list(self.released_ticket_ids),
            "released_lock_ids": list(self.released_lock_ids),
            "reconciled_staged_schedules": [item.to_dict() for item in self.reconciled_staged_schedules],
            "reconciled": [item.to_dict() for item in self.reconciled_staged_schedules],
            "promoted_slot_ids": [
                item.promoted_slot_id
                for item in self.reconciled_staged_schedules
                if item.outcome == StagingStatus.PROMOTED.value and item.promoted_slot_id
            ],
            "conflicted_staging_ids": [
                item.staging_id
                for item in self.reconciled_staged_schedules
                if item.outcome == StagingStatus.CONFLICT.value
            ],
            "remaining_unavailable_machines": list(self.remaining_unavailable_machines),
            "broadcast_modules": list(self.broadcast_modules),
        }


@dataclass(frozen=True)
class MachineLockResult:
    """Outcome of persisting an explicit cross-generation machine lock epoch."""

    lock: dict[str, Any]
    machine_id: str
    epoch_id: str
    revision: int
    config_hash: str
    receipt_id: str
    evicted_slot_ids: tuple[str, ...]
    broadcast_modules: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "lock": self.lock,
            "lock_id": self.lock.get("lock_id"),
            "machine_id": self.machine_id,
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "receipt_id": self.receipt_id,
            "evicted_slot_ids": list(self.evicted_slot_ids),
            "broadcast_modules": list(self.broadcast_modules),
        }
