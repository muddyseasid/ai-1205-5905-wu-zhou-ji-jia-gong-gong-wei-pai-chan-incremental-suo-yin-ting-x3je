"""Public contracts for M5 CNC spindle fault quarantine and epoch rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class SpindleRollbackError(RuntimeError):
    """Raised when a spindle fault alarm cannot be resolved to a valid rollback epoch."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"[{code}] {message}")


@dataclass(frozen=True)
class SpindleFaultAlarm:
    """Incoming spindle or tool-magazine fault alarm triggering schedule rollback."""

    machine_id: str
    fault_code: str
    vibration_mm_s: float = 0.0
    target_epoch_id: str | None = None
    expected_revision: int | None = None
    operator_note: str = ""


@dataclass(frozen=True)
class SpindleQuarantineTicket:
    """Isolation order issued for a faulted 5-axis spindle."""

    ticket_id: str
    machine_id: str
    fault_code: str
    severity: str
    target_epoch_id: str
    quarantined_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "machine_id": self.machine_id,
            "fault_code": self.fault_code,
            "severity": self.severity,
            "target_epoch_id": self.target_epoch_id,
            "quarantined_at": self.quarantined_at,
        }


@dataclass(frozen=True)
class SpindleRollbackResult:
    """Complete rollback outcome, quarantine ticket, and synchronized epoch metadata."""

    rolled_back_to_epoch: str
    new_epoch_id: str
    revision: int
    parent_epoch_id: str
    config_hash: str
    quarantine_ticket: SpindleQuarantineTicket
    evicted_slot_ids: tuple[str, ...]
    surviving_slot_count: int
    broadcast_modules: tuple[str, ...]
    receipt_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rolled_back_to_epoch": self.rolled_back_to_epoch,
            "new_epoch_id": self.new_epoch_id,
            "revision": self.revision,
            "parent_epoch_id": self.parent_epoch_id,
            "config_hash": self.config_hash,
            "quarantine_ticket": self.quarantine_ticket.to_dict(),
            "evicted_slot_ids": list(self.evicted_slot_ids),
            "surviving_slot_count": self.surviving_slot_count,
            "broadcast_modules": list(self.broadcast_modules),
            "receipt_id": self.receipt_id,
        }
