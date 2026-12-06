"""Public contracts for M4 SQLite WAL optimistic epoch commit and config_hash broadcast."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class RevisionConflictError(RuntimeError):
    """Raised when SQLite WAL BEGIN IMMEDIATE detects an optimistic revision mismatch."""

    def __init__(self, expected_revision: int, actual_revision: int) -> None:
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        super().__init__(
            f"Optimistic lock revision conflict: expected={expected_revision}, actual={actual_revision}"
        )


class EpochNotFoundError(KeyError):
    """Raised when a requested historical epoch snapshot does not exist."""


@dataclass(frozen=True)
class EpochSnapshotRecord:
    """Persisted epoch metadata and canonical slot/workcenter snapshot."""

    epoch_id: str
    revision: int
    config_hash: str
    parent_epoch_id: str | None
    status: str
    slots: list[dict[str, Any]]
    workcenters: list[dict[str, Any]]
    quarantined_machines: tuple[str, ...] = field(default_factory=tuple)
    created_at: str = ""

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "parent_epoch_id": self.parent_epoch_id,
            "status": self.status,
            "slot_count": len(self.slots),
            "workcenter_count": len(self.workcenters),
            "quarantined_machines": list(self.quarantined_machines),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class EpochCommitResult:
    """Result returned after a successful WAL epoch commit and downstream broadcast."""

    epoch_id: str
    revision: int
    parent_epoch_id: str
    config_hash: str
    active_slot_count: int
    rejected_deltas: int
    canceled_slot_ids: tuple[str, ...]
    broadcast_modules: tuple[str, ...]
    receipt_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "parent_epoch_id": self.parent_epoch_id,
            "config_hash": self.config_hash,
            "active_slot_count": self.active_slot_count,
            "rejected_deltas": self.rejected_deltas,
            "canceled_slot_ids": list(self.canceled_slot_ids),
            "broadcast_modules": list(self.broadcast_modules),
            "receipt_id": self.receipt_id,
        }
