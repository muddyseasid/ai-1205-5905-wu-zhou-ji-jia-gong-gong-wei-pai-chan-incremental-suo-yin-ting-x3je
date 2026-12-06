"""Public contracts for M7 epoch commit and spindle rollback receipt ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ReceiptEventType(str, Enum):
    """Supported receipt ledger event types."""

    EPOCH_COMMIT = "EPOCH_COMMIT"
    SPINDLE_ROLLBACK = "SPINDLE_ROLLBACK"
    TOMBSTONE_COMPACTION = "TOMBSTONE_COMPACTION"
    MACHINE_LOCK = "MACHINE_LOCK"
    MACHINE_ACCEPTANCE = "MACHINE_ACCEPTANCE"
    MACHINE_RESUMED = "MACHINE_RESUMED"


@dataclass(frozen=True)
class IndexReceiptRecord:
    """Tamper-evident receipt row bound to a shop epoch and config_hash."""

    receipt_id: str
    event_type: ReceiptEventType
    epoch_id: str
    revision: int
    config_hash: str
    prev_receipt_hash: str
    receipt_hash: str
    payload: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "event_type": self.event_type.value,
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "prev_receipt_hash": self.prev_receipt_hash,
            "receipt_hash": self.receipt_hash,
            "payload": self.payload,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ReceiptChainVerification:
    """Integrity verification summary across the persisted receipt hash chain."""

    valid: bool
    checked_count: int
    broken_receipt_id: str | None = None
    head_hash: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "checked_count": self.checked_count,
            "broken_receipt_id": self.broken_receipt_id,
            "head_hash": self.head_hash,
        }


@dataclass(frozen=True)
class ReceiptExportResult:
    """Result metadata of an atomic JSON receipt snapshot export."""

    output_path: str
    active_epoch_id: str
    active_config_hash: str
    receipt_count: int
    chain_valid: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "output_path": self.output_path,
            "active_epoch_id": self.active_epoch_id,
            "active_config_hash": self.active_config_hash,
            "receipt_count": self.receipt_count,
            "chain_valid": self.chain_valid,
        }
