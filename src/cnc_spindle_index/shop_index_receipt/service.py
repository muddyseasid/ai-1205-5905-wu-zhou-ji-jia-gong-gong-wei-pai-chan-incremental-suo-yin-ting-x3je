"""Service facade for M7 shop epoch commit and spindle fault rollback receipts."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore
from cnc_spindle_index.shop_index_receipt.contracts import (
    IndexReceiptRecord,
    ReceiptChainVerification,
    ReceiptEventType,
    ReceiptExportResult,
)
from cnc_spindle_index.shop_index_receipt.receipt_store import ReceiptLedger


class ShopIndexReceiptService:
    """Records tamper-evident receipts and tracks active epoch config_hash."""

    def __init__(self, wal_store: CncWalStore) -> None:
        self._wal_store = wal_store
        self._ledger = ReceiptLedger(wal_store)
        meta = wal_store.read_meta()
        self._active_epoch_id = str(meta["active_epoch_id"])
        self._active_revision = int(meta["revision"])
        self._active_config_hash = str(meta["active_config_hash"])

    @property
    def active_epoch_id(self) -> str:
        return self._active_epoch_id

    @property
    def active_revision(self) -> int:
        return self._active_revision

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    def refresh_epoch_binding(self, epoch_id: str, revision: int, config_hash: str) -> None:
        """Synchronize bound active epoch metadata when epoch commits or rolls back."""
        self._active_epoch_id = epoch_id
        self._active_revision = revision
        self._active_config_hash = config_hash

    def record_epoch_commit_in_tx(
        self,
        conn: sqlite3.Connection,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist an EPOCH_COMMIT receipt inside the caller's BEGIN IMMEDIATE transaction."""
        return self._ledger.append_in_tx(
            conn=conn,
            event_type=ReceiptEventType.EPOCH_COMMIT,
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            payload=payload,
        )

    def record_spindle_rollback_in_tx(
        self,
        conn: sqlite3.Connection,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist a SPINDLE_ROLLBACK receipt inside the caller's BEGIN IMMEDIATE transaction."""
        return self._ledger.append_in_tx(
            conn=conn,
            event_type=ReceiptEventType.SPINDLE_ROLLBACK,
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            payload=payload,
        )

    def record_event_in_tx(
        self,
        conn: sqlite3.Connection,
        event_type: ReceiptEventType,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist an arbitrary chained receipt inside the caller's transaction."""
        return self._ledger.append_in_tx(
            conn=conn,
            event_type=event_type,
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            payload=payload,
        )

    def record_machine_lock_in_tx(
        self,
        conn: sqlite3.Connection,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist a MACHINE_LOCK receipt for a durable cross-generation lock."""
        return self.record_event_in_tx(
            conn, ReceiptEventType.MACHINE_LOCK, epoch_id, revision, config_hash, payload
        )

    def record_machine_acceptance_in_tx(
        self,
        conn: sqlite3.Connection,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist a MACHINE_ACCEPTANCE receipt for a maintenance inspection verdict."""
        return self.record_event_in_tx(
            conn, ReceiptEventType.MACHINE_ACCEPTANCE, epoch_id, revision, config_hash, payload
        )

    def record_machine_resume_in_tx(
        self,
        conn: sqlite3.Connection,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist a MACHINE_RESUMED receipt closing holds after a PASS acceptance."""
        return self.record_event_in_tx(
            conn, ReceiptEventType.MACHINE_RESUMED, epoch_id, revision, config_hash, payload
        )

    def record_compaction_receipt(
        self,
        payload: dict[str, Any],
    ) -> IndexReceiptRecord:
        """Persist a standalone tombstone compaction receipt."""
        return self._ledger.append_standalone(
            event_type=ReceiptEventType.TOMBSTONE_COMPACTION,
            epoch_id=self._active_epoch_id,
            revision=self._active_revision,
            config_hash=self._active_config_hash,
            payload=payload,
        )

    def list_receipts(
        self,
        event_type: ReceiptEventType | None = None,
        epoch_id: str | None = None,
        limit: int = 100,
    ) -> list[IndexReceiptRecord]:
        """List persisted receipts from the SQLite WAL ledger."""
        return self._ledger.list_receipts(event_type=event_type, epoch_id=epoch_id, limit=limit)

    def verify_receipt_chain(self) -> ReceiptChainVerification:
        """Validate SHA-256 chain integrity across all persisted receipts."""
        return self._ledger.verify_chain()

    def export_receipt_snapshot(self, output_path: str | Path) -> ReceiptExportResult:
        """Atomically export current active epoch state and full receipt chain as JSON."""
        return self._ledger.export_atomic(
            output_path=output_path,
            active_epoch_id=self._active_epoch_id,
            active_revision=self._active_revision,
            active_config_hash=self._active_config_hash,
        )
