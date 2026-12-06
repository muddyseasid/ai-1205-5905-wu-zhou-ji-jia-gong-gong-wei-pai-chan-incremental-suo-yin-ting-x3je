"""SQLite WAL receipt storage, SHA-256 chain verification, and atomic JSON export."""

from __future__ import annotations

import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from cnc_spindle_index.core.cnc_sqlite_wal import (
    CncWalStore,
    atomic_write_json,
    canonical_sha256,
    utc_now_iso,
)
from cnc_spindle_index.shop_index_receipt.contracts import (
    IndexReceiptRecord,
    ReceiptChainVerification,
    ReceiptEventType,
    ReceiptExportResult,
)

GENESIS_RECEIPT_HASH = "0" * 64


class ReceiptLedger:
    """Persists chained epoch/rollback receipts in SQLite WAL and exports atomic snapshots."""

    def __init__(self, wal_store: CncWalStore) -> None:
        self.wal_store = wal_store

    def _compute_receipt_hash(
        self,
        receipt_id: str,
        event_type: ReceiptEventType,
        epoch_id: str,
        revision: int,
        config_hash: str,
        prev_receipt_hash: str,
        payload: dict[str, Any],
        created_at: str,
    ) -> str:
        return canonical_sha256(
            {
                "receipt_id": receipt_id,
                "event_type": event_type.value,
                "epoch_id": epoch_id,
                "revision": revision,
                "config_hash": config_hash,
                "prev_receipt_hash": prev_receipt_hash,
                "payload": payload,
                "created_at": created_at,
            }
        )

    def append_in_tx(
        self,
        conn: sqlite3.Connection,
        event_type: ReceiptEventType,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
        receipt_id: str | None = None,
    ) -> IndexReceiptRecord:
        """Append a chained receipt inside an active BEGIN IMMEDIATE SQLite transaction."""
        last_row = conn.execute(
            "SELECT receipt_hash FROM cnc_receipts ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        prev_hash = str(last_row["receipt_hash"]) if last_row else GENESIS_RECEIPT_HASH
        rid = receipt_id or f"RCPT-{uuid.uuid4().hex[:12].upper()}"
        created_at = utc_now_iso()
        receipt_hash = self._compute_receipt_hash(
            receipt_id=rid,
            event_type=event_type,
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            prev_receipt_hash=prev_hash,
            payload=payload,
            created_at=created_at,
        )
        conn.execute(
            """
            INSERT INTO cnc_receipts
            (receipt_id, event_type, epoch_id, revision, config_hash, prev_receipt_hash, receipt_hash, payload_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rid,
                event_type.value,
                epoch_id,
                revision,
                config_hash,
                prev_hash,
                receipt_hash,
                json.dumps(payload, sort_keys=True, ensure_ascii=False),
                created_at,
            ),
        )
        return IndexReceiptRecord(
            receipt_id=rid,
            event_type=event_type,
            epoch_id=epoch_id,
            revision=revision,
            config_hash=config_hash,
            prev_receipt_hash=prev_hash,
            receipt_hash=receipt_hash,
            payload=payload,
            created_at=created_at,
        )

    def append_standalone(
        self,
        event_type: ReceiptEventType,
        epoch_id: str,
        revision: int,
        config_hash: str,
        payload: dict[str, Any],
        receipt_id: str | None = None,
    ) -> IndexReceiptRecord:
        """Append a chained receipt in its own BEGIN IMMEDIATE transaction."""
        with self.wal_store.immediate_transaction() as conn:
            return self.append_in_tx(
                conn=conn,
                event_type=event_type,
                epoch_id=epoch_id,
                revision=revision,
                config_hash=config_hash,
                payload=payload,
                receipt_id=receipt_id,
            )

    def list_receipts(
        self,
        event_type: ReceiptEventType | None = None,
        epoch_id: str | None = None,
        limit: int = 100,
    ) -> list[IndexReceiptRecord]:
        """Query persisted receipts in chronological order."""
        clauses: list[str] = []
        params: list[Any] = []
        if event_type is not None:
            clauses.append("event_type = ?")
            params.append(event_type.value)
        if epoch_id is not None:
            clauses.append("epoch_id = ?")
            params.append(epoch_id)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            f"SELECT receipt_id, event_type, epoch_id, revision, config_hash, "
            f"prev_receipt_hash, receipt_hash, payload_json, created_at "
            f"FROM cnc_receipts {where_sql} ORDER BY rowid ASC LIMIT ?"
        )
        params.append(max(1, int(limit)))
        with self.wal_store.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        records: list[IndexReceiptRecord] = []
        for row in rows:
            records.append(
                IndexReceiptRecord(
                    receipt_id=str(row["receipt_id"]),
                    event_type=ReceiptEventType(str(row["event_type"])),
                    epoch_id=str(row["epoch_id"]),
                    revision=int(row["revision"]),
                    config_hash=str(row["config_hash"]),
                    prev_receipt_hash=str(row["prev_receipt_hash"]),
                    receipt_hash=str(row["receipt_hash"]),
                    payload=json.loads(str(row["payload_json"])),
                    created_at=str(row["created_at"]),
                )
            )
        return records

    def verify_chain(self) -> ReceiptChainVerification:
        """Verify SHA-256 link integrity across all persisted receipts."""
        records = self.list_receipts(limit=10000)
        expected_prev = GENESIS_RECEIPT_HASH
        for rec in records:
            if rec.prev_receipt_hash != expected_prev:
                return ReceiptChainVerification(
                    valid=False,
                    checked_count=records.index(rec) + 1,
                    broken_receipt_id=rec.receipt_id,
                    head_hash=expected_prev,
                )
            recomputed = self._compute_receipt_hash(
                receipt_id=rec.receipt_id,
                event_type=rec.event_type,
                epoch_id=rec.epoch_id,
                revision=rec.revision,
                config_hash=rec.config_hash,
                prev_receipt_hash=rec.prev_receipt_hash,
                payload=rec.payload,
                created_at=rec.created_at,
            )
            if rec.receipt_hash != recomputed:
                return ReceiptChainVerification(
                    valid=False,
                    checked_count=records.index(rec) + 1,
                    broken_receipt_id=rec.receipt_id,
                    head_hash=expected_prev,
                )
            expected_prev = rec.receipt_hash
        return ReceiptChainVerification(
            valid=True,
            checked_count=len(records),
            broken_receipt_id=None,
            head_hash=expected_prev,
        )

    def export_atomic(
        self,
        output_path: str | Path,
        active_epoch_id: str,
        active_revision: int,
        active_config_hash: str,
    ) -> ReceiptExportResult:
        """Export active epoch state and full receipt chain atomically as JSON."""
        receipts = self.list_receipts(limit=10000)
        verification = self.verify_chain()
        payload = {
            "exported_at": utc_now_iso(),
            "active_epoch_id": active_epoch_id,
            "active_revision": active_revision,
            "active_config_hash": active_config_hash,
            "chain_verification": verification.to_dict(),
            "receipts": [r.to_dict() for r in receipts],
        }
        written = atomic_write_json(output_path, payload)
        return ReceiptExportResult(
            output_path=str(written),
            active_epoch_id=active_epoch_id,
            active_config_hash=active_config_hash,
            receipt_count=len(receipts),
            chain_valid=verification.valid,
        )
