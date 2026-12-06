"""SQLite WAL BEGIN IMMEDIATE epoch ledger and deterministic config_hash builder."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Sequence

from cnc_spindle_index.core.cnc_sqlite_wal import (
    CncWalStore,
    canonical_sha256,
    utc_now_iso,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord, WorkcenterProfile
from cnc_spindle_index.shop_epoch_commit.contracts import (
    EpochNotFoundError,
    EpochSnapshotRecord,
    RevisionConflictError,
)
from cnc_spindle_index.shop_index_receipt.service import ShopIndexReceiptService


def compute_epoch_config_hash(
    slots: Sequence[NormalizedSlotRecord],
    policy_version: str,
    quarantined_machines: Sequence[str] = (),
) -> str:
    """Compute canonical SHA-256 config_hash binding active slots, policies, and quarantines."""
    canonical_slots = [s.to_dict() for s in sorted(slots, key=lambda x: x.slot_id)]
    return canonical_sha256(
        {
            "policy_version": policy_version,
            "quarantined_machines": sorted(set(quarantined_machines)),
            "slots": canonical_slots,
        }
    )


class EpochWalLedger:
    """Manages optimistic-lock epoch commits and historical snapshot lookups in SQLite WAL."""

    def __init__(self, wal_store: CncWalStore) -> None:
        self.wal_store = wal_store

    def load_active_snapshot(self) -> EpochSnapshotRecord:
        """Read current active epoch snapshot from SQLite WAL."""
        meta = self.wal_store.read_meta()
        return self.load_snapshot_by_epoch(str(meta["active_epoch_id"]))

    def load_snapshot_by_epoch(self, epoch_id: str) -> EpochSnapshotRecord:
        """Load a specific epoch snapshot by epoch_id."""
        with self.wal_store.connect() as conn:
            row = conn.execute(
                """
                SELECT epoch_id, revision, config_hash, parent_epoch_id, status, snapshot_json, created_at
                FROM cnc_epoch_snapshots
                WHERE epoch_id = ?
                """,
                (epoch_id,),
            ).fetchone()
        if row is None:
            raise EpochNotFoundError(f"epoch snapshot '{epoch_id}' not found")
        snap = json.loads(str(row["snapshot_json"]))
        return EpochSnapshotRecord(
            epoch_id=str(row["epoch_id"]),
            revision=int(row["revision"]),
            config_hash=str(row["config_hash"]),
            parent_epoch_id=str(row["parent_epoch_id"]) if row["parent_epoch_id"] else None,
            status=str(row["status"]),
            slots=list(snap.get("slots", [])),
            workcenters=list(snap.get("workcenters", [])),
            quarantined_machines=tuple(snap.get("quarantined_machines", ())),
            created_at=str(row["created_at"]),
        )

    def list_epochs(self) -> list[dict[str, Any]]:
        """List epoch history ordered by ascending revision."""
        with self.wal_store.connect() as conn:
            rows = conn.execute(
                """
                SELECT epoch_id, revision, config_hash, parent_epoch_id, status, created_at
                FROM cnc_epoch_snapshots
                ORDER BY revision ASC
                """
            ).fetchall()
        return [dict(r) for r in rows]

    def find_latest_healthy_epoch(self, exclude_machine_id: str | None = None) -> EpochSnapshotRecord | None:
        """Locate the most recent prior COMMITTED epoch (excluding GENESIS unless no committed epoch exists)."""
        with self.wal_store.connect() as conn:
            rows = conn.execute(
                """
                SELECT epoch_id, status
                FROM cnc_epoch_snapshots
                WHERE status IN ('COMMITTED', 'GENESIS')
                ORDER BY revision DESC
                """
            ).fetchall()
        meta = self.wal_store.read_meta()
        current_id = str(meta["active_epoch_id"])
        committed_prior: list[EpochSnapshotRecord] = []
        genesis_snap: EpochSnapshotRecord | None = None
        for row in rows:
            eid = str(row["epoch_id"])
            if eid == current_id:
                continue
            snap = self.load_snapshot_by_epoch(eid)
            if str(row["status"]) == "GENESIS":
                genesis_snap = snap
            else:
                committed_prior.append(snap)

        for snap in committed_prior:
            if exclude_machine_id and any(s.get("machine_id") == exclude_machine_id for s in snap.slots):
                continue
            return snap
        if committed_prior:
            return committed_prior[0]
        return genesis_snap

    def commit_epoch_optimistic(
        self,
        expected_revision: int,
        next_slots: Sequence[NormalizedSlotRecord],
        workcenters: Sequence[WorkcenterProfile],
        policy_version: str,
        receipt_service: ShopIndexReceiptService,
        quarantined_machines: Sequence[str] = (),
        status: str = "COMMITTED",
        receipt_payload_extra: dict[str, Any] | None = None,
        is_rollback: bool = False,
        quarantine_record: dict[str, Any] | None = None,
    ) -> tuple[str, int, str, str, str]:
        """Atomically advance shop revision under SQLite BEGIN IMMEDIATE optimistic lock."""
        now = utc_now_iso()
        config_hash = compute_epoch_config_hash(next_slots, policy_version, quarantined_machines)
        snapshot_doc = {
            "policy_version": policy_version,
            "quarantined_machines": sorted(set(quarantined_machines)),
            "slots": [s.to_dict() for s in sorted(next_slots, key=lambda x: x.slot_id)],
            "workcenters": [w.to_dict() for w in sorted(workcenters, key=lambda x: x.machine_id)],
        }
        snapshot_json = json.dumps(snapshot_doc, sort_keys=True, ensure_ascii=False)

        with self.wal_store.immediate_transaction() as conn:
            meta_row = conn.execute(
                "SELECT revision, active_epoch_id FROM cnc_epoch_meta WHERE id = 1"
            ).fetchone()
            if meta_row is None:
                raise RevisionConflictError(expected_revision, -1)
            actual_revision = int(meta_row["revision"])
            parent_epoch_id = str(meta_row["active_epoch_id"])
            if actual_revision != expected_revision:
                raise RevisionConflictError(expected_revision, actual_revision)

            new_revision = actual_revision + 1
            new_epoch_id = f"EPOCH-{new_revision:04d}"

            conn.execute(
                """
                INSERT INTO cnc_epoch_snapshots
                (epoch_id, revision, config_hash, parent_epoch_id, status, snapshot_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (new_epoch_id, new_revision, config_hash, parent_epoch_id, status, snapshot_json, now),
            )
            conn.execute(
                """
                UPDATE cnc_epoch_meta
                SET revision = ?, active_epoch_id = ?, active_config_hash = ?, updated_at = ?
                WHERE id = 1
                """,
                (new_revision, new_epoch_id, config_hash, now),
            )

            if quarantine_record is not None:
                conn.execute(
                    """
                    INSERT INTO cnc_quarantined_spindles
                    (ticket_id, machine_id, fault_code, severity, target_epoch_id, quarantined_at, active)
                    VALUES (?, ?, ?, ?, ?, ?, 1)
                    """,
                    (
                        quarantine_record["ticket_id"],
                        quarantine_record["machine_id"],
                        quarantine_record["fault_code"],
                        quarantine_record["severity"],
                        quarantine_record["target_epoch_id"],
                        now,
                    ),
                )

            payload = {
                "parent_epoch_id": parent_epoch_id,
                "active_slot_count": len(next_slots),
                "quarantined_machines": sorted(set(quarantined_machines)),
            }
            if receipt_payload_extra:
                payload.update(receipt_payload_extra)

            if is_rollback:
                rcpt = receipt_service.record_spindle_rollback_in_tx(
                    conn=conn,
                    epoch_id=new_epoch_id,
                    revision=new_revision,
                    config_hash=config_hash,
                    payload=payload,
                )
            else:
                rcpt = receipt_service.record_epoch_commit_in_tx(
                    conn=conn,
                    epoch_id=new_epoch_id,
                    revision=new_revision,
                    config_hash=config_hash,
                    payload=payload,
                )

        return new_epoch_id, new_revision, parent_epoch_id, config_hash, rcpt.receipt_id
