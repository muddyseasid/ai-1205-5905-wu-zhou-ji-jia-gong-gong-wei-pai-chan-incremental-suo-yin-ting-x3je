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
from cnc_spindle_index.machine_availability.availability_store import MachineAvailabilityLedger
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord, WorkcenterProfile
from cnc_spindle_index.shop_epoch_commit.contracts import (
    EpochNotFoundError,
    EpochSnapshotRecord,
    RevisionConflictError,
)
from cnc_spindle_index.shop_index_receipt.contracts import ReceiptEventType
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
        self.availability = MachineAvailabilityLedger(wal_store)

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
                WHERE status IN ('COMMITTED', 'GENESIS', 'RESUMED')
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
        machine_locks: Sequence[dict[str, Any]] | None = None,
        staged_schedules: Sequence[dict[str, Any]] | None = None,
        receipt_event_type: ReceiptEventType | None = None,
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

            for lock_row in machine_locks or ():
                lock_doc = dict(lock_row)
                lock_doc.setdefault("created_at", now)
                lock_doc["epoch_id"] = new_epoch_id
                lock_doc["revision"] = new_revision
                self.availability.insert_lock_in_tx(conn, lock_doc)

            staged_ids: list[str] = []
            for staged_row in staged_schedules or ():
                staged_doc = dict(staged_row)
                staged_doc.setdefault("created_at", now)
                self.availability.insert_staged_in_tx(conn, staged_doc)
                staged_ids.append(str(staged_doc["staging_id"]))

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
            elif receipt_event_type is not None:
                rcpt = receipt_service.record_event_in_tx(
                    conn=conn,
                    event_type=receipt_event_type,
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

            self.availability.bind_staged_receipt_in_tx(conn, staged_ids, rcpt.receipt_id)

        return new_epoch_id, new_revision, parent_epoch_id, config_hash, rcpt.receipt_id

    def commit_resume_optimistic(
        self,
        expected_revision: int,
        machine_id: str,
        acceptance: dict[str, Any],
        resolutions: Sequence[dict[str, Any]],
        committed_slots: Sequence[NormalizedSlotRecord],
        workcenters: Sequence[WorkcenterProfile],
        policy_version: str,
        receipt_service: ShopIndexReceiptService,
    ) -> tuple[str, int, str, str, str, dict[str, Any]]:
        """Atomically record a PASS acceptance, close holds, reconcile staging, and advance epoch.

        One BEGIN IMMEDIATE transaction covers: optimistic revision check, acceptance
        record, quarantine-ticket deactivation, lock release, staged-schedule
        promotion/conflict resolution, new epoch snapshot, and the chained
        MACHINE_RESUMED receipt. Returns epoch coordinates plus transition details.
        """
        now = utc_now_iso()
        acceptance_id = str(acceptance["acceptance_id"])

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

            released_ticket_ids = self.availability.deactivate_tickets_in_tx(
                conn=conn,
                machine_id=machine_id,
                acceptance_id=acceptance_id,
                resumed_at=now,
                ticket_id=acceptance.get("ticket_id"),
            )
            released_lock_ids = self.availability.release_locks_in_tx(
                conn=conn,
                machine_id=machine_id,
                acceptance_id=acceptance_id,
                released_at=now,
            )

            for resolution in resolutions:
                self.availability.apply_staged_resolution_in_tx(conn, resolution, now)

            remaining = self.availability.remaining_unavailable_machines_in_tx(conn)
            config_hash = compute_epoch_config_hash(committed_slots, policy_version, remaining)
            snapshot_doc = {
                "policy_version": policy_version,
                "quarantined_machines": remaining,
                "resume_acceptance_id": acceptance_id,
                "slots": [s.to_dict() for s in sorted(committed_slots, key=lambda x: x.slot_id)],
                "workcenters": [w.to_dict() for w in sorted(workcenters, key=lambda x: x.machine_id)],
            }
            snapshot_json = json.dumps(snapshot_doc, sort_keys=True, ensure_ascii=False)

            conn.execute(
                """
                INSERT INTO cnc_epoch_snapshots
                (epoch_id, revision, config_hash, parent_epoch_id, status, snapshot_json, created_at)
                VALUES (?, ?, ?, ?, 'RESUMED', ?, ?)
                """,
                (new_epoch_id, new_revision, config_hash, parent_epoch_id, snapshot_json, now),
            )
            conn.execute(
                """
                UPDATE cnc_epoch_meta
                SET revision = ?, active_epoch_id = ?, active_config_hash = ?, updated_at = ?
                WHERE id = 1
                """,
                (new_revision, new_epoch_id, config_hash, now),
            )

            acceptance_doc = dict(acceptance)
            acceptance_doc.update(
                {
                    "result": "PASS",
                    "accepted_at": acceptance.get("accepted_at", now),
                    "epoch_id": new_epoch_id,
                    "revision": new_revision,
                }
            )
            self.availability.insert_acceptance_in_tx(conn, acceptance_doc)

            promoted_ids = [
                str(r["promoted_slot_id"])
                for r in resolutions
                if r.get("outcome") == "PROMOTED" and r.get("promoted_slot_id")
            ]
            conflict_ids = [str(r["staging_id"]) for r in resolutions if r.get("outcome") == "CONFLICT"]
            payload = {
                "parent_epoch_id": parent_epoch_id,
                "active_slot_count": len(committed_slots),
                "event": "MACHINE_RESUMED",
                "machine_id": machine_id,
                "acceptance_id": acceptance_id,
                "acceptance_result": "PASS",
                "ticket_id": acceptance.get("ticket_id"),
                "inspector": acceptance.get("inspector", ""),
                "released_ticket_ids": released_ticket_ids,
                "released_lock_ids": released_lock_ids,
                "reconciled_staged_schedules": list(resolutions),
                "promoted_slot_ids": promoted_ids,
                "conflicted_staging_ids": conflict_ids,
                "remaining_unavailable_machines": remaining,
            }
            rcpt = receipt_service.record_machine_resume_in_tx(
                conn=conn,
                epoch_id=new_epoch_id,
                revision=new_revision,
                config_hash=config_hash,
                payload=payload,
            )
            conn.execute(
                "UPDATE cnc_machine_acceptances SET receipt_id = ? WHERE acceptance_id = ?",
                (rcpt.receipt_id, acceptance_id),
            )
            self.availability.bind_staged_receipt_in_tx(
                conn, [str(r["staging_id"]) for r in resolutions], rcpt.receipt_id
            )

        tx_info = {
            "acceptance_id": acceptance_id,
            "released_ticket_ids": released_ticket_ids,
            "released_lock_ids": released_lock_ids,
            "remaining_unavailable_machines": remaining,
            "receipt_id": rcpt.receipt_id,
        }
        return new_epoch_id, new_revision, parent_epoch_id, config_hash, rcpt.receipt_id, tx_info
