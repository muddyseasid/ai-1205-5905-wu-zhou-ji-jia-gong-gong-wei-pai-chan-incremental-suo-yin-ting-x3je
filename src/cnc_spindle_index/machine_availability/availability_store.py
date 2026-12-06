"""SQLite WAL storage for durable machine locks, acceptance records, and staged schedules.

All state transitions meant to participate in an epoch commit accept an open
``BEGIN IMMEDIATE`` connection (``*_in_tx`` helpers); read helpers open short
read connections through :class:`CncWalStore`.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Sequence

from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore


class MachineAvailabilityLedger:
    """CRUD and transaction helpers for the shared persistent availability state."""

    def __init__(self, wal_store: CncWalStore) -> None:
        self.wal_store = wal_store

    # ------------------------------------------------------------------ reads

    def active_unavailable_machines(self) -> set[str]:
        """Return the durable union of active quarantine tickets and active locks."""
        return self.wal_store.list_quarantined_machines()

    def get_quarantine_ticket(self, ticket_id: str) -> dict[str, Any] | None:
        """Read one quarantine order by ticket id."""
        with self.wal_store.connect() as conn:
            row = conn.execute(
                """
                SELECT ticket_id, machine_id, fault_code, severity, target_epoch_id,
                       quarantined_at, active, resumed_at, resume_acceptance_id
                FROM cnc_quarantined_spindles WHERE ticket_id = ?
                """,
                (ticket_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_quarantine_tickets(
        self,
        machine_id: str | None = None,
        active_only: bool = True,
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT ticket_id, machine_id, fault_code, severity, target_epoch_id, "
            "quarantined_at, active, resumed_at, resume_acceptance_id "
            "FROM cnc_quarantined_spindles"
        )
        clauses: list[str] = []
        params: list[Any] = []
        if active_only:
            clauses.append("active = 1")
        if machine_id:
            clauses.append("machine_id = ?")
            params.append(machine_id)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY rowid ASC"
        with self.wal_store.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    def list_locks(
        self,
        machine_id: str | None = None,
        active_only: bool = False,
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT lock_id, machine_id, lock_kind, reason_code, source_ref, status, "
            "created_at, epoch_id, revision, released_at, release_acceptance_id "
            "FROM cnc_machine_locks"
        )
        clauses: list[str] = []
        params: list[Any] = []
        if active_only:
            clauses.append("status = 'ACTIVE'")
        if machine_id:
            clauses.append("machine_id = ?")
            params.append(machine_id)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY rowid ASC"
        with self.wal_store.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [dict(r) for r in rows]

    def list_acceptances(self, machine_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        sql = (
            "SELECT acceptance_id, machine_id, ticket_id, result, inspector, checklist_json, "
            "note, accepted_at, epoch_id, revision, receipt_id "
            "FROM cnc_machine_acceptances"
        )
        params: list[Any] = []
        if machine_id:
            sql += " WHERE machine_id = ?"
            params.append(machine_id)
        sql += " ORDER BY rowid ASC LIMIT ?"
        params.append(max(1, int(limit)))
        with self.wal_store.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        records: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["checklist"] = json.loads(str(item.pop("checklist_json", "{}")) or "{}")
            item["active"] = None
            records.append(item)
        return records

    def list_staged(
        self,
        machine_id: str | None = None,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT staging_id, event_id, slot_id, machine_id, start_min, end_min, slot_json, "
            "reason_code, active_holds_json, status, destination, created_at, resolved_at, "
            "receipt_id, promoted_slot_id, conflict_with_slot_id, conflict_window_json, "
            "resolution_note FROM cnc_staged_schedules"
        )
        clauses: list[str] = []
        params: list[Any] = []
        if machine_id:
            clauses.append("machine_id = ?")
            params.append(machine_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY rowid ASC LIMIT ?"
        params.append(max(1, int(limit)))
        with self.wal_store.connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [self._staged_row_to_dict(r) for r in rows]

    def list_staged_pending_for_machine_in_tx(
        self,
        conn: sqlite3.Connection,
        machine_id: str,
    ) -> list[dict[str, Any]]:
        """Return STAGED rows for a machine in arrival order inside an open tx."""
        rows = conn.execute(
            """
            SELECT staging_id, event_id, slot_id, machine_id, start_min, end_min, slot_json,
                   reason_code, active_holds_json, status, destination, created_at, resolved_at,
                   receipt_id, promoted_slot_id, conflict_with_slot_id, conflict_window_json,
                   resolution_note
            FROM cnc_staged_schedules
            WHERE machine_id = ? AND status = 'STAGED'
            ORDER BY rowid ASC
            """,
            (machine_id,),
        ).fetchall()
        return [self._staged_row_to_dict(r) for r in rows]

    def active_holds_for_machine(self, machine_id: str) -> list[dict[str, Any]]:
        """Return the active quarantine orders and locks attached to one machine."""
        holds: list[dict[str, Any]] = []
        with self.wal_store.connect() as conn:
            ticket_rows = conn.execute(
                """
                SELECT ticket_id AS ref, fault_code AS reason_code, severity, quarantined_at
                FROM cnc_quarantined_spindles
                WHERE machine_id = ? AND active = 1
                ORDER BY rowid ASC
                """,
                (machine_id,),
            ).fetchall()
            lock_rows = conn.execute(
                """
                SELECT lock_id AS ref, reason_code, lock_kind, created_at
                FROM cnc_machine_locks
                WHERE machine_id = ? AND status = 'ACTIVE'
                ORDER BY rowid ASC
                """,
                (machine_id,),
            ).fetchall()
        for row in ticket_rows:
            holds.append(
                {
                    "kind": "QUARANTINE",
                    "ref": str(row["ref"]),
                    "reason_code": str(row["reason_code"]),
                    "severity": str(row["severity"]),
                    "since": str(row["quarantined_at"]),
                }
            )
        for row in lock_rows:
            holds.append(
                {
                    "kind": str(row["lock_kind"]),
                    "ref": str(row["ref"]),
                    "reason_code": str(row["reason_code"]),
                    "since": str(row["created_at"]),
                }
            )
        return holds

    @staticmethod
    def _staged_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        item = dict(row)
        item["slot"] = json.loads(str(item.pop("slot_json", "{}")) or "{}")
        item["active_holds"] = json.loads(str(item.pop("active_holds_json", "[]")) or "[]")
        conflict_window = item.pop("conflict_window_json", None)
        item["conflict_window"] = json.loads(conflict_window) if conflict_window else None
        return item

    # ------------------------------------------------------------- tx writes

    def insert_lock_in_tx(self, conn: sqlite3.Connection, row: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO cnc_machine_locks
            (lock_id, machine_id, lock_kind, reason_code, source_ref, status, created_at,
             epoch_id, revision, released_at, release_acceptance_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["lock_id"],
                row["machine_id"],
                row.get("lock_kind", "STREAM_LOCK"),
                row.get("reason_code", "LOCK_SPINDLE"),
                row.get("source_ref"),
                row.get("status", "ACTIVE"),
                row["created_at"],
                row.get("epoch_id"),
                int(row.get("revision", 0)),
                row.get("released_at"),
                row.get("release_acceptance_id"),
            ),
        )

    def insert_acceptance_in_tx(self, conn: sqlite3.Connection, row: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO cnc_machine_acceptances
            (acceptance_id, machine_id, ticket_id, result, inspector, checklist_json, note,
             accepted_at, epoch_id, revision, receipt_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["acceptance_id"],
                row["machine_id"],
                row.get("ticket_id"),
                row["result"],
                row.get("inspector", ""),
                json.dumps(row.get("checklist", {}), sort_keys=True, ensure_ascii=False),
                row.get("note", ""),
                row["accepted_at"],
                row.get("epoch_id"),
                int(row.get("revision", 0)),
                row.get("receipt_id"),
            ),
        )

    def insert_staged_in_tx(self, conn: sqlite3.Connection, row: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO cnc_staged_schedules
            (staging_id, event_id, slot_id, machine_id, start_min, end_min, slot_json,
             reason_code, active_holds_json, status, destination, created_at, resolved_at,
             receipt_id, promoted_slot_id, conflict_with_slot_id, conflict_window_json,
             resolution_note)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                row["staging_id"],
                row["event_id"],
                row["slot_id"],
                row["machine_id"],
                int(row["start_min"]),
                int(row["end_min"]),
                json.dumps(row["slot"], sort_keys=True, ensure_ascii=False),
                row.get("reason_code", "MACHINE_UNAVAILABLE"),
                json.dumps(row.get("active_holds", []), sort_keys=True, ensure_ascii=False),
                row.get("status", "STAGED"),
                row.get("destination", "STAGING_QUEUE"),
                row["created_at"],
                row.get("resolved_at"),
                row.get("receipt_id"),
                row.get("promoted_slot_id"),
                row.get("conflict_with_slot_id"),
                json.dumps(row["conflict_window"], sort_keys=True) if row.get("conflict_window") else None,
                row.get("resolution_note", ""),
            ),
        )

    def select_active_lock_ids_in_tx(self, conn: sqlite3.Connection, machine_id: str) -> list[str]:
        rows = conn.execute(
            "SELECT lock_id FROM cnc_machine_locks WHERE machine_id = ? AND status = 'ACTIVE' ORDER BY rowid ASC",
            (machine_id,),
        ).fetchall()
        return [str(r["lock_id"]) for r in rows]

    def release_locks_in_tx(
        self,
        conn: sqlite3.Connection,
        machine_id: str,
        acceptance_id: str,
        released_at: str,
    ) -> list[str]:
        lock_ids = self.select_active_lock_ids_in_tx(conn, machine_id)
        if lock_ids:
            conn.execute(
                """
                UPDATE cnc_machine_locks
                SET status = 'RELEASED', released_at = ?, release_acceptance_id = ?
                WHERE machine_id = ? AND status = 'ACTIVE'
                """,
                (released_at, acceptance_id, machine_id),
            )
        return lock_ids

    def select_active_ticket_ids_in_tx(
        self,
        conn: sqlite3.Connection,
        machine_id: str,
        ticket_id: str | None = None,
    ) -> list[str]:
        if ticket_id is not None:
            rows = conn.execute(
                "SELECT ticket_id FROM cnc_quarantined_spindles WHERE ticket_id = ? AND active = 1",
                (ticket_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT ticket_id FROM cnc_quarantined_spindles WHERE machine_id = ? AND active = 1 ORDER BY rowid ASC",
                (machine_id,),
            ).fetchall()
        return [str(r["ticket_id"]) for r in rows]

    def deactivate_tickets_in_tx(
        self,
        conn: sqlite3.Connection,
        machine_id: str,
        acceptance_id: str,
        resumed_at: str,
        ticket_id: str | None = None,
    ) -> list[str]:
        ticket_ids = self.select_active_ticket_ids_in_tx(conn, machine_id, ticket_id)
        if not ticket_ids:
            return []
        if ticket_id is not None:
            conn.execute(
                """
                UPDATE cnc_quarantined_spindles
                SET active = 0, resumed_at = ?, resume_acceptance_id = ?
                WHERE ticket_id = ? AND active = 1
                """,
                (resumed_at, acceptance_id, ticket_id),
            )
        else:
            conn.execute(
                """
                UPDATE cnc_quarantined_spindles
                SET active = 0, resumed_at = ?, resume_acceptance_id = ?
                WHERE machine_id = ? AND active = 1
                """,
                (resumed_at, acceptance_id, machine_id),
            )
        return ticket_ids

    def apply_staged_resolution_in_tx(self, conn: sqlite3.Connection, resolution: dict[str, Any], now: str) -> None:
        outcome = str(resolution.get("outcome", "CONFLICT"))
        conflict_window = resolution.get("conflict_window")
        conn.execute(
            """
            UPDATE cnc_staged_schedules
            SET status = ?, resolved_at = ?, promoted_slot_id = ?, conflict_with_slot_id = ?,
                conflict_window_json = ?, resolution_note = ?
            WHERE staging_id = ? AND status = 'STAGED'
            """,
            (
                outcome,
                now,
                resolution.get("promoted_slot_id"),
                resolution.get("conflict_with_slot_id"),
                json.dumps(conflict_window, sort_keys=True) if conflict_window else None,
                str(resolution.get("detail", "")),
                resolution["staging_id"],
            ),
        )

    def bind_staged_receipt_in_tx(
        self,
        conn: sqlite3.Connection,
        staging_ids: Sequence[str],
        receipt_id: str,
    ) -> None:
        if not staging_ids:
            return
        conn.executemany(
            "UPDATE cnc_staged_schedules SET receipt_id = ? WHERE staging_id = ?",
            [(receipt_id, sid) for sid in staging_ids],
        )

    def remaining_unavailable_machines_in_tx(self, conn: sqlite3.Connection) -> list[str]:
        rows = conn.execute(
            """
            SELECT DISTINCT machine_id FROM cnc_quarantined_spindles WHERE active = 1
            UNION
            SELECT DISTINCT machine_id FROM cnc_machine_locks WHERE status = 'ACTIVE'
            ORDER BY machine_id ASC
            """
        ).fetchall()
        return [str(r[0]) for r in rows]
