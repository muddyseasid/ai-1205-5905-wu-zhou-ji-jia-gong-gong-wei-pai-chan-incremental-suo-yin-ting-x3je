"""SQLite WAL ledger connection manager, optimistic lock primitives, and atomic JSON writers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class WalLockError(RuntimeError):
    """Raised when SQLite WAL immediate transaction fails or revision mismatches."""


def utc_now_iso() -> str:
    """Return current UTC timestamp in compact ISO-8601 format."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def canonical_sha256(payload: Any) -> str:
    """Compute deterministic SHA-256 hex digest over JSON-serializable payloads."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Persist JSON atomically via same-directory temp file, fsync, and os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS cnc_epoch_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    revision INTEGER NOT NULL,
    active_epoch_id TEXT NOT NULL,
    active_config_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cnc_epoch_snapshots (
    epoch_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL UNIQUE,
    config_hash TEXT NOT NULL,
    parent_epoch_id TEXT,
    status TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cnc_quarantined_spindles (
    ticket_id TEXT PRIMARY KEY,
    machine_id TEXT NOT NULL,
    fault_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    target_epoch_id TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    resumed_at TEXT,
    resume_acceptance_id TEXT
);

CREATE TABLE IF NOT EXISTS cnc_machine_locks (
    lock_id TEXT PRIMARY KEY,
    machine_id TEXT NOT NULL,
    lock_kind TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    source_ref TEXT,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    created_at TEXT NOT NULL,
    epoch_id TEXT,
    revision INTEGER NOT NULL DEFAULT 0,
    released_at TEXT,
    release_acceptance_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_cnc_machine_locks_machine
    ON cnc_machine_locks(machine_id, status);

CREATE TABLE IF NOT EXISTS cnc_machine_acceptances (
    acceptance_id TEXT PRIMARY KEY,
    machine_id TEXT NOT NULL,
    ticket_id TEXT,
    result TEXT NOT NULL,
    inspector TEXT NOT NULL DEFAULT '',
    checklist_json TEXT NOT NULL DEFAULT '{}',
    note TEXT NOT NULL DEFAULT '',
    accepted_at TEXT NOT NULL,
    epoch_id TEXT,
    revision INTEGER NOT NULL DEFAULT 0,
    receipt_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_cnc_machine_acceptances_machine
    ON cnc_machine_acceptances(machine_id, accepted_at);

CREATE TABLE IF NOT EXISTS cnc_staged_schedules (
    staging_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    start_min INTEGER NOT NULL,
    end_min INTEGER NOT NULL,
    slot_json TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    active_holds_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'STAGED',
    destination TEXT NOT NULL DEFAULT 'STAGING_QUEUE',
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    receipt_id TEXT,
    promoted_slot_id TEXT,
    conflict_with_slot_id TEXT,
    conflict_window_json TEXT,
    resolution_note TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_cnc_staged_schedules_machine_status
    ON cnc_staged_schedules(machine_id, status);

CREATE TABLE IF NOT EXISTS cnc_receipts (
    receipt_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    config_hash TEXT NOT NULL,
    prev_receipt_hash TEXT NOT NULL,
    receipt_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class CncWalStore:
    """Thread-safe SQLite WAL store for five-axis CNC epoch and receipt state."""

    def __init__(self, db_path: str | Path, busy_timeout_ms: int = 5000) -> None:
        self.db_path = Path(db_path)
        self.busy_timeout_ms = int(busy_timeout_ms)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL concurrency."""
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=max(1.0, self.busy_timeout_ms / 1000.0),
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms};")
        return conn

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)
            # Idempotent migrations for databases created by earlier snapshots.
            self._ensure_column(conn, "cnc_quarantined_spindles", "resumed_at", "TEXT")
            self._ensure_column(conn, "cnc_quarantined_spindles", "resume_acceptance_id", "TEXT")
            row = conn.execute("SELECT id FROM cnc_epoch_meta WHERE id = 1").fetchone()
            if row is None:
                genesis_hash = canonical_sha256({"epoch_id": "EPOCH-0000", "revision": 0, "slots": []})
                now = utc_now_iso()
                conn.execute(
                    """
                    INSERT INTO cnc_epoch_meta (id, revision, active_epoch_id, active_config_hash, updated_at)
                    VALUES (1, 0, 'EPOCH-0000', ?, ?)
                    """,
                    (genesis_hash, now),
                )
                conn.execute(
                    """
                    INSERT INTO cnc_epoch_snapshots
                    (epoch_id, revision, config_hash, parent_epoch_id, status, snapshot_json, created_at)
                    VALUES ('EPOCH-0000', 0, ?, NULL, 'GENESIS', ?, ?)
                    """,
                    (
                        genesis_hash,
                        json.dumps({"slots": [], "workcenters": [], "tombstones": []}, ensure_ascii=False),
                        now,
                    ),
                )

    @staticmethod
    def _ensure_column(conn: sqlite3.Connection, table: str, column: str, declaration: str) -> None:
        """Add a column when an older database schema is missing it (idempotent migration)."""
        existing = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")

    @contextmanager
    def immediate_transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire SQLite BEGIN IMMEDIATE write lock and ensure atomic commit/rollback."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def read_meta(self) -> dict[str, Any]:
        """Read current active epoch metadata row."""
        with self.connect() as conn:
            row = conn.execute(
                "SELECT revision, active_epoch_id, active_config_hash, updated_at FROM cnc_epoch_meta WHERE id = 1"
            ).fetchone()
            if row is None:
                raise WalLockError("cnc_epoch_meta singleton row missing")
            return dict(row)

    def list_quarantined_machines(self) -> set[str]:
        """Return machine IDs under any active persistent unavailability hold.

        The set unifies the spindle quarantine order ledger
        (``cnc_quarantined_spindles``) with the cross-generation machine lock
        registry (``cnc_machine_locks``). Scheduling admission and retrieval
        share this single durable availability view, so stream locks survive
        batch boundaries, interruption recovery, and process restart.
        """
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT machine_id FROM cnc_quarantined_spindles WHERE active = 1
                UNION
                SELECT DISTINCT machine_id FROM cnc_machine_locks WHERE status = 'ACTIVE'
                """
            ).fetchall()
            return {str(r[0]) for r in rows}

    def journal_mode(self) -> str:
        """Inspect active SQLite journal_mode pragma."""
        with self.connect() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""
