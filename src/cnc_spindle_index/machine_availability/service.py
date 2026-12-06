"""Service facade for the persistent machine availability state shared by scheduling and retrieval."""

from __future__ import annotations

from typing import Any

from cnc_spindle_index.core.cnc_sqlite_wal import CncWalStore
from cnc_spindle_index.machine_availability.availability_store import MachineAvailabilityLedger


class MachineAvailabilityService:
    """Owns the durable unavailable-machine set and exposes it to commit admission and search.

    The cache is only a read-through mirror of the SQLite WAL state; every
    transition commits in the same transaction as the epoch and calls
    :meth:`refresh`, so a new engine/process reconstructs the identical set.
    """

    def __init__(self, wal_store: CncWalStore) -> None:
        self._wal_store = wal_store
        self._ledger = MachineAvailabilityLedger(wal_store)
        self._unavailable_cache: frozenset[str] | None = None

    @property
    def ledger(self) -> MachineAvailabilityLedger:
        return self._ledger

    def refresh(self) -> frozenset[str]:
        """Reload the active unavailable-machine set from durable storage."""
        self._unavailable_cache = frozenset(self._wal_store.list_quarantined_machines())
        return self._unavailable_cache

    def unavailable_machines(self) -> frozenset[str]:
        """Return the shared persistent availability gate as an immutable set."""
        if self._unavailable_cache is None:
            return self.refresh()
        return self._unavailable_cache

    def is_unavailable(self, machine_id: str) -> bool:
        """Return True when the machine has an active lock or quarantine order."""
        return str(machine_id) in self.unavailable_machines()

    def list_locks(self, machine_id: str | None = None, active_only: bool = False) -> list[dict[str, Any]]:
        return self._ledger.list_locks(machine_id=machine_id, active_only=active_only)

    def list_acceptances(self, machine_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        return self._ledger.list_acceptances(machine_id=machine_id, limit=limit)

    def list_staged(
        self,
        machine_id: str | None = None,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        return self._ledger.list_staged(machine_id=machine_id, status=status, limit=limit)

    def summary(self, machine_id: str | None = None) -> dict[str, Any]:
        """Return the full persistent availability picture for API/health consumers."""
        unavailable = sorted(self.unavailable_machines())
        tickets = self._ledger.list_quarantine_tickets(machine_id=machine_id, active_only=True)
        locks = self._ledger.list_locks(machine_id=machine_id, active_only=True)
        staged = self._ledger.list_staged(machine_id=machine_id)
        acceptances = self._ledger.list_acceptances(machine_id=machine_id, limit=50)

        machines: list[dict[str, Any]] = []
        scoped = [machine_id] if machine_id else unavailable
        for mid in sorted(set(scoped) | {t["machine_id"] for t in tickets} | {l["machine_id"] for l in locks}):
            machine_tickets = [t for t in tickets if t["machine_id"] == mid]
            machine_locks = [l for l in locks if l["machine_id"] == mid]
            machines.append(
                {
                    "machine_id": mid,
                    "available": mid not in unavailable,
                    "active_quarantine_tickets": [
                        {
                            "ticket_id": t["ticket_id"],
                            "fault_code": t["fault_code"],
                            "severity": t["severity"],
                            "quarantined_at": t["quarantined_at"],
                        }
                        for t in machine_tickets
                    ],
                    "active_locks": [
                        {
                            "lock_id": l["lock_id"],
                            "lock_kind": l["lock_kind"],
                            "reason_code": l["reason_code"],
                            "source_ref": l["source_ref"],
                            "created_at": l["created_at"],
                        }
                        for l in machine_locks
                    ],
                    "staged_schedule_count": sum(1 for s in staged if s["machine_id"] == mid and s["status"] == "STAGED"),
                }
            )

        return {
            "unavailable_machines": unavailable if machine_id is None or machine_id in unavailable else [],
            "machine_count": len(unavailable),
            "active_quarantine_count": len(tickets),
            "active_lock_count": len(locks),
            "staged_count": sum(1 for s in staged if s["status"] == "STAGED"),
            "staged_conflict_count": sum(1 for s in staged if s["status"] == "CONFLICT"),
            "machines": machines,
            "quarantine_tickets": tickets,
            "locks": locks,
            "acceptances": acceptances,
            "staged_schedules": [
                {
                    "staging_id": s["staging_id"],
                    "slot_id": s["slot_id"],
                    "machine_id": s["machine_id"],
                    "start_min": s["start_min"],
                    "end_min": s["end_min"],
                    "status": s["status"],
                    "destination": s["destination"],
                    "receipt_id": s["receipt_id"],
                    "conflict_with_slot_id": s["conflict_with_slot_id"],
                }
                for s in staged
            ],
        }
