"""Spindle fault classification, quarantine ticket generation, and safe slot filtering."""

from __future__ import annotations

import uuid
from typing import Iterable, Sequence

from cnc_spindle_index.core.cnc_sqlite_wal import utc_now_iso
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord
from cnc_spindle_index.spindle_fault_rollback.contracts import (
    SpindleFaultAlarm,
    SpindleQuarantineTicket,
    SpindleRollbackError,
)


DEFAULT_FAULT_SEVERITY: dict[str, str] = {
    "SPINDLE_VIBRATION_ISO10816": "CRITICAL",
    "TOOL_MAGAZINE_JAM": "HIGH",
    "THERMAL_DRIFT_EXCEEDED": "HIGH",
    "AXIS_SERVO_FOLLOWING_ERR": "CRITICAL",
}


def classify_fault_severity(
    alarm: SpindleFaultAlarm,
    severity_map: dict[str, str] | None = None,
) -> str:
    """Validate incoming fault alarm code and resolve severity tier."""
    if not alarm.machine_id.strip():
        raise SpindleRollbackError("MISSING_MACHINE_ID", "machine_id is required for spindle rollback")
    code = alarm.fault_code.strip().upper()
    active_map = dict(DEFAULT_FAULT_SEVERITY)
    if severity_map:
        active_map.update({k.upper(): v for k, v in severity_map.items()})
    if code not in active_map:
        raise SpindleRollbackError("UNKNOWN_FAULT_CODE", f"unsupported spindle fault_code '{alarm.fault_code}'")
    return active_map[code]


def build_quarantine_ticket(
    alarm: SpindleFaultAlarm,
    severity: str,
    target_epoch_id: str,
) -> SpindleQuarantineTicket:
    """Create a structured spindle isolation ticket."""
    return SpindleQuarantineTicket(
        ticket_id=f"QRT-{uuid.uuid4().hex[:10].upper()}",
        machine_id=alarm.machine_id.strip(),
        fault_code=alarm.fault_code.strip().upper(),
        severity=severity,
        target_epoch_id=target_epoch_id,
        quarantined_at=utc_now_iso(),
    )


def isolate_faulted_machine_slots(
    candidate_slots: Iterable[NormalizedSlotRecord],
    quarantined_machines: Sequence[str] | set[str],
) -> tuple[list[NormalizedSlotRecord], tuple[str, ...]]:
    """Strip slots belonging to quarantined workcenters from a restored epoch snapshot."""
    qset = set(quarantined_machines)
    surviving: list[NormalizedSlotRecord] = []
    evicted: list[str] = []
    for slot in sorted(candidate_slots, key=lambda s: s.slot_id):
        if slot.machine_id in qset:
            evicted.append(slot.slot_id)
        else:
            surviving.append(slot)
    return surviving, tuple(evicted)
