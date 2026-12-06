"""Public contracts for M1 five-axis CNC schedule delta stream ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class DeltaOp(str, Enum):
    """Supported incremental schedule stream operations."""

    UPSERT_SLOT = "UPSERT_SLOT"
    CANCEL_SLOT = "CANCEL_SLOT"
    LOCK_SPINDLE = "LOCK_SPINDLE"


class StreamValidationError(ValueError):
    """Raised when a five-axis workcenter or schedule delta violates stream invariants."""

    def __init__(self, code: str, message: str, event_id: str = "") -> None:
        self.code = code
        self.event_id = event_id
        super().__init__(f"[{code}] {message}" if not event_id else f"[{code}@{event_id}] {message}")


@dataclass(frozen=True)
class WorkcenterProfile:
    """Static kinematic and tooling envelope of a 5-axis CNC workcenter."""

    machine_id: str
    model: str
    bay: str
    spindle_taper: str
    x_travel_mm: float
    y_travel_mm: float
    z_travel_mm: float
    a_tilt_deg: float
    c_rotary_deg: float
    max_rpm: int
    repeat_pos_um: float
    tool_capacity: int
    fixtures: tuple[str, ...]
    probes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "machine_id": self.machine_id,
            "model": self.model,
            "bay": self.bay,
            "spindle_taper": self.spindle_taper,
            "x_travel_mm": self.x_travel_mm,
            "y_travel_mm": self.y_travel_mm,
            "z_travel_mm": self.z_travel_mm,
            "a_tilt_deg": self.a_tilt_deg,
            "c_rotary_deg": self.c_rotary_deg,
            "max_rpm": self.max_rpm,
            "repeat_pos_um": self.repeat_pos_um,
            "tool_capacity": self.tool_capacity,
            "fixtures": list(self.fixtures),
            "probes": list(self.probes),
        }


@dataclass(frozen=True)
class SlotDeltaEvent:
    """Validated incremental schedule delta record."""

    event_id: str
    op: DeltaOp
    slot_id: str
    machine_id: str
    start_min: int
    end_min: int
    available_tools: int
    spindle_load_pct: float
    thermal_offset_um: float
    active_fixtures: tuple[str, ...]
    active_probes: tuple[str, ...]
    recorded_at: str


@dataclass(frozen=True)
class NormalizedSlotRecord:
    """Normalized active machining slot bound to a workcenter envelope."""

    slot_id: str
    machine_id: str
    start_min: int
    end_min: int
    available_tools: int
    spindle_load_pct: float
    thermal_offset_um: float
    active_fixtures: tuple[str, ...]
    active_probes: tuple[str, ...]
    x_travel_mm: float
    y_travel_mm: float
    z_travel_mm: float
    a_tilt_deg: float
    c_rotary_deg: float
    max_rpm: int
    repeat_pos_um: float
    tool_capacity: int
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "machine_id": self.machine_id,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "available_tools": self.available_tools,
            "spindle_load_pct": self.spindle_load_pct,
            "thermal_offset_um": self.thermal_offset_um,
            "active_fixtures": list(self.active_fixtures),
            "active_probes": list(self.active_probes),
            "x_travel_mm": self.x_travel_mm,
            "y_travel_mm": self.y_travel_mm,
            "z_travel_mm": self.z_travel_mm,
            "a_tilt_deg": self.a_tilt_deg,
            "c_rotary_deg": self.c_rotary_deg,
            "max_rpm": self.max_rpm,
            "repeat_pos_um": self.repeat_pos_um,
            "tool_capacity": self.tool_capacity,
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class DeltaRejection:
    """Structured rejection diagnostic for malformed delta records."""

    event_id: str
    slot_id: str
    code: str
    reason: str

    def to_dict(self) -> dict[str, str]:
        return {
            "event_id": self.event_id,
            "slot_id": self.slot_id,
            "code": self.code,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class DeltaBatchResult:
    """Parsed incremental delta batch output with valid events and isolated rejections."""

    accepted: tuple[SlotDeltaEvent, ...]
    rejected: tuple[DeltaRejection, ...] = field(default_factory=tuple)
    deduplicated_ids: tuple[str, ...] = field(default_factory=tuple)
