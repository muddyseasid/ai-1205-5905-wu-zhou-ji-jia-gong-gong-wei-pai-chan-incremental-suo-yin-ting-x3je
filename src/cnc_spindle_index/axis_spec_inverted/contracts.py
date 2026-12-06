"""Public contracts for M2 5-axis travel/RPM/precision inverted index and overlap guard."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class ScheduleOverlapError(ValueError):
    """Raised when two active machining slots on the same workcenter overlap in [start, end)."""

    def __init__(
        self,
        machine_id: str,
        first_slot_id: str,
        first_window: tuple[int, int],
        second_slot_id: str,
        second_window: tuple[int, int],
    ) -> None:
        self.machine_id = machine_id
        self.first_slot_id = first_slot_id
        self.first_window = first_window
        self.second_slot_id = second_slot_id
        self.second_window = second_window
        super().__init__(
            f"Overlapping schedule slots on {machine_id}: "
            f"{first_slot_id}{first_window} overlaps {second_slot_id}{second_window}"
        )


class StaleEpochHashError(RuntimeError):
    """Raised when a query or index operation uses an outdated epoch config_hash."""

    def __init__(self, expected_hash: str, active_hash: str, component: str) -> None:
        self.expected_hash = expected_hash
        self.active_hash = active_hash
        self.component = component
        super().__init__(
            f"[{component}] stale epoch config_hash: caller={expected_hash[:12]} active={active_hash[:12]}"
        )


@dataclass(frozen=True)
class AxisFilterSpec:
    """Kinematic and spindle tolerances required by a candidate machining workorder."""

    required_x_mm: float = 0.0
    required_y_mm: float = 0.0
    required_z_mm: float = 0.0
    required_a_deg: float = 0.0
    required_rpm: int = 0
    max_repeat_um: float = 100.0
    required_tools: int = 0
    window_start_min: int | None = None
    window_end_min: int | None = None


@dataclass(frozen=True)
class AxisInvertedPosting:
    """Single slot posting entry stored in inverted axis/spindle buckets."""

    slot_id: str
    machine_id: str
    x_travel_mm: float
    y_travel_mm: float
    z_travel_mm: float
    a_tilt_deg: float
    max_rpm: int
    repeat_pos_um: float
    available_tools: int
    start_min: int
    end_min: int


@dataclass(frozen=True)
class AxisSegmentStats:
    """Telemetry snapshot for an active axis inverted segment."""

    epoch_id: str
    revision: int
    config_hash: str
    slot_count: int
    machine_count: int
    rpm_tiers: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "slot_count": self.slot_count,
            "machine_count": self.machine_count,
            "rpm_tiers": list(self.rpm_tiers),
        }
