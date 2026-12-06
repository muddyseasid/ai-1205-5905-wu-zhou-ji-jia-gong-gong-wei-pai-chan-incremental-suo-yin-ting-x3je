"""Inverted posting lists for 5-axis geometry/RPM/precision and interval overlap verification."""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from cnc_spindle_index.axis_spec_inverted.contracts import (
    AxisFilterSpec,
    AxisInvertedPosting,
    ScheduleOverlapError,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord


def _rpm_tier(max_rpm: int) -> str:
    if max_rpm >= 22000:
        return "RPM_22K_PLUS"
    if max_rpm >= 18000:
        return "RPM_18K_22K"
    if max_rpm >= 15000:
        return "RPM_15K_18K"
    return "RPM_UNDER_15K"


def _precision_tier(repeat_um: float) -> str:
    if repeat_um <= 2.5:
        return "PREC_ULTRA_2_5UM"
    if repeat_um <= 4.0:
        return "PREC_HIGH_4_0UM"
    return "PREC_STD_4UM_PLUS"


def detect_overlapping_slots(slots: Iterable[NormalizedSlotRecord]) -> None:
    """Verify per-machine half-open [start, end) schedule timelines have zero overlap."""
    by_machine: dict[str, list[NormalizedSlotRecord]] = defaultdict(list)
    for slot in slots:
        by_machine[slot.machine_id].append(slot)

    for machine_id, machine_slots in sorted(by_machine.items()):
        ordered = sorted(machine_slots, key=lambda s: (s.start_min, s.end_min, s.slot_id))
        for idx in range(1, len(ordered)):
            prev = ordered[idx - 1]
            curr = ordered[idx]
            if prev.end_min > curr.start_min:
                raise ScheduleOverlapError(
                    machine_id=machine_id,
                    first_slot_id=prev.slot_id,
                    first_window=(prev.start_min, prev.end_min),
                    second_slot_id=curr.slot_id,
                    second_window=(curr.start_min, curr.end_min),
                )


class AxisInvertedSegment:
    """Immutable inverted index segment over 5-axis workcenter slots."""

    def __init__(self, slots: Iterable[NormalizedSlotRecord]) -> None:
        slot_list = sorted(slots, key=lambda s: s.slot_id)
        detect_overlapping_slots(slot_list)

        self._slots_by_id: dict[str, NormalizedSlotRecord] = {}
        self._postings_by_id: dict[str, AxisInvertedPosting] = {}
        self._rpm_buckets: dict[str, set[str]] = defaultdict(set)
        self._precision_buckets: dict[str, set[str]] = defaultdict(set)
        self._machine_timelines: dict[str, list[NormalizedSlotRecord]] = defaultdict(list)

        for slot in slot_list:
            self._slots_by_id[slot.slot_id] = slot
            self._postings_by_id[slot.slot_id] = AxisInvertedPosting(
                slot_id=slot.slot_id,
                machine_id=slot.machine_id,
                x_travel_mm=slot.x_travel_mm,
                y_travel_mm=slot.y_travel_mm,
                z_travel_mm=slot.z_travel_mm,
                a_tilt_deg=slot.a_tilt_deg,
                max_rpm=slot.max_rpm,
                repeat_pos_um=slot.repeat_pos_um,
                available_tools=slot.available_tools,
                start_min=slot.start_min,
                end_min=slot.end_min,
            )
            self._rpm_buckets[_rpm_tier(slot.max_rpm)].add(slot.slot_id)
            self._precision_buckets[_precision_tier(slot.repeat_pos_um)].add(slot.slot_id)
            self._machine_timelines[slot.machine_id].append(slot)

        for machine_id in self._machine_timelines:
            self._machine_timelines[machine_id].sort(key=lambda s: (s.start_min, s.end_min, s.slot_id))

    @property
    def slot_count(self) -> int:
        return len(self._slots_by_id)

    @property
    def machine_count(self) -> int:
        return len(self._machine_timelines)

    @property
    def rpm_tiers(self) -> tuple[str, ...]:
        return tuple(sorted(self._rpm_buckets.keys()))

    def all_slots(self) -> list[NormalizedSlotRecord]:
        return [self._slots_by_id[sid] for sid in sorted(self._slots_by_id)]

    def _eligible_rpm_tiers(self, required_rpm: int) -> set[str]:
        candidates = set(self._rpm_buckets.keys())
        if required_rpm >= 22000:
            return candidates & {"RPM_22K_PLUS"}
        if required_rpm >= 18000:
            return candidates & {"RPM_22K_PLUS", "RPM_18K_22K"}
        if required_rpm >= 15000:
            return candidates & {"RPM_22K_PLUS", "RPM_18K_22K", "RPM_15K_18K"}
        return candidates

    def _eligible_precision_tiers(self, max_repeat_um: float) -> set[str]:
        candidates = set(self._precision_buckets.keys())
        if max_repeat_um <= 2.5:
            return candidates & {"PREC_ULTRA_2_5UM"}
        if max_repeat_um <= 4.0:
            return candidates & {"PREC_ULTRA_2_5UM", "PREC_HIGH_4_0UM"}
        return candidates

    def query(self, spec: AxisFilterSpec) -> list[NormalizedSlotRecord]:
        """Retrieve all slots satisfying inverted RPM/precision buckets and exact kinematic bounds."""
        if not self._slots_by_id:
            return []

        rpm_ids: set[str] = set()
        for tier in self._eligible_rpm_tiers(spec.required_rpm):
            rpm_ids |= self._rpm_buckets[tier]

        prec_ids: set[str] = set()
        for tier in self._eligible_precision_tiers(spec.max_repeat_um):
            prec_ids |= self._precision_buckets[tier]

        candidate_ids = sorted(rpm_ids & prec_ids)
        matched: list[NormalizedSlotRecord] = []
        for sid in candidate_ids:
            p = self._postings_by_id[sid]
            if p.x_travel_mm < spec.required_x_mm:
                continue
            if p.y_travel_mm < spec.required_y_mm:
                continue
            if p.z_travel_mm < spec.required_z_mm:
                continue
            if p.a_tilt_deg < spec.required_a_deg:
                continue
            if p.max_rpm < spec.required_rpm:
                continue
            if p.repeat_pos_um > spec.max_repeat_um:
                continue
            if p.available_tools < spec.required_tools:
                continue
            if spec.window_start_min is not None and spec.window_end_min is not None:
                if p.start_min > spec.window_start_min or p.end_min < spec.window_end_min:
                    continue
            matched.append(self._slots_by_id[sid])
        return matched
