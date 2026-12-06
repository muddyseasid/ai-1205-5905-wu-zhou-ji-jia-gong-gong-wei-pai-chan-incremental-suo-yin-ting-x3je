"""Service facade for M1 five-axis CNC schedule delta stream ingestion."""

from __future__ import annotations

from typing import Any, Iterable

from cnc_spindle_index.mill_slot_stream.contracts import (
    DeltaBatchResult,
    DeltaOp,
    NormalizedSlotRecord,
    WorkcenterProfile,
)
from cnc_spindle_index.mill_slot_stream.slot_ingestor import (
    half_open_windows_overlap,
    ingest_delta_stream,
    materialize_slot,
    parse_workcenter,
)


class MillSlotStreamService:
    """Ingests workcenter registries and incremental machining slot delta streams."""

    def load_workcenters(self, raw_workcenters: Iterable[dict[str, Any]]) -> dict[str, WorkcenterProfile]:
        """Parse and index workcenter profiles by machine_id."""
        registry: dict[str, WorkcenterProfile] = {}
        for item in raw_workcenters:
            profile = parse_workcenter(item)
            registry[profile.machine_id] = profile
        return registry

    def ingest_deltas(
        self,
        raw_events: Iterable[dict[str, Any]],
        workcenters: dict[str, WorkcenterProfile],
        strict: bool = False,
    ) -> DeltaBatchResult:
        """Validate a stream of incremental CNC slot events."""
        return ingest_delta_stream(raw_events, workcenters, strict=strict)

    @staticmethod
    def materialize_event(event: SlotDeltaEvent, workcenter: WorkcenterProfile) -> NormalizedSlotRecord:
        """Project one validated UPSERT event onto its workcenter kinematic envelope."""
        return materialize_slot(event, workcenter)

    def apply_deltas_to_state(
        self,
        current_slots: dict[str, NormalizedSlotRecord],
        batch: DeltaBatchResult,
        workcenters: dict[str, WorkcenterProfile],
    ) -> tuple[dict[str, NormalizedSlotRecord], list[str], set[str]]:
        """Apply accepted delta events to produce next slot state, canceled IDs, and locked machines."""
        next_slots = dict(current_slots)
        canceled_ids: list[str] = []
        locked_machines: set[str] = set()

        for event in batch.accepted:
            if event.op == DeltaOp.UPSERT_SLOT:
                wc = workcenters[event.machine_id]
                next_slots[event.slot_id] = materialize_slot(event, wc)
            elif event.op == DeltaOp.CANCEL_SLOT:
                if event.slot_id in next_slots:
                    del next_slots[event.slot_id]
                canceled_ids.append(event.slot_id)
            elif event.op == DeltaOp.LOCK_SPINDLE:
                locked_machines.add(event.machine_id)
                for sid in [k for k, v in next_slots.items() if v.machine_id == event.machine_id]:
                    del next_slots[sid]
                    canceled_ids.append(sid)

        return next_slots, canceled_ids, locked_machines

    @staticmethod
    def check_windows_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
        """Expose half-open interval overlap check for downstream index checks."""
        return half_open_windows_overlap(a_start, a_end, b_start, b_end)

    @staticmethod
    def reconstruct_slots(
        raw_slots: Iterable[dict[str, Any]],
    ) -> dict[str, NormalizedSlotRecord]:
        """Reconstruct normalized slot records from serialized epoch snapshots."""
        restored: dict[str, NormalizedSlotRecord] = {}
        for item in raw_slots:
            rec = NormalizedSlotRecord(
                slot_id=str(item["slot_id"]),
                machine_id=str(item["machine_id"]),
                start_min=int(item["start_min"]),
                end_min=int(item["end_min"]),
                available_tools=int(item["available_tools"]),
                spindle_load_pct=float(item["spindle_load_pct"]),
                thermal_offset_um=float(item["thermal_offset_um"]),
                active_fixtures=tuple(item.get("active_fixtures", ())),
                active_probes=tuple(item.get("active_probes", ())),
                x_travel_mm=float(item["x_travel_mm"]),
                y_travel_mm=float(item["y_travel_mm"]),
                z_travel_mm=float(item["z_travel_mm"]),
                a_tilt_deg=float(item["a_tilt_deg"]),
                c_rotary_deg=float(item["c_rotary_deg"]),
                max_rpm=int(item["max_rpm"]),
                repeat_pos_um=float(item["repeat_pos_um"]),
                tool_capacity=int(item["tool_capacity"]),
                recorded_at=str(item["recorded_at"]),
            )
            restored[rec.slot_id] = rec
        return restored
