"""Five-axis workcenter validation and half-open [start, end) schedule delta parser."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Iterable

from cnc_spindle_index.mill_slot_stream.contracts import (
    DeltaBatchResult,
    DeltaOp,
    DeltaRejection,
    NormalizedSlotRecord,
    SlotDeltaEvent,
    StreamValidationError,
    WorkcenterProfile,
)


def parse_utc_timestamp(raw: Any, event_id: str = "") -> str:
    """Validate and normalize ISO-8601 UTC timestamp strings."""
    if not isinstance(raw, str) or not raw.strip():
        raise StreamValidationError("INVALID_TIMESTAMP", "recorded_at must be a non-empty ISO-8601 string", event_id)
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise StreamValidationError("INVALID_TIMESTAMP", f"unparseable timestamp: {raw}", event_id) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def validate_half_open_window(start_min: Any, end_min: Any, event_id: str = "") -> tuple[int, int]:
    """Enforce half-open [start, end) window semantics: integer minutes, 0 <= start < end."""
    if isinstance(start_min, bool) or isinstance(end_min, bool):
        raise StreamValidationError("HALF_OPEN_WINDOW_INVALID", "window bounds cannot be booleans", event_id)
    if not isinstance(start_min, int) or not isinstance(end_min, int):
        raise StreamValidationError("HALF_OPEN_WINDOW_INVALID", "window bounds must be integer minutes", event_id)
    if start_min < 0:
        raise StreamValidationError("HALF_OPEN_WINDOW_NEGATIVE", f"start_min ({start_min}) must be >= 0", event_id)
    if start_min == end_min:
        raise StreamValidationError(
            "HALF_OPEN_EMPTY_WINDOW",
            f"half-open slot [{start_min}, {end_min}) has zero duration",
            event_id,
        )
    if start_min > end_min:
        raise StreamValidationError(
            "HALF_OPEN_INVERTED_WINDOW",
            f"half-open slot [{start_min}, {end_min}) is inverted (start > end)",
            event_id,
        )
    return start_min, end_min


def half_open_windows_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """Return True iff two half-open intervals [a_start, a_end) and [b_start, b_end) share >0 minutes."""
    return a_start < b_end and b_start < a_end


def _finite_positive(value: Any, name: str, event_id: str = "") -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise StreamValidationError("INVALID_NUMERIC", f"{name} must be numeric", event_id)
    num = float(value)
    if not math.isfinite(num) or num <= 0.0:
        raise StreamValidationError("INVALID_RANGE", f"{name} must be finite and > 0 (got {value})", event_id)
    return num


def _finite_non_negative(value: Any, name: str, event_id: str = "") -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise StreamValidationError("INVALID_NUMERIC", f"{name} must be numeric", event_id)
    num = float(value)
    if not math.isfinite(num) or num < 0.0:
        raise StreamValidationError("INVALID_RANGE", f"{name} must be finite and >= 0 (got {value})", event_id)
    return num


def parse_workcenter(raw: dict[str, Any]) -> WorkcenterProfile:
    """Validate and normalize a single 5-axis CNC workcenter specification."""
    machine_id = str(raw.get("machine_id", "")).strip()
    if not machine_id:
        raise StreamValidationError("MISSING_MACHINE_ID", "workcenter machine_id is required")
    model = str(raw.get("model", "")).strip() or "UNKNOWN-5X"
    bay = str(raw.get("bay", "")).strip() or "BAY-DEFAULT"
    spindle_taper = str(raw.get("spindle_taper", "")).strip() or "HSK-A63"
    max_rpm = raw.get("max_rpm")
    tool_cap = raw.get("tool_capacity")
    if isinstance(max_rpm, bool) or not isinstance(max_rpm, int) or max_rpm <= 0:
        raise StreamValidationError("INVALID_SPINDLE_RPM", f"invalid max_rpm for {machine_id}: {max_rpm}")
    if isinstance(tool_cap, bool) or not isinstance(tool_cap, int) or tool_cap <= 0:
        raise StreamValidationError("INVALID_TOOL_CAPACITY", f"invalid tool_capacity for {machine_id}: {tool_cap}")

    fixtures = tuple(sorted({str(x).strip() for x in raw.get("fixtures", []) if str(x).strip()}))
    probes = tuple(sorted({str(x).strip() for x in raw.get("probes", []) if str(x).strip()}))
    return WorkcenterProfile(
        machine_id=machine_id,
        model=model,
        bay=bay,
        spindle_taper=spindle_taper,
        x_travel_mm=_finite_positive(raw.get("x_travel_mm"), "x_travel_mm"),
        y_travel_mm=_finite_positive(raw.get("y_travel_mm"), "y_travel_mm"),
        z_travel_mm=_finite_positive(raw.get("z_travel_mm"), "z_travel_mm"),
        a_tilt_deg=_finite_positive(raw.get("a_tilt_deg"), "a_tilt_deg"),
        c_rotary_deg=_finite_positive(raw.get("c_rotary_deg"), "c_rotary_deg"),
        max_rpm=max_rpm,
        repeat_pos_um=_finite_positive(raw.get("repeat_pos_um"), "repeat_pos_um"),
        tool_capacity=tool_cap,
        fixtures=fixtures,
        probes=probes,
    )


def parse_delta_event(
    raw: dict[str, Any],
    workcenters: dict[str, WorkcenterProfile],
) -> SlotDeltaEvent:
    """Validate and normalize one incremental schedule delta event."""
    event_id = str(raw.get("event_id", "")).strip()
    if not event_id:
        raise StreamValidationError("MISSING_EVENT_ID", "event_id is required")
    slot_id = str(raw.get("slot_id", "")).strip()
    machine_id = str(raw.get("machine_id", "")).strip()
    if not machine_id or machine_id not in workcenters:
        raise StreamValidationError("UNKNOWN_WORKCENTER", f"unknown machine_id '{machine_id}'", event_id)

    op_raw = str(raw.get("op", "")).strip().upper()
    try:
        op = DeltaOp(op_raw)
    except ValueError as exc:
        raise StreamValidationError("UNSUPPORTED_OP", f"unsupported delta op '{op_raw}'", event_id) from exc

    recorded_at = parse_utc_timestamp(raw.get("recorded_at"), event_id)

    if op == DeltaOp.UPSERT_SLOT:
        if not slot_id:
            raise StreamValidationError("MISSING_SLOT_ID", "slot_id is required for UPSERT_SLOT", event_id)
        start_min, end_min = validate_half_open_window(raw.get("start_min"), raw.get("end_min"), event_id)
        available_tools = raw.get("available_tools")
        wc = workcenters[machine_id]
        if isinstance(available_tools, bool) or not isinstance(available_tools, int) or available_tools < 0:
            raise StreamValidationError(
                "INVALID_AVAILABLE_TOOLS",
                f"available_tools must be >= 0 (got {available_tools})",
                event_id,
            )
        if available_tools > wc.tool_capacity:
            raise StreamValidationError(
                "TOOL_CAPACITY_EXCEEDED",
                f"available_tools ({available_tools}) exceeds capacity ({wc.tool_capacity})",
                event_id,
            )
        load_pct = _finite_non_negative(raw.get("spindle_load_pct"), "spindle_load_pct", event_id)
        if load_pct > 100.0:
            raise StreamValidationError(
                "INVALID_SPINDLE_LOAD",
                f"spindle_load_pct ({load_pct}) must be <= 100.0",
                event_id,
            )
        thermal_um = _finite_non_negative(raw.get("thermal_offset_um"), "thermal_offset_um", event_id)
        fixtures = tuple(sorted({str(x).strip() for x in raw.get("active_fixtures", []) if str(x).strip()}))
        probes = tuple(sorted({str(x).strip() for x in raw.get("active_probes", []) if str(x).strip()}))
        return SlotDeltaEvent(
            event_id=event_id,
            op=op,
            slot_id=slot_id,
            machine_id=machine_id,
            start_min=start_min,
            end_min=end_min,
            available_tools=available_tools,
            spindle_load_pct=load_pct,
            thermal_offset_um=thermal_um,
            active_fixtures=fixtures,
            active_probes=probes,
            recorded_at=recorded_at,
        )

    if op == DeltaOp.CANCEL_SLOT and not slot_id:
        raise StreamValidationError("MISSING_SLOT_ID", "slot_id is required for CANCEL_SLOT", event_id)

    return SlotDeltaEvent(
        event_id=event_id,
        op=op,
        slot_id=slot_id,
        machine_id=machine_id,
        start_min=0,
        end_min=1,
        available_tools=0,
        spindle_load_pct=0.0,
        thermal_offset_um=0.0,
        active_fixtures=(),
        active_probes=(),
        recorded_at=recorded_at,
    )


def ingest_delta_stream(
    raw_events: Iterable[dict[str, Any]],
    workcenters: dict[str, WorkcenterProfile],
    strict: bool = False,
) -> DeltaBatchResult:
    """Parse and deduplicate a batch of schedule delta events."""
    seen_event_ids: set[str] = set()
    accepted: list[SlotDeltaEvent] = []
    rejected: list[DeltaRejection] = []
    dedup_ids: list[str] = []

    for item in raw_events:
        ev_id = str(item.get("event_id", ""))
        slot_id = str(item.get("slot_id", ""))
        if ev_id and ev_id in seen_event_ids:
            dedup_ids.append(ev_id)
            continue
        try:
            parsed = parse_delta_event(item, workcenters)
        except StreamValidationError as exc:
            if strict:
                raise
            rejected.append(
                DeltaRejection(
                    event_id=ev_id or "<missing>",
                    slot_id=slot_id or "<missing>",
                    code=exc.code,
                    reason=str(exc),
                )
            )
            continue
        seen_event_ids.add(parsed.event_id)
        accepted.append(parsed)

    return DeltaBatchResult(
        accepted=tuple(accepted),
        rejected=tuple(rejected),
        deduplicated_ids=tuple(dedup_ids),
    )


def materialize_slot(event: SlotDeltaEvent, wc: WorkcenterProfile) -> NormalizedSlotRecord:
    """Project an UPSERT_SLOT delta event onto its static workcenter kinematic profile."""
    return NormalizedSlotRecord(
        slot_id=event.slot_id,
        machine_id=event.machine_id,
        start_min=event.start_min,
        end_min=event.end_min,
        available_tools=event.available_tools,
        spindle_load_pct=event.spindle_load_pct,
        thermal_offset_um=event.thermal_offset_um,
        active_fixtures=event.active_fixtures or wc.fixtures,
        active_probes=event.active_probes or wc.probes,
        x_travel_mm=wc.x_travel_mm,
        y_travel_mm=wc.y_travel_mm,
        z_travel_mm=wc.z_travel_mm,
        a_tilt_deg=wc.a_tilt_deg,
        c_rotary_deg=wc.c_rotary_deg,
        max_rpm=wc.max_rpm,
        repeat_pos_um=wc.repeat_pos_um,
        tool_capacity=wc.tool_capacity,
        recorded_at=event.recorded_at,
    )
