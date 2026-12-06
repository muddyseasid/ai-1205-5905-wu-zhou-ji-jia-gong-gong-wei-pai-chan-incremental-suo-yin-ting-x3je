"""Welford single-pass variance, Z-Score normalization, and RRF heterogeneous score fusion."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from cnc_spindle_index.machining_slot_query.contracts import (
    RankedSlotHit,
    SlotSearchQuery,
    WelfordSummary,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord


DEFAULT_WEIGHTS: dict[str, float] = {
    "axis_headroom": 0.40,
    "spindle_fitness": 0.35,
    "window_urgency": 0.25,
}


def welford_online_stats(values: Iterable[float]) -> WelfordSummary:
    """Compute exact single-pass online mean and variance via Welford's recurrence."""
    count = 0
    mean = 0.0
    m2 = 0.0
    for raw in values:
        x = float(raw)
        if not math.isfinite(x):
            continue
        count += 1
        delta = x - mean
        mean += delta / count
        delta2 = x - mean
        m2 += delta * delta2

    if count == 0:
        return WelfordSummary(count=0, mean=0.0, m2=0.0, variance=0.0, stddev=0.0)
    variance = m2 / count if count > 1 else 0.0
    if variance < 0.0:
        variance = 0.0
    return WelfordSummary(
        count=count,
        mean=mean,
        m2=m2,
        variance=variance,
        stddev=math.sqrt(variance),
    )


def zscore_normalize(values: Sequence[float], zero_var_eps: float = 1e-12) -> list[float]:
    """Normalize a sequence using Welford stats, returning 0.0 on zero-variance constant arrays."""
    if not values:
        return []
    summary = welford_online_stats(values)
    if summary.count <= 1 or summary.variance <= zero_var_eps or summary.stddev <= math.sqrt(zero_var_eps):
        return [0.0 for _ in values]
    return [(float(v) - summary.mean) / summary.stddev for v in values]


def compute_channel_signals(slot: NormalizedSlotRecord, query: SlotSearchQuery) -> dict[str, float]:
    """Compute raw heterogeneous retrieval signals for one machining slot."""
    x_margin = max(0.0, slot.x_travel_mm - query.required_x_mm)
    y_margin = max(0.0, slot.y_travel_mm - query.required_y_mm)
    z_margin = max(0.0, slot.z_travel_mm - query.required_z_mm)
    precision_gain = 100.0 / max(0.5, slot.repeat_pos_um)
    axis_headroom = (x_margin + y_margin + z_margin) * 0.1 + precision_gain

    rpm_margin = max(0.0, float(slot.max_rpm - query.required_rpm)) / 1000.0
    load_headroom = max(0.0, 100.0 - slot.spindle_load_pct) * 0.25
    thermal_penalty = slot.thermal_offset_um * 3.0
    spindle_fitness = rpm_margin + load_headroom - thermal_penalty

    duration_hours = max(0.0, float(slot.end_min - slot.start_min)) / 60.0
    tool_headroom = float(max(0, slot.available_tools - query.required_tools)) * 0.5
    earliness_bonus = max(0.0, (1440.0 - float(slot.start_min)) / 1440.0) * 5.0
    window_urgency = duration_hours + tool_headroom + earliness_bonus

    return {
        "axis_headroom": axis_headroom,
        "spindle_fitness": spindle_fitness,
        "window_urgency": window_urgency,
    }


def fuse_candidate_slots(
    candidates: Sequence[NormalizedSlotRecord],
    query: SlotSearchQuery,
    weights: dict[str, float] | None = None,
    rrf_k: int = 60,
    zero_var_eps: float = 1e-12,
) -> list[RankedSlotHit]:
    """Rank candidate slots deterministically with RRF or Welford Z-Score heterogeneous fusion."""
    if not candidates:
        return []

    ordered_candidates = sorted(candidates, key=lambda s: s.slot_id)
    active_weights = dict(DEFAULT_WEIGHTS)
    if weights:
        active_weights.update(weights)

    per_slot_channels = {
        slot.slot_id: compute_channel_signals(slot, query)
        for slot in ordered_candidates
    }
    channels = ("axis_headroom", "spindle_fitness", "window_urgency")
    mode = query.fusion_mode.lower().strip()

    fused_map: dict[str, float] = {slot.slot_id: 0.0 for slot in ordered_candidates}
    if mode == "zscore":
        for ch in channels:
            raw_vec = [per_slot_channels[slot.slot_id][ch] for slot in ordered_candidates]
            z_vec = zscore_normalize(raw_vec, zero_var_eps=zero_var_eps)
            w = float(active_weights.get(ch, 0.0))
            for slot, z_val in zip(ordered_candidates, z_vec):
                fused_map[slot.slot_id] += w * z_val
    else:
        for ch in channels:
            ranked_ch = sorted(
                ordered_candidates,
                key=lambda s: (-per_slot_channels[s.slot_id][ch], s.slot_id),
            )
            w = float(active_weights.get(ch, 0.0))
            for rank_idx, slot in enumerate(ranked_ch, start=1):
                fused_map[slot.slot_id] += w * (1.0 / (float(rrf_k) + float(rank_idx)))

    sorted_slots = sorted(
        ordered_candidates,
        key=lambda s: (-fused_map[s.slot_id], s.slot_id),
    )
    top_k = max(1, int(query.top_k))
    hits: list[RankedSlotHit] = []
    for idx, slot in enumerate(sorted_slots[:top_k], start=1):
        hits.append(
            RankedSlotHit(
                rank=idx,
                slot_id=slot.slot_id,
                machine_id=slot.machine_id,
                start_min=slot.start_min,
                end_min=slot.end_min,
                fused_score=fused_map[slot.slot_id],
                channel_scores=per_slot_channels[slot.slot_id],
            )
        )
    return hits
