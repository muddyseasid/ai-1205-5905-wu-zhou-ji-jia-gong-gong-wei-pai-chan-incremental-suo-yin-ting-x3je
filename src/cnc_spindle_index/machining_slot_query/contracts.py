"""Public contracts for M6 heterogeneous CNC slot retrieval, Welford normalization, and RRF fusion."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class SlotSearchQuery:
    """Workorder dispatch query over 5-axis geometry, RPM, fixtures, and time window."""

    query_id: str = "Q-DEFAULT"
    required_x_mm: float = 0.0
    required_y_mm: float = 0.0
    required_z_mm: float = 0.0
    required_a_deg: float = 0.0
    required_rpm: int = 0
    max_repeat_um: float = 100.0
    required_tools: int = 0
    window_start_min: int | None = None
    window_end_min: int | None = None
    required_fixtures: tuple[str, ...] = field(default_factory=tuple)
    required_probes: tuple[str, ...] = field(default_factory=tuple)
    excluded_machines: tuple[str, ...] = field(default_factory=tuple)
    top_k: int = 5
    fusion_mode: str = "rrf"
    expected_config_hash: str | None = None


@dataclass(frozen=True)
class WelfordSummary:
    """Single-pass online mean, variance, and standard deviation summary."""

    count: int
    mean: float
    m2: float
    variance: float
    stddev: float


@dataclass(frozen=True)
class RankedSlotHit:
    """Single ranked machining slot returned by heterogeneous RRF / Z-Score fusion."""

    rank: int
    slot_id: str
    machine_id: str
    start_min: int
    end_min: int
    fused_score: float
    channel_scores: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "slot_id": self.slot_id,
            "machine_id": self.machine_id,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "fused_score": round(self.fused_score, 8),
            "channel_scores": {k: round(v, 6) for k, v in self.channel_scores.items()},
        }


@dataclass(frozen=True)
class SlotSearchResponse:
    """Structured search response with empty-hit protection and bound epoch hash."""

    query_id: str
    epoch_id: str
    revision: int
    config_hash: str
    fusion_mode: str
    total_candidates: int
    hits: tuple[RankedSlotHit, ...]
    degraded_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "revision": self.revision,
            "config_hash": self.config_hash,
            "fusion_mode": self.fusion_mode,
            "total_candidates": self.total_candidates,
            "hits": [h.to_dict() for h in self.hits],
            "degraded_reason": self.degraded_reason,
        }
