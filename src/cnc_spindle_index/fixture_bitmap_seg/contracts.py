"""Public contracts for M3 zero-point fixture/probe bitmap filter and tombstone compaction."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class FixtureBitmapQuery:
    """Required zero-point quick-change fixtures and touch probes for bitmap intersection."""

    required_fixtures: tuple[str, ...] = field(default_factory=tuple)
    required_probes: tuple[str, ...] = field(default_factory=tuple)
    excluded_machines: tuple[str, ...] = field(default_factory=tuple)

    def is_unconstrained(self) -> bool:
        """Return True when no fixture, probe, or machine exclusion filters are specified."""
        return not self.required_fixtures and not self.required_probes and not self.excluded_machines

    def to_dict(self) -> dict[str, Any]:
        return {
            "required_fixtures": list(self.required_fixtures),
            "required_probes": list(self.required_probes),
            "excluded_machines": list(self.excluded_machines),
        }


@dataclass(frozen=True)
class BitmapCompactionReport:
    """Telemetry produced when tombstoned bitmap slots are compacted."""

    compacted: bool
    before_total_bits: int
    after_live_bits: int
    reclaimed_tombstones: int
    before_tombstone_ratio: float
    after_tombstone_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "compacted": self.compacted,
            "before_total_bits": self.before_total_bits,
            "after_live_bits": self.after_live_bits,
            "reclaimed_tombstones": self.reclaimed_tombstones,
            "before_tombstone_ratio": round(self.before_tombstone_ratio, 4),
            "after_tombstone_ratio": round(self.after_tombstone_ratio, 4),
        }


@dataclass(frozen=True)
class BitmapSegmentStats:
    """Current occupancy and tombstone state of the fixture bitmap segment."""

    total_allocated_bits: int
    live_slots: int
    tombstone_slots: int
    tombstone_ratio: float
    fixture_keys: tuple[str, ...]
    probe_keys: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_allocated_bits": self.total_allocated_bits,
            "live_slots": self.live_slots,
            "tombstone_slots": self.tombstone_slots,
            "tombstone_ratio": round(self.tombstone_ratio, 4),
            "fixture_keys": list(self.fixture_keys),
            "probe_keys": list(self.probe_keys),
        }
