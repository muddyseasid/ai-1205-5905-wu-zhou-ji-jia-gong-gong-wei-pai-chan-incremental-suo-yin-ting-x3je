"""Service facade for M3 zero-point fixture/probe bitmap segments."""

from __future__ import annotations

from typing import Iterable

from cnc_spindle_index.fixture_bitmap_seg.bitmap_segment import FixtureBitmapSegment
from cnc_spindle_index.fixture_bitmap_seg.contracts import (
    BitmapCompactionReport,
    BitmapSegmentStats,
    FixtureBitmapQuery,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord


class FixtureBitmapSegService:
    """Manages active fixture/probe bitmap segments, tombstones, and threshold compaction."""

    def __init__(self, compaction_ratio: float = 0.30, min_compaction_slots: int = 4) -> None:
        self.compaction_ratio = float(compaction_ratio)
        self.min_compaction_slots = int(min_compaction_slots)
        self._segment = FixtureBitmapSegment([])
        self._last_compaction: BitmapCompactionReport | None = None

    def rebuild_from_slots(self, slots: Iterable[NormalizedSlotRecord]) -> BitmapSegmentStats:
        """Build a clean dense bitmap segment from active normalized slots."""
        self._segment = FixtureBitmapSegment(slots)
        return self._segment.stats()

    def mark_slot_tombstone(self, slot_id: str) -> bool:
        """Tombstone an individual slot ID in the current bitmap segment."""
        return self._segment.mark_tombstone(slot_id)

    def quarantine_machine(self, machine_id: str) -> int:
        """Tombstone every slot hosted on a faulted workcenter."""
        return self._segment.mark_machine_tombstones(machine_id)

    def compact_if_needed(self, force: bool = False) -> BitmapCompactionReport:
        """Compact tombstoned bit positions when ratio/size crosses policy thresholds."""
        if not force and (
            self._segment.total_bits < self.min_compaction_slots
            or self._segment.tombstone_ratio < self.compaction_ratio
        ):
            return BitmapCompactionReport(
                compacted=False,
                before_total_bits=self._segment.total_bits,
                after_live_bits=self._segment.live_count,
                reclaimed_tombstones=0,
                before_tombstone_ratio=self._segment.tombstone_ratio,
                after_tombstone_ratio=self._segment.tombstone_ratio,
            )
        compacted, report = self._segment.compact()
        self._segment = compacted
        self._last_compaction = report
        return report

    def filter_slot_ids(self, query: FixtureBitmapQuery) -> set[str]:
        """Return active non-tombstoned slot IDs matching all required fixtures & probes."""
        return self._segment.filter_slot_ids(query)

    def live_slots(self) -> list[NormalizedSlotRecord]:
        """Return currently live slots in the bitmap segment."""
        return self._segment.live_slots()

    def stats(self) -> BitmapSegmentStats:
        """Return current segment occupancy and tombstone diagnostics."""
        return self._segment.stats()

    def available_capabilities(self) -> dict[str, list[str]]:
        """Enumerate indexed fixture and probe keys present in the live segment."""
        st = self._segment.stats()
        return {
            "fixtures": list(st.fixture_keys),
            "probes": list(st.probe_keys),
        }

    @property
    def last_compaction(self) -> BitmapCompactionReport | None:
        return self._last_compaction
