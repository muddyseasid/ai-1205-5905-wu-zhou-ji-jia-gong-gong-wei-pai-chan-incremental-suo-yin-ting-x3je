"""Integer-bitset zero-point fixture and touch-probe filter segment with tombstone compaction."""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable

from cnc_spindle_index.fixture_bitmap_seg.contracts import (
    BitmapCompactionReport,
    BitmapSegmentStats,
    FixtureBitmapQuery,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord


def _iter_set_bits(mask: int) -> list[int]:
    """Extract set bit positions in ascending order using Brian Kernighan bit isolation."""
    positions: list[int] = []
    remaining = mask
    while remaining:
        lsb = remaining & -remaining
        positions.append(lsb.bit_length() - 1)
        remaining ^= lsb
    return positions


class FixtureBitmapSegment:
    """Bitset-accelerated segment indexing zero-point clamping fixtures and measurement probes."""

    def __init__(self, slots: Iterable[NormalizedSlotRecord] = ()) -> None:
        self._slot_to_bit: dict[str, int] = {}
        self._bit_to_slot: list[NormalizedSlotRecord] = []
        self._fixture_masks: dict[str, int] = defaultdict(int)
        self._probe_masks: dict[str, int] = defaultdict(int)
        self._machine_masks: dict[str, int] = defaultdict(int)
        self._allocated_mask: int = 0
        self._tombstone_mask: int = 0

        for slot in sorted(slots, key=lambda s: s.slot_id):
            self._append_slot(slot)

    def _append_slot(self, slot: NormalizedSlotRecord) -> int:
        if slot.slot_id in self._slot_to_bit:
            old_bit = self._slot_to_bit[slot.slot_id]
            self._tombstone_mask |= 1 << old_bit
        bit_idx = len(self._bit_to_slot)
        bit = 1 << bit_idx
        self._slot_to_bit[slot.slot_id] = bit_idx
        self._bit_to_slot.append(slot)
        self._allocated_mask |= bit
        self._machine_masks[slot.machine_id] |= bit
        for fix in slot.active_fixtures:
            self._fixture_masks[fix] |= bit
        for probe in slot.active_probes:
            self._probe_masks[probe] |= bit
        return bit_idx

    def mark_tombstone(self, slot_id: str) -> bool:
        """Mark a single slot ID as tombstoned without rewriting dense bit arrays."""
        bit_idx = self._slot_to_bit.get(slot_id)
        if bit_idx is None:
            return False
        bit = 1 << bit_idx
        if self._tombstone_mask & bit:
            return False
        self._tombstone_mask |= bit
        return True

    def mark_machine_tombstones(self, machine_id: str) -> int:
        """Mark all slots belonging to a faulted or locked workcenter as tombstoned."""
        mach_mask = self._machine_masks.get(machine_id, 0)
        newly_marked = mach_mask & ~self._tombstone_mask
        if not newly_marked:
            return 0
        self._tombstone_mask |= newly_marked
        return newly_marked.bit_count()

    @property
    def active_mask(self) -> int:
        return self._allocated_mask & ~self._tombstone_mask

    @property
    def total_bits(self) -> int:
        return len(self._bit_to_slot)

    @property
    def live_count(self) -> int:
        return self.active_mask.bit_count()

    @property
    def tombstone_count(self) -> int:
        return (self._allocated_mask & self._tombstone_mask).bit_count()

    @property
    def tombstone_ratio(self) -> float:
        total = self.total_bits
        if total == 0:
            return 0.0
        return self.tombstone_count / float(total)

    def live_slots(self) -> list[NormalizedSlotRecord]:
        """Return all non-tombstoned slot records in bit order."""
        return [self._bit_to_slot[idx] for idx in _iter_set_bits(self.active_mask)]

    def filter_slot_ids(self, query: FixtureBitmapQuery) -> set[str]:
        """Execute bitwise AND across required fixture/probe masks and exclude tombstones."""
        mask = self.active_mask
        if mask == 0:
            return set()
        for fix in query.required_fixtures:
            mask &= self._fixture_masks.get(fix, 0)
            if mask == 0:
                return set()
        for probe in query.required_probes:
            mask &= self._probe_masks.get(probe, 0)
            if mask == 0:
                return set()
        for machine_id in query.excluded_machines:
            mask &= ~self._machine_masks.get(machine_id, 0)
            if mask == 0:
                return set()
        return {self._bit_to_slot[idx].slot_id for idx in _iter_set_bits(mask)}

    def compact(self) -> tuple["FixtureBitmapSegment", BitmapCompactionReport]:
        """Rebuild a dense segment excluding all tombstoned slots."""
        before_total = self.total_bits
        reclaimed = self.tombstone_count
        before_ratio = self.tombstone_ratio
        survivors = self.live_slots()
        compacted_seg = FixtureBitmapSegment(survivors)
        report = BitmapCompactionReport(
            compacted=True,
            before_total_bits=before_total,
            after_live_bits=compacted_seg.live_count,
            reclaimed_tombstones=reclaimed,
            before_tombstone_ratio=before_ratio,
            after_tombstone_ratio=compacted_seg.tombstone_ratio,
        )
        return compacted_seg, report

    def stats(self) -> BitmapSegmentStats:
        return BitmapSegmentStats(
            total_allocated_bits=self.total_bits,
            live_slots=self.live_count,
            tombstone_slots=self.tombstone_count,
            tombstone_ratio=self.tombstone_ratio,
            fixture_keys=tuple(sorted(self._fixture_masks.keys())),
            probe_keys=tuple(sorted(self._probe_masks.keys())),
        )
