"""Service facade for M2 5-axis inverted index segment and active epoch hash binding."""

from __future__ import annotations

from typing import Iterable

from cnc_spindle_index.axis_spec_inverted.axis_index import AxisInvertedSegment, detect_overlapping_slots
from cnc_spindle_index.axis_spec_inverted.contracts import (
    AxisFilterSpec,
    AxisSegmentStats,
    StaleEpochHashError,
)
from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord


class AxisSpecInvertedService:
    """Maintains the active axis/spindle inverted segment synchronized to epoch config_hash."""

    def __init__(self, initial_epoch_id: str = "EPOCH-0000", initial_revision: int = 0, initial_hash: str = "") -> None:
        self._active_epoch_id = initial_epoch_id
        self._active_revision = initial_revision
        self._active_config_hash = initial_hash
        self._segment = AxisInvertedSegment([])

    @property
    def active_epoch_id(self) -> str:
        return self._active_epoch_id

    @property
    def active_revision(self) -> int:
        return self._active_revision

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    def validate_schedule_timelines(self, slots: Iterable[NormalizedSlotRecord]) -> None:
        """Verify no overlapping half-open schedule windows exist on any workcenter."""
        detect_overlapping_slots(slots)

    def rebuild_segment(
        self,
        slots: Iterable[NormalizedSlotRecord],
        epoch_id: str,
        revision: int,
        config_hash: str,
    ) -> AxisSegmentStats:
        """Build a new immutable inverted segment and atomically swap active epoch metadata."""
        new_segment = AxisInvertedSegment(slots)
        self._segment = new_segment
        self._active_epoch_id = epoch_id
        self._active_revision = revision
        self._active_config_hash = config_hash
        return self.stats()

    def refresh_epoch_binding(
        self,
        epoch_id: str,
        revision: int,
        config_hash: str,
        slots: Iterable[NormalizedSlotRecord] | None = None,
    ) -> AxisSegmentStats:
        """Synchronize segment and active config_hash when epoch advances or rolls back."""
        if slots is not None:
            return self.rebuild_segment(slots, epoch_id, revision, config_hash)
        self._active_epoch_id = epoch_id
        self._active_revision = revision
        self._active_config_hash = config_hash
        return self.stats()

    def filter_slots(
        self,
        spec: AxisFilterSpec,
        expected_config_hash: str | None = None,
    ) -> list[NormalizedSlotRecord]:
        """Query inverted axis index, enforcing active epoch config_hash if caller provides one."""
        if expected_config_hash is not None and expected_config_hash != self._active_config_hash:
            raise StaleEpochHashError(
                expected_hash=expected_config_hash,
                active_hash=self._active_config_hash,
                component="axis_spec_inverted",
            )
        return self._segment.query(spec)

    def all_slots(self) -> list[NormalizedSlotRecord]:
        """Return all slots in the active segment."""
        return self._segment.all_slots()

    def stats(self) -> AxisSegmentStats:
        """Return current segment telemetry and bound config_hash."""
        return AxisSegmentStats(
            epoch_id=self._active_epoch_id,
            revision=self._active_revision,
            config_hash=self._active_config_hash,
            slot_count=self._segment.slot_count,
            machine_count=self._segment.machine_count,
            rpm_tiers=self._segment.rpm_tiers,
        )
