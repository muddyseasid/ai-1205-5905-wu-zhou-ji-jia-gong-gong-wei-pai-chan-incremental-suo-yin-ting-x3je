"""Independent unit tests for M2 axis_spec_inverted (including  and )."""

from __future__ import annotations

import unittest

from cnc_spindle_index.axis_spec_inverted import (
    AxisFilterSpec,
    AxisSpecInvertedService,
    ScheduleOverlapError,
    StaleEpochHashError,
)
from cnc_spindle_index.mill_slot_stream import NormalizedSlotRecord


def _make_slot(
    slot_id: str,
    machine_id: str,
    start_min: int,
    end_min: int,
    x: float = 650.0,
    y: float = 520.0,
    z: float = 475.0,
    rpm: int = 20000,
    repeat_um: float = 3.0,
    tools: int = 40,
) -> NormalizedSlotRecord:
    return NormalizedSlotRecord(
        slot_id=slot_id,
        machine_id=machine_id,
        start_min=start_min,
        end_min=end_min,
        available_tools=tools,
        spindle_load_pct=35.0,
        thermal_offset_um=1.2,
        active_fixtures=("ZERO_POINT_96",),
        active_probes=("PROBE_OMP60",),
        x_travel_mm=x,
        y_travel_mm=y,
        z_travel_mm=z,
        a_tilt_deg=110.0,
        c_rotary_deg=360.0,
        max_rpm=rpm,
        repeat_pos_um=repeat_um,
        tool_capacity=60,
        recorded_at="2026-12-05T00:00:00Z",
    )


class TestAxisSpecInverted(unittest.TestCase):
    """Tests for inverted axis/RPM/precision postings and interval overlap checks."""

    def test_rebuild_and_stats_tracking(self) -> None:
        svc = AxisSpecInvertedService()
        slots = [
            _make_slot("S1", "WC-A", 0, 480, rpm=24000, repeat_um=2.0),
            _make_slot("S2", "WC-B", 0, 480, rpm=16000, repeat_um=3.8),
        ]
        stats = svc.rebuild_segment(slots, epoch_id="EPOCH-0001", revision=1, config_hash="hash-1")
        self.assertEqual(stats.slot_count, 2)
        self.assertEqual(stats.machine_count, 2)
        self.assertEqual(stats.config_hash, "hash-1")
        self.assertIn("RPM_22K_PLUS", stats.rpm_tiers)

    def test_adjacent_slots_allowed_overlapping_rejected(self) -> None:
        """Back-to-back [0, 480) and [480, 960) pass; overlapping [360, 600) raises."""
        svc = AxisSpecInvertedService()
        adjacent = [
            _make_slot("S1", "WC-A", 0, 480),
            _make_slot("S2", "WC-A", 480, 960),
        ]
        svc.rebuild_segment(adjacent, epoch_id="EPOCH-0001", revision=1, config_hash="h1")
        self.assertEqual(len(svc.all_slots()), 2)

        overlapping = [
            _make_slot("S1", "WC-A", 0, 480),
            _make_slot("S-BAD", "WC-A", 360, 600),
        ]
        with self.assertRaises(ScheduleOverlapError) as ctx:
            svc.rebuild_segment(overlapping, epoch_id="EPOCH-0002", revision=2, config_hash="h2")
        self.assertEqual(ctx.exception.machine_id, "WC-A")

    def test_filter_by_axis_travel_rpm_and_repeatability(self) -> None:
        svc = AxisSpecInvertedService()
        slots = [
            _make_slot("S-FAST-SMALL", "WC-A", 0, 480, x=500.0, rpm=24000, repeat_um=2.0),
            _make_slot("S-LARGE-MID", "WC-B", 0, 480, x=800.0, rpm=18000, repeat_um=2.5),
            _make_slot("S-SLOW-COARSE", "WC-C", 0, 480, x=800.0, rpm=12000, repeat_um=6.0),
        ]
        svc.rebuild_segment(slots, epoch_id="EPOCH-0001", revision=1, config_hash="h1")
        matched = svc.filter_slots(
            AxisFilterSpec(required_x_mm=650.0, required_rpm=18000, max_repeat_um=3.0)
        )
        self.assertEqual([s.slot_id for s in matched], ["S-LARGE-MID"])

    def test_filter_by_time_window_containment(self) -> None:
        svc = AxisSpecInvertedService()
        slots = [
            _make_slot("S-AM", "WC-A", 0, 480),
            _make_slot("S-PM", "WC-B", 480, 960),
        ]
        svc.rebuild_segment(slots, epoch_id="EPOCH-0001", revision=1, config_hash="h1")
        matched = svc.filter_slots(AxisFilterSpec(window_start_min=500, window_end_min=700))
        self.assertEqual([s.slot_id for s in matched], ["S-PM"])

    def test_rejects_stale_config_hash_and_accepts_refreshed_hash(self) -> None:
        """Stale config_hash raises StaleEpochHashError until refreshed."""
        svc = AxisSpecInvertedService()
        svc.rebuild_segment([_make_slot("S1", "WC-A", 0, 480)], "EPOCH-0001", 1, "hash-v1")

        with self.assertRaises(StaleEpochHashError):
            svc.filter_slots(AxisFilterSpec(), expected_config_hash="hash-v0")

        svc.refresh_epoch_binding("EPOCH-0002", 2, "hash-v2", [_make_slot("S2", "WC-B", 0, 480)])
        with self.assertRaises(StaleEpochHashError):
            svc.filter_slots(AxisFilterSpec(), expected_config_hash="hash-v1")
        matched = svc.filter_slots(AxisFilterSpec(), expected_config_hash="hash-v2")
        self.assertEqual([s.slot_id for s in matched], ["S2"])

    def test_empty_segment_returns_empty_without_error(self) -> None:
        svc = AxisSpecInvertedService()
        svc.rebuild_segment([], "EPOCH-0000", 0, "hash-0")
        self.assertEqual(svc.filter_slots(AxisFilterSpec(required_rpm=15000)), [])


if __name__ == "__main__":
    unittest.main()
