"""Independent unit tests for M3 fixture_bitmap_seg."""

from __future__ import annotations

import unittest

from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapQuery, FixtureBitmapSegService
from cnc_spindle_index.mill_slot_stream import NormalizedSlotRecord


def _slot(
    slot_id: str,
    machine_id: str,
    fixtures: tuple[str, ...],
    probes: tuple[str, ...],
) -> NormalizedSlotRecord:
    return NormalizedSlotRecord(
        slot_id=slot_id,
        machine_id=machine_id,
        start_min=0,
        end_min=480,
        available_tools=40,
        spindle_load_pct=30.0,
        thermal_offset_um=1.0,
        active_fixtures=fixtures,
        active_probes=probes,
        x_travel_mm=650.0,
        y_travel_mm=520.0,
        z_travel_mm=475.0,
        a_tilt_deg=110.0,
        c_rotary_deg=360.0,
        max_rpm=20000,
        repeat_pos_um=3.0,
        tool_capacity=60,
        recorded_at="2026-12-05T00:00:00Z",
    )


class TestFixtureBitmapSeg(unittest.TestCase):
    """Tests for zero-point fixture/probe bitwise filtering and tombstone compaction."""

    def setUp(self) -> None:
        self.svc = FixtureBitmapSegService(compaction_ratio=0.30, min_compaction_slots=4)
        self.slots = [
            _slot("S1", "M1", ("ZERO_POINT_96", "SCHUNK_VERO_S"), ("PROBE_OMP60", "LASER_TOOL_SETTER")),
            _slot("S2", "M2", ("ZERO_POINT_96", "PALLET_EROWA_148"), ("PROBE_OMP60", "THROUGH_COOLANT_70BAR")),
            _slot("S3", "M3", ("PALLET_EROWA_148",), ("PROBE_OMP60",)),
            _slot("S4", "M4", ("TRUNNION_ROTARY_250",), ("THROUGH_COOLANT_70BAR",)),
        ]
        self.svc.rebuild_from_slots(self.slots)

    def test_bitwise_intersection_across_fixtures_and_probes(self) -> None:
        hits = self.svc.filter_slot_ids(
            FixtureBitmapQuery(
                required_fixtures=("ZERO_POINT_96", "PALLET_EROWA_148"),
                required_probes=("PROBE_OMP60", "THROUGH_COOLANT_70BAR"),
            )
        )
        self.assertEqual(hits, {"S2"})

    def test_unknown_fixture_short_circuits_to_empty(self) -> None:
        hits = self.svc.filter_slot_ids(
            FixtureBitmapQuery(required_fixtures=("ZERO_POINT_96", "MISSING_FIXTURE"))
        )
        self.assertEqual(hits, set())

    def test_mark_slot_tombstone_excludes_from_queries(self) -> None:
        self.assertTrue(self.svc.mark_slot_tombstone("S1"))
        self.assertFalse(self.svc.mark_slot_tombstone("S1"))
        hits = self.svc.filter_slot_ids(FixtureBitmapQuery(required_fixtures=("ZERO_POINT_96",)))
        self.assertEqual(hits, {"S2"})
        self.assertEqual(self.svc.stats().tombstone_slots, 1)

    def test_quarantine_machine_tombstones_all_machine_slots(self) -> None:
        extra = self.slots + [_slot("S5", "M1", ("ZERO_POINT_96",), ("PROBE_OMP60",))]
        self.svc.rebuild_from_slots(extra)
        marked = self.svc.quarantine_machine("M1")
        self.assertEqual(marked, 2)
        hits = self.svc.filter_slot_ids(FixtureBitmapQuery(required_fixtures=("ZERO_POINT_96",)))
        self.assertEqual(hits, {"S2"})

    def test_tombstone_compaction_reclaims_dead_bits_above_threshold(self) -> None:
        self.svc.mark_slot_tombstone("S1")
        no_compact = self.svc.compact_if_needed()
        self.assertFalse(no_compact.compacted)

        self.svc.mark_slot_tombstone("S3")
        report = self.svc.compact_if_needed()
        self.assertTrue(report.compacted)
        self.assertEqual(report.before_total_bits, 4)
        self.assertEqual(report.after_live_bits, 2)
        self.assertEqual(report.reclaimed_tombstones, 2)
        self.assertEqual(self.svc.stats().tombstone_slots, 0)
        self.assertEqual({s.slot_id for s in self.svc.live_slots()}, {"S2", "S4"})

    def test_excluded_machines_filter_works_without_tombstoning(self) -> None:
        hits = self.svc.filter_slot_ids(
            FixtureBitmapQuery(required_probes=("PROBE_OMP60",), excluded_machines=("M2",))
        )
        self.assertEqual(hits, {"S1", "S3"})


if __name__ == "__main__":
    unittest.main()
