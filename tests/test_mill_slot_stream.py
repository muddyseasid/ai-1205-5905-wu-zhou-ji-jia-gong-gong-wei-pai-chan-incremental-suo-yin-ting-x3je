"""Independent unit tests for M1 mill_slot_stream (including )."""

from __future__ import annotations

import unittest

from cnc_spindle_index.mill_slot_stream import (
    DeltaOp,
    MillSlotStreamService,
    StreamValidationError,
)


def _sample_workcenters() -> list[dict]:
    return [
        {
            "machine_id": "WC-5X-DMU50-01",
            "model": "DMG MORI DMU 50",
            "bay": "BAY-A1",
            "spindle_taper": "HSK-A63",
            "x_travel_mm": 650.0,
            "y_travel_mm": 520.0,
            "z_travel_mm": 475.0,
            "a_tilt_deg": 110.0,
            "c_rotary_deg": 360.0,
            "max_rpm": 20000,
            "repeat_pos_um": 4.0,
            "tool_capacity": 60,
            "fixtures": ["ZERO_POINT_96"],
            "probes": ["PROBE_OMP60"],
        }
    ]


class TestMillSlotStream(unittest.TestCase):
    """Tests for 5-axis workcenter parsing and half-open [start, end) delta ingestion."""

    def setUp(self) -> None:
        self.svc = MillSlotStreamService()
        self.wcs = self.svc.load_workcenters(_sample_workcenters())

    def test_load_workcenters_preserves_kinematic_limits(self) -> None:
        wc = self.wcs["WC-5X-DMU50-01"]
        self.assertEqual(wc.max_rpm, 20000)
        self.assertEqual(wc.tool_capacity, 60)
        self.assertAlmostEqual(wc.repeat_pos_um, 4.0)

    def test_half_open_adjacent_windows_do_not_collide(self) -> None:
        """Half-open shift boundaries [0, 480) and [480, 960) are disjoint."""
        self.assertFalse(self.svc.check_windows_overlap(0, 480, 480, 960))
        self.assertTrue(self.svc.check_windows_overlap(0, 481, 480, 960))

        events = [
            {
                "event_id": "E1",
                "op": "UPSERT_SLOT",
                "slot_id": "S1",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 0,
                "end_min": 480,
                "available_tools": 40,
                "spindle_load_pct": 35.0,
                "thermal_offset_um": 1.2,
                "recorded_at": "2026-12-05T00:00:00Z",
            },
            {
                "event_id": "E2",
                "op": "UPSERT_SLOT",
                "slot_id": "S2",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 480,
                "end_min": 960,
                "available_tools": 42,
                "spindle_load_pct": 30.0,
                "thermal_offset_um": 1.1,
                "recorded_at": "2026-12-05T00:01:00Z",
            },
        ]
        batch = self.svc.ingest_deltas(events, self.wcs, strict=True)
        self.assertEqual(len(batch.accepted), 2)
        self.assertEqual(len(batch.rejected), 0)

    def test_rejects_zero_duration_and_inverted_windows(self) -> None:
        """Reject [720, 720) zero-length and [900, 600) inverted half-open windows."""
        dirty = [
            {
                "event_id": "E-ZERO",
                "op": "UPSERT_SLOT",
                "slot_id": "S-ZERO",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 720,
                "end_min": 720,
                "available_tools": 10,
                "spindle_load_pct": 20.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:00:00Z",
            },
            {
                "event_id": "E-INV",
                "op": "UPSERT_SLOT",
                "slot_id": "S-INV",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 900,
                "end_min": 600,
                "available_tools": 10,
                "spindle_load_pct": 20.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:01:00Z",
            },
        ]
        batch = self.svc.ingest_deltas(dirty, self.wcs, strict=False)
        self.assertEqual(len(batch.accepted), 0)
        self.assertEqual([r.code for r in batch.rejected], ["HALF_OPEN_EMPTY_WINDOW", "HALF_OPEN_INVERTED_WINDOW"])

        with self.assertRaises(StreamValidationError):
            self.svc.ingest_deltas([dirty[0]], self.wcs, strict=True)

    def test_rejects_tool_capacity_overflow_and_invalid_load(self) -> None:
        dirty = [
            {
                "event_id": "E-TOOLS",
                "op": "UPSERT_SLOT",
                "slot_id": "S-TOOLS",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 0,
                "end_min": 120,
                "available_tools": 99,
                "spindle_load_pct": 40.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:00:00Z",
            },
            {
                "event_id": "E-LOAD",
                "op": "UPSERT_SLOT",
                "slot_id": "S-LOAD",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 0,
                "end_min": 120,
                "available_tools": 10,
                "spindle_load_pct": 115.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:00:00Z",
            },
        ]
        batch = self.svc.ingest_deltas(dirty, self.wcs, strict=False)
        self.assertEqual([r.code for r in batch.rejected], ["TOOL_CAPACITY_EXCEEDED", "INVALID_SPINDLE_LOAD"])

    def test_deduplicates_identical_event_ids(self) -> None:
        ev = {
            "event_id": "E-DUP",
            "op": "UPSERT_SLOT",
            "slot_id": "S-DUP",
            "machine_id": "WC-5X-DMU50-01",
            "start_min": 0,
            "end_min": 240,
            "available_tools": 30,
            "spindle_load_pct": 32.0,
            "thermal_offset_um": 1.4,
            "recorded_at": "2026-12-05T01:00:00Z",
        }
        batch = self.svc.ingest_deltas([ev, dict(ev)], self.wcs)
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.deduplicated_ids, ("E-DUP",))

    def test_apply_deltas_cancel_and_lock_spindle(self) -> None:
        events = [
            {
                "event_id": "E1",
                "op": "UPSERT_SLOT",
                "slot_id": "S1",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 0,
                "end_min": 240,
                "available_tools": 30,
                "spindle_load_pct": 30.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:00:00Z",
            },
            {
                "event_id": "E2",
                "op": "UPSERT_SLOT",
                "slot_id": "S2",
                "machine_id": "WC-5X-DMU50-01",
                "start_min": 240,
                "end_min": 480,
                "available_tools": 32,
                "spindle_load_pct": 35.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:01:00Z",
            },
            {
                "event_id": "E3",
                "op": "CANCEL_SLOT",
                "slot_id": "S1",
                "machine_id": "WC-5X-DMU50-01",
                "recorded_at": "2026-12-05T01:02:00Z",
            },
        ]
        batch = self.svc.ingest_deltas(events, self.wcs)
        next_slots, canceled, locked = self.svc.apply_deltas_to_state({}, batch, self.wcs)
        self.assertEqual(list(next_slots.keys()), ["S2"])
        self.assertEqual(canceled, ["S1"])
        self.assertEqual(locked, set())

        lock_batch = self.svc.ingest_deltas(
            [
                {
                    "event_id": "E4",
                    "op": "LOCK_SPINDLE",
                    "slot_id": "",
                    "machine_id": "WC-5X-DMU50-01",
                    "recorded_at": "2026-12-05T01:05:00Z",
                }
            ],
            self.wcs,
        )
        after_lock, canceled2, locked2 = self.svc.apply_deltas_to_state(next_slots, lock_batch, self.wcs)
        self.assertEqual(after_lock, {})
        self.assertEqual(canceled2, ["S2"])
        self.assertEqual(locked2, {"WC-5X-DMU50-01"})

    def test_slot_roundtrip_serialization_and_reconstruction(self) -> None:
        batch = self.svc.ingest_deltas(
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "S1",
                    "machine_id": "WC-5X-DMU50-01",
                    "start_min": 60,
                    "end_min": 300,
                    "available_tools": 25,
                    "spindle_load_pct": 22.5,
                    "thermal_offset_um": 0.8,
                    "recorded_at": "2026-12-05T01:00:00+08:00",
                }
            ],
            self.wcs,
        )
        slots, _, _ = self.svc.apply_deltas_to_state({}, batch, self.wcs)
        raw = [slots["S1"].to_dict()]
        restored = self.svc.reconstruct_slots(raw)
        self.assertEqual(restored["S1"].recorded_at, "2026-12-04T17:00:00Z")
        self.assertEqual(restored["S1"].active_fixtures, ("ZERO_POINT_96",))


if __name__ == "__main__":
    unittest.main()
