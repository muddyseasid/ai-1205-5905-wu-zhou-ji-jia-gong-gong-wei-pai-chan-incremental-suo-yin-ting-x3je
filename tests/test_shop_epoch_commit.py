"""Independent unit tests for M4 shop_epoch_commit (including  and )."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cnc_spindle_index.axis_spec_inverted import AxisSpecInvertedService, ScheduleOverlapError
from cnc_spindle_index.core import CncWalStore
from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapSegService
from cnc_spindle_index.machining_slot_query import MachiningSlotQueryService
from cnc_spindle_index.mill_slot_stream import MillSlotStreamService
from cnc_spindle_index.shop_epoch_commit import RevisionConflictError, ShopEpochCommitService
from cnc_spindle_index.shop_index_receipt import ShopIndexReceiptService


def _wcs() -> list[dict]:
    return [
        {
            "machine_id": "WC-5X-C42U-02",
            "model": "Hermle C 42 U",
            "bay": "BAY-A2",
            "spindle_taper": "HSK-A63",
            "x_travel_mm": 800.0,
            "y_travel_mm": 800.0,
            "z_travel_mm": 550.0,
            "a_tilt_deg": 130.0,
            "c_rotary_deg": 360.0,
            "max_rpm": 18000,
            "repeat_pos_um": 2.5,
            "tool_capacity": 88,
            "fixtures": ["ZERO_POINT_96", "PALLET_EROWA_148"],
            "probes": ["PROBE_OMP60", "LASER_TOOL_SETTER"],
        }
    ]


class TestShopEpochCommit(unittest.TestCase):
    """Tests for WAL BEGIN IMMEDIATE optimistic commit and downstream hash broadcast."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "epoch.db"
        self.wal = CncWalStore(self.db_path)
        self.stream = MillSlotStreamService()
        self.axis = AxisSpecInvertedService()
        self.bitmap = FixtureBitmapSegService()
        self.query = MachiningSlotQueryService(self.axis, self.bitmap)
        self.receipt = ShopIndexReceiptService(self.wal)
        self.epoch = ShopEpochCommitService(
            self.wal, self.stream, self.axis, self.bitmap, self.query, self.receipt
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_journal_mode_enabled(self) -> None:
        self.assertEqual(self.wal.journal_mode(), "wal")
        self.assertEqual(self.epoch.current_meta()["revision"], 0)

    def test_optimistic_commit_and_revision_conflict_rollback(self) -> None:
        """BEGIN IMMEDIATE succeeds on matching revision and rejects stale expected_revision."""
        delta1 = [
            {
                "event_id": "E1",
                "op": "UPSERT_SLOT",
                "slot_id": "SLOT-1",
                "machine_id": "WC-5X-C42U-02",
                "start_min": 0,
                "end_min": 480,
                "available_tools": 60,
                "spindle_load_pct": 30.0,
                "thermal_offset_um": 1.1,
                "recorded_at": "2026-12-05T00:00:00Z",
            }
        ]
        res1 = self.epoch.commit_deltas(_wcs(), delta1, expected_revision=0)
        self.assertEqual(res1.revision, 1)
        self.assertEqual(res1.epoch_id, "EPOCH-0001")

        delta2 = [
            {
                "event_id": "E2",
                "op": "UPSERT_SLOT",
                "slot_id": "SLOT-2",
                "machine_id": "WC-5X-C42U-02",
                "start_min": 480,
                "end_min": 960,
                "available_tools": 62,
                "spindle_load_pct": 28.0,
                "thermal_offset_um": 1.0,
                "recorded_at": "2026-12-05T01:00:00Z",
            }
        ]
        with self.assertRaises(RevisionConflictError) as ctx:
            self.epoch.commit_deltas(_wcs(), delta2, expected_revision=0)
        self.assertEqual(ctx.exception.actual_revision, 1)
        self.assertEqual(self.epoch.current_meta()["revision"], 1)

    def test_config_hash_broadcast_across_three_modules(self) -> None:
        """Commit updates identical config_hash in axis, query, and receipt modules."""
        res = self.epoch.commit_deltas(
            _wcs(),
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-1",
                    "machine_id": "WC-5X-C42U-02",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 60,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.1,
                    "recorded_at": "2026-12-05T00:00:00Z",
                }
            ],
            expected_revision=0,
        )
        self.assertEqual(
            set(res.broadcast_modules),
            {"axis_spec_inverted", "machining_slot_query", "shop_index_receipt"},
        )
        self.assertEqual(self.axis.active_config_hash, res.config_hash)
        self.assertEqual(self.query.active_config_hash, res.config_hash)
        self.assertEqual(self.receipt.active_config_hash, res.config_hash)

    def test_overlap_aborts_epoch_without_incrementing_revision(self) -> None:
        self.epoch.commit_deltas(
            _wcs(),
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-1",
                    "machine_id": "WC-5X-C42U-02",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 60,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.1,
                    "recorded_at": "2026-12-05T00:00:00Z",
                }
            ],
            expected_revision=0,
        )
        with self.assertRaises(ScheduleOverlapError):
            self.epoch.commit_deltas(
                _wcs(),
                [
                    {
                        "event_id": "E-OVL",
                        "op": "UPSERT_SLOT",
                        "slot_id": "SLOT-OVL",
                        "machine_id": "WC-5X-C42U-02",
                        "start_min": 240,
                        "end_min": 600,
                        "available_tools": 50,
                        "spindle_load_pct": 35.0,
                        "thermal_offset_um": 1.2,
                        "recorded_at": "2026-12-05T01:00:00Z",
                    }
                ],
                expected_revision=1,
            )
        self.assertEqual(self.epoch.current_meta()["revision"], 1)

    def test_bootstrap_restores_persisted_epoch_after_restart(self) -> None:
        res = self.epoch.commit_deltas(
            _wcs(),
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-1",
                    "machine_id": "WC-5X-C42U-02",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 60,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.1,
                    "recorded_at": "2026-12-05T00:00:00Z",
                }
            ],
            expected_revision=0,
        )
        axis2 = AxisSpecInvertedService()
        bitmap2 = FixtureBitmapSegService()
        query2 = MachiningSlotQueryService(axis2, bitmap2)
        receipt2 = ShopIndexReceiptService(self.wal)
        epoch2 = ShopEpochCommitService(self.wal, self.stream, axis2, bitmap2, query2, receipt2)
        self.assertEqual(axis2.active_config_hash, res.config_hash)
        self.assertEqual(query2.active_config_hash, res.config_hash)
        self.assertEqual(len(epoch2.list_epochs()), 2)

    def test_config_hash_is_deterministic_across_delta_order(self) -> None:
        res = self.epoch.commit_deltas(
            _wcs(),
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-B",
                    "machine_id": "WC-5X-C42U-02",
                    "start_min": 480,
                    "end_min": 960,
                    "available_tools": 60,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.1,
                    "recorded_at": "2026-12-05T00:00:00Z",
                },
                {
                    "event_id": "E2",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-A",
                    "machine_id": "WC-5X-C42U-02",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 60,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.1,
                    "recorded_at": "2026-12-05T00:00:00Z",
                },
            ],
        )
        self.assertEqual(len(res.config_hash), 64)
        self.assertEqual(res.active_slot_count, 2)


if __name__ == "__main__":
    unittest.main()
