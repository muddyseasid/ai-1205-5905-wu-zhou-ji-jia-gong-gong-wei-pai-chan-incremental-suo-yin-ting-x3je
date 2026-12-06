"""Independent unit tests for M5 spindle_fault_rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cnc_spindle_index.axis_spec_inverted import AxisSpecInvertedService
from cnc_spindle_index.core import CncWalStore
from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapSegService
from cnc_spindle_index.machining_slot_query import MachiningSlotQueryService
from cnc_spindle_index.mill_slot_stream import MillSlotStreamService
from cnc_spindle_index.shop_epoch_commit import RevisionConflictError, ShopEpochCommitService
from cnc_spindle_index.shop_index_receipt import ReceiptEventType, ShopIndexReceiptService
from cnc_spindle_index.spindle_fault_rollback import (
    SpindleFaultAlarm,
    SpindleFaultRollbackService,
    SpindleRollbackError,
)


def _two_wcs() -> list[dict]:
    return [
        {
            "machine_id": "WC-A",
            "model": "DMU 50",
            "bay": "A1",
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
        },
        {
            "machine_id": "WC-B",
            "model": "Hermle C 42 U",
            "bay": "A2",
            "spindle_taper": "HSK-A63",
            "x_travel_mm": 800.0,
            "y_travel_mm": 800.0,
            "z_travel_mm": 550.0,
            "a_tilt_deg": 130.0,
            "c_rotary_deg": 360.0,
            "max_rpm": 18000,
            "repeat_pos_um": 2.5,
            "tool_capacity": 88,
            "fixtures": ["ZERO_POINT_96"],
            "probes": ["PROBE_OMP60"],
        },
    ]


class TestSpindleFaultRollback(unittest.TestCase):
    """Tests for spindle alarm quarantine, healthy epoch rollback, and fault guards."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.wal = CncWalStore(Path(self._tmp.name) / "rollback.db")
        self.stream = MillSlotStreamService()
        self.axis = AxisSpecInvertedService()
        self.bitmap = FixtureBitmapSegService()
        self.query = MachiningSlotQueryService(self.axis, self.bitmap)
        self.receipt = ShopIndexReceiptService(self.wal)
        self.epoch = ShopEpochCommitService(
            self.wal, self.stream, self.axis, self.bitmap, self.query, self.receipt
        )
        self.rollback = SpindleFaultRollbackService(
            self.wal, self.stream, self.bitmap, self.epoch
        )

        self.ep1 = self.epoch.commit_deltas(
            _two_wcs(),
            [
                {
                    "event_id": "E1",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-A1",
                    "machine_id": "WC-A",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 40,
                    "spindle_load_pct": 30.0,
                    "thermal_offset_um": 1.0,
                    "recorded_at": "2026-12-05T00:00:00Z",
                },
                {
                    "event_id": "E2",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-B1",
                    "machine_id": "WC-B",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 60,
                    "spindle_load_pct": 25.0,
                    "thermal_offset_um": 0.9,
                    "recorded_at": "2026-12-05T00:01:00Z",
                },
            ],
            expected_revision=0,
        )
        self.ep2 = self.epoch.commit_deltas(
            _two_wcs(),
            [
                {
                    "event_id": "E3",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-A2",
                    "machine_id": "WC-A",
                    "start_min": 480,
                    "end_min": 960,
                    "available_tools": 45,
                    "spindle_load_pct": 32.0,
                    "thermal_offset_um": 1.2,
                    "recorded_at": "2026-12-05T01:00:00Z",
                }
            ],
            expected_revision=self.ep1.revision,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_rollback_quarantines_faulted_machine_and_evicts_its_slots(self) -> None:
        res = self.rollback.rollback_on_fault(
            SpindleFaultAlarm(
                machine_id="WC-A",
                fault_code="SPINDLE_VIBRATION_ISO10816",
                vibration_mm_s=5.1,
                target_epoch_id=self.ep1.epoch_id,
            )
        )
        self.assertEqual(res.rolled_back_to_epoch, self.ep1.epoch_id)
        self.assertEqual(res.quarantine_ticket.severity, "CRITICAL")
        self.assertEqual(res.evicted_slot_ids, ("SLOT-A1",))
        self.assertEqual([s.slot_id for s in self.axis.all_slots()], ["SLOT-B1"])

    def test_rollback_syncs_config_hash_and_issues_rollback_receipt(self) -> None:
        res = self.rollback.rollback_on_fault(
            SpindleFaultAlarm(
                machine_id="WC-A",
                fault_code="TOOL_MAGAZINE_JAM",
                target_epoch_id=self.ep1.epoch_id,
            )
        )
        self.assertEqual(self.axis.active_config_hash, res.config_hash)
        self.assertEqual(self.query.active_config_hash, res.config_hash)
        self.assertEqual(self.receipt.active_config_hash, res.config_hash)
        rb_receipts = self.receipt.list_receipts(event_type=ReceiptEventType.SPINDLE_ROLLBACK)
        self.assertEqual(len(rb_receipts), 1)
        self.assertEqual(rb_receipts[0].receipt_id, res.receipt_id)

    def test_rollback_without_explicit_target_picks_prior_healthy_epoch(self) -> None:
        res = self.rollback.rollback_on_fault(
            SpindleFaultAlarm(machine_id="WC-A", fault_code="THERMAL_DRIFT_EXCEEDED")
        )
        self.assertEqual(res.rolled_back_to_epoch, self.ep1.epoch_id)
        self.assertEqual(res.revision, 3)

    def test_unknown_fault_code_rejected_cleanly(self) -> None:
        with self.assertRaises(SpindleRollbackError) as ctx:
            self.rollback.rollback_on_fault(
                SpindleFaultAlarm(machine_id="WC-A", fault_code="UNKNOWN_CODE")
            )
        self.assertEqual(ctx.exception.code, "UNKNOWN_FAULT_CODE")
        self.assertEqual(self.epoch.current_meta()["revision"], 2)

    def test_missing_target_epoch_rejected_cleanly(self) -> None:
        with self.assertRaises(SpindleRollbackError) as ctx:
            self.rollback.rollback_on_fault(
                SpindleFaultAlarm(
                    machine_id="WC-A",
                    fault_code="AXIS_SERVO_FOLLOWING_ERR",
                    target_epoch_id="EPOCH-9999",
                )
            )
        self.assertEqual(ctx.exception.code, "TARGET_EPOCH_NOT_FOUND")

    def test_stale_expected_revision_on_rollback_raises_conflict(self) -> None:
        with self.assertRaises(RevisionConflictError):
            self.rollback.rollback_on_fault(
                SpindleFaultAlarm(
                    machine_id="WC-A",
                    fault_code="SPINDLE_VIBRATION_ISO10816",
                    target_epoch_id=self.ep1.epoch_id,
                    expected_revision=0,
                )
            )
        self.assertEqual(self.rollback.summary()["active_quarantine_count"], 0)

    def test_subsequent_epoch_commit_keeps_quarantined_machine_isolated(self) -> None:
        self.rollback.rollback_on_fault(
            SpindleFaultAlarm(
                machine_id="WC-A",
                fault_code="SPINDLE_VIBRATION_ISO10816",
                target_epoch_id=self.ep1.epoch_id,
            )
        )
        res3 = self.epoch.commit_deltas(
            _two_wcs(),
            [
                {
                    "event_id": "E4",
                    "op": "UPSERT_SLOT",
                    "slot_id": "SLOT-A3",
                    "machine_id": "WC-A",
                    "start_min": 0,
                    "end_min": 480,
                    "available_tools": 40,
                    "spindle_load_pct": 25.0,
                    "thermal_offset_um": 1.0,
                    "recorded_at": "2026-12-05T02:00:00Z",
                }
            ],
        )
        self.assertEqual(res3.active_slot_count, 1)
        self.assertEqual([s.machine_id for s in self.axis.all_slots()], ["WC-B"])


if __name__ == "__main__":
    unittest.main()
