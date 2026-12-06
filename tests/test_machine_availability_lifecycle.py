"""Tests for M8 persistent machine availability: cross-generation locks, acceptance/resume, and staged routing."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from cnc_spindle_index.axis_spec_inverted import AxisSpecInvertedService
from cnc_spindle_index.core import CncWalStore
from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapSegService
from cnc_spindle_index.machine_availability import (
    AvailabilityError,
    MachineAvailabilityService,
)
from cnc_spindle_index.machining_slot_query import MachiningSlotQueryService, SlotSearchQuery
from cnc_spindle_index.server import CncWorkbenchEngine, create_http_server
from cnc_spindle_index.shop_index_receipt import ReceiptEventType


ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = ROOT / "configs"


def two_wcs() -> list[dict]:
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


def upsert(event_id: str, slot_id: str, machine_id: str, start: int, end: int, **overrides) -> dict:
    event = {
        "event_id": event_id,
        "op": "UPSERT_SLOT",
        "slot_id": slot_id,
        "machine_id": machine_id,
        "start_min": start,
        "end_min": end,
        "available_tools": 40,
        "spindle_load_pct": 30.0,
        "thermal_offset_um": 1.0,
        "recorded_at": "2026-12-05T00:00:00Z",
    }
    event.update(overrides)
    return event


def http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class PersistentStreamLockTests(unittest.TestCase):
    """Streaming LOCK_SPINDLE must be durable across batches and restarts."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "availability.db"
        self.engine = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.ep1 = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [
                    upsert("E1", "SLOT-A1", "WC-A", 0, 480),
                    upsert("E2", "SLOT-B1", "WC-B", 0, 480),
                ],
                "expected_revision": 0,
            }
        )
        self.lock_res = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [
                    {
                        "event_id": "E-LOCK-1",
                        "op": "LOCK_SPINDLE",
                        "slot_id": "",
                        "machine_id": "WC-A",
                        "recorded_at": "2026-12-05T02:00:00Z",
                    }
                ],
                "expected_revision": self.ep1["revision"],
            }
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_stream_lock_is_persisted_as_cross_generation_hold(self) -> None:
        self.assertEqual(self.lock_res["revision"], 2)
        self.assertEqual(self.lock_res["locked_machines"], ["WC-A"])
        self.assertIn("SLOT-A1", self.lock_res["canceled_slot_ids"])
        self.assertEqual(self.engine.wal_store.list_quarantined_machines(), {"WC-A"})
        locks = self.engine.availability_service.list_locks(active_only=True)
        self.assertEqual(len(locks), 1)
        self.assertEqual(locks[0]["lock_kind"], "STREAM_LOCK")
        self.assertEqual(locks[0]["source_ref"], "E-LOCK-1")
        self.assertEqual(locks[0]["epoch_id"], "EPOCH-0002")

    def test_search_recomputes_with_shared_availability_gate(self) -> None:
        res = self.engine.search_slots(
            {"query_id": "Q-AFTER-LOCK", "required_x_mm": 500.0, "top_k": 10,
             "expected_config_hash": self.lock_res["config_hash"]}
        )
        self.assertEqual({hit["machine_id"] for hit in res["hits"]}, {"WC-B"})
        self.assertEqual(res["total_candidates"], 1)

        # The pre-lock hash is stale after the availability transition -> 409-style error.
        with self.assertRaises(Exception) as ctx:
            self.engine.search_slots(
                {"query_id": "Q-STALE", "expected_config_hash": self.ep1["config_hash"]}
            )
        self.assertEqual(type(ctx.exception).__name__, "StaleEpochHashError")

    def test_lock_and_staging_survive_engine_restart(self) -> None:
        staged = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E-STG-1", "SLOT-A-NEW", "WC-A", 0, 240)],
                "expected_revision": self.lock_res["revision"],
            }
        )
        self.assertEqual(staged["staged_count"], 1)
        staging_id = staged["staged_schedules"][0]["staging_id"]

        # Simulate interruption recovery / process restart with a brand-new engine.
        restarted = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.assertEqual(restarted.wal_store.list_quarantined_machines(), {"WC-A"})
        self.assertEqual(restarted.availability_service.unavailable_machines(), frozenset({"WC-A"}))
        self.assertEqual(restarted.axis_service.stats().slot_count, 1)
        self.assertEqual(
            restarted.list_staged_schedules()["staged_schedules"][0]["staging_id"],
            staging_id,
        )

        # A later batch still cannot re-admit the locked machine without acceptance.
        later = restarted.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E-STG-2", "SLOT-A-LATER", "WC-A", 600, 720)],
                "expected_revision": staged["revision"],
            }
        )
        self.assertEqual(later["staged_count"], 1)
        search = restarted.search_slots(
            {"query_id": "Q-RESTART", "required_x_mm": 500.0, "top_k": 10,
             "expected_config_hash": later["config_hash"]}
        )
        self.assertEqual({hit["machine_id"] for hit in search["hits"]}, {"WC-B"})

    def test_staged_schedule_has_destination_in_response_and_receipt_credential(self) -> None:
        staged = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E-STG-TRACE", "SLOT-A-TRACE", "WC-A", 0, 240)],
                "expected_revision": self.lock_res["revision"],
            }
        )
        disposition = staged["staged_schedules"][0]
        self.assertEqual(disposition["status"], "STAGED")
        self.assertEqual(disposition["destination"], "STAGING_QUEUE")
        self.assertEqual(disposition["destination_ref"]["endpoint"], "/api/v1/cnc/slots/staging")
        self.assertEqual(disposition["receipt_id"], staged["receipt_id"])

        receipts = self.engine.receipt_service.list_receipts(event_type=ReceiptEventType.EPOCH_COMMIT)
        commit_receipt = next(r for r in receipts if r.receipt_id == staged["receipt_id"])
        traced = commit_receipt.payload["staged_schedules"]
        self.assertEqual(len(traced), 1)
        self.assertEqual(traced[0]["staging_id"], disposition["staging_id"])
        self.assertEqual(traced[0]["destination"], "STAGING_QUEUE")
        self.assertTrue(self.engine.receipt_service.verify_receipt_chain().valid)

        stored = self.engine.availability_service.list_staged(machine_id="WC-A")
        self.assertEqual(stored[0]["receipt_id"], staged["receipt_id"])
        self.assertEqual(stored[0]["destination"], "STAGING_QUEUE")


class AcceptanceResumeTests(unittest.TestCase):
    """Quarantine orders require a PASS maintenance acceptance before resuming."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "acceptance.db"
        self.engine = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.ep1 = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [
                    upsert("E1", "SLOT-A1", "WC-A", 0, 480),
                    upsert("E2", "SLOT-B1", "WC-B", 0, 480),
                ],
                "expected_revision": 0,
            }
        )
        self.ep2 = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E3", "SLOT-A2", "WC-A", 480, 960)],
                "expected_revision": self.ep1["revision"],
            }
        )
        self.rb = self.engine.rollback_spindle(
            {
                "machine_id": "WC-A",
                "fault_code": "SPINDLE_VIBRATION_ISO10816",
                "target_epoch_id": self.ep1["epoch_id"],
                "expected_revision": self.ep2["revision"],
            }
        )
        self.ticket_id = self.rb["quarantine_ticket"]["ticket_id"]
        self.staged = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E-REPAIR-JOB", "SLOT-A-REPAIR", "WC-A", 0, 480)],
                "expected_revision": self.rb["revision"],
            }
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_acceptance_validation_guards_ticket_linkage(self) -> None:
        with self.assertRaises(AvailabilityError) as ctx:
            self.engine.accept_machine(
                {"machine_id": "WC-A", "ticket_id": "QRT-NOPE", "result": "PASS"}
            )
        self.assertEqual(ctx.exception.code, "ACCEPTANCE_TICKET_NOT_FOUND")

        with self.assertRaises(AvailabilityError) as ctx2:
            self.engine.accept_machine(
                {"machine_id": "WC-B", "ticket_id": self.ticket_id, "result": "PASS"}
            )
        self.assertEqual(ctx2.exception.code, "ACCEPTANCE_MACHINE_MISMATCH")

        with self.assertRaises(AvailabilityError) as ctx3:
            self.engine.accept_machine({"machine_id": "WC-A", "result": "MAYBE"})
        self.assertEqual(ctx3.exception.code, "INVALID_ACCEPTANCE_RESULT")
        # Failed validations must not advance the revision.
        self.assertEqual(self.engine.epoch_service.current_meta()["revision"], self.staged["revision"])

    def test_fail_acceptance_keeps_machine_quarantined_and_records_credential(self) -> None:
        out = self.engine.accept_machine(
            {
                "machine_id": "WC-A",
                "ticket_id": self.ticket_id,
                "result": "FAIL",
                "inspector": "inspector-li",
                "note": "vibration still above threshold",
                "expected_revision": self.staged["revision"],
            }
        )
        self.assertFalse(out["resumed"])
        self.assertEqual(out["acceptance"]["result"], "FAIL")
        self.assertEqual(out["acceptance"]["inspector"], "inspector-li")
        self.assertIn("WC-A", out["remaining_unavailable_machines"])

        ticket = self.engine.availability_service.ledger.get_quarantine_ticket(self.ticket_id)
        self.assertEqual(int(ticket["active"]), 1)
        self.assertEqual(ticket["resume_acceptance_id"], None)

        acceptances = self.engine.availability_service.list_acceptances(machine_id="WC-A")
        self.assertEqual(len(acceptances), 1)
        self.assertEqual(acceptances[0]["result"], "FAIL")
        receipts = self.engine.receipt_service.list_receipts(
            event_type=ReceiptEventType.MACHINE_ACCEPTANCE
        )
        self.assertEqual(len(receipts), 1)
        self.assertTrue(self.engine.receipt_service.verify_receipt_chain().valid)

        # The staged schedule is still waiting and the machine still absent from search.
        pending = self.engine.availability_service.list_staged(machine_id="WC-A", status="STAGED")
        self.assertEqual(len(pending), 1)
        search = self.engine.search_slots(
            {"query_id": "Q-FAIL", "required_x_mm": 500.0, "top_k": 10}
        )
        self.assertEqual({h["machine_id"] for h in search["hits"]}, {"WC-B"})

    def test_pass_acceptance_closes_ticket_and_resumes_with_reconciled_staging(self) -> None:
        out = self.engine.accept_machine(
            {
                "machine_id": "WC-A",
                "ticket_id": self.ticket_id,
                "result": "PASS",
                "inspector": "inspector-wang",
                "checklist": {"vibration_mm_s": 1.1, "spindle_runout_um": 2.0},
                "note": "bearing replaced and run-in completed",
                "expected_revision": self.staged["revision"],
            }
        )
        self.assertTrue(out["resumed"])
        self.assertEqual(out["revision"], self.staged["revision"] + 1)
        self.assertEqual(out["released_ticket_ids"], [self.ticket_id])
        self.assertTrue(any(lock.startswith("LCK-") for lock in out["released_lock_ids"]))
        self.assertEqual(out["remaining_unavailable_machines"], [])

        ticket = self.engine.availability_service.ledger.get_quarantine_ticket(self.ticket_id)
        self.assertEqual(int(ticket["active"]), 0)
        self.assertEqual(ticket["resume_acceptance_id"], out["acceptance"]["acceptance_id"])
        self.assertIsNotNone(ticket["resumed_at"])

        reconciliation = out["reconciled_staged_schedules"]
        self.assertEqual(len(reconciliation), 1)
        self.assertEqual(reconciliation[0]["outcome"], "PROMOTED")
        self.assertEqual(reconciliation[0]["promoted_slot_id"], "SLOT-A-REPAIR")
        self.assertEqual(out["promoted_slot_ids"], ["SLOT-A-REPAIR"])

        # Retrieval recomputed on the new RESUMED hash and dispatches the repaired machine.
        search = self.engine.search_slots(
            {"query_id": "Q-RESUMED", "required_x_mm": 500.0, "top_k": 10,
             "expected_config_hash": out["config_hash"]}
        )
        machines = {(hit["machine_id"], hit["slot_id"]) for hit in search["hits"]}
        self.assertIn(("WC-A", "SLOT-A-REPAIR"), machines)
        self.assertIn(("WC-B", "SLOT-B1"), machines)

        # Resume credential is chained and carries the full destination/reconciliation trace.
        resume_receipts = self.engine.receipt_service.list_receipts(
            event_type=ReceiptEventType.MACHINE_RESUMED
        )
        self.assertEqual(len(resume_receipts), 1)
        self.assertEqual(resume_receipts[0].receipt_id, out["receipt_id"])
        payload = resume_receipts[0].payload
        self.assertEqual(payload["acceptance_id"], out["acceptance"]["acceptance_id"])
        self.assertEqual(payload["released_ticket_ids"], [self.ticket_id])
        self.assertEqual(len(payload["reconciled_staged_schedules"]), 1)
        self.assertTrue(self.engine.receipt_service.verify_receipt_chain().valid)

        # A new schedule for the now-accepted machine is admitted directly, not staged.
        after = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E-AFTER", "SLOT-A-AFTER", "WC-A", 960, 1080)],
                "expected_revision": out["revision"],
            }
        )
        self.assertEqual(after["staged_count"], 0)
        self.assertEqual(after["active_slot_count"], 3)

        # Replaying the same ticket acceptance is rejected because the order is closed.
        with self.assertRaises(AvailabilityError) as ctx:
            self.engine.accept_machine(
                {"machine_id": "WC-A", "ticket_id": self.ticket_id, "result": "PASS",
                 "expected_revision": after["revision"]}
            )
        self.assertEqual(ctx.exception.code, "ACCEPTANCE_TICKET_INACTIVE")


class StagingCollisionTests(unittest.TestCase):
    """At resume, staged windows are reconciled against committed/promised timelines."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "collision.db"
        self.engine = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.ep1 = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [upsert("E1", "SLOT-B1", "WC-B", 0, 480)],
                "expected_revision": 0,
            }
        )
        self.lock = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [
                    {"event_id": "E-LOCK", "op": "LOCK_SPINDLE", "slot_id": "",
                     "machine_id": "WC-A", "recorded_at": "2026-12-05T02:00:00Z"}
                ],
                "expected_revision": self.ep1["revision"],
            }
        )
        # S1 [0,240) and S3 [240,480) are adjacent; S2 [120,360) overlaps S1.
        self.staged = self.engine.commit_slots(
            {
                "workcenters": two_wcs(),
                "deltas": [
                    upsert("E-S1", "STG-S1", "WC-A", 0, 240),
                    upsert("E-S2", "STG-S2", "WC-A", 120, 360),
                    upsert("E-S3", "STG-S3", "WC-A", 240, 480),
                ],
                "expected_revision": self.lock["revision"],
            }
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_overlapping_staged_window_is_recorded_as_conflict_not_double_booked(self) -> None:
        out = self.engine.accept_machine(
            {"machine_id": "WC-A", "result": "PASS", "inspector": "wang",
             "expected_revision": self.staged["revision"]}
        )
        outcomes = {item["slot_id"]: item for item in out["reconciled_staged_schedules"]}
        self.assertEqual(outcomes["STG-S1"]["outcome"], "PROMOTED")
        self.assertEqual(outcomes["STG-S3"]["outcome"], "PROMOTED")
        conflict = outcomes["STG-S2"]
        self.assertEqual(conflict["outcome"], "CONFLICT")
        self.assertEqual(conflict["conflict_with_slot_id"], "STG-S1")
        self.assertEqual(conflict["conflict_window"], [0, 240])
        self.assertIn(self.staged["staged_schedules"][1]["staging_id"], out["conflicted_staging_ids"])

        # The rebuilt segment is overlap-free and contains only promoted slots.
        axis_ids = {slot.slot_id for slot in self.engine.axis_service.all_slots()}
        self.assertIn("STG-S1", axis_ids)
        self.assertIn("STG-S3", axis_ids)
        self.assertNotIn("STG-S2", axis_ids)

        stored = {s["slot_id"]: s for s in self.engine.availability_service.list_staged(machine_id="WC-A")}
        self.assertEqual(stored["STG-S2"]["status"], "CONFLICT")
        self.assertEqual(stored["STG-S2"]["conflict_with_slot_id"], "STG-S1")
        self.assertEqual(stored["STG-S1"]["status"], "PROMOTED")

        receipt = self.engine.receipt_service.list_receipts(event_type=ReceiptEventType.MACHINE_RESUMED)[0]
        conflict_staging_id = outcomes["STG-S2"]["staging_id"]
        self.assertIn(conflict_staging_id, receipt.payload["conflicted_staging_ids"])
        self.assertTrue(self.engine.receipt_service.verify_receipt_chain().valid)


class AdmissionPolicyAndQueryGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "policy.db"
        self.engine = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.ep1 = self.engine.commit_slots(
            {"workcenters": two_wcs(), "deltas": [upsert("E1", "A1", "WC-A", 0, 480)],
             "expected_revision": 0}
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_reject_policy_raises_structured_error_without_writing(self) -> None:
        self.engine.lock_machine({"machine_id": "WC-A", "reason_code": "MANUAL_LOCK",
                                  "expected_revision": self.ep1["revision"]})
        rev_before = self.engine.epoch_service.current_meta()["revision"]
        with self.assertRaises(AvailabilityError) as ctx:
            self.engine.commit_slots(
                {"workcenters": two_wcs(), "deltas": [upsert("E-X", "A-X", "WC-A", 0, 120)],
                 "unavailable_policy": "reject"}
            )
        self.assertEqual(ctx.exception.code, "MACHINE_UNAVAILABLE")
        self.assertIn("WC-A", ctx.exception.details["unavailable_machines"])
        self.assertEqual(
            ctx.exception.details["deferred_schedules"][0]["slot_id"], "A-X"
        )
        self.assertEqual(self.engine.epoch_service.current_meta()["revision"], rev_before)
        self.assertEqual(self.engine.availability_service.list_staged(machine_id="WC-A"), [])

        # Default stage policy still routes the schedule with a trace.
        staged = self.engine.commit_slots(
            {"workcenters": two_wcs(), "deltas": [upsert("E-X", "A-X", "WC-A", 0, 120)]}
        )
        self.assertEqual(staged["staged_count"], 1)

    def test_query_service_applies_injected_availability_provider(self) -> None:
        wal = CncWalStore(Path(self._tmp.name) / "gate.db")
        axis = AxisSpecInvertedService()
        bitmap = FixtureBitmapSegService()
        from cnc_spindle_index.mill_slot_stream.contracts import NormalizedSlotRecord

        record = NormalizedSlotRecord(
            slot_id="S-GATED", machine_id="WC-GATED", start_min=0, end_min=480,
            available_tools=40, spindle_load_pct=30.0, thermal_offset_um=1.0,
            active_fixtures=("ZERO_POINT_96",), active_probes=("PROBE_OMP60",),
            x_travel_mm=650.0, y_travel_mm=520.0, z_travel_mm=475.0, a_tilt_deg=110.0,
            c_rotary_deg=360.0, max_rpm=20000, repeat_pos_um=4.0, tool_capacity=60,
            recorded_at="2026-12-05T00:00:00Z",
        )
        axis.rebuild_segment([record], "EPOCH-0001", 1, "hash-gate")
        bitmap.rebuild_from_slots([record])
        availability = MachineAvailabilityService(wal)

        gated = MachiningSlotQueryService(axis, bitmap, availability_provider=lambda: frozenset({"WC-GATED"}))
        gated.refresh_epoch_binding("EPOCH-0001", 1, "hash-gate")
        response = gated.search_single(SlotSearchQuery(query_id="Q-GATE", required_x_mm=500.0))
        self.assertEqual(response.total_candidates, 0)
        self.assertEqual(response.degraded_reason, "NO_MATCHING_SLOTS")

        open_gate = MachiningSlotQueryService(axis, bitmap, availability_provider=lambda: frozenset())
        open_gate.refresh_epoch_binding("EPOCH-0001", 1, "hash-gate")
        response_open = open_gate.search_single(SlotSearchQuery(query_id="Q-OPEN", required_x_mm=500.0))
        self.assertEqual(len(response_open.hits), 1)


class HttpAvailabilityLifecycleTests(unittest.TestCase):
    """HTTP end-to-end for the new availability routes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "http_availability.db"
        self.engine = CncWorkbenchEngine(db_path=self.db, config_dir=CONFIG_DIR)
        self.server = create_http_server("127.0.0.1", 0, self.engine)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self._tmp.cleanup()

    def test_http_lock_staging_acceptance_lifecycle(self) -> None:
        st, ep1 = http_json(
            f"{self.base}/api/v1/cnc/slots/commit",
            method="POST",
            payload={"workcenters": two_wcs(), "deltas": [upsert("E1", "A1", "WC-A", 0, 480)],
                     "expected_revision": 0},
        )
        self.assertEqual(st, 200, ep1)

        st, routes = http_json(f"{self.base}/routes")
        self.assertEqual(st, 200)
        self.assertEqual(len(routes["routes"]), 6)
        extended_paths = {r["path"] for r in routes["extended_routes"]}
        self.assertIn("/api/v1/cnc/spindle/acceptance", extended_paths)
        self.assertIn("/api/v1/cnc/machines/availability", extended_paths)

        st, lock = http_json(
            f"{self.base}/api/v1/cnc/slots/commit",
            method="POST",
            payload={"workcenters": two_wcs(),
                     "deltas": [{"event_id": "E-LOCK", "op": "LOCK_SPINDLE", "slot_id": "",
                                 "machine_id": "WC-A", "recorded_at": "2026-12-05T02:00:00Z"}],
                     "expected_revision": ep1["revision"]},
        )
        self.assertEqual(st, 200, lock)

        st, avail = http_json(f"{self.base}/api/v1/cnc/machines/availability")
        self.assertEqual(st, 200)
        self.assertIn("WC-A", avail["unavailable_machines"])
        self.assertEqual(avail["active_lock_count"], 1)

        st, committed = http_json(
            f"{self.base}/api/v1/cnc/slots/commit",
            method="POST",
            payload={"workcenters": two_wcs(), "deltas": [upsert("E-STG", "A-STG", "WC-A", 0, 240)],
                     "expected_revision": lock["revision"]},
        )
        self.assertEqual(st, 200, committed)
        self.assertEqual(committed["staged_count"], 1)
        staging_id = committed["staged_schedules"][0]["staging_id"]

        st, staging = http_json(f"{self.base}/api/v1/cnc/slots/staging?machine_id=WC-A")
        self.assertEqual(st, 200)
        self.assertEqual(staging["count"], 1)
        self.assertEqual(staging["staged_schedules"][0]["staging_id"], staging_id)

        st, rejected = http_json(
            f"{self.base}/api/v1/cnc/slots/commit",
            method="POST",
            payload={"workcenters": two_wcs(), "deltas": [upsert("E-REJ", "A-REJ", "WC-A", 300, 420)],
                     "unavailable_policy": "reject"},
        )
        self.assertEqual(st, 422)
        self.assertEqual(rejected["code"], "MACHINE_UNAVAILABLE")
        self.assertIn("details", rejected)

        st, accepted = http_json(
            f"{self.base}/api/v1/cnc/spindle/acceptance",
            method="POST",
            payload={"machine_id": "WC-A", "result": "PASS", "inspector": "http-wang",
                     "expected_revision": committed["revision"]},
        )
        self.assertEqual(st, 200, accepted)
        self.assertTrue(accepted["resumed"])
        self.assertEqual(accepted["reconciled_staged_schedules"][0]["outcome"], "PROMOTED")

        st, search = http_json(
            f"{self.base}/api/v1/cnc/slots/search",
            method="POST",
            payload={"query_id": "Q-HTTP-RESUME", "required_x_mm": 500.0,
                     "expected_config_hash": accepted["config_hash"]},
        )
        self.assertEqual(st, 200)
        self.assertIn("WC-A", {h["machine_id"] for h in search["hits"]})

        st, health = http_json(f"{self.base}/healthz")
        self.assertEqual(st, 200)
        self.assertEqual(health["unavailable_machines"], [])
        self.assertEqual(health["staged_schedule_count"], 0)

    def test_http_rollback_ticket_acceptance_flow(self) -> None:
        http_json(
            f"{self.base}/api/v1/cnc/slots/commit",
            method="POST",
            payload={"workcenters": two_wcs(),
                     "deltas": [upsert("E1", "A1", "WC-A", 0, 480), upsert("E2", "B1", "WC-B", 0, 480)],
                     "expected_revision": 0},
        )
        st, rb = http_json(
            f"{self.base}/api/v1/cnc/spindle/rollback",
            method="POST",
            payload={"machine_id": "WC-A", "fault_code": "TOOL_MAGAZINE_JAM",
                     "target_epoch_id": "EPOCH-0001"},
        )
        self.assertEqual(st, 200, rb)
        ticket_id = rb["quarantine_ticket"]["ticket_id"]

        st, quar = http_json(f"{self.base}/api/v1/cnc/spindle/quarantine")
        self.assertEqual(st, 200)
        self.assertEqual(quar["ticket_count"], 1)
        self.assertEqual(quar["tickets"][0]["ticket_id"], ticket_id)

        st, acc = http_json(
            f"{self.base}/api/v1/cnc/machines/acceptance",
            method="POST",
            payload={"machine_id": "WC-A", "ticket_id": ticket_id, "result": "PASS"},
        )
        self.assertEqual(st, 200, acc)
        self.assertTrue(acc["resumed"])
        self.assertEqual(acc["released_ticket_ids"], [ticket_id])

        st, quar_after = http_json(f"{self.base}/api/v1/cnc/spindle/quarantine")
        self.assertEqual(quar_after["ticket_count"], 0)


if __name__ == "__main__":
    unittest.main()
