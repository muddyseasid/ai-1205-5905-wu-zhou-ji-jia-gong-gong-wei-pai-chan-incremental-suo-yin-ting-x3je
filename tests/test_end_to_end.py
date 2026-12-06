"""End-to-end integration tests for CLI, HTTP API server, WAL, and cross-module TRAPs."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from cnc_spindle_index.cli import main as cli_main, run_degraded, run_demo
from cnc_spindle_index.server import CncWorkbenchEngine, create_http_server


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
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


class TestEndToEnd(unittest.TestCase):
    """Full-stack verification across CLI, ThreadingHTTPServer, SQLite WAL, and 7 subsystems."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(__file__).resolve().parents[1]
        self.workcenters = json.loads((self.root / "sample_data/cnc_workcenters.json").read_text(encoding="utf-8"))
        self.deltas_doc = json.loads(
            (self.root / "sample_data/spindle_schedule_deltas.json").read_text(encoding="utf-8")
        )
        self.dirty_doc = json.loads((self.root / "sample_data/dirty_cnc_events.json").read_text(encoding="utf-8"))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_returns_valid_rollback_and_synced_hashes(self) -> None:
        out = run_demo()
        self.assertEqual(out["mode"], "demo")
        self.assertEqual(out["journal_mode"], "wal")
        self.assertEqual(out["epoch_1"]["revision"], 1)
        self.assertEqual(out["epoch_2"]["revision"], 2)
        self.assertEqual(out["rollback"]["revision"], 3)
        self.assertTrue(out["receipt_chain"]["valid"])
        hashes = out["synced_hashes"]
        self.assertEqual(hashes["axis_spec_inverted"], hashes["machining_slot_query"])
        self.assertEqual(hashes["machining_slot_query"], hashes["shop_index_receipt"])

    def test_cli_degraded_exercises_all_guards_safely(self) -> None:
        out = run_degraded()
        self.assertEqual(out["mode"], "degraded")
        self.assertEqual(len(out["rejected_malformed_windows"]), 3)
        self.assertIn("Overlapping schedule slots", out["overlap_guard"])
        self.assertIn("revision conflict", out["optimistic_lock_guard"])
        self.assertIn("stale epoch config_hash", out["stale_hash_guard"])
        self.assertEqual(out["welford_constant_zscores"], [0.0, 0.0, 0.0])
        self.assertAlmostEqual(out["welford_large_offset_variance"], 0.02 / 3.0, places=5)
        self.assertEqual(out["empty_hit_response"]["degraded_reason"], "NO_MATCHING_SLOTS")
        self.assertTrue(out["batch_single_invariance_ok"])

    def test_cli_entrypoint_commit_epoch_and_rollback_spindle_subcommands(self) -> None:
        db = Path(self._tmp.name) / "cli_sub.db"
        rc1 = cli_main(
            [
                "commit-epoch",
                "--db",
                str(db),
                "--workcenters",
                str(self.root / "sample_data/cnc_workcenters.json"),
                "--deltas",
                str(self.root / "sample_data/spindle_schedule_deltas.json"),
                "--expected-revision",
                "0",
            ]
        )
        self.assertEqual(rc1, 0)
        rc2 = cli_main(
            [
                "rollback-spindle",
                "--db",
                str(db),
                "--machine-id",
                "WC-5X-DMU50-01",
                "--fault-code",
                "SPINDLE_VIBRATION_ISO10816",
                "--target-epoch",
                "EPOCH-0001",
            ]
        )
        self.assertEqual(rc2, 0)

    def test_live_http_server_full_lifecycle_on_ephemeral_port(self) -> None:
        db = Path(self._tmp.name) / "http_e2e.db"
        engine = CncWorkbenchEngine(db_path=db, config_dir=self.root / "configs")
        server = create_http_server("127.0.0.1", 0, engine)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            st, health = _http_json(f"{base}/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["journal_mode"], "wal")

            st, routes = _http_json(f"{base}/routes")
            self.assertEqual(st, 200)
            self.assertEqual(len(routes["routes"]), 6)

            st, ep1 = _http_json(
                f"{base}/api/v1/cnc/slots/commit",
                method="POST",
                payload={
                    "workcenters": self.workcenters,
                    "deltas": self.deltas_doc["epoch_1_deltas"],
                    "expected_revision": 0,
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(ep1["revision"], 1)

            #  conflict via HTTP 409
            st_conflict, _ = _http_json(
                f"{base}/api/v1/cnc/slots/commit",
                method="POST",
                payload={
                    "workcenters": self.workcenters,
                    "deltas": self.deltas_doc["epoch_2_deltas"],
                    "expected_revision": 0,
                },
            )
            self.assertEqual(st_conflict, 409)

            # Search with active config_hash
            st_search, search_res = _http_json(
                f"{base}/api/v1/cnc/slots/search",
                method="POST",
                payload={
                    "query_id": "Q-HTTP-1",
                    "required_x_mm": 550.0,
                    "required_rpm": 15000,
                    "required_fixtures": ["ZERO_POINT_96"],
                    "required_probes": ["PROBE_OMP60"],
                    "expected_config_hash": ep1["config_hash"],
                    "top_k": 3,
                },
            )
            self.assertEqual(st_search, 200)
            self.assertGreaterEqual(len(search_res["hits"]), 1)

            # Spindle rollback via HTTP
            st_rb, rb_res = _http_json(
                f"{base}/api/v1/cnc/spindle/rollback",
                method="POST",
                payload={
                    "machine_id": "WC-5X-DMU50-01",
                    "fault_code": "SPINDLE_VIBRATION_ISO10816",
                    "target_epoch_id": ep1["epoch_id"],
                },
            )
            self.assertEqual(st_rb, 200)
            self.assertEqual(rb_res["revision"], 2)

            # Stale hash after rollback -> HTTP 409
            st_stale, _ = _http_json(
                f"{base}/api/v1/cnc/slots/search",
                method="POST",
                payload={"expected_config_hash": ep1["config_hash"]},
            )
            self.assertEqual(st_stale, 409)

            # Receipts & atomic export
            export_file = Path(self._tmp.name) / "api_receipts.json"
            st_rcpt, rcpt_res = _http_json(f"{base}/api/v1/cnc/receipts?export_path={export_file}")
            self.assertEqual(st_rcpt, 200)
            self.assertTrue(rcpt_res["chain_verification"]["valid"])
            self.assertEqual(rcpt_res["active_config_hash"], rb_res["config_hash"])
            self.assertTrue(export_file.is_file())
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_http_batch_search_and_empty_hit_protection(self) -> None:
        db = Path(self._tmp.name) / "http_batch.db"
        engine = CncWorkbenchEngine(db_path=db, config_dir=self.root / "configs")
        server = create_http_server("127.0.0.1", 0, engine)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            _http_json(
                f"{base}/api/v1/cnc/slots/commit",
                method="POST",
                payload={"workcenters": self.workcenters, "deltas": self.deltas_doc["epoch_1_deltas"]},
            )
            st, batch_out = _http_json(
                f"{base}/api/v1/cnc/slots/search",
                method="POST",
                payload={
                    "queries": [
                        {"query_id": "QB1", "required_x_mm": 600.0, "fusion_mode": "rrf"},
                        self.dirty_doc["empty_hit_query"],
                    ]
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(batch_out["batch_count"], 2)
            self.assertGreaterEqual(batch_out["results"][0]["total_candidates"], 1)
            self.assertEqual(batch_out["results"][1]["degraded_reason"], "NO_MATCHING_SLOTS")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_cross_module_epoch_hash_propagation_verified_end_to_end(self) -> None:
        db = Path(self._tmp.name) / "hash_sync.db"
        engine = CncWorkbenchEngine(db_path=db, config_dir=self.root / "configs")
        res = engine.epoch_service.commit_deltas(self.workcenters, self.deltas_doc["epoch_1_deltas"], 0)
        self.assertEqual(engine.axis_service.active_config_hash, res.config_hash)
        self.assertEqual(engine.query_service.active_config_hash, res.config_hash)
        self.assertEqual(engine.receipt_service.active_config_hash, res.config_hash)


if __name__ == "__main__":
    unittest.main()
