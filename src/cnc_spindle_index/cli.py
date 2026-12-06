"""CLI entrypoints for five-axis CNC incremental index, epoch commit, and spindle rollback."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from cnc_spindle_index.axis_spec_inverted import ScheduleOverlapError, StaleEpochHashError
from cnc_spindle_index.machining_slot_query import SlotSearchQuery
from cnc_spindle_index.server import CncWorkbenchEngine
from cnc_spindle_index.shop_epoch_commit import RevisionConflictError
from cnc_spindle_index.spindle_fault_rollback import SpindleRollbackError


def _resolve_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def run_demo(db_path: str | None = None, sample_dir: str | None = None) -> dict[str, Any]:
    """Run full 5-axis epoch commit, heterogeneous slot search, spindle rollback, and receipt export."""
    root = _resolve_project_root()
    sdir = Path(sample_dir) if sample_dir else Path(os.environ.get("CNC_SAMPLE_DIR", root / "sample_data"))
    cdir = root / "configs"

    workcenters = _load_json(sdir / "cnc_workcenters.json")
    deltas_doc = _load_json(sdir / "spindle_schedule_deltas.json")

    with tempfile.TemporaryDirectory(prefix="cnc_demo_") as tmp_dir:
        db = Path(db_path) if db_path else Path(tmp_dir) / "cnc_demo.db"
        receipt_out = Path(tmp_dir) / "cnc_receipts_snapshot.json"
        engine = CncWorkbenchEngine(db_path=db, config_dir=cdir)

        epoch_1 = engine.epoch_service.commit_deltas(
            raw_workcenters=workcenters,
            raw_deltas=deltas_doc["epoch_1_deltas"],
            expected_revision=0,
        )
        epoch_2 = engine.epoch_service.commit_deltas(
            raw_workcenters=workcenters,
            raw_deltas=deltas_doc["epoch_2_deltas"],
            expected_revision=epoch_1.revision,
        )

        search_rrf = engine.query_service.search_single(
            SlotSearchQuery(
                query_id="Q-DEMO-RRF",
                required_x_mm=550.0,
                required_y_mm=500.0,
                required_z_mm=450.0,
                required_rpm=15000,
                max_repeat_um=4.0,
                required_tools=30,
                required_fixtures=("ZERO_POINT_96",),
                required_probes=("PROBE_OMP60",),
                top_k=3,
                fusion_mode="rrf",
                expected_config_hash=epoch_2.config_hash,
            )
        )
        search_zscore = engine.query_service.search_single(
            SlotSearchQuery(
                query_id="Q-DEMO-ZSCORE",
                required_x_mm=550.0,
                required_y_mm=500.0,
                required_z_mm=450.0,
                required_rpm=15000,
                max_repeat_um=4.0,
                required_tools=30,
                required_fixtures=("ZERO_POINT_96",),
                required_probes=("PROBE_OMP60",),
                top_k=3,
                fusion_mode="zscore",
                expected_config_hash=epoch_2.config_hash,
            )
        )

        rollback_res = engine.rollback_spindle(
            {
                "machine_id": "WC-5X-DMU50-01",
                "fault_code": "SPINDLE_VIBRATION_ISO10816",
                "vibration_mm_s": 4.9,
                "target_epoch_id": epoch_1.epoch_id,
                "expected_revision": epoch_2.revision,
                "operator_note": "ISO-10816 vibration alarm on HSK-A63 bearing",
            }
        )
        export_res = engine.receipt_service.export_receipt_snapshot(receipt_out)
        verification = engine.receipt_service.verify_receipt_chain()

        return {
            "mode": "demo",
            "journal_mode": engine.wal_store.journal_mode(),
            "epoch_1": epoch_1.to_dict(),
            "epoch_2": epoch_2.to_dict(),
            "search_rrf": search_rrf.to_dict(),
            "search_zscore": search_zscore.to_dict(),
            "rollback": rollback_res,
            "synced_hashes": {
                "axis_spec_inverted": engine.axis_service.active_config_hash,
                "machining_slot_query": engine.query_service.active_config_hash,
                "shop_index_receipt": engine.receipt_service.active_config_hash,
            },
            "receipt_chain": verification.to_dict(),
            "receipt_export": export_res.to_dict(),
        }


def run_degraded(db_path: str | None = None, sample_dir: str | None = None) -> dict[str, Any]:
    """Exercise degraded and boundary scenarios: dirty streams, overlaps, conflicts, Welford, empty hits."""
    root = _resolve_project_root()
    sdir = Path(sample_dir) if sample_dir else Path(os.environ.get("CNC_SAMPLE_DIR", root / "sample_data"))
    cdir = root / "configs"

    workcenters = _load_json(sdir / "cnc_workcenters.json")
    deltas_doc = _load_json(sdir / "spindle_schedule_deltas.json")
    dirty_doc = _load_json(sdir / "dirty_cnc_events.json")

    with tempfile.TemporaryDirectory(prefix="cnc_degraded_") as tmp_dir:
        db = Path(db_path) if db_path else Path(tmp_dir) / "cnc_degraded.db"
        engine = CncWorkbenchEngine(db_path=db, config_dir=cdir)

        wc_map = engine.stream_service.load_workcenters(workcenters)
        dirty_batch = engine.stream_service.ingest_deltas(dirty_doc["malformed_windows"], wc_map, strict=False)

        epoch_1 = engine.epoch_service.commit_deltas(
            raw_workcenters=workcenters,
            raw_deltas=deltas_doc["epoch_1_deltas"],
            expected_revision=0,
        )

        overlap_error = ""
        try:
            engine.epoch_service.commit_deltas(
                raw_workcenters=workcenters,
                raw_deltas=[dirty_doc["overlapping_slot"]],
                expected_revision=epoch_1.revision,
            )
        except ScheduleOverlapError as exc:
            overlap_error = str(exc)

        revision_conflict = ""
        try:
            engine.epoch_service.commit_deltas(
                raw_workcenters=workcenters,
                raw_deltas=deltas_doc["epoch_2_deltas"],
                expected_revision=0,
            )
        except RevisionConflictError as exc:
            revision_conflict = str(exc)

        stale_hash_error = ""
        try:
            engine.query_service.search_single(
                SlotSearchQuery(
                    query_id="Q-STALE-HASH",
                    expected_config_hash="0" * 64,
                )
            )
        except StaleEpochHashError as exc:
            stale_hash_error = str(exc)

        rollback_error = ""
        try:
            engine.rollback_spindle(
                {
                    "machine_id": "WC-5X-DMU50-01",
                    "fault_code": "UNSUPPORTED_ALARM_CODE",
                }
            )
        except SpindleRollbackError as exc:
            rollback_error = str(exc)

        const_z = engine.query_service.normalize_zscores(dirty_doc["constant_score_probe_values"])
        offset_summary = engine.query_service.compute_welford_summary(dirty_doc["large_offset_probe_values"])

        eq = dirty_doc["empty_hit_query"]
        empty_res = engine.query_service.search_single(
            SlotSearchQuery(
                query_id="Q-EMPTY-HIT",
                required_x_mm=float(eq["required_x_mm"]),
                required_y_mm=float(eq["required_y_mm"]),
                required_z_mm=float(eq["required_z_mm"]),
                required_rpm=int(eq["required_rpm"]),
                max_repeat_um=float(eq["max_repeat_um"]),
                required_fixtures=tuple(eq["required_fixtures"]),
                required_probes=tuple(eq["required_probes"]),
                top_k=int(eq["top_k"]),
            )
        )

        q1 = SlotSearchQuery(query_id="Q-INV-1", required_x_mm=500.0, top_k=3)
        q2 = SlotSearchQuery(query_id="Q-INV-2", required_rpm=18000, top_k=3)
        single_1 = engine.query_service.search_single(q1)
        batch_res = engine.query_service.search_batch([q1, q2])

        return {
            "mode": "degraded",
            "rejected_malformed_windows": [r.to_dict() for r in dirty_batch.rejected],
            "overlap_guard": overlap_error,
            "optimistic_lock_guard": revision_conflict,
            "stale_hash_guard": stale_hash_error,
            "spindle_fault_guard": rollback_error,
            "welford_constant_zscores": const_z,
            "welford_large_offset_variance": round(offset_summary.variance, 8),
            "empty_hit_response": empty_res.to_dict(),
            "batch_single_invariance_ok": [h.to_dict() for h in single_1.hits]
            == [h.to_dict() for h in batch_res[0].hits],
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cnc_spindle_index",
        description="Five-axis CNC machining slot incremental index and spindle rollback CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full deterministic commit, search, and rollback demo")
    p_demo.add_argument("--db", default=None)
    p_demo.add_argument("--sample-dir", default=None)

    p_deg = sub.add_parser("degraded", help="Run boundary and fault-isolation diagnostics")
    p_deg.add_argument("--db", default=None)
    p_deg.add_argument("--sample-dir", default=None)

    p_commit = sub.add_parser("commit-epoch", help="Commit workcenters and schedule deltas to WAL ledger")
    p_commit.add_argument("--db", required=True)
    p_commit.add_argument("--workcenters", required=True)
    p_commit.add_argument("--deltas", required=True)
    p_commit.add_argument("--expected-revision", type=int, default=None)

    p_rb = sub.add_parser("rollback-spindle", help="Quarantine faulted spindle and restore target epoch")
    p_rb.add_argument("--db", required=True)
    p_rb.add_argument("--machine-id", required=True)
    p_rb.add_argument("--fault-code", required=True)
    p_rb.add_argument("--target-epoch", default=None)

    p_acc = sub.add_parser("accept-machine", help="Record maintenance acceptance; PASS resumes the machine")
    p_acc.add_argument("--db", required=True)
    p_acc.add_argument("--machine-id", required=True)
    p_acc.add_argument("--ticket-id", default=None)
    p_acc.add_argument("--result", default="PASS", choices=["PASS", "FAIL"])
    p_acc.add_argument("--inspector", default="")
    p_acc.add_argument("--note", default="")
    p_acc.add_argument("--expected-revision", type=int, default=None)

    p_avail = sub.add_parser("availability", help="Show persistent locks, quarantines, acceptances, and staging")
    p_avail.add_argument("--db", required=True)
    p_avail.add_argument("--machine-id", default=None)

    p_stage = sub.add_parser("list-staging", help="List schedules staged for unavailable machines")
    p_stage.add_argument("--db", required=True)
    p_stage.add_argument("--machine-id", default=None)
    p_stage.add_argument("--status", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        print(json.dumps(run_demo(db_path=args.db, sample_dir=args.sample_dir), ensure_ascii=False, indent=2))
        return 0
    if args.command == "degraded":
        print(json.dumps(run_degraded(db_path=args.db, sample_dir=args.sample_dir), ensure_ascii=False, indent=2))
        return 0
    if args.command == "commit-epoch":
        engine = CncWorkbenchEngine(db_path=args.db, config_dir=_resolve_project_root() / "configs")
        workcenters = _load_json(Path(args.workcenters))
        deltas_raw = _load_json(Path(args.deltas))
        deltas = deltas_raw if isinstance(deltas_raw, list) else deltas_raw.get("epoch_1_deltas", [])
        res = engine.commit_slots(
            {
                "workcenters": workcenters,
                "deltas": deltas,
                "expected_revision": args.expected_revision,
            }
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "rollback-spindle":
        engine = CncWorkbenchEngine(db_path=args.db, config_dir=_resolve_project_root() / "configs")
        res = engine.rollback_spindle(
            {
                "machine_id": args.machine_id,
                "fault_code": args.fault_code,
                "target_epoch_id": args.target_epoch,
            }
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "accept-machine":
        engine = CncWorkbenchEngine(db_path=args.db, config_dir=_resolve_project_root() / "configs")
        res = engine.accept_machine(
            {
                "machine_id": args.machine_id,
                "ticket_id": args.ticket_id,
                "result": args.result,
                "inspector": args.inspector,
                "note": args.note,
                "expected_revision": args.expected_revision,
            }
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    if args.command == "availability":
        engine = CncWorkbenchEngine(db_path=args.db, config_dir=_resolve_project_root() / "configs")
        print(
            json.dumps(
                engine.machine_availability(machine_id=args.machine_id),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    if args.command == "list-staging":
        engine = CncWorkbenchEngine(db_path=args.db, config_dir=_resolve_project_root() / "configs")
        print(
            json.dumps(
                engine.list_staged_schedules(machine_id=args.machine_id, status=args.status),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
