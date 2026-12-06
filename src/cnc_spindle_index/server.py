"""Stdlib ThreadingHTTPServer API and engine wiring for CNC five-axis index & rollback."""

from __future__ import annotations

import argparse
import json
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from cnc_spindle_index.axis_spec_inverted import (
    AxisSpecInvertedService,
    ScheduleOverlapError,
    StaleEpochHashError,
)
from cnc_spindle_index.core import CncWalStore
from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapSegService
from cnc_spindle_index.machine_availability import (
    AvailabilityError,
    MachineAcceptanceRequest,
    MachineAvailabilityService,
)
from cnc_spindle_index.machining_slot_query import MachiningSlotQueryService, SlotSearchQuery
from cnc_spindle_index.mill_slot_stream import MillSlotStreamService, StreamValidationError
from cnc_spindle_index.shop_epoch_commit import (
    EpochNotFoundError,
    RevisionConflictError,
    ShopEpochCommitService,
)
from cnc_spindle_index.shop_index_receipt import ReceiptEventType, ShopIndexReceiptService
from cnc_spindle_index.spindle_fault_rollback import (
    SpindleFaultAlarm,
    SpindleFaultRollbackService,
    SpindleRollbackError,
)


def _load_json_optional(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if path.is_file():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


class CncWorkbenchEngine:
    """Thread-safe orchestrator wiring all CNC index, rollback, and availability subsystems."""

    def __init__(
        self,
        db_path: str | Path,
        config_dir: str | Path | None = None,
    ) -> None:
        cfg_root = Path(config_dir) if config_dir else Path(os.environ.get("CNC_CONFIG_DIR", "configs"))
        defaults = _load_json_optional(cfg_root / "cnc_defaults.json", {})
        policies = _load_json_optional(cfg_root / "cnc_policies.json", {})

        sqlite_cfg = defaults.get("sqlite", {})
        retrieval_cfg = defaults.get("retrieval", {})
        bitmap_cfg = defaults.get("bitmap_segment", {})
        availability_cfg = policies.get("availability", {})

        self._lock = threading.RLock()
        self.wal_store = CncWalStore(
            db_path=db_path,
            busy_timeout_ms=int(sqlite_cfg.get("busy_timeout_ms", 5000)),
        )
        # Single persistent availability state shared by commit admission and search.
        self.availability_service = MachineAvailabilityService(self.wal_store)
        self._default_unavailable_policy = str(
            availability_cfg.get("default_unavailable_policy", "stage")
        ).lower()
        self.stream_service = MillSlotStreamService()
        self.axis_service = AxisSpecInvertedService()
        self.bitmap_service = FixtureBitmapSegService(
            compaction_ratio=float(bitmap_cfg.get("compaction_tombstone_ratio", 0.30)),
            min_compaction_slots=int(bitmap_cfg.get("min_compaction_slots", 4)),
        )
        self.query_service = MachiningSlotQueryService(
            axis_service=self.axis_service,
            bitmap_service=self.bitmap_service,
            rrf_k=int(retrieval_cfg.get("rrf_k", 60)),
            zero_var_eps=float(retrieval_cfg.get("zero_variance_eps", 1e-12)),
            channel_weights=retrieval_cfg.get("channel_weights"),
            availability_provider=self.availability_service.unavailable_machines,
        )
        self.receipt_service = ShopIndexReceiptService(self.wal_store)
        self.epoch_service = ShopEpochCommitService(
            wal_store=self.wal_store,
            stream_service=self.stream_service,
            axis_service=self.axis_service,
            bitmap_service=self.bitmap_service,
            query_service=self.query_service,
            receipt_service=self.receipt_service,
            policy_version=str(policies.get("policy_version", "2026.12-cnc-v1")),
            availability_service=self.availability_service,
        )
        self.rollback_service = SpindleFaultRollbackService(
            wal_store=self.wal_store,
            stream_service=self.stream_service,
            bitmap_service=self.bitmap_service,
            epoch_service=self.epoch_service,
            severity_map=policies.get("fault_severity"),
        )

    def health_snapshot(self) -> dict[str, Any]:
        with self._lock:
            meta = self.epoch_service.current_meta()
            availability = self.availability_service.summary()
            return {
                "status": "ok",
                "service": "cnc-spindle-index",
                "journal_mode": self.wal_store.journal_mode(),
                "active_epoch_id": meta["active_epoch_id"],
                "revision": meta["revision"],
                "config_hash": meta["active_config_hash"],
                "axis_slot_count": self.axis_service.stats().slot_count,
                "bitmap_live_slots": self.bitmap_service.stats().live_slots,
                "receipt_chain_valid": self.receipt_service.verify_receipt_chain().valid,
                "unavailable_machines": availability["unavailable_machines"],
                "unavailable_machine_count": availability["machine_count"],
                "active_quarantine_count": availability["active_quarantine_count"],
                "active_lock_count": availability["active_lock_count"],
                "staged_schedule_count": availability["staged_count"],
            }

    def commit_slots(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            policy = str(
                payload.get("unavailable_policy")
                or payload.get("on_unavailable")
                or self._default_unavailable_policy
            ).lower()
            result = self.epoch_service.commit_deltas(
                raw_workcenters=payload.get("workcenters", []),
                raw_deltas=payload.get("deltas", []),
                expected_revision=payload.get("expected_revision"),
                strict_stream=bool(payload.get("strict_stream", False)),
                unavailable_policy=policy,
            )
            return result.to_dict()

    def rollback_spindle(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            alarm = SpindleFaultAlarm(
                machine_id=str(payload.get("machine_id", "")),
                fault_code=str(payload.get("fault_code", "")),
                vibration_mm_s=float(payload.get("vibration_mm_s", 0.0)),
                target_epoch_id=payload.get("target_epoch_id"),
                expected_revision=payload.get("expected_revision"),
                operator_note=str(payload.get("operator_note", "")),
            )
            result = self.rollback_service.rollback_on_fault(alarm)
            return result.to_dict()

    def accept_machine(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Record maintenance acceptance and resume the machine only after PASS."""
        with self._lock:
            request = MachineAcceptanceRequest.from_dict(payload)
            result = self.epoch_service.accept_machine_resume(request)
            return result.to_dict()

    # Backward/ergonomic aliases for the acceptance-and-resume entrypoint.
    record_acceptance = accept_machine
    resume_machine = accept_machine

    def lock_machine(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Persist an explicit cross-generation machine lock and recompute retrieval."""
        with self._lock:
            result = self.epoch_service.lock_machine_now(
                machine_id=str(payload.get("machine_id", "")),
                reason_code=str(payload.get("reason_code", payload.get("lock_reason", "MANUAL_LOCK"))),
                source_ref=payload.get("source_ref") or payload.get("event_id"),
                expected_revision=payload.get("expected_revision"),
            )
            return result.to_dict()

    def machine_availability(self, machine_id: str | None = None) -> dict[str, Any]:
        with self._lock:
            return self.availability_service.summary(machine_id=machine_id or None)

    def quarantine_summary(self, active_only: bool = True) -> dict[str, Any]:
        with self._lock:
            tickets = self.rollback_service.list_quarantine_tickets(active_only=active_only)
            return {
                "active_only": active_only,
                "ticket_count": len(tickets),
                "quarantined_machines": sorted({t.machine_id for t in tickets}),
                "tickets": [t.to_dict() for t in tickets],
            }

    def list_staged_schedules(
        self,
        machine_id: str | None = None,
        status: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            records = self.availability_service.list_staged(machine_id=machine_id or None, status=status or None)
            return {
                "count": len(records),
                "staged_schedules": records,
            }

    @staticmethod
    def _parse_search_query(raw: dict[str, Any]) -> SlotSearchQuery:
        return SlotSearchQuery(
            query_id=str(raw.get("query_id", "Q-API")),
            required_x_mm=float(raw.get("required_x_mm", 0.0)),
            required_y_mm=float(raw.get("required_y_mm", 0.0)),
            required_z_mm=float(raw.get("required_z_mm", 0.0)),
            required_a_deg=float(raw.get("required_a_deg", 0.0)),
            required_rpm=int(raw.get("required_rpm", 0)),
            max_repeat_um=float(raw.get("max_repeat_um", 100.0)),
            required_tools=int(raw.get("required_tools", 0)),
            window_start_min=raw.get("window_start_min"),
            window_end_min=raw.get("window_end_min"),
            required_fixtures=tuple(raw.get("required_fixtures", ())),
            required_probes=tuple(raw.get("required_probes", ())),
            excluded_machines=tuple(raw.get("excluded_machines", ())),
            top_k=int(raw.get("top_k", 5)),
            fusion_mode=str(raw.get("fusion_mode", "rrf")),
            expected_config_hash=raw.get("expected_config_hash"),
        )

    def search_slots(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            if "queries" in payload and isinstance(payload["queries"], list):
                queries = [self._parse_search_query(q) for q in payload["queries"]]
                responses = self.query_service.search_batch(queries)
                return {
                    "batch_count": len(responses),
                    "results": [r.to_dict() for r in responses],
                }
            query = self._parse_search_query(payload)
            return self.query_service.search_single(query).to_dict()

    def get_receipts(
        self,
        event_type: str | None = None,
        epoch_id: str | None = None,
        export_path: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            ev_enum = ReceiptEventType(event_type) if event_type else None
            receipts = self.receipt_service.list_receipts(event_type=ev_enum, epoch_id=epoch_id)
            verification = self.receipt_service.verify_receipt_chain()
            export_info = None
            if export_path:
                export_info = self.receipt_service.export_receipt_snapshot(export_path).to_dict()
            return {
                "active_epoch_id": self.receipt_service.active_epoch_id,
                "active_revision": self.receipt_service.active_revision,
                "active_config_hash": self.receipt_service.active_config_hash,
                "chain_verification": verification.to_dict(),
                "receipts": [r.to_dict() for r in receipts],
                "export": export_info,
            }


ROUTES_CATALOG = [
    {"method": "GET", "path": "/healthz", "module": "core"},
    {"method": "GET", "path": "/routes", "module": "server"},
    {"method": "POST", "path": "/api/v1/cnc/slots/commit", "module": "shop_epoch_commit"},
    {"method": "POST", "path": "/api/v1/cnc/spindle/rollback", "module": "spindle_fault_rollback"},
    {"method": "POST", "path": "/api/v1/cnc/slots/search", "module": "machining_slot_query"},
    {"method": "GET", "path": "/api/v1/cnc/receipts", "module": "shop_index_receipt"},
]

# Extended availability lifecycle routes (M8). Kept separate so the original
# six-route contract in ROUTES_CATALOG remains stable for older clients/tests.
EXTENDED_ROUTES_CATALOG = [
    {
        "method": "GET",
        "path": "/api/v1/cnc/machines/availability",
        "module": "machine_availability",
        "description": "Persistent locks, quarantine tickets, acceptances, and staging counts",
    },
    {
        "method": "GET",
        "path": "/api/v1/cnc/spindle/quarantine",
        "module": "spindle_fault_rollback",
        "description": "List spindle isolation orders (optional active_only query)",
    },
    {
        "method": "GET",
        "path": "/api/v1/cnc/slots/staging",
        "module": "machine_availability",
        "description": "List schedules diverted to the staging queue for unavailable machines",
    },
    {
        "method": "POST",
        "path": "/api/v1/cnc/machines/lock",
        "module": "machine_availability",
        "description": "Persist an explicit cross-generation machine lock and recompute retrieval",
    },
    {
        "method": "POST",
        "path": "/api/v1/cnc/spindle/acceptance",
        "module": "machine_availability",
        "description": "Record maintenance acceptance; PASS closes holds and resumes order-taking",
    },
    {
        "method": "POST",
        "path": "/api/v1/cnc/machines/acceptance",
        "module": "machine_availability",
        "description": "Alias of /api/v1/cnc/spindle/acceptance",
    },
    {
        "method": "POST",
        "path": "/api/v1/cnc/machines/resume",
        "module": "machine_availability",
        "description": "Alias of /api/v1/cnc/spindle/acceptance (resume after PASS)",
    },
]


def create_http_server(
    host: str,
    port: int,
    engine: CncWorkbenchEngine,
) -> ThreadingHTTPServer:
    """Instantiate a ThreadingHTTPServer bound to the given CncWorkbenchEngine."""

    class CncRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON body must be an object")
            return parsed

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._send_json(HTTPStatus.OK, engine.health_snapshot())
                return
            if parsed.path == "/routes":
                self._send_json(
                    HTTPStatus.OK,
                    {"routes": ROUTES_CATALOG, "extended_routes": EXTENDED_ROUTES_CATALOG},
                )
                return
            if parsed.path == "/api/v1/cnc/machines/availability":
                qs = parse_qs(parsed.query)
                machine_id = qs.get("machine_id", [None])[0]
                self._send_json(HTTPStatus.OK, engine.machine_availability(machine_id=machine_id))
                return
            if parsed.path == "/api/v1/cnc/spindle/quarantine":
                qs = parse_qs(parsed.query)
                active_only = qs.get("active_only", ["true"])[0].lower() not in {"0", "false", "no", "off"}
                self._send_json(HTTPStatus.OK, engine.quarantine_summary(active_only=active_only))
                return
            if parsed.path == "/api/v1/cnc/slots/staging":
                qs = parse_qs(parsed.query)
                machine_id = qs.get("machine_id", [None])[0]
                status = qs.get("status", [None])[0]
                self._send_json(
                    HTTPStatus.OK,
                    engine.list_staged_schedules(machine_id=machine_id, status=status),
                )
                return
            if parsed.path == "/api/v1/cnc/receipts":
                qs = parse_qs(parsed.query)
                event_type = qs.get("event_type", [None])[0]
                epoch_id = qs.get("epoch_id", [None])[0]
                export_path = qs.get("export_path", [None])[0]
                try:
                    self._send_json(
                        HTTPStatus.OK,
                        engine.get_receipts(event_type=event_type, epoch_id=epoch_id, export_path=export_path),
                    )
                except ValueError as exc:
                    self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {parsed.path}"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            try:
                body = self._read_json_body()
            except (ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"invalid JSON payload: {exc}"})
                return

            try:
                if parsed.path == "/api/v1/cnc/slots/commit":
                    self._send_json(HTTPStatus.OK, engine.commit_slots(body))
                    return
                if parsed.path == "/api/v1/cnc/spindle/rollback":
                    self._send_json(HTTPStatus.OK, engine.rollback_spindle(body))
                    return
                if parsed.path in (
                    "/api/v1/cnc/spindle/acceptance",
                    "/api/v1/cnc/machines/acceptance",
                    "/api/v1/cnc/machines/resume",
                ):
                    self._send_json(HTTPStatus.OK, engine.accept_machine(body))
                    return
                if parsed.path == "/api/v1/cnc/machines/lock":
                    self._send_json(HTTPStatus.OK, engine.lock_machine(body))
                    return
                if parsed.path == "/api/v1/cnc/slots/search":
                    self._send_json(HTTPStatus.OK, engine.search_slots(body))
                    return
            except (RevisionConflictError, StaleEpochHashError) as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": str(exc), "code": type(exc).__name__})
                return
            except EpochNotFoundError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc), "code": "EpochNotFoundError"})
                return
            except AvailabilityError as exc:
                status = HTTPStatus.NOT_FOUND if exc.code in {"ACCEPTANCE_TICKET_NOT_FOUND"} else HTTPStatus.UNPROCESSABLE_ENTITY
                self._send_json(
                    status,
                    {"error": str(exc), "code": exc.code, "details": exc.details},
                )
                return
            except (StreamValidationError, ScheduleOverlapError, SpindleRollbackError, ValueError) as exc:
                self._send_json(
                    HTTPStatus.UNPROCESSABLE_ENTITY,
                    {"error": str(exc), "code": getattr(exc, "code", type(exc).__name__)},
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {parsed.path}"})

    return ThreadingHTTPServer((host, port), CncRequestHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Five-axis CNC slot index and rollback HTTP server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    parser.add_argument("--db", default=os.environ.get("CNC_DB_PATH", "/app/var/cnc_spindle.db"))
    parser.add_argument("--config-dir", default=os.environ.get("CNC_CONFIG_DIR", "configs"))
    args = parser.parse_args(argv)

    engine = CncWorkbenchEngine(db_path=args.db, config_dir=args.config_dir)
    server = create_http_server(args.host, args.port, engine)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
