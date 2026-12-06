"""Independent unit tests for M7 shop_index_receipt."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cnc_spindle_index.core import CncWalStore
from cnc_spindle_index.shop_index_receipt import ReceiptEventType, ShopIndexReceiptService


class TestShopIndexReceipt(unittest.TestCase):
    """Tests for chained receipt logging, tamper verification, and atomic JSON export."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "receipts.db"
        self.wal = CncWalStore(self.db_path)
        self.svc = ShopIndexReceiptService(self.wal)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_append_epoch_and_rollback_receipts_builds_valid_chain(self) -> None:
        with self.wal.immediate_transaction() as conn:
            r1 = self.svc.record_epoch_commit_in_tx(
                conn, "EPOCH-0001", 1, "hash-1", {"active_slot_count": 4}
            )
            r2 = self.svc.record_spindle_rollback_in_tx(
                conn, "EPOCH-0002", 2, "hash-2", {"faulted_machine_id": "WC-A"}
            )
        self.assertEqual(r2.prev_receipt_hash, r1.receipt_hash)
        ver = self.svc.verify_receipt_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.checked_count, 2)
        self.assertEqual(ver.head_hash, r2.receipt_hash)

    def test_tampering_payload_breaks_hash_chain_verification(self) -> None:
        with self.wal.immediate_transaction() as conn:
            r1 = self.svc.record_epoch_commit_in_tx(
                conn, "EPOCH-0001", 1, "hash-1", {"active_slot_count": 4}
            )
        with self.wal.immediate_transaction() as conn:
            conn.execute(
                "UPDATE cnc_receipts SET payload_json = ? WHERE receipt_id = ?",
                ('{"active_slot_count": 999}', r1.receipt_id),
            )
        ver = self.svc.verify_receipt_chain()
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_receipt_id, r1.receipt_id)

    def test_filter_receipts_by_event_type_and_epoch(self) -> None:
        with self.wal.immediate_transaction() as conn:
            self.svc.record_epoch_commit_in_tx(conn, "EPOCH-0001", 1, "hash-1", {"k": 1})
            self.svc.record_spindle_rollback_in_tx(conn, "EPOCH-0002", 2, "hash-2", {"k": 2})
        self.svc.record_compaction_receipt({"reclaimed": 3})

        only_rb = self.svc.list_receipts(event_type=ReceiptEventType.SPINDLE_ROLLBACK)
        self.assertEqual(len(only_rb), 1)
        self.assertEqual(only_rb[0].epoch_id, "EPOCH-0002")

        only_ep1 = self.svc.list_receipts(epoch_id="EPOCH-0001")
        self.assertEqual(len(only_ep1), 1)

    def test_refresh_epoch_binding_updates_tracked_metadata(self) -> None:
        self.svc.refresh_epoch_binding("EPOCH-0005", 5, "hash-5")
        self.assertEqual(self.svc.active_epoch_id, "EPOCH-0005")
        self.assertEqual(self.svc.active_revision, 5)
        self.assertEqual(self.svc.active_config_hash, "hash-5")

    def test_atomic_json_export_writes_clean_file_without_leftover_temps(self) -> None:
        with self.wal.immediate_transaction() as conn:
            self.svc.record_epoch_commit_in_tx(conn, "EPOCH-0001", 1, "hash-1", {"slots": 6})
        self.svc.refresh_epoch_binding("EPOCH-0001", 1, "hash-1")

        out_path = Path(self._tmp.name) / "exports" / "snapshot.json"
        res = self.svc.export_receipt_snapshot(out_path)
        self.assertTrue(out_path.is_file())
        self.assertTrue(res.chain_valid)
        self.assertEqual(res.receipt_count, 1)

        loaded = json.loads(out_path.read_text(encoding="utf-8"))
        self.assertEqual(loaded["active_epoch_id"], "EPOCH-0001")
        self.assertEqual(loaded["active_config_hash"], "hash-1")
        tmp_leftovers = [p for p in out_path.parent.iterdir() if p.name.endswith(".tmp")]
        self.assertEqual(tmp_leftovers, [])

    def test_empty_ledger_chain_is_valid(self) -> None:
        ver = self.svc.verify_receipt_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.checked_count, 0)


if __name__ == "__main__":
    unittest.main()
