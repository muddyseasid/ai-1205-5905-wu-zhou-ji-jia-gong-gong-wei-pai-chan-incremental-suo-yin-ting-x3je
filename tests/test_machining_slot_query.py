"""Independent unit tests for M6 machining_slot_query."""

from __future__ import annotations

import math
import unittest

from cnc_spindle_index.axis_spec_inverted import AxisSpecInvertedService, StaleEpochHashError
from cnc_spindle_index.fixture_bitmap_seg import FixtureBitmapSegService
from cnc_spindle_index.machining_slot_query import MachiningSlotQueryService, SlotSearchQuery
from cnc_spindle_index.mill_slot_stream import NormalizedSlotRecord


def _slot(
    slot_id: str,
    machine_id: str,
    x: float,
    rpm: int,
    repeat_um: float,
    load_pct: float,
    tools: int,
    start_min: int = 0,
    end_min: int = 480,
) -> NormalizedSlotRecord:
    return NormalizedSlotRecord(
        slot_id=slot_id,
        machine_id=machine_id,
        start_min=start_min,
        end_min=end_min,
        available_tools=tools,
        spindle_load_pct=load_pct,
        thermal_offset_um=1.0,
        active_fixtures=("ZERO_POINT_96",),
        active_probes=("PROBE_OMP60",),
        x_travel_mm=x,
        y_travel_mm=600.0,
        z_travel_mm=500.0,
        a_tilt_deg=120.0,
        c_rotary_deg=360.0,
        max_rpm=rpm,
        repeat_pos_um=repeat_um,
        tool_capacity=120,
        recorded_at="2026-12-05T00:00:00Z",
    )


class TestMachiningSlotQuery(unittest.TestCase):
    """Tests for Welford variance, RRF/Z-Score fusion, empty-hit protection, and batch invariance."""

    def setUp(self) -> None:
        self.axis = AxisSpecInvertedService()
        self.bitmap = FixtureBitmapSegService()
        self.slots = [
            _slot("S-HERMLE", "WC-HERMLE", x=800.0, rpm=18000, repeat_um=2.0, load_pct=25.0, tools=80),
            _slot("S-MAKINO", "WC-MAKINO", x=550.0, rpm=24000, repeat_um=2.0, load_pct=35.0, tools=100),
            _slot("S-DMU50", "WC-DMU50", x=650.0, rpm=20000, repeat_um=4.0, load_pct=45.0, tools=44),
        ]
        self.axis.rebuild_segment(self.slots, "EPOCH-0001", 1, "hash-q1")
        self.bitmap.rebuild_from_slots(self.slots)
        self.query_svc = MachiningSlotQueryService(self.axis, self.bitmap)
        self.query_svc.refresh_epoch_binding("EPOCH-0001", 1, "hash-q1")

    def test_welford_large_offset_precision_and_zero_variance_safety(self) -> None:
        """Welford avoids catastrophic cancellation on 1e9+delta and zero-variance div-by-zero."""
        large_offset = [1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.3]
        summary = self.query_svc.compute_welford_summary(large_offset)
        # True population variance of [0.1, 0.2, 0.3] is 0.02 / 3 ~= 0.00666667
        self.assertAlmostEqual(summary.variance, 0.02 / 3.0, places=5)
        self.assertTrue(math.isfinite(summary.stddev))

        constant_vals = [1e9 + 5.0, 1e9 + 5.0, 1e9 + 5.0]
        z_const = self.query_svc.normalize_zscores(constant_vals)
        self.assertEqual(z_const, [0.0, 0.0, 0.0])

    def test_rrf_and_zscore_heterogeneous_fusion_scale_invariance(self) -> None:
        """RRF and Z-Score fuse multi-scale axis/spindle/window signals cleanly."""
        rrf_res = self.query_svc.search_single(
            SlotSearchQuery(
                query_id="Q-RRF",
                required_x_mm=500.0,
                required_rpm=15000,
                fusion_mode="rrf",
                top_k=3,
            )
        )
        z_res = self.query_svc.search_single(
            SlotSearchQuery(
                query_id="Q-Z",
                required_x_mm=500.0,
                required_rpm=15000,
                fusion_mode="zscore",
                top_k=3,
            )
        )
        self.assertEqual(len(rrf_res.hits), 3)
        self.assertEqual(len(z_res.hits), 3)
        self.assertGreater(rrf_res.hits[0].fused_score, 0.0)
        self.assertTrue(all(math.isfinite(h.fused_score) for h in z_res.hits))
        self.assertGreaterEqual(rrf_res.hits[0].fused_score, rrf_res.hits[1].fused_score)

    def test_empty_hit_protection_on_unmatched_fixture_or_empty_index(self) -> None:
        """Zero matching candidates returns structured empty response instead of crashing."""
        res = self.query_svc.search_single(
            SlotSearchQuery(
                query_id="Q-EMPTY",
                required_fixtures=("NONEXISTENT_VACUUM_CHUCK",),
                fusion_mode="zscore",
            )
        )
        self.assertEqual(res.total_candidates, 0)
        self.assertEqual(res.hits, ())
        self.assertEqual(res.degraded_reason, "NO_MATCHING_SLOTS")

    def test_batch_vs_single_inference_invariance(self) -> None:
        """Single-query and batch-query outputs are strictly identical per request."""
        q1 = SlotSearchQuery(query_id="Q1", required_x_mm=500.0, required_rpm=18000, fusion_mode="rrf", top_k=3)
        q2 = SlotSearchQuery(query_id="Q2", required_x_mm=600.0, required_rpm=15000, fusion_mode="zscore", top_k=2)
        q3 = SlotSearchQuery(query_id="Q3", required_fixtures=("NO_SUCH_FIXTURE",), top_k=2)

        single_results = [self.query_svc.search_single(q) for q in (q1, q2, q3)]
        batch_results = self.query_svc.search_batch([q1, q2, q3])

        for s_res, b_res in zip(single_results, batch_results):
            self.assertEqual(s_res.to_dict(), b_res.to_dict())

    def test_stale_config_hash_rejected_and_cache_invalidated_on_refresh(self) -> None:
        """Stale expected_config_hash raises; refresh clears stale cached responses."""
        first = self.query_svc.search_single(
            SlotSearchQuery(query_id="Q-CACHE", expected_config_hash="hash-q1")
        )
        self.assertEqual(first.total_candidates, 3)

        with self.assertRaises(StaleEpochHashError):
            self.query_svc.search_single(
                SlotSearchQuery(query_id="Q-OLD", expected_config_hash="hash-old")
            )

        reduced = self.slots[:1]
        self.bitmap.rebuild_from_slots(reduced)
        self.axis.refresh_epoch_binding("EPOCH-0002", 2, "hash-q2", reduced)
        self.query_svc.refresh_epoch_binding("EPOCH-0002", 2, "hash-q2")

        after = self.query_svc.search_single(
            SlotSearchQuery(query_id="Q-CACHE", expected_config_hash="hash-q2")
        )
        self.assertEqual(after.total_candidates, 1)
        self.assertEqual(after.config_hash, "hash-q2")

    def test_single_candidate_zscore_fusion_returns_zero_normalized_score(self) -> None:
        self.bitmap.quarantine_machine("WC-MAKINO")
        self.bitmap.quarantine_machine("WC-DMU50")
        res = self.query_svc.search_single(
            SlotSearchQuery(query_id="Q-ONE", fusion_mode="zscore", top_k=3)
        )
        self.assertEqual(res.total_candidates, 1)
        self.assertEqual(len(res.hits), 1)
        self.assertAlmostEqual(res.hits[0].fused_score, 0.0)


if __name__ == "__main__":
    unittest.main()
