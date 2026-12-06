"""Service facade for M6 machining slot retrieval with batch invariance and epoch hash guard."""

from __future__ import annotations

from collections.abc import Callable, Collection
from typing import Iterable, Sequence

from cnc_spindle_index.axis_spec_inverted.contracts import AxisFilterSpec, StaleEpochHashError
from cnc_spindle_index.axis_spec_inverted.service import AxisSpecInvertedService
from cnc_spindle_index.fixture_bitmap_seg.contracts import FixtureBitmapQuery
from cnc_spindle_index.fixture_bitmap_seg.service import FixtureBitmapSegService
from cnc_spindle_index.machining_slot_query.contracts import (
    SlotSearchQuery,
    SlotSearchResponse,
    WelfordSummary,
)
from cnc_spindle_index.machining_slot_query.slot_retriever import (
    fuse_candidate_slots,
    welford_online_stats,
    zscore_normalize,
)


class MachiningSlotQueryService:
    """Executes single and batch slot retrieval bound to the active shop epoch hash."""

    def __init__(
        self,
        axis_service: AxisSpecInvertedService,
        bitmap_service: FixtureBitmapSegService,
        rrf_k: int = 60,
        zero_var_eps: float = 1e-12,
        channel_weights: dict[str, float] | None = None,
        availability_provider: Callable[[], Collection[str]] | None = None,
    ) -> None:
        self._axis_service = axis_service
        self._bitmap_service = bitmap_service
        self.rrf_k = int(rrf_k)
        self.zero_var_eps = float(zero_var_eps)
        self.channel_weights = dict(channel_weights) if channel_weights else None
        # Shared persistent availability state: the same durable lock/quarantine set
        # used by commit admission. When it changes, the cache key fingerprint changes
        # and epoch broadcast clears the cache, so retrieval always recomputes.
        self._availability_provider = availability_provider
        self._active_epoch_id = axis_service.active_epoch_id
        self._active_revision = axis_service.active_revision
        self._active_config_hash = axis_service.active_config_hash
        self._query_cache: dict[tuple[object, ...], SlotSearchResponse] = {}

    @property
    def active_epoch_id(self) -> str:
        return self._active_epoch_id

    @property
    def active_revision(self) -> int:
        return self._active_revision

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    def refresh_epoch_binding(self, epoch_id: str, revision: int, config_hash: str) -> None:
        """Synchronize bound epoch hash and invalidate cached query responses."""
        self._active_epoch_id = epoch_id
        self._active_revision = revision
        self._active_config_hash = config_hash
        self._query_cache.clear()

    def _current_unavailable(self) -> tuple[str, ...]:
        if self._availability_provider is None:
            return ()
        try:
            return tuple(sorted(str(machine_id) for machine_id in self._availability_provider()))
        except Exception:
            # Availability storage must never break retrieval; segment/epoch filters still apply.
            return ()

    def _cache_key(self, query: SlotSearchQuery, unavailable: tuple[str, ...] = ()) -> tuple[object, ...]:
        return (
            self._active_config_hash,
            unavailable,
            query.required_x_mm,
            query.required_y_mm,
            query.required_z_mm,
            query.required_a_deg,
            query.required_rpm,
            query.max_repeat_um,
            query.required_tools,
            query.window_start_min,
            query.window_end_min,
            query.required_fixtures,
            query.required_probes,
            query.excluded_machines,
            query.top_k,
            query.fusion_mode,
        )

    def search_single(self, query: SlotSearchQuery) -> SlotSearchResponse:
        """Retrieve ranked machining slots for a single workorder without side effects."""
        if query.expected_config_hash is not None and query.expected_config_hash != self._active_config_hash:
            raise StaleEpochHashError(
                expected_hash=query.expected_config_hash,
                active_hash=self._active_config_hash,
                component="machining_slot_query",
            )

        unavailable = self._current_unavailable()
        key = self._cache_key(query, unavailable)
        cached = self._query_cache.get(key)
        if cached is not None:
            return SlotSearchResponse(
                query_id=query.query_id,
                epoch_id=cached.epoch_id,
                revision=cached.revision,
                config_hash=cached.config_hash,
                fusion_mode=cached.fusion_mode,
                total_candidates=cached.total_candidates,
                hits=cached.hits,
                degraded_reason=cached.degraded_reason,
            )

        axis_spec = AxisFilterSpec(
            required_x_mm=query.required_x_mm,
            required_y_mm=query.required_y_mm,
            required_z_mm=query.required_z_mm,
            required_a_deg=query.required_a_deg,
            required_rpm=query.required_rpm,
            max_repeat_um=query.max_repeat_um,
            required_tools=query.required_tools,
            window_start_min=query.window_start_min,
            window_end_min=query.window_end_min,
        )
        axis_matches = self._axis_service.filter_slots(axis_spec, expected_config_hash=self._active_config_hash)

        bitmap_query = FixtureBitmapQuery(
            required_fixtures=query.required_fixtures,
            required_probes=query.required_probes,
            excluded_machines=query.excluded_machines,
        )
        bitmap_ids = self._bitmap_service.filter_slot_ids(bitmap_query)

        unavailable_set = set(unavailable)
        candidates = [
            slot
            for slot in axis_matches
            if slot.slot_id in bitmap_ids and slot.machine_id not in unavailable_set
        ]
        if not candidates:
            response = SlotSearchResponse(
                query_id=query.query_id,
                epoch_id=self._active_epoch_id,
                revision=self._active_revision,
                config_hash=self._active_config_hash,
                fusion_mode=query.fusion_mode,
                total_candidates=0,
                hits=(),
                degraded_reason="NO_MATCHING_SLOTS",
            )
            self._query_cache[key] = response
            return response

        hits = fuse_candidate_slots(
            candidates,
            query,
            weights=self.channel_weights,
            rrf_k=self.rrf_k,
            zero_var_eps=self.zero_var_eps,
        )
        response = SlotSearchResponse(
            query_id=query.query_id,
            epoch_id=self._active_epoch_id,
            revision=self._active_revision,
            config_hash=self._active_config_hash,
            fusion_mode=query.fusion_mode,
            total_candidates=len(candidates),
            hits=tuple(hits),
            degraded_reason=None,
        )
        self._query_cache[key] = response
        return response

    def search_batch(self, queries: Iterable[SlotSearchQuery]) -> list[SlotSearchResponse]:
        """Execute batch retrieval with strict single-vs-batch inference invariance."""
        return [self.search_single(q) for q in queries]

    def compute_welford_summary(self, values: Sequence[float]) -> WelfordSummary:
        """Expose Welford online variance summary for numeric diagnostics."""
        return welford_online_stats(values)

    def normalize_zscores(self, values: Sequence[float]) -> list[float]:
        """Expose zero-variance-safe Z-Score normalization."""
        return zscore_normalize(values, zero_var_eps=self.zero_var_eps)
