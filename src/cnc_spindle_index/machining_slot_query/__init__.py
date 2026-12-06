"""M6: Machining slot query with Welford variance, RRF/Z-Score fusion, and empty-hit protection."""

from cnc_spindle_index.machining_slot_query.contracts import (
    RankedSlotHit,
    SlotSearchQuery,
    SlotSearchResponse,
    WelfordSummary,
)
from cnc_spindle_index.machining_slot_query.service import MachiningSlotQueryService

__all__ = [
    "MachiningSlotQueryService",
    "RankedSlotHit",
    "SlotSearchQuery",
    "SlotSearchResponse",
    "WelfordSummary",
]
