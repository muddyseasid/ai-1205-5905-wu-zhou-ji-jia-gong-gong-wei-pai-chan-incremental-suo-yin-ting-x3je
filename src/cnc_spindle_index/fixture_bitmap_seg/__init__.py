"""M3: Zero-point quick-change fixture and touch-probe bitmap filtering with compaction."""

from cnc_spindle_index.fixture_bitmap_seg.contracts import (
    BitmapCompactionReport,
    BitmapSegmentStats,
    FixtureBitmapQuery,
)
from cnc_spindle_index.fixture_bitmap_seg.service import FixtureBitmapSegService

__all__ = [
    "BitmapCompactionReport",
    "BitmapSegmentStats",
    "FixtureBitmapQuery",
    "FixtureBitmapSegService",
]
