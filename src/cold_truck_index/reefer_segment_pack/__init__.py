"""Immutable reefer segment compaction, tombstone retention, and overlap guard."""

from .contracts import (
    CompactionReport,
    ImmutableSegment,
    WindowConflict,
    compute_segment_checksum,
)
from .segment_compactor import OverlappingWindowConflictError
from .service import ReeferSegmentPackService

__all__ = [
    "CompactionReport",
    "ImmutableSegment",
    "OverlappingWindowConflictError",
    "ReeferSegmentPackService",
    "WindowConflict",
    "compute_segment_checksum",
]
