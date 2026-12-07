"""Thermal-zone, payload-bucket, and corridor inverted indexing subsystem."""

from .contracts import (
    IndexedReeferDoc,
    ZoneInvertedSnapshot,
    capacity_bucket_for_kg,
)
from .service import StaleGenerationSyncError, ThermalZoneIndexService
from .zone_inverted import (
    build_shift_supply_statistics,
    build_zone_inverted_snapshot,
    find_adjacent_shifts,
    get_adjacent_shifts,
    group_shifts_by_truck_zone,
    list_shift_documents,
    summarize_shift_supply,
    tokenize_lane_text,
)

__all__ = [
    "IndexedReeferDoc",
    "StaleGenerationSyncError",
    "ThermalZoneIndexService",
    "ZoneInvertedSnapshot",
    "build_shift_supply_statistics",
    "build_zone_inverted_snapshot",
    "capacity_bucket_for_kg",
    "find_adjacent_shifts",
    "get_adjacent_shifts",
    "group_shifts_by_truck_zone",
    "list_shift_documents",
    "summarize_shift_supply",
    "tokenize_lane_text",
]
