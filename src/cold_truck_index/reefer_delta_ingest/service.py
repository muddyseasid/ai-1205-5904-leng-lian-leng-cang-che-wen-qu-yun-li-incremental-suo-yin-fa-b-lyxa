"""Service facade for validating dual-zone reefer capacity delta streams."""

from __future__ import annotations

from typing import Any, Iterable

from cold_truck_index.core import load_project_config

from .contracts import DeltaBatchResult, ReeferDeltaRecord, ThermalZoneSpec
from .delta_validator import is_record_active_at, parse_half_open_window, validate_delta_payload


class ReeferDeltaIngestService:
    """Validates and normalizes incoming dual-zone reefer capacity deltas."""

    def __init__(self, zone_specs: dict[str, ThermalZoneSpec] | None = None) -> None:
        if zone_specs is not None:
            self.zone_specs = dict(zone_specs)
        else:
            self.zone_specs = self._load_default_zones()

    @staticmethod
    def _load_default_zones() -> dict[str, ThermalZoneSpec]:
        cfg = load_project_config("reefer_defaults.json")
        raw_zones = cfg.get("thermal_zones", {})
        specs: dict[str, ThermalZoneSpec] = {}
        for zone_key, item in raw_zones.items():
            specs[zone_key.upper()] = ThermalZoneSpec(
                zone_type=zone_key.upper(),
                label=str(item["label"]),
                target_temp_c=float(item["target_temp_c"]),
                min_temp_c=float(item["min_temp_c"]),
                max_temp_c=float(item["max_temp_c"]),
                min_compressor_bar=float(item["min_compressor_bar"]),
            )
        return specs

    def ingest_batch(self, raw_records: Iterable[dict[str, Any]]) -> DeltaBatchResult:
        """Validate a batch of raw capacity deltas and partition accepted vs rejected."""
        accepted = []
        rejected = []
        for item in raw_records:
            if not isinstance(item, dict):
                continue
            record, err = validate_delta_payload(item, self.zone_specs)
            if record is not None:
                accepted.append(record)
            elif err is not None:
                rejected.append(err)
        return DeltaBatchResult(accepted=tuple(accepted), rejected=tuple(rejected))

    def deserialize_records(self, raw_records: Iterable[dict[str, Any]]) -> tuple[ReeferDeltaRecord, ...]:
        """Rehydrate previously validated records, raising ValueError on any corruption."""
        result = self.ingest_batch(raw_records)
        if result.rejected:
            first = result.rejected[0]
            raise ValueError(f"Corrupt record {first.event_id}: {first.reason_code} ({first.detail})")
        return result.accepted

    def check_active_window(self, record: ReeferDeltaRecord, dispatch_iso: str) -> bool:
        """Return True iff record is non-tombstone and active at dispatch_iso [start, end)."""
        return is_record_active_at(record, dispatch_iso)

    @staticmethod
    def validate_window(start_raw: str, end_raw: str) -> dict[str, Any]:
        """Public helper to parse and validate a half-open dispatch window."""
        window = parse_half_open_window(start_raw, end_raw)
        return window.to_dict()
