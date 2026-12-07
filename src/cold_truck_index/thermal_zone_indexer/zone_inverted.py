"""Inverted index builder with CJK+ASCII tokenization and generation config_hash verification."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any, Iterable

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord

from .contracts import (
    IndexedReeferDoc,
    ZoneInvertedSnapshot,
    capacity_bucket_for_kg,
)


ASCII_TOKEN_RE = re.compile(r"[a-z0-9]+(?:[-_][a-z0-9]+)*", re.IGNORECASE)
CJK_SPAN_RE = re.compile(r"[一-鿿]+")  # CJK Unified Ideographs U+4E00..U+9FFF

# Default dispatch-period buckets derived from the shift window start (UTC hour).
# Boundaries are half-open like the operating windows themselves.
DEFAULT_SHIFT_PERIODS: tuple[tuple[str, str, int, int], ...] = (
    ("NIGHT", "夜间班", 0, 6),
    ("MORNING", "早班", 6, 12),
    ("NOON", "午班", 12, 14),
    ("AFTERNOON", "下午班", 14, 18),
    ("EVENING", "晚班", 18, 24),
)


def tokenize_lane_text(text: str) -> tuple[str, ...]:
    """Tokenize corridor codes, hub names, and tags into ASCII words + CJK bigrams/unigrams."""
    if not text:
        return ()
    tokens: list[str] = []
    lowered = text.lower()
    for match in ASCII_TOKEN_RE.findall(lowered):
        tokens.append(match)
        if "-" in match:
            tokens.extend(part for part in match.split("-") if part)
    for span in CJK_SPAN_RE.findall(lowered):
        for ch in span:
            tokens.append(ch)
        for idx in range(len(span) - 1):
            tokens.append(span[idx : idx + 2])
    return tuple(tokens)


def build_doc_tokens(record: ReeferDeltaRecord) -> tuple[str, ...]:
    """Extract searchable terms from a reefer capacity record."""
    parts = [
        record.corridor,
        record.origin_hub,
        record.dest_hub,
        record.zone_type,
        record.unit_model,
        record.plate_no,
        " ".join(record.tags),
    ]
    return tokenize_lane_text(" ".join(parts))


def _shift_start_hour(record: ReeferDeltaRecord) -> int:
    """Return the UTC hour-of-day of a shift's window start."""
    return datetime.fromtimestamp(record.window.start_ts, tz=timezone.utc).hour


def period_for_hour(hour: int, periods: Iterable[tuple[str, str, int, int]] = DEFAULT_SHIFT_PERIODS) -> tuple[str, str]:
    """Map a UTC start hour to a (period_code, period_label) bucket."""
    for code, label, start_hour, end_hour in periods:
        if start_hour <= hour < end_hour:
            return code, label
    # Wrap-around bucket (e.g. hour 23 with a [18,24) rule already covers it; keep safe).
    return "NIGHT", "夜间班"


def build_zone_inverted_snapshot(
    records: Iterable[ReeferDeltaRecord],
    epoch_id: int,
    config_hash: str,
) -> ZoneInvertedSnapshot:
    """Build an immutable inverted posting snapshot for active records at epoch_id.

    Each active shift record becomes one shift-level document keyed by
    ``record.shift_key`` (truck + zone + window), so the early and noon shifts of
    the same truck/zone published in one batch are both indexed and independently
    retrievable at their own departure times. Document frequency counts each
    document at most once per term and therefore never exceeds the document total.
    """
    if not config_hash or not config_hash.strip():
        raise ValueError("config_hash must be non-empty when building ZoneInvertedSnapshot")

    docs: dict[str, IndexedReeferDoc] = {}
    zone_map: dict[str, list[str]] = defaultdict(list)
    corridor_map: dict[str, list[str]] = defaultdict(list)
    bucket_map: dict[str, list[str]] = defaultdict(list)
    term_map: dict[str, list[str]] = defaultdict(list)
    doc_freq: Counter[str] = Counter()
    vehicle_zones: set[str] = set()
    vehicle_ids: set[str] = set()

    total_len = 0
    for rec in records:
        if rec.is_tombstone or rec.available_kg <= 0.0:
            continue
        doc_key = rec.shift_key
        # Defensive de-duplication: if the same shift key is supplied twice (e.g.
        # a raw batch without compaction), keep the newest sequence version.
        existing = docs.get(doc_key)
        if existing is not None and existing.record.seq_no > rec.seq_no:
            continue
        tokens = build_doc_tokens(rec)
        tf = dict(Counter(tokens))
        bucket = capacity_bucket_for_kg(rec.available_kg)
        indexed = IndexedReeferDoc(
            doc_key=doc_key,
            record=rec,
            capacity_bucket=bucket,
            tokens=tokens,
            term_freqs=tf,
        )
        docs[doc_key] = indexed
        total_len += len(tokens)
        zone_map[rec.zone_type].append(doc_key)
        corridor_map[rec.corridor].append(doc_key)
        bucket_map[bucket].append(doc_key)
        for term in tf:
            term_map[term].append(doc_key)
            doc_freq[term] += 1

        # Vehicle-zone weighting caliber membership: one document per
        # truck+zone regardless of how many shifts that truck schedules.
        vehicle_zones.add(rec.composite_key)
        vehicle_ids.add(rec.truck_id)

    # Distinct vehicle-zone document frequency: a term counts once per truck+zone
    # even when that vehicle publishes many dense shifts containing the term.
    vehicle_term_freq: Counter[str] = Counter()
    vehicle_term_docs: dict[str, set[str]] = defaultdict(set)
    for doc in docs.values():
        ck = doc.record.composite_key
        for term in doc.term_freqs:
            if doc.term_freqs[term] > 0:
                vehicle_term_docs[ck].add(term)
    for terms in vehicle_term_docs.values():
        for term in terms:
            vehicle_term_freq[term] += 1

    avg_doc_len = (total_len / len(docs)) if docs else 0.0
    snapshot = ZoneInvertedSnapshot(
        epoch_id=epoch_id,
        config_hash=config_hash,
        docs=docs,
        zone_postings={k: tuple(sorted(v)) for k, v in zone_map.items()},
        corridor_postings={k: tuple(sorted(v)) for k, v in corridor_map.items()},
        bucket_postings={k: tuple(sorted(v)) for k, v in bucket_map.items()},
        term_postings={k: tuple(sorted(v)) for k, v in term_map.items()},
        doc_freq=dict(doc_freq),
        avg_doc_len=avg_doc_len,
        vehicle_doc_freq=dict(vehicle_term_freq),
        vehicle_doc_count=len(vehicle_zones),
        weight_basis="shift",
    )
    # Hard invariant guard: df under either caliber must never exceed its corpus N.
    violations = snapshot.weighting_invariants()
    if violations:
        # The construction above makes this unreachable, but never emit a snapshot
        # whose IDF would be distorted by df > N.
        raise ValueError("; ".join(violations))
    return snapshot


def intersect_postings(
    snapshot: ZoneInvertedSnapshot,
    zone_type: str | None = None,
    corridor: str | None = None,
    min_capacity_kg: float = 0.0,
) -> list[IndexedReeferDoc]:
    """Filter candidate documents via inverted postings and capacity constraints."""
    candidate_keys: set[str] | None = None

    if zone_type:
        keys = set(snapshot.zone_postings.get(zone_type.upper(), ()))
        candidate_keys = keys if candidate_keys is None else candidate_keys & keys

    if corridor:
        keys = set(snapshot.corridor_postings.get(corridor.upper(), ()))
        if keys:
            candidate_keys = keys if candidate_keys is None else candidate_keys & keys

    if candidate_keys is None:
        candidate_keys = set(snapshot.docs.keys())

    matched: list[IndexedReeferDoc] = []
    for key in sorted(candidate_keys):
        doc = snapshot.docs.get(key)
        if doc is None:
            continue
        if doc.record.available_kg >= min_capacity_kg:
            matched.append(doc)
    return matched


def group_shifts_by_truck_zone(
    snapshot: ZoneInvertedSnapshot,
    zone_type: str | None = None,
    corridor: str | None = None,
    min_capacity_kg: float = 0.0,
) -> dict[str, list[IndexedReeferDoc]]:
    """Group shift documents by same truck + same temperature zone, time-ordered.

    The returned mapping key is ``truck_id::zone_type`` and each list is sorted by
    window start (then end and doc key), which defines the adjacent-shift order.
    Optional hard filters mirror the search query constraints (zone/corridor/capacity)
    but intentionally do NOT apply the dispatch-time containment filter.
    """
    groups: dict[str, list[IndexedReeferDoc]] = defaultdict(list)
    for doc in snapshot.docs.values():
        rec = doc.record
        if zone_type and rec.zone_type != zone_type.upper():
            continue
        if corridor and rec.corridor != corridor.upper():
            continue
        if rec.available_kg < min_capacity_kg:
            continue
        groups[rec.composite_key].append(doc)
    for key in groups:
        groups[key].sort(
            key=lambda d: (
                d.record.window.start_ts,
                d.record.window.end_ts,
                d.doc_key,
            )
        )
    return dict(groups)


def find_adjacent_shifts(
    snapshot: ZoneInvertedSnapshot,
    doc_key: str,
    radius: int = 1,
    zone_type: str | None = None,
    corridor: str | None = None,
    min_capacity_kg: float = 0.0,
) -> tuple[tuple[IndexedReeferDoc, str, int], ...]:
    """Return the immediate neighboring shifts of ``doc_key`` for the same truck+zone.

    Results are ``(doc, relation, distance)`` tuples where relation is
    ``PREVIOUS_SHIFT`` (earlier window start) or ``NEXT_SHIFT`` (later window start)
    and distance is the positional gap in the time-ordered shift list (1 = adjacent).
    The anchor document itself is never included.
    """
    anchor = snapshot.docs.get(doc_key)
    if anchor is None:
        return ()
    groups = group_shifts_by_truck_zone(
        snapshot,
        zone_type=zone_type or anchor.record.zone_type,
        corridor=corridor,
        min_capacity_kg=min_capacity_kg,
    )
    siblings = groups.get(anchor.record.composite_key, [])
    try:
        position = next(i for i, doc in enumerate(siblings) if doc.doc_key == doc_key)
    except StopIteration:
        return ()
    radius = max(0, min(int(radius), 10))
    neighbors: list[tuple[IndexedReeferDoc, str, int]] = []
    for distance in range(1, radius + 1):
        prev_idx = position - distance
        next_idx = position + distance
        if prev_idx >= 0:
            neighbors.append((siblings[prev_idx], "PREVIOUS_SHIFT", distance))
        if next_idx < len(siblings):
            neighbors.append((siblings[next_idx], "NEXT_SHIFT", distance))
    return tuple(neighbors)


def build_shift_supply_statistics(
    snapshot: ZoneInvertedSnapshot,
    periods: Iterable[tuple[str, str, int, int]] = DEFAULT_SHIFT_PERIODS,
) -> dict[str, Any]:
    """Aggregate active shift supply by dispatch time period (分班统计).

    Reflects supply (shift count, distinct trucks, available/capacity kg) in each
    time slot while also reporting per-truck shift density and the dual df calibers,
    so dense scheduling of one truck is visible rather than silently inflating
    keyword weights.
    """
    period_specs = tuple(periods)
    buckets: dict[str, dict[str, Any]] = {}
    for code, label, _start, _end in period_specs:
        buckets[code] = {
            "period": code,
            "label": label,
            "shift_count": 0,
            "truck_ids": set(),
            "vehicle_zones": set(),
            "available_kg": 0.0,
            "capacity_kg": 0.0,
        }

    truck_density: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "truck_id": "",
            "plate_no": "",
            "shift_count": 0,
            "vehicle_zones": set(),
            "available_kg": 0.0,
        }
    )

    for doc in snapshot.docs.values():
        rec = doc.record
        code, label = period_for_hour(_shift_start_hour(rec), period_specs)
        bucket = buckets[code]
        bucket["label"] = label
        bucket["shift_count"] += 1
        bucket["truck_ids"].add(rec.truck_id)
        bucket["vehicle_zones"].add(rec.composite_key)
        bucket["available_kg"] += rec.available_kg
        bucket["capacity_kg"] += rec.capacity_kg

        density = truck_density[rec.truck_id]
        density["truck_id"] = rec.truck_id
        density["plate_no"] = rec.plate_no
        density["shift_count"] += 1
        density["vehicle_zones"].add(rec.composite_key)
        density["available_kg"] += rec.available_kg

    by_period = []
    for code, _label, _s, _e in period_specs:
        bucket = buckets[code]
        by_period.append(
            {
                "period": bucket["period"],
                "label": bucket["label"],
                "window_hours": [_s, _e],
                "shift_count": bucket["shift_count"],
                "truck_count": len(bucket["truck_ids"]),
                "vehicle_zone_count": len(bucket["vehicle_zones"]),
                "available_kg": round(bucket["available_kg"], 3),
                "capacity_kg": round(bucket["capacity_kg"], 3),
            }
        )

    truck_shift_density = sorted(
        (
            {
                "truck_id": item["truck_id"],
                "plate_no": item["plate_no"],
                "shift_count": item["shift_count"],
                "vehicle_zone_count": len(item["vehicle_zones"]),
                "available_kg": round(item["available_kg"], 3),
            }
            for item in truck_density.values()
        ),
        key=lambda item: (-item["shift_count"], item["truck_id"]),
    )

    return {
        "epoch_id": snapshot.epoch_id,
        "config_hash": snapshot.config_hash,
        "total_shifts": snapshot.active_doc_count,
        "total_trucks": len({doc.record.truck_id for doc in snapshot.docs.values()}),
        "total_vehicle_zones": snapshot.vehicle_doc_count,
        "total_available_kg": snapshot.total_available_kg,
        "by_period": by_period,
        "truck_shift_density": truck_shift_density,
        "weighting": {
            "shift_basis": {
                "document_total": snapshot.active_doc_count,
                "max_doc_freq": max(snapshot.doc_freq.values(), default=0),
                "doc_freq": dict(snapshot.doc_freq),
                "within_bounds": snapshot.doc_freq_within_bounds(),
            },
            "vehicle_zone_basis": {
                "document_total": snapshot.vehicle_doc_count,
                "max_doc_freq": max(snapshot.vehicle_doc_freq.values(), default=0),
                "doc_freq": dict(snapshot.vehicle_doc_freq),
                "within_bounds": all(
                    df <= snapshot.vehicle_doc_count
                    for df in snapshot.vehicle_doc_freq.values()
                ),
            },
            "violations": list(snapshot.weighting_invariants()),
        },
    }


def list_shift_documents(
    snapshot: ZoneInvertedSnapshot,
    zone_type: str | None = None,
    corridor: str | None = None,
) -> list[dict[str, Any]]:
    """List every shift document with its scheduling identity for API inspection."""
    items: list[dict[str, Any]] = []
    for doc in sorted(snapshot.docs.values(), key=lambda d: (d.record.window.start_ts, d.doc_key)):
        rec = doc.record
        if zone_type and rec.zone_type != zone_type.upper():
            continue
        if corridor and rec.corridor != corridor.upper():
            continue
        items.append(
            {
                "shift_key": doc.shift_key,
                "doc_key": doc.doc_key,
                "composite_key": doc.composite_key,
                "event_id": rec.event_id,
                "seq_no": rec.seq_no,
                "truck_id": rec.truck_id,
                "plate_no": rec.plate_no,
                "corridor": rec.corridor,
                "zone_type": rec.zone_type,
                "capacity_bucket": doc.capacity_bucket,
                "available_kg": round(rec.available_kg, 3),
                "capacity_kg": round(rec.capacity_kg, 3),
                "window_start": rec.window.start_iso,
                "window_end": rec.window.end_iso,
                "start_ts": rec.window.start_ts,
                "end_ts": rec.window.end_ts,
            }
        )
    return items


# Compatibility aliases for callers using the shorter / alternate feature names.
get_adjacent_shifts = find_adjacent_shifts
build_shift_stats = build_shift_supply_statistics
summarize_shift_supply = build_shift_supply_statistics
