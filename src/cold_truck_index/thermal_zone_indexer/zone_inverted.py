"""Inverted index builder with CJK+ASCII tokenization and generation config_hash verification."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from typing import Iterable

from cold_truck_index.reefer_delta_ingest.contracts import ReeferDeltaRecord

from .contracts import (
    IndexedReeferDoc,
    ZoneInvertedSnapshot,
    capacity_bucket_for_kg,
)


ASCII_TOKEN_RE = re.compile(r"[a-z0-9]+(?:[-_][a-z0-9]+)*", re.IGNORECASE)
CJK_SPAN_RE = re.compile(r"[\u4e00-\u9fff]+")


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


def build_zone_inverted_snapshot(
    records: Iterable[ReeferDeltaRecord],
    epoch_id: int,
    config_hash: str,
) -> ZoneInvertedSnapshot:
    """Build an immutable inverted posting snapshot for active records at epoch_id."""
    if not config_hash or not config_hash.strip():
        raise ValueError("config_hash must be non-empty when building ZoneInvertedSnapshot")

    docs: dict[str, IndexedReeferDoc] = {}
    zone_map: dict[str, list[str]] = defaultdict(list)
    corridor_map: dict[str, list[str]] = defaultdict(list)
    bucket_map: dict[str, list[str]] = defaultdict(list)
    term_map: dict[str, list[str]] = defaultdict(list)
    doc_freq: Counter[str] = Counter()

    total_len = 0
    for rec in records:
        if rec.is_tombstone or rec.available_kg <= 0.0:
            continue
        doc_key = rec.composite_key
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

    avg_doc_len = (total_len / len(docs)) if docs else 0.0
    return ZoneInvertedSnapshot(
        epoch_id=epoch_id,
        config_hash=config_hash,
        docs=docs,
        zone_postings={k: tuple(sorted(v)) for k, v in zone_map.items()},
        corridor_postings={k: tuple(sorted(v)) for k, v in corridor_map.items()},
        bucket_postings={k: tuple(sorted(v)) for k, v in bucket_map.items()},
        term_postings={k: tuple(sorted(v)) for k, v in term_map.items()},
        doc_freq=dict(doc_freq),
        avg_doc_len=avg_doc_len,
    )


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
