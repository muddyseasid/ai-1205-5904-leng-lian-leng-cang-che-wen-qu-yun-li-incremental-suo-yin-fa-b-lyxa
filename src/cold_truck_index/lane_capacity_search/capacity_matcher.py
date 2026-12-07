"""Multi-lane Z-Score/RRF fusion, stable Softmax, empty-recall guard, and batch parity."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from statistics import mean
from typing import Sequence

from cold_truck_index.reefer_delta_ingest.contracts import ThermalZoneSpec
from cold_truck_index.thermal_zone_indexer.contracts import (
    IndexedReeferDoc,
    ZoneInvertedSnapshot,
)

from .contracts import LaneCandidateHit, LaneSearchQuery, LaneSearchResponse


ASCII_Q_RE = re.compile(r"[a-z0-9]+(?:[-_][a-z0-9]+)*", re.IGNORECASE)
CJK_Q_RE = re.compile(r"[\u4e00-\u9fff]+")


def tokenize_query_terms(keywords: Sequence[str], corridor: str | None) -> tuple[str, ...]:
    """Tokenize query keywords and corridor into matching index terms."""
    parts = list(keywords)
    if corridor:
        parts.append(corridor)
    raw = " ".join(parts).lower()
    tokens: list[str] = []
    for m in ASCII_Q_RE.findall(raw):
        tokens.append(m)
        if "-" in m:
            tokens.extend(seg for seg in m.split("-") if seg)
    for span in CJK_Q_RE.findall(raw):
        for ch in span:
            tokens.append(ch)
        for idx in range(len(span) - 1):
            tokens.append(span[idx : idx + 2])
    return tuple(dict.fromkeys(tokens))


def parse_dispatch_epoch(dispatch_at: str | None) -> float | None:
    """Parse optional ISO-8601 dispatch timestamp into UTC epoch seconds."""
    if not dispatch_at:
        return None
    text = dispatch_at.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).timestamp()


def stable_softmax(logits: Sequence[float], temperature: float = 1.0) -> list[float]:
    """Compute numerically stable Softmax probabilities with max-shift."""
    if not logits:
        return []
    temp = max(float(temperature), 1e-6)
    finite_vals = [float(x) if math.isfinite(float(x)) else -1e9 for x in logits]
    scaled = [x / temp for x in finite_vals]
    max_val = max(scaled)
    exps = [math.exp(max(x - max_val, -700.0)) for x in scaled]
    denom = sum(exps)
    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / len(logits)
        return [uniform for _ in logits]
    return [val / denom for val in exps]


def zscore_normalize(values: Sequence[float]) -> list[float]:
    """Standardize a vector via Z-Score; returns 0.0 when variance is zero."""
    if not values:
        return []
    if len(values) == 1:
        return [0.0]
    mu = mean(values)
    var = sum((v - mu) ** 2 for v in values) / len(values)
    std = math.sqrt(var)
    if std <= 1e-12:
        return [0.0 for _ in values]
    return [(v - mu) / std for v in values]


def rrf_scores(values: Sequence[float], doc_keys: Sequence[str], rrf_k: int = 60) -> list[float]:
    """Compute Reciprocal Rank Fusion 1/(k + rank) with deterministic tie-breaking."""
    if not values:
        return []
    indexed = sorted(
        enumerate(zip(values, doc_keys)),
        key=lambda item: (-item[1][0], item[1][1]),
    )
    scores = [0.0] * len(values)
    for rank_1, (orig_idx, _) in enumerate(indexed, start=1):
        scores[orig_idx] = 1.0 / (rrf_k + rank_1)
    return scores


def _bm25_score(
    doc: IndexedReeferDoc,
    query_terms: tuple[str, ...],
    snapshot: ZoneInvertedSnapshot,
    k1: float = 1.2,
    b: float = 0.75,
) -> float:
    if not query_terms or not snapshot.docs:
        return 0.0
    total_docs = len(snapshot.docs)
    avg_len = max(snapshot.avg_doc_len, 1.0)
    doc_len = max(len(doc.tokens), 1)
    score = 0.0
    for term in query_terms:
        tf = doc.term_freqs.get(term, 0)
        if tf <= 0:
            continue
        # Defensive bound: df is counted on the same shift-document corpus as N and
        # the snapshot builder already guarantees df <= N; clamp anyway so a stale
        # or hand-built snapshot can never produce a negative IDF / ranking inversion.
        df = min(int(snapshot.doc_freq.get(term, 0)), total_docs)
        idf = math.log(1.0 + (total_docs - df + 0.5) / (df + 0.5))
        denom = tf + k1 * (1.0 - b + b * (doc_len / avg_len))
        score += idf * ((tf * (k1 + 1.0)) / max(denom, 1e-9))
    return score


def _thermal_margin_score(doc: IndexedReeferDoc, zone_specs: dict[str, ThermalZoneSpec]) -> float:
    spec = zone_specs.get(doc.record.zone_type)
    if spec is None:
        return 0.0
    temp_err = abs(doc.record.temp_c - spec.target_temp_c)
    pressure_margin = max(0.0, doc.record.compressor_bar - spec.min_compressor_bar)
    # Deliberately on [0, 100] scale to test heterogeneous Z-Score/RRF fusion
    return max(0.0, 80.0 - temp_err * 8.0) + min(20.0, pressure_margin * 4.0)


def _capacity_proximity_score(doc: IndexedReeferDoc, min_capacity_kg: float) -> float:
    excess_ratio = max(0.0, (doc.record.available_kg - min_capacity_kg) / max(doc.record.capacity_kg, 1.0))
    fit = 1.0 / (1.0 + excess_ratio)
    dist_score = 100.0 / (100.0 + doc.record.distance_km)
    return 0.6 * fit + 0.4 * dist_score


def rank_candidates_stateless(
    query: LaneSearchQuery,
    snapshot: ZoneInvertedSnapshot,
    zone_specs: dict[str, ThermalZoneSpec],
    lane_weights: dict[str, float],
    rrf_k: int = 60,
    temperature: float = 1.0,
) -> LaneSearchResponse:
    """Statelessly recall, fuse, and rank candidates for one query."""
    dispatch_ts = parse_dispatch_epoch(query.dispatch_at)

    def _hard_matches(rec) -> bool:
        """Query constraints independent of the dispatch-time window containment."""
        if query.zone_type and rec.zone_type != query.zone_type.upper():
            return False
        if query.corridor and rec.corridor != query.corridor.upper():
            return False
        if rec.available_kg < query.min_capacity_kg:
            return False
        return True

    # Anchors: shift documents whose half-open window contains the dispatch instant.
    anchors: list[IndexedReeferDoc] = []
    for key in sorted(snapshot.docs):
        doc = snapshot.docs[key]
        rec = doc.record
        if not _hard_matches(rec):
            continue
        if dispatch_ts is not None and not rec.window.contains_ts(dispatch_ts):
            continue
        anchors.append(doc)

    # Empty recall set / all-filtered-out graceful degradation
    if not anchors:
        return LaneSearchResponse(
            query_id=query.query_id,
            epoch_id=snapshot.epoch_id,
            config_hash=snapshot.config_hash,
            total_candidates=0,
            hits=(),
            degraded=True,
            degrade_reason="EMPTY_RECALL_CANDIDATES",
            softmax_sum=0.0,
            anchor_count=0,
            adjacent_count=0,
            adjacent_hits=(),
        )

    # Adjacent-shift expansion: for each time-covering anchor, pull the immediate
    # neighboring shifts of the same truck + same temperature zone (time-ordered).
    # Neighbors pass the same zone/corridor/capacity hard filters but are not required
    # to contain the dispatch instant (that is precisely why they are "adjacent").
    adjacency_meta: dict[str, tuple[int, str]] = {
        doc.doc_key: (0, "ON_TIME") for doc in anchors
    }
    candidates: list[IndexedReeferDoc] = list(anchors)
    if query.adjacency_enabled and dispatch_ts is not None:
        groups: dict[str, list[IndexedReeferDoc]] = defaultdict(list)
        for doc in snapshot.docs.values():
            if _hard_matches(doc.record):
                groups[doc.record.composite_key].append(doc)
        for siblings in groups.values():
            siblings.sort(
                key=lambda d: (
                    d.record.window.start_ts,
                    d.record.window.end_ts,
                    d.doc_key,
                )
            )
        for anchor in anchors:
            siblings = groups.get(anchor.record.composite_key, [])
            try:
                position = next(i for i, d in enumerate(siblings) if d.doc_key == anchor.doc_key)
            except StopIteration:
                continue
            for distance in range(1, query.adjacent_radius + 1):
                for idx, relation in (
                    (position - distance, "PREVIOUS_SHIFT"),
                    (position + distance, "NEXT_SHIFT"),
                ):
                    if not (0 <= idx < len(siblings)):
                        continue
                    neighbor = siblings[idx]
                    if neighbor.doc_key in adjacency_meta:
                        continue
                    adjacency_meta[neighbor.doc_key] = (distance, relation)
                    candidates.append(neighbor)

    query_terms = tokenize_query_terms(query.keywords, query.corridor)
    doc_keys = [d.doc_key for d in candidates]
    bm25_raws = [_bm25_score(d, query_terms, snapshot) for d in candidates]
    thermal_raws = [_thermal_margin_score(d, zone_specs) for d in candidates]
    prox_raws = [_capacity_proximity_score(d, query.min_capacity_kg) for d in candidates]

    z_bm25 = zscore_normalize(bm25_raws)
    z_thermal = zscore_normalize(thermal_raws)
    z_prox = zscore_normalize(prox_raws)

    r_bm25 = rrf_scores(bm25_raws, doc_keys, rrf_k=rrf_k)
    r_thermal = rrf_scores(thermal_raws, doc_keys, rrf_k=rrf_k)
    r_prox = rrf_scores(prox_raws, doc_keys, rrf_k=rrf_k)

    w_bm25 = float(lane_weights.get("bm25_corridor", 0.42))
    w_thermal = float(lane_weights.get("thermal_margin", 0.33))
    w_prox = float(lane_weights.get("capacity_proximity", 0.25))

    z_fusions = [
        w_bm25 * zb + w_thermal * zt + w_prox * zp
        for zb, zt, zp in zip(z_bm25, z_thermal, z_prox)
    ]
    rrf_fusions = [
        w_bm25 * rb + w_thermal * rt + w_prox * rp
        for rb, rt, rp in zip(r_bm25, r_thermal, r_prox)
    ]
    # Scale RRF into comparable range with Z-Score fusion
    final_scores = [0.65 * zf + 0.35 * (rf * rrf_k) for zf, rf in zip(z_fusions, rrf_fusions)]

    # Two-stage deterministic ordering: shifts that actually cover the dispatch
    # instant (ON_TIME anchors) always precede expanded adjacent shifts; within each
    # group the hybrid fusion score dominates, with adjacency distance and doc key as
    # stable tie-breakers. Reported fusion scores and softmax probabilities are not
    # modified by this ordering preference.
    def _order_key(idx: int) -> tuple[int, float, int, str]:
        doc = candidates[idx]
        adj_distance, adj_relation = adjacency_meta.get(doc.doc_key, (0, "ON_TIME"))
        group = 0 if adj_relation == "ON_TIME" else 1
        return (group, -final_scores[idx], adj_distance, doc.doc_key)

    order = sorted(range(len(candidates)), key=_order_key)[: max(query.top_k, 1)]

    top_logits = [final_scores[idx] for idx in order]
    probs = stable_softmax(top_logits, temperature=temperature)

    hits: list[LaneCandidateHit] = []
    adjacent_hits: list[LaneCandidateHit] = []
    for rank_idx, (cand_idx, prob) in enumerate(zip(order, probs), start=1):
        doc = candidates[cand_idx]
        rec = doc.record
        adj_distance, adj_relation = adjacency_meta.get(doc.doc_key, (0, "ON_TIME"))
        is_adjacent = adj_relation != "ON_TIME"
        hit = LaneCandidateHit(
            rank=rank_idx,
            truck_id=rec.truck_id,
            plate_no=rec.plate_no,
            corridor=rec.corridor,
            zone_type=rec.zone_type,
            available_kg=rec.available_kg,
            temp_c=rec.temp_c,
            compressor_bar=rec.compressor_bar,
            bm25_raw=bm25_raws[cand_idx],
            thermal_raw=thermal_raws[cand_idx],
            proximity_raw=prox_raws[cand_idx],
            zscore_fusion=z_fusions[cand_idx],
            rrf_fusion=rrf_fusions[cand_idx],
            final_score=final_scores[cand_idx],
            softmax_prob=prob,
            shift_key=doc.shift_key,
            window_start=rec.window.start_iso,
            window_end=rec.window.end_iso,
            dispatch_departure_at=rec.window.start_iso,
            adjacent=is_adjacent,
            adjacency_relation=adj_relation,
            adjacency_distance=adj_distance,
        )
        hits.append(hit)
        if is_adjacent:
            adjacent_hits.append(hit)

    return LaneSearchResponse(
        query_id=query.query_id,
        epoch_id=snapshot.epoch_id,
        config_hash=snapshot.config_hash,
        total_candidates=len(candidates),
        hits=tuple(hits),
        degraded=False,
        degrade_reason=None,
        softmax_sum=round(sum(probs), 6),
        anchor_count=len(anchors),
        adjacent_count=len(adjacent_hits),
        adjacent_hits=tuple(adjacent_hits),
    )
