"""Usecase: read-only hybrid search Q&A (`问雷达`) over issues, observations, and artifacts."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from inforadar.contracts.artifact import ArtifactScope, StorageTier
from inforadar.contracts.issue import Card
from inforadar.contracts.observation import Observation
from inforadar.domain.effort import choose_ask_effort
from inforadar.domain.tokenizer import tokenize_query
from inforadar.ports.reader import CardSynthesizerPort
from inforadar.ports.search import HybridSearchPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort


@dataclass(frozen=True)
class AskHit:
    """Single verified evidence hit returned to CLI/Web UI."""

    kind: str
    ref_id: str
    source: str
    snippet: str
    score: float
    artifact_a: int | None = None
    issue_id: str | None = None
    card_id: str | None = None
    channel: str = ""
    scope: str = "public"
    posted_ms: int | None = None


@dataclass(frozen=True)
class AskAnswer:
    """Bounded read-only answer returned by Ask Radar."""

    query: str
    answer: str
    hits: tuple[AskHit, ...]
    degraded: bool = False
    used_llm: bool = False
    effort_used: str = ""
    vector_enabled: bool = False
    local_evidence_protected: bool = False
    suggested_watch_query: str = ""


def _is_local_card(card: Card) -> bool:
    return card.card_id.startswith("card-local-") or "local_scope_cloud_blocked" in card.unknowns


def _is_local_obs(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns


def _detect_vector_enabled(hybrid_search: HybridSearchPort | None) -> bool:
    if hybrid_search is None:
        return False
    flag = getattr(hybrid_search, "has_vectors", None)
    if isinstance(flag, bool):
        return flag
    vectors, embedder = getattr(hybrid_search, "_vectors", None), getattr(hybrid_search, "_embedder", None)
    is_avail = getattr(embedder, "is_available", None) if vectors is not None else None
    if not callable(is_avail):
        return False
    try:
        return bool(is_avail())
    except Exception:
        return False


def _obs_text_blob(obs: Observation) -> str:
    parts = [x for f in obs.facts for x in (f.subject, f.claim, f.quote)]
    parts.extend(x for v in obs.voices for x in (v.position, v.rationale, v.dispute, v.quote))
    parts.extend(obs.unknowns)
    return " ".join(p for p in parts if p)


def _hit_to_snippet(hit: AskHit) -> dict[str, Any]:
    return {
        "kind": hit.kind, "ref_id": hit.ref_id, "artifact_a": hit.artifact_a,
        "issue_id": hit.issue_id, "card_id": hit.card_id, "source": hit.source,
        "channel": hit.channel, "scope": hit.scope, "posted_ms": hit.posted_ms,
        "snippet": hit.snippet,
    }


def _append_unique_obs(target: list[Observation], seen_ids: set[str], items: Sequence[Observation]) -> None:
    for obs in items:
        if obs.obs_id not in seen_ids:
            seen_ids.add(obs.obs_id)
            target.append(obs)


def _matches_query(blob_lower: str, q_lower: str, tokens: list[str]) -> bool:
    return q_lower in blob_lower or any(tok in blob_lower for tok in tokens)


def _collect_artifact_hit(
    kind: str, artifact_a: int, score: float,
    radar_store: RadarStorePort, derived_store: DerivedStorePort,
    seen_refs: set[str], seen_obs_ids: set[str], matched_obs: list[Observation],
) -> AskHit | None:
    art = radar_store.get_artifact(artifact_a)
    if art is None or art.storage == StorageTier.STUB:
        return None
    ref = f"artifact:{art.a}"
    if ref in seen_refs:
        return None
    seen_refs.add(ref)
    segs = derived_store.get_segments_for_artifact(artifact_a)
    _append_unique_obs(matched_obs, seen_obs_ids, derived_store.list_observations_for_segments([s.segment_id for s in segs]))
    snippet = segs[0].text[:180] if segs else (art.body.text[:180] if art.body else "")
    return AskHit(
        kind=kind, ref_id=ref, source=art.source, snippet=snippet, score=float(score),
        artifact_a=art.a, channel=art.channel, scope=art.scope.value, posted_ms=art.posted_ms,
    )


def ask_radar(
    query: str,
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    hybrid_search: HybridSearchPort | None = None,
    synthesizer: CardSynthesizerPort | None = None,
    limit: int = 8,
    now_ms: int | None = None,
    effort_mode: str = "auto",
) -> AskAnswer:
    """Answer a user query read-only without holding DB locks or triggering BlindRead."""
    clean_query = query.strip()
    if not clean_query:
        return AskAnswer(query=query, answer="请输入有效检索词。", hits=(), degraded=False)

    bounded_limit = max(1, min(limit, 20))
    tokenized = tokenize_query(clean_query)
    tokens = [tok for tok in tokenized.split() if len(tok) >= 2]
    q_lower = clean_query.lower()

    hits: list[AskHit] = []
    seen_refs: set[str] = set()
    matched_cards: list[Card] = []
    seen_card_ids: set[str] = set()
    matched_obs: list[Observation] = []
    seen_obs_ids: set[str] = set()
    degraded = False
    vector_enabled = _detect_vector_enabled(hybrid_search)

    # 1. Published issues & cards (row-by-row JSON prefilter when store supports it).
    iter_cards_fn = getattr(radar_store, "iter_matching_issue_cards", None)
    if callable(iter_cards_fn):
        for issue_id, slot, card in iter_cards_fn(q_lower, tokens, issue_limit=40):
            if card.card_id not in seen_card_ids:
                seen_card_ids.add(card.card_id)
                matched_cards.append(card)
            ref = f"issue:{issue_id}/{card.card_id}"
            if ref not in seen_refs:
                seen_refs.add(ref)
                hits.append(AskHit(
                    kind="issue_card", ref_id=ref, source=slot,
                    snippet=f"[{card.tier.value}] {card.title}：{card.summary[:180]}", score=1.0,
                    issue_id=issue_id, card_id=card.card_id, channel="",
                    scope="local" if _is_local_card(card) else "public", posted_ms=None,
                ))
    else:
        for issue in radar_store.list_issues(limit=40):
            for card in issue.cards:
                blob = f"{card.title}\n{card.summary}\n{' '.join(s.text for s in card.statements[:6])}\n{' '.join(card.unknowns)}".lower()
                if not _matches_query(blob, q_lower, tokens):
                    continue
                if card.card_id not in seen_card_ids:
                    seen_card_ids.add(card.card_id)
                    matched_cards.append(card)
                ref = f"issue:{issue.id}/{card.card_id}"
                if ref not in seen_refs:
                    seen_refs.add(ref)
                    hits.append(AskHit(
                        kind="issue_card", ref_id=ref, source=issue.slot,
                        snippet=f"[{card.tier.value}] {card.title}：{card.summary[:180]}", score=1.0,
                        issue_id=issue.id, card_id=card.card_id, channel=issue.recipe.mode.value,
                        scope="local" if _is_local_card(card) else "public", posted_ms=issue.at_ms,
                    ))

    # 2. Hybrid search (vector + FTS5 + graph), re-verified against RadarStorePort.
    if hybrid_search is not None:
        try:
            ranked = hybrid_search.search(clean_query, limit=bounded_limit, now_ms=now_ms)
        except Exception:
            ranked, degraded = (), True
        for artifact_a, score in ranked:
            hit = _collect_artifact_hit("artifact", artifact_a, score, radar_store, derived_store, seen_refs, seen_obs_ids, matched_obs)
            if hit is not None:
                hits.append(hit)
    else:
        degraded = True

    # 3. Lexical FTS5 fallback when under bounded_limit.
    if tokenized and len(hits) < bounded_limit:
        for _doc_id, artifact_a, score in derived_store.search_fts(tokenized, limit=bounded_limit):
            hit = _collect_artifact_hit("artifact_fts", artifact_a, score, radar_store, derived_store, seen_refs, seen_obs_ids, matched_obs)
            if hit is not None:
                hits.append(hit)

    # 4. Recent observations scan for fresh/unpublished items (row-by-row prefilter when available).
    if len(hits) < bounded_limit:
        iter_obs_fn = getattr(derived_store, "iter_matching_recent_observations", None)
        obs_iter = (
            iter_obs_fn(q_lower, tokens, limit=1500)
            if callable(iter_obs_fn)
            else derived_store.list_recent_observations(since_ms=0, limit=1500)
        )
        for obs in obs_iter:
            if obs.obs_id in seen_obs_ids:
                continue
            blob = _obs_text_blob(obs)
            if not callable(iter_obs_fn) and not _matches_query(blob.lower(), q_lower, tokens):
                continue
            seen_obs_ids.add(obs.obs_id)
            matched_obs.append(obs)
            ref = f"obs:{obs.obs_id}"
            if ref not in seen_refs and len(hits) < bounded_limit:
                seen_refs.add(ref)
                snip = (obs.facts[0].claim if obs.facts else (obs.voices[0].position if obs.voices else blob))[:180]
                hits.append(AskHit(
                    kind="observation", ref_id=ref, source=obs.reader_model, snippet=snip, score=0.5,
                    channel=obs.segment_id, scope="local" if _is_local_obs(obs) else "public", posted_ms=obs.created_ms,
                ))

    # Cross-check authoritative artifact scopes for matched observations (P0-01 defense in depth).
    obs_local_ids: set[str] = {o.obs_id for o in matched_obs if _is_local_obs(o)}
    seg_map_fn = getattr(derived_store, "get_segment_artifact_map", None)
    if callable(seg_map_fn) and matched_obs:
        seg_to_a = seg_map_fn(sorted({o.segment_id for o in matched_obs if o.segment_id}))
        for obs in matched_obs:
            art_a = seg_to_a.get(obs.segment_id)
            if art_a is not None:
                art = radar_store.get_artifact(int(art_a))
                if art is not None and art.scope == ArtifactScope.LOCAL:
                    obs_local_ids.add(obs.obs_id)

    bounded_hits = tuple(hits[:bounded_limit])
    # Hard P0-01 privacy split: never forward local evidence to cloud synthesizer.
    cloud_cards = [c for c in matched_cards if not _is_local_card(c)]
    cloud_obs = [o for o in matched_obs if o.obs_id not in obs_local_ids]
    obs_by_seg_local = {o.segment_id for o in matched_obs if o.obs_id in obs_local_ids}
    local_hit_refs = {
        h.ref_id for h in bounded_hits
        if h.scope == ArtifactScope.LOCAL.value
        or (h.artifact_a is not None and (art := radar_store.get_artifact(h.artifact_a)) is not None and art.scope == ArtifactScope.LOCAL)
        or (h.kind == "observation" and h.channel in obs_by_seg_local)
    }
    cloud_hits = [h for h in bounded_hits if h.ref_id not in local_hit_refs]
    local_count = len(local_hit_refs)
    local_protected = bool(
        local_count or obs_local_ids or any(_is_local_card(c) for c in matched_cards)
    )

    distinct_sources = len({h.source for h in bounded_hits if h.source})
    has_dispute = any(bool(c.disputes or c.required_counterclaims) for c in matched_cards) or any(
        bool(v.dispute) for o in matched_obs for v in o.voices
    )
    available_levels: tuple[str, ...] = ()
    opts_fn = getattr(synthesizer, "get_reasoning_options", None) if synthesizer is not None else None
    if callable(opts_fn):
        try:
            opts = opts_fn()
            raw_levels = opts.get("reasoning_levels") if isinstance(opts, dict) else None
            if isinstance(raw_levels, (list, tuple)):
                available_levels = tuple(str(x) for x in raw_levels if str(x).strip())
        except Exception:
            available_levels = ()
    effort_used = choose_ask_effort(
        clean_query, len(bounded_hits), distinct_sources, has_dispute,
        requested_effort=effort_mode, available_levels=available_levels,
    )
    used_llm = False

    if synthesizer is not None and (cloud_cards or cloud_obs or cloud_hits):
        try:
            synth_fn = getattr(synthesizer, "answer_question_with_effort", None)
            if callable(synth_fn):
                answer = synth_fn(
                    clean_query, cloud_cards[:6], cloud_obs[:12],
                    effort=effort_used, evidence_snippets=[_hit_to_snippet(h) for h in cloud_hits[:12]],
                )
                used_llm = bool(getattr(synthesizer, "last_ask_used_llm", False))
                effort_used = str(getattr(synthesizer, "last_ask_effort", "") or effort_used)
            else:
                answer = synthesizer.answer_question(clean_query, cloud_cards[:6], cloud_obs[:12])
        except Exception:
            degraded = True
            answer = _deterministic_answer(clean_query, bounded_hits, local_protected=local_protected)
    else:
        answer = _deterministic_answer(clean_query, bounded_hits, local_protected=local_protected)

    if local_protected and "本地私密已保护" not in answer:
        note = f"另有 {local_count} 条 `scope='local'` 证据" if local_count else "另有本地受限证据"
        answer = f"{answer}\n\n> **本地私密已保护**：{note}仅在本地检索展示，未发送至云端模型。"

    return AskAnswer(
        query=clean_query, answer=answer, hits=bounded_hits, degraded=degraded,
        used_llm=used_llm, effort_used=effort_used, vector_enabled=vector_enabled,
        local_evidence_protected=local_protected, suggested_watch_query=clean_query[:80],
    )


def _deterministic_answer(query: str, hits: tuple[AskHit, ...], *, local_protected: bool = False) -> str:
    if not hits:
        return f"在已归档刊物与原文索引中未找到与「{query}」直接匹配的证据。"
    lines = [f"共命中 {len(hits)} 条已核验记录（只读检索，未触发历史重读）："]
    for idx, hit in enumerate(hits[:6], start=1):
        tag = f"{hit.source}/{hit.channel}" if hit.channel else hit.source
        lines.append(f"{idx}. [{tag}] {hit.snippet} ({hit.ref_id})")
    if local_protected:
        lines.append("\n> **本地私密已保护**：命中包含 `scope='local'` 记录，全程仅在本地展示。")
    return "\n".join(lines)
