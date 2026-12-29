"""Real LLM Synthesize and Compress helpers via MagpieClient (zero domain imports)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

import httpx

from inforadar.adapters.magpie.client import (
    LocalScopeCloudLeakError, MagpieBudgetError, MagpieClient, MagpieQuarantinedError, MagpieTruncationError,
)
from inforadar.adapters.magpie.prompts import load_prompt
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import Counterclaim, DisputeEntry, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic

_RECOVERABLE_ERRORS = (
    MagpieBudgetError, MagpieQuarantinedError, MagpieTruncationError,
    httpx.HTTPError, ValueError, KeyError, json.JSONDecodeError,
)
_TIER_RANK = {CardTier.FLASH: 0, CardTier.BRIEF: 1, CardTier.INTEGRATED: 2, CardTier.PANORAMA: 3, CardTier.CORRECTION: 4}
_MAX_NON_CC_STATEMENTS = 8
_MAX_UNKNOWNS = 5
_TERMINAL_PUNCT = "。！？；…）)」\"'"


def _ensure_terminal_punct(text: str) -> str:
    s = text.strip()
    return s if (not s or s[-1] in _TERMINAL_PUNCT) else f"{s}。"


def _safe_str(val: Any, default: str = "") -> str:
    return val.strip() if isinstance(val, str) and val.strip() else default


def _is_local_obs(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns


def _bigrams(text: str) -> set[str]:
    clean = "".join(ch for ch in text.lower() if not ch.isspace())
    return {clean[i : i + 2] for i in range(len(clean) - 1)} if len(clean) >= 2 else ({clean} if clean else set())


def _bigram_score(a: str, b: str) -> float:
    ba, bb = _bigrams(a), _bigrams(b)
    return (len(ba & bb) / max(1, min(len(ba), len(bb)))) if (ba and bb) else 0.0


def _snap_verbatim(quote: str, full_text: str, fb_span: str) -> tuple[str, str, bool]:
    q = quote.strip()[:240]
    if not q:
        return "", fb_span or "0:1", False
    if full_text:
        idx = full_text.find(q)
        if idx >= 0:
            return q, f"{idx}:{idx + len(q)}", True
        return q, fb_span or "0:1", False
    return q, fb_span or "0:1", True


def _select_synthesis_observations(observations: Sequence[Observation], limit: int = 16) -> list[Observation]:
    """Prioritize all alert/rumor observations plus the newest remaining ones, ordered chronologically."""
    urgent = [o for o in observations if (o.alert and o.alert.triggered) or (o.rumor and o.rumor.is_rumor)]
    urgent_ids = {o.obs_id for o in urgent}
    urgent_sorted = sorted(urgent, key=lambda o: (o.created_ms, o.obs_id), reverse=True)[:limit]
    remaining = max(0, limit - len(urgent_sorted))
    others = sorted((o for o in observations if o.obs_id not in urgent_ids), key=lambda o: (o.created_ms, o.obs_id), reverse=True)[:remaining]
    return sorted(urgent_sorted + others, key=lambda o: (o.created_ms, o.obs_id))


def _parse_tier(raw: Any, fallback: CardTier, has_cc: bool) -> CardTier:
    try:
        tier = CardTier(str(raw).strip().lower())
    except ValueError:
        tier = fallback
    return CardTier.INTEGRATED if (has_cc and _TIER_RANK.get(tier, 0) < _TIER_RANK[CardTier.INTEGRATED]) else tier


def _collect_citation_candidates(
    observations: Sequence[Observation],
    required_counterclaims: Sequence[Counterclaim],
    tid: str,
    seg_meta_by_id: Mapping[str, Mapping[str, Any]] | None,
    canonical_texts_by_a: Mapping[int, str] | None,
    valid_artifact_as: set[int] | None,
) -> tuple[list[EvidenceCitation], dict[int, list[EvidenceCitation]], dict[int, EvidenceCitation]]:
    meta_map = seg_meta_by_id or {}
    texts = canonical_texts_by_a or {}
    all_cands: list[EvidenceCitation] = []
    by_a: dict[int, list[EvidenceCitation]] = {}
    known_by_a: dict[int, EvidenceCitation] = {}

    def _add(cit: EvidenceCitation) -> None:
        if cit.a <= 0 or not cit.quote.strip():
            return
        if valid_artifact_as is not None and cit.a not in valid_artifact_as:
            return
        known_by_a.setdefault(cit.a, cit)
        by_a.setdefault(cit.a, []).append(cit)
        all_cands.append(cit)

    for cc in required_counterclaims:
        for cit in cc.citations:
            _add(cit)
    for o in observations:
        meta = meta_map.get(o.segment_id) or {}
        art_a = meta.get("a")
        if not isinstance(art_a, int) or art_a <= 0:
            continue
        src, ch = str(meta.get("source") or ""), str(meta.get("channel") or "")
        fb_span, full_text = str(meta.get("span") or "0:1"), str(texts.get(art_a) or "")
        for idx, f in enumerate(o.facts):
            q, sp, ok = _snap_verbatim(f.quote or f.claim, full_text, f.span or fb_span)
            if ok and q:
                _add(EvidenceCitation(sid=f"cand-{o.obs_id}-f{idx}", tid=tid, a=art_a, span=sp, quote=q, speaker_role=f.speaker_role.value, source=src, channel=ch, provenance=f.provenance.value))
        for idx, v in enumerate(o.voices):
            q, sp, ok = _snap_verbatim(v.quote or v.rationale or v.position, full_text, v.span or fb_span)
            if ok and q:
                _add(EvidenceCitation(sid=f"cand-{o.obs_id}-v{idx}", tid=tid, a=art_a, span=sp, quote=q, speaker_role=v.speaker_role.value, source=src, channel=ch, provenance=v.provenance.value))
        seg_txt = str(meta.get("text") or "").strip()[:140]
        if seg_txt and art_a not in known_by_a:
            q, sp, ok = _snap_verbatim(seg_txt, full_text, fb_span)
            if ok and q:
                _add(EvidenceCitation(sid=f"cand-{o.obs_id}-seg", tid=tid, a=art_a, span=sp, quote=q, speaker_role="author", source=src, channel=ch, provenance="secondhand"))
        elif full_text and art_a not in known_by_a:
            snip = full_text[: min(140, len(full_text))].strip()
            if snip:
                _add(EvidenceCitation(sid=f"cand-{o.obs_id}-raw", tid=tid, a=art_a, span=f"0:{len(snip)}", quote=snip, speaker_role="author", source=src, channel=ch, provenance="secondhand"))
    return all_cands, by_a, known_by_a


def _best_candidate(query_text: str, candidates: Sequence[EvidenceCitation]) -> EvidenceCitation | None:
    if not candidates:
        return None
    return max(candidates, key=lambda c: _bigram_score(query_text, c.quote))


def _build_citations_from_raw(
    raw_cits: Any, fallback_tid: str, sid: str, known_cits_by_a: Mapping[int, EvidenceCitation],
    valid_artifact_as: set[int] | None = None,
    canonical_texts_by_a: Mapping[int, str] | None = None,
    cands_by_a: Mapping[int, Sequence[EvidenceCitation]] | None = None,
) -> tuple[EvidenceCitation, ...]:
    if not isinstance(raw_cits, list):
        return ()
    texts = canonical_texts_by_a or {}
    out: list[EvidenceCitation] = []
    for item in raw_cits:
        if not isinstance(item, Mapping):
            continue
        art_a, quote, span = item.get("a"), _safe_str(item.get("quote")), _safe_str(item.get("span"), "0:1")
        if not (isinstance(art_a, int) and art_a > 0 and quote):
            continue
        if valid_artifact_as is not None and art_a not in valid_artifact_as and art_a not in known_cits_by_a:
            continue
        base = known_cits_by_a.get(art_a)
        full_text = str(texts.get(art_a) or "")
        if full_text:
            q_snapped, sp_snapped, exact = _snap_verbatim(quote, full_text, span)
            if exact:
                quote, span = q_snapped, sp_snapped
            else:
                alt = _best_candidate(quote, (cands_by_a or {}).get(art_a) or ())
                if alt is None or alt.quote not in full_text:
                    snip = full_text[: min(140, len(full_text))].strip()
                    idx = full_text.find(snip) if snip else -1
                    if idx < 0:
                        continue
                    quote, span = snip, f"{idx}:{idx + len(snip)}"
                else:
                    quote, span = alt.quote, alt.span
        out.append(EvidenceCitation(
            sid=sid, tid=fallback_tid, a=art_a, span=span, quote=quote[:240],
            speaker_role=_safe_str(item.get("speaker_role"), base.speaker_role if base else "author"),
            source=_safe_str(item.get("source"), base.source if base else ""),
            channel=_safe_str(item.get("channel"), base.channel if base else ""),
            provenance=_safe_str(item.get("provenance"), base.provenance if base else "secondhand"),
        ))
    return tuple(out)


def _default_tier_effort(target_tier: CardTier) -> str:
    if target_tier in {CardTier.PANORAMA, CardTier.CORRECTION}:
        return "high"
    return "medium" if target_tier == CardTier.INTEGRATED else "low"


def _cap_unknowns(raw_unk: Any, observations: Sequence[Observation]) -> tuple[str, ...]:
    llm_list = [_safe_str(u) for u in (raw_unk if isinstance(raw_unk, list) else ()) if _safe_str(u)]
    obs_list = [u for o in observations for u in o.unknowns if _safe_str(u)]
    deduped = list(dict.fromkeys([*llm_list, *obs_list]))
    has_local = "local_scope_cloud_blocked" in deduped
    kept = [u for u in deduped if u != "local_scope_cloud_blocked"][:_MAX_UNKNOWNS]
    if has_local:
        kept.append("local_scope_cloud_blocked")
    return tuple(kept)


def llm_synthesize_card(
    client: MagpieClient, topic: Topic, observations: Sequence[Observation],
    disputes: Sequence[DisputeEntry], required_counterclaims: Sequence[Counterclaim],
    coverage: CoverageSnapshot, target_tier: CardTier, target_chars: int, *,
    effort: str | None = None, valid_artifact_as: set[int] | None = None,
    seg_meta_by_id: Mapping[str, Mapping[str, Any]] | None = None,
    canonical_texts_by_a: Mapping[int, str] | None = None,
) -> Card | None:
    """Synthesize a grounded cross-community Card via Magpie LLM."""
    if not observations or any(_is_local_obs(o) for o in observations):
        return None
    system_prompt = load_prompt("synthesize_card_v1", "Synthesize a grounded cross-community Card JSON object.")
    cc_by_id = {cc.id: cc for cc in required_counterclaims}
    meta_map = seg_meta_by_id or {}
    selected_obs = _select_synthesis_observations(observations, limit=16)
    all_cands, cands_by_a, known_cits_by_a = _collect_citation_candidates(
        observations, required_counterclaims, topic.tid, meta_map, canonical_texts_by_a, valid_artifact_as,
    )
    topic_sources = {str((meta_map.get(o.segment_id) or {}).get("source") or "").strip().lower() for o in observations} - {""}
    cov_sources = [
        {"source": s.source, "status": s.status.value, "collected_count": s.collected_count}
        for s in coverage.sources
        if not topic_sources or s.source.strip().lower() in topic_sources
    ]
    payload = {
        "topic": {"tid": topic.tid, "subject": topic.subject, "episode": topic.episode, "central_question": topic.identity.central_question if topic.identity else ""},
        "target_tier": target_tier.value,
        "target_chars": target_chars,
        "coverage": {"overall_status": coverage.overall_status.value, "receipt_line": coverage.receipt_line, "sources": cov_sources},
        "observations": [
            {
                "obs_id": o.obs_id, "created_ms": o.created_ms,
                "a": (meta_map.get(o.segment_id) or {}).get("a"),
                "source": (meta_map.get(o.segment_id) or {}).get("source", ""),
                "channel": (meta_map.get(o.segment_id) or {}).get("channel", ""),
                "facts": [f.model_dump(mode="json") for f in o.facts[:4]],
                "voices": [v.model_dump(mode="json") for v in o.voices[:3]],
                "unknowns": list(o.unknowns[:4]),
                "alert": o.alert.model_dump(mode="json") if o.alert and o.alert.triggered else None,
                "rumor": o.rumor.model_dump(mode="json") if o.rumor and o.rumor.is_rumor else None,
            }
            for o in selected_obs
        ],
        "disputes": [d.model_dump(mode="json") for d in disputes[:8]],
        "required_counterclaims": [cc.model_dump(mode="json") for cc in required_counterclaims],
    }
    stage_effort = effort.strip() if isinstance(effort, str) and effort.strip() else _default_tier_effort(target_tier)
    try:
        resp = client.complete_json(system_prompt, payload, quarantine_key=f"synth:{topic.tid}", max_tokens=8192, reasoning_effort=client.resolve_effort(stage_effort))
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None

    title, summary = _safe_str(resp.get("title"), topic.subject)[:120], _ensure_terminal_punct(_safe_str(resp.get("summary")))
    if not summary:
        return None

    statements: list[Statement] = []
    seen_cc: set[str] = set()
    non_cc_count = 0
    for idx, entry in enumerate(resp.get("statements") if isinstance(resp.get("statements"), list) else ()):
        if not isinstance(entry, Mapping):
            continue
        txt = _safe_str(entry.get("text"))
        if not txt:
            continue
        sid = _safe_str(entry.get("sid"), f"s-{idx + 1}")
        raw_cc_id = entry.get("represents_counterclaim_id")
        cc_id_str = _safe_str(raw_cc_id) if isinstance(raw_cc_id, str) else None
        if cc_id_str and cc_id_str in cc_by_id:
            seen_cc.add(cc_id_str)
            cits = cc_by_id[cc_id_str].citations or _build_citations_from_raw(entry.get("citations"), topic.tid, sid, known_cits_by_a, valid_artifact_as, canonical_texts_by_a, cands_by_a)
        else:
            if non_cc_count >= _MAX_NON_CC_STATEMENTS:
                continue
            cc_id_str = None
            non_cc_count += 1
            cits = _build_citations_from_raw(entry.get("citations"), topic.tid, sid, known_cits_by_a, valid_artifact_as, canonical_texts_by_a, cands_by_a)
        if not cits and all_cands:
            best = _best_candidate(txt, all_cands) or all_cands[0]
            cits = (best.model_copy(update={"sid": sid, "tid": topic.tid}),)
        statements.append(Statement(sid=sid, text=txt, represents_counterclaim_id=cc_id_str, citations=cits))

    for cc in required_counterclaims:
        if cc.id not in seen_cc:
            contrast = f"{cc.majority_count} 人 vs {cc.supporter_count} 人"
            quote = cc.citations[0].quote if cc.citations else cc.rationale
            statements.append(Statement(sid=f"s-{cc.id}", text=f"少数主张（{contrast}）：{cc.rationale}；原话：「{quote}」", represents_counterclaim_id=cc.id, citations=cc.citations))

    default_hc = f"{required_counterclaims[0].majority_count} 人 vs {required_counterclaims[0].supporter_count} 人" if required_counterclaims else ""
    cov_note = _safe_str(resp.get("coverage_note")) or coverage.receipt_line or ("部分来源本期数据采集不全" if coverage.overall_status != CoverageStatus.COMPLETE else "")
    comms = tuple(_safe_str(c) for c in (resp.get("community_perspectives") if isinstance(resp.get("community_perspectives"), list) else ()) if _safe_str(c))
    tier = _parse_tier(resp.get("tier"), target_tier, bool(required_counterclaims))
    return Card(
        card_id=_safe_str(resp.get("card_id"), f"card-{topic.tid}-{tier.value}"),
        tid=topic.tid, tier=tier, title=title, summary=summary, statements=tuple(statements),
        disputes=tuple(disputes), required_counterclaims=tuple(required_counterclaims),
        headcount_contrast=_safe_str(resp.get("headcount_contrast"), default_hc),
        community_perspectives=comms, unknowns=_cap_unknowns(resp.get("unknowns"), observations),
        coverage_note=cov_note, char_count=len(summary),
    )


def llm_compress_card(client: MagpieClient, card: Card, target_chars: int) -> Card | None:
    """Perform a single-pass targeted card compression via Magpie LLM."""
    if len(card.summary) <= target_chars:
        return card
    if "local_scope_cloud_blocked" in card.unknowns or card.card_id.startswith("card-local-"):
        return None
    system_prompt = load_prompt("compress_card_v1", "Compress the Card summary concisely while preserving numbers, counterclaims, headcounts, and coverage notes.")
    try:
        resp = client.complete_json(
            system_prompt, {"target_chars": target_chars, "card": card.model_dump(mode="json")},
            quarantine_key=f"compress:{card.card_id}", max_tokens=4096, reasoning_effort=client.resolve_effort("none"),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None
    new_summary = _ensure_terminal_punct(_safe_str(resp.get("summary")))
    if not new_summary or len(new_summary) >= len(card.summary):
        return None
    return card.model_copy(update={"summary": new_summary, "char_count": len(new_summary)})
