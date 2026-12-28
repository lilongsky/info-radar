"""Real LLM Synthesize and Compress helpers via MagpieClient."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

import httpx

from inforadar.adapters.magpie.client import (
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
    MagpieTruncationError,
)
from inforadar.adapters.magpie.prompts import load_prompt
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import Counterclaim, DisputeEntry, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic

_RECOVERABLE_ERRORS = (
    MagpieBudgetError,
    MagpieQuarantinedError,
    MagpieTruncationError,
    httpx.HTTPError,
    ValueError,
    KeyError,
    json.JSONDecodeError,
)
_TIER_RANK = {
    CardTier.FLASH: 0,
    CardTier.BRIEF: 1,
    CardTier.INTEGRATED: 2,
    CardTier.PANORAMA: 3,
    CardTier.CORRECTION: 4,
}


def _safe_str(val: Any, default: str = "") -> str:
    return val.strip() if isinstance(val, str) and val.strip() else default


def _is_local_obs(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns


def _select_synthesis_observations(
    observations: Sequence[Observation],
    limit: int = 16,
) -> list[Observation]:
    """Prioritize all alert/rumor observations plus the newest remaining ones, ordered chronologically."""
    urgent = [o for o in observations if (o.alert and o.alert.triggered) or (o.rumor and o.rumor.is_rumor)]
    urgent_ids = {o.obs_id for o in urgent}
    urgent_sorted = sorted(urgent, key=lambda o: (o.created_ms, o.obs_id), reverse=True)[:limit]
    remaining_slots = max(0, limit - len(urgent_sorted))
    others = sorted(
        (o for o in observations if o.obs_id not in urgent_ids),
        key=lambda o: (o.created_ms, o.obs_id),
        reverse=True,
    )[:remaining_slots]
    return sorted(urgent_sorted + others, key=lambda o: (o.created_ms, o.obs_id))


def _parse_tier(raw: Any, fallback: CardTier, has_cc: bool) -> CardTier:
    try:
        tier = CardTier(str(raw).strip().lower())
    except ValueError:
        tier = fallback
    if has_cc and _TIER_RANK.get(tier, 0) < _TIER_RANK[CardTier.INTEGRATED]:
        return CardTier.INTEGRATED
    return tier


def _build_citations_from_raw(
    raw_cits: Any,
    fallback_tid: str,
    sid: str,
    known_cits_by_a: Mapping[int, EvidenceCitation],
    valid_artifact_as: set[int] | None = None,
) -> tuple[EvidenceCitation, ...]:
    if not isinstance(raw_cits, list):
        return ()
    out: list[EvidenceCitation] = []
    for item in raw_cits:
        if not isinstance(item, Mapping):
            continue
        art_a = item.get("a")
        quote = _safe_str(item.get("quote"))
        span = _safe_str(item.get("span"), "0:1")
        if not (isinstance(art_a, int) and art_a > 0 and quote):
            continue
        if valid_artifact_as is not None and art_a not in valid_artifact_as and art_a not in known_cits_by_a:
            continue
        base = known_cits_by_a.get(art_a)
        out.append(
            EvidenceCitation(
                sid=sid,
                tid=fallback_tid,
                a=art_a,
                span=span,
                quote=quote[:240],
                speaker_role=_safe_str(item.get("speaker_role"), base.speaker_role if base else "author"),
                source=_safe_str(item.get("source"), base.source if base else ""),
                channel=_safe_str(item.get("channel"), base.channel if base else ""),
                provenance=_safe_str(item.get("provenance"), base.provenance if base else "secondhand"),
            )
        )
    return tuple(out)


def _default_tier_effort(target_tier: CardTier) -> str:
    if target_tier in {CardTier.PANORAMA, CardTier.CORRECTION}:
        return "high"
    if target_tier == CardTier.INTEGRATED:
        return "medium"
    return "low"


def llm_synthesize_card(
    client: MagpieClient,
    topic: Topic,
    observations: Sequence[Observation],
    disputes: Sequence[DisputeEntry],
    required_counterclaims: Sequence[Counterclaim],
    coverage: CoverageSnapshot,
    target_tier: CardTier,
    target_chars: int,
    *,
    effort: str | None = None,
    valid_artifact_as: set[int] | None = None,
) -> Card | None:
    """Synthesize a grounded cross-community Card via Magpie LLM."""
    if not observations or any(_is_local_obs(o) for o in observations):
        return None
    system_prompt = load_prompt(
        "synthesize_card_v1",
        "Synthesize a grounded cross-community Card JSON object.",
    )
    cc_by_id = {cc.id: cc for cc in required_counterclaims}
    known_cits_by_a: dict[int, EvidenceCitation] = {
        cit.a: cit for cc in required_counterclaims for cit in cc.citations
    }
    selected_obs = _select_synthesis_observations(observations, limit=16)
    payload = {
        "topic": {
            "tid": topic.tid,
            "subject": topic.subject,
            "episode": topic.episode,
            "central_question": topic.identity.central_question if topic.identity else "",
        },
        "target_tier": target_tier.value,
        "target_chars": target_chars,
        "coverage": {
            "overall_status": coverage.overall_status.value,
            "receipt_line": coverage.receipt_line,
            "sources": [
                {"source": s.source, "status": s.status.value, "collected_count": s.collected_count}
                for s in coverage.sources
            ],
        },
        "observations": [
            {
                "obs_id": o.obs_id,
                "created_ms": o.created_ms,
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
        resp = client.complete_json(
            system_prompt,
            payload,
            quarantine_key=f"synth:{topic.tid}",
            max_tokens=8192,
            reasoning_effort=client.resolve_effort(stage_effort),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None

    title = _safe_str(resp.get("title"), topic.subject)[:120]
    summary = _safe_str(resp.get("summary"))
    if not summary:
        return None

    statements: list[Statement] = []
    seen_cc: set[str] = set()
    raw_stmts = resp.get("statements") if isinstance(resp.get("statements"), list) else []
    for idx, entry in enumerate(raw_stmts):
        if not isinstance(entry, Mapping):
            continue
        txt = _safe_str(entry.get("text"))
        if not txt:
            continue
        sid = _safe_str(entry.get("sid"), f"s-{idx + 1}")
        cc_id = entry.get("represents_counterclaim_id")
        cc_id_str = _safe_str(cc_id) if isinstance(cc_id, str) else None
        if cc_id_str and cc_id_str in cc_by_id:
            seen_cc.add(cc_id_str)
            cits = cc_by_id[cc_id_str].citations or _build_citations_from_raw(
                entry.get("citations"), topic.tid, sid, known_cits_by_a, valid_artifact_as
            )
        else:
            cc_id_str = None
            cits = _build_citations_from_raw(
                entry.get("citations"), topic.tid, sid, known_cits_by_a, valid_artifact_as
            )
        statements.append(Statement(sid=sid, text=txt, represents_counterclaim_id=cc_id_str, citations=cits))

    for cc in required_counterclaims:
        if cc.id not in seen_cc:
            contrast = f"{cc.majority_count} 人 vs {cc.supporter_count} 人"
            quote = cc.citations[0].quote if cc.citations else cc.rationale
            statements.append(
                Statement(
                    sid=f"s-{cc.id}",
                    text=f"少数主张（{contrast}）：{cc.rationale}；原话：「{quote}」",
                    represents_counterclaim_id=cc.id,
                    citations=cc.citations,
                )
            )

    default_hc = (
        f"{required_counterclaims[0].majority_count} 人 vs {required_counterclaims[0].supporter_count} 人"
        if required_counterclaims
        else ""
    )
    headcount = _safe_str(resp.get("headcount_contrast"), default_hc)
    cov_note = _safe_str(resp.get("coverage_note")) or coverage.receipt_line or (
        "部分来源本期数据采集不全" if coverage.overall_status != CoverageStatus.COMPLETE else ""
    )
    raw_comms = resp.get("community_perspectives") if isinstance(resp.get("community_perspectives"), list) else []
    comms = tuple(_safe_str(c) for c in raw_comms if _safe_str(c))
    raw_unk = resp.get("unknowns") if isinstance(resp.get("unknowns"), list) else []
    obs_unk = [u for o in observations for u in o.unknowns]
    unknowns = tuple(dict.fromkeys([_safe_str(u) for u in raw_unk if _safe_str(u)] + obs_unk))
    tier = _parse_tier(resp.get("tier"), target_tier, bool(required_counterclaims))

    return Card(
        card_id=_safe_str(resp.get("card_id"), f"card-{topic.tid}-{tier.value}"),
        tid=topic.tid,
        tier=tier,
        title=title,
        summary=summary,
        statements=tuple(statements),
        disputes=tuple(disputes),
        required_counterclaims=tuple(required_counterclaims),
        headcount_contrast=headcount,
        community_perspectives=comms,
        unknowns=unknowns,
        coverage_note=cov_note,
        char_count=len(summary),
    )


def llm_compress_card(client: MagpieClient, card: Card, target_chars: int) -> Card | None:
    """Perform a single-pass targeted card compression via Magpie LLM."""
    if len(card.summary) <= target_chars:
        return card
    if "local_scope_cloud_blocked" in card.unknowns or card.card_id.startswith("card-local-"):
        return None
    system_prompt = load_prompt(
        "compress_card_v1",
        "Compress the Card summary concisely while preserving numbers, counterclaims, headcounts, and coverage notes.",
    )
    payload = {"target_chars": target_chars, "card": card.model_dump(mode="json")}
    try:
        resp = client.complete_json(
            system_prompt,
            payload,
            quarantine_key=f"compress:{card.card_id}",
            max_tokens=2048,
            reasoning_effort=client.resolve_effort("low"),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None
    new_summary = _safe_str(resp.get("summary"))
    if not new_summary or len(new_summary) >= len(card.summary):
        return None
    return card.model_copy(update={"summary": new_summary, "char_count": len(new_summary)})
