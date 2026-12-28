"""Real LLM Ask Radar (问雷达) helper via MagpieClient with hard P0-01 privacy guard."""

from __future__ import annotations

import hashlib
import json
import re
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
from inforadar.contracts.issue import Card
from inforadar.contracts.observation import Observation

_RECOVERABLE_ERRORS = (
    MagpieBudgetError,
    MagpieQuarantinedError,
    MagpieTruncationError,
    httpx.HTTPError,
    ValueError,
    KeyError,
    TypeError,
    RuntimeError,
    json.JSONDecodeError,
)

_FALLBACK_ASK_PROMPT = (
    "You are Ask Radar (问雷达), an evidence-grounded Q&A assistant. "
    "Cite specific [a:<id>] or [issue:<id>] references for every claim. "
    "Never fabricate facts beyond retrieved evidence. "
    "Return JSON: {\"answer\": \"...\", \"unknowns\": [...], \"cited_refs\": [...]}."
)


def _is_local_observation(obs: Observation) -> bool:
    return obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns


def _is_local_card(card: Card) -> bool:
    return card.card_id.startswith("card-local-") or "local_scope_cloud_blocked" in card.unknowns


def _is_local_snippet(snippet: Mapping[str, Any]) -> bool:
    return str(snippet.get("scope") or "").strip().lower() == "local"


def _has_local_evidence(
    cards: Sequence[Card],
    observations: Sequence[Observation],
    snippets: Sequence[Mapping[str, Any]],
) -> bool:
    return (
        any(_is_local_card(c) for c in cards)
        or any(_is_local_observation(o) for o in observations)
        or any(_is_local_snippet(s) for s in snippets)
    )


def _serialize_card(card: Card) -> dict[str, Any]:
    stmt_refs: list[dict[str, Any]] = []
    for stmt in card.statements[:6]:
        cits = [
            {"a": c.a, "span": c.span, "quote": c.quote[:160], "source": c.source}
            for c in stmt.citations[:3]
        ]
        stmt_refs.append({"sid": stmt.sid, "text": stmt.text[:240], "citations": cits})
    return {
        "card_id": card.card_id,
        "tid": card.tid,
        "tier": card.tier.value,
        "title": card.title,
        "summary": card.summary[:600],
        "headcount_contrast": card.headcount_contrast,
        "community_perspectives": list(card.community_perspectives[:6]),
        "unknowns": list(card.unknowns[:6]),
        "coverage_note": card.coverage_note,
        "statements": stmt_refs,
    }


def _serialize_observation(obs: Observation) -> dict[str, Any]:
    return {
        "obs_id": obs.obs_id,
        "segment_id": obs.segment_id,
        "created_ms": obs.created_ms,
        "facts": [f.model_dump(mode="json") for f in obs.facts[:4]],
        "voices": [v.model_dump(mode="json") for v in obs.voices[:3]],
        "unknowns": list(obs.unknowns[:4]),
        "alert": obs.alert.model_dump(mode="json") if obs.alert and obs.alert.triggered else None,
        "rumor": obs.rumor.model_dump(mode="json") if obs.rumor and obs.rumor.is_rumor else None,
    }


def _serialize_snippet(snip: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "kind": str(snip.get("kind") or "artifact"),
        "ref_id": str(snip.get("ref_id") or ""),
        "artifact_a": snip.get("artifact_a"),
        "issue_id": snip.get("issue_id"),
        "card_id": snip.get("card_id"),
        "source": str(snip.get("source") or ""),
        "channel": str(snip.get("channel") or ""),
        "posted_ms": snip.get("posted_ms"),
        "snippet": str(snip.get("snippet") or "")[:400],
    }


_INLINE_ARTIFACT_REF_RE = re.compile(r"\[a:(\d+)(?:@[^\]]*)?\]")
_INLINE_ISSUE_REF_RE = re.compile(r"\[issue:([^\]/\s]+)(?:/[^\]]*)?\]")
_BARE_REF_ARTIFACT_RE = re.compile(r"^\[?a:(\d+)(?:@[^\]]*)?\]?$")
_BARE_REF_ISSUE_RE = re.compile(r"^\[?issue:([^\]/\s]+)(?:/[^\]]*)?\]?$")


def _collect_valid_refs(
    cards: Sequence[Card],
    snippets: Sequence[Mapping[str, Any]],
    extra_as: set[int] | None,
    extra_issues: set[str] | None,
) -> tuple[set[int], set[str]]:
    valid_as: set[int] = set(extra_as) if extra_as else set()
    valid_issues: set[str] = set(extra_issues) if extra_issues else set()
    for card in cards:
        for stmt in card.statements:
            for cit in stmt.citations:
                if cit.a > 0:
                    valid_as.add(int(cit.a))
    for snip in snippets:
        art_a = snip.get("artifact_a")
        if isinstance(art_a, int) and art_a > 0:
            valid_as.add(art_a)
        iss_id = snip.get("issue_id")
        if isinstance(iss_id, str) and iss_id.strip():
            valid_issues.add(iss_id.strip())
    return valid_as, valid_issues


def _is_ref_allowed(ref: str, valid_as: set[int], valid_issues: set[str]) -> bool:
    m_a = _BARE_REF_ARTIFACT_RE.match(ref.strip())
    if m_a:
        return int(m_a.group(1)) in valid_as
    m_i = _BARE_REF_ISSUE_RE.match(ref.strip())
    if m_i:
        return m_i.group(1) in valid_issues
    return False


def _strip_unverified_inline_refs(text: str, valid_as: set[int], valid_issues: set[str]) -> str:
    text = _INLINE_ARTIFACT_REF_RE.sub(
        lambda m: m.group(0) if int(m.group(1)) in valid_as else "", text
    )
    text = _INLINE_ISSUE_REF_RE.sub(
        lambda m: m.group(0) if m.group(1) in valid_issues else "", text
    )
    return re.sub(r"[ \t]{2,}", " ", text).strip()


def _format_answer_markdown(
    resp: Mapping[str, Any],
    *,
    valid_as: set[int],
    valid_issues: set[str],
) -> str | None:
    raw_answer = resp.get("answer")
    if not isinstance(raw_answer, str) or not raw_answer.strip():
        return None
    answer = _strip_unverified_inline_refs(raw_answer.strip(), valid_as, valid_issues)
    if not answer:
        return None

    raw_unknowns = resp.get("unknowns")
    unknowns = [
        str(u).strip()
        for u in (raw_unknowns if isinstance(raw_unknowns, list) else ())
        if str(u).strip()
    ]
    if unknowns and "未决与缺口" not in answer:
        gap_lines = "\n".join(f"- {u}" for u in dict.fromkeys(unknowns))
        answer = f"{answer}\n\n**未决与缺口**\n{gap_lines}"

    raw_refs = resp.get("cited_refs")
    cited_refs = [
        str(r).strip()
        for r in (raw_refs if isinstance(raw_refs, list) else ())
        if str(r).strip() and _is_ref_allowed(str(r), valid_as, valid_issues)
    ]
    missing_refs = [r for r in dict.fromkeys(cited_refs) if r not in answer]
    if missing_refs:
        formatted = " ".join(r if r.startswith("[") else f"[{r}]" for r in missing_refs[:8])
        answer = f"{answer}\n\n**引用依据**：{formatted}"
    return answer


def llm_answer_question(
    client: MagpieClient,
    question: str,
    evidence_cards: Sequence[Card],
    evidence_observations: Sequence[Observation],
    *,
    effort: str = "low",
    evidence_snippets: Sequence[Mapping[str, Any]] = (),
    valid_artifact_as: set[int] | None = None,
    valid_issue_ids: set[str] | None = None,
) -> str | None:
    """Answer a user query via Magpie LLM strictly grounded in non-local evidence."""
    clean_q = question.strip()
    if not clean_q:
        return None
    if not evidence_cards and not evidence_observations and not evidence_snippets:
        return None
    # Hard P0-01 privacy boundary: never allow local-scope evidence to enter cloud LLM.
    if _has_local_evidence(evidence_cards, evidence_observations, evidence_snippets):
        return None

    system_prompt = load_prompt("ask_radar_v1", _FALLBACK_ASK_PROMPT)
    payload = {
        "question": clean_q,
        "output_schema": {
            "answer": "Concise Markdown answer citing [a:<id>] or [issue:<id>] inline",
            "unknowns": ["list of missing/unverified points"],
            "cited_refs": ["[a:<id>]", "[issue:<id>]"],
        },
        "cards": [_serialize_card(c) for c in evidence_cards[:8]],
        "observations": [_serialize_observation(o) for o in evidence_observations[:16]],
        "evidence_snippets": [_serialize_snippet(s) for s in evidence_snippets[:16]],
    }
    q_hash = hashlib.sha256(clean_q.encode("utf-8")).hexdigest()[:12]
    eff_effort = client.resolve_effort(effort)
    try:
        resp = client.complete_json(
            system_prompt,
            payload,
            quarantine_key=f"ask:{q_hash}",
            max_tokens=4096,
            reasoning_effort=eff_effort,
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None

    valid_as, valid_issues = _collect_valid_refs(
        evidence_cards[:8], evidence_snippets[:16], valid_artifact_as, valid_issue_ids
    )
    return _format_answer_markdown(resp, valid_as=valid_as, valid_issues=valid_issues)
