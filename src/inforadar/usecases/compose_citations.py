"""Citation hydration and deterministic grounded statement builders for compose."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import Card
from inforadar.contracts.observation import Fact, Observation, Voice
from inforadar.domain.grounding import verify_card_grounding


def build_seg_meta_by_id(bundle: Any) -> dict[str, dict[str, Any]]:
    """Build per-segment metadata map (a, source, channel, span, text) for Magpie synthesis."""
    return {
        s.segment_id: {
            "a": s.artifact_a,
            "source": s.source,
            "channel": s.channel,
            "span": f"{s.span_start}:{s.span_end}",
            "text": s.text,
        }
        for s in bundle.segments
        if s.artifact_a
    }


def _snap_quote_span(quote: str, full_text: str, fallback_span: str) -> tuple[str, str]:
    q = quote.strip()[:240]
    if full_text and q:
        idx = full_text.find(q)
        if idx >= 0:
            return q, f"{idx}:{idx + len(q)}"
        snippet = full_text[: min(140, len(full_text))].strip()
        if snippet:
            s_idx = full_text.find(snippet)
            return snippet, f"{s_idx}:{s_idx + len(snippet)}"
    return q or (full_text[:120].strip() if full_text else ""), fallback_span or "0:1"


def build_bundle_fallback_statements(
    bundle: Any,
    *,
    max_fact_statements: int = 8,
) -> tuple[Statement, ...]:
    """Build grounded statements with verbatim snapped citations (<=8 fact stmts + all CCs)."""
    tid = bundle.topic.tid
    seg_by_id = {s.segment_id: s for s in bundle.segments}
    texts = bundle.canonical_texts_by_a or {}
    stmts: list[Statement] = []

    for obs in bundle.observations:
        if len(stmts) >= max_fact_statements:
            break
        seg = seg_by_id.get(obs.segment_id)
        art_a = seg.artifact_a if seg and seg.artifact_a else 0
        if art_a <= 0 or art_a not in bundle.artifacts_by_a:
            continue
        full_text = texts.get(art_a, "")
        fb_span = f"{seg.span_start}:{seg.span_end}" if seg else "0:1"
        for idx, fact in enumerate(obs.facts):
            if len(stmts) >= max_fact_statements:
                break
            q, span = _snap_quote_span(fact.quote or fact.claim, full_text, fact.span or fb_span)
            if not q:
                continue
            sid = f"s-{obs.obs_id}-f{idx}"
            cit = EvidenceCitation(
                sid=sid, tid=tid, a=art_a, span=span, quote=q,
                speaker_role=fact.speaker_role.value,
                source=seg.source if seg else "", channel=seg.channel if seg else "",
                provenance=fact.provenance.value,
            )
            txt = fact.claim + (f"（条件：{fact.setting}）" if fact.setting else "")
            stmts.append(Statement(sid=sid, text=txt, citations=(cit,)))

    if not stmts:
        for obs in bundle.observations:
            seg = seg_by_id.get(obs.segment_id)
            art_a = seg.artifact_a if seg and seg.artifact_a else 0
            if art_a <= 0 or art_a not in bundle.artifacts_by_a:
                continue
            full_text = texts.get(art_a, "")
            fb_span = f"{seg.span_start}:{seg.span_end}" if seg else "0:1"
            raw_txt = ""
            role, prov = "author", "secondhand"
            if obs.voices:
                v0 = obs.voices[0]
                raw_txt = v0.quote or v0.rationale or v0.position
                role, prov = v0.speaker_role.value, v0.provenance.value
            elif obs.alert and obs.alert.reason:
                raw_txt = obs.alert.reason
            elif obs.rumor and obs.rumor.claim:
                raw_txt = obs.rumor.claim
            elif seg and seg.text.strip():
                raw_txt = seg.text.strip()[:140]
            q, span = _snap_quote_span(raw_txt, full_text, fb_span)
            if q:
                sid = f"s-{obs.obs_id}-v0"
                cit = EvidenceCitation(
                    sid=sid, tid=tid, a=art_a, span=span, quote=q,
                    speaker_role=role, source=seg.source if seg else "",
                    channel=seg.channel if seg else "", provenance=prov,
                )
                stmts.append(Statement(sid=sid, text=raw_txt or q, citations=(cit,)))
                break

    for cc in bundle.required_counterclaims:
        contrast = f"{cc.majority_count} 人 vs {cc.supporter_count} 人"
        quote = cc.citations[0].quote if cc.citations else cc.rationale
        stmts.append(Statement(
            sid=f"s-{cc.id}",
            text=f"少数主张（{contrast}）：{cc.rationale}；原话：「{quote}」",
            represents_counterclaim_id=cc.id,
            citations=cc.citations,
        ))
    return tuple(stmts)


def hydrate_card_citations(
    card: Card,
    bundle: Any,
    coverage: CoverageSnapshot,
    facts: Sequence[Fact],
    voices: Sequence[Voice],
    *,
    build_deterministic_fn: Callable[[], Card],
) -> Card:
    """Repair cards with zero statements/citations while keeping clean LLM title/summary if grounded."""
    valid_as = set(bundle.artifacts_by_a.keys())
    if not valid_as:
        return card
    total_cits = sum(len(s.citations) for s in card.statements)
    if card.statements and total_cits > 0:
        return card
    repaired_stmts = build_bundle_fallback_statements(bundle)
    if not repaired_stmts:
        return build_deterministic_fn()
    candidate = card.model_copy(update={"statements": repaired_stmts})
    gate = verify_card_grounding(candidate, coverage, bundle.artifacts_by_a, bundle.canonical_texts_by_a, facts, voices)
    return candidate if gate.passed else build_deterministic_fn()
