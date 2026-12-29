"""Deterministic grounding verifier and minority counterclaim fallback injector."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from inforadar.contracts.artifact import ArtifactEnvelope, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import Counterclaim, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import Fact, Provenance, SpeakerRole, Voice
from inforadar.domain.admission import build_canonical_artifact_text

_SPAN_RE = re.compile(r"^(\d+)(?:\.\.|:)(\d+)$")
_HEADCOUNT_RE = re.compile(r"\d+\s*人\s*vs\s*\d+\s*人")
_HOLLOW_PHRASES = (
    "当然也有不同看法",
    "也有不同声音",
    "存在一定争议",
    "见仁见智",
    "各有优劣",
)
_NO_DISCUSSION_CLAIMS = (
    "无人讨论",
    "没有讨论",
    "没人讨论",
    "全网无讨论",
    "暂无讨论",
    "zero discussion",
)


@dataclass(frozen=True)
class GroundingResult:
    """Deterministic pre-publish verification result for a Card."""

    passed: bool
    errors: tuple[str, ...]
    missing_counterclaim_ids: tuple[str, ...] = ()
    missing_headcount: bool = False


def parse_unicode_span(span: str) -> tuple[int, int] | None:
    """Parse 'start:end' or 'start..end' Unicode codepoint range."""
    match = _SPAN_RE.fullmatch(span.strip())
    if not match:
        return None
    start, end = int(match.group(1)), int(match.group(2))
    if end <= start:
        return None
    return start, end


def is_hollow_counterclaim_text(text: str) -> bool:
    """Return True if text is hollow hedging filler without substantive rationale."""
    stripped = text.strip()
    if not stripped:
        return True
    for phrase in _HOLLOW_PHRASES:
        if phrase in stripped and len(stripped) <= len(phrase) + 12:
            return True
    return False


def _verify_citation(
    cit: EvidenceCitation,
    artifacts_by_a: Mapping[int, ArtifactEnvelope] | None,
    canonical_texts_by_a: Mapping[int, str] | None,
) -> list[str]:
    errs: list[str] = []
    if cit.a <= 0:
        errs.append(f"citation {cit.sid}: invalid artifact_a={cit.a}")
    if not cit.quote.strip():
        errs.append(f"citation {cit.sid}: empty quote")
    parsed = parse_unicode_span(cit.span)
    if parsed is None:
        errs.append(f"citation {cit.sid}: invalid Unicode span {cit.span!r}")
        return errs
    start, end = parsed
    if artifacts_by_a is not None:
        art = artifacts_by_a.get(cit.a)
        if art is None:
            errs.append(f"citation {cit.sid}: unknown artifact_a={cit.a}")
        elif art.storage == StorageTier.STUB:
            errs.append(f"citation {cit.sid}: cannot cite stubbed artifact_a={cit.a}")
        else:
            text = (
                canonical_texts_by_a.get(cit.a)
                if canonical_texts_by_a and cit.a in canonical_texts_by_a
                else build_canonical_artifact_text(art)
            )
            if text:
                if end > len(text):
                    errs.append(
                        f"citation {cit.sid}: span {start}:{end} exceeds text length {len(text)}"
                    )
                elif cit.quote not in text[start:end] and text[start:end] not in cit.quote:
                    errs.append(
                        f"citation {cit.sid}: quote mismatch against artifact {cit.a} span {start}:{end}"
                    )
    return errs


def _check_coverage_honesty(card: Card, coverage: CoverageSnapshot | None) -> list[str]:
    if coverage is None:
        return []
    incomplete_sources = [
        s.source
        for s in coverage.sources
        if s.status in {CoverageStatus.PARTIAL, CoverageStatus.DEGRADED, CoverageStatus.UNAVAILABLE}
    ]
    if not incomplete_sources and coverage.overall_status == CoverageStatus.COMPLETE:
        return []
    combined_text = " ".join([card.summary, card.coverage_note, *(s.text for s in card.statements)])
    errs: list[str] = []
    for phrase in _NO_DISCUSSION_CLAIMS:
        if phrase in combined_text:
            errs.append(
                f"coverage dishonesty: cannot claim {phrase!r} when sources {incomplete_sources} are degraded/incomplete"
            )
    return errs


def _check_provenance_and_numbers(
    card: Card,
    facts: Sequence[Fact],
    voices: Sequence[Voice],
    canonical_texts_by_a: Mapping[int, str] | None = None,
) -> list[str]:
    errs: list[str] = []
    for stmt in card.statements:
        if "亲历" in stmt.text or "本人实测" in stmt.text:
            if stmt.citations and all(c.provenance == Provenance.REPOST.value for c in stmt.citations):
                errs.append(f"statement {stmt.sid}: claims firsthand experience from repost-only citations")
        if "作者" in stmt.text and "热评" not in stmt.text:
            for c in stmt.citations:
                if c.speaker_role in {SpeakerRole.HOT_COMMENT.value, SpeakerRole.REPLY.value}:
                    errs.append(f"statement {stmt.sid}: attributes {c.speaker_role} citation to author")
    if facts:
        known_nums = set()
        for f in facts:
            if f.value:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", f.value))
            if f.setting:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", f.setting))
            if f.claim:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", f.claim))
            if f.quote:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", f.quote))
        for v in voices:
            known_nums.update(re.findall(r"\d+(?:\.\d+)?", v.quote + " " + v.rationale + " " + v.position))
        for raw_text in (canonical_texts_by_a or {}).values():
            if raw_text:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", raw_text))
        for cc in card.required_counterclaims:
            known_nums.update({str(cc.majority_count), str(cc.supporter_count)})
        for stmt in card.statements:
            for c in stmt.citations:
                known_nums.update(re.findall(r"\d+(?:\.\d+)?", c.quote))
            stmt_nums = set(re.findall(r"\d+(?:\.\d+)?", stmt.text))
            ungrounded = stmt_nums - known_nums
            if ungrounded:
                errs.append(f"statement {stmt.sid}: ungrounded numbers {sorted(ungrounded)}")
    return errs


def verify_card_grounding(
    card: Card,
    coverage: CoverageSnapshot | None = None,
    artifacts_by_a: Mapping[int, ArtifactEnvelope] | None = None,
    canonical_texts_by_a: Mapping[int, str] | None = None,
    facts: Sequence[Fact] = (),
    voices: Sequence[Voice] = (),
) -> GroundingResult:
    """Deterministically verify citations, spans, provenance, coverage, and counterclaims."""
    errors: list[str] = []

    for stmt in card.statements:
        for cit in stmt.citations:
            errors.extend(_verify_citation(cit, artifacts_by_a, canonical_texts_by_a))

    if (
        artifacts_by_a
        and any(a.storage != StorageTier.STUB for a in artifacts_by_a.values())
        and sum(len(s.citations) for s in card.statements) == 0
    ):
        errors.append("card has zero grounded citations")

    errors.extend(_check_coverage_honesty(card, coverage))
    errors.extend(_check_provenance_and_numbers(card, facts, voices, canonical_texts_by_a))

    missing_cc: list[str] = []
    missing_headcount = False

    if card.required_counterclaims:
        if card.tier in {CardTier.FLASH, CardTier.BRIEF}:
            errors.append(
                f"card tier {card.tier.value!r} forbidden when required_counterclaims is non-empty (minimum integrated)"
            )

        all_text = " ".join([card.headcount_contrast, card.summary, *(s.text for s in card.statements)])
        if not _HEADCOUNT_RE.search(all_text):
            missing_headcount = True
            errors.append("missing explicit headcount contrast (e.g. '14 人 vs 1 人')")

        for cc in card.required_counterclaims:
            reps = [
                s
                for s in card.statements
                if s.represents_counterclaim_id == cc.id
                and len(s.citations) >= 1
                and not is_hollow_counterclaim_text(s.text)
            ]
            if not reps:
                missing_cc.append(cc.id)
                errors.append(f"missing grounded visible statement for counterclaim {cc.id!r}")
            else:
                for cc_cit in cc.citations:
                    errors.extend(_verify_citation(cc_cit, artifacts_by_a, canonical_texts_by_a))

    return GroundingResult(
        passed=not errors,
        errors=tuple(errors),
        missing_counterclaim_ids=tuple(missing_cc),
        missing_headcount=missing_headcount,
    )


def inject_missing_counterclaims(card: Card) -> Card:
    """Deterministic fallback inserting verified minority quotes, headcount, and citations.

    Ensures a card never ships without required counterclaims or headcount contrast even if
    1 LLM rewrite failed to include them.
    """
    if not card.required_counterclaims:
        return card

    new_statements = list(card.statements)
    summary = card.summary
    headcount = card.headcount_contrast
    tier = CardTier.INTEGRATED if card.tier in {CardTier.FLASH, CardTier.BRIEF} else card.tier

    for idx, cc in enumerate(card.required_counterclaims):
        contrast = f"{cc.majority_count} 人 vs {cc.supporter_count} 人"
        if not headcount:
            headcount = contrast

        has_valid_rep = any(
            s.represents_counterclaim_id == cc.id
            and len(s.citations) >= 1
            and not is_hollow_counterclaim_text(s.text)
            for s in new_statements
        )
        if not has_valid_rep:
            quote = cc.citations[0].quote if cc.citations else cc.rationale
            art_ref = f"[a={cc.citations[0].a}@{cc.citations[0].span}]" if cc.citations else ""
            stmt_text = f"少数主张（{contrast}）：{cc.rationale}；原话摘录：「{quote}」{art_ref}"
            new_statements.append(
                Statement(
                    sid=f"s-fallback-{idx + 1}",
                    text=stmt_text,
                    represents_counterclaim_id=cc.id,
                    citations=cc.citations,
                )
            )
            if quote not in summary:
                summary = f"{summary} 少数反方（{contrast}）指出：{quote}。".strip()

        if not _HEADCOUNT_RE.search(summary + " " + headcount):
            headcount = contrast
            summary = f"{summary}（{contrast}）".strip()
        elif not _HEADCOUNT_RE.search(summary) and contrast not in summary:
            summary = f"{summary}（{contrast}）".strip()

    return card.model_copy(
        update={
            "tier": tier,
            "summary": summary,
            "statements": tuple(new_statements),
            "headcount_contrast": headcount,
            "char_count": len(summary),
        }
    )
