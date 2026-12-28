"""Cross-day delta detection and correction card triggering."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.evidence import Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, Voice
from inforadar.domain.provenance import are_facts_comparable

_STRONG_EVIDENCE = frozenset(
    {
        EvidenceKind.BENCHMARK,
        EvidenceKind.MEASUREMENT,
        EvidenceKind.REPRO,
        EvidenceKind.METHODOLOGY,
    }
)


@dataclass(frozen=True)
class OverturnedClaim:
    """Record of an earlier published claim overturned by newer substantiated evidence."""

    subject: str
    old_claim: str
    old_value: str | None
    new_claim: str
    new_value: str | None
    reason: str


@dataclass(frozen=True)
class CrossDayDelta:
    """Structured cross-day completion and correction assessment."""

    new_facts: tuple[Fact, ...]
    overturned_claims: tuple[OverturnedClaim, ...]
    new_communities: tuple[str, ...]
    is_cross_day_completion: bool
    correction_required: bool
    correction_reasons: tuple[str, ...]


def _norm_str(val: str | None) -> str:
    return (val or "").strip().lower()


def _is_substantiated_voice(voice: Voice) -> bool:
    if voice.provenance == Provenance.REPOST:
        return False
    return voice.evidence_kind in _STRONG_EVIDENCE or voice.provenance in {
        Provenance.FIRSTHAND,
        Provenance.OFFICIAL,
    }


def _is_substantiated_fact(fact: Fact) -> bool:
    return fact.provenance != Provenance.REPOST and bool(fact.claim.strip())


def compute_cross_day_delta(
    published_facts: Sequence[Fact],
    new_observations: Sequence[Observation],
    published_communities: Sequence[str] = (),
    new_communities: Sequence[str] = (),
) -> CrossDayDelta:
    """Compare previously published Facts against newly arrived Observations."""
    pub_keys = {
        (_norm_str(f.subject), _norm_str(f.claim), _norm_str(f.value), _norm_str(f.setting))
        for f in published_facts
    }
    fresh_facts: list[Fact] = []
    overturned: list[OverturnedClaim] = []
    reasons: list[str] = []

    for obs in new_observations:
        for nf in obs.facts:
            key = (
                _norm_str(nf.subject),
                _norm_str(nf.claim),
                _norm_str(nf.value),
                _norm_str(nf.setting),
            )
            if key not in pub_keys:
                fresh_facts.append(nf)
            if not _is_substantiated_fact(nf):
                continue
            for pf in published_facts:
                if _norm_str(pf.subject) != _norm_str(nf.subject):
                    continue
                if not nf.subject.strip():
                    continue
                if (
                    are_facts_comparable(pf, nf)
                    and pf.value is not None
                    and nf.value is not None
                    and _norm_str(pf.value) != _norm_str(nf.value)
                ):
                    reason = (
                        f"{pf.subject}: published value {pf.value!r} overturned by "
                        f"{nf.value!r} ({nf.provenance.value})"
                    )
                    overturned.append(
                        OverturnedClaim(
                            subject=pf.subject,
                            old_claim=pf.claim,
                            old_value=pf.value,
                            new_claim=nf.claim,
                            new_value=nf.value,
                            reason=reason,
                        )
                    )
                    reasons.append(reason)

        for nv in obs.voices:
            if not _is_substantiated_voice(nv):
                continue
            if nv.position.lower() in {"refute", "overturn", "false", "debunk", "correction"}:
                for pf in published_facts:
                    if pf.subject and _norm_str(pf.subject) in _norm_str(nv.dispute + " " + nv.rationale):
                        reason = f"{pf.subject}: overturned by substantiated {nv.evidence_kind.value}"
                        overturned.append(
                            OverturnedClaim(
                                subject=pf.subject,
                                old_claim=pf.claim,
                                old_value=pf.value,
                                new_claim=nv.rationale,
                                new_value=nv.position,
                                reason=reason,
                            )
                        )
                        reasons.append(reason)

    pub_comm_set = {c.strip().lower() for c in published_communities if c.strip()}
    added_comms = tuple(
        c for c in new_communities if c.strip() and c.strip().lower() not in pub_comm_set
    )
    is_cross_day = bool(added_comms or fresh_facts)

    return CrossDayDelta(
        new_facts=tuple(fresh_facts),
        overturned_claims=tuple(overturned),
        new_communities=added_comms,
        is_cross_day_completion=is_cross_day,
        correction_required=bool(overturned),
        correction_reasons=tuple(dict.fromkeys(reasons)),
    )


def should_trigger_correction(
    published_facts: Sequence[Fact],
    new_observations: Sequence[Observation],
) -> tuple[bool, tuple[str, ...]]:
    """Return (True, reasons) when late offline or new measurements overturn published claims."""
    delta = compute_cross_day_delta(published_facts, new_observations)
    return delta.correction_required, delta.correction_reasons


def build_correction_card(
    card_id: str,
    tid: str,
    title: str,
    old_claim: str,
    correcting_statement: Statement,
    original_posted_ms: int | None,
    coverage_note: str = "",
) -> Card:
    """Construct a deterministic CardTier.CORRECTION card listing old vs corrected claim."""
    time_hint = f"（原始发生时间 ts={original_posted_ms}）" if original_posted_ms is not None else ""
    summary = f"更正说明{time_hint}：此前说法「{old_claim}」已被新证据推翻——{correcting_statement.text}"
    return Card(
        card_id=card_id,
        tid=tid,
        tier=CardTier.CORRECTION,
        title=title,
        summary=summary,
        statements=(correcting_statement,),
        coverage_note=coverage_note,
        char_count=len(summary),
    )
