"""Topic identity 5-tuple gate, semantic merge guard, and high-DF alias demotion."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from inforadar.contracts.topic import Topic, TopicIdentity

_TOKEN_CLEAN_RE = re.compile(r"[\s\-_/.,:;!?()\[\]{}，。！？、：；（）【】]+")


@dataclass(frozen=True)
class MergeDecision:
    """Explicit result of evaluating whether a candidate belongs to an existing Topic."""

    allowed: bool
    reason: str
    central_question_delta: str = ""
    rejected_for_entity_only: bool = False
    rejected_for_transitive_accretion: bool = False


def _norm(value: str) -> str:
    return _TOKEN_CLEAN_RE.sub("", value).lower()


def validate_topic_identity(identity: TopicIdentity) -> tuple[bool, str]:
    """Ensure a 5-tuple TopicIdentity has required subject, event, and central_question."""
    if not identity.subject.strip():
        return False, "TopicIdentity.subject must be non-empty"
    if not identity.event.strip():
        return False, "TopicIdentity.event must be non-empty"
    if not identity.central_question.strip():
        return False, "TopicIdentity.central_question must be non-empty"
    return True, "ok"


def build_topic_tid(identity: TopicIdentity, opened_ms: int) -> str:
    """Build a deterministic topic ID from its 5-tuple identity and opening timestamp."""
    raw = "|".join(
        [
            _norm(identity.subject),
            _norm(identity.event),
            _norm(identity.version),
            _norm(identity.phase),
            _norm(identity.central_question),
            str(opened_ms),
        ]
    )
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"top-{digest}"


def _token_overlap(a: str, b: str) -> float:
    na, nb = _norm(a), _norm(b)
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    grams_a = {na[i : i + 2] for i in range(max(1, len(na) - 1))} if len(na) >= 2 else {na}
    grams_b = {nb[i : i + 2] for i in range(max(1, len(nb) - 1))} if len(nb) >= 2 else {nb}
    union = grams_a | grams_b
    return len(grams_a & grams_b) / len(union) if union else 0.0


def evaluate_topic_merge(
    candidate_identity: TopicIdentity,
    target_topic: Topic,
    central_question_delta: str,
    via_member_link: bool = False,
) -> MergeDecision:
    """Gate merging a candidate observation/subtopic into an existing Topic.

    Rules enforced:
    1. Rejects transitive accretion (A~B, B~C => A~C): ``via_member_link`` is forbidden;
       comparison MUST target ``target_topic.identity`` directly.
    2. Requires an explicit non-empty ``central_question_delta`` answering how the
       candidate changes understanding of the topic's central question.
    3. Forbids entity-only merges where ``subject`` matches but ``event``, ``version``,
       or ``central_question`` diverges.
    """
    if via_member_link:
        return MergeDecision(
            allowed=False,
            reason="transitive accretion (A~B, B~C => A~C) is forbidden; must anchor to TopicIdentity",
            rejected_for_transitive_accretion=True,
        )

    valid_cand, err = validate_topic_identity(candidate_identity)
    if not valid_cand:
        return MergeDecision(allowed=False, reason=err)

    anchor = target_topic.identity
    if anchor is None:
        return MergeDecision(
            allowed=False,
            reason="target topic lacks 5-tuple TopicIdentity anchor",
        )

    if not central_question_delta.strip():
        return MergeDecision(
            allowed=False,
            reason="explicit central_question_delta is required for topic merge",
            rejected_for_entity_only=True,
        )

    if _norm(candidate_identity.subject) != _norm(anchor.subject):
        return MergeDecision(
            allowed=False,
            reason=f"subject mismatch: {candidate_identity.subject!r} != {anchor.subject!r}",
        )

    event_sim = _token_overlap(candidate_identity.event, anchor.event)
    question_sim = _token_overlap(candidate_identity.central_question, anchor.central_question)

    if event_sim < 0.35 or question_sim < 0.35:
        return MergeDecision(
            allowed=False,
            reason=(
                "entity-only merge forbidden: subject matches but event/central_question "
                f"diverges (event_sim={event_sim:.2f}, question_sim={question_sim:.2f})"
            ),
            rejected_for_entity_only=True,
        )

    if anchor.version and candidate_identity.version:
        if _norm(anchor.version) != _norm(candidate_identity.version):
            return MergeDecision(
                allowed=False,
                reason=f"version mismatch: {candidate_identity.version!r} != {anchor.version!r}",
                rejected_for_entity_only=True,
            )

    if anchor.phase and candidate_identity.phase:
        if _norm(anchor.phase) != _norm(candidate_identity.phase):
            return MergeDecision(
                allowed=False,
                reason=f"phase mismatch: {candidate_identity.phase!r} != {anchor.phase!r}",
            )

    return MergeDecision(
        allowed=True,
        reason="aligned with 5-tuple TopicIdentity and explicit central-question delta",
        central_question_delta=central_question_delta.strip(),
    )


def demote_high_df_terms(
    terms: Sequence[str],
    term_df_ratios: Mapping[str, float],
    df_demote_ratio: float = 0.02,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Partition candidate matching aliases into (standalone_allowed, demoted_composite_only).

    Terms with 7-day document frequency > ``df_demote_ratio`` (default 2%) cannot match
    standalone and may only participate alongside specific non-demoted terms.
    """
    lowered_df = {k.lower(): v for k, v in term_df_ratios.items()}
    kept: list[str] = []
    demoted: list[str] = []
    for term in terms:
        ratio = lowered_df.get(term.lower(), 0.0)
        if ratio > df_demote_ratio:
            demoted.append(term)
        else:
            kept.append(term)
    return tuple(kept), tuple(demoted)


def is_alias_allowed_standalone(
    alias: str,
    term_df_ratios: Mapping[str, float],
    df_demote_ratio: float = 0.02,
) -> bool:
    """Return False if alias has 7-day document frequency > df_demote_ratio."""
    lowered_df = {k.lower(): v for k, v in term_df_ratios.items()}
    return lowered_df.get(alias.lower(), 0.0) <= df_demote_ratio


def matches_with_df_guard(
    matched_terms: Sequence[str],
    term_df_ratios: Mapping[str, float],
    df_demote_ratio: float = 0.02,
) -> bool:
    """Require at least one non-demoted specific term; high-DF aliases cannot match alone."""
    kept, _ = demote_high_df_terms(matched_terms, term_df_ratios, df_demote_ratio)
    return len(kept) >= 1
