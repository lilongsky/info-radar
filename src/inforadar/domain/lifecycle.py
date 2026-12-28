"""Topic lifecycle rules: 7-day quiet close, 28-day phase rollover, adsorption/split.

By architectural invariant, closed topics have NO reopen API; new events after close
must open a fresh Topic linked via ``continues``.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, Voice
from inforadar.contracts.topic import Topic, TopicIdentity, TopicState, TopicStatus
from inforadar.domain.boundary import build_topic_tid

_MS_PER_DAY = 86_400_000
_SUBSTANTIATED_EVIDENCE_KINDS = frozenset(
    {
        EvidenceKind.BENCHMARK,
        EvidenceKind.MEASUREMENT,
        EvidenceKind.REPRO,
        EvidenceKind.METHODOLOGY,
    }
)


@dataclass(frozen=True)
class PhaseRolloverResult:
    """1->1 phase rollover output resetting new-phase independent speaker counts."""

    new_topic: Topic
    inherited_tid: str
    new_speaker_count: int = 0


def is_substantive_fact(fact: Fact) -> bool:
    """Return True if a Fact represents non-repost substantive evidence."""
    return fact.provenance != Provenance.REPOST and bool(fact.claim.strip())


def is_substantiated_voice(voice: Voice) -> bool:
    """Return True if a Voice provides substantiated non-repost reasoning/evidence.

    Pure reposts and unsubstantiated opinions/emotion do NOT reset the quiet-close timer.
    """
    if voice.provenance == Provenance.REPOST:
        return False
    if voice.evidence_kind in _SUBSTANTIATED_EVIDENCE_KINDS:
        return bool(voice.rationale.strip() or voice.quote.strip())
    if voice.evidence_kind == EvidenceKind.ANECDOTE and voice.provenance == Provenance.FIRSTHAND:
        return bool(voice.rationale.strip() and voice.quote.strip())
    return False


def is_substantive_observation(obs: Observation) -> bool:
    """Return True only when obs contains >=1 substantive Fact or substantiated Voice."""
    return any(is_substantive_fact(f) for f in obs.facts) or any(
        is_substantiated_voice(v) for v in obs.voices
    )


def last_substantive_timestamp_ms(
    topic_opened_ms: int,
    observations: Sequence[Observation],
) -> int:
    """Compute the latest timestamp that legitimately resets the 7-day quiet timer."""
    latest = topic_opened_ms
    for obs in observations:
        if is_substantive_observation(obs) and obs.created_ms > latest:
            latest = obs.created_ms
    return latest


def check_adsorption_and_split(
    daily_topic_observations: int,
    daily_total_observations: int,
    dispute_count: int,
    config: RuntimeConfig,
) -> tuple[bool, float, str]:
    """Check whether a topic exhibits abnormal adsorption or excessive dispute count.

    Numeric thresholds trigger semantic review only; they never blindly delete or fold.
    """
    daily_share = (
        min(1.0, daily_topic_observations / daily_total_observations)
        if daily_total_observations > 0
        else 0.0
    )
    reasons: list[str] = []
    if (
        daily_total_observations >= config.adsorption_min_sample
        and daily_share > config.adsorption_share_limit
    ):
        reasons.append(
            f"daily_share={daily_share:.2%} > {config.adsorption_share_limit:.0%} "
            f"(sample={daily_total_observations} >= {config.adsorption_min_sample})"
        )
    if dispute_count > config.max_disputes_before_split:
        reasons.append(f"dispute_count={dispute_count} > {config.max_disputes_before_split}")

    if reasons:
        return True, daily_share, "; ".join(reasons)
    return False, daily_share, ""


def evaluate_topic_lifecycle(
    topic: Topic,
    observations: Sequence[Observation],
    now_ms: int,
    speaker_count: int,
    dispute_count: int,
    daily_topic_observations: int,
    daily_total_observations: int,
    config: RuntimeConfig | None = None,
) -> TopicStatus:
    """Evaluate 7-day quiet close, 28-day phase rollover, and adsorption/split flags."""
    cfg = config or RuntimeConfig()
    last_sub_ms = last_substantive_timestamp_ms(topic.opened_ms, observations)
    age_days = max(0.0, (now_ms - topic.opened_ms) / _MS_PER_DAY)
    quiet_days = max(0.0, (now_ms - last_sub_ms) / _MS_PER_DAY)

    needs_split, daily_share, split_reason = check_adsorption_and_split(
        daily_topic_observations=daily_topic_observations,
        daily_total_observations=daily_total_observations,
        dispute_count=dispute_count,
        config=cfg,
    )

    if quiet_days >= cfg.quiet_close_days:
        return TopicStatus(
            tid=topic.tid,
            state=TopicState.QUIET_CLOSED,
            last_substantive_ms=last_sub_ms,
            age_days=age_days,
            speaker_count=speaker_count,
            dispute_count=dispute_count,
            daily_share=daily_share,
            needs_phase_reeval=False,
            needs_split_review=needs_split,
            reason=f"quiet for {quiet_days:.1f}d >= {cfg.quiet_close_days}d (no reopen)",
        )

    needs_phase_reeval = age_days >= cfg.phase_reeval_days
    reasons: list[str] = []
    if needs_phase_reeval:
        reasons.append(f"active {age_days:.1f}d >= {cfg.phase_reeval_days}d phase re-evaluation")
    if split_reason:
        reasons.append(split_reason)

    return TopicStatus(
        tid=topic.tid,
        state=TopicState.OPEN,
        last_substantive_ms=last_sub_ms,
        age_days=age_days,
        speaker_count=speaker_count,
        dispute_count=dispute_count,
        daily_share=daily_share,
        needs_phase_reeval=needs_phase_reeval,
        needs_split_review=needs_split,
        reason="; ".join(reasons) if reasons else "active",
    )


def rollover_topic_phase(
    topic: Topic,
    new_phase: str,
    new_episode: str,
    now_ms: int,
    new_central_question: str | None = None,
) -> PhaseRolloverResult:
    """Create a 1->1 continuation Topic for a new event phase and reset speaker counts."""
    base_id = topic.identity or TopicIdentity(
        subject=topic.subject,
        event=topic.episode,
        phase=topic.episode,
        central_question=topic.subject,
    )
    next_identity = TopicIdentity(
        subject=base_id.subject,
        event=base_id.event,
        version=base_id.version,
        phase=new_phase,
        central_question=new_central_question or base_id.central_question,
    )
    new_tid = build_topic_tid(next_identity, now_ms)
    if new_tid == topic.tid:
        new_tid = f"{new_tid}-p2"
    new_topic = Topic(
        tid=new_tid,
        subject=topic.subject,
        episode=new_episode,
        opened_ms=now_ms,
        continues=topic.tid,
        supersedes=None,
        identity=next_identity,
    )
    return PhaseRolloverResult(
        new_topic=new_topic,
        inherited_tid=topic.tid,
        new_speaker_count=0,
    )


def split_topic(
    parent_topic: Topic,
    sub_identities: Sequence[TopicIdentity],
    now_ms: int,
) -> tuple[Topic, ...]:
    """Split an over-adsorbed topic 1->N into distinct child topics with supersedes."""
    if len(sub_identities) < 2:
        raise ValueError("split_topic requires at least 2 distinct sub_identities")
    children: list[Topic] = []
    seen_tids: set[str] = {parent_topic.tid}
    for idx, ident in enumerate(sub_identities):
        tid = build_topic_tid(ident, now_ms)
        if tid in seen_tids:
            tid = f"{tid}-s{idx + 1}"
        seen_tids.add(tid)
        children.append(
            Topic(
                tid=tid,
                subject=ident.subject,
                episode=ident.phase or f"split-{idx + 1}",
                opened_ms=now_ms,
                continues=None,
                supersedes=parent_topic.tid,
                identity=ident,
            )
        )
    return tuple(children)
