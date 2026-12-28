"""Two-stage topic candidate ranking and full-voice bundle sweeping for Compose."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from inforadar.contracts.artifact import ArtifactEnvelope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.evidence import Counterclaim, DisputeEntry
from inforadar.contracts.intent import IntentMatch
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic
from inforadar.domain.admission import build_canonical_artifact_text
from inforadar.domain.preference import resolve_active_intents
from inforadar.domain.selection import (
    TopicSelectionCandidate,
    aggregate_match_signals,
    filter_active_matches,
    select_topics_for_issue,
)
from inforadar.domain.synthesis import build_dispute_matrix, extract_required_counterclaims
from inforadar.ports.store import DerivedStorePort, RadarStorePort

_SEVERITY_RANK = {"low": 1, "medium": 2, "high": 3, "critical": 4}


@dataclass(frozen=True)
class TopicBundle:
    """Full-voice evidence swept for a selected topic."""

    topic: Topic
    segments: tuple[Segment, ...]
    observations: tuple[Observation, ...]
    artifacts_by_a: Mapping[int, ArtifactEnvelope]
    canonical_texts_by_a: Mapping[int, str]
    disputes: tuple[DisputeEntry, ...]
    required_counterclaims: tuple[Counterclaim, ...]
    communities: tuple[str, ...]


def highest_alert_severity(observations: Sequence[Observation]) -> str:
    """Return the highest triggered alert severity among observations, or 'low' if none."""
    best, best_rank = "low", 0
    for obs in observations:
        if obs.alert and obs.alert.triggered:
            sev = (obs.alert.severity or "medium").strip().lower()
            rank = _SEVERITY_RANK.get(sev, 2)
            if rank > best_rank:
                best, best_rank = sev, rank
    return best


def sweep_topic_full_voices(
    topic: Topic,
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
) -> TopicBundle:
    """Invariant #1: pull ALL segments/observations/voices across all communities for topic."""
    members = derived_store.get_topic_observations(topic.tid)
    segments, observations = tuple(s for s, _ in members), tuple(o for _, o in members)
    artifacts_by_a: dict[int, ArtifactEnvelope] = {}
    canonical_texts_by_a: dict[int, str] = {}
    seg_to_comm: dict[str, str] = {}
    seg_to_art: dict[str, int] = {}
    communities: set[str] = set()
    for seg in segments:
        comm = f"{seg.source}/{seg.channel}"
        seg_to_comm[seg.segment_id] = comm
        communities.add(comm)
        if seg.artifact_a is not None:
            seg_to_art[seg.segment_id] = seg.artifact_a
            if seg.artifact_a not in artifacts_by_a:
                art = radar_store.get_artifact(seg.artifact_a)
                if art is not None and art.storage != StorageTier.STUB:
                    artifacts_by_a[seg.artifact_a] = art
                    canonical_texts_by_a[seg.artifact_a] = build_canonical_artifact_text(art)
    disputes = build_dispute_matrix(
        observations=observations,
        segment_to_community=seg_to_comm,
        segment_to_artifact=seg_to_art,
        tid=topic.tid,
    )
    return TopicBundle(
        topic=topic,
        segments=segments,
        observations=observations,
        artifacts_by_a=artifacts_by_a,
        canonical_texts_by_a=canonical_texts_by_a,
        disputes=disputes,
        required_counterclaims=extract_required_counterclaims(disputes),
        communities=tuple(sorted(communities)),
    )


def select_and_sweep_topics(
    topics: Sequence[Topic],
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    config: RuntimeConfig,
    now_ms: int,
) -> list[TopicBundle]:
    """Two-stage ranking: score one topic at a time without hydrating bodies, then sweep winners."""
    active_intents = resolve_active_intents(radar_store.load_active_intents("user", now_ms), now_ms)
    match_loader = getattr(derived_store, "list_matches_for_observations", None)
    topic_by_tid: dict[str, Topic] = {}
    candidates: list[TopicSelectionCandidate] = []

    for topic in topics:
        members = derived_store.get_topic_observations(topic.tid)
        if not members:
            continue
        topic_by_tid[topic.tid] = topic
        observations = [o for _, o in members]
        seg_to_comm: dict[str, str] = {}
        seg_to_art: dict[str, int] = {}
        communities: set[str] = set()
        sources_list: list[str] = []
        channels_list: list[str] = []
        latest = 0
        for seg, obs in members:
            comm = f"{seg.source}/{seg.channel}"
            seg_to_comm[seg.segment_id] = comm
            communities.add(comm)
            if seg.source and seg.source not in sources_list:
                sources_list.append(seg.source)
            if seg.channel and seg.channel not in channels_list:
                channels_list.append(seg.channel)
            if seg.artifact_a is not None:
                seg_to_art[seg.segment_id] = seg.artifact_a
            ts = seg.posted_ms or 0
            if ts > latest:
                latest = ts
        if latest == 0:
            latest = max((o.created_ms for o in observations), default=0)

        disputes = build_dispute_matrix(
            observations=observations,
            segment_to_community=seg_to_comm,
            segment_to_artifact=seg_to_art,
            tid=topic.tid,
        )
        required_cc = extract_required_counterclaims(disputes)

        obs_ids = [o.obs_id for o in observations]
        raw_matches: Sequence[IntentMatch] = match_loader(obs_ids) if callable(match_loader) and obs_ids else ()
        matches_by_obs: dict[str, list[IntentMatch]] = {}
        for m in filter_active_matches(raw_matches, active_intents):
            matches_by_obs.setdefault(m.obs_id, []).append(m)
        has_watch, pos_s, neg_s = aggregate_match_signals(obs_ids, matches_by_obs)
        has_alert = any(o.alert and o.alert.triggered for o in observations)

        candidates.append(
            TopicSelectionCandidate(
                tid=topic.tid,
                sources=tuple(sources_list),
                channels=tuple(channels_list),
                community_count=len(communities),
                obs_count=len(observations),
                has_alert=has_alert,
                alert_severity=highest_alert_severity(observations) if has_alert else "low",
                has_rumor=any(o.rumor and o.rumor.is_rumor for o in observations),
                has_watch_match=has_watch,
                positive_match_score=pos_s,
                negative_match_score=neg_s,
                dispute_count=len(disputes),
                has_required_counterclaim=bool(required_cc),
                latest_ms=latest,
            )
        )

    if not candidates:
        return []
    selected_tids = select_topics_for_issue(candidates, config)
    return [
        sweep_topic_full_voices(topic_by_tid[tid], radar_store, derived_store)
        for tid in selected_tids
        if tid in topic_by_tid
    ]
