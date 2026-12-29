"""Usecase: open-world topic discovery, 5-tuple boundary gating, and lifecycle governance."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic, TopicIdentity, TopicState, TopicStatus
from inforadar.domain.boundary import (
    build_topic_tid,
    evaluate_topic_merge,
    matches_with_df_guard,
)
from inforadar.domain.lifecycle import (
    evaluate_topic_lifecycle,
    is_substantive_observation,
    rollover_topic_phase,
)
from inforadar.domain.tokenizer import tokenize_text
from inforadar.ports.clock import ClockPort
from inforadar.ports.reader import TopicDiscoveryPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort
from inforadar.usecases.discover_split import (
    derive_obs_identity as _derive_identity,
    try_split_over_adsorbed_topic,
)

_MS_PER_DAY = 86_400_000


@dataclass(frozen=True)
class DiscoverReport:
    """Summary of open-world topic discovery and lifecycle evaluation."""

    active_topics: tuple[Topic, ...]
    closed_tids: tuple[str, ...]
    phase_rolled_tids: tuple[str, ...]
    split_review_tids: tuple[str, ...]
    links_created: int


def compute_term_df_ratios(observations: Sequence[Observation]) -> dict[str, float]:
    """Compute 7-day document frequency ratios for high-DF generic term demotion."""
    if not observations:
        return {}
    doc_counts: Counter[str] = Counter()
    for obs in observations:
        terms: set[str] = set()
        for f in obs.facts:
            terms.update(tokenize_text(f"{f.subject} {f.claim}"))
        for v in obs.voices:
            terms.update(tokenize_text(f"{v.dispute} {v.position}"))
        for term in terms:
            doc_counts[term] += 1
    total = float(len(observations))
    return {term: count / total for term, count in doc_counts.items()}


def discover_topics(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    clock: ClockPort,
    config: RuntimeConfig,
    observations: Sequence[Observation] | None = None,
    discoverer: TopicDiscoveryPort | None = None,
    term_df_ratios: Mapping[str, float] | None = None,
    rollover_expired_phases: bool = True,
    max_discover_obs: int = 400,
) -> DiscoverReport:
    """Assign observations to topics using 5-tuple identity and lifecycle governance."""
    now_ms = clock.now_ms()
    window_ms = max(0, now_ms - (config.quiet_close_days * _MS_PER_DAY))
    obs_list = sorted(
        (
            observations
            if observations is not None
            else derived_store.list_recent_observations(since_ms=window_ms, limit=10000)
        ),
        key=lambda o: (o.created_ms, o.obs_id),
    )
    df_ratios = dict(term_df_ratios) if term_df_ratios is not None else compute_term_df_ratios(obs_list)
    existing_topics = list(radar_store.list_topics(limit=5000))

    # Evaluate lifecycle of existing topics first (7-day quiet close cannot reopen).
    closed_tids: set[str] = set()
    split_parent_tids: set[str] = set()
    open_topics: list[Topic] = []
    split_review_tids: list[str] = []
    phase_rolled_tids: list[str] = []
    assigned_open_tid: dict[str, str] = {}
    daily_total = max(1, sum(1 for o in obs_list if o.created_ms >= now_ms - _MS_PER_DAY))

    obs_only_fn = getattr(derived_store, "list_topic_observations_only", None)
    topic_obs_map: dict[str, tuple[Observation, ...]] = {}
    if callable(obs_only_fn) and existing_topics:
        topic_obs_map = obs_only_fn([t.tid for t in existing_topics])

    for topic in existing_topics:
        if callable(obs_only_fn):
            t_obs = list(topic_obs_map.get(topic.tid, ()))
        else:
            t_obs = [o for _, o in derived_store.get_topic_observations(topic.tid)]
        if topic.identity is None:
            hydrated_id = (
                _derive_identity(t_obs[0])
                if t_obs
                else TopicIdentity(
                    subject=topic.subject,
                    event=topic.episode,
                    phase=topic.episode,
                    central_question=f"{topic.subject} 的核心实测事实与边界条件是什么？",
                )
            )
            topic = topic.model_copy(update={"identity": hydrated_id})
        speakers = {v.speaker_id or v.speaker_role.value for o in t_obs for v in o.voices}
        disputes = {v.dispute for o in t_obs for v in o.voices if v.dispute.strip()}
        daily_topic = sum(1 for o in t_obs if o.created_ms >= now_ms - _MS_PER_DAY)
        status: TopicStatus = evaluate_topic_lifecycle(
            topic=topic,
            observations=t_obs,
            now_ms=now_ms,
            speaker_count=len(speakers),
            dispute_count=len(disputes),
            daily_topic_observations=daily_topic,
            daily_total_observations=daily_total,
            config=config,
        )
        if status.state == TopicState.QUIET_CLOSED:
            closed_tids.add(topic.tid)
            continue
        if status.needs_split_review:
            split_review_tids.append(topic.tid)
            split_res = try_split_over_adsorbed_topic(topic, t_obs, now_ms)
            if split_res is not None:
                children, child_map = split_res
                split_parent_tids.add(topic.tid)
                open_topics.extend(children)
                for c_obs_id, c_tid in child_map.items():
                    assigned_open_tid.setdefault(c_obs_id, c_tid)
                continue
        if status.needs_phase_reeval and rollover_expired_phases:
            rolled = rollover_topic_phase(
                topic=topic,
                new_phase=f"phase-d{int(status.age_days)}",
                new_episode=f"phase-{int(status.age_days)}d",
                now_ms=now_ms,
            )
            target_tid = rolled.new_topic.tid
            open_topics.append(rolled.new_topic)
            phase_rolled_tids.append(topic.tid)
        else:
            target_tid = topic.tid
            open_topics.append(topic)
        for t_o in t_obs:
            assigned_open_tid.setdefault(t_o.obs_id, target_tid)

    # Optionally consult TopicDiscoveryPort for unassigned candidate topics (never pass local-scoped obs).
    proposed_topics: list[Topic] = []
    llm_assignments: dict[str, str] = {}
    cloud_obs_for_discover = [
        o for o in obs_list
        if o.obs_id not in assigned_open_tid
        and not (o.reader_model.startswith("local-") or "local_scope_cloud_blocked" in o.unknowns)
    ]
    if max_discover_obs > 0 and len(cloud_obs_for_discover) > max_discover_obs:
        cloud_obs_for_discover = cloud_obs_for_discover[-max_discover_obs:]
    cloud_open_topics = [t for t in open_topics if not t.tid.startswith("top-local-")]
    if discoverer is not None and cloud_obs_for_discover:
        prev_workers = getattr(discoverer, "discover_workers", None)
        if prev_workers is not None:
            setattr(discoverer, "discover_workers", max(1, int(config.cloud_gateway_concurrency)))
        try:
            proposed_topics = list(discoverer.discover(cloud_obs_for_discover, cloud_open_topics))
        finally:
            if prev_workers is not None:
                setattr(discoverer, "discover_workers", prev_workers)
        raw_assign = getattr(discoverer, "last_assignments", None)
        if isinstance(raw_assign, Mapping):
            llm_assignments = {str(k): str(v) for k, v in raw_assign.items()}

    topic_map: dict[str, Topic] = {t.tid: t for t in open_topics}
    for prop in proposed_topics:
        if prop.tid not in topic_map and prop.tid not in closed_tids:
            topic_map[prop.tid] = prop

    pending_links: list[tuple[str, str, str, int]] = []
    for obs in obs_list:
        if not is_substantive_observation(obs) and obs.alert is None and obs.rumor is None:
            continue
        cand_id = _derive_identity(obs)
        cand_terms = tokenize_text(f"{cand_id.subject} {cand_id.event}")
        df_only_generic = bool(cand_terms) and not matches_with_df_guard(cand_terms, df_ratios, config.df_demote_ratio)

        obs_is_local = obs.reader_model.startswith("local-") or "local_scope_cloud_blocked" in obs.unknowns
        matched_tid: str | None = None
        existing_tid = assigned_open_tid.get(obs.obs_id)
        if existing_tid and existing_tid in topic_map and existing_tid not in closed_tids and existing_tid not in split_parent_tids and (obs_is_local == existing_tid.startswith("top-local-")):
            matched_tid = existing_tid
        elif not obs_is_local:
            assigned = llm_assignments.get(obs.obs_id)
            if assigned and assigned in topic_map and assigned not in closed_tids and assigned not in split_parent_tids and not assigned.startswith("top-local-"):
                matched_tid = assigned
        if matched_tid is None:
            for tid, topic in topic_map.items():
                if tid in closed_tids or tid in split_parent_tids:
                    continue
                if obs_is_local != tid.startswith("top-local-"):
                    continue
                if df_only_generic and cand_id.subject.strip().lower() != topic.subject.strip().lower():
                    continue
                decision = evaluate_topic_merge(
                    candidate_identity=cand_id,
                    target_topic=topic,
                    central_question_delta=f"新增观察 {obs.obs_id}：{cand_id.event}",
                    via_member_link=False,
                )
                if decision.allowed:
                    matched_tid = tid
                    break

        if matched_tid is None:
            # Check if a matching topic was closed -> open a new topic with `continues`
            continues_tid: str | None = None
            for old in existing_topics:
                if old.tid in closed_tids and old.subject == cand_id.subject and (obs_is_local == old.tid.startswith("top-local-")):
                    continues_tid = old.tid
                    break
            raw_tid = build_topic_tid(cand_id, obs.created_ms or now_ms)
            new_tid = f"top-local-{raw_tid}" if obs_is_local else raw_tid
            if new_tid in topic_map:
                matched_tid = new_tid
            else:
                new_topic = Topic(
                    tid=new_tid,
                    subject=cand_id.subject,
                    episode=cand_id.phase,
                    opened_ms=obs.created_ms or now_ms,
                    continues=continues_tid,
                    identity=cand_id,
                )
                topic_map[new_tid] = new_topic
                matched_tid = new_tid

        pending_links.append((matched_tid, obs.segment_id, obs.obs_id, now_ms))

    if pending_links:
        replace_fn = getattr(derived_store, "replace_topic_members", None)
        batch_link = getattr(derived_store, "link_topic_members", None)
        if callable(replace_fn):
            replace_fn(pending_links)
        elif callable(batch_link):
            batch_link(pending_links)
        else:
            for tid, seg_id, obs_id, ts in pending_links:
                derived_store.link_topic_member(tid, seg_id, obs_id, ts)
    links_created = len(pending_links)

    upserted = list(topic_map.values())
    if upserted:
        radar_store.upsert_topics(upserted)

    return DiscoverReport(
        active_topics=tuple(upserted),
        closed_tids=tuple(sorted(closed_tids)),
        phase_rolled_tids=tuple(phase_rolled_tids),
        split_review_tids=tuple(split_review_tids),
        links_created=links_created,
    )
