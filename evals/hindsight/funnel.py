"""7-stage cross-generation hindsight funnel attribution (zero SQL)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from evals.hindsight.v1_reader import V1HindsightRecord, attribute_v1_record
from inforadar.contracts.artifact import ArtifactEnvelope
from inforadar.ports.store import DerivedStorePort, RadarStorePort

STAGES_7: tuple[str, ...] = (
    "raw_present",
    "segmented",
    "observed",
    "topic_assigned",
    "selected",
    "synthesized",
    "published",
)

DAY_MS = 86_400_000


@dataclass(frozen=True)
class StageAttribution:
    """Per-item 7-stage survival and drop-off attribution."""

    item_id: str
    furthest_stage: str
    dropped_before: str | None
    flags: Mapping[str, bool]


@dataclass(frozen=True)
class FunnelSummary:
    """Aggregated 7-stage funnel counts and stage drop counts."""

    total_items: int
    stage_counts: dict[str, int]
    drop_counts: dict[str, int]
    by_source: dict[str, dict[str, int]]


def attribute_stage_flags(item_id: str, flags: Mapping[str, bool]) -> StageAttribution:
    """Compute contiguous furthest stage and exact drop-off stage from boolean trace."""
    furthest = "not_ingested"
    dropped_before: str | None = None
    contiguous: dict[str, bool] = {}
    broken = False

    for stage in STAGES_7:
        ok = bool(flags.get(stage, False)) and not broken
        contiguous[stage] = ok
        if ok:
            furthest = stage
        elif not broken:
            broken = True
            dropped_before = stage

    return StageAttribution(
        item_id=item_id,
        furthest_stage=furthest,
        dropped_before=dropped_before,
        flags=contiguous,
    )


def _aggregate_attributions(
    items: Sequence[tuple[str, str, StageAttribution]],
) -> FunnelSummary:
    stage_counts = {s: 0 for s in STAGES_7}
    drop_counts = {s: 0 for s in STAGES_7}
    by_source: dict[str, dict[str, int]] = {}

    for _item_id, source, attr in items:
        src_map = by_source.setdefault(source, {s: 0 for s in STAGES_7})
        for stage in STAGES_7:
            if attr.flags.get(stage, False):
                stage_counts[stage] += 1
                src_map[stage] += 1
        if attr.dropped_before is not None:
            drop_counts[attr.dropped_before] += 1

    return FunnelSummary(
        total_items=len(items),
        stage_counts=stage_counts,
        drop_counts=drop_counts,
        by_source=by_source,
    )


def compute_v1_funnel(records: Sequence[V1HindsightRecord]) -> FunnelSummary:
    """Compute the 7-stage survival funnel over normalized V1 records."""
    attributed: list[tuple[str, str, StageAttribution]] = []
    for rec in records:
        flags = attribute_v1_record(rec)
        attr = attribute_stage_flags(rec.memory_id, flags)
        attributed.append((rec.memory_id, rec.source, attr))
    return _aggregate_attributions(attributed)


def _v2_artifact_flags(
    art: ArtifactEnvelope,
    derived_store: DerivedStorePort,
    obs_to_topics: Mapping[str, set[str]],
    card_tids: set[str],
    published_tids: set[str],
    cited_artifacts: set[int],
) -> dict[str, bool]:
    segs = derived_store.get_segments_for_artifact(art.a)
    segmented = len(segs) > 0
    obs_list = derived_store.list_observations_for_segments([s.segment_id for s in segs]) if segs else ()
    observed = segmented and (
        len(obs_list) > 0 or any(derived_store.has_any_observation(s.segment_id) for s in segs)
    )
    linked_topics: set[str] = set()
    for obs in obs_list:
        linked_topics.update(obs_to_topics.get(obs.obs_id, set()))

    topic_assigned = observed and len(linked_topics) > 0
    selected = topic_assigned and bool(linked_topics & card_tids)
    synthesized = selected and (bool(linked_topics & published_tids) or art.a in cited_artifacts)
    published = synthesized and (art.a in cited_artifacts or bool(linked_topics & published_tids))
    return {
        "raw_present": True,
        "segmented": segmented,
        "observed": observed,
        "topic_assigned": topic_assigned,
        "selected": selected,
        "synthesized": synthesized,
        "published": published,
    }


def compute_v2_funnel(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    since_ms: int = 0,
    limit: int = 1000,
) -> FunnelSummary:
    """Compute the 7-stage survival funnel for V2 strictly via store ports (zero SQL)."""
    recent_fn = getattr(radar_store, "list_recent_artifacts", None)
    artifacts = recent_fn(since_known_ms=since_ms, limit=limit) if callable(recent_fn) else radar_store.list_artifacts(since_known_ms=since_ms, limit=limit)
    topics = radar_store.list_topics(limit=10000)
    issues = radar_store.list_issues(limit=200)

    obs_to_topics: dict[str, set[str]] = defaultdict(set)
    obs_only_fn = getattr(derived_store, "list_topic_observations_only", None)
    if callable(obs_only_fn) and topics:
        topic_obs_map = obs_only_fn([t.tid for t in topics])
        for tid, obs_tuple in topic_obs_map.items():
            for obs in obs_tuple:
                obs_to_topics[obs.obs_id].add(tid)
    else:
        for topic in topics:
            for _seg, obs in derived_store.get_topic_observations(topic.tid):
                obs_to_topics[obs.obs_id].add(topic.tid)

    card_tids: set[str] = set()
    published_tids: set[str] = set()
    cited_artifacts: set[int] = set()
    for issue in issues:
        for card in issue.cards:
            card_tids.add(card.tid)
            published_tids.add(card.tid)
        for cit in radar_store.list_citations(issue.id):
            cited_artifacts.add(cit.a)
            published_tids.add(cit.tid)

    attributed: list[tuple[str, str, StageAttribution]] = []
    for art in artifacts:
        flags = _v2_artifact_flags(
            art=art,
            derived_store=derived_store,
            obs_to_topics=obs_to_topics,
            card_tids=card_tids,
            published_tids=published_tids,
            cited_artifacts=cited_artifacts,
        )
        attr = attribute_stage_flags(str(art.a), flags)
        attributed.append((str(art.a), art.source, attr))

    return _aggregate_attributions(attributed)


def trace_hot_topics_t0(
    v1_records: Sequence[V1HindsightRecord],
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    since_ms: int = 0,
    limit: int = 1000,
) -> list[dict[str, object]]:
    """Trace T+3d/7d hot topics back to T+0d raw survival in V1 vs V2."""
    v1_groups: dict[str, list[V1HindsightRecord]] = defaultdict(list)
    for rec in v1_records:
        key = rec.topic_hint.strip() or (rec.event_ids[0] if rec.event_ids else "")
        if key:
            v1_groups[key].append(rec)

    topics = radar_store.list_topics(limit=10000)
    issues = radar_store.list_issues(limit=200)
    published_tids = {card.tid for issue in issues for card in issue.cards}

    v2_by_subject: dict[str, dict[str, int]] = {}
    obs_only_fn = getattr(derived_store, "list_topic_observations_only", None)
    if callable(obs_only_fn) and topics:
        topic_obs_map = obs_only_fn([t.tid for t in topics])
        for topic in topics:
            obs_tuple = topic_obs_map.get(topic.tid, ())
            if not obs_tuple:
                continue
            t0_cutoff = topic.opened_ms + DAY_MS
            t0_count = sum(1 for obs in obs_tuple if obs.created_ms <= t0_cutoff)
            v2_by_subject[topic.subject] = {
                "tid": topic.tid,
                "v2_total_obs": len(obs_tuple),
                "v2_t0_obs": t0_count,
                "v2_published": 1 if topic.tid in published_tids else 0,
            }
    else:
        for topic in topics:
            members = derived_store.get_topic_observations(topic.tid)
            if not members:
                continue
            t0_cutoff = topic.opened_ms + DAY_MS
            t0_count = sum(1 for seg, _obs in members if seg.posted_ms is not None and seg.posted_ms <= t0_cutoff)
            v2_by_subject[topic.subject] = {
                "tid": topic.tid,
                "v2_total_obs": len(members),
                "v2_t0_obs": t0_count,
                "v2_published": 1 if topic.tid in published_tids else 0,
            }

    traceback: list[dict[str, object]] = []
    seen_subjects: set[str] = set()
    for subject, recs in sorted(v1_groups.items(), key=lambda kv: len(kv[1]), reverse=True)[:15]:
        sources = {r.source for r in recs}
        if len(recs) < 2 and len(sources) < 2:
            continue
        seen_subjects.add(subject)
        t0_start = min(r.timestamp_ms for r in recs)
        t0_recs = [r for r in recs if r.timestamp_ms <= t0_start + DAY_MS]
        v1_t0_pub = sum(1 for r in t0_recs if attribute_v1_record(r)["published"])
        v2_info = v2_by_subject.get(subject, {})
        traceback.append({
            "topic": subject,
            "window": "T+3d/7d->T+0d",
            "v1_total_items": len(recs),
            "v1_t0_items": len(t0_recs),
            "v1_t0_published": v1_t0_pub,
            "v1_t0_missed": len(t0_recs) - v1_t0_pub,
            "v2_t0_observed": v2_info.get("v2_t0_obs", 0),
            "v2_published": bool(v2_info.get("v2_published", 0)),
        })

    for subject, v2_info in v2_by_subject.items():
        if subject in seen_subjects or len(traceback) >= 15:
            continue
        traceback.append({
            "topic": subject,
            "window": "T+3d/7d->T+0d",
            "v1_total_items": 0,
            "v1_t0_items": 0,
            "v1_t0_published": 0,
            "v1_t0_missed": 0,
            "v2_t0_observed": v2_info["v2_t0_obs"],
            "v2_published": bool(v2_info["v2_published"]),
        })
    return traceback


def compute_funnel_comparison(
    v1_records: Sequence[V1HindsightRecord],
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    since_ms: int = 0,
    limit: int = 1000,
) -> dict[str, object]:
    """Compute full V1 vs V2 7-stage funnel comparison and T+0d traceback."""
    v1_funnel = compute_v1_funnel(v1_records)
    v2_funnel = compute_v2_funnel(radar_store, derived_store, since_ms=since_ms, limit=limit)
    traceback = trace_hot_topics_t0(
        v1_records=v1_records,
        radar_store=radar_store,
        derived_store=derived_store,
        since_ms=since_ms,
        limit=limit,
    )
    return {
        "v1_funnel": v1_funnel,
        "v2_funnel": v2_funnel,
        "hot_topics_traceback": traceback,
    }
