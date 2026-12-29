"""Job orchestration and runtime service container for CLI and HTTP entrypoints."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import PlanEstimate, RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, IssueKind
from inforadar.contracts.observation import Observation
from inforadar.entrypoints.jobs_ops import import_v1_intents, run_ask_query  # noqa: F401
from inforadar.entrypoints.sync_progress import write_sync_progress
from inforadar.usecases.compose import compose_issues_for_modes, extract_alert_history, is_critical_alert_obs, topic_needs_alert
from inforadar.usecases.discover import discover_topics
from inforadar.usecases.ingest import ingest_artifacts_direct
from inforadar.usecases.maintain import rebuild_derived_from_ledger, summarize_coverage_snapshot
from inforadar.usecases.match import append_intent_and_backfill_watch, match_observations
from inforadar.usecases.plan import estimate_plan
from inforadar.usecases.publish import build_one_line_receipt_issue, dispatch_outbox, publish_issue_atomic
from inforadar.usecases.read import run_blind_read


class MutableReplayClock:
    """Deterministic ClockPort-compatible clock for offline multi-day replay."""

    def __init__(self, initial_ms: int = 0) -> None:
        self._now_ms = int(initial_ms)

    def set_ms(self, ts_ms: int) -> None:
        self._now_ms = int(ts_ms)

    def now_ms(self) -> int:
        return self._now_ms


@dataclass
class AppRuntime:
    """Injected handles wired by bootstrap (keeps entrypoints free of adapter imports)."""

    env: str
    data_root: Path
    web_root: Path
    config: RuntimeConfig
    radar_store: Any
    derived_store: Any
    ops_store: Any
    object_store: Any
    clock: Any
    reader: Any
    synthesizer: Any
    delivery: Any
    hybrid_search: Any
    budget: Any
    init_fn: Callable[[], dict[str, Any]]
    bridge_v1_fn: Callable[[str, int, int], dict[str, Any]]
    rebuild_derived_fn: Callable[[], int]
    restore_drill_fn: Callable[[str | None], dict[str, Any]]
    erase_fn: Callable[[int, str, str, str], dict[str, Any]]
    hindsight_fn: Callable[[str | None, int, int, str | None], dict[str, Any]]
    wal_checkpoint_fn: Callable[[], tuple[int, int, int]] | None = None
    close_fn: Callable[[], None] | None = None
    vector_store: Any = None
    vector_indexer: Any = None
    write_lock: Any = None
    ask_options_fn: Callable[[], dict[str, Any]] | None = None
    backup_fn: Callable[[], dict[str, Any]] | None = None
    index_vectors_fn: Callable[[int], dict[str, Any]] | None = None
    maintain_fn: Callable[[], dict[str, Any]] | None = None
    web_search: Any = None
    source_config_store: Any = None
    native_collectors: dict[str, Any] | None = None
    v1_config_importer: Any = None
    bilibili_auth: Any = None
    telegram_auth: Any = None
    xhs_service: Any = None
    wechat_mp_health_fn: Callable[[], dict[str, Any]] | None = None


class _LocalDeterministicReader:
    """Pure local reader stub used when --deterministic or budget rejected."""

    def __init__(self, clock: Any) -> None:
        self._clock = clock

    def read(self, segments: Sequence[Any], glossary: Mapping[str, str]) -> Sequence[Observation]:
        now_ms = self._clock.now_ms()
        return tuple(
            Observation(
                obs_id=f"obs-det-{s.segment_id}", segment_id=s.segment_id, segment_digest=s.digest,
                cache_key=hashlib.sha256(f"{s.digest}|local-deterministic|det-v1".encode()).hexdigest(),
                reader_model="local-deterministic", prompt_ver="det-v1", glossary_ver="det-v1",
                unknowns=("deterministic_mode",), created_ms=now_ms,
            )
            for s in segments
        )


def _is_cloud_reader(reader: Any) -> bool:
    if getattr(reader, "owns_budget", False):
        return True
    return getattr(reader, "_offline", True) is False and getattr(reader, "_client", None) is not None


def _local_day_and_hour(now_ms: int, tz_offset_hours: int) -> tuple[str, int]:
    t = time.gmtime((now_ms + tz_offset_hours * 3_600_000) / 1000.0)
    return f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}", t.tm_hour


def _due_digest_slots(slot_day: str, local_hour: int, existing_ids: set[str], config: RuntimeConfig) -> set[str]:
    due: set[str] = set()
    modes = set(config.cadence_modes)
    if CadenceMode.MODE_A.value in modes:
        slot = f"{slot_day}-mode_a-pm"
        if slot not in existing_ids and local_hour >= config.digest_pm_hour:
            due.add(slot)
    if CadenceMode.MODE_B.value in modes:
        am_slot, pm_slot = f"{slot_day}-mode_b-am", f"{slot_day}-mode_b-pm"
        if am_slot not in existing_ids and local_hour >= config.digest_am_hour:
            due.add(am_slot)
        if pm_slot not in existing_ids and local_hour >= config.digest_pm_hour:
            due.add(pm_slot)
    return due


def _expected_digest_slots(slot_day: str, modes: Sequence[str]) -> set[str]:
    slots: set[str] = set()
    if CadenceMode.MODE_A.value in modes:
        slots.add(f"{slot_day}-mode_a-pm")
    if CadenceMode.MODE_B.value in modes:
        slots.update((f"{slot_day}-mode_b-am", f"{slot_day}-mode_b-pm"))
    return slots


def _has_unissued_critical_alert(rt: AppRuntime, slot_day: str, existing_summaries: Sequence[Any]) -> bool:
    if not bool(getattr(rt.config, "enable_daytime_alerts", False)):
        return False
    if CadenceMode.MODE_A.value not in rt.config.cadence_modes:
        return False
    list_recent = getattr(rt.derived_store, "list_recent_observations", None) or getattr(rt.derived_store, "list_recent_observations_page", None)
    if not callable(list_recent):
        return False
    cutoff_ms = max(0, rt.clock.now_ms() - 86_400_000)
    latest_by_seg: dict[str, Observation] = {}
    for obs in list_recent(since_ms=cutoff_ms, limit=10000):
        prev = latest_by_seg.get(obs.segment_id)
        if prev is None or (obs.created_ms, obs.obs_id) > (prev.created_ms, prev.obs_id):
            latest_by_seg[obs.segment_id] = obs
    crit_by_seg = {sid: o for sid, o in latest_by_seg.items() if is_critical_alert_obs(o)}
    if not crit_by_seg:
        return False
    alert_issues = [
        full for item in existing_summaries if (isinstance(item, str) or getattr(item, "kind", None) == IssueKind.ALERT)
        and (full := (item if hasattr(item, "cards") else rt.radar_store.get_issue(item if isinstance(item, str) else item.id))) is not None
    ]
    today_tids, by_tid, by_art = extract_alert_history(alert_issues, slot_day, int(getattr(rt.config, "tz_offset_hours", 0)))
    if len(today_tids) >= max(1, int(getattr(rt.config, "max_alert_cards_per_issue", 12))):
        return False
    seg_art_fn = getattr(rt.derived_store, "get_segment_artifact_map", None)
    seg_to_art = seg_art_fn(list(crit_by_seg)) if callable(seg_art_fn) else {}
    pending_segs = {sid: o for sid, o in crit_by_seg.items() if not ((a := seg_to_art.get(sid, 0)) > 0 and o.created_ms <= by_art.get(a, -1))}
    if not pending_segs:
        return False
    topics = rt.radar_store.list_topics(limit=10000)
    obs_only_fn = getattr(rt.derived_store, "list_topic_observations_only", None)
    topic_obs_map = obs_only_fn([t.tid for t in topics]) if (callable(obs_only_fn) and topics) else None
    clustered_segs: set[str] = set()
    for topic in topics:
        t_obs = topic_obs_map.get(topic.tid, ()) if topic_obs_map is not None else [o for _, o in rt.derived_store.get_topic_observations(topic.tid)]
        clustered_segs.update(o.segment_id for o in t_obs if o.segment_id in pending_segs)
        if topic_needs_alert(topic.tid, t_obs, today_tids, by_tid, min_created_ms=cutoff_ms, prior_alert_at_by_art=by_art, seg_to_art=seg_to_art):
            return True
    return bool(set(pending_segs) - clustered_segs)


def run_cycle(
    rt: AppRuntime, *, day_label: str | None = None, deterministic_only: bool = False,
    glossary: Mapping[str, str] | None = None, outbox_dests: Sequence[str] = ("local_web",),
    respect_schedule: bool = False, force_publish: bool = False,
    progress_root: Path | None = None, emit_progress: bool = False, started_ms: int | None = None,
) -> dict[str, Any]:
    """Execute one bounded Read -> Match -> Discover -> Compose -> Publish -> Dispatch cycle."""
    now_ms = rt.clock.now_ms()
    run_started_ms = int(started_ms if started_ms is not None else now_ms)
    eff_root = progress_root if progress_root is not None else (rt.data_root if emit_progress else None)
    def _prog(stage: str, label: str, detail: str = "", done: int = 0, total: int = 0) -> None:
        if eff_root is not None:
            write_sync_progress(eff_root, active=True, stage=stage, label=label, detail=detail, done=done, total=total, started_ms=run_started_ms, now_ms=rt.clock.now_ms())
    local_day, local_hour = _local_day_and_hour(now_ms, int(getattr(rt.config, "tz_offset_hours", 0)))
    slot_day = day_label or local_day
    summaries_fn = getattr(rt.radar_store, "list_issue_summaries", None)
    existing_summaries = list(summaries_fn(limit=500) if callable(summaries_fn) else rt.radar_store.list_issues(limit=500))
    existing_ids_set = {s.id for s in existing_summaries}
    due_digests = _due_digest_slots(slot_day, local_hour, existing_ids_set, rt.config) if (respect_schedule and not force_publish) else set()
    read_only_when_due = bool(getattr(rt.config, "read_only_when_due", True))
    alerts_on = bool(getattr(rt.config, "enable_daytime_alerts", False))
    if respect_schedule and not force_publish and read_only_when_due and not alerts_on and not due_digests:
        dispatch_rep = dispatch_outbox(rt.radar_store, rt.delivery, rt.clock, env=rt.config.env)
        return {"day_label": slot_day, "plan_within_budget": True, "degraded_to_deterministic": deterministic_only, "observations_saved": 0, "failed_batches": 0, "local_skipped_cloud": 0, "matches_recorded": 0, "topics_active": 0, "published_issues": [], "dispatched_sent": dispatch_rep.sent, "skipped_before_read": True, "skipped_redundant_cycle": True, "budget_halted": False}
    plan: PlanEstimate = estimate_plan(rt.radar_store, rt.derived_store, rt.ops_store, rt.clock, rt.config)
    budget_exhausted = not plan.within_budget
    use_deterministic = deterministic_only or budget_exhausted
    if budget_exhausted and not deterministic_only:
        read_rep: Any = type("_BudgetSkipResult", (), {"observations_saved": 0, "failed_batches": 0, "local_skipped_cloud": 0, "budget_halted": True})()
    else:
        effective_reader = _LocalDeterministicReader(rt.clock) if (deterministic_only and _is_cloud_reader(rt.reader)) else rt.reader
        vec_indexer = getattr(rt, "vector_indexer", None)
        vector_sink = vec_indexer.index_observations if (vec_indexer is not None and not use_deterministic and callable(getattr(vec_indexer, "index_observations", None))) else None
        on_read_prog = (lambda d, t, s: _prog("reading", "盲读提取中", f"{d}/{t} 批（新增 {s} 条观察）", done=d, total=t)) if eff_root is not None else None
        if eff_root is not None:
            _prog("reading", "盲读提取中", "准备待读取片段")
        read_rep = run_blind_read(radar_store=rt.radar_store, derived_store=rt.derived_store, reader=effective_reader, clock=rt.clock, config=rt.config, glossary=glossary, limit=int(getattr(rt.config, "blind_read_cycle_limit", 10000)), budget=rt.budget, vector_sink=vector_sink, on_progress=on_read_prog)
    failed_batches = int(getattr(read_rep, "failed_batches", 0) or 0)
    _prog("matching_indexing", "匹配与索引中", "更新意图匹配与专题索引")
    match_rep = match_observations(rt.radar_store, rt.derived_store, rt.clock)
    if force_publish:
        allowed_digest_slots: set[str] | None = None
        need_work = True
    elif respect_schedule:
        allowed_digest_slots = due_digests
        need_work = bool(due_digests) or _has_unissued_critical_alert(rt, slot_day, existing_summaries)
    else:
        expected_slots = _expected_digest_slots(slot_day, rt.config.cadence_modes)
        allowed_digest_slots = None
        need_work = not (read_rep.observations_saved == 0 and expected_slots and expected_slots.issubset(existing_ids_set) and not _has_unissued_critical_alert(rt, slot_day, existing_summaries))
    if not need_work:
        dispatch_rep = dispatch_outbox(rt.radar_store, rt.delivery, rt.clock, env=rt.config.env)
        return {"day_label": slot_day, "plan_within_budget": plan.within_budget, "degraded_to_deterministic": use_deterministic, "observations_saved": read_rep.observations_saved, "failed_batches": failed_batches, "local_skipped_cloud": read_rep.local_skipped_cloud, "matches_recorded": match_rep.matches_recorded, "topics_active": 0, "published_issues": [], "dispatched_sent": dispatch_rep.sent, "skipped_redundant_cycle": True, "budget_halted": bool(getattr(read_rep, "budget_halted", False))}
    _prog("composing", "撰写刊物中", f"发现专题并合成 {slot_day} 刊物")
    disc_rep = discover_topics(rt.radar_store, rt.derived_store, rt.clock, rt.config, discoverer=None if use_deterministic else rt.reader)
    dist_sources_fn = getattr(rt.radar_store, "list_distinct_sources", None)
    sources_seen = list(dist_sources_fn()) if callable(dist_sources_fn) else sorted({a.source for a in rt.radar_store.list_artifacts(limit=5000)})
    cov_list = summarize_coverage_snapshot(rt.ops_store, rt.clock, sources_seen or ["v1_bridge"])
    overall = CoverageStatus.COMPLETE if cov_list and all(s.status == CoverageStatus.COMPLETE for s in cov_list) else CoverageStatus.PARTIAL
    receipt = "全源采集正常" if overall == CoverageStatus.COMPLETE else "部分来源数据采集受限（已在卡尾注明）"
    if getattr(read_rep, "budget_halted", False) or budget_exhausted:
        overall, receipt = CoverageStatus.DEGRADED, "预算达到熔断上限，已跳过新增云端读取并降级出刊"
    elif failed_batches > 0:
        overall, receipt = CoverageStatus.PARTIAL, f"部分批次读取失败（failed_batches={failed_batches}），已按部分覆盖出刊"
    coverage = CoverageSnapshot(captured_ms=now_ms, overall_status=overall, sources=cov_list, receipt_line=receipt)
    if day_label is None:
        slot_day, _ = _local_day_and_hour(rt.clock.now_ms(), int(getattr(rt.config, "tz_offset_hours", 0)))
    try:
        bundles = compose_issues_for_modes(topics=disc_rep.active_topics, radar_store=rt.radar_store, derived_store=rt.derived_store, clock=rt.clock, config=rt.config, coverage=coverage, day_label=slot_day, synthesizer=None if use_deterministic else rt.synthesizer, deterministic_only=use_deterministic, allowed_digest_slots=allowed_digest_slots, existing_issue_ids=existing_ids_set, force_publish=force_publish)
    except Exception as exc:
        a_max, i_max = rt.radar_store.max_watermarks()
        bundles = [build_one_line_receipt_issue(f"{slot_day}-{mode}-receipt", now_ms, a_max, i_max, coverage, str(exc)[:120], CadenceMode(mode)) for mode in rt.config.cadence_modes]
    published_ids = [publish_issue_atomic(rt.radar_store, topics, issue, outbox_dests=outbox_dests).id for topics, issue in bundles]
    dispatch_rep = dispatch_outbox(rt.radar_store, rt.delivery, rt.clock, env=rt.config.env)
    return {"day_label": slot_day, "plan_within_budget": plan.within_budget, "degraded_to_deterministic": use_deterministic, "observations_saved": read_rep.observations_saved, "failed_batches": failed_batches, "local_skipped_cloud": read_rep.local_skipped_cloud, "matches_recorded": match_rep.matches_recorded, "topics_active": len(disc_rep.active_topics), "published_issues": published_ids, "dispatched_sent": dispatch_rep.sent, "budget_halted": bool(getattr(read_rep, "budget_halted", False))}


def run_offline_replay(rt: AppRuntime, fixture_path: Path, *, deterministic_only: bool = True) -> dict[str, Any]:
    """Run deterministic multi-day offline replay with zero network access."""
    data = json.loads(Path(fixture_path).read_text(encoding="utf-8"))
    glossary = {str(k): str(v) for k, v in (data.get("glossary") or {}).items()}
    for raw_intent in data.get("intents") or ():
        rec = IntentRecord(owner=str(raw_intent.get("owner", "user")), target=str(raw_intent["target"]), kind=IntentKind(str(raw_intent["kind"])), at_ms=int(raw_intent["at_ms"]), expires_ms=int(raw_intent["expires_ms"]) if raw_intent.get("expires_ms") is not None else None, value=raw_intent.get("value"))
        if not [r for r in rt.radar_store.load_active_intents(rec.owner, rec.at_ms + 1) if r.target == rec.target and r.kind == rec.kind]:
            rt.radar_store.append_intent(rec)

    day_results: list[dict[str, Any]] = []
    for day_entry in data.get("days") or ():
        now_ms = int(day_entry["now_ms"])
        if hasattr(rt.clock, "set_ms"):
            rt.clock.set_ms(now_ms)
        envelopes: list[ArtifactEnvelope] = []
        for raw_art in day_entry.get("artifacts") or ():
            uid = str(raw_art["uid"])
            if rt.radar_store.get_artifact_by_uid(uid) is not None:
                continue
            envelopes.append(ArtifactEnvelope(
                uid=uid, source=str(raw_art["source"]), channel=str(raw_art["channel"]),
                native_id=str(raw_art["native_id"]), rev=int(raw_art.get("rev", 1)),
                posted_ms=int(raw_art["posted_ms"]) if raw_art.get("posted_ms") is not None else None,
                received_ms=int(raw_art["received_ms"]), known_ms=int(raw_art["known_ms"]),
                scope=ArtifactScope(str(raw_art["scope"])), storage=StorageTier.HOT,
                body=ArtifactBody.model_validate_json(json.dumps(raw_art["body"])),
            ))
        if envelopes:
            ingest_artifacts_direct(envelopes, rt.radar_store, rt.ops_store, rt.clock, rt.config, stream=f"replay-{day_entry['day']}", source_name=envelopes[0].source)
        for cov in day_entry.get("coverage") or ():
            rt.ops_store.record_source_health(SourceCoverage(
                source=str(cov["source"]), channel=str(cov.get("channel", "*")),
                status=CoverageStatus(str(cov["status"])), collected_count=int(cov["collected_count"]),
                expected_median=float(cov.get("expected_median", 0.0)),
                comment_nonempty_rate=cov.get("comment_nonempty_rate"),
                subtitle_rate=cov.get("subtitle_rate"), note=str(cov.get("note", "")),
            ), now_ms)
        day_results.append(run_cycle(rt, day_label=str(day_entry["day"]), deterministic_only=deterministic_only, glossary=glossary))
    return {"scenario": data.get("scenario", "replay"), "days": day_results}


def create_watch_intent(rt: AppRuntime, *, target: str, query: str, expires_days: int = 7, backfill_days: int | None = None) -> dict[str, Any]:
    """Validate Watch bounds BEFORE committing, then run bounded local backfill without BlindRead."""
    clean_target = (target or "").strip()
    clean_query = (query or "").strip()
    if not clean_target or not clean_query:
        raise ValueError("watch target and query must be non-empty")
    if int(expires_days) < 1:
        raise ValueError("expires_days must be >= 1")
    eff_backfill = min(7, int(expires_days)) if backfill_days is None else int(backfill_days)
    if eff_backfill < 0:
        raise ValueError("backfill_days must be >= 0")
    now_ms = rt.clock.now_ms()
    expires_ms = now_ms + int(expires_days) * 86_400_000
    required_terms = [t for t in re.split(r"[\s,，;；、]+", clean_query) if t]
    payload = json.dumps({"query": clean_query, "required_terms": required_terms, "backfill_days": min(7, eff_backfill)}, ensure_ascii=False)
    record = IntentRecord(owner="user", target=clean_target, kind=IntentKind.WATCH, at_ms=now_ms, expires_ms=expires_ms, value=payload)
    rep = append_intent_and_backfill_watch(rt.radar_store, rt.derived_store, rt.clock, rt.config, record, hybrid_search=rt.hybrid_search)
    return {"target": clean_target, "expires_ms": expires_ms, "matches_recorded": rep.matches_recorded, "triggered_reread": rep.triggered_reread}


def run_rebuild_derived(rt: AppRuntime) -> int:
    """Rebuild derived.sqlite schema and re-index from radar.sqlite."""
    rt.rebuild_derived_fn()
    return rebuild_derived_from_ledger(rt.radar_store, rt.derived_store, rt.clock)
