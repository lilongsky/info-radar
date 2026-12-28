"""Usecase: lightweight full-stream Intent matching & 7-day Watch backfill (never triggers Read)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord, WatchSpec
from inforadar.contracts.observation import Observation
from inforadar.domain.preference import evaluate_watch_b0_b3, resolve_active_intents
from inforadar.domain.tokenizer import tokenize_query
from inforadar.ports.clock import ClockPort
from inforadar.ports.reader import IntentMatcherPort
from inforadar.ports.search import HybridSearchPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort

_MS_PER_DAY = 86_400_000


@dataclass(frozen=True)
class MatchReport:
    """Summary of full-stream matching or bounded 7-day Watch backfill."""

    observations_checked: int
    active_intents: int
    active_watches: int
    matches_recorded: int
    triggered_reread: bool = False  # Hard architectural lock: always False


def parse_watch_spec(record: IntentRecord) -> WatchSpec | None:
    """Parse a WatchSpec from an active WATCH IntentRecord."""
    if record.kind != IntentKind.WATCH or record.value is None or record.expires_ms is None:
        return None
    try:
        payload = json.loads(record.value)
    except json.JSONDecodeError:
        payload = {"query": record.value}
    if not isinstance(payload, dict):
        payload = {"query": str(payload)}
    return WatchSpec(
        target=record.target,
        query=str(payload.get("query") or record.target),
        required_terms=tuple(str(x) for x in payload.get("required_terms", ()) if x),
        required_specs=tuple(str(x) for x in payload.get("required_specs", ()) if x),
        forbidden_terms=tuple(str(x) for x in payload.get("forbidden_terms", ()) if x),
        expires_ms=record.expires_ms,
        created_ms=record.at_ms,
        backfill_days=int(payload.get("backfill_days", 7)),
    )


def _deterministic_match_rule(
    obs: Observation,
    intent: IntentRecord,
    now_ms: int,
) -> IntentMatch | None:
    if intent.value is None:
        return None
    try:
        payload = json.loads(intent.value)
    except json.JSONDecodeError:
        payload = {"keywords": [intent.value]}
    keywords = [str(k).lower() for k in payload.get("keywords", ()) if k] if isinstance(payload, dict) else []
    if not keywords:
        return None
    blob = " ".join(
        [
            *(f.subject + " " + f.claim for f in obs.facts),
            *(v.dispute + " " + v.position + " " + v.rationale for v in obs.voices),
            obs.alert.reason + " " + obs.alert.subject if obs.alert else "",
        ]
    ).lower()
    hits = tuple(kw for kw in keywords if kw in blob)
    if not hits:
        return None
    return IntentMatch(
        match_id=f"im-{intent.i or 0}-{obs.obs_id}",
        segment_id=obs.segment_id,
        obs_id=obs.obs_id,
        intent_i=intent.i,
        target=intent.target,
        kind=intent.kind,
        matched=True,
        score=min(1.0, len(hits) / max(1, len(keywords))),
        matched_terms=hits,
        rationale=f"matched keywords: {', '.join(hits)}",
        created_ms=now_ms,
    )


def _match_observation_batch(
    obs_batch: Sequence[Observation],
    rules: Sequence[IntentRecord],
    watches: Sequence[WatchSpec],
    matcher: IntentMatcherPort | None,
    now_ms: int,
) -> list[IntentMatch]:
    matches: list[IntentMatch] = []
    for obs in obs_batch:
        if matcher is not None:
            matches.extend(matcher.match(obs, rules, watches))
            continue
        for rule in rules:
            m = _deterministic_match_rule(obs, rule, now_ms)
            if m is not None:
                matches.append(m)
        if watches:
            obs_text = " ".join(
                [
                    *(f.claim + " " + f.quote for f in obs.facts),
                    *(v.rationale + " " + v.quote for v in obs.voices),
                ]
            )
            for watch in watches:
                wm = evaluate_watch_b0_b3(watch, obs, obs_text, now_ms)
                if wm.matched or wm.unknown_specs:
                    matches.append(wm)
    return matches


def match_observations(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    clock: ClockPort,
    observations: Sequence[Observation] | None = None,
    matcher: IntentMatcherPort | None = None,
    owner: str = "user",
    since_ms: int = 0,
) -> MatchReport:
    """Run lightweight full-stream intent matching on Observations without calling BlindRead."""
    now_ms = clock.now_ms()
    raw_intents = radar_store.load_active_intents(owner=owner, now_ms=now_ms)
    active_intents = resolve_active_intents(raw_intents, now_ms)
    watches = [w for w in (parse_watch_spec(r) for r in active_intents) if w is not None]
    rules = [r for r in active_intents if r.kind != IntentKind.WATCH]

    checked = 0
    recorded = 0
    if observations is not None:
        checked = len(observations)
        matches = _match_observation_batch(observations, rules, watches, matcher, now_ms)
        if matches:
            derived_store.save_intent_matches(matches)
            recorded = len(matches)
    else:
        page_fn = getattr(derived_store, "list_recent_observations_page", None)
        if callable(page_fn):
            before_ms: int | None = None
            before_id = ""
            page_size = 500
            while True:
                page = list(page_fn(since_ms=since_ms, before_ms=before_ms, before_obs_id=before_id, limit=page_size))
                if not page:
                    break
                checked += len(page)
                matches = _match_observation_batch(page, rules, watches, matcher, now_ms)
                if matches:
                    derived_store.save_intent_matches(matches)
                    recorded += len(matches)
                if len(page) < page_size:
                    break
                last = page[-1]
                if before_ms == last.created_ms and before_id == last.obs_id:
                    break
                before_ms, before_id = last.created_ms, last.obs_id
        else:
            obs_list = list(derived_store.list_recent_observations(since_ms=since_ms, limit=20000))
            checked = len(obs_list)
            matches = _match_observation_batch(obs_list, rules, watches, matcher, now_ms)
            if matches:
                derived_store.save_intent_matches(matches)
                recorded = len(matches)

    return MatchReport(
        observations_checked=checked,
        active_intents=len(active_intents),
        active_watches=len(watches),
        matches_recorded=recorded,
        triggered_reread=False,
    )


def append_intent_and_backfill_watch(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    clock: ClockPort,
    config: RuntimeConfig,
    record: IntentRecord,
    hybrid_search: HybridSearchPort | None = None,
) -> MatchReport:
    """Append user intent and run 7-day local Observation+FTS5+vector Watch backfill.

    Architectural hard lock: intent updates NEVER trigger BlindRead.
    """
    saved = radar_store.append_intent(record)
    now_ms = clock.now_ms()
    if saved.kind != IntentKind.WATCH:
        return MatchReport(
            observations_checked=0,
            active_intents=1,
            active_watches=0,
            matches_recorded=0,
            triggered_reread=False,
        )

    watch = parse_watch_spec(saved)
    if watch is None:
        return MatchReport(
            observations_checked=0,
            active_intents=1,
            active_watches=0,
            matches_recorded=0,
            triggered_reread=False,
        )

    backfill_days = min(watch.backfill_days, config.watch_default_backfill_days or 7)
    since_ms = max(0, now_ms - backfill_days * _MS_PER_DAY)

    # First query local FTS5 / HybridSearch for candidate artifact_a IDs, then existing Observations.
    candidate_obs: dict[str, Observation] = {}
    if hybrid_search is not None:
        try:
            for art_a, _ in hybrid_search.search(watch.query, limit=30, now_ms=now_ms):
                segs = derived_store.get_segments_for_artifact(art_a)
                for obs in derived_store.list_observations_for_segments([s.segment_id for s in segs]):
                    candidate_obs[obs.obs_id] = obs
        except Exception:
            pass

    q_tokens = tokenize_query(watch.query)
    if q_tokens:
        for _doc, art_a, _score in derived_store.search_fts(q_tokens, limit=30):
            segs = derived_store.get_segments_for_artifact(art_a)
            for obs in derived_store.list_observations_for_segments([s.segment_id for s in segs]):
                candidate_obs[obs.obs_id] = obs

    if not candidate_obs:
        for obs in derived_store.list_recent_observations(since_ms=since_ms, limit=500):
            candidate_obs[obs.obs_id] = obs

    return match_observations(
        radar_store=radar_store,
        derived_store=derived_store,
        clock=clock,
        observations=list(candidate_obs.values()),
        owner=saved.owner,
        since_ms=since_ms,
    )
