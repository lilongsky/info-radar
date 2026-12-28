"""Usecase: dry-run cost estimator (`radar plan`) with hard budget refusal."""

from __future__ import annotations

import time

from inforadar.contracts.artifact import ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import PlanEstimate, RuntimeConfig
from inforadar.domain.admission import segment_artifact
from inforadar.domain.budget import compute_plan_estimate
from inforadar.ports.clock import ClockPort
from inforadar.ports.store import DerivedStorePort, OpsStorePort, RadarStorePort

DEFAULT_EXPECTED_USD_MICRO_PER_SEGMENT = 30
DEFAULT_WORST_CASE_USD_MICRO_PER_BATCH = 250


class BudgetExceededError(RuntimeError):
    """Raised when estimated execution cost exceeds daily budget (no --force bypass)."""


def _day_key_from_ms(now_ms: int) -> str:
    t = time.gmtime(now_ms / 1000.0)
    return f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"


def _count_misses_for_segments(derived_store: DerivedStorePort, seg_ids: list[str]) -> int:
    if not seg_ids:
        return 0
    batch_fn = getattr(derived_store, "list_existing_observation_segment_ids", None)
    if callable(batch_fn):
        existing = set(batch_fn(seg_ids))
        return sum(1 for sid in seg_ids if sid not in existing)
    return sum(1 for sid in seg_ids if not derived_store.has_any_observation(sid))


def estimate_plan(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    ops_store: OpsStorePort,
    clock: ClockPort,
    config: RuntimeConfig,
    segments: list[Segment] | None = None,
    since_known_ms: int = 0,
    expected_per_segment_usd_micro: int = DEFAULT_EXPECTED_USD_MICRO_PER_SEGMENT,
    worst_per_batch_usd_micro: int = DEFAULT_WORST_CASE_USD_MICRO_PER_BATCH,
) -> PlanEstimate:
    """Compute cache misses, batch count, expected/worst-case micro-USD, and budget check."""
    if segments is not None:
        cache_misses = _count_misses_for_segments(
            derived_store, [s.segment_id for s in segments if s.scope != ArtifactScope.LOCAL]
        )
    else:
        cache_misses = 0
        headers_fn = getattr(radar_store, "list_hot_artifact_headers_page", None)
        if callable(headers_fn):
            cursor_ms, cursor_a = since_known_ms, 0
            page_size = 1000
            while True:
                page = list(headers_fn(since_known_ms=cursor_ms, after_a=cursor_a, limit=page_size))
                if not page:
                    break
                page_seg_ids: list[str] = []
                for art_a, _known_ms, scope_str in page:
                    if scope_str == ArtifactScope.LOCAL.value:
                        continue
                    segs = derived_store.get_segments_for_artifact(art_a)
                    if not segs:
                        art = radar_store.get_artifact(art_a)
                        if art is not None and art.body is not None and art.scope != ArtifactScope.LOCAL:
                            segs = segment_artifact(art, max_segment_chars=config.max_segment_chars)
                    page_seg_ids.extend(s.segment_id for s in segs if s.scope != ArtifactScope.LOCAL)
                cache_misses += _count_misses_for_segments(derived_store, page_seg_ids)
                if len(page) < page_size:
                    break
                last_a, last_ms, _ = page[-1]
                if last_ms == cursor_ms and last_a <= cursor_a:
                    break
                cursor_ms, cursor_a = last_ms, last_a
        else:
            page_seg_ids = []
            for art in radar_store.list_artifacts(since_known_ms=since_known_ms, limit=5000):
                if art.a is None or art.scope == ArtifactScope.LOCAL or art.storage != StorageTier.HOT:
                    continue
                segs = derived_store.get_segments_for_artifact(art.a)
                if not segs and art.body is not None:
                    segs = segment_artifact(art, max_segment_chars=config.max_segment_chars)
                page_seg_ids.extend(s.segment_id for s in segs if s.scope != ArtifactScope.LOCAL)
            cache_misses = _count_misses_for_segments(derived_store, page_seg_ids)

    day = _day_key_from_ms(clock.now_ms())
    spent_today = ops_store.get_daily_spend_usd_micro(day)
    return compute_plan_estimate(
        cache_misses=cache_misses,
        config=config,
        expected_cost_per_batch_micro=expected_per_segment_usd_micro * config.batch_segments,
        worst_case_cost_per_batch_micro=worst_per_batch_usd_micro,
        current_spent_micro=spent_today,
    )


def require_plan_within_budget(plan: PlanEstimate) -> PlanEstimate:
    """Enforce hard budget gate (never bypassable)."""
    if not plan.within_budget:
        raise BudgetExceededError(plan.reason)
    return plan
