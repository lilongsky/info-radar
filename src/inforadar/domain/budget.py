"""Micro-USD budget circuit breaker, 3-strike quarantine, coverage & sentinel checks."""

from __future__ import annotations

from collections.abc import Sequence

from inforadar.contracts.config import BudgetDecision, PlanEstimate, RuntimeConfig
from inforadar.contracts.coverage import QuarantineState, SentinelSnapshot, SourceCoverage


def evaluate_budget(
    spent_usd_micro: int,
    estimated_usd_micro: int,
    config: RuntimeConfig,
    for_backfill: bool = False,
    is_experiment: bool = False,
    is_publish_reserve: bool = False,
) -> BudgetDecision:
    """Enforce daily micro-USD budget gates: <=80% normal, 80-100% no backfill, >=100% reserve/light."""
    limit = config.daily_budget_usd_micro
    if limit is None:
        return BudgetDecision(
            allowed=True,
            degrade_to_light=False,
            allow_backfill=True,
            spent_usd_micro=spent_usd_micro,
            daily_limit_usd_micro=0,
            usage_pct=0.0,
            reason="unlimited daily budget",
        )
    if limit <= 0:
        return BudgetDecision(
            allowed=False,
            degrade_to_light=True,
            allow_backfill=False,
            spent_usd_micro=spent_usd_micro,
            daily_limit_usd_micro=limit,
            usage_pct=100.0,
            reason="daily budget limit is 0; deterministic light fallback only",
        )

    projected = spent_usd_micro + max(0, estimated_usd_micro)
    current_pct = (spent_usd_micro / limit) * 100.0
    projected_pct = (projected / limit) * 100.0
    effective_pct = max(current_pct, projected_pct)

    if current_pct >= 100.0 or projected > limit:
        if is_publish_reserve and current_pct < 100.0:
            return BudgetDecision(
                allowed=True,
                degrade_to_light=False,
                allow_backfill=False,
                spent_usd_micro=spent_usd_micro,
                daily_limit_usd_micro=limit,
                usage_pct=effective_pct,
                reason="publish reserve pool allowed",
            )
        return BudgetDecision(
            allowed=is_publish_reserve and spent_usd_micro <= limit,
            degrade_to_light=True,
            allow_backfill=False,
            spent_usd_micro=spent_usd_micro,
            daily_limit_usd_micro=limit,
            usage_pct=effective_pct,
            reason="daily budget >= 100%; degraded to publish reserve / deterministic light fallback",
        )

    if current_pct >= config.budget_warn_pct or projected_pct >= config.budget_warn_pct:
        blocked = for_backfill or is_experiment
        return BudgetDecision(
            allowed=not blocked,
            degrade_to_light=False,
            allow_backfill=False,
            spent_usd_micro=spent_usd_micro,
            daily_limit_usd_micro=limit,
            usage_pct=effective_pct,
            reason=(
                "budget 80-100%: backfill and experiments stopped"
                if blocked
                else "budget 80-100%: live pipeline allowed without backfill"
            ),
        )

    return BudgetDecision(
        allowed=True,
        degrade_to_light=False,
        allow_backfill=True,
        spent_usd_micro=spent_usd_micro,
        daily_limit_usd_micro=limit,
        usage_pct=effective_pct,
        reason="within normal budget (<= 80%)",
    )


def compute_plan_estimate(
    cache_misses: int,
    config: RuntimeConfig,
    expected_cost_per_batch_micro: int,
    worst_case_cost_per_batch_micro: int,
    current_spent_micro: int = 0,
) -> PlanEstimate:
    """Compute deterministic preflight cost bounds for `radar plan`."""
    batches = (cache_misses + config.batch_segments - 1) // config.batch_segments if cache_misses > 0 else 0
    expected = batches * max(0, expected_cost_per_batch_micro)
    worst = batches * max(0, worst_case_cost_per_batch_micro)
    if config.daily_budget_usd_micro is None:
        within = True
        reason = "unlimited daily budget"
    else:
        within = (current_spent_micro + worst) <= config.daily_budget_usd_micro
        reason = "within budget" if within else (
            f"worst case {current_spent_micro + worst} exceeds daily limit {config.daily_budget_usd_micro}"
        )
    return PlanEstimate(
        cache_misses=cache_misses,
        batches=batches,
        expected_usd_micro=expected,
        worst_case_usd_micro=worst,
        within_budget=within,
        reason=reason,
    )


def apply_quarantine_strike(
    previous: QuarantineState | None,
    key: str,
    error: str,
    now_ms: int,
    max_strikes: int = 3,
) -> QuarantineState:
    """Apply 3-strike quarantine rule to a repeatedly failing bad input or stream."""
    strikes = (previous.strikes if previous is not None else 0) + 1
    quarantined = strikes >= max_strikes
    q_ms = (
        previous.quarantined_ms
        if previous is not None and previous.quarantined_ms is not None
        else (now_ms if quarantined else None)
    )
    return QuarantineState(
        key=key,
        strikes=strikes,
        last_error=error,
        quarantined_ms=q_ms,
        is_quarantined=quarantined,
    )


def detect_silent_undercollection(
    recent_windows: Sequence[SourceCoverage],
    config: RuntimeConfig,
    baseline_comment_rate: float | None = None,
    baseline_subtitle_rate: float | None = None,
    baseline_ocr_rate: float | None = None,
) -> tuple[bool, tuple[str, ...]]:
    """Detect silent undercollection (<30% of 28d median for 2 windows or structural drops)."""
    alerts: list[str] = []
    ratio_limit = config.undercollection_drop_ratio

    if len(recent_windows) >= 2:
        w1, w2 = recent_windows[-2], recent_windows[-1]
        if (
            w1.expected_median > 0
            and w2.expected_median > 0
            and (w1.collected_count / w1.expected_median) < ratio_limit
            and (w2.collected_count / w2.expected_median) < ratio_limit
        ):
            alerts.append(
                f"{w2.source}: 2 consecutive windows < {ratio_limit:.0%} of 28d median"
            )

    if recent_windows:
        latest = recent_windows[-1]
        if latest.collected_count > 0:
            _check_rate_drop(
                alerts, latest.source, "comment_nonempty_rate", latest.comment_nonempty_rate, baseline_comment_rate, ratio_limit
            )
            _check_rate_drop(
                alerts, latest.source, "subtitle_rate", latest.subtitle_rate, baseline_subtitle_rate, ratio_limit
            )
            _check_rate_drop(
                alerts, latest.source, "ocr_nonempty_rate", latest.ocr_nonempty_rate, baseline_ocr_rate, ratio_limit
            )

    return bool(alerts), tuple(alerts)


def _check_rate_drop(
    alerts: list[str],
    source: str,
    metric_name: str,
    current_rate: float | None,
    baseline_rate: float | None,
    ratio_limit: float,
) -> None:
    if current_rate is None:
        return
    if baseline_rate is not None and baseline_rate > 0:
        if (current_rate / baseline_rate) < ratio_limit:
            alerts.append(
                f"{source}: {metric_name} dropped to {current_rate:.2f} vs baseline {baseline_rate:.2f}"
            )
    elif current_rate == 0.0:
        alerts.append(f"{source}: {metric_name} dropped to 0.00")


def detect_model_degradation(
    current: SentinelSnapshot,
    baseline_14d: SentinelSnapshot,
    config: RuntimeConfig,
) -> SentinelSnapshot:
    """Detect >=30% silent model degradation drift across 4 structural output metrics."""
    threshold = config.sentinel_drift_ratio
    drifts: list[str] = []
    checks = (
        ("voices_per_1k_segments", current.voices_per_1k_segments, baseline_14d.voices_per_1k_segments),
        ("rebuttal_ratio", current.rebuttal_ratio, baseline_14d.rebuttal_ratio),
        ("multi_speaker_retention", current.multi_speaker_retention, baseline_14d.multi_speaker_retention),
        ("unknown_ratio", current.unknown_ratio, baseline_14d.unknown_ratio),
    )
    for name, cur_val, base_val in checks:
        if base_val <= 0:
            continue
        rel_diff = abs(cur_val - base_val) / base_val
        if rel_diff >= threshold:
            drifts.append(f"{name} drifted {rel_diff:.1%} ({cur_val:.3f} vs {base_val:.3f})")

    if drifts:
        return current.model_copy(
            update={"drift_detected": True, "reason": "; ".join(drifts)}
        )
    return current.model_copy(update={"drift_detected": False, "reason": "within 14d baseline"})
