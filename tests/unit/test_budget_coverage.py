"""Unit tests for micro-USD budget breaker, quarantine, silent undercollection, sentinel."""

from __future__ import annotations

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SentinelSnapshot, SourceCoverage
from inforadar.domain.budget import (
    apply_quarantine_strike,
    compute_plan_estimate,
    detect_model_degradation,
    detect_silent_undercollection,
    evaluate_budget,
)


def test_budget_circuit_breaker_tiers() -> None:
    cfg = RuntimeConfig(daily_budget_usd_micro=1_000_000, budget_warn_pct=80, batch_segments=4)
    # <= 80% normal
    d_norm = evaluate_budget(500_000, 100_000, cfg, for_backfill=True)
    assert d_norm.allowed is True
    assert d_norm.allow_backfill is True
    assert d_norm.degrade_to_light is False

    # 80-100% stops backfill & experiments
    d_warn_bf = evaluate_budget(820_000, 10_000, cfg, for_backfill=True)
    assert d_warn_bf.allowed is False
    assert d_warn_bf.allow_backfill is False

    d_warn_live = evaluate_budget(820_000, 10_000, cfg, for_backfill=False)
    assert d_warn_live.allowed is True
    assert d_warn_live.allow_backfill is False

    # >= 100% degrades to deterministic light fallback unless publish reserve
    d_hard = evaluate_budget(1_000_000, 10_000, cfg)
    assert d_hard.allowed is False
    assert d_hard.degrade_to_light is True

    d_reserve = evaluate_budget(950_000, 80_000, cfg, is_publish_reserve=True)
    assert d_reserve.allowed is True

    plan = compute_plan_estimate(
        cache_misses=9,
        config=cfg,
        expected_cost_per_batch_micro=10_000,
        worst_case_cost_per_batch_micro=20_000,
        current_spent_micro=960_000,
    )
    assert plan.batches == 3
    assert plan.within_budget is False


def test_3_strike_quarantine_and_silent_undercollection() -> None:
    cfg = RuntimeConfig()
    q1 = apply_quarantine_strike(None, "bad-item-1", "json_truncated", now_ms=100)
    q2 = apply_quarantine_strike(q1, "bad-item-1", "json_truncated", now_ms=200)
    q3 = apply_quarantine_strike(q2, "bad-item-1", "json_truncated", now_ms=300)
    assert q1.is_quarantined is False
    assert q2.is_quarantined is False
    assert q3.is_quarantined is True and q3.strikes == 3 and q3.quarantined_ms == 300

    # <30% of 28d median for 2 consecutive windows
    w1 = SourceCoverage(source="bilibili", status=CoverageStatus.PARTIAL, collected_count=20, expected_median=100.0)
    w2 = SourceCoverage(source="bilibili", status=CoverageStatus.PARTIAL, collected_count=15, expected_median=100.0)
    alert_vol, msgs_vol = detect_silent_undercollection([w1, w2], cfg)
    assert alert_vol is True and len(msgs_vol) == 1

    # Body present but comment_nonempty_rate dropped to 0.0
    w_no_comments = SourceCoverage(
        source="coolapk",
        status=CoverageStatus.DEGRADED,
        collected_count=50,
        expected_median=50.0,
        comment_nonempty_rate=0.0,
    )
    alert_cmt, msgs_cmt = detect_silent_undercollection([w_no_comments], cfg, baseline_comment_rate=0.6)
    assert alert_cmt is True and any("comment_nonempty_rate" in m for m in msgs_cmt)


def test_model_degradation_sentinel_30_percent_drift() -> None:
    cfg = RuntimeConfig(sentinel_drift_ratio=0.30)
    base = SentinelSnapshot(
        window_day="2026-12-01",
        source_type="video",
        voices_per_1k_segments=120.0,
        rebuttal_ratio=0.20,
        multi_speaker_retention=0.80,
        unknown_ratio=0.10,
    )
    drifted = SentinelSnapshot(
        window_day="2026-12-16",
        source_type="video",
        voices_per_1k_segments=70.0,
        rebuttal_ratio=0.10,
        multi_speaker_retention=0.80,
        unknown_ratio=0.10,
    )
    res = detect_model_degradation(drifted, base, cfg)
    assert res.drift_detected is True
    assert "voices_per_1k_segments" in res.reason
