"""Centralized runtime configuration and budget/plan contracts."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


def _default_card_target_chars() -> dict[str, int]:
    return {
        "flash": 80,
        "brief": 180,
        "integrated": 280,
        "panorama": 450,
        "correction": 280,
    }


class RuntimeConfig(BaseModel):
    """All tunable thresholds centralized from ARCHITECTURE.md §9."""

    model_config = STRICT_FROZEN

    env: Literal["main", "shadow"] = "shadow"
    cold_days: int = Field(default=120, gt=0)
    private_raw_policy: Literal["cold_archive", "stub_after_cold_days"] = "cold_archive"
    daily_budget_usd_micro: int | None = Field(default=None, ge=0)
    budget_warn_pct: int = Field(default=80, ge=1, le=100)
    quiet_close_days: int = Field(default=7, gt=0)
    phase_reeval_days: int = Field(default=28, gt=0)
    adsorption_share_limit: float = Field(default=0.25, gt=0.0, le=1.0)
    adsorption_min_sample: int = Field(default=20, ge=1)
    max_disputes_before_split: int = Field(default=6, ge=1)
    df_demote_ratio: float = Field(default=0.02, gt=0.0, le=1.0)
    batch_segments: int = Field(default=12, ge=1)
    batch_max_chars: int = Field(default=3200, ge=400)
    max_tokens: int = Field(default=16384, ge=256)
    dynamic_effort_enabled: bool = True
    deadman_url: str | None = None
    card_target_chars: dict[str, int] = Field(default_factory=_default_card_target_chars)
    cadence_modes: tuple[str, ...] = ("mode_a", "mode_b")
    primary_cadence_mode: str = "mode_a"
    tz_offset_hours: int = Field(default=0, ge=-12, le=14)
    digest_am_hour: int = Field(default=8, ge=0, le=23)
    digest_pm_hour: int = Field(default=22, ge=0, le=23)
    ingest_batch_size: int = Field(default=200, ge=1)
    ingest_flush_seconds: int = Field(default=2, ge=1)
    local_heavy_concurrency: int = Field(default=1, ge=1)
    cloud_gateway_concurrency: int = Field(default=6, ge=1)
    vector_hot_window_days: int = Field(default=30, ge=1)
    vector_precision: Literal["float32", "float16"] = "float16"
    vector_hot_cache_max_mb: int = Field(default=64, ge=8)
    backup_keep_snapshots: int = Field(default=7, ge=1)
    quarantine_max_strikes: int = Field(default=3, ge=1)
    compression_trigger_ratio: float = Field(default=1.25, gt=1.0)
    median_drift_warn_ratio: float = Field(default=1.25, gt=1.0)
    undercollection_drop_ratio: float = Field(default=0.30, gt=0.0, le=1.0)
    sentinel_drift_ratio: float = Field(default=0.30, gt=0.0, le=1.0)
    watch_default_backfill_days: int = Field(default=7, ge=0)
    max_segment_chars: int = Field(default=800, ge=200)
    tg_burst_window_seconds: int = Field(default=600, ge=0)
    tg_burst_max_chars: int = Field(default=1200, ge=400)
    tg_burst_max_item_chars: int = Field(default=160, ge=40)
    max_subtitle_chars: int = Field(default=3000, ge=0)
    max_cards_per_issue: int = Field(default=60, ge=1)
    max_alert_cards_per_issue: int = Field(default=12, ge=1)
    max_source_share: float = Field(default=0.45, gt=0.0, le=1.0)
    max_channel_cards: int = Field(default=8, ge=1)
    enable_daytime_alerts: bool = False
    read_only_when_due: bool = True
    collect_only_backup_interval_hours: int = Field(default=12, ge=1)
    blind_read_cycle_limit: int = Field(default=10000, ge=100)


class SpendEntry(BaseModel):
    """Micro-USD spend reservation/settlement ledger record."""

    model_config = STRICT_FROZEN

    spend_id: str
    day: str
    env: str
    model: str
    held_usd_micro: int = Field(ge=0)
    paid_usd_micro: int | None = None
    status: Literal["held", "settled", "failed"] = "held"
    created_ms: int = Field(ge=0)
    settled_ms: int | None = None


class BudgetDecision(BaseModel):
    """Circuit-breaker decision before a paid cloud call."""

    model_config = STRICT_FROZEN

    allowed: bool
    degrade_to_light: bool = False
    allow_backfill: bool = True
    spent_usd_micro: int = Field(ge=0)
    daily_limit_usd_micro: int = Field(ge=0)
    usage_pct: float = Field(ge=0.0)
    reason: str = ""


class PlanEstimate(BaseModel):
    """Dry-run cost preflight produced by `radar plan`."""

    model_config = STRICT_FROZEN

    cache_misses: int = Field(ge=0)
    batches: int = Field(ge=0)
    expected_usd_micro: int = Field(ge=0)
    worst_case_usd_micro: int = Field(ge=0)
    within_budget: bool
    reason: str = ""
