"""Pure 7-stage hindsight funnel attribution across V1 and V2 pipelines."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

FUNNEL_STAGES: tuple[str, ...] = (
    "raw_present",
    "segmented",
    "observed",
    "topic_assigned",
    "selected",
    "synthesized",
    "published",
)


@dataclass(frozen=True)
class ItemFunnelAttribution:
    """Stage-by-stage survival outcome and exact drop stage for one tracked item."""

    item_id: str
    survived: bool
    failure_stage: str | None
    last_passed_stage: str | None


@dataclass(frozen=True)
class FunnelReport:
    """Aggregated 7-stage funnel survival counts, rates, and dropoffs."""

    total_items: int
    stage_counts: dict[str, int]
    stage_rates: dict[str, float]
    dropoff_counts: dict[str, int]
    attributions: tuple[ItemFunnelAttribution, ...]


def attribute_item_failure_stage(stage_flags: Mapping[str, object]) -> tuple[str | None, str | None]:
    """Return (failure_stage, last_passed_stage) across the 7 sequential funnel stages.

    Once an earlier stage fails, downstream stages cannot count as passed.
    """
    last_passed: str | None = None
    for stage in FUNNEL_STAGES:
        if bool(stage_flags.get(stage, False)):
            last_passed = stage
        else:
            return stage, last_passed
    return None, last_passed


def compute_funnel_report(items: Sequence[Mapping[str, object]]) -> FunnelReport:
    """Compute deterministic 7-stage funnel attribution for a batch of item records."""
    stage_counts = {stage: 0 for stage in FUNNEL_STAGES}
    dropoff_counts = {stage: 0 for stage in FUNNEL_STAGES}
    attributions: list[ItemFunnelAttribution] = []

    for idx, item in enumerate(items):
        item_id = str(item.get("item_id") or item.get("case_id") or f"item-{idx + 1}")
        stages_map = item.get("stages") if isinstance(item.get("stages"), Mapping) else item
        failure_stage, last_passed = attribute_item_failure_stage(stages_map)

        for stage in FUNNEL_STAGES:
            if failure_stage == stage:
                dropoff_counts[stage] += 1
                break
            stage_counts[stage] += 1

        attributions.append(
            ItemFunnelAttribution(
                item_id=item_id,
                survived=failure_stage is None,
                failure_stage=failure_stage,
                last_passed_stage=last_passed,
            )
        )

    total = len(items)
    stage_rates = {
        stage: (stage_counts[stage] / total if total > 0 else 0.0) for stage in FUNNEL_STAGES
    }
    return FunnelReport(
        total_items=total,
        stage_counts=stage_counts,
        stage_rates=stage_rates,
        dropoff_counts=dropoff_counts,
        attributions=tuple(attributions),
    )


def compare_generation_funnels(
    v1_report: FunnelReport,
    v2_report: FunnelReport,
) -> dict[str, float]:
    """Return per-stage survival rate delta (V2 - V1) across all 7 funnel stages."""
    return {
        stage: v2_report.stage_rates.get(stage, 0.0) - v1_report.stage_rates.get(stage, 0.0)
        for stage in FUNNEL_STAGES
    }
