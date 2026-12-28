"""Unit tests for pure 7-stage hindsight funnel attribution."""

from __future__ import annotations

from inforadar.domain.hindsight import (
    FUNNEL_STAGES,
    attribute_item_failure_stage,
    compare_generation_funnels,
    compute_funnel_report,
)


def test_7_stage_funnel_attribution_and_comparison() -> None:
    assert FUNNEL_STAGES == (
        "raw_present",
        "segmented",
        "observed",
        "topic_assigned",
        "selected",
        "synthesized",
        "published",
    )
    fail_stage, last_ok = attribute_item_failure_stage(
        {
            "raw_present": True,
            "segmented": True,
            "observed": False,
            "topic_assigned": True,  # downstream cannot pass once observed=False
            "selected": False,
            "synthesized": False,
            "published": False,
        }
    )
    assert fail_stage == "observed"
    assert last_ok == "segmented"

    v1_items = [
        {"item_id": "1", "raw_present": True, "segmented": True, "observed": False},
        {"item_id": "2", "raw_present": True, "segmented": True, "observed": True, "topic_assigned": False},
    ]
    v2_items = [
        {
            "item_id": "1",
            "stages": {s: True for s in FUNNEL_STAGES},
        },
        {
            "item_id": "2",
            "stages": {
                "raw_present": True,
                "segmented": True,
                "observed": True,
                "topic_assigned": True,
                "selected": True,
                "synthesized": True,
                "published": False,
            },
        },
    ]
    r1 = compute_funnel_report(v1_items)
    r2 = compute_funnel_report(v2_items)
    assert r1.stage_counts["observed"] == 1
    assert r1.dropoff_counts["observed"] == 1
    assert r2.stage_counts["synthesized"] == 2
    assert r2.stage_counts["published"] == 1
    assert r2.attributions[0].survived is True
    assert r2.attributions[1].failure_stage == "published"

    delta = compare_generation_funnels(r1, r2)
    assert delta["observed"] == 0.5
    assert delta["published"] == 0.5
