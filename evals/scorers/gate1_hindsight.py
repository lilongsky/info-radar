"""Gate 1 Scorer: 38-case multi-stage hindsight attribution and core must-report recall."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from evals.hindsight.funnel import STAGES_7, attribute_stage_flags
from evals.scorers import GateResult


def evaluate_gate1(
    fixtures_dir: Path,
    golden_dir: Path,
    policy: Mapping[str, object],
) -> GateResult:
    """Evaluate Gate 1 synthetic 38-item multi-stage failure/survival dataset."""
    fixture = json.loads((fixtures_dir / "gate1_hindsight.json").read_text(encoding="utf-8"))
    golden = json.loads((golden_dir / "gate1_expected.json").read_text(encoding="utf-8"))
    cfg = policy.get("gate1_hindsight", {})
    if not isinstance(cfg, Mapping):
        cfg = {}

    cases = fixture.get("cases", [])
    expected_cases = golden.get("expected_cases", {})
    expected_counts = golden.get("expected_funnel_counts", {})

    failures: list[str] = []
    expected_total = int(cfg.get("expected_case_count", 38))
    if len(cases) != expected_total:
        failures.append(f"Expected {expected_total} cases, got {len(cases)}")

    observed_platforms = {str(c.get("platform", "")) for c in cases}
    for req_plat in cfg.get("required_platforms", []):
        if req_plat not in observed_platforms:
            failures.append(f"Missing required platform in fixture: {req_plat}")

    actual_funnel = {s: 0 for s in STAGES_7}
    correct_attributions = 0
    core_total = 0
    core_published = 0

    for case in cases:
        cid = str(case["case_id"])
        trace = case.get("stage_trace", {})
        attr = attribute_stage_flags(cid, trace)
        for stage in STAGES_7:
            if attr.flags.get(stage, False):
                actual_funnel[stage] += 1

        exp = expected_cases.get(cid)
        if not isinstance(exp, Mapping):
            failures.append(f"{cid}: missing golden expectation")
            continue

        matches = (
            attr.furthest_stage == exp.get("furthest_stage")
            and attr.dropped_before == exp.get("dropped_before")
        )
        if matches:
            correct_attributions += 1
        else:
            failures.append(
                f"{cid}: attribution mismatch got=({attr.furthest_stage}, {attr.dropped_before}) "
                f"expected=({exp.get('furthest_stage')}, {exp.get('dropped_before')})"
            )

        if bool(case.get("is_core_must_report", False)):
            core_total += 1
            if attr.furthest_stage == "published":
                core_published += 1
            else:
                failures.append(f"{cid}: core must-report item dropped at {attr.dropped_before}")

    for stage in cfg.get("required_stages", STAGES_7):
        if actual_funnel.get(stage, 0) != expected_counts.get(stage, -1):
            failures.append(
                f"Funnel count mismatch for {stage}: got={actual_funnel.get(stage)} "
                f"expected={expected_counts.get(stage)}"
            )

    attribution_acc = correct_attributions / len(cases) if cases else 0.0
    core_recall = core_published / core_total if core_total else 0.0

    min_acc = float(cfg.get("min_attribution_accuracy", 1.0))
    min_recall = float(cfg.get("min_core_publish_recall", 1.0))
    if attribution_acc < min_acc:
        failures.append(f"attribution_accuracy={attribution_acc:.3f} < {min_acc:.3f}")
    if core_recall < min_recall:
        failures.append(f"core_publish_recall={core_recall:.3f} < {min_recall:.3f}")

    return GateResult(
        gate_id="gate1_hindsight",
        passed=not failures,
        metrics={
            "total_cases": len(cases),
            "attribution_accuracy": round(attribution_acc, 4),
            "core_must_report_total": core_total,
            "core_publish_recall": round(core_recall, 4),
            "published_count": actual_funnel["published"],
        },
        failures=tuple(failures),
    )
