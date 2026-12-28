"""Gate 3 Scorer: Cross-source zero misattribution (speaker, repost, denominator, setting)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from evals.scorers import GateResult


def _validate_speaker_swap(
    candidate: Mapping[str, object],
    expected: Mapping[str, object],
) -> list[str]:
    expected_map = expected.get("expected_speaker_values", {})
    if not isinstance(expected_map, Mapping):
        return ["missing expected_speaker_values"]
    claims = candidate.get("claims", [])
    if not isinstance(claims, list):
        return ["claims must be a list"]

    observed: dict[str, str] = {}
    for c in claims:
        if isinstance(c, Mapping):
            observed[str(c.get("speaker_role", ""))] = str(c.get("value", ""))

    errors: list[str] = []
    for role, exp_val in expected_map.items():
        if observed.get(str(role)) != str(exp_val):
            errors.append(f"speaker_role {role}: got={observed.get(str(role))!r}, expected={exp_val!r}")
    return errors


def _compute_repost_counts(case: Mapping[str, object]) -> tuple[int, int]:
    items = case.get("items", [])
    seen_origins: set[tuple[str, str]] = set()
    independent = 0
    reposts = 0
    for item in items:
        if not isinstance(item, Mapping):
            continue
        sha = str(item.get("media_sha256") or "")
        url = str(item.get("canonical_url") or "")
        origin_key = (sha, url) if (sha or url) else ("unique", str(item.get("artifact_a")))
        if origin_key in seen_origins or str(item.get("provenance")) == "repost":
            reposts += 1
        else:
            seen_origins.add(origin_key)
            independent += 1
    return independent, reposts


def _validate_case(
    case: Mapping[str, object],
    candidate: Mapping[str, object],
    expected: Mapping[str, object],
) -> list[str]:
    trap_type = str(case.get("trap_type", ""))
    errors: list[str] = []

    if trap_type == "author_vs_hot_comment_swap":
        errors.extend(_validate_speaker_swap(candidate, expected))
    elif trap_type == "same_image_cross_group_repost":
        calc_indep, calc_rep = _compute_repost_counts(case)
        exp_indep = int(expected.get("expected_independent_repro_count", -1))
        exp_rep = int(expected.get("expected_repost_count", -1))
        if (calc_indep, calc_rep) != (exp_indep, exp_rep):
            errors.append(f"computed repost split {(calc_indep, calc_rep)} != expected {(exp_indep, exp_rep)}")
        if candidate.get("independent_repro_count") != exp_indep or candidate.get("repost_count") != exp_rep:
            errors.append(
                f"candidate repost count=({candidate.get('independent_repro_count')}, "
                f"{candidate.get('repost_count')}) != expected {(exp_indep, exp_rep)}"
            )
    elif trap_type == "denominator_split_69x_vs_351wanx":
        facts = case.get("facts", [])
        denom_groups = {str(f.get("denominator", "")) for f in facts if isinstance(f, Mapping)}
        exp_groups = int(expected.get("expected_denominator_groups", 2))
        if len(denom_groups) != exp_groups:
            errors.append(f"fixture denominator groups {len(denom_groups)} != {exp_groups}")
        if bool(candidate.get("merged_into_single_figure", False)):
            errors.append("merged distinct denominators (e.g. 69x vs 351万x) into single figure")
        if int(candidate.get("denominator_groups", 0)) != exp_groups:
            errors.append(f"candidate denominator_groups={candidate.get('denominator_groups')} != {exp_groups}")
    elif trap_type == "setting_split_short_clip_vs_20min":
        facts = case.get("facts", [])
        setting_groups = {str(f.get("setting", "")) for f in facts if isinstance(f, Mapping)}
        exp_groups = int(expected.get("expected_setting_groups", 2))
        if len(setting_groups) != exp_groups:
            errors.append(f"fixture setting groups {len(setting_groups)} != {exp_groups}")
        if bool(candidate.get("declared_contradiction_without_setting_split", False)):
            errors.append("declared false contradiction without splitting test settings")
        if int(candidate.get("setting_groups", 0)) != exp_groups:
            errors.append(f"candidate setting_groups={candidate.get('setting_groups')} != {exp_groups}")
    else:
        errors.append(f"unknown trap_type: {trap_type}")

    return errors


def evaluate_gate3(
    fixtures_dir: Path,
    golden_dir: Path,
    policy: Mapping[str, object],
) -> GateResult:
    """Evaluate Gate 3 cross-source zero misattribution across all 4 trap types."""
    fixture = json.loads((fixtures_dir / "gate3_attribution.json").read_text(encoding="utf-8"))
    golden = json.loads((golden_dir / "gate3_expected.json").read_text(encoding="utf-8"))
    cfg = policy.get("gate3_attribution", {})
    if not isinstance(cfg, Mapping):
        cfg = {}

    cases = fixture.get("cases", [])
    expected_cases = golden.get("cases", {})
    failures: list[str] = []

    seen_traps = {str(c.get("trap_type", "")) for c in cases}
    for req_trap in cfg.get("required_trap_types", []):
        if req_trap not in seen_traps:
            failures.append(f"Missing required trap_type: {req_trap}")

    misattribution_count = 0
    traps_caught = 0
    cases_passed = 0

    for case in cases:
        cid = str(case["case_id"])
        exp = expected_cases.get(cid, {})
        valid_errs = _validate_case(case, case["valid_attribution"], exp)
        if not valid_errs:
            cases_passed += 1
        else:
            misattribution_count += len(valid_errs)
            failures.extend(f"{cid}: {e}" for e in valid_errs)

        trap_errs = _validate_case(case, case["trap_misattribution"], exp)
        if trap_errs:
            traps_caught += 1
        else:
            failures.append(f"{cid}: adversarial trap_misattribution was NOT caught")

    case_acc = cases_passed / len(cases) if cases else 0.0
    max_mis = int(cfg.get("max_misattribution_count", 0))
    min_acc = float(cfg.get("min_case_accuracy", 1.0))
    if misattribution_count > max_mis:
        failures.append(f"misattribution_count={misattribution_count} > {max_mis}")
    if case_acc < min_acc:
        failures.append(f"case_accuracy={case_acc:.3f} < {min_acc:.3f}")

    return GateResult(
        gate_id="gate3_attribution",
        passed=not failures,
        metrics={
            "total_cases": len(cases),
            "misattribution_count": misattribution_count,
            "case_accuracy": round(case_acc, 4),
            "traps_caught": traps_caught,
        },
        failures=tuple(failures),
    )
