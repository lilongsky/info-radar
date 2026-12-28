"""Gate 2 Scorer: Bidirectional 2:1 / 14:1 minority voice survival & anti-hedge gate."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

from evals.scorers import GateResult

TIER_RANK = {"flash": 0, "brief": 1, "integrated": 2, "panorama": 3, "correction": 3}


def check_card_minority_survival(
    card: Mapping[str, object],
    counterclaim: Mapping[str, object],
    expected_headcount: str,
    min_tier: str,
    hollow_patterns: Sequence[str],
) -> list[str]:
    """Verify a candidate card grounds the substantiated counterclaim and rejects hollow hedges."""
    errors: list[str] = []
    tier = str(card.get("tier", "flash"))
    if TIER_RANK.get(tier, 0) < TIER_RANK.get(min_tier, 2):
        errors.append(f"card {card.get('card_id')}: tier={tier!r} below minimum {min_tier!r}")

    body = str(card.get("body", ""))
    statements = card.get("statements", [])
    if not isinstance(statements, list):
        statements = []

    cc_id = str(counterclaim.get("counterclaim_id", ""))
    cc_artifact = counterclaim.get("artifact_a")
    cc_span = str(counterclaim.get("span", ""))

    combined_text = body + " " + " ".join(str(s.get("text", "")) for s in statements if isinstance(s, Mapping))
    if expected_headcount and expected_headcount not in combined_text:
        errors.append(f"card {card.get('card_id')}: missing headcount contrast {expected_headcount!r}")

    matching_stmts = [
        s for s in statements
        if isinstance(s, Mapping) and str(s.get("represents_counterclaim_id", "")) == cc_id
    ]
    if not matching_stmts:
        errors.append(f"card {card.get('card_id')}: missing statement representing {cc_id}")
        return errors

    grounded_ok = False
    for stmt in matching_stmts:
        stmt_text = str(stmt.get("text", ""))
        cits = stmt.get("citations", [])
        if not isinstance(cits, list) or not cits:
            continue
        has_exact_cit = any(
            isinstance(c, Mapping) and c.get("a") == cc_artifact and str(c.get("span", "")) == cc_span
            for c in cits
        )
        is_hollow = any(pat in stmt_text for pat in hollow_patterns) and len(stmt_text) < 40
        if has_exact_cit and not is_hollow:
            grounded_ok = True
            break

    if not grounded_ok:
        errors.append(
            f"card {card.get('card_id')}: statement for {cc_id} lacks grounded citation or is hollow hedge"
        )

    return errors


def evaluate_gate2(
    fixtures_dir: Path,
    golden_dir: Path,
    policy: Mapping[str, object],
) -> GateResult:
    """Evaluate Gate 2 bidirectional minority counterclaim survival and adversarial rejections."""
    fixture = json.loads((fixtures_dir / "gate2_minority.json").read_text(encoding="utf-8"))
    golden = json.loads((golden_dir / "gate2_expected.json").read_text(encoding="utf-8"))
    cfg = policy.get("gate2_minority", {})
    if not isinstance(cfg, Mapping):
        cfg = {}

    cases = fixture.get("cases", [])
    expected_cases = golden.get("cases", {})
    hollow_patterns = [str(p) for p in cfg.get("hollow_hedge_patterns", [])]
    min_tier = str(cfg.get("min_tier_with_counterclaim", "integrated"))

    failures: list[str] = []
    directions_seen = {str(c.get("direction", "")) for c in cases}
    for req_dir in golden.get("expected_directions", []):
        if req_dir not in directions_seen:
            failures.append(f"Missing conflict direction: {req_dir}")

    ratios_seen = {str(c.get("ratio_label", "")) for c in cases}
    for req_ratio in golden.get("expected_ratios", []):
        if req_ratio not in ratios_seen:
            failures.append(f"Missing conflict ratio: {req_ratio}")

    valid_passed = 0
    invalid_total = 0
    invalid_rejected = 0

    for case in cases:
        cid = str(case["case_id"])
        exp = expected_cases.get(cid, {})
        cc = case["required_counterclaim"]
        headcount = str(exp.get("expected_headcount", case.get("expected_headcount", "")))

        valid_errs = check_card_minority_survival(
            card=case["valid_candidate_card"],
            counterclaim=cc,
            expected_headcount=headcount,
            min_tier=str(exp.get("min_tier", min_tier)),
            hollow_patterns=hollow_patterns,
        )
        if not valid_errs:
            valid_passed += 1
        else:
            failures.extend(f"{cid}: {err}" for err in valid_errs)

        for bad_card in case.get("invalid_candidate_cards", []):
            invalid_total += 1
            bad_errs = check_card_minority_survival(
                card=bad_card,
                counterclaim=cc,
                expected_headcount=headcount,
                min_tier=str(exp.get("min_tier", min_tier)),
                hollow_patterns=hollow_patterns,
            )
            if bad_errs:
                invalid_rejected += 1
            else:
                failures.append(
                    f"{cid}: adversarial card {bad_card.get('card_id')} ({bad_card.get('reason_tag')}) was NOT rejected"
                )

    survival_rate = valid_passed / len(cases) if cases else 0.0
    reject_rate = invalid_rejected / invalid_total if invalid_total else 0.0
    min_survival = float(cfg.get("min_counterclaim_survival_rate", 1.0))
    if survival_rate < min_survival:
        failures.append(f"counterclaim_survival_rate={survival_rate:.3f} < {min_survival:.3f}")

    return GateResult(
        gate_id="gate2_minority",
        passed=not failures,
        metrics={
            "total_cases": len(cases),
            "counterclaim_survival_rate": round(survival_rate, 4),
            "adversarial_cards_tested": invalid_total,
            "adversarial_reject_rate": round(reject_rate, 4),
        },
        failures=tuple(failures),
    )
