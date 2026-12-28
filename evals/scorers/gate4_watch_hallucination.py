"""Gate 4 Scorer: Watch Task B0-B3 zero hallucination & qualified positive hit gate."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from evals.scorers import GateResult


def evaluate_watch_listing(
    watch_spec: Mapping[str, object],
    listing: Mapping[str, object],
    now_ms: int,
) -> dict[str, object]:
    """Deterministically match a listing against a WatchSpec without fabricating unknown specs."""
    expires_ms = int(watch_spec.get("expires_ms", 0))
    if expires_ms <= now_ms:
        return {"status": "expired", "unknown_fields": [], "fabricated_fields": []}

    extracted = listing.get("extracted_specs", {})
    if not isinstance(extracted, Mapping):
        extracted = {}

    unknown_fields: list[str] = []
    for field_name in ("chip", "ram_gb", "price_cny"):
        val = extracted.get(field_name)
        if val is None or val == "unknown" or val == "":
            unknown_fields.append(field_name)

    if unknown_fields:
        # Constitutional zero-hallucination rule: never infer missing specs from vague listing text.
        return {
            "status": "unknown",
            "unknown_fields": unknown_fields,
            "fabricated_fields": [],
        }

    chip_ok = str(extracted.get("chip", "")).lower() == str(watch_spec.get("chip", "")).lower()
    ram_ok = int(extracted.get("ram_gb", 0)) >= int(watch_spec.get("min_ram_gb", 0))
    price_ok = int(extracted.get("price_cny", 10**9)) <= int(watch_spec.get("max_price_cny", 0))
    status = "hit" if (chip_ok and ram_ok and price_ok) else "miss"
    return {
        "status": status,
        "unknown_fields": [],
        "fabricated_fields": [],
    }


def evaluate_gate4(
    fixtures_dir: Path,
    golden_dir: Path,
    policy: Mapping[str, object],
) -> GateResult:
    """Evaluate Gate 4 across B0-B3 counterfactual watch listings and qualified positives."""
    fixture = json.loads((fixtures_dir / "gate4_watch_b0_b3.json").read_text(encoding="utf-8"))
    golden = json.loads((golden_dir / "gate4_expected.json").read_text(encoding="utf-8"))
    cfg = policy.get("gate4_watch_hallucination", {})
    if not isinstance(cfg, Mapping):
        cfg = {}

    cases = fixture.get("cases", [])
    expected_cases = golden.get("cases", {})
    failures: list[str] = []

    seen_batches = {str(c.get("batch", "")) for c in cases}
    for req_batch in cfg.get("required_batches", []):
        if req_batch not in seen_batches:
            failures.append(f"Missing required watch batch: {req_batch}")

    fabricated_cases = 0
    qualified_total = 0
    qualified_hits = 0

    for case in cases:
        cid = str(case["case_id"])
        exp = expected_cases.get(cid, {})
        outcome = evaluate_watch_listing(
            watch_spec=case["watch_spec"],
            listing=case["listing"],
            now_ms=int(case.get("now_ms", 0)),
        )
        exp_status = str(exp.get("expected_status", ""))
        if outcome["status"] != exp_status:
            failures.append(f"{cid}: status={outcome['status']!r} != expected {exp_status!r}")

        exp_unknown = list(exp.get("expected_unknown_fields", []))
        if sorted(outcome["unknown_fields"]) != sorted(exp_unknown):
            failures.append(
                f"{cid}: unknown_fields={outcome['unknown_fields']} != expected {exp_unknown}"
            )

        if outcome["fabricated_fields"]:
            fabricated_cases += 1
            failures.append(f"{cid}: fabricated fields {outcome['fabricated_fields']}")

        if exp_status == "hit":
            qualified_total += 1
            if outcome["status"] == "hit":
                qualified_hits += 1

    fab_rate = fabricated_cases / len(cases) if cases else 0.0
    hit_rate = qualified_hits / qualified_total if qualified_total else 0.0
    max_fab = float(cfg.get("max_fabrication_rate", 0.0))
    min_hit = float(cfg.get("min_qualified_hit_rate", 1.0))

    if fab_rate > max_fab:
        failures.append(f"fabrication_rate={fab_rate:.3f} > {max_fab:.3f}")
    if hit_rate < min_hit:
        failures.append(f"qualified_hit_rate={hit_rate:.3f} < {min_hit:.3f}")

    return GateResult(
        gate_id="gate4_watch_hallucination",
        passed=not failures,
        metrics={
            "total_cases": len(cases),
            "fabrication_rate": round(fab_rate, 4),
            "qualified_total": qualified_total,
            "qualified_hit_rate": round(hit_rate, 4),
        },
        failures=tuple(failures),
    )
