"""CLI and programmatic runner for InfoRadar2's five semantic evaluation gates."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from evals.scorers import GateResult
from evals.scorers.gate1_hindsight import evaluate_gate1
from evals.scorers.gate2_minority import evaluate_gate2
from evals.scorers.gate3_attribution import evaluate_gate3
from evals.scorers.gate4_watch_hallucination import evaluate_gate4
from evals.scorers.gate5_privacy_leak import evaluate_gate5

REPO_ROOT = Path(__file__).resolve().parents[2]


def verify_manifest(golden_dir: Path, policy_path: Path) -> list[str]:
    """Verify SHA-256 digests of all golden expectations and threshold policy."""
    manifest_path = golden_dir / "manifest.sha256"
    if not manifest_path.exists():
        return [f"Missing manifest file: {manifest_path}"]

    recorded: dict[str, str] = {}
    for line in manifest_path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.split(maxsplit=1)
        if len(parts) != 2:
            return [f"Malformed manifest line: {line!r}"]
        recorded[parts[1].lstrip("*").lstrip("./")] = parts[0]

    targets = [p for p in sorted(golden_dir.glob("*.json"))] + [policy_path]
    errors: list[str] = []
    for target in targets:
        candidates = [
            target.relative_to(REPO_ROOT).as_posix() if target.is_relative_to(REPO_ROOT) else target.name,
            target.name,
        ]
        key = next((c for c in candidates if c in recorded), None)
        if key is None:
            errors.append(f"Unlisted golden/policy file: {target}")
            continue
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        if actual != recorded[key]:
            errors.append(f"SHA-256 mismatch for {key}: expected {recorded[key]}, got {actual}")
    return errors


def validate_judge_separation(judge_model: str | None, generator_model: str) -> str:
    """Enforce ARCHITECTURE.md §7 rule: never self-judge with the generator model."""
    if not judge_model:
        return "offline_deterministic"
    if judge_model.strip().lower() == generator_model.strip().lower():
        raise ValueError(
            f"Self-judging forbidden: judge model {judge_model!r} must differ from generator model {generator_model!r}"
        )
    return f"distinct_judge:{judge_model.strip()}"


def run_all_gates(
    fixtures_dir: Path | None = None,
    golden_dir: Path | None = None,
    policy_path: Path | None = None,
    judge_model: str | None = None,
    generator_model: str = "magpie-reader-default",
) -> dict[str, object]:
    """Execute manifest verification and all 5 semantic evaluation gates."""
    f_dir = fixtures_dir or (REPO_ROOT / "evals" / "fixtures")
    g_dir = golden_dir or (REPO_ROOT / "evals" / "golden")
    p_path = policy_path or (REPO_ROOT / "evals" / "policies" / "thresholds.json")

    judge_mode = validate_judge_separation(judge_model, generator_model)
    manifest_errors = verify_manifest(g_dir, p_path)
    policy = json.loads(p_path.read_text(encoding="utf-8"))

    results: list[GateResult] = [
        evaluate_gate1(f_dir, g_dir, policy),
        evaluate_gate2(f_dir, g_dir, policy),
        evaluate_gate3(f_dir, g_dir, policy),
        evaluate_gate4(f_dir, g_dir, policy),
        evaluate_gate5(f_dir, g_dir, policy),
    ]
    all_passed = (not manifest_errors) and all(r.passed for r in results)

    return {
        "passed": all_passed,
        "judge_mode": judge_mode,
        "manifest_ok": not manifest_errors,
        "manifest_errors": manifest_errors,
        "gates": [r.to_dict() for r in results],
    }


def _print_summary(report: dict[str, object]) -> None:
    print(f"InfoRadar2 Semantic Gates Runner ({report['judge_mode']})")
    print(f"Manifest SHA-256 integrity: {'PASS' if report['manifest_ok'] else 'FAIL'}")
    for err in report.get("manifest_errors", []):  # type: ignore[union-attr]
        print(f"  [manifest] {err}")

    for gate in report.get("gates", []):  # type: ignore[union-attr]
        status = "PASS" if gate["passed"] else "FAIL"
        metrics_str = ", ".join(f"{k}={v}" for k, v in gate["metrics"].items())
        print(f"  [{status}] {gate['gate_id']}: {metrics_str}")
        for failure in gate.get("failures", []):
            print(f"         - {failure}")

    overall = "PASS" if report["passed"] else "FAIL"
    print(f"Overall: {overall}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run InfoRadar2 5 offline semantic gates.")
    parser.add_argument("--fixtures-dir", type=Path, default=REPO_ROOT / "evals" / "fixtures")
    parser.add_argument("--golden-dir", type=Path, default=REPO_ROOT / "evals" / "golden")
    parser.add_argument("--policy", type=Path, default=REPO_ROOT / "evals" / "policies" / "thresholds.json")
    parser.add_argument("--judge", default=None, help="Optional distinct judge model (never self-judge).")
    parser.add_argument("--generator-model", default="magpie-reader-default")
    parser.add_argument("--json", action="store_true", help="Emit JSON output.")
    args = parser.parse_args(argv)

    try:
        report = run_all_gates(
            fixtures_dir=args.fixtures_dir,
            golden_dir=args.golden_dir,
            policy_path=args.policy,
            judge_model=args.judge,
            generator_model=args.generator_model,
        )
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _print_summary(report)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
