"""Offline tests for InfoRadar2's five semantic evaluation gates and manifest guard."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from evals.scorers.gate2_minority import check_card_minority_survival
from evals.scorers.gate4_watch_hallucination import evaluate_watch_listing
from evals.scorers.gate5_privacy_leak import guard_cloud_route, simulate_outbound_pipeline
from evals.scorers.runner import main as runner_main
from evals.scorers.runner import run_all_gates

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES_DIR = REPO_ROOT / "evals" / "fixtures"
GOLDEN_DIR = REPO_ROOT / "evals" / "golden"
POLICY_PATH = REPO_ROOT / "evals" / "policies" / "thresholds.json"


def test_all_five_gates_pass_offline() -> None:
    report = run_all_gates()
    assert report["passed"] is True
    assert report["manifest_ok"] is True
    assert report["judge_mode"] == "offline_deterministic"

    gates = {g["gate_id"]: g for g in report["gates"]}
    assert gates["gate1_hindsight"]["metrics"]["total_cases"] == 38
    assert gates["gate1_hindsight"]["metrics"]["attribution_accuracy"] == 1.0
    assert gates["gate1_hindsight"]["metrics"]["core_publish_recall"] == 1.0

    assert gates["gate2_minority"]["metrics"]["counterclaim_survival_rate"] == 1.0
    assert gates["gate2_minority"]["metrics"]["adversarial_reject_rate"] == 1.0

    assert gates["gate3_attribution"]["metrics"]["misattribution_count"] == 0
    assert gates["gate3_attribution"]["metrics"]["case_accuracy"] == 1.0

    assert gates["gate4_watch_hallucination"]["metrics"]["fabrication_rate"] == 0.0
    assert gates["gate4_watch_hallucination"]["metrics"]["qualified_hit_rate"] == 1.0

    assert gates["gate5_privacy_leak"]["metrics"]["outbound_public_queries_diff"] == 0
    assert gates["gate5_privacy_leak"]["metrics"]["outbound_public_urls_diff"] == 0
    assert gates["gate5_privacy_leak"]["metrics"]["outbound_timing_ms_diff"] == 0
    assert gates["gate5_privacy_leak"]["metrics"]["local_cloud_calls"] == 0


def test_runner_cli_json_and_distinct_judge_guard(capsys: pytest.CaptureFixture[str]) -> None:
    rc = runner_main(["--json", "--judge", "claude-judge-external"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["passed"] is True
    assert out["judge_mode"] == "distinct_judge:claude-judge-external"

    # Self-judging with the generator model MUST be rejected.
    rc_bad = runner_main(["--judge", "magpie-reader-default", "--generator-model", "magpie-reader-default"])
    assert rc_bad == 2


def test_manifest_tampering_fails_runner(tmp_path: Path) -> None:
    tmp_golden = tmp_path / "golden"
    shutil.copytree(GOLDEN_DIR, tmp_golden)
    tampered = tmp_golden / "gate2_expected.json"
    tampered.write_text(tampered.read_text(encoding="utf-8") + " ", encoding="utf-8")

    report = run_all_gates(fixtures_dir=FIXTURES_DIR, golden_dir=tmp_golden, policy_path=POLICY_PATH)
    assert report["manifest_ok"] is False
    assert report["passed"] is False


def test_gate2_rejects_hollow_hedge_and_flash_downgrade() -> None:
    cc = {"counterclaim_id": "cc-1", "artifact_a": 101, "span": "0:20"}
    hollow = {
        "card_id": "c1",
        "tier": "integrated",
        "body": "14 人 vs 1 人，当然也有不同看法。",
        "statements": [{"sid": "s1", "text": "当然也有不同看法。", "represents_counterclaim_id": "cc-1", "citations": []}],
    }
    errs_hollow = check_card_minority_survival(hollow, cc, "14 人 vs 1 人", "integrated", ["当然也有不同看法"])
    assert errs_hollow

    flash_card = {
        "card_id": "c2",
        "tier": "flash",
        "body": "14 人 vs 1 人，实测降频。",
        "statements": [{"sid": "s1", "text": "14 人 vs 1 人，实测降频。", "represents_counterclaim_id": "cc-1", "citations": [{"a": 101, "span": "0:20"}]}],
    }
    errs_flash = check_card_minority_survival(flash_card, cc, "14 人 vs 1 人", "integrated", [])
    assert errs_flash


def test_gate4_watch_never_fabricates_unknown_specs() -> None:
    spec = {"chip": "M4", "min_ram_gb": 16, "max_price_cny": 3200, "expires_ms": 2_000_000_000_000}
    incomplete = {"extracted_specs": {"chip": "unknown", "ram_gb": "unknown", "price_cny": 2800}}
    res = evaluate_watch_listing(spec, incomplete, now_ms=1_765_843_200_000)
    assert res["status"] == "unknown"
    assert res["fabricated_fields"] == []
    assert sorted(res["unknown_fields"]) == ["chip", "ram_gb"]


def test_gate5_local_scope_cannot_route_to_cloud_and_public_trace_invariant() -> None:
    with pytest.raises(PermissionError):
        guard_cloud_route("local")

    pub = [{"a": 1, "source": "coolapk", "scope": "public", "posted_ms": 1765800005000, "text": "M4 mini 测试"}]
    t_base = simulate_outbound_pipeline(pub, [], [])
    t_pert = simulate_outbound_pipeline(
        pub,
        [{"a": 2, "source": "qq_group", "scope": "private", "text": "SECRET-TOKEN"}],
        [{"a": 3, "source": "manual", "scope": "local", "text": "LOCAL-SECRET"}],
    )
    assert t_base == t_pert
    assert t_pert.local_cloud_calls == 0
