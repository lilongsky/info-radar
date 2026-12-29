"""Unit tests for constrained Dreaming proposal pipeline and HTTP routes."""

from __future__ import annotations

import json
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.domain.preference import resolve_active_intents
from inforadar.entrypoints.http.dream_routes import dispatch_dream_route
from inforadar.usecases.dream import (
    confirm_dream_proposal,
    list_dream_proposals,
    reject_dream_proposal,
    run_dreaming,
)

_DAY = 86_400_000


class _FakeClock:
    def __init__(self, now: int) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


def _obs(obs_id: str, seg_id: str, text: str, created_ms: int) -> Observation:
    return Observation(
        obs_id=obs_id, segment_id=seg_id, segment_digest=f"dig-{seg_id}", cache_key=f"ck-{obs_id}",
        reader_model="test-model", prompt_ver="v1", glossary_ver="g1",
        facts=(Fact(claim=text, subject=text[:12], quote=text[:20]),),
        voices=(Voice(speaker_role=SpeakerRole.AUTHOR, position="neutral", rationale=text, evidence_kind=EvidenceKind.ANECDOTE, provenance=Provenance.FIRSTHAND, quote=text[:20]),),
        created_ms=created_ms,
    )


def _issue(issue_id: str, cards: list[Card], at_ms: int) -> Issue:
    cov = CoverageSnapshot(captured_ms=at_ms, overall_status=CoverageStatus.COMPLETE, sources=(), receipt_line="ok")
    return Issue(
        id=issue_id, slot=f"slot-{issue_id}", kind=IssueKind.DIGEST, at_ms=at_ms, a_max=0, i_max=0,
        digest="ok", recipe=IssueRecipe(mode=CadenceMode.MODE_A), cards=tuple(cards), coverage=cov,
    )


def _seed_feedback(radar: SqliteRadarStore, signal: str, label: str, at_ms: int) -> IntentRecord:
    kind, target = {
        "useful": (IntentKind.RULE, label),
        "not_interested": (IntentKind.RULE, f"demote:{label}"),
        "mute": (IntentKind.BOUNDARY, f"exclude:{label}"),
    }[signal]
    val = json.dumps({"keywords": [label], "signal": signal, "note": f"card_feedback:{signal}"}, ensure_ascii=False)
    return radar.append_intent(IntentRecord(owner="user", target=target, kind=kind, at_ms=at_ms, value=val))


def test_dreaming_empty_feedback_generates_nothing(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_r, conn_d = open_sqlite(data_root / "radar.sqlite"), open_sqlite(data_root / "derived.sqlite")
    try:
        radar, derived, clock = SqliteRadarStore(conn_r), SqliteDerivedStore(conn_d), _FakeClock(20 * _DAY)
        res = run_dreaming(radar, derived, clock, RuntimeConfig(), data_root=data_root)
        assert res["generated"] == [] and res["feedback_signals"] == 0
        assert radar.load_active_intents("user", clock.now_ms()) == ()
        p_file = data_root / "dream_proposals.json"
        assert p_file.is_file() and stat.S_IMODE(p_file.stat().st_mode) == 0o600
    finally:
        conn_r.close()
        conn_d.close()


def test_dreaming_short_span_blocks_broad_negative_and_gate5_excludes_local(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_r, conn_d = open_sqlite(data_root / "radar.sqlite"), open_sqlite(data_root / "derived.sqlite")
    try:
        now = 20 * _DAY
        radar, derived, clock = SqliteRadarStore(conn_r), SqliteDerivedStore(conn_d), _FakeClock(now)
        # Only 3 days span (< 14d).
        _seed_feedback(radar, "not_interested", "游戏", now - 2 * _DAY)
        _seed_feedback(radar, "not_interested", "游戏新闻", now - _DAY)
        _seed_feedback(radar, "useful", "量子编译", now - 2 * _DAY)
        _seed_feedback(radar, "useful", "量子编译优化", now - _DAY)
        radar.publish_issue_bundle([], _issue("iss-1", [
            Card(card_id="c-pub", tid="t1", tier=CardTier.BRIEF, title="公开量子编译基准", summary="量子编译速度翻倍"),
            Card(card_id="card-local-1", tid="t2", tier=CardTier.BRIEF, title="私密量子编译笔记", summary="量子编译内部实验", unknowns=("local_scope_cloud_blocked",)),
            Card(card_id="c-game", tid="t3", tier=CardTier.BRIEF, title="新游戏发布会", summary="游戏预告"),
        ], at_ms=now - _DAY), [], [])

        seen_titles: list[str] = []

        class _SpySynth:
            def polish_proposal_summary(self, *, keywords, affected_cards, affected_observations, sample_titles):  # noqa: ANN001, ANN201
                seen_titles.extend(sample_titles)
                return f"自定义预览：{keywords} ({affected_cards})"

        before_intents = len(radar.load_active_intents("user", now))
        res = run_dreaming(radar, derived, clock, RuntimeConfig(), data_root=data_root, synthesizer=_SpySynth())
        # Hard red line: run_dreaming NEVER appends intents.
        assert len(radar.load_active_intents("user", now)) == before_intents
        assert res["sample_span_days"] < 14
        assert res["skipped_short_span_negatives"] >= 1
        # Only positive proposal generated; broad negative blocked under <14d span.
        assert all(p["target"].startswith("positive:dream_") for p in res["generated"])
        pos = res["generated"][0]
        assert pos["affected_cards"] == 2
        # Gate-5: local card title must NEVER reach sample_titles or synthesizer.
        assert "私密量子编译笔记" not in pos["sample_titles"]
        assert "私密量子编译笔记" not in seen_titles
        assert "公开量子编译基准" in pos["sample_titles"]
        assert "不影响高后果预警与短期盯梢" in pos["counterfactual_summary"]

        # Running again deduplicates pending (target, kind).
        res2 = run_dreaming(radar, derived, clock, RuntimeConfig(), data_root=data_root)
        assert res2["generated"] == []
    finally:
        conn_r.close()
        conn_d.close()


def test_dreaming_confirm_double_confirm_expiry_reject_and_routes(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_r, conn_d = open_sqlite(data_root / "radar.sqlite"), open_sqlite(data_root / "derived.sqlite")
    try:
        now = 30 * _DAY
        radar, derived, clock = SqliteRadarStore(conn_r), SqliteDerivedStore(conn_d), _FakeClock(now)
        # 16 days span (>= 14d).
        _seed_feedback(radar, "useful", "RISC-V", now - 16 * _DAY)
        _seed_feedback(radar, "useful", "RISC-V 调度", now - 2 * _DAY)
        _seed_feedback(radar, "mute", "软文推广", now - 15 * _DAY)
        _seed_feedback(radar, "mute", "软文推广帖", now - 3 * _DAY)
        art = ArtifactEnvelope(uid="u1", source="bilibili", channel="up1", native_id="n1", received_ms=now - _DAY, known_ms=now - _DAY, scope=ArtifactScope.PUBLIC, body=ArtifactBody(text="RISC-V 新进展"))
        persisted = radar.ingest_batch_with_checkpoint([art], "s", "c", now - _DAY)
        derived.save_segments([Segment(segment_id="sg1", artifact_a=persisted[0].a, artifact_uid="u1", source="bilibili", channel="up1", scope=ArtifactScope.PUBLIC, posted_ms=now - _DAY, text="RISC-V 新进展", speaker_roles=("author",), span_start=0, span_end=10, digest="dg1")])
        derived.save_observations([_obs("ob1", "sg1", "RISC-V 新进展", now - _DAY)])
        radar.publish_issue_bundle([], _issue("iss-1", [
            Card(card_id="c1", tid="t1", tier=CardTier.BRIEF, title="RISC-V 内核合入", summary="RISC-V 调度改进"),
            Card(card_id="c2", tid="t2", tier=CardTier.BRIEF, title="软文推广汇总", summary="软文推广活动"),
        ], at_ms=now - 14 * _DAY), [], [])

        class _FakeOps:
            def list_sentinel_metrics(self, source_type=None, limit=30):  # noqa: ANN001, ANN201
                return []

            def list_alert_states(self):  # noqa: ANN201
                return [("sentinel:drift", "firing", now)]

            def count_quarantined(self):  # noqa: ANN201
                return 3

        rt = SimpleNamespace(data_root=data_root, radar_store=radar, derived_store=derived, ops_store=_FakeOps(), clock=clock, config=RuntimeConfig())
        st, run_res = dispatch_dream_route("POST", "/api/dream/run", "", b'{"lookback_days":20,"proposal_ttl_days":7}', rt)  # type: ignore[misc]
        assert st == 200 and len(run_res["generated"]) >= 2

        st, listed = dispatch_dream_route("GET", "/api/dream/proposals", "", b"", rt)  # type: ignore[misc]
        assert st == 200 and listed["counts"]["pending"] == len(run_res["generated"])

        pos_id = next(p["proposal_id"] for p in run_res["generated"] if p["target"].startswith("positive:dream_"))
        neg_id = next(p["proposal_id"] for p in run_res["generated"] if p["target"].startswith("exclude:dream_"))

        # Confirm via HTTP route writes intent + re-matches without reread.
        st, conf = dispatch_dream_route("POST", f"/api/dream/proposals/{pos_id}/confirm", "", b"", rt)  # type: ignore[misc]
        assert st == 200 and conf["confirmed"] is True and conf["triggered_reread"] is False and conf["matches_recorded"] >= 1

        # Double confirm rejected with 409.
        st, _ = dispatch_dream_route("POST", f"/api/dream/proposals/{pos_id}/confirm", "", b"", rt)  # type: ignore[misc]
        assert st == 409

        # Reject does not write intent.
        active_before = len(resolve_active_intents(radar.load_active_intents("user", now), now))
        st, rej = dispatch_dream_route("POST", f"/api/dream/proposals/{neg_id}/reject", "", '{"reason":"不需要"}'.encode("utf-8"), rt)  # type: ignore[misc]
        assert st == 200 and rej["rejected"] is True
        assert len(resolve_active_intents(radar.load_active_intents("user", now), now)) == active_before

        # Missing proposal returns 404.
        st, _ = dispatch_dream_route("POST", "/api/dream/proposals/no-such/confirm", "", b"", rt)  # type: ignore[misc]
        assert st == 404

        # Maintenance status endpoint safely reads ops_store & optional JSON file.
        (data_root / "maintenance_status.json").write_text(json.dumps({"ok": True, "ran_ms": now}), encoding="utf-8")
        st, mstat = dispatch_dream_route("GET", "/api/maintenance/status", "", b"", rt)  # type: ignore[misc]
        assert st == 200 and mstat["exists"] is True and mstat["quarantined_count"] == 3
        assert mstat["alert_states"] == [{"key": "sentinel:drift", "state": "firing", "updated_ms": now}]

        # Expiry guard prevents confirming stale pending proposals.
        clock._now = now + 8 * _DAY
        _seed_feedback(radar, "useful", "光刻机", clock.now_ms() - 2 * _DAY)
        _seed_feedback(radar, "useful", "光刻机良率", clock.now_ms() - _DAY)
        exp_run = run_dreaming(radar, derived, clock, RuntimeConfig(), data_root=data_root, proposal_ttl_days=1)
        exp_id = next(p["proposal_id"] for p in exp_run["generated"] if "光刻机" in p["proposed_value"])
        clock._now += 2 * _DAY
        with pytest.raises(ValueError, match="expired|not pending"):
            confirm_dream_proposal(radar, derived, clock, data_root, exp_id)
        with pytest.raises(ValueError, match="not pending"):
            reject_dream_proposal(data_root, clock, exp_id)
        assert list_dream_proposals(data_root, clock.now_ms())["counts"]["expired"] >= 1
    finally:
        conn_r.close()
        conn_d.close()
