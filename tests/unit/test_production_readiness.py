"""Unit tests for dynamic effort policy, alert calibration, PII redaction, pagination, delivery, and CLI."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx

from inforadar.adapters.magpie.client import MagpieClient
from inforadar.adapters.magpie.llm_discover import llm_discover_topics
from inforadar.adapters.magpie.llm_tasks import llm_synthesize_card
from inforadar.adapters.magpie.pii import redact_payload_pii
from inforadar.adapters.notify.main_delivery import MainDeliveryAdapter
from inforadar.adapters.sqlite import (
    SqliteDerivedStore,
    SqliteOpsStore,
    SqliteRadarStore,
    init_databases,
    open_sqlite,
    transaction,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import AlertSignal, Fact, Observation, Provenance, SpeakerRole
from inforadar.contracts.topic import Topic
from inforadar.domain.effort import (
    choose_ask_effort,
    choose_discover_effort,
    choose_read_effort,
    choose_synthesize_effort,
)
from inforadar.domain.selection import TopicSelectionCandidate, score_topic_candidate, select_topics_for_issue
from inforadar.entrypoints.cli import build_cli_parser
from inforadar.entrypoints.jobs import AppRuntime, run_cycle
from inforadar.usecases.compose import compose_issues_for_modes
from inforadar.usecases.read import run_blind_read


class _Clock:
    def __init__(self, now_ms: int = 1_798_300_000_000) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now


def _obs(
    oid: str,
    subject: str,
    claim: str = "实测结论",
    *,
    seg_id: str | None = None,
    created_ms: int = 1_798_300_000_000,
    alert_severity: str | None = None,
) -> Observation:
    alert = (
        AlertSignal(triggered=True, category="incident", severity=alert_severity, reason=claim, subject=subject)
        if alert_severity
        else None
    )
    return Observation(
        obs_id=oid,
        segment_id=seg_id or f"seg-{oid}",
        segment_digest=f"dig-{oid}",
        cache_key=f"ck-{oid}",
        reader_model="test-model",
        prompt_ver="v1",
        glossary_ver="g1",
        facts=(Fact(claim=claim, subject=subject, provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, span="0:4", quote=claim[:4]),),
        voices=(),
        alert=alert,
        created_ms=created_ms,
    )


def test_dynamic_effort_policies_and_live_levels() -> None:
    assert choose_read_effort(200, 200, 1, False) == "none"
    assert choose_read_effort(8000, 500, 1, False) == "low"
    assert choose_read_effort(200, 2400, 1, False) == "low"
    assert choose_read_effort(200, 200, 2, False) == "none"
    assert choose_read_effort(200, 200, 3, True) == "low"

    assert choose_discover_effort(1) == "low"
    assert choose_discover_effort(2, topic_count=50) == "high"

    assert choose_synthesize_effort("flash", 0, False, 1) == "low"
    assert choose_synthesize_effort("brief", 0, False, 1) == "low"
    assert choose_synthesize_effort("integrated", 0, False, 1) == "medium"
    assert choose_synthesize_effort("panorama", 0, False, 1) == "high"
    assert choose_synthesize_effort("correction", 0, False, 1) == "high"
    assert choose_synthesize_effort("brief", 1, False, 2) == "high"

    assert choose_ask_effort("hello", 1, 1, False, "auto") == "low"
    assert choose_ask_effort("对比两种方案风险", 1, 1, False, "auto") == "high"
    assert choose_ask_effort("hello", 12, 1, False, "auto") == "high"
    assert choose_ask_effort("hello", 1, 3, False, "auto") == "high"
    assert choose_ask_effort("hello", 1, 1, True, "auto") == "high"
    assert choose_ask_effort("hello", 1, 1, False, "max", ("none", "low", "medium", "high", "max")) == "max"
    assert choose_ask_effort("hello", 1, 1, False, "medium", ("low", "high")) == "low"
    assert choose_ask_effort("hello", 1, 1, False, "deep", ("none", "low", "high")) == "high"
    assert choose_ask_effort("对比分析", 10, 3, True, "fast", ("none", "low", "high")) == "low"


def test_pii_redaction_masks_sensitive_data_and_preserves_ids() -> None:
    payload = {
        "segment_id": "seg-13800138000",
        "obs_id": "obs-alice@example.com",
        "span": "0:20",
        "text": "联系手机 +86 138-1234-5678，QQ: 123456789，邮箱 dev@company.org，密钥 sk-abcdef1234567890，token Bearer secretTok999 gho_xyz123456789",
    }
    redacted = redact_payload_pii(payload)
    assert redacted["segment_id"] == "seg-13800138000"
    assert redacted["obs_id"] == "obs-alice@example.com"
    assert redacted["span"] == "0:20"
    txt = redacted["text"]
    assert len(txt) == len(payload["text"])  # length-preserving!
    assert "138-1234-5678" not in txt and "[手机号]" in txt
    assert "123456789" not in txt and "[QQ号]" in txt
    assert "dev@company.org" not in txt and "[邮箱]" in txt
    assert "sk-abcdef1234567890" not in txt
    assert "secretTok999" not in txt
    assert "gho_xyz123456789" not in txt
    assert txt.count("[REDACTED]") >= 3


def test_fetch_model_reasoning_levels_and_cache() -> None:
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        assert req.url.path == "/v1/models"
        return httpx.Response(200, json={"data": [{"id": "group/inforadar2-deepseek-v41-flash", "display_name": "InfoRadar2 Flash", "reasoning_levels": ["none", "low", "medium", "high", "max"]}]})

    client = MagpieClient(base_url="http://127.0.0.1:3425/v1", api_key="k", client=httpx.Client(transport=httpx.MockTransport(handler)))
    info1 = client.fetch_model_reasoning_levels(ttl_seconds=60.0)
    info2 = client.fetch_model_reasoning_levels(ttl_seconds=60.0)
    assert calls["n"] == 1
    assert info1 == info2
    assert info1["source"] == "magpie"
    assert info1["display_name"] == "InfoRadar2 Flash"
    assert info1["reasoning_levels"] == ["none", "low", "medium", "high", "max"]


def test_alert_severity_calibration_and_budget_protection() -> None:
    cfg = RuntimeConfig(max_cards_per_issue=2)
    c_crit = TopicSelectionCandidate("t-crit", ("s1",), ("c1",), 1, 1, has_alert=True, alert_severity="critical", negative_match_score=2.0)
    c_high = TopicSelectionCandidate("t-high", ("s2",), ("c2",), 1, 1, has_alert=True, alert_severity="high", negative_match_score=2.0)
    c_med = TopicSelectionCandidate("t-med", ("s3",), ("c3",), 1, 1, has_alert=True, alert_severity="medium", negative_match_score=2.0)
    c_low = TopicSelectionCandidate("t-low", ("s4",), ("c4",), 1, 1, has_alert=True, alert_severity="low", negative_match_score=2.0)
    # Medium/low keep negative-rule immunity and +35 boost, but do NOT bypass max_cards_per_issue.
    assert score_topic_candidate(c_med) == score_topic_candidate(TopicSelectionCandidate("t-clean", ("s3",), ("c3",), 1, 1, has_alert=True, alert_severity="medium"))
    assert score_topic_candidate(c_high) > score_topic_candidate(c_med)
    selected = select_topics_for_issue([c_crit, c_high, c_med, c_low], cfg)
    assert set(selected) == {"t-crit", "t-high"}


def test_discover_pass2_high_effort_threshold_8_and_chunked_merge() -> None:
    efforts: list[tuple[str, str]] = []
    lock = threading.Lock()

    class _Mock(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")

        def is_configured(self) -> bool:
            return True

        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            eff = str(kwargs.get("reasoning_effort"))
            qk = str(kwargs.get("quarantine_key"))
            with lock:
                efforts.append((qk, eff))
            if "proposed_topics" in payload:
                props = payload["proposed_topics"]
                if len(props) >= 2:
                    return {"merges": [{"from_tid": props[1]["tid"], "into_tid": props[0]["tid"]}]}
                return {"merges": []}
            return {
                "assignments": [
                    {
                        "obs_id": o["obs_id"],
                        "create_new": True,
                        "identity": {"subject": o["facts"][0]["subject"], "event": o["facts"][0]["claim"], "version": "", "phase": "initial", "central_question": "q?"},
                    }
                    for o in payload["observations"]
                ]
            }

    # 9 new topics (>8 threshold!) triggers Pass 2 at effort="high".
    mock = _Mock()
    obs_9 = [_obs(f"o-{i}", f"独立议题{i}", f"事件{i}") for i in range(9)]
    new_topics, _ = llm_discover_topics(mock, obs_9, [], 1_798_300_000_000, batch_size=5, max_workers=2)
    assert any(k == "discover:consolidate" and e == "high" for k, e in efforts)
    assert len(new_topics) == 8

    # >80 topics triggers chunked Pass 2 merges (2 chunks of 80 & 10) + final cross-chunk consolidation.
    efforts.clear()
    obs_90 = [_obs(f"b-{i}", f"大议题{i}", f"事件{i}") for i in range(90)]
    new_90, _ = llm_discover_topics(mock, obs_90, [], 1_798_300_000_000, batch_size=45, max_workers=2)
    cons_calls = [(k, e) for k, e in efforts if k.startswith("discover:cons:")]
    assert {k for k, _ in cons_calls} >= {"discover:cons:0", "discover:cons:1", "discover:cons:final"}
    assert all(e == "high" for _, e in cons_calls)
    assert len(new_90) == 87  # 90 - 3 merges (chunk0, chunk1, final)

    # llm_synthesize_card defaults effort from tier (panorama -> high, brief -> low).
    synth_efforts: list[str] = []

    class _SynthClient(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")

        def is_configured(self) -> bool:
            return True

        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            synth_efforts.append(str(kwargs.get("reasoning_effort")))
            return {"title": "T", "summary": "S", "tier": payload["target_tier"], "statements": []}

    cov = CoverageSnapshot(captured_ms=1, overall_status=CoverageStatus.COMPLETE)
    sc = _SynthClient()
    llm_synthesize_card(sc, Topic(tid="t1", subject="S", episode="e", opened_ms=1), obs_9[:1], [], [], cov, CardTier.PANORAMA, 300)
    llm_synthesize_card(sc, Topic(tid="t1", subject="S", episode="e", opened_ms=1), obs_9[:1], [], [], cov, CardTier.BRIEF, 150)
    assert synth_efforts == ["high", "low"]


def test_replace_topic_members_pagination_same_day_alerts_and_redundant_cycle_skip(tmp_path: Path) -> None:
    init_databases(tmp_path)
    r_conn, d_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    try:
        radar, derived, ops = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn), SqliteOpsStore(o_conn)
        clock = _Clock()
        # Ingest 12 artifacts sharing the same known_ms (tests keyset pagination!).
        envs = [
            ArtifactEnvelope(uid=f"u-{i}", source="coolapk", channel="c1", native_id=f"n-{i}", rev=1, posted_ms=1000 + i, received_ms=1000, known_ms=5000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text=f"分页条目 {i}"))
            for i in range(12)
        ]
        persisted = radar.ingest_batch_with_checkpoint(envs, "s", "c", 5000)

        # Verify replace_topic_members clears stale membership atomically.
        seg = Segment(segment_id="seg-rep", artifact_a=persisted[0].a, artifact_uid=persisted[0].uid, source="coolapk", channel="c1", scope=ArtifactScope.PUBLIC, posted_ms=1000, text="分页条目 0", speaker_roles=("author",), span_start=0, span_end=6, digest="d-rep")
        derived.save_segments([seg])
        o_rep = _obs("obs-rep", "S", seg_id="seg-rep")
        derived.save_observations([o_rep])
        derived.link_topic_members([("t-old", "seg-rep", "obs-rep", 100)])
        derived.replace_topic_members([("t-new", "seg-rep", "obs-rep", 200)])
        assert derived.get_topic_observations("t-old") == ()
        assert len(derived.get_topic_observations("t-new")) == 1

        # P1-06: pagination reads past cached items when limit < total cached.
        class _CountingReader:
            def __init__(self) -> None:
                self.seen: list[str] = []

            def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
                out = []
                for s in segments:
                    self.seen.append(s.text)
                    out.append(_obs(f"obs-{s.segment_id}", "警报事件", s.text, seg_id=s.segment_id, alert_severity="high"))
                return tuple(out)

        reader = _CountingReader()
        rep = run_blind_read(radar, derived, reader, clock, RuntimeConfig(env="shadow", batch_segments=2), limit=3)
        assert rep.observations_saved >= 3
        # Run again with limit=2: must skip cached and advance to unread items!
        rep2 = run_blind_read(radar, derived, reader, clock, RuntimeConfig(env="shadow", batch_segments=2), limit=2)
        assert rep2.skipped_cached >= 1 and rep2.observations_saved >= 2

        # P1-17: Distinct same-day alerts emit distinct alert slot IDs.
        t1 = Topic(tid="t-a1", subject="漏洞一", episode="init", opened_ms=1000)
        t2 = Topic(tid="t-a2", subject="漏洞二", episode="init", opened_ms=2000)
        radar.upsert_topics([t1, t2])
        s1 = derived.get_segments_for_artifact(persisted[1].a)[0]
        s2 = derived.get_segments_for_artifact(persisted[2].a)[0]
        o1 = _obs("oa1", "漏洞一", "CVE 严重漏洞一", seg_id=s1.segment_id, alert_severity="high")
        o2 = _obs("oa2", "漏洞二", "CVE 严重漏洞二", seg_id=s2.segment_id, alert_severity="critical")
        derived.save_observations([o1, o2])
        derived.replace_topic_members([(t1.tid, s1.segment_id, o1.obs_id, 1000), (t2.tid, s2.segment_id, o2.obs_id, 2000)])
        cov = CoverageSnapshot(captured_ms=clock.now_ms(), overall_status=CoverageStatus.COMPLETE)
        cfg = RuntimeConfig(env="shadow", cadence_modes=("mode_a",))
        first_batch = compose_issues_for_modes([t1], radar, derived, clock, cfg, cov, "2026-12-28", deterministic_only=True)
        for ts, iss in first_batch:
            radar.publish_issue_bundle(ts, iss, (), ())
        assert any(iss.id == "2026-12-28-mode_a-alert" for _, iss in first_batch)
        second_batch = compose_issues_for_modes([t1, t2], radar, derived, clock, cfg, cov, "2026-12-28", deterministic_only=True)
        new_alert_ids = [iss.id for _, iss in second_batch if iss.kind == IssueKind.ALERT]
        assert len(new_alert_ids) == 1 and new_alert_ids[0].startswith("2026-12-28-mode_a-alert-")
        assert [c.tid for _, iss in second_batch if iss.kind == IssueKind.ALERT for c in iss.cards] == ["t-a2"]

        # P1-17: run_cycle skips redundant paid Discover/Compose when 0 new obs & digests exist.
        for a in persisted:
            segs = derived.get_segments_for_artifact(a.a)
            if not segs:
                sg = Segment(segment_id=f"sg-fill-{a.a}", artifact_a=a.a, artifact_uid=a.uid, source=a.source, channel=a.channel, scope=a.scope, posted_ms=a.posted_ms, text=a.body.text, speaker_roles=("author",), span_start=0, span_end=len(a.body.text), digest=f"df-{a.a}")
                derived.save_segments([sg])
                derived.save_observations([_obs(f"of-{a.a}", "S", seg_id=sg.segment_id)])
            else:
                for sg in segs:
                    if not derived.has_any_observation(sg.segment_id):
                        derived.save_observations([_obs(f"of-{sg.segment_id}", "S", seg_id=sg.segment_id)])

        class _NoopDelivery:
            is_shadow_sink = True

            def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]:
                return True, "ok"

        rt = AppRuntime(
            env="shadow", data_root=tmp_path, web_root=tmp_path, config=cfg,
            radar_store=radar, derived_store=derived, ops_store=ops, object_store=None,
            clock=clock, reader=reader, synthesizer=None, delivery=_NoopDelivery(),
            hybrid_search=None, budget=None,
            init_fn=lambda: {}, bridge_v1_fn=lambda *_: {}, rebuild_derived_fn=lambda: 0,
            restore_drill_fn=lambda *_: {}, erase_fn=lambda *_: {}, hindsight_fn=lambda *_: {},
        )
        # Publish t2 alert first so no unissued critical alert remains.
        for ts, iss in second_batch:
            if iss.kind == IssueKind.ALERT:
                radar.publish_issue_bundle(ts, iss, (), ())
        cyc = run_cycle(rt, day_label="2026-12-28", deterministic_only=True)
        assert cyc["observations_saved"] == 0 and cyc.get("skipped_redundant_cycle") is True
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_per_connection_rlock_prevents_concurrent_savepoint_race(tmp_path: Path) -> None:
    init_databases(tmp_path)
    conn = open_sqlite(tmp_path / "radar.sqlite")
    errors: list[Exception] = []
    try:
        def _worker(idx: int) -> None:
            try:
                with transaction(conn):
                    conn.execute("INSERT INTO topic(tid, subject, episode, opened_ms) VALUES (?, ?, ?, ?);", (f"t-{idx}", f"S{idx}", "e", idx))
                    # Nested same-thread savepoint still works cleanly via RLock!
                    with transaction(conn):
                        conn.execute("INSERT INTO topic(tid, subject, episode, opened_ms) VALUES (?, ?, ?, ?);", (f"t-in-{idx}", f"SI{idx}", "e", idx))
                    time.sleep(0.01)
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_worker, args=(i,)) for i in range(6)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        assert not errors
        assert conn.execute("SELECT COUNT(*) FROM topic;").fetchone()[0] == 12
    finally:
        conn.close()


def test_main_delivery_adapter_and_cli_parsers(tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.delenv("VAPID_PRIVATE_KEY", raising=False)
    monkeypatch.delenv("VAPID_SUBJECT", raising=False)
    posted: list[tuple[str, bytes]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        posted.append((str(req.url), req.content))
        return httpx.Response(200, text="ok")

    adapter = MainDeliveryAdapter(
        tmp_path,
        webhook_url="https://hooks.example.test/notify?token=SUPERSECRET123",
        deadman_url="https://hc.example.test/ping?key=DEADMANSECRET456",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert adapter.is_shadow_sink is False
    issue = Issue(
        id="2026-12-28-mode_a-pm", slot="2026-12-28-mode_a-pm", kind=IssueKind.DIGEST,
        at_ms=1000, a_max=1, i_max=1, fmt=1,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A),
        coverage=CoverageSnapshot(captured_ms=1000, overall_status=CoverageStatus.COMPLETE, receipt_line="ok"),
        cards=(Card(card_id="c1", tid="t1", tier=CardTier.BRIEF, title="测试标题", summary="摘要"),),
        digest="晚间全景",
    )
    ok, receipt = adapter.send_issue(issue, "webhook")
    assert ok is True and "SUPERSECRET123" not in receipt
    dm_ok, dm_receipt = adapter.ping_deadman()
    assert dm_ok is True and "DEADMANSECRET456" not in dm_receipt
    entries = adapter.read_entries()
    assert len(entries) == 1 and "SUPERSECRET123" not in json.dumps(entries)
    assert len(posted) == 2

    parser = build_cli_parser()
    a1 = parser.parse_args(["ask", "CP33 怎么看", "--limit", "10", "--effort", "high", "--json"])
    assert a1.command == "ask" and a1.query == "CP33 怎么看" and a1.effort == "high" and a1.as_json is True
    a2 = parser.parse_args(["index-vectors", "--limit", "1234"])
    assert a2.command == "index-vectors" and a2.limit == 1234
    a3 = parser.parse_args(["sync-and-cycle", "--v1-db", "/tmp/radar.db", "--since-days", "3", "--backup"])
    assert a3.command == "sync-and-cycle" and a3.v1_db == "/tmp/radar.db" and a3.backup is True
    a4 = parser.parse_args(["maintain"])
    assert a4.command == "maintain"


def test_memory_storage_pragmas_gzip_archive_backup_prune_and_derived_dir(tmp_path: Path, monkeypatch: Any) -> None:
    import gzip

    from inforadar import bootstrap
    from inforadar.adapters.sqlite.connection import wal_truncate_checkpoint
    from inforadar.usecases.maintain import archive_cold_artifacts
    from ops.backup import prune_old_backups, run_backup

    cfg = RuntimeConfig()
    assert cfg.vector_precision == "float16"
    assert cfg.vector_hot_cache_max_mb == 64
    assert cfg.backup_keep_snapshots == 7

    data_root = tmp_path / "data"
    init_databases(data_root)
    conn = open_sqlite(data_root / "radar.sqlite")
    try:
        assert conn.execute("PRAGMA cache_size;").fetchone()[0] == -16000
        assert conn.execute("PRAGMA mmap_size;").fetchone()[0] == 67108864
        assert conn.execute("PRAGMA journal_size_limit;").fetchone()[0] == 33554432
        assert len(wal_truncate_checkpoint(conn)) == 3

        # Cold archival writes gzip-compressed .json.gz for private/cited items.
        radar = SqliteRadarStore(conn)
        old_ms = 1_000_000
        now_ms = old_ms + 200 * 86_400_000
        radar.ingest_batch_with_checkpoint(
            [ArtifactEnvelope(uid="u-old", source="tg_group", channel="g1", native_id="n1", rev=1, posted_ms=old_ms, received_ms=old_ms, known_ms=old_ms, scope=ArtifactScope.PRIVATE, storage=StorageTier.HOT, body=ArtifactBody(text="私密冷归档测试" * 20))],
            "s", "c", old_ms,
        )
        arch_dir = tmp_path / "archive"
        rep = archive_cold_artifacts(radar, _Clock(now_ms), cfg, archive_dir=arch_dir)
        assert rep.archived_cold == 1
        gz_file = arch_dir / "artifact_1.json.gz"
        assert gz_file.is_file()
        assert "私密冷归档测试" in gzip.decompress(gz_file.read_bytes()).decode("utf-8")
    finally:
        conn.close()

    # prune_old_backups keeps only newest N validated snapshots.
    backup_root = tmp_path / "backups"
    for i in range(5):
        run_backup(data_root, backup_root, snapshot_id=f"2026122{i}T000000Z")
    # Unrelated directory without manifest.json must NOT be deleted.
    keep_misc = backup_root / "not-a-snapshot"
    keep_misc.mkdir(parents=True)
    pruned = prune_old_backups(backup_root, keep=2)
    assert pruned == 3
    remaining = sorted(p.name for p in backup_root.iterdir() if p.is_dir())
    assert remaining == ["20261223T000000Z", "20261224T000000Z", "not-a-snapshot"]

    # INFORADAR_DERIVED_DIR routes derived.sqlite to a separate directory cleanly.
    ext_parent = tmp_path / "ext_parent"
    ext_main = ext_parent / "main"
    nvme_derived = tmp_path / "nvme_derived"
    init_databases(ext_main)
    init_databases(nvme_derived)
    monkeypatch.setattr(bootstrap, "DEFAULT_DATA_PARENT", ext_parent)
    monkeypatch.setenv("INFORADAR_DERIVED_DIR", str(nvme_derived))
    rt = bootstrap.build_runtime(env="main", data_root=None, open_existing_dbs=True, offline=True)
    try:
        assert rt.data_root == ext_main
        assert rt.derived_store is not None
        assert len(rt.wal_checkpoint_fn()) == 3  # type: ignore[misc]
        assert callable(rt.maintain_fn)
        m_res = rt.maintain_fn()  # type: ignore[misc]
        assert "archived_cold" in m_res and "vectors_compacted" in m_res and "pruned_backups" in m_res
    finally:
        if rt.close_fn is not None:
            rt.close_fn()


def test_light_projections_two_stage_compose_read_skip_and_sqlite_sizing(tmp_path: Path) -> None:
    from inforadar.bootstrap import _sqlite_open_opts
    from inforadar.usecases.compose_sweep import select_and_sweep_topics

    # Per-role SQLite sizing + USB-C mmap_size=0 safety.
    assert _sqlite_open_opts(Path("/Volumes/portable/InfoRadar2Data/main/radar.sqlite"), "radar", True) == {"cache_kib": 8000, "mmap_bytes": 0, "temp_store": "FILE"}
    assert _sqlite_open_opts(Path("/Volumes/portable/InfoRadar2Data/main/derived.sqlite"), "derived", True) == {"cache_kib": 4000, "mmap_bytes": 0, "temp_store": "FILE"}
    assert _sqlite_open_opts(Path("/Volumes/portable/InfoRadar2Data/main/ops.sqlite"), "ops", True) == {"cache_kib": 2000, "mmap_bytes": 0, "temp_store": "FILE"}
    assert _sqlite_open_opts(Path("/Volumes/portable/InfoRadar2Data/main/derived.sqlite"), "derived", False) == {"cache_kib": 16000, "mmap_bytes": 0, "temp_store": "FILE"}
    nvme_opts = _sqlite_open_opts(Path("/tmp/local_derived/derived.sqlite"), "derived", True)
    assert nvme_opts["mmap_bytes"] == 33554432 and nvme_opts["temp_store"] == "FILE"

    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite", temp_store="FILE")
    d_conn = open_sqlite(tmp_path / "derived.sqlite", temp_store="FILE")
    try:
        radar, derived = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn)
        envs = [
            ArtifactEnvelope(uid=f"lp-{i}", source="coolapk" if i % 2 == 0 else "bilibili", channel="c1", native_id=f"n-{i}", rev=1, posted_ms=1000 + i, received_ms=1000, known_ms=2000 + i, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text=f"轻量投影条目 {i}"))
            for i in range(4)
        ]
        persisted = radar.ingest_batch_with_checkpoint(envs, "s", "c", 2000)
        assert [p.a for p in persisted] == [1, 2, 3, 4]
        assert list(radar.list_distinct_sources()) == ["bilibili", "coolapk"]
        headers = radar.list_hot_artifact_headers_page(since_known_ms=0, limit=2)
        assert len(headers) == 2 and headers[0] == (1, 2000, "public")
        headers2 = radar.list_hot_artifact_headers_page(since_known_ms=headers[-1][1], after_a=headers[-1][0], limit=2)
        assert len(headers2) == 2 and headers2[0][0] == 3

        # Segments & observations for projections + two-stage compose test.
        segs = [Segment(segment_id=f"sg-{p.a}", artifact_a=p.a, artifact_uid=p.uid, source=p.source, channel="c1", scope=ArtifactScope.PUBLIC, posted_ms=1000 + p.a, text=f"正文 {p.a}", speaker_roles=("author",), span_start=0, span_end=4, digest=f"dg-{p.a}") for p in persisted]
        derived.save_segments(segs)
        assert derived.get_segment_artifact_map([s.segment_id for s in segs]) == {f"sg-{p.a}": p.a for p in persisted}

        obs_list = [_obs(f"op-{i}", f"话题{i}", f"量子芯片实测 {i}", seg_id=segs[i].segment_id, created_ms=1000 + i, alert_severity="critical" if i == 3 else None) for i in range(4)]
        derived.save_observations(obs_list)
        page1 = derived.list_recent_observations_page(since_ms=0, limit=2)
        page2 = derived.list_recent_observations_page(since_ms=0, before_ms=page1[-1].created_ms, before_obs_id=page1[-1].obs_id, limit=2)
        assert [o.obs_id for o in page1] + [o.obs_id for o in page2] == ["op-3", "op-2", "op-1", "op-0"]
        assert len(list(derived.iter_matching_recent_observations("量子芯片", ["量子"], limit=10))) == 4

        topics = [Topic(tid=f"tp-{i}", subject=f"话题{i}", episode="init", opened_ms=1000 + i) for i in range(4)]
        radar.upsert_topics(topics)
        derived.replace_topic_members([(topics[i].tid, segs[i].segment_id, obs_list[i].obs_id, 2000) for i in range(4)])
        obs_only = derived.list_topic_observations_only([t.tid for t in topics])
        assert set(obs_only.keys()) == {"tp-0", "tp-1", "tp-2", "tp-3"}

        # Issue summaries & streaming card match.
        iss_a = Issue(id="i-a", slot="2026-12-28-mode_a-pm", kind=IssueKind.DIGEST, at_ms=2000, a_max=4, i_max=0, fmt=1, recipe=IssueRecipe(mode=CadenceMode.MODE_A), coverage=CoverageSnapshot(captured_ms=2000, overall_status=CoverageStatus.COMPLETE), cards=(Card(card_id="ca", tid="tp-3", tier=CardTier.BRIEF, title="特殊关键词", summary="命中内容"),), digest="d-a")
        iss_b = Issue(id="i-b", slot="2026-12-28-mode_b-am", kind=IssueKind.DIGEST, at_ms=3000, a_max=4, i_max=0, fmt=1, recipe=IssueRecipe(mode=CadenceMode.MODE_B), coverage=CoverageSnapshot(captured_ms=3000, overall_status=CoverageStatus.COMPLETE), cards=(), digest="d-b")
        radar.publish_issue_bundle((), iss_a, (), ())
        radar.publish_issue_bundle((), iss_b, (), ())
        assert radar.count_issues() == 2
        sum_all = radar.list_issue_summaries(limit=10)
        assert [s.id for s in sum_all] == ["i-b", "i-a"] and sum_all[1].card_count == 1
        assert [s.id for s in radar.list_issue_summaries(limit=10, mode="mode_a")] == ["i-a"]
        matched_cards = list(radar.iter_matching_issue_cards("特殊关键词", ["特殊"], issue_limit=10))
        assert len(matched_cards) == 1 and matched_cards[0][0] == "i-a" and matched_cards[0][2].card_id == "ca"

        # Two-stage compose hydrates ONLY the winning topic's artifact body!
        hydrated_as: list[int] = []
        orig_get_art = radar.get_artifact

        def _spy_get_art(a: int) -> ArtifactEnvelope | None:
            hydrated_as.append(a)
            return orig_get_art(a)

        radar.get_artifact = _spy_get_art  # type: ignore[method-assign]
        bundles = select_and_sweep_topics(topics, radar, derived, RuntimeConfig(max_cards_per_issue=1), 5000)
        assert len(bundles) == 1 and bundles[0].topic.tid == "tp-3"
        assert hydrated_as == [persisted[3].a]

        # read.py skips _index_artifact_derived when segments already exist in derived_store.
        fts_calls = {"n": 0}
        orig_fts_batch = derived.index_fts_batch

        def _spy_fts(entries: Sequence[tuple[str, int, str, int]]) -> None:
            fts_calls["n"] += 1
            orig_fts_batch(entries)

        derived.index_fts_batch = _spy_fts  # type: ignore[method-assign]

        class _NoopReader:
            def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
                return ()

        rep = run_blind_read(radar, derived, _NoopReader(), _Clock(), RuntimeConfig(env="shadow"), limit=10)
        assert rep.skipped_cached == 4 and fts_calls["n"] == 0
    finally:
        r_conn.close()
        d_conn.close()


def test_dual_audit_fts_or_budget_skip_watch_validation_local_isolation_and_schedule(tmp_path: Path) -> None:
    from inforadar.adapters.sqlite.derived_helpers import format_fts_query
    from inforadar.entrypoints.jobs import create_watch_intent
    from inforadar.usecases.discover import discover_topics
    from inforadar.usecases.publish import dispatch_outbox

    # FTS5 OR query + CJK Ext-A support.
    assert format_fts_query("量子 芯片 量子") == '"量子" OR "芯片"'
    assert '"㐀"' in format_fts_query("㐀 测试")

    # Local-only card exclusion in MainDeliveryAdapter.
    md = MainDeliveryAdapter(tmp_path, webhook_url="https://hooks.example.test/x", client=httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200))))
    local_only_issue = Issue(
        id="i-loc", slot="s-loc", kind=IssueKind.DIGEST, at_ms=1000, a_max=1, i_max=0, fmt=1,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A),
        coverage=CoverageSnapshot(captured_ms=1000, overall_status=CoverageStatus.COMPLETE),
        cards=(Card(card_id="card-local-t1-brief", tid="top-local-1", tier=CardTier.BRIEF, title="SECRET_LOCAL", summary="priv", unknowns=("local_scope_cloud_blocked",)),),
        digest="SECRET_LOCAL",
    )
    ok, receipt = md.send_issue(local_only_issue, "webhook")
    assert ok is True and "local-only:skipped" in receipt
    assert "SECRET_LOCAL" not in json.dumps(md.read_entries())

    init_databases(tmp_path)
    r_conn, d_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    try:
        radar, derived, ops = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn), SqliteOpsStore(o_conn)
        clock = _Clock(1_798_300_000_000)

        # Watch validation rejects negative backfill_days before committing intent.
        rt_w = AppRuntime(
            env="shadow", data_root=tmp_path, web_root=tmp_path, config=RuntimeConfig(env="shadow"),
            radar_store=radar, derived_store=derived, ops_store=ops, object_store=None,
            clock=clock, reader=object(), synthesizer=None, delivery=md,
            hybrid_search=None, budget=None,
            init_fn=lambda: {}, bridge_v1_fn=lambda *_: {}, rebuild_derived_fn=lambda: 0,
            restore_drill_fn=lambda *_: {}, erase_fn=lambda *_: {}, hindsight_fn=lambda *_: {},
        )
        try:
            create_watch_intent(rt_w, target="w-bad", query="test", backfill_days=-1)
            assert False, "expected ValueError"
        except ValueError:
            pass
        assert radar.load_active_intents("user", clock.now_ms()) == ()

        # Shadow env refuses non-ShadowSink delivery.
        try:
            dispatch_outbox(radar, md, clock, env="shadow")
            assert False, "expected RuntimeError"
        except RuntimeError:
            pass

        # Discover isolates LOCAL observations with top-local- prefix.
        loc_art = radar.ingest_batch_with_checkpoint(
            [ArtifactEnvelope(uid="loc-a1", source="local_notes", channel="priv", native_id="ln1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.LOCAL, storage=StorageTier.HOT, body=ArtifactBody(text="本地笔记"))],
            "s", "c-loc", 1000,
        )[0]
        derived.save_segments([Segment(segment_id="seg-loc-1", artifact_a=loc_art.a, artifact_uid=loc_art.uid, source="local_notes", channel="priv", scope=ArtifactScope.LOCAL, posted_ms=1000, text="本地笔记", speaker_roles=("author",), span_start=0, span_end=4, digest="d1")])
        loc_obs = Observation(
            obs_id="obs-loc-1", segment_id="seg-loc-1", segment_digest="d1", cache_key="ck1",
            reader_model="local-only-no-cloud", prompt_ver="v1", glossary_ver="g1",
            facts=(Fact(claim="本地笔记", subject="私人备忘", quote="本地笔记"),),
            unknowns=("local_scope_cloud_blocked",), created_ms=1000,
        )
        derived.save_observations([loc_obs])
        disc = discover_topics(radar, derived, clock, RuntimeConfig(env="shadow"), observations=[loc_obs])
        assert disc.active_topics and all(t.tid.startswith("top-local-") for t in disc.active_topics)

        # Budget exhausted skips BlindRead cleanly without writing fake empty observations.
        radar.ingest_batch_with_checkpoint(
            [ArtifactEnvelope(uid="b-1", source="coolapk", channel="c1", native_id="bn-1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="预算超限条目"))],
            "s", "c", 1000,
        )

        class _ShadowOk:
            is_shadow_sink = True

            def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]:
                return True, "ok"

        zero_budget_cfg = RuntimeConfig(env="shadow", daily_budget_usd_micro=0, cadence_modes=("mode_a",), digest_pm_hour=22)
        rt_b = AppRuntime(
            env="shadow", data_root=tmp_path, web_root=tmp_path, config=zero_budget_cfg,
            radar_store=radar, derived_store=derived, ops_store=ops, object_store=None,
            clock=_Clock(1_798_336_800_000),  # 10:00 UTC (< 22:00 PM hour!)
            reader=object(), synthesizer=None, delivery=_ShadowOk(),
            hybrid_search=None, budget=None,
            init_fn=lambda: {}, bridge_v1_fn=lambda *_: {}, rebuild_derived_fn=lambda: 0,
            restore_drill_fn=lambda *_: {}, erase_fn=lambda *_: {}, hindsight_fn=lambda *_: {},
        )
        res_skip = run_cycle(rt_b, respect_schedule=True)
        assert res_skip["budget_halted"] is True
        assert res_skip["observations_saved"] == 0
        assert res_skip["skipped_redundant_cycle"] is True
        assert [o.obs_id for o in derived.list_recent_observations(since_ms=0, limit=10)] == ["obs-loc-1"]
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()



