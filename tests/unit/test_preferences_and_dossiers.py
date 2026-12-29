"""Unit tests for constitution sync, sub-keyword extraction, and isolated topic dossiers."""

from __future__ import annotations

import json
import stat
from pathlib import Path
from types import SimpleNamespace

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.domain.preference import resolve_active_intents
from inforadar.domain.selection import parse_v1_constitution_to_intents
from inforadar.entrypoints.http.dossiers_routes import dispatch_dossiers_route
from inforadar.usecases.constitution_sync import (
    merge_v1_preferences_into_constitution,
    sync_constitution_to_intents,
)
from inforadar.usecases.match import _deterministic_match_rule
from inforadar.usecases.topic_dossiers import (
    get_topic_dossier,
    import_v1_topic_dossiers,
    list_topic_dossiers,
)


class _FakeClock:
    def __init__(self, now: int) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


def _make_obs(obs_id: str, seg_id: str, text: str, created_ms: int = 1000) -> Observation:
    return Observation(
        obs_id=obs_id, segment_id=seg_id, segment_digest=f"dig-{seg_id}", cache_key=f"ck-{obs_id}",
        reader_model="test-model", prompt_ver="v1", glossary_ver="g1",
        facts=(Fact(claim=text, subject=text[:12], quote=text[:20]),),
        voices=(Voice(speaker_role=SpeakerRole.AUTHOR, position="neutral", rationale=text, evidence_kind=EvidenceKind.ANECDOTE, provenance=Provenance.FIRSTHAND, quote=text[:20]),),
        created_ms=created_ms,
    )


def _make_issue(issue_id: str, slot: str, cards: list[Card], at_ms: int = 2000) -> Issue:
    cov = CoverageSnapshot(captured_ms=at_ms, overall_status=CoverageStatus.COMPLETE, sources=(), receipt_line="ok")
    return Issue(
        id=issue_id, slot=slot, kind=IssueKind.DIGEST, at_ms=at_ms, a_max=0, i_max=0, digest="ok",
        recipe=IssueRecipe(mode=CadenceMode.MODE_A), cards=tuple(cards), coverage=cov,
    )


def test_sub_keyword_extraction_and_polarity_isolation() -> None:
    md = """# 个人兴趣宪法

## 优先收录

- AI 前沿突破；大模型与密码学

## 降低频率

- 促销活动；二游爆料

## 排除

- 仅过滤限时大促；不要某水文
- **packyAPI/packyCode**自身故障不进日报

## 最近反馈整理

- 手动高亮强正向：银行理财净值回撤与R1/R2风险解释；iOS相关正向。
- note：多模型协作属关注；“这是广告”属明确负向。
"""
    intents = parse_v1_constitution_to_intents(md, now_ms=1000)
    by_prefix = {
        "pos": [r for r in intents if r.kind == IntentKind.RULE and r.target.startswith("positive:custom_")],
        "demote": [r for r in intents if r.kind == IntentKind.RULE and r.target.startswith("demote:custom_")],
        "exc": [r for r in intents if r.kind == IntentKind.BOUNDARY and r.target.startswith("exclude:custom_")],
    }
    assert by_prefix["pos"] and by_prefix["demote"] and by_prefix["exc"]

    # Sub-keywords stripped of leading/trailing markers match bare observations.
    pos_samples = ["密码学新进展", "银行理财净值回撤", "R1 风险", "iOS 更新", "多模型协作"]
    for sample in pos_samples:
        obs = _make_obs(f"op-{hash(sample)}", "s1", sample)
        assert any(_deterministic_match_rule(obs, r, 2000) is not None for r in by_prefix["pos"]), sample

    exc_samples = ["限时大促活动", "某水文", "packyAPI 故障", "packyCode 挂了", "这是广告"]
    for sample in exc_samples:
        obs = _make_obs(f"oe-{hash(sample)}", "s1", sample)
        assert any(_deterministic_match_rule(obs, r, 2000) is not None for r in by_prefix["exc"]), sample

    # Filler words must not appear standalone in keywords.
    for rec in intents:
        kws = json.loads(rec.value or "{}").get("keywords", [])
        for filler in ("相关", "内容", "讨论", "问题"):
            assert filler not in kws

    # Strict section polarity isolation: exclusion text never yields RULE.
    only_exc = parse_v1_constitution_to_intents("## 排除\n\n- 不要大模型协作\n", now_ms=1000)
    assert len(only_exc) == 1 and only_exc[0].kind == IntentKind.BOUNDARY
    only_demote = parse_v1_constitution_to_intents("## 降低频率\n\n- 赛事八卦\n", now_ms=1000)
    assert len(only_demote) == 1 and only_demote[0].target.startswith("demote:custom_")


def test_merge_v1_preferences_read_only_and_unknown_slug(tmp_path: Path) -> None:
    v1_dir = tmp_path / "v1"
    mem_prefs = v1_dir / "memory" / "preferences"
    mem_prefs.mkdir(parents=True)
    const_path = v1_dir / "constitution.md"
    base_md = """# 个人兴趣宪法

## 优先收录

- 已有定制主题

## 降低频率

## 排除

## 最近反馈整理

- note：自定义反馈保留。
"""
    const_path.write_text(base_md, encoding="utf-8")

    # Missing prefs dir returns original text untouched.
    empty_const = tmp_path / "empty" / "constitution.md"
    empty_const.parent.mkdir()
    empty_const.write_text(base_md, encoding="utf-8")
    assert merge_v1_preferences_into_constitution(empty_const) == base_md
    assert merge_v1_preferences_into_constitution(tmp_path / "nonexistent.md") == ""

    (mem_prefs / "p1.md").write_text(
        "---\nstatus: active\nslug: ai-frontier-breakthroughs\ntitle: AI前沿\n---\n内容\n",
        encoding="utf-8",
    )
    (mem_prefs / "p2.md").write_text(
        "---\nstatus: archived\nslug: gaming-news-deprioritize\ntitle: 游戏降频\n---\n已归档\n",
        encoding="utf-8",
    )
    (mem_prefs / "p3.md").write_text(
        "---\nstatus: active\nslug: transit-api-outage-exclusion\ntitle: 排除故障\n---\n内容\n",
        encoding="utf-8",
    )
    (mem_prefs / "p4.md").write_text(
        "---\nstatus: active\nslug: narrow-noise-filter\ntitle: 噪音\n---\n内容\n",
        encoding="utf-8",
    )
    (mem_prefs / "p5.md").write_text(
        "---\nstatus: active\nslug: custom-synth-pref\ntitle: 合成生物学进展\ndescription: 关注合成生物学；不扩展为其他生物领域\n---\n",
        encoding="utf-8",
    )
    (mem_prefs / "p6.md").write_text(
        "---\nstatus: active\nslug: custom-synth-demote\ntitle: 明星八卦降频\ndescription: 降低娱乐八卦权重\n---\n",
        encoding="utf-8",
    )

    merged = merge_v1_preferences_into_constitution(const_path, v1_dir / "memory")
    # V1 original untouched.
    assert const_path.read_text(encoding="utf-8") == base_md
    assert "已有定制主题" in merged
    assert "自定义反馈保留。" in merged
    assert "后量子" in merged
    assert "packyAPI" in merged
    assert "二手机出售" in merged
    assert "合成生物学进展" in merged
    assert "不扩展为其他生物领域" not in merged
    assert "明星八卦降频" in merged
    assert "二游爆料" not in merged  # archived preference skipped

    intents = parse_v1_constitution_to_intents(merged, now_ms=1000)
    assert any(r.kind == IntentKind.RULE and "后量子" in (r.value or "") for r in intents)
    assert any(r.kind == IntentKind.RULE and r.target.startswith("demote:custom_") and "明星八卦降频" in (r.value or "") for r in intents)
    assert any(r.kind == IntentKind.BOUNDARY and "packyAPI" in (r.value or "") for r in intents)


def test_sync_constitution_retires_removed_custom_only(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_r = open_sqlite(data_root / "radar.sqlite")
    conn_d = open_sqlite(data_root / "derived.sqlite")
    try:
        radar, derived, clock = SqliteRadarStore(conn_r), SqliteDerivedStore(conn_d), _FakeClock(10_000)
        # Seed a Watch intent and a manual card-feedback intent that must survive sync.
        watch = radar.append_intent(IntentRecord(
            owner="user", target="watch:gpu", kind=IntentKind.WATCH, at_ms=5000,
            expires_ms=99_999_999, value=json.dumps({"query": "RTX 5090"}),
        ))
        fb = radar.append_intent(IntentRecord(
            owner="user", target="card:c-123", kind=IntentKind.RULE, at_ms=5000,
            value=json.dumps({"keywords": ["保留反馈"]}),
        ))
        # Seed one observation matching the second constitution revision.
        art = ArtifactEnvelope(uid="u1", source="bilibili", channel="up1", native_id="n1", received_ms=9000, known_ms=9000, scope=ArtifactScope.PUBLIC, body=ArtifactBody(text="RISC-V 工具链发布"))
        persisted = radar.ingest_batch_with_checkpoint([art], "s", "c", 9000)
        derived.save_segments([Segment(segment_id="sg1", artifact_a=persisted[0].a, artifact_uid="u1", source="bilibili", channel="up1", scope=ArtifactScope.PUBLIC, posted_ms=9000, text="RISC-V 工具链发布", speaker_roles=("author",), span_start=0, span_end=11, digest="d1")])
        derived.save_observations([_make_obs("ob1", "sg1", "RISC-V 工具链发布", created_ms=9000)])

        md1 = "## 优先收录\n\n- 旧规则主题\n- 保留主题\n"
        r1 = sync_constitution_to_intents(radar, derived, clock, md1)
        assert r1["imported"] == 2 and r1["retired"] == 0 and r1["triggered_reread"] is False

        clock._now = 20_000
        md2 = "## 优先收录\n\n- 保留主题\n- RISC-V 工具链\n"
        r2 = sync_constitution_to_intents(radar, derived, clock, md2)
        assert r2["imported"] == 1 and r2["retired"] == 1 and r2["skipped"] == 1
        assert r2["matches_recorded"] >= 1 and r2["triggered_reread"] is False

        active = resolve_active_intents(radar.load_active_intents("user", 20_000), 20_000)
        active_targets = {r.target for r in active}
        assert watch.target in active_targets
        assert fb.target in active_targets
        assert any("保留主题" in (r.value or "") for r in active)
        assert any("RISC-V 工具链" in (r.value or "") for r in active)
        assert not any("旧规则主题" in (r.value or "") for r in active)
    finally:
        conn_r.close()
        conn_d.close()


def test_topic_dossiers_import_linking_noise_reduction_and_routes(tmp_path: Path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    data_root = tmp_path / "data"
    init_databases(data_root)
    v1_mem = tmp_path / "v1" / "memory"
    topics_dir = v1_mem / "topics"
    topics_dir.mkdir(parents=True)
    monkeypatch.setenv("INFORADAR_V1_DB", str(tmp_path / "v1" / "radar.db"))

    # 1. Linked by >=2 entities (even with event_count=1 -> featured!)
    (topics_dir / "t-linked.md").write_text(
        "---\nmemory_id: m-linked\ntitle: 内存超频脉络\ndescription: DDR4 调参\n"
        "status: active\nupdated_at: 2026-12-20T10:00:00+00:00\nlast_event_at: 2026-12-21T10:00:00+00:00\n"
        "event_count: 1\npinned: false\nslug: ddr4-oc\nentity_names:\n- DDR4\n- XMP\n- BIOS\n---\n\n"
        "## 现状与定性\n\n仍在持续实测。\n\n## 关键时间线\n\n- 2026-12-20 首次记录。\n- 2026-12-21 复测稳定。\n",
        encoding="utf-8",
    )
    # 2. High-intent match with event_count=2 -> featured!
    (topics_dir / "t-intent.md").write_text(
        "---\nmemory_id: m-intent\ntitle: 量子密码进展\ndescription: 后量子加密算法\n"
        "status: active\nupdated_at: 2026-12-22T10:00:00+00:00\nevent_count: 2\nentity_names:\n- NIST\n---\n\n"
        "## 现状与定性\n\n标准推进中。\n",
        encoding="utf-8",
    )
    # 3. Noisy low-count dossier matching exclude rule -> NOT featured!
    (topics_dir / "t-noise.md").write_text(
        "---\nmemory_id: m-noise\ntitle: 限时大促活动汇总\ndescription: 加量不加价促销\n"
        "status: active\nupdated_at: 2026-12-23T10:00:00+00:00\nevent_count: 5\nentity_names:\n- 促销\n---\n",
        encoding="utf-8",
    )
    # 4. Archived dossier -> skipped on import.
    (topics_dir / "t-arch.md").write_text(
        "---\nmemory_id: m-arch\ntitle: 归档旧话题\nstatus: archived\nevent_count: 10\n---\n",
        encoding="utf-8",
    )
    # 5. Dense non-excluded (event_count=4) -> featured!
    (topics_dir / "t-dense.md").write_text(
        "---\nmemory_id: m-dense\ntitle: 路由器刷机笔记\ndescription: OpenWrt 固件升级\n"
        "status: active\nupdated_at: 2026-12-19T10:00:00+00:00\nevent_count: 4\nentity_names:\n- OpenWrt\n---\n",
        encoding="utf-8",
    )
    # 6. Sparse unrelated (event_count=1) -> NOT featured!
    (topics_dir / "t-sparse.md").write_text(
        "---\nmemory_id: m-sparse\ntitle: 路人甲闲聊\ndescription: 毫无后续\n"
        "status: active\nupdated_at: 2026-12-18T10:00:00+00:00\nevent_count: 1\n---\n",
        encoding="utf-8",
    )

    conn_r = open_sqlite(data_root / "radar.sqlite")
    try:
        radar, clock = SqliteRadarStore(conn_r), _FakeClock(30_000)
        radar.append_intent(IntentRecord(owner="user", target="positive:custom_11111111", kind=IntentKind.RULE, at_ms=1000, value=json.dumps({"keywords": ["后量子"]})))
        radar.append_intent(IntentRecord(owner="user", target="exclude:custom_22222222", kind=IntentKind.BOUNDARY, at_ms=1000, value=json.dumps({"keywords": ["限时大促"]})))
        radar.publish_issue_bundle([], _make_issue("iss-1", "2026-12-22-mode_a-pm", [
            Card(card_id="c1", tid="t1", tier=CardTier.BRIEF, title="新主板实测", summary="支持 DDR4 和 XMP 稳定性提升"),
        ], at_ms=25_000), [], [])
        rt = SimpleNamespace(data_root=data_root, radar_store=radar, clock=clock)

        # Auto-import on first read + 0600 file permissions + zero topic table writes.
        res = list_topic_dossiers(rt, filter_kind="featured")
        dossiers_file = data_root / "dossiers" / "v1_topics.json"
        assert dossiers_file.is_file()
        assert stat.S_IMODE(dossiers_file.stat().st_mode) == 0o600
        assert res["total"] == 5 and res["featured_count"] == 3 and res["linked_count"] == 1
        assert [d["id"] for d in res["dossiers"]] == ["m-linked", "m-intent", "m-dense"]
        assert res["dossiers"][0]["v2_cards"][0]["card_id"] == "c1"
        assert conn_r.execute("SELECT COUNT(*) FROM topic").fetchone()[0] == 0

        # Detail lookup & filters.
        detail = get_topic_dossier(rt, "m-linked")
        assert detail is not None and len(detail["timeline"]) == 2 and detail["v2_card_count"] == 1
        assert [d["id"] for d in list_topic_dossiers(rt, filter_kind="linked")["dossiers"]] == ["m-linked"]
        assert {d["id"] for d in list_topic_dossiers(rt, filter_kind="dense")["dossiers"]} == {"m-dense", "m-noise"}
        assert list_topic_dossiers(rt, filter_kind="recent")["dossiers"][0]["id"] == "m-noise"

        # HTTP routes dispatch (q defaults to all; import-v1 re-imports; 404 on missing).
        st, body = dispatch_dossiers_route("GET", "/api/dossiers", "q=闲聊", b"", rt)  # type: ignore[misc]
        assert st == 200 and body["filter"] == "all" and [d["id"] for d in body["dossiers"]] == ["m-sparse"]
        st, body = dispatch_dossiers_route("GET", "/api/dossiers", "filter=featured&limit=2", b"", rt)  # type: ignore[misc]
        assert st == 200 and len(body["dossiers"]) == 2
        st, body = dispatch_dossiers_route("GET", "/api/dossiers/m-linked", "", b"", rt)  # type: ignore[misc]
        assert st == 200 and body["id"] == "m-linked"
        st, _ = dispatch_dossiers_route("GET", "/api/dossiers/missing", "", b"", rt)  # type: ignore[misc]
        assert st == 404
        st, body = dispatch_dossiers_route("POST", "/api/dossiers/import-v1", "", b"", rt)  # type: ignore[misc]
        assert st == 200 and body["imported"] == 5
        assert dispatch_dossiers_route("GET", "/api/other", "", b"", rt) is None

        # Explicit direct import call.
        assert import_v1_topic_dossiers(tmp_path / "other", v1_mem)["imported"] == 5
    finally:
        conn_r.close()
