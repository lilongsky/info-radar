"""Unit tests for compaction, topic selection, constitution parsing, SQLite batch ops, and Phase 2 fixes."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

from inforadar.adapters.sqlite import (
    SqliteDerivedStore,
    SqliteOpsStore,
    SqliteRadarStore,
    init_databases,
    open_sqlite,
)
from inforadar.adapters.v1_bridge import V1BridgeSource, map_v1_row_to_envelope
from inforadar.contracts.artifact import (
    ArtifactBody,
    ArtifactEnvelope,
    ArtifactScope,
    CommentItem,
    Segment,
    StorageTier,
)
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord, WatchSpec
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import AlertSignal, EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.contracts.topic import Topic
from inforadar.domain.admission import build_canonical_artifact_text, segment_artifact
from inforadar.domain.preference import evaluate_watch_b0_b3
from inforadar.domain.selection import (
    TopicSelectionCandidate,
    parse_v1_constitution_to_intents,
    score_topic_candidate,
    select_topics_for_issue,
)
from inforadar.entrypoints.jobs import import_v1_intents
from inforadar.usecases.compose import compose_issues_for_modes
from inforadar.usecases.ingest import ingest_from_source
from inforadar.usecases.match import _deterministic_match_rule

_SYNTHETIC_CONSTITUTION = """# 个人兴趣宪法

## 优先收录

- 量子编译；RISC-V 调度
- AI 评测基准；多模型协作；CP33 散热器评测
- GPT 降智；astra；neon；skill

## 降低频率

- 促销活动；打卡帖

## 排除

- 不要水文推广；服务自建故障不进日报

## 最近反馈整理

- 手动高亮强正向：芯片实测对比；开源硬件 DIY 教程；iOS 开发技巧；长期复利投资讨论。
- note：GPT 降智实测属关注；astra 新特性与 neon 额度变化属关注；skill 工作流属关注；“这是广告”属明确负向。
- 统计倾向（非硬规则）：娱乐营销号与泛娱乐内容点踩较多，暂不优先；不扩展为平台或大类降频。
"""


class _FakeClock:
    def __init__(self, now: int) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


def _create_burst_v1_db(db_path: Path, rows: list[tuple[object, ...]]) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE raw_items (
            rowid INTEGER PRIMARY KEY, memory_id TEXT UNIQUE NOT NULL,
            source TEXT NOT NULL, channel_id TEXT NOT NULL, channel_name TEXT NOT NULL,
            message_id TEXT NOT NULL, author TEXT NOT NULL, timestamp TEXT NOT NULL,
            content TEXT NOT NULL, url TEXT, ocr_text TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active', received_at TEXT NOT NULL,
            highlighted INTEGER NOT NULL DEFAULT 0, media_json TEXT NOT NULL DEFAULT '[]',
            extra_json TEXT NOT NULL DEFAULT '{}', UNIQUE(source, channel_id, message_id)
        );
        """
    )
    conn.executemany(
        "INSERT INTO raw_items (memory_id,source,channel_id,channel_name,message_id,author,timestamp,content,url,ocr_text,status,received_at,highlighted,media_json,extra_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        rows,
    )
    conn.commit()
    conn.close()


def _make_obs(obs_id: str, seg_id: str, text: str, *, created_ms: int = 1000, alert: bool = False, reader_model: str = "test-model") -> Observation:
    return Observation(
        obs_id=obs_id, segment_id=seg_id, segment_digest=f"dig-{seg_id}", cache_key=f"ck-{obs_id}",
        reader_model=reader_model, prompt_ver="v1", glossary_ver="g1",
        facts=(Fact(claim=text, subject=text[:12], quote=text[:20]),),
        voices=(Voice(speaker_role=SpeakerRole.AUTHOR, position="neutral", rationale=text, evidence_kind=EvidenceKind.ANECDOTE, provenance=Provenance.FIRSTHAND, quote=text[:20]),),
        alert=AlertSignal(triggered=True, category="outage", reason=text, subject=text[:10]) if alert else None,
        created_ms=created_ms,
    )


def test_bilibili_section_packing_preserves_offsets() -> None:
    comments = tuple(CommentItem(comment_id=f"c{i}", author=f"u{i}", speaker_role="hot_comment", text=f"评论{i}") for i in range(12))
    art = ArtifactEnvelope(
        uid="bili-pack", source="bilibili", channel="up1", native_id="bv-pack",
        received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title="标题", text="正文", subtitles=tuple(f"字幕行{i}" for i in range(20)), hot_comments=comments),
    )
    canonical = build_canonical_artifact_text(art)
    segs = segment_artifact(art, max_segment_chars=800)
    # 1 main + 1 combined subtitle + 1 combined hot_comment = 3 segments (instead of 33!).
    assert len(segs) == 3
    for seg in segs:
        assert canonical[seg.span_start : seg.span_end] == seg.text


def test_tg_interleaved_burst_and_deterministic_timestamps(tmp_path: Path) -> None:
    db = tmp_path / "v1_burst.db"
    rows = [
        ("m1", "tg_group", "g1", "G1", "101", "Alice", "2026-12-20T23:50:00+00:00", "跨夜一", None, "", "active", "2026-12-20T23:50:01+00:00", 0, "[]", json.dumps({"tg_kind": "group"})),
        ("m2", "tg_group", "g2", "G2", "201", "Bob", "2026-12-20T23:55:00+00:00", "他群消息", None, "", "active", "2026-12-20T23:55:01+00:00", 0, "[]", json.dumps({"tg_kind": "group"})),
        ("m3", "tg_group", "g1", "G1", "102", "Carol", "2026-12-21T00:10:00+00:00", "跨夜二", None, "", "active", "2026-12-21T00:10:01+00:00", 0, "[]", json.dumps({"tg_kind": "group"})),
        ("m4", "tg_group", "g1", "G1", "103", "Dave", "bad-timestamp", "无时间", None, "", "active", "2026-12-21T00:15:00+00:00", 0, "[]", json.dumps({"tg_kind": "group"})),
    ]
    _create_burst_v1_db(db, rows)
    b1 = V1BridgeSource(db, clock=_FakeClock(1_766_200_000_000), tg_burst_window_ms=14_400_000, tg_burst_max_chars=2500)
    batch, cursor = b1.fetch_batch(None, limit=10)
    assert b1.last_raw_row_count == 4
    # g1 m1+m3 merged despite interleaved g2 m2; invalid timestamp m4 stays standalone.
    assert [e.native_id for e in batch] == ["burst:g1:101:102", "201", "103"]
    assert batch[0].body is not None
    assert "[12-20 23:50 Alice] 跨夜一" in batch[0].body.text
    assert "[12-21 00:10 Carol] 跨夜二" in batch[0].body.text
    assert b1._format_tg_line(batch[2]).startswith("[--:-- Dave]")
    assert json.loads(cursor or "{}")["memory_id"] == "m4"
    # Deterministic across different clock times.
    b2 = V1BridgeSource(db, clock=_FakeClock(1_799_999_999_000), tg_burst_window_ms=14_400_000, tg_burst_max_chars=2500)
    batch2, _ = b2.fetch_batch(None, limit=10)
    assert batch2[0].uid == batch[0].uid
    assert batch2[2].uid == batch[2].uid


def test_ingest_compacted_page_and_duplicate_checkpoint_advance(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_r = open_sqlite(data_root / "radar.sqlite")
    conn_o = open_sqlite(data_root / "ops.sqlite")
    try:
        radar = SqliteRadarStore(conn_r)
        ops = SqliteOpsStore(conn_o)
        clock = _FakeClock(1000)

        class _PagedSource:
            def __init__(self) -> None:
                self.calls = 0
                self.last_raw_row_count = 0

            def fetch_batch(self, cursor: str | None, limit: int = 200):  # noqa: ANN001, ANN201
                self.calls += 1
                if self.calls == 1:
                    self.last_raw_row_count = limit  # compacted down to 1 env from full page
                    env = ArtifactEnvelope(uid="u-p1", source="tg_group", channel="g1", native_id="b1", received_ms=1000, known_ms=1000, scope=ArtifactScope.PRIVATE, body=ArtifactBody(text="p1"))
                    return (env,), "cur-1"
                if self.calls == 2:
                    self.last_raw_row_count = limit  # all duplicates, empty batch, advancing cursor
                    return (), "cur-2"
                self.last_raw_row_count = 1
                env2 = ArtifactEnvelope(uid="u-p2", source="tg_group", channel="g1", native_id="b2", received_ms=1000, known_ms=1000, scope=ArtifactScope.PRIVATE, body=ArtifactBody(text="p2"))
                return (env2,), "cur-3"

            def sweep_revisions(self, since_ms: int, limit: int = 500):  # noqa: ANN001, ANN201
                return ()

        src = _PagedSource()
        rep = ingest_from_source(src, radar, ops, clock, RuntimeConfig(ingest_batch_size=3), stream="tg", max_items=10)
        assert src.calls == 3
        assert rep.ingested_count == 2
        assert radar.get_checkpoint("tg") is not None and radar.get_checkpoint("tg")[0] == "cur-3"
    finally:
        conn_r.close()
        conn_o.close()


def test_subtitle_compaction_preserves_canonical_offsets() -> None:
    sub = "".join(f"片段{i:04d}。" for i in range(1200))
    row = {
        "memory_id": "b1", "source": "bilibili", "channel_id": "up1", "channel_name": "UP1",
        "message_id": "bv99", "author": "UP", "timestamp": "2026-12-20T01:00:00+00:00",
        "content": "视频简介内容", "url": "https://b23.tv/99", "ocr_text": "",
        "received_at": "2026-12-20T01:01:00+00:00", "media_json": "[]",
        "extra_json": json.dumps({"title": "长字幕测试", "subtitle_text": sub}),
    }
    env = map_v1_row_to_envelope(row, known_ms=1_766_200_000_000, max_subtitle_chars=1200)
    assert env.body is not None and len(env.body.subtitles) == 1
    assert len(env.body.subtitles[0]) <= 1200 and "\n...\n" in env.body.subtitles[0]
    canonical = build_canonical_artifact_text(env)
    for seg in segment_artifact(env, max_segment_chars=500):
        assert canonical[seg.span_start : seg.span_end] == seg.text


def test_select_topics_mandatory_alerts_exceed_cap_and_quotas() -> None:
    cfg = RuntimeConfig(max_cards_per_issue=2, max_source_share=0.45, max_channel_cards=1)
    c_watch = TopicSelectionCandidate("t-watch", ("s1",), ("c1",), 1, 1, has_watch_match=True, negative_match_score=2.0, latest_ms=1)
    c_alert1 = TopicSelectionCandidate("t-alert1", ("s1",), ("c1",), 1, 1, has_alert=True, negative_match_score=2.0, latest_ms=2)
    c_alert2 = TopicSelectionCandidate("t-alert2", ("s2",), ("c2",), 1, 1, has_alert=True, latest_ms=3)
    c_ord = TopicSelectionCandidate("t-ord", ("s3",), ("c3",), 1, 3, positive_match_score=1.5, latest_ms=4)
    selected = select_topics_for_issue([c_ord, c_alert1, c_alert2, c_watch], cfg)
    # P1-11: ALL 3 mandatory alert/watch topics preserved even though max_cards_per_issue=2.
    assert set(selected) == {"t-watch", "t-alert1", "t-alert2"}
    assert selected[0] == "t-watch"
    assert score_topic_candidate(c_alert1) == score_topic_candidate(TopicSelectionCandidate("a-clean", ("s1",), ("c1",), 1, 1, has_alert=True))


def test_watch_empty_requirements_rejected() -> None:
    obs = _make_obs("o1", "s1", "无关天气新闻")
    w_empty = WatchSpec(target="w0", query="   ", expires_ms=999999, created_ms=100)
    assert evaluate_watch_b0_b3(w_empty, obs, "无关天气新闻", 200).matched is False
    w_terms = WatchSpec(target="w1", query="RTX 5090 现货", expires_ms=999999, created_ms=100)
    assert evaluate_watch_b0_b3(w_terms, obs, "无关天气新闻", 200).matched is False
    assert evaluate_watch_b0_b3(w_terms, obs, "RTX 5090 现货到了", 200).matched is True


def test_constitution_polarity_isolation_and_stable_ids() -> None:
    intents = parse_v1_constitution_to_intents(_SYNTHETIC_CONSTITUTION, now_ms=1000)
    assert any(r.kind == IntentKind.BOUNDARY and "水文" in (r.value or "") for r in intents)
    assert any(r.kind == IntentKind.RULE and "多模型" in (r.value or "") for r in intents)
    # Exclusion-only text mentioning "多模型" must NEVER produce a RULE intent.
    neg_only = parse_v1_constitution_to_intents("## 排除\n\n- 不要多模型水文\n", now_ms=1000)
    assert not any(r.kind == IntentKind.RULE for r in neg_only)
    # Stable SHA-256 custom IDs survive reordering / deletion.
    reordered = "## 优先收录\n\n- AI 评测基准；多模型协作；CP33 散热器评测\n- 量子编译；RISC-V 调度\n"
    t1 = {r.target for r in intents if r.target.startswith("positive:custom_") and any(k in (r.value or "") for k in ("量子编译", "AI 评测基准"))}
    t2 = {r.target for r in parse_v1_constitution_to_intents(reordered, now_ms=1000) if r.target.startswith("positive:custom_")}
    assert t1 == t2

    for sample in ["CP33 散热器评测", "GPT 降智实测对比", "astra 新特性", "neon 额度变化", "skill 工作流"]:
        obs = _make_obs(f"obs-{hash(sample)}", "seg-1", sample)
        assert any(r.kind == IntentKind.RULE and _deterministic_match_rule(obs, r, 2000) is not None for r in intents)


def test_sqlite_batch_chunking_and_atomic_spend_reserve(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn_d = open_sqlite(data_root / "derived.sqlite")
    conn_o = open_sqlite(data_root / "ops.sqlite")
    try:
        store = SqliteDerivedStore(conn_d)
        ops = SqliteOpsStore(conn_o)
        assert conn_d.execute("PRAGMA cache_size;").fetchone()[0] == -16000
        assert ops.reserve_spend_if_allowed("sp1", "2026-12-20", "shadow", "m", 600, 1000, 100) is True
        assert ops.reserve_spend_if_allowed("sp2", "2026-12-20", "shadow", "m", 500, 1000, 101) is False
        assert ops.reserve_spend_if_allowed("sp3", "2026-12-20", "shadow", "m", 400, 1000, 102) is True

        count = 1050
        segs = [Segment(segment_id=f"seg-{i}", artifact_a=1, artifact_uid="uid1", source="bilibili", channel="up1", scope=ArtifactScope.PUBLIC, posted_ms=1000 + i, text=f"测试 {i}", speaker_roles=("author",), span_start=0, span_end=4, digest=f"d-{i}") for i in range(count)]
        store.save_segments(segs)
        obs_list = [_make_obs(f"obs-{i}", f"seg-{i}", f"事实 {i}", created_ms=1000) for i in range(count)]
        store.save_observations(obs_list)
        assert len(store.list_existing_observation_segment_ids([s.segment_id for s in segs])) == count
        fetched = store.list_observations_for_segments([s.segment_id for s in segs])
        assert [o.obs_id for o in fetched] == sorted(o.obs_id for o in obs_list)
        store.link_topic_members([(f"t-{i % 5}", f"seg-{i}", f"obs-{i}", 2000) for i in range(count)])
        store.save_intent_matches([IntentMatch(match_id=f"im-{i}", segment_id=f"seg-{i}", obs_id=f"obs-{i}", intent_i=1, target="p", kind=IntentKind.RULE, matched=True, score=0.8, created_ms=3000) for i in range(count)])
        assert len(store.list_matches_for_observations([o.obs_id for o in obs_list])) == count
        store.index_fts_batch([(f"doc-{i}", i + 1, "量子 关键词", 4000) for i in range(count)])
        assert len(store.search_fts("量子", limit=10)) == 10
    finally:
        conn_d.close()
        conn_o.close()


def test_import_idempotent_active_match_filter_and_ungrounded_fallback(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    c_path = tmp_path / "constitution.md"
    c_path.write_text(_SYNTHETIC_CONSTITUTION, encoding="utf-8")
    conn_r = open_sqlite(data_root / "radar.sqlite")
    conn_d = open_sqlite(data_root / "derived.sqlite")
    try:
        radar, derived, clock = SqliteRadarStore(conn_r), SqliteDerivedStore(conn_d), _FakeClock(1_766_200_000_000)
        rt = SimpleNamespace(radar_store=radar, clock=clock, reader=object())
        r1 = import_v1_intents(rt, c_path)  # type: ignore[arg-type]
        r2 = import_v1_intents(rt, c_path)  # type: ignore[arg-type]
        assert r1["imported"] > 0 and r2["imported"] == 0 and r2["skipped"] == r1["total_parsed"]

        active_rec = radar.append_intent(IntentRecord(owner="user", target="positive:live", kind=IntentKind.RULE, at_ms=1000, value='{"keywords":["a"]}'))
        old_rec = radar.append_intent(IntentRecord(owner="user", target="positive:dead", kind=IntentKind.RULE, at_ms=1000, value='{"keywords":["b"]}'))
        radar.append_intent(IntentRecord(owner="user", target="positive:dead", kind=IntentKind.RULE, at_ms=1100, supersedes=old_rec.i, value=None))

        arts = [ArtifactEnvelope(uid=f"u{i}", source="bilibili", channel="up1", native_id=f"n{i}", received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, body=ArtifactBody(text=f"话题 {i}")) for i in range(2)]
        persisted = radar.ingest_batch_with_checkpoint(arts, "s", "c", 1000)
        topics = [Topic(tid="t0", subject="已撤回规则命中", episode="ep1", opened_ms=1000), Topic(tid="t1", subject="生效规则命中", episode="ep1", opened_ms=1000)]
        radar.upsert_topics(topics)
        segs = [Segment(segment_id=f"sg{i}", artifact_a=persisted[i].a, artifact_uid=persisted[i].uid, source="bilibili", channel="up1", scope=ArtifactScope.PUBLIC, posted_ms=1000, text=f"话题 {i}", speaker_roles=("author",), span_start=0, span_end=4, digest=f"dg{i}") for i in range(2)]
        derived.save_segments(segs)
        obs = [_make_obs(f"ob{i}", f"sg{i}", f"话题 {i}", created_ms=1000 + i) for i in range(2)]
        derived.save_observations(obs)
        derived.link_topic_members([(topics[i].tid, segs[i].segment_id, obs[i].obs_id, 1000) for i in range(2)])
        derived.save_intent_matches([
            IntentMatch(match_id="m-dead", segment_id="sg0", obs_id="ob0", intent_i=old_rec.i, target="positive:dead", kind=IntentKind.RULE, matched=True, score=1.0, created_ms=2000),
            IntentMatch(match_id="m-live", segment_id="sg1", obs_id="ob1", intent_i=active_rec.i, target="positive:live", kind=IntentKind.RULE, matched=True, score=0.5, created_ms=2000),
        ])

        class _BadSynth:
            def synthesize(self, topic, observations, disputes, required_cc, coverage, tier, target_chars, valid_artifact_as=None):  # noqa: ANN001, ANN201
                assert valid_artifact_as == {persisted[1].a}
                bad_cit = EvidenceCitation(sid="s-bad", tid=topic.tid, a=99999, span="0:1", quote="fake")
                return Card(card_id=f"card-{topic.tid}-brief", tid=topic.tid, tier=tier, title=topic.subject, summary="hallucinated", statements=(Statement(sid="s-bad", text="fake", citations=(bad_cit,)),))

            def compress(self, card, target_chars):  # noqa: ANN001, ANN201
                return card

        cov = CoverageSnapshot(captured_ms=2000, overall_status=CoverageStatus.COMPLETE, sources=(), receipt_line="ok")
        issues = compose_issues_for_modes(topics, radar, derived, clock, RuntimeConfig(max_cards_per_issue=1, cadence_modes=("mode_a",)), cov, "2026-12-20", synthesizer=_BadSynth())
        card = issues[0][1].cards[0]
        assert card.tid == "t1"
        assert all(c.a != 99999 for st in card.statements for c in st.citations)
    finally:
        conn_r.close()
        conn_d.close()
