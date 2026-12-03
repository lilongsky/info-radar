from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import pytest

from app.db import blocked_channel_matcher, event_corroboration, stable_id
from app.jobs import digest
from app.memory.markdown_store import MarkdownStore
from app.memory.reflect import LOCAL_ZONE
from app.memory.entities import update_entities
from app.memory.topics import dream_topics, link_events_to_topics
from app.pipeline.analyze import Analysis, Analyzer
from app.pipeline.chat_distill import (ChatTopic, MapResult, dedup_tg_broadcast_rows, order_chat_event_members,
                                       order_chat_perspectives)
from app.pipeline.consolidate import consolidate_events
from app.schemas import CollectedItem
from app.search.local import salvage_local_evidence
from app.search.probe import probe_event, select_probe_candidates


def _config(settings, **values):
    return replace(settings, values={**settings.values, **values})


def _ingest_raw(db, source, channel_id, message_id, moment, content, *, channel_name=None, url=None,
                highlighted=False, extra=None):
    item = CollectedItem.model_validate({
        "source": source,
        "channel_id": channel_id,
        "channel_name": channel_name or channel_id,
        "message_id": message_id,
        "timestamp": moment,
        "content": content,
        "url": url,
        "author": channel_name or channel_id,
        "batch_meta": {"is_manual_highlight": highlighted},
        "extra": extra or {},
    })
    [item_id] = db.ingest([(item, "")])
    [row] = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    return row


def test_event_corroboration_distinguishes_tg_echo_from_cross_ecosystem():
    tg_only = [{"source": "tg_group", "channel_id": f"tg-{i}"} for i in range(6)]
    score, meta = event_corroboration(tg_only, 0.80)
    assert score == 0.80
    assert meta == {"base_score": 0.80, "corroboration_bonus": 0.0, "distinct_channels": 6, "distinct_sources": 1}

    wx_only = [{"source": "wechat_group", "channel_id": f"wx-{i}"} for i in range(4)]
    score, meta = event_corroboration(wx_only, 0.80)
    assert score == 0.81
    assert meta["corroboration_bonus"] == 0.01

    two_platforms = [*tg_only, {"source": "coolapk", "channel_id": "c1"}]
    score, meta = event_corroboration(two_platforms, 0.80)
    assert score == 0.83
    assert meta["corroboration_bonus"] == 0.03 and meta["distinct_sources"] == 2

    three_platforms = [*two_platforms, {"source": "wechat_mp", "channel_id": "mp1"}, {"source": "qq_group", "channel_id": "q1"}]
    score, meta = event_corroboration(three_platforms, 0.80)
    assert score == 0.86
    assert meta["corroboration_bonus"] == 0.06 and meta["distinct_sources"] == 4


def test_dedup_tg_broadcast_rows_folds_cross_channel_echoes_and_protects_exceptions(db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    base_news = "星洲实验室发布新一代开源推理引擎 Orion-3，支持四卡消费级显卡部署并降低显存占用。"
    original = _ingest_raw(db, "tg_group", "tg-orig", "1", moment, base_news + "\nhttps://orion.example/release?utm_source=tg")
    forwarded = _ingest_raw(db, "tg_group", "tg-fwd", "2", moment - timedelta(minutes=1),
                            base_news + "\n转发自 原创频道\nvia @tg_orig")
    same_channel_followup = _ingest_raw(db, "tg_group", "tg-orig", "3", moment + timedelta(minutes=1),
                                        base_news + "\nvia @tg_orig")
    btc_1 = _ingest_raw(db, "tg_group", "tg-fin-a", "4", moment,
                        "比特币短线突破 95000 美元关口，24 小时全网爆仓金额达到 2.1 亿美元。")
    btc_2 = _ingest_raw(db, "tg_group", "tg-fin-b", "5", moment,
                        "比特币短线突破 96000 美元关口，24 小时全网爆仓金额达到 2.1 亿美元。")
    short_post = _ingest_raw(db, "tg_group", "tg-short", "6", moment, "已确认。")
    short_copy = _ingest_raw(db, "tg_group", "tg-short-2", "7", moment, "已确认。")
    human_group = _ingest_raw(db, "tg_group", "tg-human", "8", moment,
                              f"[10:00 Alice]: {base_news}", extra={"tg_kind": "group"})
    qq_row = _ingest_raw(db, "qq_group", "qq-1", "9", moment, base_news)
    high_row = _ingest_raw(db, "tg_group", "tg-high", "10", moment,
                           "开源向量数据库 Qdrant 发布 2.0 正式版，新增混合索引与内存压缩特性。")
    normal_copy_of_high = _ingest_raw(db, "tg_group", "tg-norm-q", "11", moment - timedelta(minutes=2),
                                      "开源向量数据库 Qdrant 发布 2.0 正式版，新增混合索引与内存压缩特性。\n转发自 tg-high")
    same_url_rephrase = _ingest_raw(db, "tg_group", "tg-url-a", "12", moment,
                                    "星洲实验室正式开源推理引擎 Orion-3，消费级四卡即可部署。",
                                    url="https://orion.example/release?spm=123")
    unrelated_home_a = _ingest_raw(db, "tg_group", "tg-home-a", "13", moment,
                                   "苹果发布全新桌面处理器与系统安全补丁，开发者可下载预览版。",
                                   url="https://news.example.com/")
    unrelated_home_b = _ingest_raw(db, "tg_group", "tg-home-b", "14", moment,
                                   "任天堂公布下季度独立游戏直面会时间表与试玩阵容名单。",
                                   url="https://news.example.com/")

    rows = [forwarded, original, same_channel_followup, btc_1, btc_2, short_post, short_copy,
            human_group, qq_row, normal_copy_of_high, high_row, same_url_rephrase,
            unrelated_home_a, unrelated_home_b]
    kept, folded = dedup_tg_broadcast_rows(rows, channel_tiers={("tg_group", "tg-high"): "high"})
    kept_ids = {row["memory_id"] for row in kept}

    assert original["memory_id"] in kept_ids
    assert forwarded["memory_id"] not in kept_ids
    assert same_url_rephrase["memory_id"] not in kept_ids
    assert set(folded[original["memory_id"]]) == {forwarded["memory_id"], same_url_rephrase["memory_id"]}
    assert high_row["memory_id"] in kept_ids
    assert folded[high_row["memory_id"]] == [normal_copy_of_high["memory_id"]]
    for must_keep in (same_channel_followup, btc_1, btc_2, short_post, short_copy,
                      human_group, qq_row, unrelated_home_a, unrelated_home_b):
        assert must_keep["memory_id"] in kept_ids


def test_analyze_pending_preserves_folded_tg_retries_and_marks_deduped_on_success(settings, db, monkeypatch):
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", CHAT_MAP_MAX_RETRIES="1")
    text = "星洲实验室公布新一代开源推理引擎 Orion-3 实测性能，支持多卡量化运行。"
    rep = _ingest_raw(db, "tg_group", "tg-a", "1", moment, text)
    dup = _ingest_raw(db, "tg_group", "tg-b", "2", moment, text + "\n转发自 tg-a")

    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, batches, _r: MapResult(
        [], set(), set(), {row["memory_id"] for b in batches for row in b.refs.values()},
    ))
    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), lambda _body: {})
    digest._analyze_pending(config, db, analyzer, "", moment, reanalyze_recent=False)

    assert db.rows("SELECT item_id, disposition FROM reviewed_items") == []
    retry_state = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_STATE,))[0]["value"])
    assert set(retry_state) == {rep["memory_id"], dup["memory_id"]}
    retry_counts = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_COUNTS,))[0]["value"])
    assert retry_counts == {rep["memory_id"]: 1}

    # On second round (37h old > 36h cutoff), if representative succeeds and is filtered, duplicate is also finalized as filtered.
    topic = ChatTopic("tg_group", "tg-a", "tg-a", Analysis("Orion-3 发布", text, 0.80), (rep["memory_id"],))
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, _b, _r: MapResult(
        [topic], {rep["memory_id"]}, {("tg_group", "tg-a")}, set(),
    ))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))
    digest._analyze_pending(config, db, analyzer, "", moment + timedelta(hours=2), reanalyze_recent=False)

    dispositions = {row["item_id"]: row["disposition"] for row in db.rows("SELECT item_id, disposition FROM reviewed_items")}
    assert dispositions == {rep["memory_id"]: "filtered", dup["memory_id"]: "filtered"}


def test_analyze_pending_expires_folded_tg_duplicates_when_representative_exhausts_retries(settings, db, monkeypatch):
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", CHAT_MAP_MAX_RETRIES="0")
    text = "星洲实验室公布新一代开源推理引擎 Orion-3 实测性能，支持多卡量化运行。"
    rep = _ingest_raw(db, "tg_group", "tg-a", "1", moment, text)
    dup = _ingest_raw(db, "tg_group", "tg-b", "2", moment, text + "\n转发自 tg-a")

    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, batches, _r: MapResult(
        [], set(), set(), {row["memory_id"] for b in batches for row in b.refs.values()},
    ))
    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), lambda _body: {})
    digest._analyze_pending(config, db, analyzer, "", moment, reanalyze_recent=False)

    dispositions = {row["item_id"]: row["disposition"] for row in db.rows("SELECT item_id, disposition FROM reviewed_items")}
    assert dispositions == {rep["memory_id"]: "filtered", dup["memory_id"]: "filtered"}


def test_order_chat_members_and_consolidate_prefer_non_tg_broadcast_primary(settings, db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    tg_row = _ingest_raw(db, "tg_group", "tg-news", "1", moment, "星洲固件 3.0 正式发布，修复断点续传。",
                         extra={"tg_kind": "channel"})
    wx_row = _ingest_raw(db, "wechat_group", "wx-dev", "2", moment, "群友实测星洲固件 3.0 断点续传已恢复。")
    high_tg = _ingest_raw(db, "tg_group", "tg-core", "3", moment, "核心 TG 频道同步星洲固件 3.0 测试记录。",
                          extra={"tg_kind": "channel"})

    ordered = order_chat_event_members([tg_row, wx_row])
    assert [row["memory_id"] for row in ordered] == [wx_row["memory_id"], tg_row["memory_id"]]

    ordered_with_high = order_chat_event_members([tg_row, high_tg], {("tg_group", "tg-core")})
    assert [row["memory_id"] for row in ordered_with_high] == [high_tg["memory_id"], tg_row["memory_id"]]

    perspectives = order_chat_perspectives(
        [{"source": "tg_group", "channel_id": "tg-news", "item_ids": [tg_row["memory_id"]]},
         {"source": "wechat_group", "channel_id": "wx-dev", "item_ids": [wx_row["memory_id"]]}],
        {tg_row["memory_id"]: tg_row, wx_row["memory_id"]: wx_row},
    )
    assert [entry["source"] for entry in perspectives] == ["wechat_group", "tg_group"]

    # Consolidation between high-scoring TG broadcast and lower-scoring WeChat MP keeps WeChat MP as survivor.
    mp_row = _ingest_raw(db, "wechat_mp", "mp-tech", "4", moment, "星洲固件 3.0 深度解析：断点续传与加密校验细节。")
    tg_ev = db.add_event("星洲固件 3.0 发布", "星洲固件 3.0 正式发布，修复断点续传。", 0.88, [tg_row])
    mp_ev = db.add_event("星洲固件 3.0 发布", "星洲固件 3.0 正式发布，修复断点续传。", 0.72, [mp_row])
    analyzer = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)
    result = consolidate_events(settings, db, analyzer, db.rows("SELECT * FROM events WHERE status='active'"))
    assert result["absorbed_events"] == 1
    [survivor] = db.rows("SELECT * FROM events WHERE memory_id=?", (mp_ev,))
    assert survivor["status"] == "active" and survivor["score"] == 0.91
    [absorbed] = db.rows("SELECT * FROM events WHERE memory_id=?", (tg_ev,))
    assert absorbed["merged_into"] == mp_ev


def test_select_report_events_blocks_tg_echo_breakout_and_protects_core_ecosystems(settings, db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    db.set_channel_tier("tg_group", "tg-high", "high")
    db.set_channel_tier("qq_group", "qq-high", "high")

    # 2 normal TG broadcast channels with score 0.45 (< 0.55) must NOT trigger normal_breakout.
    tg_a = _ingest_raw(db, "tg_group", "tg-b1", "1", moment, "普通广播甲", extra={"tg_kind": "channel"})
    tg_b = _ingest_raw(db, "tg_group", "tg-b2", "2", moment, "普通广播乙", extra={"tg_kind": "channel"})
    db.add_event("纯 TG 广播双频道低分复读", "摘要", 0.45, [tg_a, tg_b])

    # 2 TG human groups with score 0.45 SHOULD trigger normal_breakout.
    tgg_a = _ingest_raw(db, "tg_group", "tg-g1", "3", moment, "[10:00 A]: 真人群讨论", extra={"tg_kind": "group"})
    tgg_b = _ingest_raw(db, "tg_group", "tg-g2", "4", moment, "[10:01 B]: 另一真人群跟进", extra={"tg_kind": "group"})
    tg_group_ev = db.add_event("TG 真人群双群共鸣", "摘要", 0.45, [tgg_a, tgg_b])

    # Core non-TG ecosystems (4 items each with score >= 0.35) get 4-slot protection before TG broadcasts.
    for src, top_score in (("qq_group", 0.59), ("wechat_group", 0.56), ("wechat_mp", 0.42), ("xiaohongshu", 0.42)):
        for idx in range(4):
            row = _ingest_raw(db, src, f"{src}-{idx}", str(idx), moment, f"{src} 优质内容 {idx}")
            db.add_event(f"{src} 优质事件 {idx}", "摘要", top_score - idx * 0.01, [row])
    for idx in range(8):
        row = _ingest_raw(db, "tg_group", f"tg-bc-{idx}", str(idx), moment, f"TG 快讯 {idx}", extra={"tg_kind": "channel"})
        db.add_event(f"TG 广播快讯 {idx}", "摘要", 0.88 - idx * 0.01, [row])

    res = digest._digest(_config(settings, DIGEST_MAX_EVENTS="20"), db, moment, "am")
    assert res["events"] == 20
    [saved] = db.rows("SELECT content FROM reports")
    events = json.loads(saved["content"])["events"]
    counts = {src: sum(e["source"] == src for e in events)
              for src in ("qq_group", "wechat_group", "wechat_mp", "xiaohongshu", "tg_group")}
    assert counts["qq_group"] == 4
    assert counts["wechat_group"] == 4
    assert counts["wechat_mp"] == 4
    assert counts["xiaohongshu"] == 4
    assert counts["tg_group"] == 4
    # TG broadcast echoes with score 0.45 were filtered, while TG human group event survived or kept eligible.
    titles = {e["title"] for e in events}
    assert "纯 TG 广播双频道低分复读" not in titles
    assert all(e["score"] >= 0.85 for e in events if e["source"] == "tg_group")  # displayed score not mutated


def test_digest_passes_only_selected_reports_to_topic_linking(settings, db, monkeypatch):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", DIGEST_MAX_EVENTS="3", TG_REPORT_MAX_EVENTS="2",
                     TG_BROADCAST_REPORT_MAX_EVENTS="2", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false")
    for idx in range(6):
        row = _ingest_raw(db, "tg_group", f"tg-{idx}", str(idx), moment, f"TG 报道 {idx}", extra={"tg_kind": "channel"})
        db.add_event(f"TG 事件 {idx}", "摘要", 0.90 - idx * 0.01, [row])
    wx = _ingest_raw(db, "wechat_group", "wx-1", "1", moment, "微信讨论")
    db.add_event("微信事件", "摘要", 0.65, [wx])

    seen_events = []

    def fake_link(_settings, _db, _notes, _analyzer, events, _ref, **_kw):
        seen_events.extend(events)
        return {"status": "skipped", "candidate_events": 0, "linked_events": 0, "created_topics": 0}

    monkeypatch.setattr(digest, "link_events_to_topics", fake_link)
    monkeypatch.setattr(digest, "notify", lambda *_a, **_kw: None)
    monkeypatch.setattr(Analyzer, "summarize_report", lambda _self, grouped, _ref="": {
        "highlights": [], "by_source": [{"source": s, "label": s, "count": len(v), "summary": "ok"} for s, v in grouped.items()],
    })
    digest._digest(config, db, moment, "am")
    assert len(seen_events) == 3
    assert {e["source"] for e in seen_events} == {"tg_group", "wechat_group"}


def test_topics_block_same_day_tg_broadcast_creation_and_cap_dreaming(settings, db):
    moment = datetime(2026, 12, 2, 14, 0, tzinfo=LOCAL_ZONE)
    notes = MarkdownStore(settings.memory, db)
    online = _config(settings, MAGPIE_API_KEY="test")

    # 1. Same-day pure TG broadcast pair cannot create_topic.
    t1 = _ingest_raw(db, "tg_group", "tg-1", "1", moment, "OpenAI 发布 Orion 模型", extra={"tg_kind": "channel"})
    t2 = _ingest_raw(db, "tg_group", "tg-2", "2", moment - timedelta(hours=1), "OpenAI Orion 细节曝光", extra={"tg_kind": "channel"})
    e1 = db.add_event("OpenAI 发布 Orion", "OpenAI 发布 Orion 模型。", 0.85, [t1])
    e2 = db.add_event("OpenAI Orion 细节", "OpenAI Orion 细节曝光。", 0.82, [t2])
    update_entities(db, ("OpenAI", "Orion"), "OpenAI Orion 模型", event_id=e1)
    update_entities(db, ("OpenAI", "Orion"), "OpenAI Orion 细节", event_id=e2)
    db.execute("UPDATE events SET created_at=? WHERE memory_id IN (?,?)",
               ((moment - timedelta(minutes=5)).astimezone(timezone.utc).isoformat(timespec="seconds"), e1, e2))

    def send_create(body):
        payload = json.loads(body["messages"][1]["content"])
        ev = payload["events"][0]
        hist_ids = [c["event_id"] for c in ev["candidate_events"]]
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev["event_id"], "action": "create_topic",
                "topic_slug": "openai-orion", "topic_title": "OpenAI Orion 发布",
                "topic_description": "追踪 OpenAI Orion。", "prev_context": "此前细节曝光。",
                "delta": "OpenAI 发布 Orion 模型。", "shift": "", "related_event_ids": hist_ids,
            }],
        })}}

    res = link_events_to_topics(online, db, notes, Analyzer(online, None, send_create),
                                db.rows("SELECT * FROM events WHERE memory_id=?", (e1,)), moment=moment)
    assert res["created_topics"] == 0 and notes.active_topics() == []

    # 2. Cross-platform same-day CAN create_topic.
    wx = _ingest_raw(db, "wechat_group", "wx-1", "3", moment, "OpenAI 发布 Orion 模型，微信群实测细节曝光。")
    e_wx = db.add_event("微信群实测 OpenAI Orion 模型", "OpenAI 发布 Orion 模型，微信群实测细节曝光。", 0.80, [wx])
    update_entities(db, ("OpenAI", "Orion"), "微信群实测 OpenAI Orion 模型", event_id=e_wx)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
               (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), e_wx))
    res_cross = link_events_to_topics(online, db, notes, Analyzer(online, None, send_create),
                                      db.rows("SELECT * FROM events WHERE memory_id=?", (e_wx,)), moment=moment)
    assert res_cross["created_topics"] == 1 and len(notes.active_topics()) == 1

    # 3. Dreaming caps unpinned/unvoted pure TG-broadcast clusters at 4 while prioritizing cross-platform.
    dream_db = db
    dream_notes = MarkdownStore(settings.memory / "dream_check", dream_db)
    for idx in range(6):
        r_a = _ingest_raw(dream_db, "tg_group", f"d-tg-{idx}a", f"da-{idx}", moment, f"专题{idx}电报快讯甲", extra={"tg_kind": "channel"})
        r_b = _ingest_raw(dream_db, "tg_group", f"d-tg-{idx}b", f"db-{idx}", moment - timedelta(days=1), f"专题{idx}电报快讯乙", extra={"tg_kind": "channel"})
        ev_a = dream_db.add_event(f"电报故事 {idx}A", "摘要", 0.8, [r_a], meta={"story_link": {"topic_slug": f"tg-story-{idx}", "topic_title": f"电报故事 {idx}"}})
        ev_b = dream_db.add_event(f"电报故事 {idx}B", "摘要", 0.8, [r_b], meta={"story_link": {"topic_slug": f"tg-story-{idx}", "topic_title": f"电报故事 {idx}"}})
        dream_db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
                         (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), ev_a))
        dream_db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
                         ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_b))

    for idx in range(3):
        r_wx = _ingest_raw(dream_db, "wechat_group", f"d-wx-{idx}", f"wx-{idx}", moment, f"跨平台{idx}微信讨论")
        r_mp = _ingest_raw(dream_db, "wechat_mp", f"d-mp-{idx}", f"mp-{idx}", moment - timedelta(days=1), f"跨平台{idx}公众号")
        ev_wx = dream_db.add_event(f"跨平台故事 {idx}A", "摘要", 0.8, [r_wx], meta={"story_link": {"topic_slug": f"cross-{idx}", "topic_title": f"跨平台 {idx}"}})
        ev_mp = dream_db.add_event(f"跨平台故事 {idx}B", "摘要", 0.8, [r_mp], meta={"story_link": {"topic_slug": f"cross-{idx}", "topic_title": f"跨平台 {idx}"}})
        dream_db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
                         (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), ev_wx))
        dream_db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
                         ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_mp))

    dream_calls = []
    dream_sources: dict[str, set[str]] = {}

    def send_dream(body):
        payload = json.loads(body["messages"][1]["content"])
        dream_calls.append(payload["slug"])
        eids = [e["event_id"] for e in payload["events"]]
        rows = dream_db.rows(f"SELECT sources FROM events WHERE memory_id IN ({','.join('?'*len(eids))})", eids)
        dream_sources[payload["slug"]] = {
            s["source"] for r in rows for s in json.loads(r["sources"]) if isinstance(s, dict) and s.get("source")
        }
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "title": payload["title"], "description": payload["title"],
            "body": "## 现状与定性\n\n跟踪中。\n\n## 关键时间线\n\n- 2026-12-02：更新。",
            "source_ids": eids,
        })}}

    dream_res = dream_topics(online, dream_db, dream_notes, moment=moment, analyzer=Analyzer(online, None, send_dream), dry_run=True)
    assert dream_res["status"] == "dreamed"
    tg_dreamed = [slug for slug in dream_calls if slug.startswith("tg-story-")]
    cross_dreamed = [slug for slug in dream_calls if slug.startswith("cross-")]
    assert len(cross_dreamed) == 3
    assert all(dream_sources[slug] == {"wechat_group", "wechat_mp"} for slug in cross_dreamed)
    assert len(tg_dreamed) == 4


def test_probe_blocks_tg_broadcast_echo_and_balances_across_platforms(settings, db):
    notes = MarkdownStore(settings.memory, db)
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    cfg = _config(settings, ACTIVE_SEARCH_MAX_PER_DIGEST="3")

    # 3 TG broadcast channels -> must NOT pass gate.
    tg_items = [_ingest_raw(db, "tg_group", f"tg-bc-{i}", f"t-{i}", moment, "电报广播复读", extra={"tg_kind": "channel"}) for i in range(3)]
    tg_echo_ev = db.add_event("TG 3频道复读", "摘要", 0.90, tg_items)

    # 3 QQ groups -> passes gate.
    qq_items = [_ingest_raw(db, "qq_group", f"qq-{i}", f"q-{i}", moment, "QQ群热议") for i in range(3)]
    qq_ev = db.add_event("QQ 3群热议", "摘要", 0.85, qq_items)

    # 2 cross-platform events (both tg_group + wechat_group), plus 1 high-tier TG event, plus 1 wechat_mp + coolapk.
    high_tg_item = _ingest_raw(db, "tg_group", "tg-high", "ht-1", moment, "高价值TG", extra={"tg_kind": "channel"})
    db.set_channel_tier("tg_group", "tg-high", "high")
    high_tg_ev = db.add_event("高价值 TG 频道", "摘要", 0.88, [high_tg_item])

    mp_item = _ingest_raw(db, "wechat_mp", "mp-1", "mp-1", moment, "公众号深评")
    cool_item = _ingest_raw(db, "coolapk", "cool-1", "c-1", moment, "酷安实测")
    cross_ev = db.add_event("跨平台事件", "摘要", 0.82, [mp_item, cool_item])

    qq2_items = [_ingest_raw(db, "qq_group", f"qq2-{i}", f"q2-{i}", moment, "QQ群第二条") for i in range(3)]
    qq_ev2 = db.add_event("QQ 第二条", "摘要", 0.89, qq2_items)

    candidates = [
        {"memory_id": tg_echo_ev, "source": "tg_group", "score": 0.90},
        {"memory_id": qq_ev, "source": "qq_group", "score": 0.85},
        {"memory_id": qq_ev2, "source": "qq_group", "score": 0.89},
        {"memory_id": high_tg_ev, "source": "tg_group", "score": 0.88},
        {"memory_id": cross_ev, "source": "wechat_mp", "score": 0.82},
    ]
    selected = select_probe_candidates(cfg, db, notes, candidates)
    assert [e["memory_id"] for e in selected] == [qq_ev, high_tg_ev, cross_ev]


def test_dedup_edge_cases_malformed_port_signs_ocr_urls_and_hapax_index(db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    # #1: Invalid port string like :PORT must not raise ValueError.
    bad_port_a = _ingest_raw(db, "tg_group", "tg-port-a", "1", moment,
                             "本地调试端口说明 http://localhost:PORT/api 请勿在生产环境直接暴露。")
    bad_port_b = _ingest_raw(db, "tg_group", "tg-port-b", "2", moment,
                             "另一条完全不同的通告：本周五凌晨进行网关证书轮换与冷备演练。")

    # #4: Opposite signs (+3.2% vs -3.2%) and punctuation differences on numeric values must NOT fold.
    plus_row = _ingest_raw(db, "tg_group", "tg-sign-a", "3", moment,
                           "某科技指数今日收盘上涨，日内波动幅度录得 +3.2%，成交额维持高位。")
    minus_row = _ingest_raw(db, "tg_group", "tg-sign-b", "4", moment,
                            "某科技指数今日收盘下跌，日内波动幅度录得 -3.2%，成交额维持高位。")
    punct_a = _ingest_raw(db, "tg_group", "tg-punct-a", "5", moment,
                          "比特币短线突破 95000 美元关口，全网爆仓规模达到 2.1 亿美元。")
    punct_b = _ingest_raw(db, "tg_group", "tg-punct-b", "6", moment,
                          "比特币短线突破 96000 美元关口；全网爆仓规模达到 2.1 亿美元。")

    # #5: Boilerplate caption with distinct OCR, deferred media, or disjoint external article URLs must NOT fold.
    ocr_a = _ingest_raw(db, "tg_group", "tg-ocr-a", "7", moment,
                        "本次新品实测对比结果整理如下，详细跑分与结论请看附图。")
    ocr_b = _ingest_raw(db, "tg_group", "tg-ocr-b", "8", moment,
                        "本次新品实测对比结果整理如下，详细跑分与结论请看附图。")
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("续航测试连续亮屏 12 小时", ocr_a["memory_id"]))
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("屏幕峰值亮度实测 3000 尼特", ocr_b["memory_id"]))
    ocr_a, ocr_b = db.rows("SELECT * FROM raw_items WHERE memory_id IN (?,?) ORDER BY message_id",
                           (ocr_a["memory_id"], ocr_b["memory_id"]))

    def_a = _ingest_raw(db, "tg_group", "tg-def-a", "9", moment,
                        "最新现场截图与异常日志整理如下，具体细节请见附件图片。",
                        extra={"tg_kind": "channel", "tg_deferred_media": [{"message_id": 91}]})
    def_b = _ingest_raw(db, "tg_group", "tg-def-b", "10", moment,
                        "最新现场截图与异常日志整理如下，具体细节请见附件图片。",
                        extra={"tg_kind": "channel", "tg_deferred_media": [{"message_id": 92}]})

    url_android = _ingest_raw(db, "tg_group", "tg-and", "11", moment,
                              "开源客户端今晚发布全新大版本更新，修复断流并优化后台功耗。https://app.example/android")
    url_ios = _ingest_raw(db, "tg_group", "tg-ios", "12", moment,
                          "开源客户端今晚发布全新大版本更新，修复断流并优化后台功耗。https://app.example/ios")

    # #11: Homepage URLs with different tracking params must NOT fold unrelated news.
    home_a = _ingest_raw(db, "tg_group", "tg-hm-a", "13", moment,
                         "晶圆厂宣布下季度扩建 3nm 产线投资计划。https://news.example/?utm_source=chanA")
    home_b = _ingest_raw(db, "tg_group", "tg-hm-b", "14", moment,
                         "新型呼吸道疫苗三期临床试验达到主要终点。https://news.example/?utm_source=chanB")

    # #9: Copied 180-char article with 20 unique intro words still folds via df >= 2 terms.
    shared_body = (
        "星洲开源项目组宣布完成分布式调度内核重构，支持百万级节点状态同步与跨区容灾切换，"
        "同时引入基于零拷贝环形缓冲区的高吞吐异步传输引擎，在多集群压测中将尾延迟降低四成以上，"
        "并完整兼容既有插件生态与配置格式，现已在官方代码仓库全面开放源码、部署手册以及跨平台基准测试脚本下载。"
    )
    intro_a = " ".join(f"uniqalpha{i}" for i in range(20))
    intro_b = " ".join(f"uniqbeta{i}" for i in range(20))
    art_a = _ingest_raw(db, "tg_group", "tg-art-a", "15", moment, f"{intro_a} {shared_body}")
    art_b = _ingest_raw(db, "tg_group", "tg-art-b", "16", moment, f"{intro_b} {shared_body}")

    # #10: Standalone t.me message permalink line still contributes to canonical URL matching.
    tg_link_a = _ingest_raw(db, "tg_group", "tg-lnk-a", "17", moment - timedelta(minutes=1),
                            "甲公司正式发布 Orion 桌面端开源套件并附带详细编译指南。\nhttps://t.me/orion_news/456")
    tg_link_b = _ingest_raw(db, "tg_group", "tg-lnk-b", "18", moment,
                            "刚刚看到的消息：Orion 桌面端开源套件已经正式对外发布了。\nhttps://t.me/orion_news/456")

    rows = [bad_port_a, bad_port_b, plus_row, minus_row, punct_a, punct_b, ocr_a, ocr_b,
            def_a, def_b, url_android, url_ios, home_a, home_b, art_a, art_b, tg_link_a, tg_link_b]
    kept, folded = dedup_tg_broadcast_rows(rows)
    kept_ids = {row["memory_id"] for row in kept}

    for keep_row in (bad_port_a, bad_port_b, plus_row, minus_row, punct_a, punct_b,
                     ocr_a, ocr_b, def_a, def_b, url_android, url_ios, home_a, home_b):
        assert keep_row["memory_id"] in kept_ids

    assert art_b["memory_id"] not in kept_ids and art_b["memory_id"] in folded[art_a["memory_id"]]
    assert tg_link_b["memory_id"] not in kept_ids and tg_link_b["memory_id"] in folded[tg_link_a["memory_id"]]


def test_retained_folded_tg_copy_links_to_event_and_avoids_reprobe_and_reanalyze(settings, db, monkeypatch):
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", CHAT_MAP_MAX_RETRIES="1")
    text = "星洲实验室公布新一代开源推理引擎 Orion-3 实测性能，支持多卡量化运行。"
    rep = _ingest_raw(db, "tg_group", "tg-a", "1", moment - timedelta(hours=35), text,
                      url="https://t.me/tg_a/1", extra={"tg_kind": "channel"})
    dup = _ingest_raw(db, "tg_group", "tg-b", "2", moment - timedelta(hours=35), text + "\n转发自 tg-a",
                      url="https://t.me/tg_b/2", extra={"tg_kind": "channel"})

    # Round 1 fails (35h old); both rep and dup remain tracked.
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, batches, _r: MapResult(
        [], set(), set(), {row["memory_id"] for b in batches for row in b.refs.values()},
    ))
    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), lambda _body: {})
    digest._analyze_pending(config, db, analyzer, "", moment, reanalyze_recent=False)

    # Round 2 runs 2 hours later (37h old > 36h cutoff) and retains an event from rep.
    topic = ChatTopic("tg_group", "tg-a", "tg-a", Analysis("Orion-3 发布", text, 0.85), (rep["memory_id"],))
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, _b, _r: MapResult(
        [topic], {rep["memory_id"]}, {("tg_group", "tg-a")}, set(),
    ))
    from app.pipeline.chat_distill import ChatEvent
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: (
        [ChatEvent(Analysis("Orion-3 发布", text, 0.85), (rep["memory_id"],))], "",
    ))
    digest._analyze_pending(config, db, analyzer, "", moment + timedelta(hours=2), reanalyze_recent=False)

    [event] = db.rows("SELECT * FROM events WHERE status='active'")
    linked_ids = {row["memory_id"] for row in db.event_items([event["memory_id"]])[event["memory_id"]]}
    assert linked_ids == {rep["memory_id"], dup["memory_id"]}
    sources = json.loads(event["sources"])
    assert {src["channel_id"] for src in sources} == {"tg-a", "tg-b"}
    dispositions = {row["item_id"]: row["disposition"] for row in db.rows("SELECT item_id, disposition FROM reviewed_items")}
    assert dispositions == {rep["memory_id"]: "event", dup["memory_id"]: "deduped"}
    assert salvage_local_evidence(db, ["Orion-3 推理引擎"], exclude_item_ids=list(linked_ids)) == []


def test_open_competition_surfaces_human_tg_behind_discounted_broadcast_and_hydrates_consistently(settings, db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    db.set_channel_tier("tg_group", "tg-high", "high")
    # 2 coverage slots filled by top broadcasts (0.95, 0.94), then 0.90 broadcast (0.82 comp) sits ahead of 0.88 human group.
    for idx, score in enumerate((0.95, 0.94, 0.90)):
        row = _ingest_raw(db, "tg_group", f"tg-bc-{idx}", f"b-{idx}", moment, f"广播 {idx}", extra={"tg_kind": "channel"})
        db.add_event(f"广播事件 {idx}", "摘要", score, [row])
    hg_a = _ingest_raw(db, "tg_group", "tg-hg-1", "h-1", moment, "[10:00 A]: 真人群讨论", extra={"tg_kind": "group"})
    hg_ev = db.add_event("TG 真人群高价值讨论", "摘要", 0.88, [hg_a])
    for idx in range(3):
        row = _ingest_raw(db, "coolapk", f"cool-{idx}", f"c-{idx}", moment, f"酷安 {idx}")
        db.add_event(f"酷安事件 {idx}", "摘要", 0.85 - idx * 0.01, [row])

    digest._digest(_config(settings, DIGEST_MAX_EVENTS="6"), db, moment, "am")
    [saved] = db.rows("SELECT content FROM reports")
    selected_ids = {e["memory_id"] for e in json.loads(saved["content"])["events"]}
    assert hg_ev in selected_ids  # 0.88 human group surfaced ahead of 0.90 broadcast (0.82) to beat 0.85/0.83 Coolapk!

    # #7 & #8: Itemless snapshot hydration respects high tier, cross-platform coverage, and legacy name-only breakout.
    high_snap = digest.hydrate_report_event(
        {"memory_id": "s1", "source": "tg_group", "channel_id": "tg-high", "title": "t", "summary": "s",
         "tg_broadcast_only": True},
        [], channel_tiers={("tg_group", "tg-high"): "high"},
    )
    assert high_snap["channel_tier"] == "high" and high_snap["tg_broadcast_only"] is False

    cross_snap = digest.hydrate_report_event(
        {"memory_id": "s2", "source": "tg_group", "channel_id": "tg-norm", "title": "t", "summary": "s",
         "source_summary": {"platform_count": 2, "platforms": ["tg_group", "coolapk"], "channel_count": 2},
         "tg_broadcast_only": True},
        [], channel_tiers={("tg_group", "tg-high"): "high"},
    )
    assert cross_snap["tg_broadcast_only"] is False

    # #8: Human TG group + name-only legacy TG source (channel_count=2, len(chat_channels)=1) breaks out at 0.43.
    hg_1 = _ingest_raw(db, "tg_group", "hg-only", "hg1", moment, "[10:00 A]: 真人群话题", extra={"tg_kind": "group"})
    legacy_ev = db.add_event("真人群与旧名频道共鸣", "摘要", 0.43, [hg_1],
                             meta={"consolidation": {"perspectives": [{"source": "tg_group", "channel_name": "旧频道"}]}})
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (
        json.dumps([
            {"source": "tg_group", "channel_id": "hg-only", "channel_name": "真人群", "item_id": hg_1["memory_id"]},
            {"source": "tg_group", "channel_id": "", "channel_name": "旧频道"},
        ], ensure_ascii=False),
        legacy_ev,
    ))
    [row] = db.rows("SELECT * FROM events WHERE memory_id=?", (legacy_ev,))
    hydrated_legacy = digest.hydrate_report_event(row, db.event_items([legacy_ev])[legacy_ev],
                                                  channel_tiers={("tg_group", "tg-high"): "high"})
    selected_legacy = digest._select_report_events([hydrated_legacy], settings, db, {("tg_group", "tg-high"): "high"})
    assert len(selected_legacy) == 1 and selected_legacy[0]["normal_breakout"] is True


def test_round2_dedup_hashtags_opposite_moves_ocr_footer_group_and_collector_permalink(db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    # R2 #1: Hashtag-prefixed headlines must NOT be stripped.
    h_a = _ingest_raw(db, "tg_group", "tg-h-a", "1", moment,
                      "#快讯：上海浦东机场因天气暂停全部出港航班起降。\nvia @newsbot")
    h_b = _ingest_raw(db, "tg_group", "tg-h-b", "2", moment,
                      "#快讯：深圳地铁多条线路已完成检修恢复全线运营。\nvia @newsbot")

    # R2 #2: Opposite market moves (+3.2% vs -2.8%) must NOT fold, while exact (+1% & -1%) copies DO fold.
    bull = _ingest_raw(db, "tg_group", "tg-m-a", "3", moment,
                       "港股科技指数今日盘中拉升，主要成分股平均涨幅达到 +3.2%。")
    bear = _ingest_raw(db, "tg_group", "tg-m-b", "4", moment,
                       "港股科技指数今日盘中下挫，主要成分股平均跌幅达到 -2.8%。")
    dual_a = _ingest_raw(db, "tg_group", "tg-d-a", "5", moment - timedelta(minutes=1),
                         "今日主要股指收盘分化，科技板块 +1%，金融板块 -1%，两市成交额突破两万亿元。")
    dual_b = _ingest_raw(db, "tg_group", "tg-d-b", "6", moment,
                         "今日主要股指收盘分化，科技板块 +1%，金融板块 -1%，两市成交额突破两万亿元。\n转发自 tg-d-a")

    # R2 #3: Parsed OCR differing only in conclusion (`合格` vs `不合格`) must NOT fold.
    insp_a = _ingest_raw(db, "tg_group", "tg-ins-a", "7", moment,
                         "第三批抽检批次环境安全与材料耐久性复核公告正式发布，详见附表说明。")
    insp_b = _ingest_raw(db, "tg_group", "tg-ins-b", "8", moment,
                         "第三批抽检批次环境安全与材料耐久性复核公告正式发布，详见附表说明。")
    ocr_prefix = "国家质检中心关于第三批电子产品安全抽检实验室检验报告结论："
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", (ocr_prefix + "抽检结果合格", insp_a["memory_id"]))
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", (ocr_prefix + "抽检结果不合格", insp_b["memory_id"]))
    insp_a, insp_b = db.rows("SELECT * FROM raw_items WHERE memory_id IN (?,?) ORDER BY message_id",
                             (insp_a["memory_id"], insp_b["memory_id"]))

    # R2 #4: Shared footer URL (/subscribe) must NOT override conflicting article links (/android vs /ios).
    rel_and = _ingest_raw(db, "tg_group", "tg-rel-a", "9", moment,
                          "官方桌面客户端发布全新大版本更新，详情请参阅更新日志。https://app.example/android https://app.example/subscribe")
    rel_ios = _ingest_raw(db, "tg_group", "tg-rel-b", "10", moment,
                          "官方桌面客户端发布全新大版本更新，详情请参阅更新日志。https://app.example/ios https://app.example/subscribe")

    # R2 #5: Link-free representative A must NOT merge incompatible copies B and C (same channel or conflicting URLs).
    grp_a = _ingest_raw(db, "tg_group", "tg-grp-a", "11", moment - timedelta(minutes=2),
                        "开源项目 Orion 今日发布全新维护版本，包含若干稳定性修复与构建脚本更新。")
    grp_b = _ingest_raw(db, "tg_group", "tg-grp-b", "12", moment - timedelta(minutes=1),
                        "开源项目 Orion 今日发布全新维护版本，包含若干稳定性修复与构建脚本更新。https://orion.example/linux")
    grp_c = _ingest_raw(db, "tg_group", "tg-grp-c", "13", moment,
                        "开源项目 Orion 今日发布全新维护版本，包含若干稳定性修复与构建脚本更新。https://orion.example/macos")

    # R2 #6: Collector-populated row["url"] Telegram permalink participates in matching against forward body link.
    perm_orig = _ingest_raw(db, "tg_group", "tg-pm-a", "14", moment - timedelta(minutes=1),
                            "甲公司正式发布 Orion 桌面端开源套件并附带详细编译指南。",
                            url="https://t.me/orion_news/789")
    perm_fwd = _ingest_raw(db, "tg_group", "tg-pm-b", "15", moment,
                           "刚刚看到的消息：Orion 桌面端开源套件已经正式对外发布了。\nhttps://t.me/orion_news/789",
                           url="https://t.me/fwd_news/12")

    rows = [h_a, h_b, bull, bear, dual_a, dual_b, insp_a, insp_b, rel_and, rel_ios,
            grp_a, grp_b, grp_c, perm_orig, perm_fwd]
    kept, folded = dedup_tg_broadcast_rows(rows)
    kept_ids = {row["memory_id"] for row in kept}

    for must_keep in (h_a, h_b, bull, bear, insp_a, insp_b, rel_and, rel_ios, grp_a, grp_c, dual_a, perm_orig):
        assert must_keep["memory_id"] in kept_ids
    assert grp_b["memory_id"] in folded[grp_a["memory_id"]]
    assert dual_b["memory_id"] in folded[dual_a["memory_id"]]
    assert perm_fwd["memory_id"] in folded[perm_orig["memory_id"]]


def test_round2_retry_expiry_blacklist_promotion_parked_and_reanalyze_order(settings, db, monkeypatch):
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", CHAT_MAP_MAX_RETRIES="2")
    text = "星洲实验室公布新一代开源推理引擎 Orion-4 实测性能，支持多卡量化运行。"

    # R2 #7: Both enter Round 1 within 36h; 37h later dup_older is 72.5h (>72h) while rep is 70h (<72h), so dup must NOT expire before rep!
    rep = _ingest_raw(db, "tg_group", "tg-a", "1", moment - timedelta(hours=33), text, extra={"tg_kind": "channel"})
    dup_older = _ingest_raw(db, "tg_group", "tg-b", "2", moment - timedelta(hours=35, minutes=30), text + "\n转发自 tg-a",
                            extra={"tg_kind": "channel"})
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, batches, _r: MapResult(
        [], set(), set(), {row["memory_id"] for b in batches for row in b.refs.values()},
    ))
    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), lambda _body: {})
    digest._analyze_pending(config, db, analyzer, "", moment, reanalyze_recent=False)

    # 37h later: dup_older is 72.5h (>72h), rep is 70h (<72h). Temporarily disable TG_DISTILL_ENABLED (#9) to check parked preservation.
    later = moment + timedelta(hours=37)
    cfg_no_tg = _config(config, TG_DISTILL_ENABLED="false")
    pending_qq, parked_ids, counts, saved_groups = digest._pending_chat_retries(
        db, (later - timedelta(hours=36)).isoformat(timespec="seconds"), later,
        ["qq_group", "wechat_group"], set(), 2,
    )
    assert set(parked_ids) == {rep["memory_id"], dup_older["memory_id"]}
    assert saved_groups == {rep["memory_id"]: [dup_older["memory_id"]]}
    # Running _analyze_pending with TG_DISTILL_ENABLED=false while a QQ batch runs must preserve parked TG groups!
    _ingest_raw(db, "qq_group", "qq-p", "q1", later, "QQ 测试消息")
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, batches, _r: MapResult(
        [], {row["memory_id"] for b in batches for row in b.refs.values()}, {("qq_group", "qq-p")}, set(),
    ))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))
    digest._analyze_pending(cfg_no_tg, db, analyzer, "", later, reanalyze_recent=False)

    # Now re-enable TG and let rep succeed at 70h (dup_older is 72.5h): both finalize together into the retained event!
    from app.pipeline.chat_distill import ChatEvent
    topic = ChatTopic("tg_group", "tg-a", "tg-a", Analysis("Orion-4 发布", text, 0.85), (rep["memory_id"],))
    monkeypatch.setattr(digest, "map_chat_batches", lambda _a, _b, _r: MapResult(
        [topic], {rep["memory_id"]}, {("tg_group", "tg-a")}, set(),
    ))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: (
        [ChatEvent(Analysis("Orion-4 发布", text, 0.85), (rep["memory_id"],))], "",
    ))
    digest._analyze_pending(config, db, analyzer, "", later, reanalyze_recent=False)
    [ev] = db.rows("SELECT * FROM events WHERE status='active'")
    assert {r["memory_id"] for r in db.event_items([ev["memory_id"]])[ev["memory_id"]]} == {
        rep["memory_id"], dup_older["memory_id"],
    }

    # R2 #8: Blacklisting a failed rep >36h promotes surviving unblocked copy instead of dropping it silently.
    rep2 = _ingest_raw(db, "tg_group", "tg-blk", "3", later - timedelta(hours=37),
                       "另一条跨频道新闻：开源数据库发布新版。", extra={"tg_kind": "channel"})
    dup2 = _ingest_raw(db, "tg_group", "tg-keep", "4", later - timedelta(hours=37),
                       "另一条跨频道新闻：开源数据库发布新版。\n转发自 tg-blk", extra={"tg_kind": "channel"})
    digest._remember_chat_retries(db, [rep2["memory_id"], dup2["memory_id"]], {rep2["memory_id"]: 1},
                                  {rep2["memory_id"]: [dup2["memory_id"]]})
    db.blacklist_channel("tg_group", "tg-blk")
    pending2, _, counts2, groups2 = digest._pending_chat_retries(
        db, (later - timedelta(hours=36)).isoformat(timespec="seconds"),
        later, ["tg_group"], set(), 2,
    )
    assert [r["memory_id"] for r in pending2] == [dup2["memory_id"]]
    assert counts2 == {dup2["memory_id"]: 1} and groups2 == {}

    # R2 #10: --reanalyze-recent keeps stored primary order and excludes deduped copies from evidence.
    hl_orig = _ingest_raw(db, "tg_group", "tg-hl", "5", later, "高优原始快讯正文", url="https://t.me/orig/5",
                          extra={"tg_kind": "channel"})
    newer_fwd = _ingest_raw(db, "tg_group", "tg-fw", "6", later + timedelta(minutes=5),
                            "高优原始快讯正文\n转发自 tg-hl", url="https://t.me/fwd/6", extra={"tg_kind": "channel"})
    ev_ord = db.add_event("原始快讯", "高优原始快讯正文", 0.85, [hl_orig, newer_fwd])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (
        json.dumps([
            {"source": "tg_group", "channel_id": "tg-hl", "channel_name": "tg-hl", "url": hl_orig["url"], "item_id": hl_orig["memory_id"]},
            {"source": "tg_group", "channel_id": "tg-fw", "channel_name": "tg-fw", "url": newer_fwd["url"], "item_id": newer_fwd["memory_id"]},
        ], ensure_ascii=False),
        ev_ord,
    ))
    db.mark_reviewed([newer_fwd["memory_id"]], "deduped")
    [(evidence, members, eid)] = list(digest._recent_analysis_groups(db, [hl_orig]))
    assert eid == ev_ord
    assert [m["memory_id"] for m in members] == [hl_orig["memory_id"], newer_fwd["memory_id"]]
    assert [e["memory_id"] for e in evidence] == [hl_orig["memory_id"]]


def test_round2_perspectives_deduped_guard_core_head_and_downstream_tiers(settings, db):
    moment = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    notes = MarkdownStore(settings.memory, db)

    # R2 #11: Consolidation must NOT synthesize a perspective for a deduped TG copy from a mixed event summary.
    tg_a = _ingest_raw(db, "tg_group", "tg-a", "1", moment, "星洲固件 4.0 发布。", extra={"tg_kind": "channel"})
    tg_b = _ingest_raw(db, "tg_group", "tg-b", "2", moment, "星洲固件 4.0 发布。\n转发自 tg-a", extra={"tg_kind": "channel"})
    qq_x = _ingest_raw(db, "qq_group", "qq-x", "3", moment, "QQ实测星洲固件 4.0 吞吐翻倍。")
    db.mark_reviewed([tg_b["memory_id"]], "deduped")
    mixed_ev = db.add_event(
        "星洲固件 4.0 发布并实测吞吐翻倍", "星洲固件 4.0 发布，QQ实测吞吐翻倍。", 0.85, [qq_x, tg_a, tg_b],
        meta={"consolidation": {"perspectives": [
            {"source": "qq_group", "channel_id": "qq-x", "channel_name": "qq-x", "title": "QQ", "summary": "QQ实测吞吐翻倍。", "item_ids": [qq_x["memory_id"]]},
            {"source": "tg_group", "channel_id": "tg-a", "channel_name": "tg-a", "title": "TG", "summary": "星洲固件 4.0 发布。", "item_ids": [tg_a["memory_id"]]},
        ]}},
    )
    cool_y = _ingest_raw(db, "coolapk", "cool-y", "4", moment, "酷安补充星洲固件 4.0 安装步骤。")
    cool_ev = db.add_event("星洲固件 4.0 发布并实测吞吐翻倍", "星洲固件 4.0 发布，酷安补充安装步骤。", 0.70, [cool_y])
    analyzer = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)
    assert consolidate_events(settings, db, analyzer, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    persp_channels = {p["channel_id"] for p in db.get_event_detail(mixed_ev, "owner@example.test")["perspectives"]}
    assert "tg-b" not in persp_channels

    # R2 #12: Low-scoring high-tier QQ head (0.30 -> rank 0.38) must NOT hide eligible multi-channel 0.36 QQ event in core floor.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("qq_group", "qq-hi", "high")
    for idx in range(2):
        r = _ingest_raw(db, "qq_group", f"qq-cov-{idx}", f"qc-{idx}", moment, f"QQ 头部 {idx}")
        db.add_event(f"QQ 头部 {idx}", "摘要", 0.90 - idx * 0.01, [r])
    low_hi = _ingest_raw(db, "qq_group", "qq-hi", "qh-1", moment, "高价值低分")
    db.add_event("QQ 高价值低分", "摘要", 0.30, [low_hi])
    elig_qq_1 = _ingest_raw(db, "qq_group", "qq-norm-1", "qn-1", moment, "普通群甲 0.36")
    elig_qq_2 = _ingest_raw(db, "qq_group", "qq-norm-2", "qn-2", moment, "普通群乙 0.36")
    elig_qq_ev = db.add_event("QQ 核心保护 0.36", "摘要", 0.36, [elig_qq_1, elig_qq_2])
    for idx in range(3):
        r = _ingest_raw(db, "coolapk", f"ck-{idx}", f"ck-{idx}", moment, f"酷安 {idx}")
        db.add_event(f"酷安 {idx}", "摘要", 0.60 - idx * 0.01, [r])
    digest._digest(_config(settings, DIGEST_MAX_EVENTS="5", CONSOLIDATE_ENABLED="false"), db, moment, "am")
    [saved] = db.rows("SELECT content FROM reports")
    assert elig_qq_ev in {e["memory_id"] for e in json.loads(saved["content"])["events"]}

    # R2 #13: High-tier TG channel present only in persisted perspectives protects Topics, Consolidation, and Probe.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "tg-persp-hi", "high")
    p_meta = {"consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "tg-persp-hi", "channel_name": "高优视角"}]}}
    ev_p = db.add_event("高优视角事件", "高优视角核心结论。", 0.87, [], meta=p_meta)
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (
        json.dumps([{"source": "tg_group", "channel_id": "tg-norm-snap", "channel_name": "普通视角"}]), ev_p,
    ))
    # Probe gate recognizes high-tier perspective.
    assert [e["memory_id"] for e in select_probe_candidates(settings, db, notes, [{"memory_id": ev_p, "score": 0.87}])] == [ev_p]
    # Consolidation recognizes high-tier perspective over lower-score WeChat event.
    wx_low = _ingest_raw(db, "wechat_group", "wx-low", "w1", moment, "高优视角事件，高优视角核心结论。")
    ev_wx = db.add_event("高优视角事件", "高优视角核心结论。", 0.70, [wx_low])
    assert consolidate_events(settings, db, analyzer, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    assert db.rows("SELECT status FROM events WHERE memory_id=?", (ev_p,))[0]["status"] == "active"
    # Topics loader marks event as tg_broadcast_only=False so same-day create_topic is allowed.
    from app.memory.topics import _load_events
    loaded = _load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (ev_p,)))
    assert loaded[ev_p].tg_broadcast_only is False


def test_round3_dedup_guards_ocr_signs_timestamps_retractions_attributions_urls_and_groups(settings, db):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    # R3 #1 & R4 B7: Identical >= 28-char captions + OCR differing by sign (+3.2% vs -3.2%) or short OCR (`合格` vs `不合格`)
    # stay separate, while matching same-sign OCR copies fold.
    ocr_a = _ingest_raw(db, "tg_group", "ocr-a", "1", moment,
                        "国家统计局发布年度宏观经济与制造业采购经理指数详细数据图表，同比增速变动请见附图说明。",
                        extra={"tg_kind": "channel"})
    ocr_b = _ingest_raw(db, "tg_group", "ocr-b", "2", moment,
                        "国家统计局发布年度宏观经济与制造业采购经理指数详细数据图表，同比增速变动请见附图说明。",
                        extra={"tg_kind": "channel"})
    ocr_same = _ingest_raw(db, "tg_group", "ocr-c", "3", moment,
                           "国家统计局发布年度宏观经济与制造业采购经理指数详细数据图表，同比增速变动请见附图说明。",
                           extra={"tg_kind": "channel"})
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("月度指标同比增长率统计 +3.2%", ocr_a["memory_id"]))
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("月度指标同比增长率统计 -3.2%", ocr_b["memory_id"]))
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("月度指标同比增长率统计 +3.2%", ocr_same["memory_id"]))
    kept, folded = dedup_tg_broadcast_rows([dict(r) for r in db.rows(
        "SELECT * FROM raw_items WHERE memory_id IN (?,?,?)",
        (ocr_a["memory_id"], ocr_b["memory_id"], ocr_same["memory_id"]),
    )])
    assert {ocr_b["memory_id"]}.issubset({r["memory_id"] for r in kept}) and len(kept) == 2
    assert len(folded) == 1 and next(iter(folded)) in {ocr_a["memory_id"], ocr_same["memory_id"]}

    short_ocr_pass = _ingest_raw(db, "tg_group", "socr-1", "4", moment,
                                 "国家质检总局发布本批次工业抽检与出厂安全达标核验详细公告说明，最终检测判定结果如图所示。",
                                 extra={"tg_kind": "channel"})
    short_ocr_fail = _ingest_raw(db, "tg_group", "socr-2", "5", moment,
                                 "国家质检总局发布本批次工业抽检与出厂安全达标核验详细公告说明，最终检测判定结果如图所示。",
                                 extra={"tg_kind": "channel"})
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("合格", short_ocr_pass["memory_id"]))
    db.execute("UPDATE raw_items SET ocr_text=? WHERE memory_id=?", ("不合格", short_ocr_fail["memory_id"]))
    kept_short, folded_short = dedup_tg_broadcast_rows([dict(r) for r in db.rows(
        "SELECT * FROM raw_items WHERE memory_id IN (?,?)",
        (short_ocr_pass["memory_id"], short_ocr_fail["memory_id"]),
    )])
    assert len(kept_short) == 2 and folded_short == {}

    # R3 #2: Timestamp in updated post must not bypass opposite signed numbers, while exact mixed signs fold.
    ts_a = _ingest_raw(db, "tg_group", "ts-a", "1", moment,
                       "今日金融市场午盘汇率监测快报显示：欧元汇率变动 +3.2%, 英镑汇率变动 -1%，请留意盘中波动。",
                       extra={"tg_kind": "channel"})
    ts_b = _ingest_raw(db, "tg_group", "ts-b", "2", moment,
                       "15:00 更新：今日金融市场午盘汇率监测快报显示：欧元汇率变动 -2.8%, 英镑汇率变动 -1%，请留意盘中波动。",
                       extra={"tg_kind": "channel"})
    ts_c = _ingest_raw(db, "tg_group", "ts-c", "3", moment,
                       "15:00 更新：今日金融市场午盘汇率监测快报显示：欧元汇率变动 +3.2%, 英镑汇率变动 -1%，请留意盘中波动。",
                       extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([ts_a, ts_b, ts_c])
    assert {r["memory_id"] for r in kept} == {ts_b["memory_id"], ts_c["memory_id"]}
    assert folded == {ts_c["memory_id"]: [ts_a["memory_id"]]}

    # R3 #3: Explicit retraction with shared permalink AND opposite traffic negation must NOT fold.
    orion_orig = _ingest_raw(db, "tg_group", "orion-a", "1", moment,
                             "Orion 2.0 正式发布，今天起分批向开发者开放下载与升级通道。",
                             url="https://t.me/orion_official/100", extra={"tg_kind": "channel"})
    orion_retract = _ingest_raw(db, "tg_group", "orion-b", "2", moment,
                                "延期发布，原公告已撤回，Orion 2.0 下载时间另行通知 https://t.me/orion_official/100",
                                extra={"tg_kind": "channel"})
    road_close = _ingest_raw(db, "tg_group", "road-a", "3", moment,
                             "周末凌晨至次日清晨机场高速东向主干道将封闭进行路面施工养护。",
                             extra={"tg_kind": "channel"})
    road_open = _ingest_raw(db, "tg_group", "road-b", "4", moment,
                            "周末凌晨至次日清晨机场高速东向主干道不会封闭，施工已改期安排。",
                            extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([orion_orig, orion_retract, road_close, road_open])
    assert len(kept) == 4 and folded == {}

    # R3 #4: Attribution stripping keeps differing factual clauses after `来源：新华社，...` while stripping bare attribution lines.
    attr_a = _ingest_raw(db, "tg_group", "attr-a", "1", moment,
                         "医药行业午后快讯汇总持续更新中。\n来源：新华社，甲公司撤回收购方案。",
                         extra={"tg_kind": "channel"})
    attr_b = _ingest_raw(db, "tg_group", "attr-b", "2", moment,
                         "医药行业午后快讯汇总持续更新中。\n来源：新华社，乙公司获得新药批准。",
                         extra={"tg_kind": "channel"})
    attr_bare_1 = _ingest_raw(db, "tg_group", "attr-c", "3", moment,
                              "医药行业午后快讯汇总：多家企业公布临床三期关键节点进展情况。\n来源：新华社",
                              extra={"tg_kind": "channel"})
    attr_bare_2 = _ingest_raw(db, "tg_group", "attr-d", "4", moment,
                              "医药行业午后快讯汇总：多家企业公布临床三期关键节点进展情况。\n来源：路透社",
                              extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([attr_a, attr_b, attr_bare_1, attr_bare_2])
    assert {attr_a["memory_id"], attr_b["memory_id"]}.issubset({r["memory_id"] for r in kept})
    assert len(kept) == 3

    # R3 #5 & #6 & #7 & #8: Subscription boilerplate links, incompatible member URLs, body-cited TG links, and `(https://...)`.
    sub_a = _ingest_raw(db, "tg_group", "sub-a", "1", moment,
                        "央行今天发布银行体系准备金率最新调整细则与流动性说明 https://bank.example/subscribe",
                        extra={"tg_kind": "channel"})
    sub_b = _ingest_raw(db, "tg_group", "sub-b", "2", moment,
                        "央行今天发布数字货币跨境试点项目白皮书与参与机构说明 https://bank.example/subscribe",
                        extra={"tg_kind": "channel"})
    rel_both = _ingest_raw(db, "tg_group", "rel-a", "1", moment,
                           "新版本客户端正式上线，优化离线同步速度与后台内存占用，下载地址见下方：\nhttps://rel.example/android\nhttps://rel.example/ios",
                           extra={"tg_kind": "channel"})
    rel_android = _ingest_raw(db, "tg_group", "rel-b", "2", moment,
                              "新版本客户端正式上线，优化离线同步速度与后台内存占用，下载地址见下方：\nhttps://rel.example/android",
                              extra={"tg_kind": "channel"})
    rel_ios = _ingest_raw(db, "tg_group", "rel-c", "3", moment,
                          "新版本客户端正式上线，优化离线同步速度与后台内存占用，下载地址见下方：\nhttps://rel.example/ios",
                          extra={"tg_kind": "channel"})
    cite_a = _ingest_raw(db, "tg_group", "cite-a", "1", moment,
                         "See original notice for today traffic arrangement\nhttps://t.me/traffic_desk/101",
                         url="https://t.me/cite_a/1", extra={"tg_kind": "channel"})
    cite_b = _ingest_raw(db, "tg_group", "cite-b", "2", moment,
                         "See original notice for today traffic arrangement\nhttps://t.me/traffic_desk/102",
                         url="https://t.me/cite_b/2", extra={"tg_kind": "channel"})
    paren_a = _ingest_raw(db, "tg_group", "par-a", "1", moment,
                          "Orion 客户端夜间热修发布详情见链接 https://release.example/orion 请及时更新",
                          extra={"tg_kind": "channel"})
    paren_b = _ingest_raw(db, "tg_group", "par-b", "2", moment,
                          "Orion 客户端夜间热修发布详情见链接 (https://release.example/orion) 请及时更新",
                          extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([sub_a, sub_b, rel_both, rel_android, rel_ios, cite_a, cite_b, paren_a, paren_b])
    kept_ids = {r["memory_id"] for r in kept}
    assert {sub_a["memory_id"], sub_b["memory_id"], cite_a["memory_id"], cite_b["memory_id"]}.issubset(kept_ids)
    # rel_android folds with rel_both, while rel_ios is rejected against member {android}
    assert rel_ios["memory_id"] in kept_ids
    assert rel_both["memory_id"] in folded and rel_android["memory_id"] in folded[rel_both["memory_id"]]
    # parenthesized URL folds together
    assert len({paren_a["memory_id"], paren_b["memory_id"]} & kept_ids) == 1

    # R3 #9: Legacy TG human-group rows without tg_kind recognize `[10:00 Alice]:` after `[TG·甲 ...]` prefix.
    legacy_g1 = _ingest_raw(db, "tg_group", "leg-g1", "1", moment,
                            "[10:00 Alice]: 这个周末本地开发者聚会有人一起拼车前往园区吗", channel_name="甲")
    legacy_g2 = _ingest_raw(db, "tg_group", "leg-g2", "2", moment,
                            "[10:00 Alice]: 这个周末本地开发者聚会有人一起拼车前往园区吗", channel_name="乙")
    from app.pipeline.sanitize import is_chat_group
    assert is_chat_group(legacy_g1) is True and is_chat_group(legacy_g2) is True
    kept, folded = dedup_tg_broadcast_rows([legacy_g1, legacy_g2])
    assert len(kept) == 2 and folded == {}


def test_round3_retry_parked_promotion_and_reanalyze_evidence(settings, db, monkeypatch):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    # R3 #10: Disabling TG_DISTILL_ENABLED must NOT let sampled fallback consume parked dedup group members.
    orig = _ingest_raw(db, "tg_group", "park-orig", "1", moment - timedelta(hours=40),
                       "星辉芯片架构升级详解与性能数据发布，首批支持桌面端主流主板与工作站平台。",
                       extra={"tg_kind": "channel"})
    fwd = _ingest_raw(db, "tg_group", "park-fwd", "2", moment - timedelta(hours=39),
                      "星辉芯片架构升级详解与性能数据发布，首批支持桌面端主流主板与工作站平台。",
                      extra={"tg_kind": "channel"})
    # Park retries as failed Map group from earlier run.
    digest._remember_chat_retries(
        db, [orig["memory_id"], fwd["memory_id"]],
        {orig["memory_id"]: 1},
        {orig["memory_id"]: [fwd["memory_id"]]},
    )
    # Run digest with TG_DISTILL_ENABLED=false while orig/fwd have >= 12h old recent timestamps too.
    db.execute("UPDATE raw_items SET timestamp=? WHERE memory_id=?",
               ((moment - timedelta(hours=12)).isoformat(timespec="seconds"), orig["memory_id"]))
    db.execute("UPDATE raw_items SET timestamp=? WHERE memory_id=?",
               ((moment - timedelta(hours=11)).isoformat(timespec="seconds"), fwd["memory_id"]))
    monkeypatch.setenv("MAGPIE_API_KEY", "test-key")
    cfg = _config(settings, MAGPIE_API_KEY="test-key", CHAT_DISTILL_ENABLED="true", TG_DISTILL_ENABLED="false",
                  ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false", CONSOLIDATE_ENABLED="false")
    seen_batches = []

    def fake_map(_analyzer, batches, _ref):
        seen_batches.extend(batches)
        return MapResult([], set(), set())

    monkeypatch.setattr(digest, "map_chat_batches", fake_map)
    digest._digest(cfg, db, moment, "am")
    # Neither parked TG item should have created an event under sampled fallback!
    assert db.rows("SELECT 1 FROM reviewed_items WHERE item_id IN (?,?)",
                   (orig["memory_id"], fwd["memory_id"])) == []
    assert seen_batches == []

    # R3 #11: Promoting an expired copy when a younger sibling exists must prefer the younger sibling.
    db.execute("DELETE FROM job_state WHERE name IN (?,?,?)",
               (digest.CHAT_RETRY_STATE, digest.CHAT_RETRY_COUNTS, digest.CHAT_DEDUP_GROUPS_STATE))
    db.execute("DELETE FROM raw_items")
    rep_70h = _ingest_raw(db, "tg_group", "p-blk", "1", moment - timedelta(hours=70), "旧主条", extra={"tg_kind": "channel"})
    dup_73h = _ingest_raw(db, "tg_group", "p-old", "2", moment - timedelta(hours=73), "更早转发", extra={"tg_kind": "channel"})
    dup_67h = _ingest_raw(db, "tg_group", "p-new", "3", moment - timedelta(hours=67), "较新转发", extra={"tg_kind": "channel"})
    db.blacklist_channel("tg_group", "p-blk")
    digest._remember_chat_retries(
        db, [rep_70h["memory_id"], dup_73h["memory_id"], dup_67h["memory_id"]],
        {rep_70h["memory_id"]: 1},
        {rep_70h["memory_id"]: [dup_73h["memory_id"], dup_67h["memory_id"]]},
    )
    cutoff = (moment - timedelta(hours=36)).isoformat(timespec="seconds")
    pending, _parked, _counts, groups_map = digest._pending_chat_retries(
        db, cutoff, moment, ["tg_group"], set(), max_retries=3,
    )
    assert {r["memory_id"] for r in pending} == {dup_73h["memory_id"], dup_67h["memory_id"]}
    assert dup_67h["memory_id"] in groups_map and dup_73h["memory_id"] in groups_map[dup_67h["memory_id"]]
    assert db.rows("SELECT 1 FROM reviewed_items WHERE item_id=?", (dup_67h["memory_id"],)) == []

    # R3 #12: --reanalyze-recent keeps fuller deduped WeChat MP articles in evidence (only hides deduped TG broadcasts).
    mp_url = "https://mp.weixin.qq.com/s/LongArticleTest"
    mp_short = _ingest_raw(db, "wechat_mp", "mp-1", "1", moment, "短版" + ("甲" * 415), url=mp_url)
    mp_long = _ingest_raw(db, "wechat_mp", "mp-2", "2", moment, "长版" + ("乙" * 1309), url=mp_url)
    mp_ev = db.add_event("公众号长文", "摘要", 0.70, [mp_short, mp_long])
    db.mark_reviewed([mp_long["memory_id"]], "deduped")
    recent_groups = list(digest._recent_analysis_groups(db, [mp_short, mp_long]))
    matching = [ev for ev, _members, eid in recent_groups if eid == mp_ev]
    assert len(matching) == 1 and {r["memory_id"] for r in matching[0]} == {mp_short["memory_id"], mp_long["memory_id"]}

    # R3 #13: Reanalysis clears prior perspectives; consolidation still must NOT synthesize a perspective for folded TG copy.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    tg_rep = _ingest_raw(db, "tg_group", "re-rep", "1", moment, "天琴座数据库 5.0 正式开源，支持分布式事务与兼容协议。",
                         channel_name="TG源频道", extra={"tg_kind": "channel"})
    tg_fwd = _ingest_raw(db, "tg_group", "re-fwd", "2", moment, "天琴座数据库 5.0 正式开源，支持分布式事务与兼容协议。",
                         channel_name="TG转发频道", extra={"tg_kind": "channel"})
    qq_bench = _ingest_raw(db, "qq_group", "re-qq", "3", moment, "QQ群实测天琴座数据库 5.0 吞吐达到 900K QPS。")
    mixed_id = db.add_event("天琴座数据库 5.0 开源并实测 900K QPS", "摘要含 QQ 实测 900K QPS 结论。", 0.78, [tg_rep, tg_fwd, qq_bench])
    db.mark_reviewed([tg_rep["memory_id"], qq_bench["memory_id"]], "event")
    db.mark_reviewed([tg_fwd["memory_id"]], "deduped")
    # Simulate --reanalyze-recent reset + second event merge without prior perspectives.
    db.execute("UPDATE events SET meta_json='{}' WHERE memory_id=?", (mixed_id,))
    other_ch = _ingest_raw(db, "coolapk", "re-cool", "4", moment, "酷安关注天琴座数据库 5.0 正式开源，实测 900K QPS。")
    db.add_event("天琴座数据库 5.0 开源并实测 900K QPS", "天琴座数据库 5.0 开源，酷安补充实测 900K QPS 结论。", 0.71, [other_ch])
    analyzer = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)
    assert consolidate_events(settings, db, analyzer, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    persp_channels = {p["channel_id"] for p in db.get_event_detail(mixed_id, "owner@example.test")["perspectives"]}
    assert "re-rep" in persp_channels and "re-qq" in persp_channels and "re-fwd" not in persp_channels


def test_round3_core_cap_perspectives_and_blacklist_consistency(settings, db):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    notes = MarkdownStore(settings.memory, db)
    # R3 #14: 18 high-tier 0.30 QQ events (rank 0.38) must NOT drop a qualifying 0.36 two-channel QQ event before _pick_source_index.
    db.set_channel_tier("qq_group", "qq-hi", "high")
    for idx in range(18):
        r = _ingest_raw(db, "qq_group", "qq-hi", f"qh-{idx}", moment, f"QQ 高低分 {idx}")
        db.add_event(f"QQ 高低分 {idx}", "摘要", 0.30, [r])
    norm_1 = _ingest_raw(db, "qq_group", "qq-n1", "qn-1", moment, "双群验证事件甲")
    norm_2 = _ingest_raw(db, "qq_group", "qq-n2", "qn-2", moment, "双群验证事件乙")
    qual_ev = db.add_event("双群核心保护 0.36", "摘要", 0.36, [norm_1, norm_2])
    digest._digest(_config(settings, DIGEST_MAX_EVENTS="60", CONSOLIDATE_ENABLED="false"), db, moment, "am")
    [saved] = db.rows("SELECT content FROM reports")
    selected = json.loads(saved["content"])["events"]
    assert qual_ev in {e["memory_id"] for e in selected}
    assert sum(1 for e in selected if e["source"] == "qq_group") <= 18

    # R3 #15: Eligible perspective-only Coolapk platform appears in source_summary and qualifies TG normal breakout gate.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "tg-hi-only", "high")
    tg_norm_item = _ingest_raw(db, "tg_group", "tg-n", "tn-1", moment, "跨生态视角新闻报道", extra={"tg_kind": "channel"})
    persp_cool_meta = {"consolidation": {"perspectives": [
        {"source": "coolapk", "channel_id": "cool-p", "channel_name": "酷安独立视角"},
    ]}}
    tg_cross_ev = db.add_event("TG+酷安视角", "摘要", 0.45, [tg_norm_item], meta=persp_cool_meta)
    hydrated_cross = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (tg_cross_ev,))[0],
        db.event_items([tg_cross_ev])[tg_cross_ev],
        channel_tiers=db.channel_tier_map(),
    )
    assert hydrated_cross["source_summary"]["platform_count"] == 2
    assert set(hydrated_cross["source_summary"]["platforms"]) == {"tg_group", "coolapk"}
    assert hydrated_cross["tg_broadcast_only"] is False
    selected_cross = digest._select_report_events([hydrated_cross], settings, db, db.channel_tier_map())
    assert len(selected_cross) == 1 and selected_cross[0]["normal_breakout"] is True

    # R3 #16: Consolidation includes filtered persisted perspective-only Coolapk channel in scoring & attribution whitelist.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    tg_c1 = _ingest_raw(db, "tg_group", "tg-c1", "c1", moment, "星海桌面环境 3.0 正式发布，重构渲染管线。", extra={"tg_kind": "channel"})
    tg_c2 = _ingest_raw(db, "tg_group", "tg-c2", "c2", moment, "星海桌面环境 3.0 正式发布，重构渲染管线与内存调度。", extra={"tg_kind": "channel"})
    ev1 = db.add_event("星海桌面环境 3.0 发布", "重构渲染管线。", 0.72, [tg_c1],
                       meta={"consolidation": {"perspectives": [
                           {"source": "coolapk", "channel_id": "cool-p", "channel_name": "酷安测试频道",
                            "summary": "酷安测试频道实测帧率提升明显。", "score": 0.72, "item_ids": []},
                       ]}})
    ev2 = db.add_event("星海桌面环境 3.0 正式发布", "重构渲染管线与内存调度。", 0.71, [tg_c2])
    payload = {
        "groups": [{
            "event_ids": ["E1", "E2"],
            "title": "星海桌面环境 3.0 发布",
            "summary": "星海桌面环境 3.0 发布，酷安测试频道实测帧率提升明显。",
            "key_points": ["重构渲染管线与内存调度"],
            "entities": ["星海桌面环境"],
            "verification": {
                "consensus": ["星海桌面环境 3.0 发布"],
                "single_source": [{"claim": "酷安测试频道实测帧率提升明显。", "source": "酷安测试频道"}],
                "conflicts": [],
            },
            "comparison": {"stances": [], "platform_diffs": []},
        }],
    }
    cfg_llm = _config(settings, MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    analyzer = Analyzer(cfg_llm,
                        Mock(retrieve=Mock(return_value=[])),
                        lambda _body: {"finish_reason": "stop", "message": {"content": json.dumps(payload, ensure_ascii=False)}})
    assert consolidate_events(cfg_llm, db, analyzer, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    [merged_row] = db.rows("SELECT * FROM events WHERE memory_id=?", (ev1,))
    cons = json.loads(merged_row["meta_json"])["consolidation"]
    assert cons["distinct_sources"] == 2 and cons["corroboration_bonus"] == pytest.approx(0.03)
    assert cons["verification"]["single_source"] == [{"claim": "酷安测试频道实测帧率提升明显。", "source": "酷安测试频道"}]

    # R3 #17 & #18: Blacklisted high-tier perspective, blacklisted WeChat source, and name-blacklisted XHS perspective
    # must NOT unlock high-tier TG probing or supply a 2nd platform in Topics or Probe (raw or hydrated).
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "tg-blk-hi", "high")
    tg_plain = _ingest_raw(db, "tg_group", "tg-plain", "tp-1", moment, "普通 TG 新闻事件", extra={"tg_kind": "channel"})
    wx_blk_item = _ingest_raw(db, "wechat_mp", "wx-blk", "wb-1", moment, "屏蔽公众号原文")
    ev_blk_persp = db.add_event("TG 与已屏蔽高优视角", "核心结论。", 0.80, [tg_plain], meta={
        "consolidation": {"perspectives": [
            {"source": "tg_group", "channel_id": "tg-blk-hi", "channel_name": "屏蔽高优频道"},
            {"source": "xiaohongshu", "channel_id": "", "channel_name": "小红书屏蔽博主"},
        ]},
    })
    ev_blk_src = db.add_event("TG 与已屏蔽微信源", "核心结论。", 0.80, [tg_plain, wx_blk_item])
    db.blacklist_channel("tg_group", "tg-blk-hi", "屏蔽高优频道")
    db.blacklist_channel("wechat_mp", "wx-blk", "屏蔽公众号")
    db.blacklist_channel("xiaohongshu", "xhs-blk-id", "小红书屏蔽博主")

    from app.db import blocked_channel_matcher
    from app.memory.topics import _load_events
    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    tiers = db.channel_tier_map()
    hyd_persp = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_blk_persp,))[0],
        db.event_items([ev_blk_persp])[ev_blk_persp],
        channel_tiers=tiers,
        blocked_channels=blocked,
    )
    hyd_src = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_blk_src,))[0],
        db.event_items([ev_blk_src])[ev_blk_src],
        channel_tiers=tiers,
        blocked_channels=blocked,
    )
    assert hyd_persp["channel_tier"] == "normal" and hyd_persp["tg_broadcast_only"] is True
    assert hyd_src["source_summary"]["platform_count"] == 1 and hyd_src["tg_broadcast_only"] is True

    loaded = _load_events(db, db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (ev_blk_persp, ev_blk_src)))
    assert loaded[ev_blk_persp].platforms == frozenset({"tg_group"}) and loaded[ev_blk_persp].tg_broadcast_only is True
    assert loaded[ev_blk_src].platforms == frozenset({"tg_group"}) and loaded[ev_blk_src].tg_broadcast_only is True

    # Neither ID-only nor hydrated report cards can trigger automatic probe.
    assert select_probe_candidates(settings, db, notes, [hyd_persp, hyd_src]) == []
    # Even stale stale-snapshot hydrated fields cannot trick probe when channel records show all secondary channels are blocked.
    stale_hyd = {**hyd_persp, "channel_tier": "high", "tg_broadcast_only": False, "source_summary": {"platform_count": 2}}
    assert select_probe_candidates(settings, db, notes, [stale_hyd]) == []


def test_round4_dedup_guards_dates_comparators_negations_links_groups_and_syndication(settings, db):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    # R4 B1: Dates like `2026-12-03 15:00` and `15:00 更新` with unsigned price change must NOT fold conflicting metrics.
    dt_a = _ingest_raw(db, "tg_group", "dt-a", "1", moment,
                       "2026-12-03 15:00 今日金融市场汇率监测快报：欧元 +3.2%，英镑 -1%，请留意盘中波动。",
                       extra={"tg_kind": "channel"})
    dt_b = _ingest_raw(db, "tg_group", "dt-b", "2", moment,
                       "2026-12-03 15:30 更新：今日金融市场汇率监测快报：欧元 -2.8%，英镑 -1%，请留意盘中波动。",
                       extra={"tg_kind": "channel"})
    px_a = _ingest_raw(db, "tg_group", "px-a", "3", moment,
                       "今日比特币现货成交重点监测报价达到 95000 美元整数关口，市场买盘持续涌入。",
                       extra={"tg_kind": "channel"})
    px_b = _ingest_raw(db, "tg_group", "px-b", "4", moment,
                       "15:00 更新：今日比特币现货成交重点监测报价达到 96000 美元整数关口，市场买盘持续涌入。",
                       extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([dt_a, dt_b, px_a, px_b])
    assert len(kept) == 4 and folded == {}

    # R4 B2 & B3 & B4: Comparators (`≥` vs `≤`), `is` vs `isn't`, long Chinese negation insertion, `来源：...称...`
    cmp_a = _ingest_raw(db, "tg_group", "cmp-a", "1", moment,
                        "设备运行环境巡检规范通知：核心机房温度 ≥ 30℃ 时自动触发告警。",
                        extra={"tg_kind": "channel"})
    cmp_b = _ingest_raw(db, "tg_group", "cmp-b", "2", moment,
                        "设备运行环境巡检规范通知：核心机房温度 ≤ 30℃ 时自动触发告警。",
                        extra={"tg_kind": "channel"})
    en_a = _ingest_raw(db, "tg_group", "en-a", "3", moment,
                       "The transit authority confirms that the airport express is operating on its regular timetable this weekend.",
                       extra={"tg_kind": "channel"})
    en_b = _ingest_raw(db, "tg_group", "en-b", "4", moment,
                       "The transit authority confirms that the airport express isn't operating on its regular timetable this weekend.",
                       extra={"tg_kind": "channel"})
    long_ins_a = _ingest_raw(db, "tg_group", "li-a", "5", moment,
                             "市中心重点博物馆群与文化历史展馆公告本周末面向市民游客照常开展接待服务。",
                             extra={"tg_kind": "channel"})
    long_ins_b = _ingest_raw(db, "tg_group", "li-b", "6", moment,
                             "市中心重点博物馆群与文化历史展馆公告因场馆电路消防全面检修施工本周末不会开放面向市民游客接待服务。",
                             extra={"tg_kind": "channel"})
    claim_a = _ingest_raw(db, "tg_group", "cl-a", "7", moment,
                          "医药行业午后快讯汇总持续更新中。\n来源：新华社称甲公司已撤回收购，详情见公司公告。",
                          extra={"tg_kind": "channel"})
    claim_b = _ingest_raw(db, "tg_group", "cl-b", "8", moment,
                          "医药行业午后快讯汇总持续更新中。\n来源：新华社称甲公司已批准收购，详情见公司公告。",
                          extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([cmp_a, cmp_b, en_a, en_b, long_ins_a, long_ins_b, claim_a, claim_b])
    assert len(kept) == 8 and folded == {}

    # R4 B5 & B6: `/s/<ch>/<id>` preview links, `/app/#/android` vs `/#/ios` fragments, and `/subscribe?lang=zh` boilerplate.
    pv_a = _ingest_raw(db, "tg_group", "pv-a", "1", moment,
                       "Cityrail latest maintenance schedule notice\nhttps://t.me/s/cityrail/100",
                       url="https://t.me/pv_a/1", extra={"tg_kind": "channel"})
    pv_b = _ingest_raw(db, "tg_group", "pv-b", "2", moment,
                       "Cityrail latest maintenance schedule notice\nhttps://t.me/s/cityrail/101",
                       url="https://t.me/pv_b/2", extra={"tg_kind": "channel"})
    hash_a = _ingest_raw(db, "tg_group", "hs-a", "3", moment,
                         "Orion 客户端安装包与分发页面已正式更新，详情点击链接查看 https://rel.example/app/#/android",
                         extra={"tg_kind": "channel"})
    hash_b = _ingest_raw(db, "tg_group", "hs-b", "4", moment,
                         "Orion 客户端安装包与分发页面已正式更新，详情点击链接查看 https://rel.example/app/#/ios",
                         extra={"tg_kind": "channel"})
    sub_a = _ingest_raw(db, "tg_group", "sb-a", "5", moment,
                        "央行今天发布银行体系准备金率最新调整细则说明 https://bank.example/subscribe?lang=zh",
                        extra={"tg_kind": "channel"})
    sub_b = _ingest_raw(db, "tg_group", "sb-b", "6", moment,
                        "央行今天发布数字货币跨境试点项目白皮书与参与机构说明 https://bank.example/subscribe?lang=zh",
                        extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([pv_a, pv_b, hash_a, hash_b, sub_a, sub_b])
    assert len(kept) == 6 and folded == {}

    # R4 B8: Member-to-member constraint & pair-min length for cited links under a neutral/long rep.
    db.execute("DELETE FROM raw_items")
    hi_rep = _ingest_raw(db, "tg_group", "b8-hi", "1", moment,
                         "国家外汇与汇率市场盘中监测核心快报正文内容汇总，当前主要货币对波动情况说明。",
                         extra={"tg_kind": "channel"})
    pos_copy = _ingest_raw(db, "tg_group", "b8-pos", "2", moment,
                           "国家外汇与汇率市场盘中监测核心快报正文内容汇总，当前主要货币对波动 +3.2% 情况说明。",
                           extra={"tg_kind": "channel"})
    neg_copy = _ingest_raw(db, "tg_group", "b8-neg", "3", moment,
                           "国家外汇与汇率市场盘中监测核心快报正文内容汇总，当前主要货币对波动 -2.8% 情况说明。",
                           extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([hi_rep, pos_copy, neg_copy], channel_tiers={("tg_group", "b8-hi"): "high"})
    # hi_rep absorbs one signed copy, then rejects the opposite-signed copy against that admitted group member!
    assert {r["memory_id"] for r in kept} in (
        {hi_rep["memory_id"], neg_copy["memory_id"]},
        {hi_rep["memory_id"], pos_copy["memory_id"]},
    )

    long_rep = _ingest_raw(db, "tg_group", "b8-lr", "4", moment,
                           "铁路部门发布本周重点线路客流调度与临时停运运行调整详细通知，同时附带沿线重点车站接驳指南与购票退改签完整保障条款说明。"
                           "本次调整涵盖京沪高铁、京广高铁及沪昆高铁多趟跨局直通列车，具体停运车次与恢复开行日期详见车站公告以及官方服务页面发布的最新说明信息，旅客可通过官方网站办理退票手续。"
                           "\nhttps://rail.example/notice/week",
                           extra={"tg_kind": "channel"})
    short_cite = _ingest_raw(db, "tg_group", "b8-sc", "5", moment,
                             "铁路部门发布本周重点线路客流调度与临时停运运行调整详细通知请见下方链接。\nhttps://rail.example/notice/week\nhttps://t.me/desk_a/1",
                             url="https://t.me/b8_sc/1", extra={"tg_kind": "channel"})
    long_cite_b = _ingest_raw(db, "tg_group", "b8-lc", "6", moment,
                              "铁路部门发布本周重点线路客流调度与临时停运运行调整详细通知，同时附带沿线重点车站接驳指南与购票退改签完整保障条款说明。"
                              "本次调整涵盖京沪高铁、京广高铁及沪昆高铁多趟跨局直通列车，具体停运车次与恢复开行日期详见车站公告以及官方服务页面发布的最新说明信息，旅客可通过官方网站办理退票手续。"
                              "\nhttps://rail.example/notice/week\nhttps://t.me/desk_b/2",
                              url="https://t.me/b8_lc/2", extra={"tg_kind": "channel"})
    kept_cite, _ = dedup_tg_broadcast_rows([long_rep, short_cite, long_cite_b], channel_tiers={("tg_group", "b8-lr"): "high"})
    # high long_rep absorbs at most one cited member, then rejects the conflicting cited member via pair min_len < 120!
    assert {r["memory_id"] for r in kept_cite} in (
        {long_rep["memory_id"], long_cite_b["memory_id"]},
        {long_rep["memory_id"], short_cite["memory_id"]},
    )

    # R4 B9: 21+ widely syndicated copies exceeding max_df still fold via shingle index.
    db.execute("DELETE FROM raw_items")
    body = "全球半导体先进制程供应链今天上午宣布完成新一代光刻设备关键验收测试节点并计划于下季度全面交付产线客户。"
    syndicated = [
        _ingest_raw(db, "tg_group", f"syn-{i}", str(i), moment, f"{chr(65 + i)} {body}", extra={"tg_kind": "channel"})
        for i in range(21)
    ]
    kept_syn, folded_syn = dedup_tg_broadcast_rows(syndicated)
    assert len(kept_syn) == 1 and sum(len(v) for v in folded_syn.values()) == 20


def test_round4_digest_p1_retries_reanalyze_markdown_and_cross_pipeline_consistency(settings, db, monkeypatch):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    notes = MarkdownStore(settings.memory, db)

    # R4 P1 & D1 & D4 & D7:
    # - Fully-blocked active non-highlighted TG event must NOT crash digest with KeyError('channel_tier').
    # - Blocked highlighted MP primary + live ordinary TG secondary -> operational source is tg_group, highlighted=False, blocked when cap=0.
    # - Consolidated base_score=0.53 + 0.03 bonus from blocked MP drops back to 0.53 (fails 0.55 normal breakout).
    db.set_channel_tier("tg_group", "tg-hi-other", "high")
    blk_only_tg = _ingest_raw(db, "tg_group", "tg-blk-only", "1", moment, "全部被屏蔽的 TG 事件", extra={"tg_kind": "channel"})
    db.add_event("仅黑名单频道事件", "摘要", 0.80, [blk_only_tg])

    mp_blk_hi = _ingest_raw(db, "wechat_mp", "mp-blk", "2", moment, "黑名单加星公众号", highlighted=True)
    tg_sec = _ingest_raw(db, "tg_group", "tg-sec", "3", moment, "普通 TG 次要新闻", extra={"tg_kind": "channel"})
    ev_blk_prim = db.add_event("主来源黑名单+普通TG", "摘要", 0.53, [mp_blk_hi, tg_sec],
                               meta={"consolidation": {"base_score": 0.53, "corroboration_bonus": 0.03,
                                                       "perspectives": [
                                                           {"source": "wechat_mp", "channel_id": "mp-blk", "channel_name": "黑名单加星公众号"},
                                                           {"source": "tg_group", "channel_id": "tg-sec", "channel_name": "普通 TG 次要新闻"},
                                                       ]}})
    # Boost persisted DB score to 0.56 as pre-blacklist consolidation left it.
    db.execute("UPDATE events SET score=0.56 WHERE memory_id=?", (ev_blk_prim,))

    db.blacklist_channel("tg_group", "tg-blk-only")
    db.blacklist_channel("wechat_mp", "mp-blk")

    # Even with TG_BROADCAST_REPORT_MAX_EVENTS=0, neither fully-blocked TG nor blocked-primary+TG passes (and no KeyError!).
    res = digest._digest(
        _config(settings, TG_BROADCAST_REPORT_MAX_EVENTS="0", CONSOLIDATE_ENABLED="false",
                ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false"),
        db, moment, "am",
    )
    assert res["events"] == 0

    # Check snapshot hydration with saved platform_count=2 overrides to 1 when attribution records exist (R4 D7).
    from app.db import blocked_channel_matcher
    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    snap_card = digest.hydrate_report_event(
        {
            "memory_id": "snap-d7",
            "title": "旧卡片",
            "summary": "摘要",
            "score": 0.56,
            "sources": [{"source": "wechat_mp", "channel_id": "mp-blk", "channel_name": "blk"},
                        {"source": "tg_group", "channel_id": "tg-sec", "channel_name": "sec"}],
            "source_summary": {"platform_count": 2, "platforms": ["wechat_mp", "tg_group"], "channel_count": 2},
        },
        [],
        channel_tiers=db.channel_tier_map(),
        blocked_channels=blocked,
    )
    assert snap_card["source_summary"]["platform_count"] == 1
    assert snap_card["source_summary"]["platforms"] == ["tg_group"]
    assert snap_card["tg_broadcast_only"] is True

    # R4 D8: _report_markdown includes Coolapk perspective platform in coverage breakdown while keeping 6-key source_summary.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    tg_live = _ingest_raw(db, "tg_group", "tg-live", "t1", moment, "跨平台 Markdown 展示测试新闻", extra={"tg_kind": "channel"})
    ev_md = db.add_event(
        "跨平台视角标题", "跨平台视角摘要", 0.85, [tg_live],
        meta={"consolidation": {"perspectives": [
            {"source": "coolapk", "channel_id": "cool-only", "channel_name": "酷安独有"},
        ]}},
    )
    digest._digest(_config(settings, CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false"), db, moment, "am")
    [rep_row] = db.rows("SELECT content FROM reports")
    rep_ev = json.loads(rep_row["content"])["events"][0]
    assert set(rep_ev["source_summary"]) == {"channel_count", "platform_count", "platforms", "merged_count", "corroboration_bonus", "spectrum"}
    md_path = settings.data / "reports" / f"{moment.date()}_am.md"
    md_text = md_path.read_text(encoding="utf-8")
    assert "跨平台整合：TG（1 个频道）、酷安（1 个频道）" in md_text

    # R4 D2 & D3: Promoted 67h younger copy stays representative across dedup; 15 parked rows + parked singleton excluded in SQL.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM job_state")
    db.execute("DELETE FROM reviewed_items")
    rep_70h = _ingest_raw(db, "tg_group", "d2-blk", "1", moment - timedelta(hours=70),
                          "全球半导体设备厂商发布最新晶圆检测技术白皮书与年度交付计划详情。", extra={"tg_kind": "channel"})
    dup_73h = _ingest_raw(db, "tg_group", "d2-old", "2", moment - timedelta(hours=73),
                          "全球半导体设备厂商发布最新晶圆检测技术白皮书与年度交付计划详情。", extra={"tg_kind": "channel"})
    dup_67h = _ingest_raw(db, "tg_group", "d2-new", "3", moment - timedelta(hours=67),
                          "全球半导体设备厂商发布最新晶圆检测技术白皮书与年度交付计划详情。", extra={"tg_kind": "channel"})
    db.blacklist_channel("tg_group", "d2-blk")
    digest._remember_chat_retries(
        db, [rep_70h["memory_id"], dup_73h["memory_id"], dup_67h["memory_id"]],
        {rep_70h["memory_id"]: 1},
        {rep_70h["memory_id"]: [dup_73h["memory_id"], dup_67h["memory_id"]]},
    )
    cutoff_iso = (moment - timedelta(hours=36)).isoformat(timespec="seconds")
    pending_d2, _parked, _counts, saved_groups_d2 = digest._pending_chat_retries(
        db, cutoff_iso, moment, ["tg_group"], set(), max_retries=3,
    )
    map_in_d2, folded_d2 = dedup_tg_broadcast_rows(pending_d2, preferred_rep_ids=set(saved_groups_d2))
    assert [r["memory_id"] for r in map_in_d2] == [dup_67h["memory_id"]]
    assert folded_d2 == {dup_67h["memory_id"]: [dup_73h["memory_id"]]}

    # R4 D3: 15 parked newer TG rows + parked singleton + 1 eligible row when TG_DISTILL_ENABLED=false.
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM job_state")
    parked_ids = [
        _ingest_raw(db, "tg_group", "pk-ch", f"pk-{i}", moment - timedelta(minutes=i), f"停靠消息 {i}", extra={"tg_kind": "channel"})["memory_id"]
        for i in range(15)
    ]
    parked_singleton = _ingest_raw(db, "tg_group", "pk-single", "ps-1", moment - timedelta(minutes=20), "停靠单条消息", extra={"tg_kind": "channel"})["memory_id"]
    elig_16th = _ingest_raw(db, "tg_group", "pk-ch", "elig-16", moment - timedelta(minutes=30), "第16条可用 TG 消息", extra={"tg_kind": "channel"})["memory_id"]
    digest._remember_chat_retries(
        db, [*parked_ids, parked_singleton],
        {mid: 1 for mid in (*parked_ids, parked_singleton)},
        {parked_ids[0]: parked_ids[1:]},
    )
    monkeypatch.setenv("MAGPIE_API_KEY", "test-key")
    cfg_disabled_tg = _config(settings, MAGPIE_API_KEY="test-key", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false",
                              ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false", CONSOLIDATE_ENABLED="false")
    analyzed_contents = []
    from app.pipeline.analyze import Analyzer as _An
    monkeypatch.setattr(_An, "analyze_batch", lambda self, batch, _ref: [
        analyzed_contents.append([r["memory_id"] for r in grp]) or Analysis("标题", "摘要", 0.6, [], [])
        for grp in batch
    ])
    digest._digest(cfg_disabled_tg, db, moment, "am")
    flat_analyzed = {mid for grp in analyzed_contents for mid in grp}
    assert elig_16th in flat_analyzed
    assert parked_singleton not in flat_analyzed and not (set(parked_ids) & flat_analyzed)

    # R4 D5: --reanalyze-recent recovers folded copy when original TG rep is blacklisted.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    tg_o = _ingest_raw(db, "tg_group", "re-blk-o", "1", moment, "开源微内核系统 6.0 正式发布并公布技术架构细节说明。", extra={"tg_kind": "channel"})
    tg_c = _ingest_raw(db, "tg_group", "re-live-c", "2", moment, "开源微内核系统 6.0 正式发布并公布技术架构细节说明。", extra={"tg_kind": "channel"})
    qq_b = _ingest_raw(db, "qq_group", "re-qq-b", "3", moment, "QQ群实测开源微内核 6.0 启动耗时缩短 40%。")
    ev_re = db.add_event("微内核 6.0 发布", "摘要", 0.78, [tg_o, tg_c, qq_b])
    db.mark_reviewed([tg_c["memory_id"]], "deduped")
    db.blacklist_channel("tg_group", "re-blk-o")
    re_groups = list(digest._recent_analysis_groups(db, [qq_b]))
    matched_ev = [ev for ev, _m, eid in re_groups if eid == ev_re]
    assert len(matched_ev) == 1 and {r["memory_id"] for r in matched_ev[0]} == {tg_c["memory_id"], qq_b["memory_id"]}

    # R4 C1, C2, C3, C4, C5, C6:
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM channel_blacklist")
    # C1: Verifier must NOT receive folded TG forward as single_source attribution.
    tg_orig = _ingest_raw(db, "tg_group", "c1-orig", "1", moment, "天舟操作系统 2.0 正式发布。", channel_name="TG源", extra={"tg_kind": "channel"})
    tg_fold = _ingest_raw(db, "tg_group", "c1-fold", "2", moment, "天舟操作系统 2.0 正式发布。", channel_name="TG转发", extra={"tg_kind": "channel"})
    qq_val = _ingest_raw(db, "qq_group", "c1-qq", "3", moment, "QQ群实测天舟 2.0 延迟 1ms。")
    e_mix = db.add_event("天舟 2.0 发布并实测延迟 1ms", "QQ群实测天舟 2.0 延迟 1ms。", 0.78, [tg_orig, tg_fold, qq_val])
    db.mark_reviewed([tg_fold["memory_id"]], "deduped")
    cool_ev = _ingest_raw(db, "coolapk", "c1-cool", "4", moment, "酷安补充天舟 2.0 实测支持。")
    db.add_event("天舟 2.0 酷安实测", "天舟操作系统 2.0 支持新平台，实测延迟 1ms。", 0.72, [cool_ev])
    bad_verify_payload = {
        "groups": [{
            "event_ids": ["E1", "E2"],
            "title": "天舟 2.0 发布与实测",
            "summary": "天舟操作系统 2.0 正式发布，实测延迟 1ms。",
            "key_points": ["实测延迟 1ms"],
            "entities": ["天舟"],
            "verification": {
                "consensus": ["天舟操作系统 2.0 正式发布"],
                "single_source": [{"claim": "实测延迟 1ms。", "source": "TG转发"}],
                "conflicts": [],
            },
            "comparison": {"stances": [], "platform_diffs": []},
        }],
    }
    cfg_llm = _config(settings, MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    con_an = Analyzer(cfg_llm, Mock(retrieve=Mock(return_value=[])),
                      lambda _body: {"finish_reason": "stop", "message": {"content": json.dumps(bad_verify_payload, ensure_ascii=False)}})
    assert consolidate_events(cfg_llm, db, con_an, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    [e_mix_row] = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e_mix,))
    assert json.loads(e_mix_row["meta_json"])["consolidation"]["verification"]["single_source"] == []

    # C3: db.link_event_items() retains perspective-only Coolapk corroboration bonus!
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    t1 = _ingest_raw(db, "tg_group", "c3-tg", "1", moment, "A", extra={"tg_kind": "channel"})
    t2 = _ingest_raw(db, "tg_group", "c3-tg2", "2", moment, "B", extra={"tg_kind": "channel"})
    c3_ev = db.add_event("C3", "摘要", 0.80, [t1], meta={"consolidation": {
        "base_score": 0.80, "corroboration_bonus": 0.03,
        "perspectives": [{"source": "coolapk", "channel_id": "cool-c3", "channel_name": "酷安视角"}],
    }})
    db.link_event_items(c3_ev, [t2["memory_id"]])
    [c3_row] = db.rows("SELECT score, meta_json FROM events WHERE memory_id=?", (c3_ev,))
    assert c3_row["score"] == pytest.approx(0.83)
    assert json.loads(c3_row["meta_json"])["consolidation"]["distinct_sources"] == 2

    # C2 & C4: Blocked-raw-source + live perspective stays in consolidation; fully-blocked event excluded from consolidation & Topics;
    # C5 & C6: Hydrated report card preserves DB item_id for blocking old-display-name perspective; chat_channels-only gating works.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    mp_item = _ingest_raw(db, "wechat_mp", "c5-mp", "1", moment, "屏蔽正文", channel_name="旧公众号")
    tg_base = _ingest_raw(db, "tg_group", "c5-tg", "2", moment, "普通新闻", extra={"tg_kind": "channel"})
    c5_ev = db.add_event("C5 视角名绕过测试", "核心结论。", 0.80, [tg_base, mp_item], meta={
        "consolidation": {"perspectives": [
            {"source": "wechat_mp", "channel_id": "", "channel_name": "更名前旧名", "item_ids": [mp_item["memory_id"]]},
        ]},
    })
    blk_sole = _ingest_raw(db, "tg_group", "c4-sole", "3", moment, "单独黑名单 TG", extra={"tg_kind": "channel"})
    c4_sole_ev = db.add_event("仅黑名单事件", "仅黑名单内容。", 0.80, [blk_sole])
    db.blacklist_channel("wechat_mp", "c5-mp", "旧公众号")
    db.blacklist_channel("tg_group", "c4-sole", "c4-sole")

    from app.memory.topics import _load_events
    loaded_c4 = _load_events(db, db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (c5_ev, c4_sole_ev)))
    assert c4_sole_ev not in loaded_c4
    assert loaded_c4[c5_ev].platforms == frozenset({"tg_group"}) and loaded_c4[c5_ev].tg_broadcast_only is True

    # Hydrated card has sources stripped of item_id; Probe must still use DB item_id and reject c5_ev.
    c5_card = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (c5_ev,))[0],
        db.event_items([c5_ev])[c5_ev],
    )
    assert select_probe_candidates(settings, db, notes, [c5_card]) == []

    # R4 C6: chat_channels-only snapshot gating (blocked MP rejected; 3 live QQ accepted).
    c6_blocked = {
        "memory_id": "c6-blk", "score": 0.70, "source": "tg_group",
        "chat_channels": [{"source": "tg_group", "channel_id": "c6-tg"}, {"source": "wechat_mp", "channel_id": "c5-mp"}],
        "source_summary": {"platform_count": 2},
    }
    c6_qq3 = {
        "memory_id": "c6-qq3", "score": 0.70, "source": "qq_group",
        "chat_channels": [{"source": "qq_group", "channel_id": f"q-{i}"} for i in range(3)],
    }
    assert [e["memory_id"] for e in select_probe_candidates(settings, db, notes, [c6_blocked, c6_qq3])] == ["c6-qq3"]

    # R4 C2: Blocked raw TG source + live Coolapk perspective remains eligible in consolidation,
    # whereas blocked-perspective-only event is excluded.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    c2_tg = _ingest_raw(db, "tg_group", "c2-blk-tg", "1", moment, "星辰浏览器 9.0 正式发布", extra={"tg_kind": "channel"})
    c2_live_cool = _ingest_raw(db, "coolapk", "c2-live-cool", "2", moment, "星辰浏览器 9.0 正式发布，酷安补充性能评测。")
    c2_ev1 = db.add_event("星辰浏览器 9.0 正式发布", "支持全新渲染引擎。", 0.72, [c2_tg], meta={
        "consolidation": {"perspectives": [
            {"source": "coolapk", "channel_id": "c2-persp-cool", "channel_name": "酷安独立视角"},
        ]},
    })
    c2_ev2 = db.add_event("星辰浏览器 9.0 正式发布", "支持全新渲染引擎，酷安补充性能评测。", 0.71, [c2_live_cool])
    c2_blk_only = db.add_event("星辰浏览器 9.0 正式发布", "支持全新渲染引擎。", 0.90, [], meta={
        "consolidation": {"perspectives": [
            {"source": "tg_group", "channel_id": "c2-blk-tg", "channel_name": "黑名单视角"},
        ]},
    })
    db.blacklist_channel("tg_group", "c2-blk-tg", "黑名单视角")
    c2_an = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)
    assert consolidate_events(settings, db, c2_an, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    assert db.rows("SELECT status, score FROM events WHERE memory_id=?", (c2_blk_only,))[0]["status"] == "active"
    assert db.rows("SELECT status FROM events WHERE memory_id IN (?,?)", (c2_ev1, c2_ev2))[0]["status"] in ("active", "merged")
    # Confirm c2_ev1 (eligible Coolapk perspective) merged with c2_ev2, not absorbed into c2_blk_only (0.90).
    merged_rows = db.rows("SELECT memory_id FROM events WHERE memory_id IN (?,?) AND status='merged'", (c2_ev1, c2_ev2))
    assert len(merged_rows) == 1


def test_round5_dedup_guards_comparators_metrics_dates_opposites_root_hash_forwards_and_26_desks(settings, db):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    # R5 Dedup #1: Comparator notices with long shared boilerplate (cosine 1.0) stay separate.
    tail = "请值班人员严格按照数据中心机房日常巡检操作手册规范流程进行双人核验登记并及时书面复核确认。"
    cmp_a = _ingest_raw(db, "tg_group", "r5-cmp-a", "1", moment,
                        f"设备运行环境巡检规范通知：核心机房温度 ≥ 30℃ 时自动触发告警。{tail}", extra={"tg_kind": "channel"})
    cmp_b = _ingest_raw(db, "tg_group", "r5-cmp-b", "2", moment,
                        f"设备运行环境巡检规范通知：核心机房温度 ≤ 30℃ 时自动触发告警。{tail}", extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([cmp_a, cmp_b])
    assert len(kept) == 2 and folded == {}

    # R5 Dedup #2: `95000` vs `96000` with extra `成交量增长 8%` appended stay separate.
    btc_a = _ingest_raw(db, "tg_group", "r5-btc-a", "1", moment,
                        "今日加密货币市场比特币现货成交重点监测报价达到 95000 美元整数关口，买盘持续涌入。", extra={"tg_kind": "channel"})
    btc_b = _ingest_raw(db, "tg_group", "r5-btc-b", "2", moment,
                        "15:00 更新：今日加密货币市场比特币现货成交重点监测报价达到 96000 美元整数关口，买盘持续涌入，成交量增长 8%。",
                        extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([btc_a, btc_b])
    assert len(kept) == 2 and folded == {}

    # R5 Dedup #3: Calendar date change (`2026-12-04` vs `2026-12-05`) with `Update:` prefix stays separate.
    date_a = _ingest_raw(db, "tg_group", "r5-dt-a", "1", moment,
                         "Metropolitan rail operator announced the airport line will resume its regular service on 2026-12-04 morning.",
                         extra={"tg_kind": "channel"})
    date_b = _ingest_raw(db, "tg_group", "r5-dt-b", "2", moment,
                         "Update: Metropolitan rail operator announced the airport line will resume its regular service on 2026-12-05 morning.",
                         extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([date_a, date_b])
    assert len(kept) == 2 and folded == {}

    # R5 Dedup #4: Typographic apostrophe (`isn’t`) and Chinese directional flip (`上涨 3.2%` vs `下跌 3.2%`) stay separate.
    typo_a = _ingest_raw(db, "tg_group", "r5-en-a", "1", moment,
                         "The transit authority confirms that the airport express is operating on its regular timetable this weekend.",
                         extra={"tg_kind": "channel"})
    typo_b = _ingest_raw(db, "tg_group", "r5-en-b", "2", moment,
                         "The transit authority confirms that the airport express isn’t operating on its regular timetable this weekend.",
                         extra={"tg_kind": "channel"})
    mkt_up = _ingest_raw(db, "tg_group", "r5-mkt-a", "3", moment,
                         "今日收盘沪深主板核心板块指数监测快报：半导体设备板块当日累计上涨 3.2% 领跑两市。", extra={"tg_kind": "channel"})
    mkt_dn = _ingest_raw(db, "tg_group", "r5-mkt-b", "4", moment,
                         "今日收盘沪深主板核心板块指数监测快报：半导体设备板块当日累计下跌 3.2% 领跑两市。", extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([typo_a, typo_b, mkt_up, mkt_dn])
    assert len(kept) == 4 and folded == {}

    # R5 Dedup #5 & #6: Root SPA fragments (`/#/android` vs `/#/ios`) and `转发自 业委会：...批准/否决` stay separate.
    spa_a = _ingest_raw(db, "tg_group", "r5-spa-a", "1", moment,
                        "Orion 客户端最新版本安装包下载分发页面已正式上线 https://release.example/#/android", extra={"tg_kind": "channel"})
    spa_b = _ingest_raw(db, "tg_group", "r5-spa-b", "2", moment,
                        "Orion 客户端最新版本安装包下载分发页面已正式上线 https://release.example/#/ios", extra={"tg_kind": "channel"})
    fwd_a = _ingest_raw(db, "tg_group", "r5-fwd-a", "3", moment,
                        "业主大会就本年度小区公共维修基金预算方案表决结果正式公布。\n转发自 业委会：维护费已经批准", extra={"tg_kind": "channel"})
    fwd_b = _ingest_raw(db, "tg_group", "r5-fwd-b", "4", moment,
                        "业主大会就本年度小区公共维修基金预算方案表决结果正式公布。\n转发自 业委会：维护费已被否决", extra={"tg_kind": "channel"})
    kept, folded = dedup_tg_broadcast_rows([spa_a, spa_b, fwd_a, fwd_b])
    assert len(kept) == 4 and folded == {}

    # R5 Dedup #7: 26 syndicated wire bulletins with variable-length prefixes & unique 4-letter footers fold into 1 rep.
    desks = [
        ("京沪专电", "A1B2"), ("华南快讯", "C3D4"), ("长三角资讯", "E5F6"), ("成渝日报", "G7H8"),
        ("东北都市报观察", "J9K0"), ("西北交通在线", "L1M2"), ("海口航运广播电台", "N3P4"), ("青藏高原", "Q5R6"),
        ("粤港澳大湾区前沿", "S7T8"), ("雄安建设", "U9V0"), ("华中枢纽快报组", "W1X2"), ("山东半岛", "Y3Z4"),
        ("福建沿海航运网", "B2C3"), ("新疆丝路", "D4E5"), ("内蒙古草原快讯", "F6G7"), ("吉林长春", "H8J9"),
        ("黑龙江哈尔滨新闻网", "K0L1"), ("陕西西安", "M2N3"), ("湖北武汉", "P4Q5"), ("湖南长沙都市报", "R6S7"),
        ("江西南昌", "T8U9"), ("安徽合肥交通广播", "V0W1"), ("江苏南京", "X2Y3"), ("浙江杭州湾区在线", "Z4A5"),
        ("河北石家庄", "C5D6"), ("广西北部湾资讯台", "E7F8"),
    ]
    shared_body = (
        "国家铁路运输调度中心今天上午正式通报全国主要干线铁路秋季施工全面竣工并恢复高密度安全运行秩序，"
        "同时明确沿线重点客运站将同步启用新一代自动检票闸机系统与智能候车引导大屏服务旅客出行。"
    )
    rows_26 = [
        _ingest_raw(db, "tg_group", f"desk-{i}", str(i), moment, f"【{prefix}】{shared_body} [{code}]",
                    extra={"tg_kind": "channel"})
        for i, (prefix, code) in enumerate(desks)
    ]
    kept_26, folded_26 = dedup_tg_broadcast_rows(rows_26)
    assert len(kept_26) == 1 and sum(len(v) for v in folded_26.values()) == 25


def test_round5_digest_p1_refresh_caps_bonuses_reanalysis_topics_and_probe(settings, db, monkeypatch):
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    notes = MarkdownStore(settings.memory, db)

    # R5 Digest P1: _refresh_report_analysis (when TOPIC_LINK_ENABLED=true) must NOT restore blacklisted perspectives.
    tg_live = _ingest_raw(db, "tg_group", "r5-live-tg", "1", moment, "天翼量子通信试验网络上线。", extra={"tg_kind": "channel"})
    tg_blk = _ingest_raw(db, "tg_group", "r5-blk-tg", "2", moment, "被屏蔽 TG 频道附带视角。", extra={"tg_kind": "channel"})
    p1_ev = db.add_event("天翼量子通信试验网络上线", "天翼量子通信试验网络在多地启动。", 0.85, [tg_live, tg_blk], meta={
        "consolidation": {"base_score": 0.85, "corroboration_bonus": 0.03, "perspectives": [
            {"source": "tg_group", "channel_id": "r5-live-tg", "channel_name": "直播TG", "item_ids": [tg_live["memory_id"]]},
            {"source": "coolapk", "channel_id": "r5-cool", "channel_name": "酷安视角", "item_ids": []},
            {"source": "tg_group", "channel_id": "r5-blk-tg", "channel_name": "屏蔽TG视角", "item_ids": [tg_blk["memory_id"]]},
        ]},
    })
    db.blacklist_channel("tg_group", "r5-blk-tg", "屏蔽TG视角")
    digest._digest(
        _config(settings, TOPIC_LINK_ENABLED="true", ACTIVE_SEARCH_ENABLED="false", CONSOLIDATE_ENABLED="false"),
        db, moment, "am",
    )
    [rep_row] = db.rows("SELECT content FROM reports")
    [rep_ev] = json.loads(rep_row["content"])["events"]
    assert {p["channel_id"] for p in rep_ev["meta"]["consolidation"]["perspectives"]} == {"r5-live-tg", "r5-cool"}
    md_text = (settings.data / "reports" / f"{moment.date()}_am.md").read_text(encoding="utf-8")
    assert "跨平台整合：TG（1 个频道）、酷安（1 个频道）" in md_text

    # R5 Digest #2: Blocked sole raw source + remaining normal-TG perspective routes through `source="tg_group"` & respects caps.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    db.execute("DELETE FROM channel_blacklist")
    sole_mp = _ingest_raw(db, "wechat_mp", "r5-sole-mp", "1", moment, "已屏蔽公众号原文")
    db.add_event("仅剩 TG 视角", "核心摘要。", 0.82, [sole_mp], meta={
        "consolidation": {"perspectives": [
            {"source": "tg_group", "channel_id": "r5-persp-tg", "channel_name": "TG正常视角"},
        ]},
    })
    db.blacklist_channel("wechat_mp", "r5-sole-mp")
    res_d2 = digest._digest(
        _config(settings, TG_BROADCAST_REPORT_MAX_EVENTS="0", TOPIC_LINK_ENABLED="false",
                ACTIVE_SEARCH_ENABLED="false", CONSOLIDATE_ENABLED="false"),
        db, moment, "am",
    )
    assert res_d2["events"] == 0

    # R5 Digest #3: 12 Coolapk events lowered from 0.82 -> 0.79 (blocked TG) must NOT crowd out 0.81 Coolapk!
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    db.execute("DELETE FROM channel_blacklist")
    blk_tg_3 = _ingest_raw(db, "tg_group", "r5-d3-tg", "tg0", moment, "TG 协同报道", extra={"tg_kind": "channel"})
    for idx in range(12):
        ck = _ingest_raw(db, "coolapk", f"r5-ck-{idx}", str(idx), moment, f"酷安条目 {idx}")
        eid = db.add_event(f"酷安高分伪装 {idx}", "摘要", 0.79, [ck, blk_tg_3],
                           meta={"consolidation": {"base_score": 0.79, "corroboration_bonus": 0.03}})
        db.execute("UPDATE events SET score=0.82 WHERE memory_id=?", (eid,))
    ck_winner_item = _ingest_raw(db, "coolapk", "r5-ck-win", "win", moment, "独立酷安真高分")
    ck_winner_id = db.add_event("独立酷安 0.81", "摘要", 0.81, [ck_winner_item])
    db.blacklist_channel("tg_group", "r5-d3-tg")
    digest._digest(
        _config(settings, DIGEST_MAX_EVENTS="12", TOPIC_LINK_ENABLED="false",
                ACTIVE_SEARCH_ENABLED="false", CONSOLIDATE_ENABLED="false"),
        db, moment, "am",
    )
    [rep_row3] = db.rows("SELECT content FROM reports")
    rep3_ids = [e["memory_id"] for e in json.loads(rep_row3["content"])["events"]]
    assert rep3_ids[0] == ck_winner_id and len(rep3_ids) == 12

    # R5 Digest #4: Newly reduced TG + QQ event receives corroboration bonus (0.68 -> 0.71, +0.03) immediately on creation!
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM job_state")
    red_tg = _ingest_raw(db, "tg_group", "red-tg", "1", moment, "TG 原发报道内容很长足够通过筛选", extra={"tg_kind": "channel"})
    red_qq = _ingest_raw(db, "qq_group", "red-qq", "2", moment, "[10:01 A]: QQ群实测补充信息")
    monkeypatch.setenv("MAGPIE_API_KEY", "test-key")
    monkeypatch.setattr(digest, "map_chat_batches", lambda _an, _b, _r: MapResult(
        [ChatTopic("tg_group", "red-tg", "red-tg", Analysis("新品发布", "跨生态报道。", 0.68, ["事实一"], []), (red_tg["memory_id"],)),
         ChatTopic("qq_group", "red-qq", "red-qq", Analysis("新品实测", "QQ 补充实测。", 0.66, ["实测一"], []), (red_qq["memory_id"],))],
        {red_tg["memory_id"], red_qq["memory_id"]},
        {("tg_group", "red-tg"), ("qq_group", "red-qq")},
    ))
    from app.pipeline.chat_distill import ChatEvent
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *a, **kw: ([
        ChatEvent(
            Analysis("新品跨生态实测", "综合报道与实测。", 0.68, ["事实一", "实测一"], []),
            (red_tg["memory_id"], red_qq["memory_id"]),
            ({"source": "qq_group", "channel_id": "red-qq", "channel_name": "red-qq",
              "summary": "QQ 补充实测。", "score": 0.66, "item_ids": [red_qq["memory_id"]]},
             {"source": "tg_group", "channel_id": "red-tg", "channel_name": "red-tg",
              "summary": "跨生态报道。", "score": 0.68, "item_ids": [red_tg["memory_id"]]}),
        ),
    ], "已扫描"))
    digest._digest(
        _config(settings, MAGPIE_API_KEY="test-key", CHAT_DISTILL_ENABLED="true", TG_DISTILL_ENABLED="true",
                CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false"),
        db, moment, "am",
    )
    [rep_row4] = db.rows("SELECT content FROM reports")
    [ev4] = json.loads(rep_row4["content"])["events"]
    assert ev4["score"] == pytest.approx(0.71) and ev4["source_summary"]["corroboration_bonus"] == pytest.approx(0.03)

    # R5 Digest #5: Pre-upgrade 4-channel TG-only event (base=0.51, bonus=0.06, score=0.57, no blocked) drops back to 0.51!
    db.set_channel_tier("tg_group", "unrelated-hi", "high")
    tg4 = [_ingest_raw(db, "tg_group", f"pre-{i}", f"p-{i}", moment, f"四频道旧政策消息 {i}", extra={"tg_kind": "channel"})
           for i in range(4)]
    ev_pre = db.add_event("旧政策 TG 四频道", "摘要", 0.51, tg4, meta={"consolidation": {"base_score": 0.51, "corroboration_bonus": 0.06}})
    db.execute("UPDATE events SET score=0.57 WHERE memory_id=?", (ev_pre,))
    from app.db import blocked_channel_matcher
    hyd_pre = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_pre,))[0],
        db.event_items([ev_pre])[ev_pre],
        channel_tiers=db.channel_tier_map(),
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert hyd_pre["score"] == pytest.approx(0.51) and hyd_pre["source_summary"]["corroboration_bonus"] == 0.0
    assert digest._select_report_events([hyd_pre], settings, db, db.channel_tier_map()) == []

    # R5 Cons #1 & #2: Blocked original + 2 `deduped` copies + Coolapk: verifier strips deduped sources,
    # and post-merge `--reanalyze-recent` retains 1 live TG representative alongside Coolapk!
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM channel_blacklist")
    o_tg = _ingest_raw(db, "tg_group", "o-tg", "1", moment, "飞星芯片 7.0 架构白皮书今日正式对外公开下载并提供完整参考手册。", channel_name="源TG", extra={"tg_kind": "channel"})
    f_tg1 = _ingest_raw(db, "tg_group", "f-tg1", "2", moment, "飞星芯片 7.0 架构白皮书今日正式对外公开下载并提供完整参考手册。", channel_name="转发TG1", extra={"tg_kind": "channel"})
    f_tg2 = _ingest_raw(db, "tg_group", "f-tg2", "3", moment, "飞星芯片 7.0 架构白皮书今日正式对外公开下载并提供完整参考手册。", channel_name="转发TG2", extra={"tg_kind": "channel"})
    ev_m1 = db.add_event("飞星芯片 7.0 白皮书", "白皮书公开。", 0.72, [o_tg, f_tg1, f_tg2])
    db.mark_reviewed([f_tg1["memory_id"], f_tg2["memory_id"]], "deduped")
    cool_m = _ingest_raw(db, "coolapk", "c-m", "4", moment, "酷安补充飞星芯片 7.0 规格解析。")
    db.add_event("飞星芯片 7.0 架构白皮书公开", "酷安解析飞星芯片 7.0 白皮书规格。", 0.75, [cool_m])
    db.blacklist_channel("tg_group", "o-tg", "源TG")

    seen_verifier_sources = []

    def fake_verify(body):
        payload = json.loads(body["messages"][1]["content"])
        for ev in payload["events"]:
            seen_verifier_sources.extend(src["channel_id"] for src in ev["sources"])
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "groups": [{"event_ids": ["E1", "E2"], "title": "飞星芯片 7.0 白皮书与规格",
                        "summary": "飞星芯片 7.0 白皮书公开，酷安补充规格解析。", "key_points": ["白皮书公开"], "entities": ["飞星芯片"],
                        "verification": {"consensus": ["白皮书公开"], "single_source": [], "conflicts": []},
                        "comparison": {"stances": [], "platform_diffs": []}}],
        }, ensure_ascii=False)}}

    cfg_con = _config(settings, MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    an_con = Analyzer(cfg_con, Mock(retrieve=Mock(return_value=[])), fake_verify)
    assert consolidate_events(cfg_con, db, an_con, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 1
    assert "f-tg1" not in seen_verifier_sources and "f-tg2" not in seen_verifier_sources
    # Reanalyze after consolidation deleted o-tg link: 1 live TG copy must still recover alongside cool_m!
    re_after = list(digest._recent_analysis_groups(db, [cool_m]))
    assert len(re_after) == 1
    ev_sources_set = {item["channel_id"] for item in re_after[0][0]}
    assert "c-m" in ev_sources_set and len(ev_sources_set - {"c-m"}) == 1

    # R5 Cons #3, #4, #5:
    # - Anonymous empty-source perspective must NOT keep blocked event eligible in consolidation.
    # - Legacy `events.sources=[]` + blocked linked MP item + old-name perspective referencing item_id excluded in Topics & Probe.
    # - Blocked highlighted item does NOT exempt TG cluster from Dreaming 4-cap or pass Probe via stale `highlighted=True` card.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    anon_blk = _ingest_raw(db, "tg_group", "anon-blk", "1", moment, "海王星协议 8.0 发布", extra={"tg_kind": "channel"})
    anon_cool = _ingest_raw(db, "coolapk", "anon-cool", "2", moment, "海王星协议 8.0 正式发布，酷安跟进。")
    ev_anon = db.add_event("海王星协议 8.0 发布", "摘要", 0.90, [anon_blk],
                           meta={"consolidation": {"perspectives": [{"source": "", "channel_id": "", "item_ids": []}]}})
    ev_live_cool = db.add_event("海王星协议 8.0 发布", "酷安跟进海王星协议 8.0。", 0.62, [anon_cool])
    db.blacklist_channel("tg_group", "anon-blk")
    c3_an = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)
    assert consolidate_events(settings, db, c3_an, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 0

    mp_blk2 = _ingest_raw(db, "wechat_mp", "mp-legacy-blk", "1", moment, "黑名单公众号", highlighted=True)
    tg_live2 = _ingest_raw(db, "tg_group", "tg-live-2", "2", moment, "普通 TG 报道", extra={"tg_kind": "channel"})
    ev_legacy_src = db.add_event("遗留空 sources 视角测试", "核心结论。", 0.76, [tg_live2, mp_blk2], meta={
        "consolidation": {"perspectives": [
            {"source": "wechat_mp", "channel_id": "", "channel_name": "改名前公众号", "item_ids": [mp_blk2["memory_id"]]},
        ]},
    })
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (ev_legacy_src,))
    db.blacklist_channel("wechat_mp", "mp-legacy-blk", "新名字")

    from app.memory.topics import _load_events, _positive_events
    loaded_c4 = _load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (ev_legacy_src,)))
    assert loaded_c4[ev_legacy_src].platforms == frozenset({"tg_group"}) and loaded_c4[ev_legacy_src].tg_broadcast_only is True
    assert ev_legacy_src not in _positive_events(db, loaded_c4)
    # Probe rejects both fresh and stale `highlighted=True` snapshots because DB has linked items for ev_legacy_src!
    assert select_probe_candidates(settings, db, notes, [{"memory_id": ev_legacy_src, "score": 0.76, "highlighted": True}]) == []


def test_round6_consolidation_pruning_legacy_renames_probe_sql_and_snapshot_metadata(settings, db):
    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)

    # 1. R6 #1: hydrate_report_event & _refresh_report_analysis prune verification & comparison blocks
    tg_bad = _ingest_raw(db, "tg_group", "r6-bad-tg", "1", moment, "黑名单TG报道", extra={"tg_kind": "channel"})
    mp_good = _ingest_raw(db, "wechat_mp", "r6-good-mp", "2", moment, "公众号原始报道")
    cool_good = _ingest_raw(db, "coolapk", "r6-good-cool", "3", moment, "酷安原始报道")
    # Rename channel_name via blacklist after consolidation
    db.execute(
        "UPDATE raw_items SET channel_name='新黑TG名' WHERE memory_id=?",
        (tg_bad["memory_id"],),
    )
    tg_bad_row = {**tg_bad, "channel_name": "新黑TG名"}
    consolidation_meta = {
        "consolidation": {
            "base_score": 0.72,
            "perspectives": [
                {"event_id": "e1", "source": "tg_group", "channel_id": "r6-bad-tg", "channel_name": "黑TG", "item_ids": [tg_bad["memory_id"]]},
                {"event_id": "e1", "source": "wechat_mp", "channel_id": "r6-good-mp", "channel_name": "好公众号", "item_ids": [mp_good["memory_id"]]},
            ],
            "verification": {
                "consensus": ["双方一致结论"],
                "single_source": [
                    {"claim": "黑TG独家传闻", "source": "黑TG"},
                    {"claim": "公众号独家细节", "source": "好公众号"},
                ],
                "conflicts": [
                    {
                        "point": "时间线分歧",
                        "positions": [
                            {"source": "黑TG", "stance": "周一"},
                            {"source": "好公众号", "stance": "周二"},
                        ],
                    }
                ],
            },
            "comparison": {
                "stances": [
                    {"label": "质疑派", "summary": "黑TG质疑", "sources": ["黑TG"]},
                    {"label": "观察派", "summary": "双方观望", "sources": ["黑TG", "好公众号"]},
                ],
                "platform_diffs": [
                    {"platform": "Telegram", "focus": "快讯", "tone": "激进"},
                    {"platform": "微信公众号", "focus": "背景", "tone": "克制"},
                ],
            },
        }
    }
    ev_prune = db.add_event("跨源修剪测试", "摘要", 0.78, [tg_bad_row, mp_good], meta=consolidation_meta)
    db.blacklist_channel("tg_group", "r6-bad-tg", "新黑TG名")
    blocked_fn = blocked_channel_matcher(db.list_blacklisted_channels())
    event_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_prune,))[0]
    card = digest.hydrate_report_event(
        event_row,
        db.event_items([ev_prune], full=False)[ev_prune],
        blocked_channels=blocked_fn,
    )
    verif = card["meta"]["consolidation"]["verification"]
    comp = card["meta"]["consolidation"]["comparison"]
    assert verif["consensus"] == []
    assert verif["single_source"] == [{"claim": "公众号独家细节", "source": "好公众号"}]
    assert verif["conflicts"] == []
    assert comp["stances"] == [{"label": "观察派", "summary": "双方观望", "sources": ["好公众号"]}]
    assert comp["platform_diffs"] == []

    refreshed = [{"memory_id": ev_prune}]
    digest._refresh_report_analysis(db, refreshed, blocked_fn)
    ref_verif = refreshed[0]["meta"]["consolidation"]["verification"]
    ref_comp = refreshed[0]["meta"]["consolidation"]["comparison"]
    assert ref_verif["consensus"] == [] and ref_verif["conflicts"] == []
    assert ref_verif["single_source"] == [{"claim": "公众号独家细节", "source": "好公众号"}]
    assert ref_comp["stances"] == [{"label": "观察派", "summary": "双方观望", "sources": ["好公众号"]}]
    assert ref_comp["platform_diffs"] == []

    # 2. R6 #8: hydrate_report_event preserves snapshot metadata when sources/items/perspectives are empty
    snap_card = digest.hydrate_report_event(
        {
            "memory_id": "snap-1",
            "title": "纯快照事件",
            "summary": "正文",
            "score": 0.72,
            "source": "wechat_mp",
            "channel_id": "latepost",
            "channel_name": "晚点",
            "author": "晚点编辑部",
            "timestamp": "2026-12-02T10:00:00+00:00",
            "sources": "[]",
        },
        [],
        blocked_channels=blocked_fn,
    )
    assert snap_card["source"] == "wechat_mp"
    assert snap_card["channel_id"] == "latepost"
    assert snap_card["channel_name"] == "晚点"
    assert snap_card["author"] == "晚点编辑部"
    assert snap_card["timestamp"] == "2026-12-02T10:00:00+00:00"

    # 3. R6 #5: renamed-channel legacy snapshot (no channel_id, old channel_name, matching URL) excluded in Digest, Topics, Probe
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    ren_bad = _ingest_raw(
        db, "tg_group", "ren-ch-1", "10", moment,
        "重命名频道黑名单内容", url="https://t.me/ren_ch_1/10", extra={"tg_kind": "channel"},
    )
    db.execute("UPDATE raw_items SET channel_name='改名后频道' WHERE memory_id=?", (ren_bad["memory_id"],))
    ren_active = _ingest_raw(
        db, "tg_group", "ren-ch-ok", "11", moment - timedelta(hours=1),
        "正常频道共享外链", url="https://shared.example/news", extra={"tg_kind": "channel"},
    )
    ev_ren_only = db.add_event("仅含改名前快照", "摘要", 0.85, [ren_bad], meta={
        "consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "", "channel_name": "旧名字频道"}]},
    })
    # Replace events.sources with legacy pre-rename snapshot missing item_id and channel_id
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_name": "旧名字频道", "url": "https://t.me/ren_ch_1/10", "timestamp": ren_bad["timestamp"]}], ensure_ascii=False), ev_ren_only),
    )
    db.blacklist_channel("tg_group", "ren-ch-1", "改名后频道")
    blocked_ren = blocked_channel_matcher(db.list_blacklisted_channels())
    ren_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_ren_only,))[0]
    ren_card = digest.hydrate_report_event(ren_row, db.event_items([ev_ren_only], full=False)[ev_ren_only], blocked_channels=blocked_ren)
    assert ren_card["sources"] == [] and digest.extract_consolidation_blocks(ren_card["meta"])["perspectives"] == []
    from app.memory.topics import _load_events
    assert ev_ren_only not in _load_events(db, [ren_row])
    assert select_probe_candidates(settings, db, notes, [{"memory_id": ev_ren_only, "score": 0.85}]) == []

    # Active legacy snapshot sharing only timestamp+url difference must remain unblocked
    ev_shared_ok = db.add_event("正常旧快照", "摘要", 0.82, [ren_active])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_name": "正常旧名", "url": "https://shared.example/news", "timestamp": ren_active["timestamp"]}], ensure_ascii=False), ev_shared_ok),
    )
    ok_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_shared_ok,))[0]
    assert digest.hydrate_report_event(ok_row, db.event_items([ev_shared_ok], full=False)[ev_shared_ok], blocked_channels=blocked_ren)["sources"]

    # 4. R6 #6 & #7: Probe recomputes base_score corroboration in _meets_gate and blocks high-tier stale snapshot when all DB items are blocked
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    hi_blk = _ingest_raw(db, "tg_group", "hi-blk", "20", moment, "高权黑名单TG", extra={"tg_kind": "channel"})
    db.set_channel_tier("tg_group", "hi-blk", "high", "高权黑名单")
    ev_hi_blk = db.add_event("全黑高权快照回退测试", "摘要", 0.78, [hi_blk])
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (ev_hi_blk,))
    db.blacklist_channel("tg_group", "hi-blk", "高权黑名单")
    # Fake stale snapshot claims channel_tier='high' while only DB item is blacklisted
    assert select_probe_candidates(settings, db, notes, [{"memory_id": ev_hi_blk, "score": 0.78, "channel_tier": "high"}]) == []

    mp_p1 = _ingest_raw(db, "wechat_mp", "probe-mp-1", "21", moment, "公众号视角一：量子计算新架构细节")
    cool_p1 = _ingest_raw(db, "coolapk", "probe-cool-1", "22", moment, "酷安视角二：量子计算新架构细节")
    ev_boosted = db.add_event(
        "低基础分跨源提权探针",
        "量子计算新架构公布",
        0.67,
        [mp_p1],
        meta={
            "consolidation": {
                "base_score": 0.67,
                "perspectives": [
                    {"source": "wechat_mp", "channel_id": "probe-mp-1", "item_ids": [mp_p1["memory_id"]]},
                    {"source": "coolapk", "channel_id": "probe-cool-1", "item_ids": [cool_p1["memory_id"]]},
                ],
            }
        },
    )
    ev_dropped = db.add_event(
        "黑名单撤回跨源加分",
        "被黑名单撤回加分",
        0.70,
        [mp_p1, hi_blk],
        meta={
            "consolidation": {
                "base_score": 0.67,
                "perspectives": [
                    {"source": "wechat_mp", "channel_id": "probe-mp-1", "item_ids": [mp_p1["memory_id"]]},
                    {"source": "tg_group", "channel_id": "hi-blk", "item_ids": [hi_blk["memory_id"]]},
                ],
            }
        },
    )
    selected_before_probe = select_probe_candidates(settings, db, notes, [
        {"memory_id": ev_boosted, "score": 0.67},
        {"memory_id": ev_dropped, "score": 0.70},
    ])
    assert [ev["memory_id"] for ev in selected_before_probe] == [ev_boosted]
    with patch("app.search.probe.WebSearchRouter") as mock_router:
        mock_router.return_value.search.return_value = []
        boosted_res = probe_event(settings, db, notes, Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None), ev_boosted, trigger="auto")
        dropped_res = probe_event(settings, db, notes, Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None), ev_dropped, trigger="auto")
    assert boosted_res is not None
    assert dropped_res is not None
    # Verify ev_boosted passes _meets_gate while ev_dropped fails _meets_gate directly
    from app.search.probe import _blocked_matcher, _event_item_state, _linked_items, _meets_gate
    with db.connect() as conn:
        ids = json.dumps([ev_boosted, ev_dropped])
        linked_p = _linked_items(conn, ids)
        blocked_p = _blocked_matcher(conn)
        blk_map_p, db_items_p = _event_item_state(conn, ids, blocked_p)
        b_row = dict(conn.execute("SELECT * FROM events WHERE memory_id=?", (ev_boosted,)).fetchone())
        d_row = dict(conn.execute("SELECT * FROM events WHERE memory_id=?", (ev_dropped,)).fetchone())
    assert _meets_gate(
        b_row, json.loads(b_row["meta_json"]), linked_p.get(ev_boosted, []),
        pinned=False, blocked=blocked_p, extra_blocked_items=blk_map_p.get(ev_boosted, ()), has_db_items=ev_boosted in db_items_p,
    ) is True
    assert _meets_gate(
        d_row, json.loads(d_row["meta_json"]), linked_p.get(ev_dropped, []),
        pinned=False, blocked=blocked_p, extra_blocked_items=blk_map_p.get(ev_dropped, ()), has_db_items=ev_dropped in db_items_p,
    ) is False

    # 5. R6 #3 & #4: _recent_analysis_groups recovers unblocked deduped copy per cluster & prefers high-tier
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM reviewed_items")
    cool_r3 = _ingest_raw(db, "coolapk", "cool-r3", "30", moment, "主分析非TG记录")
    tg_a1 = _ingest_raw(db, "tg_group", "tg-a1", "31", moment, "StoryA：" + "阿尔法芯片今日流片。" * 10, extra={"tg_kind": "channel"})
    tg_a2 = _ingest_raw(db, "tg_group", "tg-a2", "32", moment + timedelta(minutes=1), "StoryA：" + "阿尔法芯片今日流片。" * 10, extra={"tg_kind": "channel"})
    tg_b_blk = _ingest_raw(db, "tg_group", "tg-b-blk", "33", moment, "StoryB：" + "贝塔卫星发射成功。" * 10, extra={"tg_kind": "channel"})
    tg_b_norm = _ingest_raw(db, "tg_group", "tg-b-norm", "34", moment + timedelta(minutes=1), "StoryB：" + "贝塔卫星发射成功。" * 10, extra={"tg_kind": "channel"})
    tg_b_hi = _ingest_raw(db, "tg_group", "tg-b-hi", "35", moment + timedelta(minutes=2), "StoryB：" + "贝塔卫星发射成功。" * 10, extra={"tg_kind": "channel"})
    db.set_channel_tier("tg_group", "tg-b-hi", "high", "高权TG")
    db.mark_reviewed([tg_a2["memory_id"], tg_b_norm["memory_id"], tg_b_hi["memory_id"]], disposition="deduped")
    db.add_event("多故事TG恢复测试", "摘要", 0.72, [cool_r3, tg_a1, tg_a2, tg_b_blk, tg_b_norm, tg_b_hi])
    db.blacklist_channel("tg_group", "tg-b-blk")
    recovered_groups = list(digest._recent_analysis_groups(db, [cool_r3]))
    assert len(recovered_groups) == 1
    ev_cids = {item["channel_id"] for item in recovered_groups[0][0]}
    assert "tg-a1" in ev_cids and "tg-a2" not in ev_cids
    assert "tg-b-hi" in ev_cids and "tg-b-norm" not in ev_cids and "tg-b-blk" not in ev_cids

    # 6. R6 #2 & #9: digest SQL handles string elements in e.sources without JSON crash & doesn't truncate >60 before selection
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    mp_str_src = _ingest_raw(db, "wechat_mp", "mp-sql-1", "40", moment, "字符串数组来源测试")
    ev_str = db.add_event("字符串数组来源", "摘要", 0.72, [mp_str_src])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps(["wechat_mp"]), ev_str))
    # Top 60 wechat_mp candidates belong to legacy-blocked channel_name (channel_id='' in sources),
    # while the 61st event is an unblocked channel that would be dropped if SQL truncated at 60!
    for idx in range(60):
        item_blk = _ingest_raw(db, "wechat_mp", f"mp-blk-{idx}", f"b{idx}", moment - timedelta(minutes=idx), f"被拉黑公众号 {idx}")
        ev_b = db.add_event(f"被拉黑事件 {idx}", f"黑名单摘要 {idx}", round(0.95 - idx * 0.002, 4), [item_blk])
        db.blacklist_channel("wechat_mp", f"mp-blk-{idx}", f"mp-blk-{idx}")
    item_61 = _ingest_raw(db, "wechat_mp", "mp-survivor-61", "s61", moment - timedelta(hours=2), "第 61 条正常公众号关键发布")
    ev_61 = db.add_event("第 61 条正常公众号", "第 61 条核心摘要", 0.78, [item_61])
    with patch("app.jobs.digest.link_events_to_topics"), patch("app.jobs.digest.probe_digest_events"):
        digest_res = digest._digest(
            _config(settings, TOPIC_LINK_ENABLED="0", ACTIVE_SEARCH_ENABLED="0"),
            db, moment, "morning",
        )
    [rep_row] = db.rows("SELECT content FROM reports WHERE edition='morning'")
    rep_ids = {ev["memory_id"] for ev in json.loads(rep_row["content"])["events"]}
    assert ev_61 in rep_ids
    assert ev_str in rep_ids
    assert len(rep_ids) == 2


def test_round6_tg_dedup_heuristic_hardening():
    from app.pipeline.chat_distill import _canonical_tg_url

    base_ts = "2026-12-02T10:00:00+00:00"

    def tg_msg(mid: str, ch: str, text: str, url: str = "") -> dict:
        return {
            "memory_id": mid, "source": "tg_group", "channel_id": ch, "channel_name": ch,
            "content": text, "url": url, "timestamp": base_ts, "highlighted": 0,
            "extra": {"tg_kind": "channel"},
        }

    # Dedup #1: '转发自' followed by newline must NOT strip body text across newline
    kept_nl, folded_nl = dedup_tg_broadcast_rows([
        tg_msg("nl1", "c1", "转发自\n微软今日宣布开源新工具，完整说明支持本地部署和企业接入，欢迎体验。"),
        tg_msg("nl2", "c2", "转发自\n微软今日宣布开源完全不同的硬件芯片架构，性能提升显著，欢迎关注。"),
    ])
    assert len(kept_nl) == 2 and folded_nl == {}

    # Dedup #2: Entity/role swap must NOT fold (English & Chinese)
    kept_swap, folded_swap = dedup_tg_broadcast_rows([
        tg_msg("sw1", "c1", "Alice blocked Bob in Tokyo after Tuesday regulatory talks over cloud access."),
        tg_msg("sw2", "c2", "Bob blocked Alice in Tokyo after Tuesday regulatory talks over cloud access."),
    ])
    assert len(kept_swap) == 2 and folded_swap == {}
    kept_swap_zh, folded_swap_zh = dedup_tg_broadcast_rows([
        tg_msg("sz1", "c1", "甲公司正式起诉乙公司侵犯核心专利并索赔巨额损失引发行业热议"),
        tg_msg("sz2", "c2", "乙公司正式起诉甲公司侵犯核心专利并索赔巨额损失引发行业热议"),
    ])
    assert len(kept_swap_zh) == 2 and folded_swap_zh == {}

    # Dedup #3: Insert/delete numeric diff (10 -> 100) must NOT fold
    kept_num, folded_num = dedup_tg_broadcast_rows([
        tg_msg("n1", "c1", "官方发布公告：本月共计划交付 10 项重要安全补丁更新与客户端修复。"),
        tg_msg("n2", "c2", "官方发布公告：本月共计划交付 100 项重要安全补丁更新与客户端修复。"),
    ])
    assert len(kept_num) == 2 and folded_num == {}

    # Dedup #4: Equality/inequality operator flip (== 200 vs != 200) must NOT fold
    kept_op, folded_op = dedup_tg_broadcast_rows([
        tg_msg("op1", "c1", "接口兼容说明要求返回状态必须满足 code == 200 才触发回调通知机制。"),
        tg_msg("op2", "c2", "接口兼容说明要求返回状态必须满足 code != 200 才触发回调通知机制。"),
    ])
    assert len(kept_op) == 2 and folded_op == {}

    # Dedup #5 & #6: Fragment routes preserved; /live, /status/live, /updates filtered
    assert _canonical_tg_url("https://docs.example.com/index.html#/android") == ("https://docs.example.com/index.html#/android", True)
    assert _canonical_tg_url("https://example.com/status/live") == ("", False)
    assert _canonical_tg_url("https://example.com/updates") == ("", False)
    assert _canonical_tg_url("https://example.com/status/2026-outage") == ("https://example.com/status/2026-outage", True)


def test_round7_audit_regressions(settings, db):
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.memory.topics import _load_events
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import ResolvedGroup, _merge_group

    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    an_plain = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)

    # 1. P1 #1: Full-blocked TG event with legacy former-name snapshot must NOT merge or boost Coolapk survivor
    tg_full_blk = _ingest_raw(
        db, "tg_group", "r7-blk-tg", "1", moment,
        "天穹大模型 4.0 今日正式开源支持超长上下文窗口与多模态推理。",
        url="https://t.me/r7_blk_tg/1", extra={"tg_kind": "channel"},
    )
    db.execute("UPDATE raw_items SET channel_name='改名后TG频道' WHERE memory_id=?", (tg_full_blk["memory_id"],))
    ev_blk_snap = db.add_event(
        "天穹大模型 4.0 正式开源",
        "天穹大模型 4.0 今日正式开源支持超长上下文窗口与多模态推理。",
        0.88,
        [tg_full_blk],
    )
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_name": "改名前TG频道", "url": "https://t.me/r7_blk_tg/1", "timestamp": tg_full_blk["timestamp"]}], ensure_ascii=False), ev_blk_snap),
    )
    cool_r7 = _ingest_raw(
        db, "coolapk", "cool-r7", "2", moment,
        "天穹大模型 4.0 今日正式开源支持超长上下文窗口与多模态推理，酷安实测发布。",
    )
    ev_cool_r7 = db.add_event(
        "天穹大模型 4.0 正式开源",
        "天穹大模型 4.0 今日正式开源支持超长上下文窗口与多模态推理。",
        0.70,
        [cool_r7],
    )
    db.blacklist_channel("tg_group", "r7-blk-tg", "改名后TG频道")
    assert consolidate_events(settings, db, an_plain, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 0
    [cool_row_after] = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_cool_r7,))
    assert cool_row_after["score"] == pytest.approx(0.70)
    assert len(json.loads(cool_row_after["sources"])) == 1

    # Transaction-level defense: even if _merge_group runs with an absorbed snapshot matching a blocked raw item
    from app.pipeline.consolidate import EventCandidate
    cool_cand = EventCandidate(
        ev_cool_r7, "天穹大模型 4.0", "摘要", (), 0.70, 0.70,
        json.loads(cool_row_after["sources"]), [cool_r7], False, False, {}, moment.isoformat(),
    )
    ok_merge = _merge_group(
        db,
        ResolvedGroup([cool_cand], "天穹大模型 4.0 正式开源", "摘要", ()),
        cool_cand,
        [ev_blk_snap],
    )
    assert ok_merge is True
    [merged_cool] = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_cool_r7,))
    assert merged_cool["score"] == pytest.approx(0.70)
    assert [s.get("source") for s in json.loads(merged_cool["sources"])] == ["coolapk"]
    assert all(item["source"] == "coolapk" for item in db.event_items([ev_cool_r7])[ev_cool_r7])

    # 2. P1 #2: Raw item directly blocked under Old Desk ID/New Desk name still blocks name-only 'Old Desk' perspective
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    mp_old = _ingest_raw(db, "wechat_mp", "mp-old-id", "3", moment, "旧名称公众号分析", channel_name="Old Desk")
    tg_p12 = _ingest_raw(db, "tg_group", "tg-p12", "4", moment, "单独TG主事件", extra={"tg_kind": "channel"})
    ev_p12 = db.add_event(
        "改名透传perspective拦截",
        "核心事件",
        0.67,
        [tg_p12, mp_old],
        meta={
            "consolidation": {
                "base_score": 0.67,
                "perspectives": [
                    {"source": "wechat_mp", "channel_id": "", "channel_name": "Old Desk"},
                    {"source": "tg_group", "channel_id": "tg-p12", "channel_name": "tg-p12", "item_ids": [tg_p12["memory_id"]]},
                ],
            }
        },
    )
    db.blacklist_channel("wechat_mp", "mp-old-id", "New Desk")
    blk_p12 = blocked_channel_matcher(db.list_blacklisted_channels())
    [row_p12] = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_p12,))
    card_p12 = digest.hydrate_report_event(row_p12, db.event_items([ev_p12], full=False)[ev_p12], blocked_channels=blk_p12)
    assert card_p12["score"] == pytest.approx(0.67) and card_p12["source_summary"]["platform_count"] == 1
    assert [p["source"] for p in card_p12["meta"]["consolidation"]["perspectives"]] == ["tg_group"]
    loaded_p12 = _load_events(db, [row_p12])
    assert loaded_p12[ev_p12].platforms == frozenset({"tg_group"})
    assert select_probe_candidates(settings, db, notes, [{"memory_id": ev_p12, "score": 0.70}]) == []

    # 3. P2 #1: db.link_event_items does not persist corroboration bonus from renamed-blocked legacy snapshot
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    tg_lnk = _ingest_raw(db, "tg_group", "tg-lnk", "5", moment, "TG 主消息", extra={"tg_kind": "channel"})
    mp_lnk_blk = _ingest_raw(db, "wechat_mp", "mp-lnk-blk", "6", moment, "被拉黑公众号消息", channel_name="新号名", url="https://mp.weixin.qq.com/s/lnk-blk")
    ev_lnk = db.add_event("link_event_items 校验", "摘要", 0.67, [tg_lnk], meta={"consolidation": {"base_score": 0.67, "perspectives": []}})
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "tg_group", "channel_id": "tg-lnk", "channel_name": "tg-lnk", "item_id": tg_lnk["memory_id"]},
            {"source": "wechat_mp", "channel_name": "旧号名", "url": "https://mp.weixin.qq.com/s/lnk-blk", "timestamp": mp_lnk_blk["timestamp"]},
        ], ensure_ascii=False), ev_lnk),
    )
    db.blacklist_channel("wechat_mp", "mp-lnk-blk", "新号名")
    db.link_event_items(ev_lnk, [mp_lnk_blk["memory_id"]])
    [ev_lnk_row] = db.rows("SELECT score, meta_json FROM events WHERE memory_id=?", (ev_lnk,))
    assert ev_lnk_row["score"] == pytest.approx(0.67)
    assert json.loads(ev_lnk_row["meta_json"])["consolidation"]["distinct_sources"] == 1

    # 4. P2 #2 & P2 #3a/b: get_event_detail / GET /api/events/{id}, duplicate-desk conflict drop, deduped-only consensus drop
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM reviewed_items")
    tg_a = _ingest_raw(db, "tg_group", "tg-a-det", "7", moment, "主TG快讯正文完整版", extra={"tg_kind": "channel"})
    tg_fwd = _ingest_raw(db, "tg_group", "tg-f-det", "8", moment + timedelta(minutes=1), "主TG快讯正文完整版", extra={"tg_kind": "channel"})
    mp_desk_b = _ingest_raw(db, "wechat_mp", "desk-b-id", "9", moment, "Desk B 异议", channel_name="Desk B")
    db.mark_reviewed([tg_fwd["memory_id"]], "deduped")
    ev_det = db.add_event(
        "详情页一致性与共识冲突修剪",
        "事件摘要",
        0.74,
        [tg_a, tg_fwd, mp_desk_b],
        meta={
            "consolidation": {
                "base_score": 0.74,
                "perspectives": [
                    {"source": "tg_group", "channel_id": "tg-a-det", "channel_name": "Desk A", "item_ids": [tg_a["memory_id"]]},
                    {"source": "tg_group", "channel_id": "tg-f-det", "channel_name": "TG Forward", "item_ids": [tg_fwd["memory_id"]]},
                    {"source": "wechat_mp", "channel_id": "desk-b-id", "channel_name": "Desk B", "item_ids": [mp_desk_b["memory_id"]]},
                ],
                "verification": {
                    "consensus": ["多方独立证实的事实"],
                    "single_source": [{"claim": "B独家", "source": "Desk B"}],
                    "conflicts": [{
                        "point": "发布节点",
                        "positions": [
                            {"source": "Desk A", "stance": "说法1"},
                            {"source": "Desk A", "stance": "说法2"},
                            {"source": "Desk B", "stance": "对立"},
                        ],
                    }],
                },
                "comparison": {
                    "stances": [{"label": "异议", "summary": "Desk B", "sources": ["Desk B"]}],
                    "platform_diffs": [
                        {"platform": "Telegram", "focus": "快", "tone": "中性"},
                        {"platform": "微信公众号", "focus": "评", "tone": "批评"},
                    ],
                },
            }
        },
    )
    db.blacklist_channel("wechat_mp", "desk-b-id", "Desk B")
    detail = db.get_event_detail(ev_det, "owner@example.test")
    assert detail["score"] == pytest.approx(0.74)
    assert detail["verification"] is None
    assert detail["comparison"] is None
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        resp = client.get(
            f"/api/events/{ev_det}",
            headers={
                "Tailscale-User-Login": "owner@example.test",
                "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
                "X-Radar-Request": "1",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["score"] == pytest.approx(0.74)
        assert body["verification"] is None and body["comparison"] is None

    # 5. P2 #4: Microsoft sued Apple vs Apple sued Microsoft, status==READY vs !=READY (text & OCR), 来源：\n
    base_ts = "2026-12-02T10:00:00+00:00"
    def tg_row(mid: str, ch: str, content: str, ocr: str = "") -> dict:
        return {
            "memory_id": mid, "source": "tg_group", "channel_id": ch, "channel_name": ch,
            "content": content, "ocr_text": ocr, "url": "", "timestamp": base_ts,
            "highlighted": 0, "extra": {"tg_kind": "channel"},
        }

    k_sue, f_sue = dedup_tg_broadcast_rows([
        tg_row("s1", "c1", "Microsoft sued Apple in London over patents covering the latest mobile network firmware release."),
        tg_row("s2", "c2", "Apple sued Microsoft in London over patents covering the latest mobile network firmware release."),
    ])
    assert len(k_sue) == 2 and f_sue == {}

    k_enum, f_enum = dedup_tg_broadcast_rows([
        tg_row("e1", "c1", "Cluster failover rule checks state when status == READY across active production workers."),
        tg_row("e2", "c2", "Cluster failover rule checks state when status != READY across active production workers."),
    ])
    assert len(k_enum) == 2 and f_enum == {}

    k_enum_ocr, f_enum_ocr = dedup_tg_broadcast_rows([
        tg_row("eo1", "c1", "系统配置变更截图说明：请核对控制台开关要求并按规范执行变更流程。", ocr="status == READY"),
        tg_row("eo2", "c2", "系统配置变更截图说明：请核对控制台开关要求并按规范执行变更流程。", ocr="status != READY"),
    ])
    assert len(k_enum_ocr) == 2 and f_enum_ocr == {}

    k_attr, f_attr = dedup_tg_broadcast_rows([
        tg_row("a1", "c1", "交通运行时刻表最新更新通知如下\n来源：\n机场快线周六停运，请乘客改乘接驳巴士。"),
        tg_row("a2", "c2", "交通运行时刻表最新更新通知如下\n来源：\n机场快线周六照常运营，请乘客按原计划乘车。"),
    ])
    assert len(k_attr) == 2 and f_attr == {}

    # 6. P2 #5: Promoting a folded forward to high tier uses only the high-tier copy in reanalysis evidence
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM reviewed_items")
    orig_p5 = _ingest_raw(db, "tg_group", "tg-orig-p5", "10", moment, "海王星发动机完成地面点火测试，" + "试验数据完全符合预期标准。" * 4, extra={"tg_kind": "channel"})
    fwd_p5 = _ingest_raw(db, "tg_group", "tg-fwd-p5", "11", moment + timedelta(minutes=2), "海王星发动机完成地面点火测试，" + "试验数据完全符合预期标准。" * 4, extra={"tg_kind": "channel"})
    db.mark_reviewed([fwd_p5["memory_id"]], "deduped")
    ev_p5 = db.add_event("海王星发动机测试", "摘要", 0.72, [orig_p5, fwd_p5])
    db.set_channel_tier("tg_group", "tg-fwd-p5", "high", "高权转发")
    [(ev_p5_evidence, ev_p5_members, _)] = list(digest._recent_analysis_groups(db, [orig_p5]))
    assert [row["memory_id"] for row in ev_p5_evidence] == [fwd_p5["memory_id"]]
    assert {row["memory_id"] for row in ev_p5_members} == {orig_p5["memory_id"], fwd_p5["memory_id"]}

    # 7. P2 #6: Itemless blocked top-level snapshot vs eligible matching top-level metadata
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    db.blacklist_channel("tg_group", "snap-blk-cid", "Blocked Snap")
    blk_snap_card = digest.hydrate_report_event(
        {
            "memory_id": "itemless-blk", "title": "旧卡片", "summary": "内容", "score": 0.80,
            "source": "tg_group", "channel_id": "snap-blk-cid", "channel_name": "Blocked Snap",
            "channel_tier": "high", "primary_url": "https://t.me/blocked/1", "sources": "[]",
        },
        [],
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert blk_snap_card["source"] == "" and blk_snap_card["primary_url"] is None
    assert select_probe_candidates(settings, db, notes, [{
        "memory_id": "itemless-blk-probe", "score": 0.80, "source": "tg_group",
        "channel_id": "snap-blk-cid", "channel_tier": "high",
    }]) == []

    part_ok_card = digest.hydrate_report_event(
        {
            "memory_id": "partial-ok", "title": "完整卡片", "summary": "内容", "score": 0.75,
            "source": "wechat_mp", "channel_id": "mp-part", "channel_name": "晚点",
            "author": "编辑", "timestamp": "2026-12-02T09:00:00+00:00",
            "sources": [{"source": "wechat_mp", "channel_id": "mp-part"}],
        },
        [],
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert part_ok_card["channel_name"] == "晚点" and part_ok_card["author"] == "编辑"
    assert part_ok_card["timestamp"] == "2026-12-02T09:00:00+00:00"

    # 8. P2 #7: probe_event uses effective score & pruned conflicts for deep, and ID-only selection uses eligible primary source
    mp_blk_p7 = _ingest_raw(db, "wechat_mp", "mp-blk-p7", "12", moment, "被拉黑WP")
    tg_p7_a = _ingest_raw(db, "tg_group", "tg-p7-a", "13", moment, "TG报道A", extra={"tg_kind": "channel"})
    tg_p7_b = _ingest_raw(db, "tg_group", "tg-p7-b", "14", moment, "TG报道B", extra={"tg_kind": "channel"})
    qq_p7 = _ingest_raw(db, "qq_group", "qq-p7", "15", moment, "QQ群消息", extra={"chat_type": "group"})
    db.set_channel_tier("tg_group", "tg-p7-a", "high", "高权TG")
    db.set_channel_tier("tg_group", "tg-p7-b", "high", "高权TG2")
    db.set_channel_tier("qq_group", "qq-p7", "high", "高权QQ")
    ev_deep = db.add_event(
        "降分去冲突深度探针测试",
        "摘要",
        0.81,
        [mp_blk_p7, tg_p7_a],
        meta={
            "has_conflict": True,
            "consolidation": {
                "base_score": 0.78,
                "verification": {
                    "conflicts": [{"point": "P", "positions": [
                        {"source": "tg-p7-a", "stance": "1"},
                        {"source": "mp-blk-p7", "stance": "2"},
                    ]}],
                },
            },
        },
    )
    ev_tg2 = db.add_event("第二个高权TG", "摘要", 0.79, [tg_p7_b])
    ev_qq = db.add_event("QQ讨论", "摘要", 0.76, [qq_p7])
    db.blacklist_channel("wechat_mp", "mp-blk-p7")

    id_only_sel = select_probe_candidates(
        settings, db, notes,
        [{"memory_id": ev_deep}, {"memory_id": ev_tg2}, {"memory_id": ev_qq}],
        max_count=2,
    )
    hydrated_sel = select_probe_candidates(
        settings, db, notes,
        [
            {"memory_id": ev_deep, "score": 0.78, "source": "tg_group", "channel_tier": "high"},
            {"memory_id": ev_tg2, "score": 0.79, "source": "tg_group", "channel_tier": "high"},
            {"memory_id": ev_qq, "score": 0.76, "source": "qq_group"},
        ],
        max_count=2,
    )
    assert [e["memory_id"] for e in id_only_sel] == [ev_deep, ev_qq]
    assert [e["memory_id"] for e in hydrated_sel] == [ev_deep, ev_qq]

    with patch("app.search.probe.WebSearchRouter") as mock_router:
        mock_router.return_value.search.return_value = []
        probe_event(settings, db, notes, an_plain, ev_deep, trigger="auto")
        assert mock_router.return_value.search.call_args.kwargs["deep"] is False


def test_round8_audit_regressions(settings, db):
    from fastapi.testclient import TestClient

    from app.main import create_app
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import EventCandidate, ResolvedGroup, _merge_group, _sanitize_analysis_blocks, prune_blocked_consolidation

    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    an_plain = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)

    # 1. P1: Perspective alias + event_sources rename overwrite must NOT merge or leak corroboration
    tg_p1 = _ingest_raw(
        db, "tg_group", "r8-tg-p1", "1", moment,
        "星港开源推理框架 5.0 正式发布并支持多模态加速与低延迟调度。",
        channel_name="Current TG", extra={"tg_kind": "channel"},
    )
    ev_tg_p1 = db.add_event(
        "星港开源推理框架 5.0 发布",
        "星港开源推理框架 5.0 正式发布并支持多模态加速与低延迟调度。",
        0.90,
        [tg_p1],
        meta={
            "consolidation": {
                "perspectives": [
                    {"source": "tg_group", "channel_id": "r8-tg-p1", "channel_name": "Old TG"},
                    {"source": "tg_group", "channel_id": "", "channel_name": "Old TG"},
                ],
            }
        },
    )
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_id": "r8-tg-p1", "channel_name": "Old TG", "item_id": tg_p1["memory_id"]}], ensure_ascii=False), ev_tg_p1),
    )
    cool_p1 = _ingest_raw(
        db, "coolapk", "r8-cool-p1", "2", moment,
        "星港开源推理框架 5.0 正式发布并支持多模态加速与低延迟调度，酷安同步实测。",
    )
    ev_cool_p1 = db.add_event(
        "星港开源推理框架 5.0 发布",
        "星港开源推理框架 5.0 正式发布并支持多模态加速与低延迟调度。",
        0.70,
        [cool_p1],
    )
    db.blacklist_channel("tg_group", "r8-tg-p1", "Current TG")
    assert consolidate_events(settings, db, an_plain, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 0
    [cool_p1_row] = db.rows("SELECT score FROM events WHERE memory_id=?", (ev_cool_p1,))
    assert cool_p1_row["score"] == pytest.approx(0.70)

    # 2. P2 #1 & #2: Single independent source consensus (fresh + pruning) & unresolved byline conflict drop
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    c1 = _ingest_raw(db, "coolapk", "c-ind-1", "3", moment, "量子引擎正式上市支持全栈部署。", channel_name="CoolDesk")
    tf1 = _ingest_raw(db, "tg_group", "tg-fold-1", "4", moment, "量子引擎正式上市支持全栈部署。", channel_name="FoldedTG", extra={"tg_kind": "channel"})
    m_c1 = EventCandidate(
        "ev-c1", "量子引擎上市", "量子引擎正式上市支持全栈部署。", ("全栈部署",), 0.72, 0.72,
        [{"source": "coolapk", "channel_id": "c-ind-1", "channel_name": "CoolDesk", "item_id": c1["memory_id"]}],
        [c1], False, False, {}, moment.isoformat(),
    )
    m_tf1 = EventCandidate(
        "ev-tf1", "量子引擎上市", "量子引擎正式上市支持全栈部署。", ("全栈部署",), 0.72, 0.72,
        [{"source": "tg_group", "channel_id": "tg-fold-1", "channel_name": "FoldedTG", "item_id": tf1["memory_id"]}],
        [tf1], False, False, {
            "consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "", "channel_name": "FoldedTG"}]}
        }, moment.isoformat(),
    )
    verif_san, _ = _sanitize_analysis_blocks(
        {"consensus": ["量子引擎正式上市"], "single_source": [], "conflicts": []},
        None,
        "量子引擎正式上市支持全栈部署 CoolDesk FoldedTG",
        [m_c1, m_tf1],
        deduped_item_ids={tf1["memory_id"]},
    )
    assert verif_san is None or verif_san.get("consensus") == []

    pruned_p2 = prune_blocked_consolidation(
        {
            "consolidation": {
                "verification": {
                    "consensus": ["单一独立渠道不应成立共识"],
                    "single_source": [],
                    "conflicts": [{
                        "point": "时间线",
                        "positions": [
                            {"source": "CoolDesk", "stance": "A"},
                            {"source": "OldByline", "stance": "B"},
                            {"source": "BlockedMP", "stance": "C"},
                        ],
                    }],
                }
            }
        },
        [{"source": "wechat_mp", "channel_id": "mp-b", "channel_name": "BlockedMP"}],
        [
            {"source": "coolapk", "channel_id": "c-ind-1", "channel_name": "CoolDesk", "item_id": c1["memory_id"]},
            {"source": "tg_group", "channel_id": "tg-fold-1", "channel_name": "FoldedTG", "item_id": tf1["memory_id"]},
            {"source": "tg_group", "channel_id": "", "channel_name": "FoldedTG"},
        ],
        deduped_item_ids={tf1["memory_id"]},
    )
    assert pruned_p2["consolidation"].get("verification") is None

    # 3. P2 #3 & #4: get_event_detail updates meta_json on blocked perspective AND recomputes pre-upgrade 2-TG score/bonus even with empty blacklist
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    tga_pre = _ingest_raw(db, "tg_group", "tg-pre-1", "5", moment, "预升级TG频道一", extra={"tg_kind": "channel"})
    tgb_pre = _ingest_raw(db, "tg_group", "tg-pre-2", "6", moment, "预升级TG频道二", extra={"tg_kind": "channel"})
    ev_pre = db.add_event(
        "预升级双TG快讯",
        "双TG历史数据",
        0.71,
        [tga_pre, tgb_pre],
        meta={"consolidation": {"base_score": 0.71, "corroboration_bonus": 0.02, "distinct_channels": 2, "distinct_sources": 1}},
    )
    db.execute("UPDATE events SET score=0.73 WHERE memory_id=?", (ev_pre,))
    pre_detail = db.get_event_detail(ev_pre, "owner@example.test")
    assert pre_detail["score"] == pytest.approx(0.71)
    assert pre_detail["meta"]["consolidation"]["corroboration_bonus"] == 0.0
    assert json.loads(pre_detail["meta_json"])["consolidation"]["corroboration_bonus"] == 0.0
    pre_card = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_pre,))[0],
        db.event_items([ev_pre], full=False)[ev_pre],
        blocked_channels=blocked_channel_matcher([]),
    )
    assert pre_card["score"] == pytest.approx(0.71)
    assert pre_card["meta"]["consolidation"]["corroboration_bonus"] == 0.0

    cool_det = _ingest_raw(db, "coolapk", "c-det-8", "7", moment, "酷安正文内容")
    mp_det_blk = _ingest_raw(db, "wechat_mp", "mp-det-8-blk", "8", moment, "黑名单隐私正文SECRET_TEXT", channel_name="SecretDesk")
    ev_meta_json = db.add_event(
        "meta_json 脱敏测试",
        "摘要",
        0.78,
        [cool_det, mp_det_blk],
        meta={
            "consolidation": {
                "base_score": 0.78,
                "perspectives": [
                    {"source": "coolapk", "channel_id": "c-det-8", "channel_name": "酷安", "item_ids": [cool_det["memory_id"]]},
                    {"source": "wechat_mp", "channel_id": "mp-det-8-blk", "channel_name": "SecretDesk", "summary": "SECRET_PERSPECTIVE_BODY", "item_ids": [mp_det_blk["memory_id"]]},
                ],
            }
        },
    )
    db.blacklist_channel("wechat_mp", "mp-det-8-blk", "SecretDesk")
    det8 = db.get_event_detail(ev_meta_json, "owner@example.test")
    assert "SECRET_PERSPECTIVE_BODY" not in det8["meta_json"]
    assert "mp-det-8-blk" not in det8["meta_json"]

    # 4. P2 #5: GET /api/reports/{id} hides fully blacklisted events while preserving unattributed legacy cards
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM reports")
    tg_sole = _ingest_raw(db, "tg_group", "tg-sole-blk", "9", moment, "单来源黑名单报道", extra={"tg_kind": "channel"})
    ev_sole = db.add_event("单来源黑名单事件", "将被隐藏", 0.85, [tg_sole])
    rep_id = "rep-r8-blk"
    db.execute(
        "INSERT INTO reports(memory_id,day,edition,created_at,content) VALUES (?,?,?,?,?)",
        (
            rep_id,
            "2026-12-02",
            "am",
            moment.isoformat(),
            json.dumps({
                "headline": "早报",
                "events": [
                    {"memory_id": ev_sole, "title": "单来源黑名单事件", "summary": "将被隐藏", "score": 0.85, "sources": [{"source": "tg_group", "channel_id": "tg-sole-blk", "item_id": tg_sole["memory_id"]}]},
                    {"memory_id": "legacy-unattributed", "title": "历史无来源卡", "summary": "保留历史卡片", "score": 0.75, "sources": []},
                ],
            }, ensure_ascii=False),
        ),
    )
    db.blacklist_channel("tg_group", "tg-sole-blk")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        rep_resp = client.get(
            f"/api/reports/{rep_id}",
            headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
        )
        assert rep_resp.status_code == 200
        rep_event_ids = [ev["memory_id"] for ev in rep_resp.json()["content"]["events"]]
        assert rep_event_ids == ["legacy-unattributed"]

    # 5. P2 #6 & #7: Cached blocked image/primary_url/source_label excluded; chat_channels high tier preserved
    cool_no_img = _ingest_raw(db, "coolapk", "c-noimg", "10", moment, "酷安无图报道")
    tg_with_img = _ingest_raw(db, "tg_group", "tg-img-blk", "11", moment, "黑名单TG带图", extra={"tg_kind": "channel"})
    blk_mid = db.register_media("https://t.me/cover.jpg", "tg_group", role="cover")
    db.execute("UPDATE raw_items SET media_json=? WHERE memory_id=?",
               (json.dumps([{"media_id": blk_mid, "role": "cover"}]), tg_with_img["memory_id"]))
    ev_img = db.add_event("媒体过滤测试", "摘要", 0.76, [tg_with_img, cool_no_img])
    db.blacklist_channel("tg_group", "tg-img-blk")
    img_card = digest.hydrate_report_event(
        {
            **db.rows("SELECT * FROM events WHERE memory_id=?", (ev_img,))[0],
            "images": [{"media_id": blk_mid, "role": "cover"}],
        },
        db.event_items([ev_img], full=False)[ev_img],
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert img_card["images"] == []

    snap_switched = digest.hydrate_report_event(
        {
            "memory_id": "snap-switched",
            "title": "快照主源切换",
            "summary": "摘要",
            "score": 0.74,
            "source": "tg_group",
            "source_label": "Telegram",
            "primary_url": "https://t.me/blocked_old/1",
            "sources": [{"source": "coolapk", "channel_id": "c-ok", "url": "https://coolapk.com/feed/99"}],
        },
        [],
        blocked_channels=blocked_channel_matcher([]),
    )
    assert snap_switched["primary_url"] == "https://coolapk.com/feed/99"
    assert snap_switched["source_label"] == "酷安"

    chat_card = digest.hydrate_report_event(
        {
            "memory_id": "snap-chat-hi",
            "title": "chat_channels 高权快照",
            "summary": "正文",
            "score": 0.76,
            "source": "tg_group",
            "sources": [{"source": "tg_group", "channel_id": "norm-tg"}],
            "chat_channels": [
                {"source": "tg_group", "channel_id": "norm-tg", "tier": "normal"},
                {"source": "tg_group", "channel_id": "hi-tg", "tier": "high"},
            ],
        },
        [],
        blocked_channels=blocked_channel_matcher([]),
    )
    assert chat_card["channel_tier"] == "high"
    assert chat_card["tg_broadcast_only"] is False
    assert chat_card["source_summary"]["channel_count"] == 2
    assert {ch["channel_id"] for ch in chat_card["chat_channels"]} == {"norm-tg", "hi-tg"}

    # 6. P2 #8 & #9: Pinned/highlighted fully blocked event rejected; whitespace-padded blocked channel omitted from _event_context
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    tg_pinned_blk = _ingest_raw(db, "tg_group", "blk-pinned", "12", moment, "固定黑名单事件", extra={"tg_kind": "channel"})
    topic_id_r8 = stable_id("topic", "pinned-r8")
    ev_pinned_blk = db.add_event(
        "固定全黑事件", "摘要", 0.55, [tg_pinned_blk],
        meta={"story_link": {"topic_id": topic_id_r8, "pinned": True}},
    )
    notes.write(topic_id_r8, "topics", "测试专题", "Pinned topic", "正文", (ev_pinned_blk,), slug="pinned-r8", extra_meta={"pinned": True})
    db.blacklist_channel("tg_group", "blk-pinned")
    assert select_probe_candidates(settings, db, notes, [{"memory_id": ev_pinned_blk}]) == []
    db.blacklist_channel("tg_group", "itemless-hl-blk")
    assert select_probe_candidates(settings, db, notes, [{
        "memory_id": "itemless-hl", "score": 0.50, "highlighted": True,
        "source": "tg_group", "channel_id": "itemless-hl-blk",
    }]) == []

    tg_ws_blk = _ingest_raw(db, "tg_group", " ws-blk-cid ", "13", moment, "UNIQUE_BLOCKED_ENTITY_TOKEN", channel_name="WSBadDesk", extra={"tg_kind": "channel"})
    cool_ws_ok = _ingest_raw(db, "coolapk", "cool-ws-ok", "14", moment, "正常酷安正文")
    ev_ws = db.add_event("空格渠道ID隔离", "摘要", 0.78, [tg_ws_blk, cool_ws_ok])
    db.blacklist_channel("tg_group", "ws-blk-cid", "WSBadDesk")
    from app.search import probe as probe_mod
    with patch("app.search.probe._event_context", wraps=probe_mod._event_context) as mock_ctx, \
            patch("app.search.probe.WebSearchRouter") as mock_router:
        mock_router.return_value.search.return_value = []
        probe_event(settings, db, notes, an_plain, ev_ws, trigger="auto")
        ctx_items = mock_ctx.call_args.args[2]
        assert [row["memory_id"] for row in ctx_items] == [cool_ws_ok["memory_id"]]

    # 7. P2 #10 & valid P2 #11: Quoted comparators in text/OCR + hydrated images key on short captions
    base_ts = "2026-12-02T10:00:00+00:00"
    k_q, f_q = dedup_tg_broadcast_rows([
        {"memory_id": "q1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1",
         "content": '系统切流预案明确要求 status == "READY" 时才允许放量切换新集群。', "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
        {"memory_id": "q2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2",
         "content": '系统切流预案明确要求 status != "READY" 时才允许放量切换新集群。', "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
    ])
    assert len(k_q) == 2 and f_q == {}
    k_qo, f_qo = dedup_tg_broadcast_rows([
        {"memory_id": "qo1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1",
         "content": "截图控制台核对要求如下，请运维按图示阈值检查开关。", "ocr_text": 'status == "READY"',
         "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
        {"memory_id": "qo2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2",
         "content": "截图控制台核对要求如下，请运维按图示阈值检查开关。", "ocr_text": 'status != "READY"',
         "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
    ])
    assert len(k_qo) == 2 and f_qo == {}

    # Hydrated short (<80 char) items carrying `images` must stay protected on reanalysis
    k_hi, f_hi = dedup_tg_broadcast_rows([
        {"memory_id": "hi1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1",
         "content": "现场实拍图公布测试现场画面细节。", "images": [{"media_id": "img-1"}],
         "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
        {"memory_id": "hi2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2",
         "content": "现场实拍图公布测试现场画面细节。", "images": [{"media_id": "img-2"}],
         "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
    ], min_norm_len=1)
    assert len(k_hi) == 2 and f_hi == {}

    # 8. P2 #12: _merge_group preserves author bylines when reloading survivor_items
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    auth_cool = _ingest_raw(db, "coolapk", "auth-cool", "15", moment, "作者甲发布的科技评测长文内容")
    db.execute("UPDATE raw_items SET author='作者甲' WHERE memory_id=?", (auth_cool["memory_id"],))
    auth_cool["author"] = "作者甲"
    auth_mp = _ingest_raw(db, "wechat_mp", "auth-mp", "16", moment, "作者乙发布的公众号科技评测长文内容")
    db.execute("UPDATE raw_items SET author='作者乙' WHERE memory_id=?", (auth_mp["memory_id"],))
    auth_mp["author"] = "作者乙"
    ev_auth1 = db.add_event("作者保留合并1", "作者甲发布的科技评测长文", 0.72, [auth_cool])
    ev_auth2 = db.add_event("作者保留合并2", "作者乙发布的公众号科技评测长文", 0.74, [auth_mp])
    cand_a1 = EventCandidate(ev_auth1, "作者保留合并", "摘要", (), 0.72, 0.72, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_auth1,))[0]["sources"]), [auth_cool], False, False, {}, moment.isoformat())
    cand_a2 = EventCandidate(ev_auth2, "作者保留合并", "摘要", (), 0.74, 0.74, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_auth2,))[0]["sources"]), [auth_mp], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([cand_a2, cand_a1], "作者保留合并", "摘要", ()), cand_a2, [ev_auth1]) is True
    merged_det = db.get_event_detail(ev_auth2, "owner@example.test")
    assert {src.get("author") for src in merged_det["sources"]} == {"作者甲", "作者乙"}


def test_round9_audit_regressions(settings, db):
    from app.memory.topics import _load_events, _positive_events
    from app.pipeline.consolidate import EventCandidate, ResolvedGroup, _merge_group, _sanitize_analysis_blocks, prune_blocked_consolidation

    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    an_plain = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)

    # 1. P1 #1: merge_events & link_event_items preserve renamed channel's former-name alias for blacklisting
    mp_ren = _ingest_raw(db, "wechat_mp", "mp-r9-ren", "101", moment, "星炬算力扩展白皮书发布。", channel_name="New MP")
    cool_ren = _ingest_raw(db, "coolapk", "cool-r9-ren", "102", moment, "星炬算力扩展白皮书酷安解读。", channel_name="CoolDesk")
    ev_ren_a = db.add_event("星炬算力扩展", "星炬算力扩展白皮书", 0.72, [mp_ren])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "wechat_mp", "channel_id": "mp-r9-ren", "channel_name": "Old MP", "item_id": mp_ren["memory_id"]},
            {"source": "wechat_mp", "channel_name": "Old MP"},
        ], ensure_ascii=False), ev_ren_a),
    )
    db.link_event_items(ev_ren_a, [cool_ren["memory_id"]])
    linked_sources = json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_ren_a,))[0]["sources"])
    mp_entry = [s for s in linked_sources if s.get("channel_id") == "mp-r9-ren"][0]
    assert "Old MP" in mp_entry.get("former_names", [])

    # Also verify _merge_group preserves former_names & excludes both renamed item and its Old MP snapshot once blacklisted
    ev_m_blk = db.add_event("星炬二期", "星炬算力扩展二期", 0.72, [mp_ren])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "wechat_mp", "channel_id": "mp-r9-ren", "channel_name": "Old MP", "item_id": mp_ren["memory_id"]}], ensure_ascii=False), ev_m_blk),
    )
    ev_m_keep = db.add_event("星炬二期", "星炬算力扩展二期", 0.72, [cool_ren])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "coolapk", "channel_id": "cool-r9-ren", "channel_name": "CoolDesk", "item_id": cool_ren["memory_id"]},
            {"source": "wechat_mp", "channel_name": "Old MP"},
        ], ensure_ascii=False), ev_m_keep),
    )
    cand_keep = EventCandidate(ev_m_keep, "星炬二期", "摘要", (), 0.72, 0.72, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_m_keep,))[0]["sources"]), [cool_ren], False, False, {}, moment.isoformat())
    cand_blk = EventCandidate(ev_m_blk, "星炬二期", "摘要", (), 0.72, 0.72, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_m_blk,))[0]["sources"]), [mp_ren], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([cand_keep, cand_blk], "星炬二期", "摘要", ()), cand_keep, [ev_m_blk]) is True
    merged_sources = json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_m_keep,))[0]["sources"])
    merged_mp = [s for s in merged_sources if s.get("channel_id") == "mp-r9-ren"][0]
    assert "Old MP" in merged_mp.get("former_names", [])
    db.blacklist_channel("wechat_mp", "mp-r9-ren", "New MP")
    assert [s["channel_id"] for s in db.get_event_detail(ev_m_keep, "owner@example.test")["sources"]] == ["cool-r9-ren"]
    # Concurrent-blacklisting guard aborts _merge_group when a member is already blacklisted
    ev_guard_blk = db.add_event("并发拉黑保护", "星炬并发拉黑", 0.72, [mp_ren], event_key="guard-blk")
    cand_g_blk = EventCandidate(ev_guard_blk, "并发拉黑保护", "摘要", (), 0.72, 0.72, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_guard_blk,))[0]["sources"]), [mp_ren], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([cand_keep, cand_g_blk], "并发拉黑保护", "摘要", ()), cand_keep, [ev_guard_blk]) is False

    # 2. P1 #2: Whitespace-padded blacklist channel_id (" wire ") blocked at ingestion, matcher, local salvage, and digest pending
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    qq_ws = _ingest_raw(db, "qq_group", " wire ", "104", moment, "星炬局域检索隔离唯一暗号测试。", channel_name="快讯号", highlighted=True)
    db.blacklist_channel("qq_group", "wire", "快讯号")
    assert db.ingest([(CollectedItem.model_validate({
        "source": "qq_group", "channel_id": " wire ", "channel_name": "快讯号",
        "message_id": "104-new", "timestamp": moment, "content": "后续新采集隔离测试",
    }), "")]) == []
    assert blocked_channel_matcher(db.list_blacklisted_channels())(qq_ws) is True
    assert salvage_local_evidence(db, ["星炬局域检索隔离唯一暗号"]) == []
    digest._analyze_pending(_config(settings, MAGPIE_API_KEY=""), db, an_plain, "", moment, reanalyze_recent=False)
    assert db.rows("SELECT memory_id FROM events WHERE status='active'") == []

    # 3. P2 #1: probe_event returns None early on all-blocked event and prunes blocked peer conflict/score
    ev_all_blk = db.add_event("全屏蔽快讯", "全屏蔽内容", 0.90, [qq_ws])
    with patch("app.search.probe.WebSearchRouter") as mock_router:
        assert probe_event(settings, db, notes, an_plain, ev_all_blk, trigger="manual") is None
        mock_router.assert_not_called()
    assert json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_all_blk,))[0]["meta_json"]).get("probe") is None

    cool_p = _ingest_raw(db, "coolapk", "cool-p2", "105", moment, "开源工具更新实测细节公布。")
    ev_part_blk = db.add_event(
        "开源工具更新", "开源工具更新实测细节", 0.68, [cool_p, qq_ws],
        meta={
            "consolidation": {
                "base_score": 0.68,
                "effective_score": 0.85,
                "verification": {
                    "consensus": [],
                    "single_source": [],
                    "conflicts": [{"point": "参数", "positions": [{"source": "cool-p2", "stance": "A"}, {"source": "快讯号", "stance": "B"}]}],
                },
            }
        },
    )
    with patch("app.search.probe.WebSearchRouter") as mock_router:
        mock_router.return_value.search.return_value = []
        probe_event(settings, db, notes, an_plain, ev_part_blk, trigger="auto")
        assert mock_router.return_value.search.call_args.kwargs["deep"] is False

    # 4. P2 #2: get_event_detail keeps missing base_score intact and computes valid base_score in one pass
    mp_det = _ingest_raw(db, "wechat_mp", "mp-det-blk", "106", moment, "屏蔽公众号消息", channel_name="BlockedMP")
    db.blacklist_channel("wechat_mp", "mp-det-blk", "BlockedMP")
    ev_no_base = db.add_event(
        "无base_score事件", "摘要", 0.81, [cool_p, mp_det],
        meta={"consolidation": {"perspectives": [
            {"source": "coolapk", "channel_id": "cool-p2", "channel_name": "cool-p2"},
            {"source": "wechat_mp", "channel_id": "mp-det-blk", "channel_name": "BlockedMP"},
        ]}},
    )
    det_no_base = db.get_event_detail(ev_no_base, "owner@example.test")
    assert det_no_base["score"] == pytest.approx(0.81)
    assert len(det_no_base["meta"]["consolidation"]["perspectives"]) == 1

    ev_with_base = db.add_event(
        "单轮重算事件", "摘要", 0.72, [cool_p, mp_det],
        meta={"consolidation": {
            "base_score": 0.72,
            "corroboration_bonus": 0.04,
            "perspectives": [
                {"source": "coolapk", "channel_id": "cool-p2", "channel_name": "cool-p2"},
                {"source": "wechat_mp", "channel_id": "mp-det-blk", "channel_name": "BlockedMP"},
            ],
        }},
    )
    db.execute("UPDATE events SET score=0.76 WHERE memory_id=?", (ev_with_base,))
    det_with_base = db.get_event_detail(ev_with_base, "owner@example.test")
    assert det_with_base["score"] == pytest.approx(0.72)
    assert det_with_base["meta"]["consolidation"]["corroboration_bonus"] == 0.0

    # 5. P2 #3: filter_blocked_attribution + prune_blocked_consolidation prune saved former name from single_source & conflict stances
    from app.db import filter_blocked_attribution
    saved_r3 = [
        {"source": "coolapk", "channel_id": "cool-p2", "channel_name": "CoolDesk"},
        {"source": "wechat_mp", "channel_id": "mp-sec-r3", "channel_name": "OldSecret"},
    ]
    live_items_r3 = [
        {"memory_id": cool_p["memory_id"], "source": "coolapk", "channel_id": "cool-p2", "channel_name": "CoolDesk"},
        {"memory_id": "blk-sec-item", "source": "wechat_mp", "channel_id": "mp-sec-r3", "channel_name": "NewPublic"},
    ]
    blk_matcher_r3 = blocked_channel_matcher([{"source": "wechat_mp", "channel_id": "mp-sec-r3", "channel_name": "NewPublic"}])
    elig_src_r3, _, _, _, blk_entries_r3 = filter_blocked_attribution(
        live_items_r3, live_items_r3, (), blk_matcher_r3, saved_sources=saved_r3,
    )
    pruned_r3 = prune_blocked_consolidation(
        {
            "consolidation": {
                "verification": {
                    "consensus": [],
                    "single_source": [
                        {"source": "OldSecret", "claim": "独家曝料A"},
                        {"source": "CoolDesk", "claim": "独家评测B"},
                    ],
                    "conflicts": [{
                        "point": "时间线",
                        "positions": [{"source": "CoolDesk", "stance": "周三"}, {"source": "OldSecret", "stance": "周五"}],
                    }],
                }
            }
        },
        blk_entries_r3,
        elig_src_r3,
    )
    verif_r3 = pruned_r3["consolidation"]["verification"]
    assert verif_r3["single_source"] == [{"source": "CoolDesk", "claim": "独家评测B"}]
    assert verif_r3["conflicts"] == []

    # 6. P2 #4: Unlinked folded TG snapshot excluded from both consensus & conflicts
    tg_fold_r4 = _ingest_raw(db, "tg_group", "tg-fold-r4", "107", moment, "量子引擎折叠消息。", channel_name="FoldTG4", extra={"tg_kind": "channel"})
    m_c4 = EventCandidate("ev-c4", "量子引擎", "摘要", (), 0.72, 0.72, [{"source": "coolapk", "channel_id": "cool-p2", "channel_name": "CoolDesk", "item_id": cool_p["memory_id"]}], [cool_p], False, False, {}, moment.isoformat())
    m_t4 = EventCandidate("ev-t4", "量子引擎", "摘要", (), 0.72, 0.72, [{"source": "tg_group", "channel_id": "tg-fold-r4", "channel_name": "FoldTG4", "item_id": tg_fold_r4["memory_id"]}], [tg_fold_r4], False, False, {}, moment.isoformat())
    verif_r4, _ = _sanitize_analysis_blocks(
        {
            "consensus": ["单一独立源不应共识"],
            "single_source": [],
            "conflicts": [{"point": "参数", "positions": [{"source": "CoolDesk", "stance": "A"}, {"source": "FoldTG4", "stance": "B"}]}],
        },
        None,
        "CoolDesk FoldTG4",
        [m_c4, m_t4],
        deduped_item_ids={tg_fold_r4["memory_id"]},
    )
    assert verif_r4 is None

    # 7. P2 #5: _refresh_report_analysis retains 0.0 bonus when stale snapshot had positive bonus
    tg_a = _ingest_raw(db, "tg_group", "tg-rf-a", "108", moment, "双TG快讯一", extra={"tg_kind": "channel"})
    tg_b = _ingest_raw(db, "tg_group", "tg-rf-b", "109", moment, "双TG快讯二", extra={"tg_kind": "channel"})
    ev_rf = db.add_event(
        "刷新零奖励事件", "摘要", 0.70, [tg_a, tg_b],
        meta={"consolidation": {"base_score": 0.70, "corroboration_bonus": 0.05, "distinct_channels": 2, "distinct_sources": 1}},
    )
    db.execute("UPDATE events SET score=0.75 WHERE memory_id=?", (ev_rf,))
    report_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_rf,))[0], [tg_a, tg_b], blocked_channels=blocked_channel_matcher([]))
    report_card["score"] = 0.75
    report_card["meta"]["consolidation"]["corroboration_bonus"] = 0.05
    digest._refresh_report_analysis(db, [report_card], blocked_channel_matcher([]))
    assert report_card["score"] == pytest.approx(0.70)
    assert report_card["meta"]["consolidation"]["corroboration_bonus"] == 0.0

    # 8. P2 #6: Archived card drops cached images, primary_url, video_meta, source_label from blocked source
    bili_blk = _ingest_raw(db, "bilibili", "bili-blk-r9", "110", moment, "屏蔽B站视频内容", channel_name="SecretUP", url="https://bilibili.com/video/BV1x")
    db.blacklist_channel("bilibili", "bili-blk-r9", "SecretUP")
    ev_arch = db.add_event(
        "归档遮罩测试", "摘要", 0.74, [bili_blk],
        meta={"cached_images": ["https://img.example.test/secret.jpg"], "video_meta": {"duration": 120}},
    )
    arch_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_arch,))[0]
    arch_matcher = blocked_channel_matcher(db.list_blacklisted_channels())
    arch_card_input = {
        **arch_row,
        "images": ["https://img.example.test/secret.jpg"],
        "primary_url": "https://bilibili.com/video/BV1x",
        "video_meta": {"duration": 120},
        "source_label": "SecretBili",
    }
    assert digest.all_attribution_blocked(arch_card_input, [], arch_matcher) is True
    arch_card = digest.hydrate_report_event(arch_card_input, [], blocked_channels=arch_matcher)
    assert arch_card["images"] == []
    assert not arch_card["primary_url"]
    assert arch_card["video_meta"] is None
    assert arch_card["source_label"] != "SecretBili"

    # 9. P2 #7: Empty blacklist preserves name-only chat_channels & ID-less perspectives
    ev_anon = db.add_event(
        "匿名视角快讯", "摘要", 0.74, [cool_p],
        meta={"consolidation": {"perspectives": [{"source": "reuters", "channel_id": "", "channel_name": "路透"}]}},
    )
    anon_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_anon,))[0]
    assert digest.all_attribution_blocked(anon_row, [], blocked_channel_matcher([])) is False
    ev_chat_anon = db.add_event("群聊匿名来源", "摘要", 0.72, [])
    chat_anon_row = {
        **db.rows("SELECT * FROM events WHERE memory_id=?", (ev_chat_anon,))[0],
        "chat_channels": [{"source": "qq_group", "channel_id": "", "channel_name": "极客讨论群", "tier": "normal"}],
    }
    assert digest.all_attribution_blocked(chat_anon_row, [], blocked_channel_matcher([])) is False

    # 10. P2 #8: Live channel tier overrides stale high snapshot & preserves chat_channels high tier
    tg_demote = _ingest_raw(
        db, "tg_group", "tg-demote", "111", moment, "降级TG广播测试。",
        channel_name="DemoteTG", extra={"tg_kind": "channel"},
    )
    ev_tier = db.add_event(
        "权重更新事件", "摘要", 0.74, [tg_demote],
        meta={
            "consolidation": {
                "base_score": 0.74,
                "perspectives": [
                    {"source": "tg_group", "channel_id": "tg-demote", "channel_name": "DemoteTG", "tier": "high"},
                ],
            },
            "chat_channels": [{"source": "tg_group", "channel_id": "tg-demote", "channel_name": "DemoteTG", "tier": "high"}],
        },
    )
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "tg_group", "channel_id": "tg-demote", "channel_name": "DemoteTG", "tier": "high", "item_id": tg_demote["memory_id"]},
        ], ensure_ascii=False), ev_tier),
    )
    tier_row = {
        **db.rows("SELECT * FROM events WHERE memory_id=?", (ev_tier,))[0],
        "chat_channels": [{"source": "tg_group", "channel_id": "tg-demote", "channel_name": "DemoteTG", "tier": "high"}],
    }
    tier_card = digest.hydrate_report_event(
        tier_row,
        [tg_demote],
        blocked_channels=blocked_channel_matcher([]),
        channel_tiers={("tg_group", "tg-demote"): "normal"},
    )
    assert tier_card["channel_tier"] == "normal"
    assert tier_card["tg_broadcast_only"] is True

    ev_chat_hi = db.add_event("高优群聊事件", "摘要", 0.72, [])
    chat_hi_row = {
        **db.rows("SELECT * FROM events WHERE memory_id=?", (ev_chat_hi,))[0],
        "chat_channels": [{"source": "tg_group", "channel_id": "tg-hi-r9", "channel_name": "核心TG群", "tier": "high"}],
    }
    chat_hi_card = digest.hydrate_report_event(
        chat_hi_row,
        [],
        blocked_channels=blocked_channel_matcher([]),
        channel_tiers={},
    )
    assert chat_hi_card["channel_tier"] == "high"
    assert chat_hi_card["tg_broadcast_only"] is False

    # 11. P2 #9: Scale/currency tokens (5万元 vs 5亿元, $50M vs €50M), cpu_load < vs > baseline, and entity role swaps stay separate
    base_ts = "2026-12-03T10:00:00+00:00"
    for left, right in [
        ("某硬件公司今日宣布完成5万元天使轮融资用于原型测试。", "某硬件公司今日宣布完成5亿元天使轮融资用于原型测试。"),
        ("Cloud startup raised $50 million in Series B financing today.", "Cloud startup raised €50 million in Series B financing today."),
        ("线上集群告警规则要求 cpu_load < baseline 保持静默状态。", "线上集群告警规则要求 cpu_load > baseline 保持静默状态。"),
        ("甲公司今日宣布正式全资收购乙公司核心人工智能研发部门及专利资产。", "乙公司今日宣布正式全资收购甲公司核心人工智能研发部门及专利资产。"),
    ]:
        kept_p9, folded_p9 = dedup_tg_broadcast_rows([
            {"memory_id": "p9a", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": left, "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
            {"memory_id": "p9b", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": right, "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
        ])
        assert len(kept_p9) == 2 and folded_p9 == {}

    # 12. P2 #10: _recent_analysis_groups preserves two independent short (<24 norm chars) non-TG items
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    s1 = _ingest_raw(db, "coolapk", "c-short-1", "112", moment, "已确认。", channel_name="Cool1")
    s2 = _ingest_raw(db, "wechat_mp", "m-short-2", "113", moment, "已确认。", channel_name="MP2")
    db.add_event("独立短确认消息", "摘要", 0.72, [s1, s2])
    [(ev_s_items, _, _)] = list(digest._recent_analysis_groups(db, [s1, s2]))
    assert {r["memory_id"] for r in ev_s_items} == {s1["memory_id"], s2["memory_id"]}

    # 13. P2 #11: Topics _positive_events & digest._analyze_pending exclude legacy-blocked highlighted items
    blk_hi = _ingest_raw(db, "qq_group", "qq-pos-blk", "114", moment, "黑名单加精干扰内容", channel_name="BlkQQ", highlighted=True)
    ok_norm = _ingest_raw(db, "coolapk", "c-pos-ok", "115", moment, "正常未加精内容", channel_name="CoolOK", highlighted=False)
    ev_pos_blk = db.add_event("历史加精黑名单事件", "摘要", 0.75, [blk_hi, ok_norm])
    db.blacklist_channel("qq_group", "qq-pos-blk", "BlkQQ")
    loaded_r11 = _load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (ev_pos_blk,)))
    assert ev_pos_blk in loaded_r11
    assert ev_pos_blk not in _positive_events(db, loaded_r11)


def test_round10_audit_regressions(settings, db):
    from fastapi.testclient import TestClient

    from app.db import filter_blocked_attribution
    from app.main import create_app
    from app.memory.topics import _load_events
    from app.pipeline.consolidate import EventCandidate, ResolvedGroup, _merge_group, _verify_cluster_llm

    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    an_plain = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)

    # 1. P1 #1: Tab-padded IDs, XHS Unicode casefold (Straße/STRASSE), and ID-less display names blocked in SQL
    recent_moment = datetime.now(timezone.utc) - timedelta(hours=1)
    tg_tab = _ingest_raw(db, "tg_group", "\twire\t", "201", recent_moment, "R10制表符频道黑名单局域唯一标识。", channel_name="TabWire", highlighted=True, extra={"tg_kind": "channel"})
    xhs_uni = _ingest_raw(db, "xiaohongshu", "search:Straße", "202", recent_moment, "R10小红书Unicode大小写黑名单局域唯一标识。", channel_name="CafeNote", highlighted=True)
    qq_idless = _ingest_raw(db, "qq_group", "qq-temp", "203", recent_moment, "R10无ID群聊黑名单局域唯一标识。", channel_name="BlockedNameOnly", highlighted=True)
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (qq_idless["memory_id"],))
    assert [h.item_id for h in salvage_local_evidence(db, ["R10制表符频道黑名单局域唯一标识"])] == [tg_tab["memory_id"]]
    assert [h.item_id for h in salvage_local_evidence(db, ["R10小红书Unicode大小写黑名单局域唯一标识"])] == [xhs_uni["memory_id"]]
    assert [h.item_id for h in salvage_local_evidence(db, ["R10无ID群聊黑名单局域唯一标识"])] == [qq_idless["memory_id"]]
    db.blacklist_channel("tg_group", "wire", "TabWire")
    db.blacklist_channel("xiaohongshu", "search:STRASSE", "CafeNote")
    db.blacklist_channel("qq_group", "qq-legacy-id", "BlockedNameOnly")
    assert salvage_local_evidence(db, ["R10制表符频道黑名单局域唯一标识"]) == []
    assert salvage_local_evidence(db, ["R10小红书Unicode大小写黑名单局域唯一标识"]) == []
    assert salvage_local_evidence(db, ["R10无ID群聊黑名单局域唯一标识"]) == []
    digest._analyze_pending(_config(settings, MAGPIE_API_KEY=""), db, an_plain, "", recent_moment, reanalyze_recent=False)
    assert db.rows("SELECT memory_id FROM events WHERE status='active'") == []

    # 2. P1 #2: Shared display name ("Desk") neither hides allowed item nor leaks blocked URL across rename
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM raw_items")
    desk_ok = _ingest_raw(db, "tg_group", "desk-ok", "204", moment, "Desk允许频道独立报道正文内容。", channel_name="Desk", url="https://ok.example/post", extra={"tg_kind": "channel"})
    ev_desk = db.add_event("同名频道允许测试", "摘要", 0.74, [desk_ok])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_name": "Desk", "item_id": desk_ok["memory_id"], "url": "https://ok.example/post"}], ensure_ascii=False), ev_desk),
    )
    db.blacklist_channel("tg_group", "desk-bad", "Desk")
    assert digest.all_attribution_blocked(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_desk,))[0], [desk_ok], blocked_channel_matcher(db.list_blacklisted_channels())) is False
    assert [s["channel_id"] for s in db.get_event_detail(ev_desk, "owner@example.test")["sources"]] == ["desk-ok"]

    db.execute("UPDATE raw_items SET channel_name='Desk Pro' WHERE memory_id=?", (desk_ok["memory_id"],))
    ev_desk_leak = db.add_event("同名改名不泄漏黑名单URL", "摘要", 0.74, [desk_ok], event_key="desk-leak")
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "tg_group", "channel_id": "desk-ok", "channel_name": "Desk", "item_id": desk_ok["memory_id"], "url": "https://ok.example/post"},
            {"source": "tg_group", "channel_name": "Desk", "url": "https://blk.example/secret"},
        ], ensure_ascii=False), ev_desk_leak),
    )
    det_urls = [s.get("url") for s in db.get_event_detail(ev_desk_leak, "owner@example.test")["sources"]]
    assert "https://blk.example/secret" not in det_urls and det_urls == ["https://ok.example/post"]

    # 3. P1 #3: Relinking an event keeps former_names so blocked former-name perspective stays suppressed
    db.execute("DELETE FROM channel_blacklist")
    mp_w = _ingest_raw(db, "wechat_mp", "mp-wire-r10", "205", moment, "旧名公众号发布内容。", channel_name="Old Wire")
    cool_w = _ingest_raw(db, "coolapk", "cool-wire-r10", "206", moment, "酷安补充内容。", channel_name="CoolDesk")
    ev_relink = db.add_event(
        "改名重链防恢复", "摘要", 0.70, [mp_w],
        meta={"consolidation": {"base_score": 0.70, "perspectives": [
            {"source": "wechat_mp", "channel_id": "mp-wire-r10", "channel_name": "Old Wire", "item_ids": [mp_w["memory_id"]]},
            {"source": "wechat_mp", "channel_id": "", "channel_name": "Old Wire"},
        ]}},
    )
    db.execute("UPDATE raw_items SET channel_name='New Wire' WHERE memory_id=?", (mp_w["memory_id"],))
    db.blacklist_channel("wechat_mp", "mp-wire-r10", "New Wire")
    db.link_event_items(ev_relink, [cool_w["memory_id"]])
    det_relink = db.get_event_detail(ev_relink, "owner@example.test")
    assert det_relink["meta"]["consolidation"]["perspectives"] == []
    assert det_relink["score"] == pytest.approx(0.70)
    assert select_probe_candidates(settings, db, notes, [db.rows("SELECT * FROM events WHERE memory_id=?", (ev_relink,))[0]]) == []

    # 4. P1 #4: Fully blocked legacy member under merged former_names cannot merge or set base_score=0.96
    db.execute("DELETE FROM channel_blacklist")
    tg_ren_blk = _ingest_raw(db, "tg_group", "tg-ren-r10", "207", moment, "星海量子新架构发布。", channel_name="New TG", extra={"tg_kind": "channel"})
    cool_base = _ingest_raw(db, "coolapk", "cool-base-r10", "208", moment, "星海量子新架构酷安短评。", channel_name="CoolBase")
    ev_low_cool = db.add_event("星海量子新架构", "摘要", 0.62, [cool_base, tg_ren_blk])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "coolapk", "channel_id": "cool-base-r10", "channel_name": "CoolBase", "item_id": cool_base["memory_id"]},
            {"source": "tg_group", "channel_id": "tg-ren-r10", "channel_name": "New TG", "former_names": ["Old TG"], "item_id": tg_ren_blk["memory_id"]},
        ], ensure_ascii=False), ev_low_cool),
    )
    ev_legacy_hi = db.add_event("星海量子新架构", "摘要", 0.96, [])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_name": "Old TG"}], ensure_ascii=False), ev_legacy_hi),
    )
    db.blacklist_channel("tg_group", "tg-ren-r10", "New TG")
    c_low = EventCandidate(ev_low_cool, "星海量子新架构", "摘要", (), 0.62, 0.62, [{"source": "coolapk", "channel_id": "cool-base-r10", "channel_name": "CoolBase", "item_id": cool_base["memory_id"]}], [cool_base], False, False, {}, moment.isoformat())
    c_leg = EventCandidate(ev_legacy_hi, "星海量子新架构", "摘要", (), 0.96, 0.96, [{"source": "tg_group", "channel_name": "Old TG"}], [], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([c_leg, c_low], "星海量子新架构", "摘要", ()), c_leg, [ev_low_cool]) is False
    assert db.rows("SELECT score FROM events WHERE memory_id=?", (ev_low_cool,))[0]["score"] == pytest.approx(0.62)

    # 5. P1 #5 + P2 #1 + P2 #6: Report overview excludes blocked story; archived report card drops blocked / keeps allowed cover
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    tg_rep_ok = _ingest_raw(db, "tg_group", "tg-rep-ok", "209", moment, "可见TG快讯正文", channel_name="VisibleTG", extra={"tg_kind": "channel"})
    tg_rep_bad = _ingest_raw(db, "tg_group", "tg-rep-bad", "210", moment, "被屏蔽TG违规正文", channel_name="BadTG", extra={"tg_kind": "channel"})
    mp_arch_blk = _ingest_raw(db, "wechat_mp", "mp-arch-blk", "211", moment, "无sources残留屏蔽公众号正文", channel_name="ArchBlkMP")
    mp_arch_ok = _ingest_raw(db, "wechat_mp", "mp-arch-ok", "212", moment, "保留封面图的允许公众号正文", channel_name="ArchOkMP")
    tg_mix = _ingest_raw(db, "tg_group", "tg-mix-r10", "213", moment, "混合来源普通TG内容", channel_name="MixTG", extra={"tg_kind": "channel"})
    mp_mix_hi = _ingest_raw(db, "wechat_mp", "mp-mix-hi", "214", moment, "混合来源高光WeChat内容", channel_name="MixMP", highlighted=True)

    ev_r_ok = db.add_event("保留TG报道", "保留摘要", 0.74, [tg_rep_ok])
    ev_r_bad = db.add_event("屏蔽TG报道", "被屏蔽摘要", 0.78, [tg_rep_bad])
    ev_r_arch_blk = db.add_event("残留空sources屏蔽报道", "摘要", 0.76, [mp_arch_blk])
    ev_r_arch_ok = db.add_event("允许保留封面图报道", "摘要", 0.76, [mp_arch_ok])
    ev_r_mix = db.add_event("混合归档降级报道", "摘要", 0.78, [tg_mix, mp_mix_hi])

    ok_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_r_ok,))[0], [tg_rep_ok])
    bad_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_r_bad,))[0], [tg_rep_bad])
    arch_blk_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_r_arch_blk,))[0], [mp_arch_blk])
    arch_ok_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_r_arch_ok,))[0], [mp_arch_ok])
    arch_ok_card["images"] = [{"media_id": "cover-keep-r10", "proxy_url": "/api/media/cover-keep-r10", "role": "cover"}]
    mix_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_r_mix,))[0], [tg_mix, mp_mix_hi])
    mix_card["tg_broadcast_only"] = False
    mix_card["highlighted"] = True

    rep_payload = {
        "headline": "早报",
        "overview": {
            "highlights": ["保留TG报道", "屏蔽TG报道"],
            "chat_digest_note": "包含屏蔽TG渠道摘要的群聊速览",
            "by_source": [{"source": "tg_group", "summary": "包含被屏蔽TG摘要", "top_titles": ["屏蔽TG报道", "保留TG报道"]}],
        },
        "events": [ok_card, bad_card, arch_blk_card, arch_ok_card, mix_card],
    }
    db.execute(
        "INSERT INTO reports VALUES (?,?,?,?,?)",
        (stable_id("report", "2026-12-03", "am"), "2026-12-03", "am", moment.isoformat(), json.dumps(rep_payload, ensure_ascii=False)),
    )

    # Remove mp_arch_blk sources & raw items (Direction A), remove mp_arch_ok raw item only (Direction B), remove mp_mix_hi raw items
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (ev_r_arch_blk,))
    db.execute("DELETE FROM raw_items WHERE memory_id IN (?,?,?)", (mp_arch_blk["memory_id"], mp_arch_ok["memory_id"], mp_mix_hi["memory_id"]))
    db.blacklist_channel("tg_group", "tg-rep-bad", "BadTG")
    db.blacklist_channel("wechat_mp", "mp-arch-blk", "ArchBlkMP")
    db.blacklist_channel("wechat_mp", "mp-mix-hi", "MixMP")

    client = TestClient(
        create_app(settings),
        base_url="https://radar.test",
        headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
    )
    api_rep = client.get("/api/reports/latest").json()[0]["content"]
    api_ids = {e["memory_id"] for e in api_rep["events"]}
    assert ev_r_bad not in api_ids and ev_r_arch_blk not in api_ids
    assert ev_r_ok in api_ids and ev_r_arch_ok in api_ids and ev_r_mix in api_ids
    assert "屏蔽TG报道" not in api_rep["overview"]["highlights"]
    assert "chat_digest_note" not in api_rep["overview"]
    tg_bucket = [b for b in api_rep["overview"]["by_source"] if b["source"] == "tg_group"][0]
    assert "屏蔽TG报道" not in tg_bucket["top_titles"] and "包含被屏蔽TG摘要" not in tg_bucket["summary"]
    arch_ok_res = [e for e in api_rep["events"] if e["memory_id"] == ev_r_arch_ok][0]
    assert [img["media_id"] for img in arch_ok_res["images"]] == ["cover-keep-r10"]
    mix_res = [e for e in api_rep["events"] if e["memory_id"] == ev_r_mix][0]
    assert mix_res["tg_broadcast_only"] is True
    assert mix_res["highlighted"] is False

    # P2 #6 Bilibili two-uploader snapshot: blocking original uploader clears stale up_name/up_mid/discovery_bucket
    bili_1 = _ingest_raw(db, "bilibili", "up-1", "215", moment, "第一个UP视频", channel_name="BlockedUP", url="https://bilibili.com/video/BV111", extra={"up_mid": 111, "up_name": "BlockedUP", "discovery_bucket": "popular"})
    bili_2 = _ingest_raw(db, "bilibili", "up-2", "216", moment, "第二个UP视频", channel_name="AllowedUP", url="https://bilibili.com/video/BV222", extra={"up_mid": 222, "up_name": "AllowedUP"})
    db.blacklist_channel("bilibili", "up-1", "BlockedUP")
    ev_bili_mix = db.add_event("双UP视频事件", "摘要", 0.74, [bili_1, bili_2])
    bili_snap = {**db.rows("SELECT * FROM events WHERE memory_id=?", (ev_bili_mix,))[0], "up_mid": 111, "up_name": "BlockedUP", "discovery_bucket": "popular"}
    bili_card = digest.hydrate_report_event(bili_snap, [], blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()))
    assert bili_card["up_mid"] is None and bili_card["up_name"] == "AllowedUP" and bili_card["discovery_bucket"] == ""

    # 6. P2 #2 + P2 #3: Archived deduped forward keeps disposition='deduped'; _verify_cluster_llm & _member_evidence exclude deduped perspective
    cool_d = _ingest_raw(db, "coolapk", "cool-d2", "217", moment, "开源协议更新公告。", channel_name="CoolD")
    tg_fwd = _ingest_raw(db, "tg_group", "tg-fwd-d2", "218", moment, "转发开源协议更新公告。", channel_name="FwdTG", extra={"tg_kind": "channel"})
    mp_blk_d2 = _ingest_raw(db, "wechat_mp", "mp-blk-d2", "219", moment, "屏蔽第三源。", channel_name="BlkMPD2")
    db.mark_reviewed([tg_fwd["memory_id"]], "deduped")
    ev_d2 = db.add_event(
        "协议更新", "摘要", 0.70, [cool_d, tg_fwd, mp_blk_d2],
        meta={"consolidation": {
            "base_score": 0.70,
            "perspectives": [{"source": "tg_group", "channel_id": "tg-fwd-d2", "channel_name": "FwdTG", "title": "补贴4200万元", "summary": "唯一补贴4200万元方案", "key_points": []}],
            "verification": {"consensus": ["已达共识"], "single_source": [], "conflicts": [{"point": "条款", "positions": [{"source": "CoolD", "stance": "A"}, {"source": "FwdTG", "stance": "B"}, {"source": "BlkMPD2", "stance": "C"}]}]},
        }},
    )
    db.blacklist_channel("wechat_mp", "mp-blk-d2", "BlkMPD2")
    db.execute("UPDATE raw_items SET status='archived' WHERE memory_id=?", (tg_fwd["memory_id"],))
    det_d2 = db.get_event_detail(ev_d2, "owner@example.test")
    assert det_d2["meta"]["consolidation"].get("verification") is None

    c_fwd = EventCandidate("ev-fwd", "开源协议", "公告摘要", (), 0.70, 0.70, [{"source": "tg_group", "channel_id": "tg-fwd-d2", "channel_name": "FwdTG", "item_id": tg_fwd["memory_id"]}], [tg_fwd], False, False, {
        "consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "tg-fwd-d2", "channel_name": "FwdTG", "summary": "独家补贴4200万元", "title": "独家补贴4200万元", "key_points": []}]}
    }, moment.isoformat())
    c_pub = EventCandidate("ev-pub", "开源协议", "公告摘要", (), 0.70, 0.70, [{"source": "coolapk", "channel_id": "cool-d2", "channel_name": "CoolD", "item_id": cool_d["memory_id"]}], [cool_d], False, False, {}, moment.isoformat())
    cap_an = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), lambda body: {
        "finish_reason": "stop",
        "message": {"content": json.dumps({
            "groups": [{"event_ids": ["E1", "E2"], "title": "开源协议更新公告", "summary": "双方确认开源协议更新公告。", "key_points": [], "entities": [],
                        "verification": {"consensus": ["独家补贴4200万元"], "single_source": [], "conflicts": []}}]
        }, ensure_ascii=False)},
    })
    res_groups = _verify_cluster_llm(cap_an, [c_pub, c_fwd], "", False, deduped_item_ids={tg_fwd["memory_id"]})
    assert res_groups == [] or not res_groups[0].verification

    # 7. P2 #4 + P2 #7: Name-only chat_channels kept on hydrate & refresh; itemless valid base_score scores identically everywhere
    db.execute("DELETE FROM channel_blacklist")
    tg_c4 = _ingest_raw(db, "tg_group", "tg-c4-only", "220", moment, "TG快讯正文。", channel_name="TGOnly", extra={"tg_kind": "channel"})
    ev_name_chat = db.add_event(
        "匿名群聊保留", "摘要", 0.70, [tg_c4],
        meta={"consolidation": {"base_score": 0.70}, "chat_channels": [{"source": "qq_group", "channel_id": "", "channel_name": "极客讨论群", "tier": "normal"}]},
    )
    chat_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_name_chat,))[0]
    hydrated_chat = digest.hydrate_report_event(chat_row, [tg_c4], blocked_channels=blocked_channel_matcher([]))
    assert any(c["source"] == "qq_group" and c["channel_name"] == "极客讨论群" for c in hydrated_chat["chat_channels"])
    assert hydrated_chat["score"] == pytest.approx(0.73)
    digest._refresh_report_analysis(db, [hydrated_chat], blocked_channel_matcher([]))
    assert hydrated_chat["score"] == pytest.approx(0.73)
    assert hydrated_chat["meta"]["consolidation"]["distinct_sources"] == 2

    ev_itemless = db.add_event(
        "无归因基础分对齐", "摘要", 0.75, [],
        meta={"consolidation": {"base_score": 0.75, "corroboration_bonus": 0.06}},
    )
    db.execute("UPDATE events SET score=0.81 WHERE memory_id=?", (ev_itemless,))
    assert db.get_event_detail(ev_itemless, "owner@example.test")["score"] == pytest.approx(0.75)
    itemless_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_itemless,))[0], [], blocked_channels=blocked_channel_matcher([]))
    assert itemless_card["score"] == pytest.approx(0.75)
    assert itemless_card["source_summary"]["corroboration_bonus"] == 0.0
    itemless_card["score"] = 0.81
    itemless_card["meta"]["consolidation"]["corroboration_bonus"] = 0.06
    digest._refresh_report_analysis(db, [itemless_card], blocked_channel_matcher([]))
    assert itemless_card["score"] == pytest.approx(0.75)
    assert itemless_card["source_summary"]["corroboration_bonus"] == 0.0

    # 8. P2 #5 + P2 #8 + P2 #11: Saved high tier respected when channel_tiers empty; XHS case variants collapse; chat_channels blocked & in-flight blacklisting stop probe
    tg_saved_hi = _ingest_raw(db, "tg_group", "tg-saved-hi", "221", moment, "保存High权重TG消息", channel_name="SavedHiTG", extra={"tg_kind": "channel"})
    ev_saved_hi = db.add_event("保存High事件", "摘要", 0.74, [tg_saved_hi])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([{"source": "tg_group", "channel_id": "tg-saved-hi", "channel_name": "SavedHiTG", "tier": "high", "item_id": tg_saved_hi["memory_id"]}], ensure_ascii=False), ev_saved_hi))
    hi_row = db.rows("SELECT * FROM events WHERE memory_id=?", (ev_saved_hi,))[0]
    assert select_probe_candidates(settings, db, notes, [hi_row])
    assert _load_events(db, [hi_row])[ev_saved_hi].tg_broadcast_only is False

    x1 = _ingest_raw(db, "xiaohongshu", "search:CAFÉ", "222", moment, "咖啡评测1")
    x2 = _ingest_raw(db, "xiaohongshu", "search:Café", "223", moment, "咖啡评测2")
    x3 = _ingest_raw(db, "xiaohongshu", "search:café", "224", moment, "咖啡评测3")
    ev_xhs_case = db.add_event("XHS大小写折叠", "摘要", 0.70, [x1, x2, x3])
    assert event_corroboration([x1, x2, x3], 0.70)[0] == pytest.approx(0.70)
    assert select_probe_candidates(settings, db, notes, [db.rows("SELECT * FROM events WHERE memory_id=?", (ev_xhs_case,))[0]]) == []

    ev_meta_chat_blk = db.add_event("仅meta群聊屏蔽", "摘要", 0.90, [], meta={"chat_channels": [{"source": "qq_group", "channel_id": "qq-m-blk", "channel_name": "BlkMetaQQ"}]})
    db.blacklist_channel("qq_group", "qq-m-blk", "BlkMetaQQ")
    with patch("app.search.probe.WebSearchRouter") as mock_router:
        assert probe_event(settings, db, notes, an_plain, ev_meta_chat_blk, trigger="manual") is None
        mock_router.assert_not_called()

    tg_inflight = _ingest_raw(db, "tg_group", "tg-inflight", "225", moment, "检索期间拉黑高优", channel_name="InflightTG", highlighted=True, extra={"tg_kind": "channel"})
    ev_inflight = db.add_event("检索期间被拉黑", "摘要", 0.85, [tg_inflight])
    def _blacklist_during_search(*_a, **_kw):
        db.blacklist_channel("tg_group", "tg-inflight", "InflightTG")
        return []
    with patch("app.search.probe.WebSearchRouter") as mock_router:
        mock_router.return_value.search.side_effect = _blacklist_during_search
        assert probe_event(settings, db, notes, an_plain, ev_inflight, trigger="auto") is None
    assert json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_inflight,))[0]["meta_json"]).get("probe") is None

    # 9. P2 #9 + P2 #10: $50M vs €50M, 5万元 vs 5元, max(cpu_load) < vs > baseline, long company role swap, & offline consolidation conflict preservation
    base_ts = "2026-12-03T10:00:00+00:00"
    for left, right in [
        ("Cloud infrastructure startup completed $50M funding round yesterday.", "Cloud infrastructure startup completed €50M funding round yesterday."),
        ("该工具包官方商城定价为5万元年度授权版本公告通知。", "该工具包官方商城定价为5元年度授权版本公告通知。"),
        ("线上容器监控告警策略明确设定 max(cpu_load) < baseline 才会触发扩容。", "线上容器监控告警策略明确设定 max(cpu_load) > baseline 才会触发扩容。"),
        ("星海互联云计算科技有限公司宣布正式全资收购未来矩阵人工智能研发中心有限公司。", "未来矩阵人工智能研发中心有限公司宣布正式全资收购星海互联云计算科技有限公司。"),
    ]:
        kept_r10, folded_r10 = dedup_tg_broadcast_rows([
            {"memory_id": "r10a", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": left, "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
            {"memory_id": "r10b", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": right, "url": "", "timestamp": base_ts, "extra": {"tg_kind": "channel"}},
        ])
        assert len(kept_r10) == 2 and folded_r10 == {}

    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    usd_item = _ingest_raw(db, "coolapk", "cool-usd", "226", moment, "Acme raised $50 million in Series B financing today.")
    eur_item = _ingest_raw(db, "wechat_mp", "mp-eur", "227", moment, "Acme raised €50 million in Series B financing today.")
    db.add_event("Acme Series B financing", "Acme raised $50 million in Series B financing today.", 0.72, [usd_item])
    db.add_event("Acme Series B financing", "Acme raised €50 million in Series B financing today.", 0.72, [eur_item], event_key="eur-ver")
    res_cur = consolidate_events(_config(settings, MAGPIE_API_KEY=""), db, an_plain, db.rows("SELECT * FROM events WHERE status='active'"))
    assert res_cur["absorbed_events"] == 0


def test_round11_audit_regressions(settings, db):
    from fastapi.testclient import TestClient

    from app.db import filter_blocked_attribution
    from app.main import create_app
    from app.pipeline.consolidate import (EventCandidate, ResolvedGroup, _is_deduped_perspective, _merge_group,
                                          has_conflicting_scaled_amounts, prune_blocked_consolidation)

    notes = MarkdownStore(settings.root / "topics", db)
    moment = datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc)
    recent_moment = datetime.now(timezone.utc) - timedelta(hours=1)
    an_plain = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), None)

    # 1. P1 #1 + P1 #4: Blocked meta.chat_channels excluded in consolidate; _merge_group rechecks live DB & prunes single_source
    cool_ok = _ingest_raw(db, "coolapk", "cool-r11", "301", moment, "星炬架构发布详情与基准测试。", channel_name="CoolDesk")
    ev_chat_blk = db.add_event(
        "星炬架构发布", "星炬架构发布详情与基准测试。", 0.96, [],
        meta={"chat_channels": [{"source": "qq_group", "channel_id": "qq-r11-blk", "channel_name": "BlkChat"}]},
    )
    ev_cool_r11 = db.add_event("星炬架构发布", "星炬架构发布详情与基准测试。", 0.61, [cool_ok])
    db.blacklist_channel("qq_group", "qq-r11-blk", "BlkChat")
    assert consolidate_events(settings, db, an_plain, db.rows("SELECT * FROM events WHERE status='active'"))["absorbed_events"] == 0
    assert db.rows("SELECT status, score FROM events WHERE memory_id=?", (ev_cool_r11,))[0]["score"] == pytest.approx(0.61)

    mp_src_ok = _ingest_raw(db, "wechat_mp", "mp-r11-ok", "302", moment, "星炬发布第二来源详评。", channel_name="OkMP")
    tg_src_ren = _ingest_raw(db, "tg_group", "tg-r11-ren", "303", moment, "星炬发布第三来源快讯。", channel_name="NewR11TG", extra={"tg_kind": "channel"})
    ev_merge_a = db.add_event("星炬合并修剪", "摘要", 0.72, [cool_ok, tg_src_ren])
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "coolapk", "channel_id": "cool-r11", "channel_name": "CoolDesk", "item_id": cool_ok["memory_id"]},
            {"source": "tg_group", "channel_id": "tg-r11-ren", "channel_name": "NewR11TG", "former_names": ["OldR11TG"], "item_id": tg_src_ren["memory_id"]},
        ], ensure_ascii=False), ev_merge_a),
    )
    ev_merge_b = db.add_event("星炬合并修剪", "摘要", 0.72, [mp_src_ok], event_key="merge-b")
    cand_a = EventCandidate(ev_merge_a, "星炬合并修剪", "摘要", (), 0.72, 0.72, [{"source": "coolapk", "channel_id": "cool-r11", "channel_name": "CoolDesk", "item_id": cool_ok["memory_id"]}], [cool_ok], False, False, {}, moment.isoformat())
    cand_b = EventCandidate(ev_merge_b, "星炬合并修剪", "摘要", (), 0.72, 0.72, json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_merge_b,))[0]["sources"]), [mp_src_ok], False, False, {}, moment.isoformat())
    db.blacklist_channel("tg_group", "tg-r11-ren", "NewR11TG")
    grp_r11 = ResolvedGroup(
        [cand_a, cand_b], "星炬合并修剪", "摘要", (),
        verification={"consensus": [], "single_source": [{"source": "OldR11TG", "claim": "独家旧闻"}, {"source": "OkMP", "claim": "有效结论"}], "conflicts": []},
    )
    assert _merge_group(db, grp_r11, cand_a, [ev_merge_b]) is True
    assert db.get_event_detail(ev_merge_a, "owner@example.test")["meta"]["consolidation"]["verification"]["single_source"] == [{"source": "OkMP", "claim": "有效结论"}]

    # 2. P1 #2 + P1 #5 + P2 #1: Report API strips stale chat_channels, keeps former_names/item_id on saved report, drops blocked cover & updates overview
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    blk_mp = _ingest_raw(db, "wechat_mp", "mp-r11-blk", "304", moment, "黑名单公众号正文。", channel_name="BlkMP11")
    blk_tg = _ingest_raw(db, "tg_group", "tg-r11-blk", "305", moment, "黑名单TG正文。", channel_name="BlkTG11", extra={"tg_kind": "channel"})
    ren_tg = _ingest_raw(db, "tg_group", "tg-r11-snap-ren", "306", moment, "改名快照频道正文。", channel_name="OldSnapTG", url="https://t.me/oldsnap/1", extra={"tg_kind": "channel"})
    bili_rem = _ingest_raw(db, "bilibili", "bili-r11-blk", "307", moment, "黑名单B站视频", channel_name="BlkBili", url="https://bilibili.com/video/BV999", extra={"up_mid": 999, "up_name": "BlkBili"})
    ok_mp = _ingest_raw(db, "wechat_mp", "mp-r11-surv", "308", moment, "保留公众号正文。", channel_name="SurvMP")
    ok_tg = _ingest_raw(db, "tg_group", "tg-r11-surv", "309", moment, "保留TG正文。", channel_name="SurvTG", extra={"tg_kind": "channel"})

    ev_stale_chat = db.add_event("仅剩黑名单WeChat", "摘要", 0.78, [blk_mp])
    ev_mix_cov = db.add_event("混合封面撤回测试", "摘要", 0.78, [bili_rem, ok_mp])
    ev_mix_over = db.add_event("混合概览刷新测试", "混合有效TG内容", 0.76, [blk_tg, ok_tg])
    ev_snap_only = db.add_event("独立报告快照改名测试", "摘要", 0.75, [ren_tg])
    db.execute("UPDATE raw_items SET channel_name='NewSnapTG' WHERE memory_id=?", (ren_tg["memory_id"],))
    db.link_event_items(ev_snap_only, [ok_mp["memory_id"]])

    stale_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_stale_chat,))[0], [blk_mp])
    stale_card["chat_channels"] = [{"source": "tg_group", "channel_id": "tg-r11-surv", "channel_name": "SurvTG", "tier": "normal"}]
    mix_cov_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_mix_cov,))[0], [bili_rem, ok_mp])
    mix_cov_card["images"] = [{"media_id": "bili-secret-cover", "proxy_url": "/api/media/bili-secret-cover", "role": "cover"}]
    mix_over_card = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_mix_over,))[0], [blk_tg, ok_tg])
    snap_ren_card = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_snap_only,))[0],
        db.event_items([ev_snap_only], full=False)[ev_snap_only],
    )
    snap_ren_card["sources"].append({"source": "tg_group", "channel_id": "", "channel_name": "OldSnapTG", "url": "https://oldsnap.example/secret"})
    snap_ren_card["source"] = "tg_group"

    # Persist card-only snapshot row with no event row in DB for ev_snap_only, delete ev_snap_only row to test pure report fallback
    assert any("OldSnapTG" in s.get("former_names", []) for s in snap_ren_card["meta"].get("source_former_names", []))
    db.execute("DELETE FROM events WHERE memory_id=?", (ev_snap_only,))
    db.execute("DELETE FROM raw_items WHERE memory_id=?", (bili_rem["memory_id"],))
    db.blacklist_channel("wechat_mp", "mp-r11-blk", "BlkMP11")
    db.blacklist_channel("tg_group", "tg-r11-blk", "BlkTG11")
    db.blacklist_channel("bilibili", "bili-r11-blk", "BlkBili")
    db.blacklist_channel("tg_group", "tg-r11-snap-ren", "NewSnapTG")
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([{"source": "wechat_mp", "channel_id": "mp-r11-blk", "channel_name": "BlkMP11", "item_id": blk_mp["memory_id"]}], ensure_ascii=False), ev_stale_chat))

    rep_r11 = {
        "headline": "早报",
        "overview": {"highlights": ["仅剩黑名单WeChat", "混合概览刷新测试"], "chat_digest_note": "包含BlkTG11的群聊摘要"},
        "events": [stale_card, mix_cov_card, mix_over_card, snap_ren_card],
    }
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (stable_id("report", "2026-12-03", "r11"), "2026-12-03", "am", moment.isoformat(), json.dumps(rep_r11, ensure_ascii=False)))
    client = TestClient(
        create_app(settings),
        base_url="https://radar.test",
        headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
    )
    rep_res = client.get(f"/api/reports/{stable_id('report', '2026-12-03', 'r11')}").json()["content"]
    by_id = {e["memory_id"]: e for e in rep_res["events"]}
    assert ev_stale_chat not in by_id
    assert by_id[ev_mix_cov]["images"] == []
    assert "chat_digest_note" not in rep_res["overview"]
    assert "仅剩黑名单WeChat" not in rep_res["overview"]["highlights"]
    assert all(s.get("url") != "https://oldsnap.example/secret" for s in by_id[ev_snap_only]["sources"])

    # 3. P1 #3: ID-less source matching blocked perspective item_ids dropped; ID-less live-item perspective preserved; tab-only channel_id not blocking former_names
    bm_r11 = blocked_channel_matcher([{"source": "wechat_mp", "channel_id": "mp-blk-p", "channel_name": "SharedDesk"}])
    e_s, _, e_p, _, _ = filter_blocked_attribution(
        [{"source": "wechat_mp", "channel_id": "", "channel_name": "Arch", "item_id": "blk-p-iid", "url": "https://blk.example/u"}],
        [
            {"memory_id": "ok-p-iid", "source": "wechat_mp", "channel_id": "mp-ok-p", "channel_name": "SharedDesk"},
            {"memory_id": "blk-r-tab", "source": "tg_group", "channel_id": "\t", "channel_name": "TabBlk", "former_names": ["OldTabBlk"]},
        ],
        [
            {"source": "wechat_mp", "channel_id": "mp-blk-p", "channel_name": "BlockedP", "item_ids": ["blk-p-iid"]},
            {"source": "wechat_mp", "channel_id": "", "channel_name": "SharedDesk", "item_ids": ["ok-p-iid"]},
        ],
        bm_r11,
    )
    assert e_s == []
    assert any(p.get("item_ids") == ["ok-p-iid"] for p in e_p)

    # 4. P2 #2 + P2 #3a: Deduped name-only perspective resolved on ID source; XHS Straße & STRASSE collapse to 1 in prune_blocked_consolidation
    c_m = EventCandidate("ev-m", "主题", "摘要", (), 0.72, 0.72, [{"source": "tg_group", "channel_id": "tg-f1", "channel_name": "FwdCh", "item_id": "i-dedup"}], [], False, False, {}, moment.isoformat())
    assert _is_deduped_perspective({"source": "tg_group", "channel_id": "", "channel_name": "FwdCh"}, c_m, {"i-dedup"}) is True
    pruned_xhs = prune_blocked_consolidation(
        {"consolidation": {"verification": {"consensus": ["不应共识"], "single_source": [], "conflicts": []}}},
        [{"source": "tg_group", "channel_id": "tg-b", "channel_name": "BlkTG"}],
        [
            {"source": "xiaohongshu", "channel_id": "search:Straße", "channel_name": "Cafe1"},
            {"source": "xiaohongshu", "channel_id": "search:STRASSE", "channel_name": "Cafe2"},
        ],
    )
    assert pruned_xhs["consolidation"].get("verification") is None

    # 5. P2 #4 + P2 #5 + P2 #6: Probe drops in-flight blocked chat highlight & stale pin; meta.chat_channels consistent & sanitized; itemless stale coverage rejected
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    loc_chat = _ingest_raw(db, "tg_group", "tg-loc-blk", "310", recent_moment, "星澜量子芯片散热测试实拍详情公布。", channel_name="LocBlk")
    pub_main = _ingest_raw(db, "coolapk", "cool-main-11", "311", recent_moment, "星澜量子芯片正式发布公告。", channel_name="MainCool")
    tid_11 = stable_id("topic", "r11-pin")
    notes.write(tid_11, "topics", "星澜芯片", "", "Body", slug="r11-pin", extra_meta={"pinned": True})
    ev_inf11 = db.add_event("星澜量子芯片发布", "星澜量子芯片正式发布公告。", 0.72, [pub_main], meta={"story_link": {"topic_id": tid_11, "topic_slug": "r11-pin"}})
    def _search_and_blacklist(*_a, **_kw):
        db.blacklist_channel("tg_group", "tg-loc-blk", "LocBlk")
        notes.write(tid_11, "topics", "星澜芯片", "", "Body", slug="r11-pin", extra_meta={"pinned": False})
        return []
    with patch("app.search.probe.WebSearchRouter") as mr:
        mr.return_value.search.side_effect = _search_and_blacklist
        res_inf = probe_event(settings, db, notes, an_plain, ev_inf11, trigger="auto")
    assert res_inf and res_inf["chat_highlights"] == [] and res_inf["counts"]["local_chat"] == 0

    db.execute("DELETE FROM channel_blacklist")
    tg_m11 = _ingest_raw(db, "tg_group", "tg-m11", "312", moment, "TG消息", channel_name="TGM11", extra={"tg_kind": "channel"})
    ev_mchat = db.add_event("Meta群聊测试", "摘要", 0.70, [tg_m11], meta={"consolidation": {"base_score": 0.70}, "chat_channels": [{"source": "qq_group", "channel_id": "qq-m11", "channel_name": "MetaQQ"}]})
    assert db.get_event_detail(ev_mchat, "owner@example.test")["score"] == pytest.approx(0.73)
    db.blacklist_channel("qq_group", "qq-m11", "MetaQQ")
    det_mchat = db.get_event_detail(ev_mchat, "owner@example.test")
    assert det_mchat["score"] == pytest.approx(0.70) and det_mchat["meta"]["chat_channels"] == []
    h_mchat = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_mchat,))[0], [tg_m11], blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()))
    assert h_mchat["meta"]["chat_channels"] == [] and h_mchat["score"] == pytest.approx(0.70)

    ev_stale_low = db.add_event("无归因低分", "摘要", 0.71, [], meta={"consolidation": {"base_score": 0.68, "distinct_sources": 2}})
    assert select_probe_candidates(settings, db, notes, [db.rows("SELECT * FROM events WHERE memory_id=?", (ev_stale_low,))[0]]) == []
    ev_stale_zero = db.add_event("零奖励非零计数", "摘要", 0.70, [], meta={"consolidation": {"base_score": 0.70, "corroboration_bonus": 0.0, "distinct_channels": 2, "distinct_sources": 1}})
    hz = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (ev_stale_zero,))[0], [], blocked_channels=blocked_channel_matcher([]))
    assert hz["meta"]["consolidation"]["distinct_channels"] == 0 and hz["meta"]["consolidation"]["distinct_sources"] == 0

    # 6. P2 #7 + P2 #8: Stripped ID/high tier across stages; saved high TG protected in consolidation; 50M vs 50B separated & repeated $50M merges
    kept_ws, folded_ws = dedup_tg_broadcast_rows(
        [
            {"memory_id": "ws1", "source": "tg_group", "channel_id": "\thi-ws\t", "channel_name": "HiWS", "content": "星港发布全新量子调度系统并正式开放全平台测试通道。", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
            {"memory_id": "ws2", "source": "tg_group", "channel_id": "norm-ws", "channel_name": "NormWS", "content": "星港发布全新量子调度系统并正式开放全平台测试通道。", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        ],
        channel_tiers={("tg_group", "hi-ws"): "high"},
    )
    assert len(kept_ws) == 1 and kept_ws[0]["memory_id"] == "ws1" and "ws2" in folded_ws.get("ws1", [])

    kept_mb, folded_mb = dedup_tg_broadcast_rows([
        {"memory_id": "mb1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Quantum startup announced 50M valuation jump today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "mb2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Quantum startup announced 50B valuation jump today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_mb) == 2 and folded_mb == {}
    assert has_conflicting_scaled_amounts("Acme $50M round\nAcme closed $50M round", "Acme $50M financing") is False

    tg_saved_hi11 = _ingest_raw(db, "tg_group", "tg-hi-s11", "313", moment, "Quantum startup $50M funding closed round today.", channel_name="HiSavedTG", extra={"tg_kind": "channel"})
    tg_ord11 = _ingest_raw(db, "tg_group", "tg-ord-11", "314", moment, "Quantum startup $50M funding closed round today.", channel_name="OrdTG", extra={"tg_kind": "channel"})
    ev_ord11 = db.add_event("Quantum $50M funding", "Quantum startup $50M funding closed round today.", 0.60, [tg_ord11])
    ev_hi11 = db.add_event("Quantum $50M funding", "Quantum startup $50M funding closed round today.", 0.90, [tg_saved_hi11], event_key="hi-ver")
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([{"source": "tg_group", "channel_id": "tg-hi-s11", "channel_name": "HiSavedTG", "tier": "high", "item_id": tg_saved_hi11["memory_id"]}], ensure_ascii=False), ev_hi11))
    res_hi11 = consolidate_events(_config(settings, MAGPIE_API_KEY=""), db, an_plain, db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (ev_ord11, ev_hi11)))
    assert res_hi11["absorbed_events"] == 1
    assert db.rows("SELECT status FROM events WHERE memory_id=?", (ev_hi11,))[0]["status"] == "active"


def test_round12_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient
    from app.db import blocked_channel_matcher, filter_blocked_attribution
    from app.main import create_app
    from app.memory.markdown_store import MarkdownStore
    from app.memory.topics import link_events_to_topics
    from app.pipeline.analyze import Analysis, Analyzer
    from app.pipeline.chat_distill import build_map_batches, order_chat_event_members
    from app.pipeline.consolidate import consolidate_events, extract_consolidation_blocks
    from app.search.local import salvage_local_evidence
    from app.search.probe import probe_event, select_probe_candidates

    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    recent_moment = datetime.now(timezone.utc) - timedelta(hours=1)
    notes = MarkdownStore(settings.memory, db)
    an_plain = Analyzer(_config(settings, MAGPIE_API_KEY=""), None)

    def _ingest_idless(source, message_id, ts, content, *, channel_name, url="", extra=None):
        row = _ingest_raw(
            db, source, f"tmp-{message_id}", message_id, ts, content,
            channel_name=channel_name, url=url, extra=extra,
        )
        db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (row["memory_id"],))
        row["channel_id"] = ""
        return row

    # 1. P1 #1: ID-less TG item tied to blocked channel only via stored perspective item_ids
    # stays hidden in get_event_detail, salvage_local_evidence, consolidate_events, and --reanalyze-recent.
    idless_tg = _ingest_idless(
        "tg_group", "r12-1", recent_moment,
        "深海测试关键词 HiddenPerspOmega OnlyInBlockedIdless 与未带ID匿名频道传闻细节。", channel_name="匿名别名",
        url="https://t.me/hidden_p1/1", extra={"tg_kind": "channel"},
    )
    allowed_qq = _ingest_raw(
        db, "qq_group", "qq-ok-12", "r12-2", recent_moment,
        "深海测试关键词 HiddenPerspOmega QQ 实测正常。", channel_name="合规QQ群",
    )
    ev_mix12 = db.add_event(
        "天枢Omega协议正式发布实测稳定", "天枢Omega协议正式发布，QQ实测运行稳定正常。", 0.78, [allowed_qq, idless_tg],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "tg-blk-p1", "channel_name": "屏蔽TG主号",
            "item_ids": [idless_tg["memory_id"]], "title": "屏蔽视角", "summary": "屏蔽内容",
        }]}},
    )
    peer_ev12 = db.add_event(
        "天枢Omega协议正式发布实测稳定", "天枢Omega协议正式发布，QQ实测运行稳定正常。", 0.72,
        [_ingest_raw(db, "wechat_mp", "mp-ok-12", "r12-3", recent_moment, "天枢Omega协议正式发布，QQ实测运行稳定正常。", channel_name="合规MP")],
    )
    db.blacklist_channel("tg_group", "tg-blk-p1", "屏蔽TG主号")

    det12 = db.get_event_detail(ev_mix12, "owner@example.test")
    assert [i["memory_id"] for i in det12["items"]] == [allowed_qq["memory_id"]]
    assert salvage_local_evidence(db, ["OnlyInBlockedIdless"]) == []
    assert [e.item_id for e in salvage_local_evidence(db, ["HiddenPerspOmega"])] == [allowed_qq["memory_id"]]

    # Consolidate with peer: ID-less blocked item must NOT resurface.
    con_res12 = consolidate_events(
        _config(settings, MAGPIE_API_KEY=""), db, an_plain,
        db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (ev_mix12, peer_ev12)),
    )
    assert con_res12["merged_groups"] >= 1
    det12_after_con = db.get_event_detail(ev_mix12, "owner@example.test")
    assert idless_tg["memory_id"] not in {i["memory_id"] for i in det12_after_con["items"]}

    # --reanalyze-recent must exclude it from analyzer and detach before clearing $.consolidation.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    idless_tg2 = _ingest_idless(
        "tg_group", "r12-4", moment,
        "ReanalyzeHiddenX 匿名频道待重分析谣言。", channel_name="匿名别名2",
        url="https://t.me/hidden_p1b/2", extra={"tg_kind": "channel"},
    )
    allowed_qq2 = _ingest_raw(
        db, "qq_group", "qq-ok-12b", "r12-5", moment,
        "ReanalyzeHiddenX QQ 合规条目。", channel_name="合规QQ2",
    )
    ev_re12 = db.add_event(
        "重分析合规标题", "重分析合规摘要。", 0.78, [allowed_qq2, idless_tg2],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "tg-blk-p1b", "channel_name": "屏蔽TG主号2",
            "item_ids": [idless_tg2["memory_id"]],
        }]}},
    )
    db.blacklist_channel("tg_group", "tg-blk-p1b", "屏蔽TG主号2")
    re_groups12 = list(digest._recent_analysis_groups(db, [allowed_qq2, idless_tg2]))
    matched_re12 = [(ev, m, eid) for ev, m, eid in re_groups12 if eid == ev_re12]
    assert len(matched_re12) == 1
    assert [r["memory_id"] for r in matched_re12[0][0]] == [allowed_qq2["memory_id"]]
    seen_re_inputs: list[list[str]] = []
    monkeypatch.setattr(
        Analyzer, "analyze_batch",
        lambda _s, grps, _r: [
            seen_re_inputs.append([r["memory_id"] for r in grp]) or Analysis("重分析新标题", "重分析新摘要", 0.78)
            for grp in grps
        ],
    )
    digest._reanalyze_groups(db, an_plain, "", matched_re12, reset_analysis_metadata=True)
    assert seen_re_inputs == [[allowed_qq2["memory_id"]]]
    det_after_re = db.get_event_detail(ev_re12, "owner@example.test")
    assert [i["memory_id"] for i in det_after_re["items"]] == [allowed_qq2["memory_id"]]

    # 2. P1 #2: Legacy former-name raw item blocked & mixed-item ID-less perspective preserves allowed item.
    db.execute("DELETE FROM channel_blacklist")
    db.blacklist_channel("tg_group", "blk-ren-12", "现用名12")
    legacy_raw = {
        "memory_id": "raw-leg-12", "source": "tg_group", "channel_id": "",
        "channel_name": "曾用名12", "url": "https://t.me/blk_ren_12/9", "timestamp": moment.isoformat(),
    }
    saved_former_12 = [{
        "source": "tg_group", "channel_id": "blk-ren-12", "channel_name": "现用名12",
        "former_names": ["曾用名12"], "url": "https://t.me/blk_ren_12/9", "timestamp": moment.isoformat(),
    }]
    es12, ei12, _, _, eb12 = filter_blocked_attribution(
        [{"source": "tg_group", "channel_id": "", "channel_name": "曾用名12", "url": "https://t.me/blk_ren_12/9", "item_id": "raw-leg-12"}],
        [legacy_raw], [], blocked_channel_matcher(db.list_blacklisted_channels()),
        saved_sources=saved_former_12,
    )
    assert es12 == [] and ei12 == [] and eb12

    allow_item12 = {"memory_id": "allow-p2b", "source": "qq_group", "channel_id": "allow-qq-p2b", "channel_name": "允许QQ"}
    blk_item12 = {"memory_id": "blk-p2b", "source": "tg_group", "channel_id": "blk-ren-12", "channel_name": "现用名12"}
    es_mix, ei_mix, ep_mix, _, _ = filter_blocked_attribution(
        [{"source": "qq_group", "channel_id": "allow-qq-p2b", "channel_name": "允许QQ", "item_id": "allow-p2b"},
         {"source": "tg_group", "channel_id": "blk-ren-12", "channel_name": "现用名12", "item_id": "blk-p2b"}],
        [allow_item12, blk_item12],
        [{"source": "tg_group", "channel_id": "", "channel_name": "MixedPersp", "item_ids": ["allow-p2b", "blk-p2b"]}],
        blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert [s["item_id"] for s in es_mix] == ["allow-p2b"]
    assert [i["memory_id"] for i in ei_mix] == ["allow-p2b"]
    assert ep_mix == []

    # 3. P1 #3 & P1 #4: _refresh_report_analysis retains source_former_names; _report_chat_fields excludes blocked former event name;
    # and late blacklist during topic linking / probing drops card from final digest & Markdown.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    ren_item = _ingest_raw(db, "tg_group", "ren-ch-12", "r12-6", moment, "更名频道测试新闻内容详情。", channel_name="旧名频道12", url="https://t.me/ren_ch_12/1", extra={"tg_kind": "channel"})
    ev_ren12 = db.add_event("更名新闻12", "更名新闻摘要12。", 0.85, [ren_item])
    # Simulate channel rename before digest generation
    db.execute("UPDATE raw_items SET channel_name='新名频道12' WHERE memory_id=?", (ren_item["memory_id"],))
    late_blk_item = _ingest_raw(db, "wechat_mp", "late-mp-12", "r12-7", moment, "主题联动阶段被拉黑的事件。", channel_name="迟到拉黑MP")
    db.add_event("迟到拉黑事件", "迟到拉黑摘要。", 0.85, [late_blk_item])

    def _link_and_blacklist(settings_arg, db_arg, *_a, **_kw):
        db_arg.blacklist_channel("wechat_mp", "late-mp-12", "迟到拉黑MP")

    monkeypatch.setattr(digest, "link_events_to_topics", _link_and_blacklist)
    res12 = digest._digest(
        _config(settings, MAGPIE_API_KEY="", CONSOLIDATE_ENABLED="false", TOPIC_LINK_ENABLED="true", ACTIVE_SEARCH_ENABLED="false"),
        db, moment, "am",
    )
    assert res12["events"] == 1
    [rep12_row] = db.rows("SELECT content FROM reports WHERE memory_id=?", (res12["report_id"],))
    rep12_events = json.loads(rep12_row["content"])["events"]
    assert [e["memory_id"] for e in rep12_events] == [ev_ren12]
    assert rep12_events[0]["meta"]["source_former_names"][0]["former_names"] == ["旧名频道12"]
    md12 = (settings.data / "reports" / f"{moment.date()}_am.md").read_text(encoding="utf-8")
    assert "迟到拉黑事件" not in md12

    # Archive test for P1 #3a + #3b: delete event and blacklist ren-ch-12; verify API hides former name and chat_channels excludes top-level former name.
    db.execute("DELETE FROM events WHERE memory_id=?", (ev_ren12,))
    db.blacklist_channel("tg_group", "ren-ch-12", "新名频道12")
    client = TestClient(
        create_app(settings),
        base_url="https://radar.test",
        headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
    )
    resp_r12 = client.get(f"/api/reports/{res12['report_id']}").json()["content"]["events"]
    assert resp_r12 == []

    # Mixed archived card check for P1 #3b: top-level event has blocked former name while QQ source survives.
    mixed_arch_card = {
        "memory_id": "arch-mix-12", "title": "混合旧卡", "summary": "摘要", "score": 0.80,
        "source": "tg_group", "channel_id": "", "channel_name": "旧名频道12", "highlighted": True,
        "sources": [
            {"source": "tg_group", "channel_id": "ren-ch-12", "channel_name": "新名频道12", "url": "https://t.me/ren_ch_12/1"},
            {"source": "qq_group", "channel_id": "qq-surv-12", "channel_name": "幸存QQ", "url": ""},
        ],
        "meta": {"source_former_names": [{
            "source": "tg_group", "channel_id": "ren-ch-12", "channel_name": "新名频道12", "former_names": ["旧名频道12"],
        }]},
    }
    hydrated_mix12 = digest.hydrate_report_event(
        mixed_arch_card, [], blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert all(ch.get("channel_name") != "旧名频道12" for ch in hydrated_mix12.get("chat_channels", []))
    assert [ch["channel_name"] for ch in hydrated_mix12.get("chat_channels", [])] == ["幸存QQ"]

    # 4. P1 #5: In-flight blocked local_chat clears summary/findings; post-hoc blacklist clears get_event_detail & report probe.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    _ingest_raw(db, "tg_group", "probe-chat-12", "r12-8", recent_moment, "天枢ProbeAlpha 群聊独家消息内容。", channel_name="ProbeChatBlk")
    pub_probe12 = _ingest_raw(db, "coolapk", "cool-probe-12", "r12-9", recent_moment, "天枢ProbeAlpha 酷安新闻。", channel_name="ProbeCool")
    ev_probe12 = db.add_event("天枢ProbeAlpha", "天枢ProbeAlpha 发布。", 0.78, [pub_probe12])
    def _blk_during_probe(*_a, **_kw):
        db.blacklist_channel("tg_group", "probe-chat-12", "ProbeChatBlk")
        return []
    with patch("app.search.probe.WebSearchRouter") as mr:
        mr.return_value.search.side_effect = _blk_during_probe
        p_res12 = probe_event(settings, db, notes, an_plain, ev_probe12, trigger="manual")
    assert p_res12["counts"]["local_chat"] == 0
    assert "群聊线索 0 条" not in p_res12["summary"] and p_res12["summary"] == "本次补查未找到可补充的证据。"
    assert p_res12["findings"] == []

    # Post-hoc blacklist after probe completed
    db.execute("DELETE FROM channel_blacklist")
    db.execute(
        "UPDATE events SET meta_json=? WHERE memory_id=?",
        (json.dumps({
            "probe": {
                "probed_at": recent_moment.isoformat(),
                "trigger": "manual",
                "summary": "本次补查找到群聊线索 1 条、本地存档 0 条、B 站视频 0 条、网页 0 条。",
                "findings": [{"claim": "黑名单群聊独家谣言", "source": "PostBlkChat", "kind": "local_chat", "url": ""}],
                "chat_highlights": [{"source": "tg_group", "channel_id": "post-blk-ch", "channel_name": "PostBlkChat", "channel_tier": "normal", "snippet": "黑名单群聊独家谣言", "timestamp": recent_moment.isoformat()}],
                "web_sources": [],
                "counts": {"local_chat": 1, "local_archive": 0, "bilibili": 0, "web": 0},
            }
        }, ensure_ascii=False), ev_probe12),
    )
    db.blacklist_channel("tg_group", "post-blk-ch", "PostBlkChat")
    det_p12 = db.get_event_detail(ev_probe12, "owner@example.test")
    assert det_p12["meta"]["probe"]["chat_highlights"] == []
    assert det_p12["meta"]["probe"]["findings"] == []
    assert det_p12["meta"]["probe"]["counts"]["local_chat"] == 0
    assert det_p12["meta"]["probe"]["summary"] == "本次补查未找到可补充的证据。"

    # 5. P2 #1 & P2 #2b: Archived report strips blocked secondary image, invalidates overview for chat_channels-only block,
    # and preserves source_deduped_items so consensus clears after event deletion.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM reviewed_items")
    db.blacklist_channel("coolapk", "sec-img-blk", "黑名单配图源")
    db.blacklist_channel("qq_group", "chat-snap-blk", "旧ChatBlk")
    snap_rep12 = {
        "headline": "早报", "llm_enabled": False,
        "overview": {"headline": "旧概览", "highlights": ["旧亮点"], "chat_digest_note": "含旧ChatBlk"},
        "events": [
            {
                "memory_id": "arch-img-12", "title": "保留主源标题", "summary": "摘要", "score": 0.78, "created_at": moment.isoformat(),
                "source": "wechat_mp", "channel_id": "ok-mp-img", "channel_name": "合规主MP", "key_points": ["要点"],
                "images": [{"media_id": "m-sec-blk", "proxy_url": "/api/media/m-sec-blk", "role": "cover", "caption": "次源图", "ocr_text": "", "vision_text": ""}],
                "sources": [
                    {"source": "wechat_mp", "channel_id": "ok-mp-img", "channel_name": "合规主MP", "url": ""},
                    {"source": "coolapk", "channel_id": "sec-img-blk", "channel_name": "黑名单配图源", "url": ""},
                ],
                "source_summary": {"channel_count": 2, "platform_count": 2, "platforms": ["wechat_mp", "coolapk"], "merged_count": 2, "corroboration_bonus": 0.03, "spectrum": None},
            },
            {
                "memory_id": "arch-chat-ov", "title": "ChatOnly块标题", "summary": "摘要", "score": 0.76, "created_at": moment.isoformat(),
                "source": "wechat_mp", "channel_id": "ok-mp-2", "channel_name": "合规MP2", "key_points": ["要点"],
                "sources": [{"source": "wechat_mp", "channel_id": "ok-mp-2", "channel_name": "合规MP2", "url": ""}],
                "meta": {"chat_channels": [{"source": "qq_group", "channel_id": "chat-snap-blk", "channel_name": "旧ChatBlk"}]},
            },
        ],
    }
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", ("rep-arch-12", str(moment.date()), "am", moment.isoformat(), json.dumps(snap_rep12, ensure_ascii=False)))
    api_rep12 = client.get("/api/reports/rep-arch-12").json()["content"]
    img_card = [e for e in api_rep12["events"] if e["memory_id"] == "arch-img-12"][0]
    assert img_card["images"] == []
    assert "chat_digest_note" not in api_rep12["overview"]
    assert api_rep12["overview"]["highlights"] != ["旧亮点"]

    # P2 #2b: Archived report with source_deduped_items clears consensus after deleting events and blacklisting independent publisher.
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM channel_blacklist")
    tg_o12 = _ingest_raw(db, "tg_group", "tg-o12", "r12-10", moment, "架构4.0全球开源发布详情说明文档。", channel_name="TGO12", extra={"tg_kind": "channel"})
    tg_c12 = _ingest_raw(db, "tg_group", "tg-c12", "r12-11", moment, "架构4.0全球开源发布详情说明文档。", channel_name="TGC12", extra={"tg_kind": "channel"})
    mp_ind12 = _ingest_raw(db, "wechat_mp", "mp-ind12", "r12-12", moment, "架构4.0独立深度评测报告。", channel_name="MPInd12")
    db.mark_reviewed([tg_c12["memory_id"]], "deduped")
    ev_arch_cons = db.add_event(
        "架构4.0开源", "摘要", 0.85, [tg_o12, tg_c12, mp_ind12],
        meta={"consolidation": {
            "verification": {"consensus": ["架构4.0已开源"], "single_source": [], "conflicts": []},
            "perspectives": [
                {"source": "tg_group", "channel_id": "tg-o12", "channel_name": "TGO12", "item_ids": [tg_o12["memory_id"]]},
                {"source": "wechat_mp", "channel_id": "mp-ind12", "channel_name": "MPInd12", "item_ids": [mp_ind12["memory_id"]]},
            ],
        }},
    )
    cons_card12 = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_arch_cons,))[0],
        [tg_o12, tg_c12, mp_ind12],
        blocked_channels=blocked_channel_matcher([]),
        deduped_item_ids={tg_c12["memory_id"]},
    )
    assert cons_card12["meta"]["source_deduped_items"][0]["item_id"] == tg_c12["memory_id"]
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        "rep-cons-12", str(moment.date()), "am", moment.isoformat(),
        json.dumps({"headline": "早报", "llm_enabled": False, "overview": {}, "events": [cons_card12]}, ensure_ascii=False),
    ))
    db.execute("DELETE FROM events")
    db.blacklist_channel("wechat_mp", "mp-ind12", "MPInd12")
    arch_card_out = client.get("/api/reports/rep-cons-12").json()["content"]["events"][0]
    assert arch_card_out["meta"]["consolidation"].get("verification", {}).get("consensus", []) == []

    # 6. P2 #2a: Case-sensitive wechat_mp channel_id WireA + name-only perspective "WireA" counts as 1 channel.
    from app.pipeline.consolidate import EventCandidate, _participating_sources
    wire_cand = EventCandidate(
        event_id="e-wire", title="WireA快讯", summary="摘要", key_points=(),
        score=0.75, base_score=0.75,
        sources=[{"source": "wechat_mp", "channel_id": "WireA", "channel_name": "WireA", "item_id": "w1"}],
        items=[{"memory_id": "w1", "source": "wechat_mp", "channel_id": "WireA", "channel_name": "WireA"}],
        highlighted=False, has_feedback=False,
        meta={"consolidation": {"perspectives": [{"source": "wechat_mp", "channel_id": "", "channel_name": "WireA"}]}},
        created_at=moment.isoformat(),
    )
    aliases_w, platforms_w = _participating_sources([wire_cand])
    assert "wechat_mp" in platforms_w and len(aliases_w["wirea"]) == 1

    # 7. P2 #3a & P2 #3b: merge_events preserves & combines meta.chat_channels; Markdown coverage includes chat_channels.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    ev_m1 = db.add_event("MergeChat1", "摘要1", 0.72, [], event_key="mc1", meta={"chat_channels": [{"source": "tg_group", "channel_id": "tg-m12", "channel_name": "TG频道12"}]})
    ev_m2 = db.add_event("MergeChat2", "摘要2", 0.72, [], event_key="mc2", meta={"chat_channels": [{"source": "qq_group", "channel_id": "qq-m12", "channel_name": "QQ群12"}]})
    assert db.merge_events(ev_m1, [ev_m2], title="合并Chat", summary="合并摘要", score=0.75)
    merged_chats_12 = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_m1,))[0]["meta_json"])["chat_channels"]
    assert {c["source"] for c in merged_chats_12} == {"tg_group", "qq_group"}
    h_merged_chat = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_m1,))[0], [],
        channel_tiers={}, blocked_channels=blocked_channel_matcher([]),
    )
    grouped_m = digest.group_report_events([h_merged_chat])
    md_merged = digest._report_markdown(str(moment.date()), "早报", an_plain.summarize_report(grouped_m, ""), grouped_m)
    assert "跨平台整合：QQ（1 个频道）、TG（1 个频道）" in md_merged

    # 8. P2 #4a & #4b: Probe rejects stale consolidated itemless distinct_sources=2 & rejects live single-TG when card has stale QQ chat_channels.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    ev_p4a = db.add_event("ItemlessCon", "摘要", 0.70, [], meta={"consolidation": {"base_score": 0.70, "corroboration_bonus": 0.03, "distinct_sources": 2}})
    assert select_probe_candidates(settings, db, notes, [db.rows("SELECT * FROM events WHERE memory_id=?", (ev_p4a,))[0]]) == []

    tg_solo12 = _ingest_raw(db, "tg_group", "tg-solo-12", "r12-13", moment, "单TG广播", extra={"tg_kind": "channel"})
    ev_p4b = db.add_event("SoloTG", "单TG摘要", 0.75, [tg_solo12])
    stale_card_p4b = {
        "memory_id": ev_p4b, "score": 0.78, "source": "tg_group",
        "chat_channels": [{"source": "tg_group", "channel_id": "tg-solo-12"}, {"source": "qq_group", "channel_id": "removed-qq"}],
        "source_summary": {"platform_count": 2, "channel_count": 2}, "tg_broadcast_only": False,
    }
    assert select_probe_candidates(settings, db, notes, [stale_card_p4b]) == []

    # 9. P2 #5: Concurrent blacklist during topic LLM call aborts same-day tg_broadcast_only topic creation.
    from app.memory.entities import update_entities
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_blacklist")
    t_a12 = _ingest_raw(db, "tg_group", "top-tg-a", "r12-14", moment - timedelta(hours=1), "量子星河架构9.0白皮书发布细节曝光，测试基准对比开源结果。", channel_name="T1", extra={"tg_kind": "channel"})
    t_b12 = _ingest_raw(db, "tg_group", "top-tg-b", "r12-15", moment, "量子星河架构9.0白皮书发布细节曝光，实测性能结果公布。", channel_name="T2", extra={"tg_kind": "channel"})
    qq_tmp12 = _ingest_raw(db, "qq_group", "top-qq-blk", "r12-16", moment, "量子星河架构9.0讨论。", channel_name="QQTmp")
    ev_ta = db.add_event("量子星河9.0发布", "量子星河架构9.0白皮书发布细节曝光，测试基准对比开源结果。", 0.80, [t_a12])
    ev_tb = db.add_event("量子星河9.0实测", "量子星河架构9.0白皮书发布细节曝光，实测性能结果公布。", 0.80, [t_b12, qq_tmp12])
    update_entities(db, ("量子星河", "9.0"), "量子星河9.0发布", event_id=ev_ta)
    update_entities(db, ("量子星河", "9.0"), "量子星河9.0实测", event_id=ev_tb)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(minutes=5)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_ta))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), ev_tb))
    topic_llm_calls = []

    def _send_topic_and_blk(body):
        payload = json.loads(body["messages"][1]["content"])
        ev_p = payload["events"][0]
        hist_ids = [c["event_id"] for c in ev_p.get("candidate_events", [])] or [ev_ta]
        topic_llm_calls.append(payload)
        db.blacklist_channel("qq_group", "top-qq-blk", "QQTmp")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev_p["event_id"], "action": "create_topic",
                "topic_slug": "quantum-star-9", "topic_title": "量子星河 9.0",
                "topic_description": "量子星河 9.0 发布跟踪", "prev_context": "",
                "delta": "量子星河架构9.0白皮书发布细节曝光，实测性能结果公布。", "shift": "",
                "related_event_ids": hist_ids,
            }],
        }, ensure_ascii=False)}}

    cfg_topic12 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    topic_an12 = Analyzer(cfg_topic12, None, _send_topic_and_blk)
    link_res12 = link_events_to_topics(
        cfg_topic12, db, notes, topic_an12, [{"memory_id": ev_tb}], "", moment=moment,
    )
    assert topic_llm_calls and link_res12["created_topics"] == 0 and notes.active_topics() == []

    # 10. P2 #6 + P2 #7 + P2 #8: Padded tier IDs; $50mn vs $50bn; C++ vs C#; repeated $50M; empty-channel_id neighbor isolation.
    padded_batches = build_map_batches([
        {"memory_id": "p1", "source": "tg_group", "channel_id": "\thi-pad\t", "channel_name": "HiPad", "content": "高价值测试消息一。", "timestamp": moment.isoformat(), "media_json": "[]", "extra_json": "{}"},
    ], settings, channel_tiers={("tg_group", "hi-pad"): "high"})
    assert padded_batches[0].sections[0].high is True
    assert order_chat_event_members(
        [
            {"memory_id": "n1", "source": "tg_group", "channel_id": "norm-1", "extra": {"tg_kind": "channel"}},
            {"memory_id": "h1", "source": "tg_group", "channel_id": "\thi-pad\t", "extra": {"tg_kind": "channel"}},
        ],
        high_channels={("tg_group", "hi-pad")},
    )[0]["memory_id"] == "h1"
    padded_card = digest.hydrate_report_event(
        {"memory_id": "pad-ev", "title": "T", "summary": "S", "score": 0.8,
         "sources": [{"source": "tg_group", "channel_id": "\thi-pad\t", "channel_name": "HiPad", "tier": "high"}]},
        [], channel_tiers={("tg_group", "hi-pad"): "normal"},
    )
    assert padded_card["channel_tier"] == "normal" and padded_card["tg_broadcast_only"] is True

    kept_mn_bn, _ = dedup_tg_broadcast_rows([
        {"memory_id": "mn1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Treasury issued $50mn short-term bond package today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "bn1", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Treasury issued $50bn short-term bond package today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_mn_bn) == 2

    kept_lang, _ = dedup_tg_broadcast_rows([
        {"memory_id": "cpp1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Vendor announced deprecation of legacy C++ SDK support.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "cs1", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Vendor announced deprecation of legacy C# SDK support.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_lang) == 2

    kept_rep_amt, folded_rep_amt = dedup_tg_broadcast_rows([
        {"memory_id": "ra1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Acme raised $50M in Series B; Acme $50M valuation expansion confirmed today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "ra2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Acme raised $50M in Series B valuation expansion confirmed today.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_rep_amt) == 1 and "ra2" in folded_rep_amt.get("ra1", [])

    db.execute("DELETE FROM raw_items")
    _ingest_idless("tg_group", "n1", recent_moment, "NeighborUniqueZeta 群A核心通知。", channel_name="群A")
    _ingest_idless("tg_group", "n2", recent_moment + timedelta(minutes=1), "无关群B的干扰噪声。", channel_name="群B")
    nb_ev = salvage_local_evidence(db, ["NeighborUniqueZeta"])
    assert len(nb_ev) == 1 and "无关群B" not in nb_ev[0].snippet


def test_round13_audit_regressions(settings, db, monkeypatch):
    import httpx
    from fastapi.testclient import TestClient
    from app.db import blocked_channel_matcher, filter_blocked_attribution
    from app.main import create_app
    from app.memory.entities import update_entities
    from app.memory.markdown_store import MarkdownStore
    from app.memory.topics import link_events_to_topics
    from app.pipeline.analyze import Analysis, Analyzer
    from app.pipeline.chat_distill import ChatTopic, build_map_batches, map_chat_batches, reduce_chat_topics
    from app.pipeline.consolidate import consolidate_events
    from app.search.local import salvage_local_evidence
    from app.search.probe import probe_event, select_probe_candidates

    moment = datetime(2026, 12, 3, 10, 0, tzinfo=LOCAL_ZONE)
    recent_moment = datetime.now(timezone.utc) - timedelta(hours=1)
    notes = MarkdownStore(settings.memory, db)
    an_plain = Analyzer(_config(settings, MAGPIE_API_KEY=""), None)
    client = TestClient(
        create_app(settings),
        base_url="https://radar.test",
        headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
    )

    def _ingest_idless(source, message_id, ts, content, *, channel_name, channel_id="", url="", extra=None):
        row = _ingest_raw(
            db, source, f"tmp-{message_id}", message_id, ts, content,
            channel_name=channel_name, url=url, extra=extra,
        )
        db.execute("UPDATE raw_items SET channel_id=? WHERE memory_id=?", (channel_id, row["memory_id"]))
        row["channel_id"] = channel_id
        return row

    # 1. P1 #1: Perspective-only blocked ID-less raw item pruned on consolidate & --reanalyze-recent
    # so local search and second --reanalyze-recent cannot resurface it.
    idless_c = _ingest_idless(
        "tg_group", "r13-1", recent_moment,
        "PhantomPruneConAlpha 未带ID仅视角绑定正文。", channel_name="匿名1",
        url="https://t.me/ph_con/1", extra={"tg_kind": "channel"},
    )
    qq_c = _ingest_raw(db, "qq_group", "qq-p13-1", "r13-2", recent_moment, "PhantomPruneConAlpha 合规QQ正文。", channel_name="QQ13")
    ev_c = db.add_event(
        "天玑PhantomAlpha发布稳定", "天玑PhantomAlpha发布稳定。", 0.78, [qq_c, idless_c],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "tg-blk-p13", "channel_name": "屏蔽TG13",
            "item_ids": [idless_c["memory_id"]],
        }]}},
    )
    peer_c = db.add_event(
        "天玑PhantomAlpha发布稳定", "天玑PhantomAlpha发布稳定。", 0.72,
        [_ingest_raw(db, "wechat_mp", "mp-p13-1", "r13-3", recent_moment, "天玑PhantomAlpha发布稳定。", channel_name="MP13")],
    )
    db.blacklist_channel("tg_group", "tg-blk-p13", "屏蔽TG13")
    consolidate_events(
        _config(settings, MAGPIE_API_KEY=""), db, an_plain,
        db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (ev_c, peer_c)),
    )
    assert salvage_local_evidence(db, ["PhantomPruneConAlpha"]) == [e for e in salvage_local_evidence(db, ["PhantomPruneConAlpha"]) if e.item_id == qq_c["memory_id"]]

    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    idless_r = _ingest_idless(
        "tg_group", "r13-4", moment,
        "PhantomPruneReanalyzeBeta 匿名重分析内容。", channel_name="匿名R",
        url="https://t.me/ph_re/1", extra={"tg_kind": "channel"},
    )
    qq_r = _ingest_raw(db, "qq_group", "qq-p13-2", "r13-5", moment, "PhantomPruneReanalyzeBeta 合规QQ。", channel_name="QQR")
    ev_r = db.add_event(
        "重分析合规", "摘要", 0.78, [qq_r, idless_r],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "tg-blk-p13", "channel_name": "屏蔽TG13",
            "item_ids": [idless_r["memory_id"]],
        }]}},
    )
    db.mark_reviewed([idless_r["memory_id"], qq_r["memory_id"]], "event")
    seen_re = []
    monkeypatch.setattr(
        Analyzer, "analyze_batch",
        lambda _s, grps, _r: [seen_re.append([i["memory_id"] for i in grp]) or Analysis("重分析1", "摘要1", 0.78) for grp in grps],
    )
    digest._digest(_config(settings, MAGPIE_API_KEY="", CONSOLIDATE_ENABLED="false"), db, moment, "am", reanalyze_recent=True)
    digest._digest(_config(settings, MAGPIE_API_KEY="", CONSOLIDATE_ENABLED="false"), db, moment, "am", reanalyze_recent=True)
    assert all(idless_r["memory_id"] not in grp for grp in seen_re)
    assert db.rows("SELECT status FROM raw_items WHERE memory_id=?", (idless_r["memory_id"],))[0]["status"] == "pruned"
    assert len(db.rows("SELECT memory_id FROM events WHERE status='active'")) == 1

    # 2. P1 #2: Legacy string source array ["wechat_mp"] does not crash GET /api/reports/*.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM reports")
    ev_legacy_str = db.add_event("旧字符串来源", "摘要", 0.80, [], event_key="leg-str")
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", ('["wechat_mp"]', ev_legacy_str))
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        "rep-leg-str-13", str(moment.date()), "am", moment.isoformat(),
        json.dumps({"headline": "早报", "llm_enabled": False, "overview": {}, "events": [{
            "memory_id": ev_legacy_str, "title": "旧字符串来源", "summary": "摘要", "score": 0.80,
            "sources": ["wechat_mp"], "key_points": [],
        }]}, ensure_ascii=False),
    ))
    assert client.get("/api/reports/rep-leg-str-13").status_code == 200

    # 3. P1 #3: ID-less TG item with identified perspective & different display name stays hidden after DELETE FROM events.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM channel_blacklist")
    an_src = _ingest_idless(
        "tg_group", "r13-6", moment,
        "匿名别名渠道发布的新闻内容。", channel_name="匿名显示名13",
        url="https://t.me/idless_src_13/1", extra={"tg_kind": "channel"},
    )
    ev_idless_arch = db.add_event(
        "仅匿名来源视角绑定", "仅匿名来源摘要。", 0.85, [an_src],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "ident-tg-13", "channel_name": "真名频道13",
            "item_ids": [an_src["memory_id"]],
        }]}},
    )
    card_arch13 = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (ev_idless_arch,))[0],
        [an_src], blocked_channels=blocked_channel_matcher([]),
    )
    assert card_arch13["meta"]["source_former_names"][0]["channel_id"] == "ident-tg-13"
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        "rep-idless-arch-13", str(moment.date()), "am", moment.isoformat(),
        json.dumps({"headline": "早报", "llm_enabled": False, "overview": {}, "events": [card_arch13]}, ensure_ascii=False),
    ))
    db.execute("DELETE FROM events")
    db.blacklist_channel("tg_group", "ident-tg-13", "真名频道13")
    assert client.get("/api/reports/rep-idless-arch-13").json()["content"]["events"] == []

    # 4. P1 #4 & P2 #1: Blacklist during summarize_report removes blocked story; blacklist during link removes sole QQ & respects TG cap=0.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    ok_mp13 = _ingest_raw(db, "wechat_mp", "ok-mp-13", "r13-7", moment, "保留的公众号新闻内容。", channel_name="合规MP")
    blk_sum_mp = _ingest_raw(db, "wechat_mp", "sum-blk-mp", "r13-8", moment, "概览生成期间被拉黑的文章。", channel_name="概览拉黑MP")
    ev_ok13 = db.add_event("保留新闻13", "保留新闻摘要13。", 0.85, [ok_mp13])
    ev_sum_blk = db.add_event("概览拉黑新闻", "概览拉黑摘要。", 0.85, [blk_sum_mp])

    def _sum_and_blacklist(self, grouped, _ref):
        db.blacklist_channel("wechat_mp", "sum-blk-mp", "概览拉黑MP")
        return {"headline": "概览", "highlights": ["概览拉黑新闻", "保留新闻13"], "by_source": {}}

    monkeypatch.setattr(digest, "link_events_to_topics", lambda *_a, **_kw: None)
    monkeypatch.setattr(Analyzer, "summarize_report", _sum_and_blacklist)
    res_sum13 = digest._digest(
        _config(settings, MAGPIE_API_KEY="", CONSOLIDATE_ENABLED="false", TOPIC_LINK_ENABLED="false", ACTIVE_SEARCH_ENABLED="false"),
        db, moment, "am",
    )
    assert res_sum13["events"] == 1
    rep_sum13 = json.loads(db.rows("SELECT content FROM reports WHERE memory_id=?", (res_sum13["report_id"],))[0]["content"])
    assert [e["memory_id"] for e in rep_sum13["events"]] == [ev_ok13]
    assert "概览拉黑新闻" not in rep_sum13["overview"]["highlights"]
    assert len(db.rows("SELECT * FROM report_events WHERE report_id=?", (res_sum13["report_id"],))) == 1
    assert "概览拉黑新闻" not in (settings.data / "reports" / f"{moment.date()}_am.md").read_text(encoding="utf-8")

    # P2 #1: QQ+TG mixed card -> block QQ during link_events_to_topics -> TG_BROADCAST_REPORT_MAX_EVENTS=0 drops TG card.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    qq_cap = _ingest_raw(db, "qq_group", "qq-cap-13", "r13-9", moment, "QQ群消息", channel_name="QQCap")
    tg_cap = _ingest_raw(db, "tg_group", "tg-cap-13", "r13-10", moment, "TG广播", channel_name="TGCap", extra={"tg_kind": "channel"})
    db.add_event("混合Cap测试", "混合Cap摘要。", 0.85, [qq_cap, tg_cap])
    monkeypatch.undo()  # restore Analyzer.summarize_report & analyze_batch cleanly
    an_plain = Analyzer(_config(settings, MAGPIE_API_KEY=""), None)
    monkeypatch.setattr(
        digest, "link_events_to_topics",
        lambda _s, d, *_a, **_kw: d.blacklist_channel("qq_group", "qq-cap-13", "QQCap"),
    )
    res_cap13 = digest._digest(
        _config(settings, MAGPIE_API_KEY="", TG_BROADCAST_REPORT_MAX_EVENTS="0", CONSOLIDATE_ENABLED="false", TOPIC_LINK_ENABLED="true", ACTIVE_SEARCH_ENABLED="false"),
        db, moment, "am",
    )
    assert res_cap13["events"] == 0

    # 5. P1 #5: Mid-reanalysis blacklist re-analyzes using only surviving items before commit.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    qq_re_s = _ingest_raw(db, "qq_group", "qq-re-surv", "r13-11", moment, "QQ唯一合规声明。", channel_name="QQSurv")
    tg_re_b = _ingest_raw(db, "tg_group", "tg-re-race", "r13-12", moment, "TG独家误导声明。", channel_name="TGRace", extra={"tg_kind": "channel"})
    ev_race = db.add_event("混合重分析", "旧摘要。", 0.78, [qq_re_s, tg_re_b])
    rec_race = list(digest._recent_analysis_groups(db, [qq_re_s, tg_re_b]))

    def _race_analyze_batch(_self, groups, _ref):
        db.blacklist_channel("tg_group", "tg-re-race", "TGRace")
        return [Analysis("含TG标题", "含TG独家误导声明。", 0.85) for _ in groups]

    monkeypatch.setattr(Analyzer, "analyze_batch", _race_analyze_batch)
    monkeypatch.setattr(Analyzer, "analyze", lambda _s, items, _r: Analysis("仅QQ标题", f"仅含:{items[0]['channel_name']}", 0.70))
    digest._reanalyze_groups(db, an_plain, "", rec_race)
    det_race = db.get_event_detail(ev_race, "owner@example.test")
    assert det_race["title"] == "仅QQ标题" and "TG独家误导声明" not in det_race["summary"]
    monkeypatch.undo()

    # 6. P1 #6, P1 #7, & P2 #10: Mid-probe perspective-only local hit rejected via _NOT_BLOCKED; Bilibili count counts bilibili_search;
    # and grounded tg_group paraphrase finding + URL cleared via finding_sources when blacklisted post-probe.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    idless_hit = _ingest_idless(
        "tg_group", "r13-13", recent_moment,
        "ProbeHiddenOmega 与某匿名群聊视角相关消息。", channel_name="匿名别名13", extra={"tg_kind": "channel"},
    )
    other_ev_ok = _ingest_raw(db, "qq_group", "qq-other-13", "r13-14", recent_moment, "QQ合规消息。", channel_name="QQOther")
    db.add_event(
        "相关历史事件", "历史摘要", 0.70, [other_ev_ok, idless_hit],
        meta={"consolidation": {"perspectives": [{
            "source": "tg_group", "channel_id": "persp-blk-13", "channel_name": "真实被屏蔽13",
            "item_ids": [idless_hit["memory_id"]],
        }]}},
    )
    pub_p6 = _ingest_raw(db, "coolapk", "cool-p6", "r13-15", recent_moment, "ProbeHiddenOmega 酷安主体。", channel_name="CoolP6")
    ev_p6 = db.add_event("ProbeHiddenOmega", "ProbeHiddenOmega 酷安主体。", 0.78, [pub_p6])
    with patch("app.search.probe.WebSearchRouter") as mr:
        def _search_and_blk_persp(*_a, **_kw):
            db.blacklist_channel("tg_group", "persp-blk-13", "真实被屏蔽13")
            return []
        mr.return_value.search.side_effect = _search_and_blk_persp
        res_p6 = probe_event(settings, db, notes, an_plain, ev_p6, trigger="manual")
    assert res_p6["counts"] == {"local_chat": 0, "local_archive": 0, "web": 0}
    assert res_p6["chat_highlights"] == []

    # P1 #7: Grounded tg_group paraphrase finding with source="tg_group" removed when channel is blacklisted post-probe.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    hit_blk = _ingest_raw(db, "tg_group", "tg-find-blk", "r13-16", recent_moment, "星云Paraphrase77 延迟仅为5毫秒。", channel_name="TgFindBlk", url="https://t.me/find_blk/1")
    hit_ok = _ingest_raw(db, "tg_group", "tg-find-ok", "r13-17", recent_moment, "星云Paraphrase77 公布标准接口。", channel_name="TgFindOk", url="https://t.me/find_ok/2")
    main_p7 = _ingest_raw(db, "coolapk", "cool-p7", "r13-18", recent_moment, "星云Paraphrase77 发布。", channel_name="CoolP7")
    ev_p7 = db.add_event("星云Paraphrase77", "星云Paraphrase77 发布。", 0.78, [main_p7])
    synth_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1")

    def _send_probe_synth(body):
        content = body["messages"][1]["content"]
        if body["max_tokens"] == 1536:
            return {"finish_reason": "stop", "message": {"content": json.dumps({"queries": ["星云Paraphrase77"]})}}
        ev_rows = json.loads(content)["evidence"]
        blk_ref = next(e["evidence_id"] for e in ev_rows if "find_blk" in e["host"] or "5毫秒" in e["snippet"])
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "summary": "星云Paraphrase77 公布接口。",
            "findings": [{"evidence_id": blk_ref, "source": "tg_group", "kind": "local_chat", "claim": "星云Paraphrase77实测延迟达到5毫秒"}],
        }, ensure_ascii=False)}}

    with patch("app.search.probe.WebSearchRouter") as mr:
        mr.return_value.search.return_value = []
        probe_event(synth_cfg, db, notes, Analyzer(synth_cfg, None, _send_probe_synth), ev_p7, trigger="manual")
    db.blacklist_channel("tg_group", "tg-find-blk", "TgFindBlk")
    det_p7 = db.get_event_detail(ev_p7, "owner@example.test")
    assert det_p7["meta"]["probe"]["findings"] == []

    # 7. P1 #8 & P1 #9: Former-name perspective blocks ID-less raw item; saved blocked URL+ts catches legacy raw item even when allowed channel shares name.
    bm_p8 = blocked_channel_matcher([{"source": "tg_group", "channel_id": "blk-p8", "channel_name": "NewDesk8"}])
    es8, ei8, ep8, _, _ = filter_blocked_attribution(
        [{"source": "tg_group", "channel_id": "", "channel_name": "AnonRaw8", "url": "https://t.me/other8/1", "item_id": "id8"}],
        [{"memory_id": "id8", "source": "tg_group", "channel_id": "", "channel_name": "AnonRaw8", "url": "https://t.me/other8/1"}],
        [{"source": "tg_group", "channel_id": "", "channel_name": "OldDesk8", "item_ids": ["id8"]}],
        bm_p8,
        saved_sources=[{"source": "tg_group", "channel_id": "blk-p8", "channel_name": "NewDesk8", "former_names": ["OldDesk8"]}],
    )
    assert es8 == [] and ei8 == [] and ep8 == []

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.blacklist_channel("tg_group", "blk-id-9", "NewBlk9")
    raw_blk9 = _ingest_idless("tg_group", "r13-19", moment, "黑名单同URL内容。", channel_name="SharedName9", url="https://t.me/blk9/1", extra={"tg_kind": "channel"})
    raw_ok9 = _ingest_raw(db, "tg_group", "ok-id-9", "r13-20", moment + timedelta(minutes=1), "允许频道内容。", channel_name="SharedName9", url="https://t.me/ok9/2", extra={"tg_kind": "channel"})
    ev_p9 = db.add_event("MixedSharedName9", "摘要", 0.78, [raw_blk9, raw_ok9])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "blk-id-9", "channel_name": "SharedName9", "url": "https://t.me/blk9/1", "timestamp": raw_blk9["timestamp"]},
        {"source": "tg_group", "channel_id": "ok-id-9", "channel_name": "SharedName9", "url": "https://t.me/ok9/2", "timestamp": raw_ok9["timestamp"], "item_id": raw_ok9["memory_id"]},
    ], ensure_ascii=False), ev_p9))
    det_p9 = db.get_event_detail(ev_p9, "owner@example.test")
    assert [s["url"] for s in det_p9["sources"]] == ["https://t.me/ok9/2"]

    # 8. P2 #2 + P2 #3 + P2 #4: Tab-only channel_id isolated in local search; stale card perspective stripped in select_probe_candidates; link_topic skips late-blocked peer.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    tab_blk = _ingest_idless("tg_group", "r13-21", recent_moment, "TabIsoAlpha 被视角屏蔽的制表符频道内容。", channel_name="TabBlkCh", channel_id="\t")
    tab_ok = _ingest_idless("tg_group", "r13-22", recent_moment + timedelta(minutes=1), "TabIsoAlpha 允许的制表符群消息。", channel_name="TabOkCh", channel_id="\t")
    ev_tab_blk = db.add_event(
        "Tab屏蔽事件", "摘要", 0.72, [tab_blk],
        meta={"consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "tab-real-blk", "channel_name": "真拉黑", "item_ids": [tab_blk["memory_id"]]}]}},
    )
    db.blacklist_channel("tg_group", "tab-real-blk", "真拉黑")
    loc_tab = salvage_local_evidence(db, ["TabIsoAlpha"])
    assert [e.item_id for e in loc_tab] == [tab_ok["memory_id"]] and "被视角屏蔽" not in loc_tab[0].snippet

    tg_p3 = _ingest_raw(db, "tg_group", "tg-p3-solo", "r13-23", moment, "单TG广播", extra={"tg_kind": "channel"})
    ev_p3 = db.add_event("P3测试", "摘要", 0.75, [tg_p3])
    stale_p3_card = {
        "memory_id": ev_p3, "score": 0.75, "source": "tg_group",
        "meta": {"consolidation": {"perspectives": [{"source": "qq_group", "channel_id": "stale-qq", "channel_name": "StaleQQ"}]}},
    }
    assert select_probe_candidates(settings, db, notes, [stale_p3_card]) == []

    topic_id_p4 = stable_id("topic", "existing-p2-4")
    notes.write(topic_id_p4, "topics", "星耀LinkOmega 进展跟踪", "", "Context", slug="existing-p2-4", extra_meta={"entity_names": ["星耀LinkOmega"]})
    peer_hist = _ingest_raw(db, "tg_group", "peer-blk-p4", "r13-24", moment - timedelta(days=1), "星耀LinkOmega 历史消息。", channel_name="PeerBlk")
    curr_p4 = _ingest_raw(db, "wechat_mp", "curr-ok-p4", "r13-25", moment, "星耀LinkOmega 当前进展。", channel_name="CurrOk")
    ev_peer4 = db.add_event("星耀LinkOmega 历史", "历史。", 0.80, [peer_hist])
    ev_curr4 = db.add_event("星耀LinkOmega 当前", "当前。", 0.80, [curr_p4])
    update_entities(db, ("星耀LinkOmega",), "历史", event_id=ev_peer4)
    update_entities(db, ("星耀LinkOmega",), "当前", event_id=ev_curr4)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_peer4))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), ev_curr4))
    cfg_top4 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")

    def _send_link_and_blk(body):
        ev_p = json.loads(body["messages"][1]["content"])["events"][0]
        db.blacklist_channel("tg_group", "peer-blk-p4", "PeerBlk")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev_p["event_id"], "action": "link_topic", "matched_topic_slug": "existing-p2-4",
                "related_event_ids": [ev_peer4], "delta": "最新进展。", "shift": "",
            }],
        }, ensure_ascii=False)}}

    link_events_to_topics(cfg_top4, db, notes, Analyzer(cfg_top4, None, _send_link_and_blk), [{"memory_id": ev_curr4}], "", moment=moment)
    curr_link_meta = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_curr4,))[0]["meta_json"])["story_link"]
    assert ev_peer4 not in curr_link_meta["related_event_ids"]
    assert ev_peer4 not in notes.get_entry(topic_id_p4)[0].source_ids

    # 9. P2 #5, P2 #6, P2 #7, P2 #8, P2 #9: Ordered scaled amounts; Reduce fallback scaled amount check; C vs C++/C#; padded Map topic channel_id; WireA vs wirea case-sensitivity.
    kept_rev, _ = dedup_tg_broadcast_rows([
        {"memory_id": "rev1", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Treasury revised its bond auction from $2 million to $2 billion.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "rev2", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Treasury revised its bond auction from $2 billion to $2 million.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_rev) == 2

    kept_c_cpp, _ = dedup_tg_broadcast_rows([
        {"memory_id": "clang", "source": "tg_group", "channel_id": "c1", "channel_name": "c1", "content": "Vendor announced deprecation of legacy C SDK support.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "cpplang", "source": "tg_group", "channel_id": "c2", "channel_name": "c2", "content": "Vendor announced deprecation of legacy C++ SDK support.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_c_cpp) == 2

    t_mn = ChatTopic("tg_group", "c1", "C1", Analysis("Treasury $50mn bond auction", "Treasury issued $50mn short-term bond.", 0.80), ("i-mn",))
    t_bn = ChatTopic("tg_group", "c2", "C2", Analysis("Treasury $50bn bond auction", "Treasury issued $50bn short-term bond.", 0.78), ("i-bn",))
    red_an = Analyzer(_config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1"), None, lambda _b: (_ for _ in ()).throw(httpx.ConnectError("down")))
    red_evts, _ = reduce_chat_topics(red_an, [t_mn, t_bn], "", scanned_channels=2, telegram_channels=2)
    assert len(red_evts) == 2

    pad_row = {"memory_id": "pad-map-1", "source": "tg_group", "channel_id": " hi-pad ", "channel_name": "HiPad", "content": "高价值测试消息详情。", "ocr_text": "", "timestamp": moment.isoformat(), "media_json": "[]", "extra_json": "{}", "highlighted": 0}
    pad_batches = build_map_batches([pad_row], settings, channel_tiers={("tg_group", "hi-pad"): "high"})
    assert pad_batches[0].sections[0].high is True
    map_an = Analyzer(_config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1"), None, lambda _b: {"finish_reason": "stop", "message": {"content": json.dumps({
        "topics": [{"source": "tg_group", "channel_id": "hi-pad", "item_refs": ["I1"], "title": "高价值测试", "summary": "高价值测试消息详情。", "score": 0.82, "entities": [], "key_points": []}],
    }, ensure_ascii=False)}})
    map_res = map_chat_batches(map_an, pad_batches, "")
    assert len(map_res.topics) == 1 and map_res.failed_ids == set()

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    w_up = _ingest_raw(db, "wechat_mp", "WireA", "w-up", moment, "Shipment report states 300 units arrived at port.", channel_name="WireA")
    w_lo = _ingest_raw(db, "wechat_mp", "wirea", "w-lo", moment + timedelta(minutes=1), "Shipment report states 301 units arrived at port.", channel_name="WireA")
    db.add_event("WireA 300 units", "Shipment report states 300 units arrived at port.", 0.80, [w_up])
    db.add_event("wirea 301 units", "Shipment report states 301 units arrived at port.", 0.80, [w_lo])
    wire_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    wire_calls = []
    wire_an = Analyzer(wire_cfg, None, lambda b: wire_calls.append(b) or {"finish_reason": "stop", "message": {"content": json.dumps({"groups": []})}})
    con_wire = consolidate_events(wire_cfg, db, wire_an, db.rows("SELECT * FROM events WHERE status='active'"))
    assert con_wire["clusters"] == 1 and len(wire_calls) == 1


def test_round14_audit_regressions(settings, db, monkeypatch):
    import hashlib
    import httpx
    from fastapi.testclient import TestClient

    from app.db import (
        event_sources,
        filter_blocked_attribution,
        filter_blocked_probe,
        source_channels,
    )
    from app.main import create_app
    from app.pipeline.chat_distill import reduce_chat_topics
    from app.pipeline.consolidate import (
        _merge_group,
        EventCandidate,
        ResolvedGroup,
        has_conflicting_lang_tags,
        has_conflicting_scaled_amounts,
    )

    notes = MarkdownStore(settings.data / "notes", db)
    moment = datetime(2026, 4, 15, 10, 0, tzinfo=LOCAL_ZONE)

    # 1. P1 #1: Perspective-identified ID-less item is not falsely pruned on colliding legacy name.
    db.blacklist_channel("tg_group", "blk-cid", "SharedAlias")
    blk_r14 = blocked_channel_matcher(db.list_blacklisted_channels())
    idless_allow = {
        "memory_id": "raw-idless-allow",
        "source": "tg_group",
        "channel_id": "",
        "channel_name": "SharedAlias",
        "url": "",
        "timestamp": moment.isoformat(),
    }
    persp_allow = [{
        "source": "tg_group",
        "channel_id": "allow-cid",
        "channel_name": "SharedAliasNew",
        "item_ids": ["raw-idless-allow"],
    }]
    elig_s, elig_i, elig_p, _, blk_1 = filter_blocked_attribution(
        [{"source": "tg_group", "channel_id": "", "channel_name": "SharedAlias", "item_id": "raw-idless-allow"}],
        [idless_allow], persp_allow, blk_r14,
    )
    assert len(elig_i) == 1 and elig_i[0]["memory_id"] == "raw-idless-allow"
    assert len(elig_s) == 1 and len(elig_p) == 1 and blk_1 == []

    # 2. P1 #2 & P2 #1: _reanalyze_groups strips blocked ID-less snapshots before clearing metadata,
    # and clears content/ocr_text when pruning hidden-blocked raw items.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    keep_it = _ingest_raw(db, "wechat_mp", "keep-mp", "r14-2a", moment, "保留媒体报道核心内容。", channel_name="KeepMP")
    hidden_blk = _ingest_raw(db, "wechat_mp", "blk-mp-hidden", "r14-2b", moment, "敏感原文内容。", channel_name="BlkMP")
    ev_re = db.add_event("待重分析事件", "旧摘要", 0.80, [keep_it, hidden_blk])
    db.execute("UPDATE raw_items SET channel_id='', channel_name='RenamedSafe', ocr_text='敏感OCR' WHERE memory_id=?", (hidden_blk["memory_id"],))
    db.execute(
        "UPDATE events SET sources=?, meta_json=? WHERE memory_id=?",
        (
            json.dumps([
                {"source": "wechat_mp", "channel_id": "keep-mp", "channel_name": "KeepMP", "item_id": keep_it["memory_id"]},
                {"source": "wechat_mp", "channel_id": "", "channel_name": "LegacyBlockedSnap", "url": "https://blk.example/legacy"},
                {"source": "wechat_mp", "channel_id": "blk-mp-hidden", "channel_name": "BlkMP", "item_id": hidden_blk["memory_id"]},
            ], ensure_ascii=False),
            json.dumps({"consolidation": {"base_score": 0.78, "perspectives": [
                {"source": "wechat_mp", "channel_id": "keep-mp", "channel_name": "KeepMP", "summary": "ok", "item_ids": [keep_it["memory_id"]]},
                {"source": "wechat_mp", "channel_id": "blk-mp-snap", "channel_name": "LegacyBlockedSnap", "summary": "blk", "item_ids": []},
            ]}}, ensure_ascii=False),
            ev_re,
        ),
    )
    db.blacklist_channel("wechat_mp", "blk-mp-hidden", "BlkMP")
    db.blacklist_channel("wechat_mp", "blk-mp-snap", "LegacyBlockedSnap")
    re_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1")
    re_an = Analyzer(re_cfg, None, lambda _b: {"finish_reason": "stop", "message": {"content": json.dumps({
        "title": "重分析净标题", "summary": "重分析净摘要。", "score": 0.76, "entities": [], "key_points": [],
    }, ensure_ascii=False)}})
    recent = list(digest._recent_analysis_groups(db, [keep_it, hidden_blk]))
    digest._reanalyze_groups(db, re_an, "", recent, reset_analysis_metadata=True)
    re_sources = json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (ev_re,))[0]["sources"])
    assert [s["channel_id"] for s in re_sources] == ["keep-mp"]
    pruned_row = db.rows("SELECT status, content, ocr_text FROM raw_items WHERE memory_id=?", (hidden_blk["memory_id"],))[0]
    assert pruned_row == {"status": "pruned", "content": "", "ocr_text": ""}
    # Vector cleanup trigger must enqueue the pruned blocked item.
    assert db.rows("SELECT revision FROM vector_updates WHERE kind='items' AND memory_id=?", (hidden_blk["memory_id"],))[0]["revision"] >= 1

    # 3. P1 #5a & P2 #1: _merge_group rejects member with blocked perspective snapshot and wipes pruned text.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.blacklist_channel("tg_group", "persp-blk-cid", "PerspBlk")
    m_item1 = _ingest_raw(db, "wechat_mp", "m1-ok", "r14-3a", moment, "合并候选一报道。", channel_name="M1Ok")
    m_item2 = _ingest_raw(db, "qq_group", "m2-ok", "r14-3b", moment, "合并候选二报道。", channel_name="M2Ok")
    eid_m1 = db.add_event("合并候选一", "摘要一", 0.80, [m_item1])
    eid_m2 = db.add_event("合并候选二", "摘要二", 0.80, [m_item2])
    persp_blk_meta = {"consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "persp-blk-cid", "channel_name": "PerspBlk", "summary": "blocked"}]}}
    cand1 = EventCandidate(eid_m1, "合并候选一", "摘要一", (), 0.80, 0.80, [{"source": "wechat_mp", "channel_id": "m1-ok", "channel_name": "M1Ok", "item_id": m_item1["memory_id"]}], [m_item1], False, False, persp_blk_meta, moment.isoformat())
    cand2 = EventCandidate(eid_m2, "合并候选二", "摘要二", (), 0.80, 0.80, [{"source": "qq_group", "channel_id": "m2-ok", "channel_name": "M2Ok", "item_id": m_item2["memory_id"]}], [m_item2], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([cand1, cand2], "合并后", "合并后摘要", ()), cand1, [cand2.event_id]) is False

    # 4. P1 #10: GET /api/events filters blacklisted events, snapshots, consolidation, and probe.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    ev_full_blk_item = _ingest_raw(db, "tg_group", "api-blk", "r14-4a", moment, "全屏蔽事件内容。", channel_name="ApiBlk")
    ev_mix_ok = _ingest_raw(db, "wechat_mp", "api-ok", "r14-4b", moment, "公开报道内容。", channel_name="ApiOk")
    ev_mix_blk = _ingest_raw(db, "tg_group", "api-blk", "r14-4c", moment, "被屏蔽补充来源。", channel_name="ApiBlk")
    eid_full_blk = db.add_event("全屏蔽事件", "摘要", 0.82, [ev_full_blk_item])
    eid_mix = db.add_event("混合事件", "摘要", 0.80, [ev_mix_ok, ev_mix_blk])
    db.execute(
        "UPDATE events SET score=?, meta_json=? WHERE memory_id=?",
        (
            0.83,
            json.dumps({
                "chat_channels": [
                    {"source": "wechat_mp", "channel_id": "api-ok", "channel_name": "ApiOk"},
                    {"source": "tg_group", "channel_id": "api-blk", "channel_name": "ApiBlk"},
                ],
                "consolidation": {
                    "base_score": 0.80,
                    "corroboration_bonus": 0.03,
                    "distinct_sources": 2,
                    "distinct_channels": 2,
                    "perspectives": [
                        {"source": "wechat_mp", "channel_id": "api-ok", "channel_name": "ApiOk", "summary": "正常观点", "item_ids": [ev_mix_ok["memory_id"]]},
                        {"source": "tg_group", "channel_id": "api-blk", "channel_name": "ApiBlk", "summary": "屏蔽观点", "item_ids": [ev_mix_blk["memory_id"]]},
                    ],
                    "verification": {"consensus": [], "conflicts": [], "single_source": [
                        {"source": "ApiBlk", "fact": "仅屏蔽渠道提及。"},
                    ]},
                },
                "probe": {
                    "summary": "补查",
                    "counts": {"local_chat": 1, "local_archive": 0, "bilibili": 1, "web": 0},
                    "chat_highlights": [{"source": "tg_group", "channel_id": "api-blk", "channel_name": "ApiBlk", "snippet": "blocked"}],
                    "web_sources": [{"title": "Blocked Bili", "url": "https://www.bilibili.com/video/BV1blk", "provider": "bilibili", "snippet": "bili", "channel_id": "999888"}],
                    "findings": [
                        {"claim": "blocked bili", "source": "bilibili", "kind": "bilibili_search", "url": "https://www.bilibili.com/video/BV1blk"},
                    ],
                    "finding_sources": [{"source": "bilibili", "channel_id": "999888", "channel_name": "UP999", "url": "https://www.bilibili.com/video/BV1blk"}],
                },
            }, ensure_ascii=False),
            eid_mix,
        ),
    )
    db.blacklist_channel("tg_group", "api-blk", "ApiBlk")
    db.blacklist_channel("bilibili", "999888", "UP999")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        resp = client.get(
            "/api/events",
            headers={"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")},
        )
    assert resp.status_code == 200
    payload_events = resp.json()
    assert [e["memory_id"] for e in payload_events] == [eid_mix]
    assert [s["channel_id"] for s in payload_events[0]["sources"]] == ["api-ok"]
    assert payload_events[0]["score"] == 0.80
    clean_meta = json.loads(payload_events[0]["meta_json"])
    assert clean_meta["consolidation"]["corroboration_bonus"] == 0.0
    assert len(clean_meta["consolidation"]["perspectives"]) == 1
    assert clean_meta["probe"]["counts"]["bilibili"] == 0
    assert clean_meta["probe"]["web_sources"] == []
    assert clean_meta["probe"]["chat_highlights"] == []

    # 5. P1 #4 & P1 #9: Digest Chat Reduce commit & final report save re-check live blacklist atomically inside transaction.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    c_ok = _ingest_raw(db, "wechat_group", "wx-live-ok", "r14-5a", moment, "某芯片厂商公布新一代固件发布计划，详情持续关注。", channel_name="WxLiveOk")
    c_blk_mid = _ingest_raw(db, "qq_group", "qq-live-blk", "r14-5b", moment, "某芯片厂商公布新一代固件发布计划，已开启测试。", channel_name="QQLiveBlk")
    r_solo_blk = _ingest_raw(db, "tg_group", "tg-solo-blk", "r14-5c", moment, "完全独立将被后置屏蔽的电报消息。", channel_name="TgSoloBlk")
    eid_solo_blk = db.add_event("独立电报事件", "独立电报摘要。", 0.88, [r_solo_blk])
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), eid_solo_blk))

    from app.pipeline.chat_distill import ChatEvent

    dig_cfg = _config(
        settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1",
        REPORT_MIN_SCORE="0.60", CHAT_DISTILL_ENABLED="true",
        CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false",
    )
    monkeypatch.setattr(digest, "map_chat_batches", lambda _an, _b, _r: MapResult(
        [
            ChatTopic("wechat_group", "wx-live-ok", "WxLiveOk", Analysis("固件发布计划", "某芯片厂商公布新一代固件发布计划。", 0.80, ["事实"], []), (c_ok["memory_id"],)),
            ChatTopic("qq_group", "qq-live-blk", "QQLiveBlk", Analysis("固件发布计划", "某芯片厂商公布新一代固件发布计划，开启测试。", 0.78, ["测试"], []), (c_blk_mid["memory_id"],)),
        ],
        {c_ok["memory_id"], c_blk_mid["memory_id"]},
        {("wechat_group", "wx-live-ok"), ("qq_group", "qq-live-blk")},
    ))

    def _reduce_and_blk(*_a, **_kw):
        db.blacklist_channel("qq_group", "qq-live-blk", "QQLiveBlk")
        return ([ChatEvent(
            Analysis("芯片固件发布计划", "厂商公布固件发布计划并启动测试。", 0.80, ["事实", "测试"], []),
            (c_ok["memory_id"], c_blk_mid["memory_id"]),
            (
                {"source": "wechat_group", "channel_id": "wx-live-ok", "channel_name": "WxLiveOk", "summary": "ok", "score": 0.80, "item_ids": [c_ok["memory_id"]]},
                {"source": "qq_group", "channel_id": "qq-live-blk", "channel_name": "QQLiveBlk", "summary": "blk", "score": 0.78, "item_ids": [c_blk_mid["memory_id"]]},
            ),
        )], "已扫描")

    def _sum_and_blk(_self, grouped, _ref):
        db.blacklist_channel("tg_group", "tg-solo-blk", "TgSoloBlk")
        return {"headline": "今日日报", "overview": {"summary": "今日要闻概览。", "highlights": []}}

    monkeypatch.setattr(digest, "reduce_chat_topics", _reduce_and_blk)
    monkeypatch.setattr(Analyzer, "summarize_report", _sum_and_blk)
    digest._digest(dig_cfg, db, moment, "am")
    saved_rep = json.loads(db.rows("SELECT content FROM reports ORDER BY created_at DESC LIMIT 1")[0]["content"])
    rep_ids = {e["memory_id"] for e in saved_rep["events"]}
    assert eid_solo_blk not in rep_ids
    # Multi-contributor reduced event whose QQ contributor became blocked mid-Reduce is deferred,
    # so neither tainted text nor false 'filtered' disposition is committed.
    assert [e for e in db.rows("SELECT * FROM events WHERE status='active'") if e["title"] == "芯片固件发布计划"] == []
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (c_ok["memory_id"],)) == []

    # 6. P2 #3 & P2 #4: _apply_link clears prev_context/shift when all related_ids were blocked,
    # while dream_topics reloads live events and rejects topics whose selected event became blocked.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    t3_slug = "r14-topic-p3"
    t3_id = stable_id("topic", t3_slug)
    notes.write(t3_id, "topics", "星光协议演进", "", "Context", slug=t3_slug, extra_meta={"entity_names": ["星光协议"]})
    r3_blk = _ingest_raw(db, "tg_group", "p3-blk", "r14-6a", moment - timedelta(days=1), "星光协议草案历史消息。", channel_name="P3Blk")
    r3_ok = _ingest_raw(db, "wechat_mp", "p3-ok", "r14-6b", moment, "星光协议正式发布。", channel_name="P3Ok")
    e3_blk = db.add_event("星光协议草案", "历史。", 0.80, [r3_blk])
    e3_ok = db.add_event("星光协议正式发布", "正式。", 0.80, [r3_ok])
    update_entities(db, ("星光协议",), "历史", event_id=e3_blk)
    update_entities(db, ("星光协议",), "正式", event_id=e3_ok)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), e3_blk))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), e3_ok))
    top_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")

    def _send_p3(body):
        ev_p = json.loads(body["messages"][1]["content"])["events"][0]
        db.blacklist_channel("tg_group", "p3-blk", "P3Blk")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev_p["event_id"], "action": "link_topic", "matched_topic_slug": t3_slug,
                "related_event_ids": [e3_blk], "prev_context": "基于屏蔽历史的上下文。", "delta": "正式发布。", "shift": "转折对比。",
            }],
        }, ensure_ascii=False)}}

    link_events_to_topics(top_cfg, db, notes, Analyzer(top_cfg, None, _send_p3), [{"memory_id": e3_ok}], "", moment=moment)
    link_p3 = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e3_ok,))[0]["meta_json"])["story_link"]
    assert link_p3["related_event_ids"] == []
    assert link_p3["prev_context"] == "" and link_p3["shift"] == ""

    # P2 #4 & Round 16 P2 #12: positive control compiles cleanly with ## 关键时间线,
    # then dream_topics rejects topic update when a selected cluster event becomes blacklisted before write lock.
    d_r1 = _ingest_raw(db, "wechat_mp", "d4-ok", "r14-6c", moment - timedelta(days=1), "云帆项目一号里程碑。", channel_name="D4Ok")
    d_r2 = _ingest_raw(db, "qq_group", "d4-blk-q", "r14-6d", moment, "云帆项目二号里程碑。", channel_name="D4BlkQ")
    d_e1 = db.add_event("云帆一号", "一号里程碑。", 0.85, [d_r1])
    d_e2 = db.add_event("云帆二号", "二号里程碑。", 0.85, [d_r2])
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), d_e1))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), d_e2))
    d_slug = "yunfan-dream"
    d_tid = stable_id("topic", d_slug)
    notes.write(d_tid, "topics", "云帆项目", "追踪", "## 现状与定性\n\n初始推进。\n\n## 关键时间线\n\n- 2026-04-14：起步\n", (d_e1,), slug=d_slug, extra_meta={"entity_names": ["云帆"]})
    db.execute("UPDATE events SET meta_json=? WHERE memory_id IN (?,?)", (json.dumps({"story_link": {"topic_id": d_tid, "topic_slug": d_slug, "topic_title": "云帆项目", "related_event_ids": [d_e1]}}), d_e1, d_e2))
    dream_called = []

    def _send_dream_ok(body):
        payload = json.loads(body["messages"][1]["content"])
        dream_called.append({ev["event_id"] for ev in payload["events"]})
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "title": "云帆项目", "description": "追踪",
            "body": f"## 现状与定性\n\n推进中。\n\n## 关键时间线\n\n- 2026-04-15：里程碑 [{d_e2}]\n",
            "source_ids": [d_e1, d_e2],
        }, ensure_ascii=False)}}

    dream_ok = dream_topics(top_cfg, db, notes, moment=moment, analyzer=Analyzer(top_cfg, None, _send_dream_ok))
    assert [n["memory_id"] for n in dream_ok["topic_notes"]] == [d_tid]
    assert set(notes.get_entry(d_tid)[0].source_ids) == {d_e1, d_e2}

    d_r3 = _ingest_raw(db, "qq_group", "d4-blk-3", "r14-6e", moment + timedelta(minutes=5), "云帆项目三号里程碑。", channel_name="D4Blk3")
    d_e3 = db.add_event("云帆三号", "三号里程碑。", 0.85, [d_r3])
    db.execute("UPDATE events SET created_at=?, meta_json=? WHERE memory_id=?", (
        (moment + timedelta(minutes=5)).astimezone(timezone.utc).isoformat(timespec="seconds"),
        json.dumps({"story_link": {"topic_id": d_tid, "topic_slug": d_slug, "topic_title": "云帆项目", "related_event_ids": [d_e2]}}),
        d_e3,
    ))

    def _send_dream(body):
        payload = json.loads(body["messages"][1]["content"])
        dream_called.append({ev["event_id"] for ev in payload["events"]})
        db.blacklist_channel("qq_group", "d4-blk-3", "D4Blk3")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "title": "云帆项目", "description": "追踪",
            "body": f"## 现状与定性\n\n三期突破。\n\n## 关键时间线\n\n- 2026-04-15：三号里程碑 [{d_e3}]\n",
            "source_ids": [d_e1, d_e2, d_e3],
        }, ensure_ascii=False)}}

    dream_res = dream_topics(top_cfg, db, notes, moment=moment + timedelta(minutes=10), analyzer=Analyzer(top_cfg, None, _send_dream))
    assert {d_e1, d_e2, d_e3} in dream_called
    assert dream_res["topic_notes"] == []
    assert set(notes.get_entry(d_tid)[0].source_ids) == {d_e1, d_e2}

    # 7. P2 #5a, P2 #5b & P2 #6: Bilibili web_sources channel_id filtering and select_probe_candidates fresh DB score/story_link.
    filtered_bili = filter_blocked_probe({
        "summary": "补查",
        "counts": {"local_chat": 1, "local_archive": 0, "bilibili": 2, "web": 1},
        "chat_highlights": [{"source": "wechat_group", "channel_id": "wx-ok", "channel_name": "WxOk", "snippet": "ok"}],
        "web_sources": [
            {"title": "Blk Bili", "url": "https://bili/1", "provider": "bilibili", "snippet": "b1", "channel_id": "999888"},
            {"title": "Ok Bili", "url": "https://bili/2", "provider": "bilibili", "snippet": "b2", "channel_id": "111222"},
            {"title": "Web", "url": "https://web/1", "provider": "tavily", "snippet": "w1"},
        ],
        "findings": [
            {"claim": "b1", "source": "bilibili", "kind": "bilibili_search", "url": "https://bili/1"},
            {"claim": "b2", "source": "bilibili", "kind": "bilibili_search", "url": "https://bili/2"},
        ],
        "finding_sources": [
            {"source": "bilibili", "channel_id": "999888", "channel_name": "B1", "url": "https://bili/1"},
            {"source": "bilibili", "channel_id": "111222", "channel_name": "B2", "url": "https://bili/2"},
        ],
    }, blocked_channel_matcher([{"source": "bilibili", "channel_id": "999888", "channel_name": "B1"}]))
    assert filtered_bili["counts"]["bilibili"] == 1
    assert [w["channel_id"] for w in filtered_bili["web_sources"] if w["provider"] == "bilibili"] == ["111222"]
    assert len(filtered_bili["findings"]) == 1 and filtered_bili["findings"][0]["url"] == "https://bili/2"

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    p6_item = _ingest_raw(db, "wechat_mp", "p6-ok", "r14-7a", moment, "普通低分新闻报道内容。", channel_name="P6Ok")
    p6_ev = db.add_event("低分事件", "摘要。", 0.65, [p6_item])
    stale_card = {
        "memory_id": p6_ev, "title": "低分事件", "summary": "摘要。", "score": 0.90,
        "source": "wechat_mp", "story_link": {"topic_id": t3_id, "topic_slug": t3_slug},
    }
    assert select_probe_candidates(settings, db, notes, [stale_card]) == []

    # 8. P2 #7, P2 #9, P2 #10, P2 #11, P2 #12:
    # source_channels ID-less item_id binding, TG channel_id case/NFKC normalization, currency prefixes,
    # non-adjacent repeated amounts, and offline lang tags.
    chans = source_channels([
        {"source": "wechat_mp", "channel_id": "cid-a", "channel_name": "NameA", "item_id": "it-1"},
        {"source": "wechat_mp", "channel_id": "", "channel_name": "RenamedAlias", "item_id": "it-1"},
    ])
    assert chans == {"wechat_mp": {"cid-a"}}

    kept_case_tg, _ = dedup_tg_broadcast_rows([
        {"memory_id": "tgc1", "source": "tg_group", "channel_id": "Rail-42", "channel_name": "Rail", "content": "Rail operator announced weekend maintenance notice on Line A with extra shuttle buses.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "tgc2", "source": "tg_group", "channel_id": " rail-42 ", "channel_name": "Rail", "content": "Rail operator announced weekend maintenance notice on Line A with extra shuttle buses.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_case_tg) == 2

    assert has_conflicting_scaled_amounts(
        "Issuance swung from $2M to $2B then back to $2M.",
        "Issuance swung from $2B to $2M.",
    )
    assert has_conflicting_scaled_amounts("Deal valued at US$200 million.", "Deal valued at HK$200 million.")
    assert has_conflicting_scaled_amounts("Deal valued at USD 200M.", "Deal valued at EUR 200M.")
    assert has_conflicting_lang_tags("Legacy C SDK deprecated", "Legacy C++ SDK deprecated")

    # Reduce offline fallback keeps C vs C++ separate.
    t_c = ChatTopic("tg_group", "c1", "C1", Analysis("Legacy C SDK deprecated", "Vendor deprecated legacy C SDK support.", 0.80), ("i-c",))
    t_cpp = ChatTopic("tg_group", "c2", "C2", Analysis("Legacy C++ SDK deprecated", "Vendor deprecated legacy C++ SDK support.", 0.78), ("i-cpp",))
    red_an14 = Analyzer(_config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1"), None, lambda _b: (_ for _ in ()).throw(httpx.ConnectError("down")))
    red_evts14, _ = reduce_chat_topics(red_an14, [t_c, t_cpp], "", scanned_channels=2, telegram_channels=2)
    assert len(red_evts14) == 2

    # Consolidation offline fallback keeps C vs C++ separate.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    rc1 = _ingest_raw(db, "wechat_mp", "lang-c", "r14-8a", moment, "Vendor deprecated legacy C SDK support.", channel_name="LangC")
    rc2 = _ingest_raw(db, "qq_group", "lang-cpp", "r14-8b", moment, "Vendor deprecated legacy C++ SDK support.", channel_name="LangCpp")
    db.add_event("Vendor deprecated legacy C SDK", "Vendor deprecated legacy C SDK support.", 0.80, [rc1])
    db.add_event("Vendor deprecated legacy C++ SDK", "Vendor deprecated legacy C++ SDK support.", 0.80, [rc2])
    off_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    off_an = Analyzer(off_cfg, None, lambda _b: (_ for _ in ()).throw(httpx.ConnectError("down")))
    off_con = consolidate_events(off_cfg, db, off_an, db.rows("SELECT * FROM events WHERE status='active'"))
    assert off_con["merged_groups"] == 0


def test_round15_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import filter_blocked_probe
    from app.main import create_app
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import (
        EventCandidate,
        ResolvedGroup,
        _merge_group,
        has_conflicting_scaled_amounts,
        prune_blocked_consolidation,
    )

    notes = MarkdownStore(settings.data / "notes", db)
    moment = datetime(2026, 4, 16, 10, 0, tzinfo=LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # 1. P1 #1 & P2 #8: analysis_groups skips mid-analysis blacklisted items cleanly;
    # Chat Reduce blocking a single TG group's representative promotes surviving folded copy cleanly.
    hi_tg = _ingest_raw(db, "tg_group", "tg-hi-blk15", "r15-1a", moment, "加星频道突发公告。", channel_name="HiBlk15", highlighted=True)
    fold_msg = "快讯：星港码头今晨完成全部大型港口起重设备联调测试，正式宣布投入运营并接待首艘货轮靠泊。"
    fold_rep = _ingest_raw(db, "tg_group", "tg-fold-rep", "r15-1b", moment - timedelta(seconds=2), fold_msg, channel_name="FoldRep", extra={"tg_kind": "channel"})
    fold_c1 = _ingest_raw(db, "tg_group", "tg-fold-c1", "r15-1c", moment - timedelta(seconds=1), fold_msg, channel_name="FoldC1", extra={"tg_kind": "channel"})
    fold_c2 = _ingest_raw(db, "tg_group", "tg-fold-c2", "r15-1d", moment, fold_msg, channel_name="FoldC2", extra={"tg_kind": "channel"})
    db.set_channel_tier("tg_group", "tg-fold-rep", "high")

    def _analyze_and_blk(self, groups_in, _ref):
        db.blacklist_channel("tg_group", "tg-hi-blk15", "HiBlk15")
        return [Analysis("突发公告", "加星频道突发公告。", 0.90, ["要点"], ["星港"]) for _ in groups_in]

    monkeypatch.setattr(Analyzer, "analyze_batch", _analyze_and_blk)
    monkeypatch.setattr(digest, "map_chat_batches", lambda _an, _b, _r: MapResult(
        [ChatTopic("tg_group", "tg-fold-c1", "FoldC1", Analysis("星港投运", "设备调试完成正式投运。", 0.80, ["投运"], []), (fold_rep["memory_id"],))],
        {fold_rep["memory_id"]},
        {("tg_group", "tg-fold-c1"), ("tg_group", "tg-fold-c2")},
    ))

    def _reduce_blk_rep(*_a, **_kw):
        db.blacklist_channel("tg_group", "tg-fold-rep", "FoldRep")
        return ([ChatEvent(
            Analysis("星港码头正式投运", "设备调试完成正式投运。", 0.80, ["调试完成"], []),
            (fold_rep["memory_id"],),
            ({"source": "tg_group", "channel_id": "tg-fold-c1", "channel_name": "FoldC1", "summary": "ok", "score": 0.80, "item_ids": [fold_c1["memory_id"], fold_c2["memory_id"]]},),
        )], "已扫描")

    monkeypatch.setattr(digest, "reduce_chat_topics", _reduce_blk_rep)
    cfg15 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="true", TG_DISTILL_ENABLED="true", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    digest._digest(cfg15, db, moment, "am")
    assert [e for e in db.rows("SELECT * FROM events WHERE status='active'") if e["title"] in ("突发公告", "星港码头正式投运")] == []
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (hi_tg["memory_id"],)) == []
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (fold_c1["memory_id"],)) == []
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (fold_c2["memory_id"],)) == []
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (fold_rep["memory_id"],))[0]["disposition"] == "filtered"
    retry_items = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_STATE,))[0]["value"])
    retry_groups = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_DEDUP_GROUPS_STATE,))[0]["value"])
    assert fold_c1["memory_id"] in retry_items and fold_c2["memory_id"] in retry_items
    assert fold_c2["memory_id"] in retry_groups.get(fold_c1["memory_id"], [])

    # 2. P1 #2: _merge_group rejects merge when a mixed event loses a contributor whose ID was only in events.sources.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    mx_wx = _ingest_raw(db, "wechat_mp", "mx-wx", "r15-2a", moment, "联合公告显示一期工程验收。", channel_name="MxWx")
    mx_tg = _ingest_raw(db, "tg_group", "mx-tg", "r15-2b", moment, "轮渡航线今日起临时停航。", channel_name="MxTgSafe")
    mx_qq = _ingest_raw(db, "qq_group", "mx-qq", "r15-2c", moment, "一期工程验收并补充说明。", channel_name="MxQQ")
    eid_mx = db.add_event("一期工程验收与停航", "包含停航信息。", 0.82, [mx_wx, mx_tg])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (mx_tg["memory_id"],))
    eid_qq = db.add_event("一期工程验收", "补充验收详情。", 0.80, [mx_qq])
    cand_mx = EventCandidate(eid_mx, "一期工程验收与停航", "包含停航信息。", (), 0.82, 0.82, [
        {"source": "wechat_mp", "channel_id": "mx-wx", "channel_name": "MxWx", "item_id": mx_wx["memory_id"]},
        {"source": "tg_group", "channel_id": "", "channel_name": "MxTgSafe", "item_id": mx_tg["memory_id"]},
    ], [mx_wx, mx_tg], False, False, {}, moment.isoformat())
    cand_qq = EventCandidate(eid_qq, "一期工程验收", "补充验收详情。", (), 0.80, 0.80, [
        {"source": "qq_group", "channel_id": "mx-qq", "channel_name": "MxQQ", "item_id": mx_qq["memory_id"]},
    ], [mx_qq], False, False, {}, moment.isoformat())
    db.blacklist_channel("tg_group", "mx-tg", "MxTg")
    assert _merge_group(db, ResolvedGroup([cand_mx, cand_qq], "合并包含停航", "仍提及轮渡停航。", ()), cand_mx, [eid_qq]) is False

    # 3. P1 #4, P2 #4, P2 #5: 404 detail + topic filtering + >200 pagination + empty-blacklist corroboration normalization.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    t_id15 = stable_id("topic", "r15-topic-4")
    notes.write(t_id15, "topics", "主题四", "说明", "## 现状\n\n测试", slug="r15-topic-4")
    old_ok = _ingest_raw(db, "wechat_mp", "ok-old-201", "r15-3a", moment - timedelta(hours=5), "第201条合法事件。", channel_name="Ok201")
    eid_201 = db.add_event("合法旧事件", "第201条。", 0.83, [old_ok])
    db.execute(
        "UPDATE events SET created_at=?, meta_json=? WHERE memory_id=?",
        (
            (moment - timedelta(hours=5)).astimezone(timezone.utc).isoformat(timespec="seconds"),
            json.dumps({"consolidation": {"base_score": 0.80, "corroboration_bonus": 0.03}, "story_link": {"topic_id": t_id15, "topic_slug": "r15-topic-4"}}),
            eid_201,
        ),
    )
    # Verify empty-blacklist normalizes stale score 0.83 -> 0.80 on GET /api/events (P2 #5).
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        rows_no_blk = client.get("/api/events", headers=auth_headers).json()
        assert rows_no_blk[0]["memory_id"] == eid_201 and rows_no_blk[0]["score"] == pytest.approx(0.80)

        # Add 205 newer blocked events (one with anonymous perspective & topic link).
        blk_anon_item = _ingest_raw(db, "tg_group", "blk-205", "r15-anon", moment, "全屏蔽含匿名视角事件。", channel_name="Blk205")
        eid_anon = db.add_event("含匿名视角全屏蔽事件", "不应可见。", 0.85, [blk_anon_item])
        db.execute(
            "UPDATE events SET created_at=?, meta_json=? WHERE memory_id=?",
            (
                moment.astimezone(timezone.utc).isoformat(timespec="seconds"),
                json.dumps({
                    "consolidation": {"perspectives": [{"summary": "匿名综述", "item_ids": []}]},
                    "story_link": {"topic_id": t_id15, "topic_slug": "r15-topic-4"},
                }, ensure_ascii=False),
                eid_anon,
            ),
        )
        for idx in range(205):
            bi = _ingest_raw(db, "tg_group", "blk-205", f"r15-b-{idx}", moment + timedelta(seconds=idx + 1), f"批量屏蔽事件 {idx}", channel_name="Blk205")
            be = db.add_event(f"屏蔽 {idx}", f"摘要 {idx}", 0.80, [bi])
            db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment + timedelta(seconds=idx + 1)).astimezone(timezone.utc).isoformat(timespec="seconds"), be))
        db.blacklist_channel("tg_group", "blk-205", "Blk205")

        assert client.get(f"/api/events/{eid_anon}", headers=auth_headers).status_code == 404
        topic_evs = db.get_topic_events(t_id15, slug="r15-topic-4", source_ids=[eid_anon, eid_201])
        assert [e["memory_id"] for e in topic_evs] == [eid_201]
        feed_ids = [e["memory_id"] for e in client.get("/api/events", headers=auth_headers).json()]
        assert feed_ids == [eid_201]

    # 4. P1 #5: Archived reports use reanalyzed live text instead of blocked snapshot prose.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    rep_wx = _ingest_raw(db, "wechat_mp", "rep-wx", "r15-4a", moment, "净版新闻进展描述。", channel_name="RepWx")
    rep_tg = _ingest_raw(db, "tg_group", "rep-tg", "r15-4b", moment, "屏蔽频道独占错误传闻。", channel_name="RepTg")
    eid_rep = db.add_event("净版标题", "净版新闻进展描述。", 0.80, [rep_wx, rep_tg], key_points=["净版要点"])
    # Simulate old archived report still carrying blocked TG claim in snapshot text before reanalysis removed rep_tg.
    old_report_content = {
        "headline": "旧早报",
        "overview": {"summary": "包含屏蔽传闻的总览", "highlights": []},
        "events": [{
            "memory_id": eid_rep,
            "title": "旧版含屏蔽标题",
            "summary": "包含屏蔽频道独占错误传闻的旧摘要。",
            "key_points": ["屏蔽独占旧要点"],
            "score": 0.83,
            "source": "tg_group",
            "channel_id": "rep-tg",
            "channel_name": "RepTg",
            "sources": [
                {"source": "wechat_mp", "channel_id": "rep-wx", "channel_name": "RepWx", "item_id": rep_wx["memory_id"]},
                {"source": "tg_group", "channel_id": "rep-tg", "channel_name": "RepTg", "item_id": rep_tg["memory_id"]},
            ],
        }],
    }
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", ("rep-15", "2026-04-16", "am", moment.isoformat(), json.dumps(old_report_content, ensure_ascii=False)))
    db.blacklist_channel("tg_group", "rep-tg", "RepTg")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        latest_rep = client.get("/api/reports/latest", headers=auth_headers).json()[0]
        card = latest_rep["content"]["events"][0]
        assert card["title"] == "净版标题" and card["summary"] == "净版新闻进展描述。" and card["key_points"] == ["净版要点"]
        assert "独占错误传闻" not in json.dumps(latest_rep["content"], ensure_ascii=False)

    # 5. P1 #6, P1 #7, P1 #8, P2 #3, P2 #11:
    # Local search events.sources item_id block binding, padded tier join, chat contributor blocking before commit & on read,
    # archive_sources summary invalidation + count recompute, and legacy Bilibili URL binding via finding_sources.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_tiers")
    now_local = datetime.now(LOCAL_ZONE)
    hi_pad = _ingest_raw(db, "tg_group", "\tpad-hi\t", "r15-5a", now_local, "星港量子总线核心架构发布详情。", channel_name="PadHi")
    db.set_channel_tier("tg_group", "pad-hi", "high")
    salv_hi = salvage_local_evidence(db, ["星港量子总线"])
    assert any(item.item_id == hi_pad["memory_id"] and item.channel_tier == "high" for item in salv_hi)

    src_blk = _ingest_raw(db, "tg_group", "src-blk-id", "r15-5b", now_local, "云海光刻机内部报价流出详情。", channel_name="OrigBlk")
    db.add_event("云海报价", "报价摘要", 0.80, [src_blk])
    db.execute("UPDATE raw_items SET channel_id='', channel_name='SafeRenamed' WHERE memory_id=?", (src_blk["memory_id"],))
    db.blacklist_channel("tg_group", "src-blk-id", "OrigBlk")
    assert salvage_local_evidence(db, ["云海光刻机"]) == []

    # Probe commit checks neighbor contributors & archive_sources read filtering invalidates synthesized summary.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    anchor_r = _ingest_raw(db, "tg_group", "chat-anc", "r15-5c", now_local, "天璇 芯片 测试正式开启讨论。", channel_name="ChatAnc")
    nbr_same = _ingest_raw(db, "tg_group", "chat-anc", "r15-5e", now_local + timedelta(minutes=2), "同一群内的邻居敏感发言内容。", channel_name="ChatAnc")
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id IN (?,?)", (anchor_r["memory_id"], nbr_same["memory_id"]))
    ev_n = db.add_event("隐含视角", "敏感", 0.70, [nbr_same])
    db.execute("UPDATE events SET sources='[]', meta_json=? WHERE memory_id=?", (json.dumps({"consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "anc-only-blk", "channel_name": "ChatAnc", "item_ids": [nbr_same["memory_id"]]}]}}), ev_n))
    probe_host = _ingest_raw(db, "wechat_mp", "probe-host", "r15-5f", now_local + timedelta(minutes=5), "天璇 芯片 主事件追踪。", channel_name="ProbeHost")
    eid_probe = db.add_event("天璇 芯片 主事件", "天璇 芯片 追踪。", 0.85, [probe_host])
    arch_1 = _ingest_raw(db, "wechat_mp", "arch-1", "r15-5g", now_local - timedelta(hours=1), "天璇 芯片 存档一报告库存 9876 台。", channel_name="Arch1", url="https://arch.test/1")
    arch_2 = _ingest_raw(db, "wechat_mp", "arch-2", "r15-5h", now_local - timedelta(hours=1), "天璇 芯片 存档二报告量产启动。", channel_name="Arch2", url="https://arch.test/2")

    p_cfg = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1")

    def _probe_send(body):
        user_payload = json.loads(body["messages"][1]["content"])
        if "evidence" in user_payload:
            ev_list = user_payload["evidence"]
            target_eid = next(row["evidence_id"] for row in ev_list if row["kind"] == "local_archive" and "量产启动" in row["snippet"])
            # Blacklist neighbor perspective channel mid-probe before commit!
            db.blacklist_channel("tg_group", "anc-only-blk", "ChatAnc")
            return {"finish_reason": "stop", "message": {"content": json.dumps({
                "summary": "存档显示天璇芯片库存 9876 台并启动量产。",
                "findings": [{"evidence_id": target_eid, "claim": "量产启动", "source": "wechat_mp", "kind": "local_archive"}],
            }, ensure_ascii=False)}}
        return {"finish_reason": "stop", "message": {"content": json.dumps({"queries": ["天璇 芯片"]})}}

    probed = probe_event(p_cfg, db, notes, Analyzer(p_cfg, None, _probe_send), eid_probe, trigger="manual")
    assert probed is not None and len(probed["archive_sources"]) == 2
    assert probed["counts"]["local_chat"] == 0 and probed["chat_highlights"] == []
    filtered_arch = filter_blocked_probe(probed, blocked_channel_matcher([{"source": "wechat_mp", "channel_id": "arch-1", "channel_name": "Arch1"}]))
    assert filtered_arch["counts"]["local_archive"] == 1
    assert "9876" not in filtered_arch["summary"]
    assert len(filtered_arch["archive_sources"]) == 1

    filtered_legacy_bili = filter_blocked_probe({
        "summary": "B站补查",
        "counts": {"local_chat": 0, "local_archive": 0, "bilibili": 1, "web": 0},
        "chat_highlights": [],
        "web_sources": [{"title": "Old Bili", "url": "https://www.bilibili.com/video/BV1legacy", "provider": "bilibili", "snippet": "old"}],
        "findings": [{"claim": "old bili", "source": "bilibili", "kind": "bilibili_search", "url": "https://www.bilibili.com/video/BV1legacy"}],
        "finding_sources": [{"source": "bilibili", "channel_id": "777666", "channel_name": "LegacyUP", "url": "https://www.bilibili.com/video/BV1legacy"}],
    }, blocked_channel_matcher([{"source": "bilibili", "channel_id": "777666", "channel_name": "LegacyUP"}]))
    assert filtered_legacy_bili["counts"]["bilibili"] == 0 and filtered_legacy_bili["web_sources"] == []

    # 6. P1 #9, P2 #1, P2 #2, P2 #6, P2 #7, P2 #9, P2 #10:
    # _apply_link filters blocked previous_sources & clears prev_context/shift on partial drop;
    # _compiled_topic rejects partial selected event drop;
    # select_probe_candidates doesn't seed cooldown from detached stale report story_link;
    # prune_blocked_consolidation merges Old+New same item_id -> 1 identity (clears consensus);
    # dedup rejects ORIGIN/RAIL/rail second channel entry and separates 50m vs 50b.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    part_slug = "r15-partial-link"
    part_tid = stable_id("topic", part_slug)
    old_blk_it = _ingest_raw(db, "tg_group", "old-prev-blk", "r15-6p0", moment - timedelta(days=3), "历史旧报道。", channel_name="OldPrevBlk")
    old_blk_ev = db.add_event("历史旧事件", "旧。", 0.80, [old_blk_it])
    notes.write(part_tid, "topics", "星光部分追踪", "", "Context", (old_blk_ev,), slug=part_slug, extra_meta={"entity_names": ["星光"]})
    peer_ok_it = _ingest_raw(db, "wechat_mp", "peer-ok-p6", "r15-6p1", moment - timedelta(days=1), "星光草案一。", channel_name="PeerOkP6")
    peer_blk_it = _ingest_raw(db, "tg_group", "peer-blk-p6", "r15-6p2", moment - timedelta(days=1), "星光草案二。", channel_name="PeerBlkP6")
    curr_p6_it = _ingest_raw(db, "wechat_mp", "curr-p6", "r15-6p3", moment, "星光正式。", channel_name="CurrP6")
    ev_peer_ok = db.add_event("星光草案一", "一。", 0.80, [peer_ok_it])
    ev_peer_blk = db.add_event("星光草案二", "二。", 0.80, [peer_blk_it])
    ev_curr_p6 = db.add_event("星光正式", "正式。", 0.80, [curr_p6_it])
    for eid_e in (old_blk_ev, ev_peer_ok, ev_peer_blk, ev_curr_p6):
        update_entities(db, ("星光",), "星光", event_id=eid_e)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_peer_ok))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((moment - timedelta(days=1)).astimezone(timezone.utc).isoformat(timespec="seconds"), ev_peer_blk))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), ev_curr_p6))
    db.blacklist_channel("tg_group", "old-prev-blk", "OldPrevBlk")

    def _send_partial_link(body):
        ev_p = json.loads(body["messages"][1]["content"])["events"][0]
        db.blacklist_channel("tg_group", "peer-blk-p6", "PeerBlkP6")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev_p["event_id"], "action": "link_topic", "matched_topic_slug": part_slug,
                "related_event_ids": [ev_peer_ok, ev_peer_blk],
                "prev_context": "结合草案一与草案二的对比上下文。", "delta": "正式。", "shift": "与草案二矛盾。",
            }],
        }, ensure_ascii=False)}}

    cfg_top15 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    link_events_to_topics(cfg_top15, db, notes, Analyzer(cfg_top15, None, _send_partial_link), [{"memory_id": ev_curr_p6}], "", moment=moment)
    link_partial_meta = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_curr_p6,))[0]["meta_json"])["story_link"]
    assert link_partial_meta["related_event_ids"] == [ev_peer_ok]
    assert link_partial_meta["prev_context"] == "" and link_partial_meta["shift"] == ""
    assert old_blk_ev not in notes.get_entry(part_tid)[0].source_ids

    # Detached topic (P2 #6): live row recently probed has empty story_link -> stale report card's story_link must NOT cool down topic.
    det_slug = "r15-detached-topic"
    det_tid = stable_id("topic", det_slug)
    notes.write(det_tid, "topics", "分离话题", "", "Context", slug=det_slug)
    det_r1 = _ingest_raw(db, "wechat_mp", "det-ok-1", "r15-d1", now_local, "分离话题已拆链但仍刚补查的事件。", channel_name="DetOk1")
    det_r2 = _ingest_raw(db, "wechat_mp", "det-ok-2", "r15-d2", now_local, "同话题新候选事件应当可补查。", channel_name="DetOk2", highlighted=True)
    det_e1 = db.add_event("已拆链事件", "已补查。", 0.85, [det_r1])
    det_e2 = db.add_event("同话题新事件", "应当入选。", 0.85, [det_r2])
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"probe": {"probed_at": now_local.isoformat()}}), det_e1))
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": {"topic_id": det_tid, "topic_slug": det_slug}}), det_e2))
    det_cards = [
        {"memory_id": det_e1, "title": "已拆链事件", "summary": "已补查。", "score": 0.85, "source": "wechat_mp", "story_link": {"topic_id": det_tid, "topic_slug": det_slug}},
        {"memory_id": det_e2, "title": "同话题新事件", "summary": "应当入选。", "score": 0.85, "source": "wechat_mp", "story_link": {"topic_id": det_tid, "topic_slug": det_slug}},
    ]
    assert [c["memory_id"] for c in select_probe_candidates(settings, db, notes, det_cards)] == [det_e2]
    pruned_id_first = prune_blocked_consolidation(
        {"consolidation": {"verification": {"consensus": ["多源达成共识。"], "single_source": [], "conflicts": []}}},
        [{"source": "qq_group", "channel_id": "blk-p2", "channel_name": "BlkP2"}],
        [
            {"source": "tg_group", "channel_id": "", "channel_name": "OldName", "item_id": "shared-it"},
            {"source": "tg_group", "channel_id": "cid-real", "channel_name": "NewName", "item_ids": ["shared-it"]},
        ],
    )
    assert pruned_id_first["consolidation"].get("verification") is None

    long_p9 = "央行今日正式宣布全面调整外汇储备流动性操作规则及公开市场短期融资便利工具投放安排，并将自下周一起正式施行。"
    kept_origin_case, _ = dedup_tg_broadcast_rows([
        {"memory_id": "k1", "source": "tg_group", "channel_id": "origin", "channel_name": "Origin", "content": long_p9, "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "k2", "source": "tg_group", "channel_id": "RAIL", "channel_name": "RailUp", "content": long_p9, "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "k3", "source": "tg_group", "channel_id": "rail", "channel_name": "RailLo", "content": long_p9, "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_origin_case) == 2

    assert has_conflicting_scaled_amounts("Company posted 50m revenue.", "Company posted 50b revenue.")
    kept_bare_mb, _ = dedup_tg_broadcast_rows([
        {"memory_id": "bm1", "source": "tg_group", "channel_id": "c1", "channel_name": "C1", "content": "Audited annual revenue reached 50m after final adjustments across divisions.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
        {"memory_id": "bm2", "source": "tg_group", "channel_id": "c2", "channel_name": "C2", "content": "Audited annual revenue reached 50b after final adjustments across divisions.", "url": "", "timestamp": moment.isoformat(), "extra": {"tg_kind": "channel"}},
    ])
    assert len(kept_bare_mb) == 2

    # Late blacklist runner-up selection when DIGEST_MAX_EVENTS=1 (P2 #7).
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    top1_it = _ingest_raw(db, "wechat_mp", "top1-blk", "r15-7a", moment, "第一名新闻稍后被屏蔽。", channel_name="Top1")
    top2_it = _ingest_raw(db, "wechat_mp", "top2-ok", "r15-7b", moment, "第二名新闻应替补入选。", channel_name="Top2")
    e_top1 = db.add_event("第一名新闻", "第一名摘要。", 0.95, [top1_it])
    e_top2 = db.add_event("第二名新闻", "第二名摘要。", 0.85, [top2_it])
    db.mark_reviewed([top1_it["memory_id"], top2_it["memory_id"]], "event")
    db.execute("UPDATE events SET created_at=? WHERE memory_id IN (?,?)", (moment.astimezone(timezone.utc).isoformat(timespec="seconds"), e_top1, e_top2))

    def _blk_top1_on_summary(_self, _grouped, _ref):
        db.blacklist_channel("wechat_mp", "top1-blk", "Top1")
        return {"headline": "晚报", "overview": {"summary": "概览。", "highlights": []}}

    monkeypatch.setattr(Analyzer, "summarize_report", _blk_top1_on_summary)
    res_pool = digest._digest(
        _config(settings, MAGPIE_API_KEY="", DIGEST_MAX_EVENTS="1", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false"),
        db, moment, "pm",
    )
    assert res_pool["events"] == 1
    rep_pool = json.loads(db.rows("SELECT content FROM reports ORDER BY created_at DESC LIMIT 1")[0]["content"])
    assert [e["memory_id"] for e in rep_pool["events"]] == [e_top2]


def test_round16_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import event_sources, filter_blocked_attribution, filter_blocked_probe, has_attributable_survival
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import (
        EventCandidate,
        ResolvedGroup,
        _merge_group,
        _participating_sources,
        has_conflicting_bare_scale_units,
    )
    from app.search import probe
    from app.search.web import ProbeEvidence

    notes = MarkdownStore(settings.memory, db)
    moment = datetime(2026, 4, 17, 10, 0, tzinfo=LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # 1. P1 #3 & P2 #5: Mid-Reduce blocked TG fold_rep defers surviving copies into CHAT_RETRY_STATE
    # without publishing fold_rep's prose, and retry succeeds even after the 36h lookback window.
    fold_msg = "快讯：东港大桥主缆今日凌晨完成全部应力检验，正式通车并恢复港口重载货运通道。"
    fold_rep = _ingest_raw(db, "tg_group", "r16-rep", "r16-1a", moment - timedelta(seconds=2), fold_msg, channel_name="R16Rep", extra={"tg_kind": "channel"})
    fold_c1 = _ingest_raw(db, "tg_group", "r16-c1", "r16-1b", moment - timedelta(seconds=1), fold_msg, channel_name="R16C1", extra={"tg_kind": "channel"})
    fold_c2 = _ingest_raw(db, "tg_group", "r16-c2", "r16-1c", moment, fold_msg, channel_name="R16C2", extra={"tg_kind": "channel"})
    monkeypatch.setattr(digest, "map_chat_batches", lambda _an, _b, _r: MapResult(
        [ChatTopic("tg_group", "r16-c1", "R16C1", Analysis("东港通车", "大桥正式通车。", 0.82, ["通车"], []), (fold_rep["memory_id"],))],
        {fold_rep["memory_id"]},
        {("tg_group", "r16-c1"), ("tg_group", "r16-c2")},
    ))

    def _reduce_blk(*_a, **_kw):
        db.blacklist_channel("tg_group", "r16-rep", "R16Rep")
        return ([ChatEvent(
            Analysis("东港大桥通车", "被屏蔽代表编写的摘要。", 0.82, ["恢复货运"], []),
            (fold_rep["memory_id"],),
            ({"source": "tg_group", "channel_id": "r16-c1", "channel_name": "R16C1", "summary": "ok", "score": 0.82, "item_ids": [fold_c1["memory_id"], fold_c2["memory_id"]]},),
        )], "已扫描")

    monkeypatch.setattr(digest, "reduce_chat_topics", _reduce_blk)
    cfg16 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="true", TG_DISTILL_ENABLED="true", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    digest._digest(cfg16, db, moment, "am")
    assert [e for e in db.rows("SELECT * FROM events WHERE status='active'") if e["title"] == "东港大桥通车"] == []
    retry_items = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_STATE,))[0]["value"])
    retry_groups = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_DEDUP_GROUPS_STATE,))[0]["value"])
    assert fold_c1["memory_id"] in retry_items and fold_c2["memory_id"] in retry_items
    assert fold_c2["memory_id"] in retry_groups.get(fold_c1["memory_id"], [])

    # Retry 48h later (past the 36h window) must pick up deferred fold_c1/fold_c2 and commit cleanly.
    seen_retry_ids: list[str] = []

    def _map_retry(_an, batches, _ref):
        seen_retry_ids.extend(row["memory_id"] for batch in batches for row in batch.refs.values())
        return MapResult(
            [ChatTopic("tg_group", "r16-c1", "R16C1", Analysis("东港大桥恢复货运", "存活副本补充通车信息。", 0.82, ["通车"], []), (fold_c1["memory_id"],))],
            {fold_c1["memory_id"]},
            {("tg_group", "r16-c1")},
        )

    monkeypatch.setattr(digest, "map_chat_batches", _map_retry)
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([ChatEvent(
        Analysis("东港大桥恢复货运", "存活副本补充通车信息。", 0.82, ["通车"], []),
        (fold_c1["memory_id"],),
        ({"source": "tg_group", "channel_id": "r16-c1", "channel_name": "R16C1", "summary": "ok", "score": 0.82, "item_ids": [fold_c1["memory_id"]]},),
    )], "已扫描"))
    digest._digest(cfg16, db, moment + timedelta(hours=48), "am")
    assert fold_c1["memory_id"] in seen_retry_ids
    disps16 = {
        row["item_id"]: row["disposition"]
        for row in db.rows("SELECT item_id, disposition FROM reviewed_items WHERE item_id IN (?, ?)", (fold_c1["memory_id"], fold_c2["memory_id"]))
    }
    assert disps16 == {fold_c1["memory_id"]: "event", fold_c2["memory_id"]: "deduped"}
    assert [e for e in db.rows("SELECT * FROM events WHERE status='active'") if e["title"] == "东港大桥恢复货运"] != []

    # 2. P1 #4: WeChat MP upgrade suppresses or skips commit when channel is blacklisted mid-digest.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    db.execute("DELETE FROM job_state WHERE name IN (?, ?, ?)", (digest.CHAT_RETRY_STATE, digest.CHAT_RETRY_COUNTS, digest.CHAT_DEDUP_GROUPS_STATE))
    mp_url = "https://mp.weixin.qq.com/s?__biz=MzAw&mid=100&idx=1&sn=abc"
    mp_old = _ingest_raw(db, "wechat_mp", "mp-up-blk", "r16-2a", moment - timedelta(hours=2), "海星芯片首批测试报告。", channel_name="MpUp", url=mp_url)
    mp_eid = db.add_event("海星芯片初始报道", "初始报道摘要。", 0.80, [mp_old])
    db.mark_reviewed([mp_old["memory_id"]], "event")
    mp_long = "海星芯片首批测试报告。\n" + ("补充量产时间表与功耗实测数据。" * 60)
    mp_new = _ingest_raw(db, "wechat_mp", "mp-up-blk", "r16-2b", moment, mp_long, channel_name="MpUp", url=mp_url)
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda _self, groups_in, _ref: [])
    analyze_calls: list[str] = []

    def _upgrade_and_blk(_self, *_a, **_kw):
        analyze_calls.append("called")
        db.blacklist_channel("wechat_mp", "mp-up-blk", "MpUp")
        return Analysis("海星芯片升级标题", "升级后摘要。", 0.92, ["量产"], [])

    monkeypatch.setattr(Analyzer, "analyze", _upgrade_and_blk)
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult([], set(), set()))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))
    digest._digest(cfg16, db, moment, "pm")
    assert analyze_calls == ["called"]
    mp_row = db.rows("SELECT title, summary FROM events WHERE memory_id=?", (mp_eid,))[0]
    assert (mp_row["title"], mp_row["summary"]) == ("海星芯片初始报道", "初始报道摘要。")
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (mp_new["memory_id"],)) == []

    # 3. P1 #5, P2 #6 & P2 #9: Name-collision rescue via active-event ID binding in local search & probe
    # (no KeyError in _event_item_state), mixed-case tg_group tiers, and _local_hit channel_id neighbor filtering.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_tiers")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    db.blacklist_channel("tg_group", "@bad-chan", "SharedDisplay")
    db.set_channel_tier("tg_group", "@GoodChan", "high", "SharedDisplay")
    assert db.channel_tier_map(["tg_group"])[("tg_group", "goodchan")] == "high"

    now_m = datetime.now(LOCAL_ZONE)
    r_good = _ingest_raw(db, "tg_group", "@goodchan", "r16-3a", now_m, "深海光缆维护如期完成。", channel_name="SharedDisplay", highlighted=True, extra={"tg_kind": "channel"})
    r_nbr_same = _ingest_raw(db, "tg_group", "@goodchan", "r16-3b", now_m + timedelta(minutes=1), "同一频道的后续补充通知。", channel_name="SharedDisplay", extra={"tg_kind": "channel"})
    r_nbr_other = _ingest_raw(db, "tg_group", "@other-good", "r16-3c", now_m + timedelta(minutes=2), "不应串台的另一频道公告。", channel_name="SharedDisplay", extra={"tg_kind": "channel"})
    r_tier = _ingest_raw(db, "tg_group", "@goodchan", "r16-3d", now_m - timedelta(minutes=5), "深海光缆日常巡检指标正常。", channel_name="GoodDisplay", extra={"tg_kind": "channel"})
    ev_good = db.add_event("深海光缆维护完成", "主维护通知。", 0.85, [r_good])
    ev_other = db.add_event("另一频道事件", "不应串台。", 0.70, [r_nbr_other])
    db.execute(
        "UPDATE raw_items SET channel_id='' WHERE memory_id IN (?,?,?)",
        (r_good["memory_id"], r_nbr_same["memory_id"], r_nbr_other["memory_id"]),
    )
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_id": "@goodchan", "channel_name": "SharedDisplay", "item_id": r_good["memory_id"]}]), ev_good),
    )
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_id": "@other-good", "channel_name": "SharedDisplay", "item_id": r_nbr_other["memory_id"]}]), ev_other),
    )

    cands = select_probe_candidates(
        _config(settings, ACTIVE_SEARCH_ENABLED="true"),
        db, notes,
        [{"memory_id": ev_good, "title": "深海光缆维护完成", "summary": "主维护通知。", "score": 0.90, "source": "tg_group"}],
    )
    assert [c["memory_id"] for c in cands] == [ev_good]

    local_hits = salvage_local_evidence(db, ["深海光缆维护"])
    good_hit = next(hit for hit in local_hits if hit.item_id == r_good["memory_id"])
    assert good_hit.channel_id == "@goodchan"
    assert "不应串台" not in good_hit.snippet
    assert all(c.get("item_id") != r_nbr_other["memory_id"] for c in good_hit.contributors)

    tier_hits = salvage_local_evidence(db, ["深海光缆日常巡检"])
    tier_hit = next(hit for hit in tier_hits if hit.item_id == r_tier["memory_id"])
    assert tier_hit.channel_tier == "high"

    probe_good = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, ev_good, trigger="manual")
    assert probe_good is not None

    # 4. P1 #6 & P1 #7: probe_event persists contributor attribution and aborts commit on mid-probe shrinkage.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM event_items")
    wx_ok_p = _ingest_raw(db, "wechat_group", "wx-ok-p", "r16-4a", moment, "南山变电站启动扩容改造。", channel_name="WxOkP")
    wx_nbr_p = _ingest_raw(db, "wechat_group", "wx-nbr-p", "r16-4b", moment + timedelta(minutes=2), "南山变电站配套储能招标启动。", channel_name="WxNbrP")
    # Remove wx_nbr_p ID into same channel for _chat_neighbors pickup: share wx-ok-p in raw_items or resolve via same ID
    db.execute("UPDATE raw_items SET channel_id='wx-ok-p' WHERE memory_id=?", (wx_nbr_p["memory_id"],))
    qq_ev = _ingest_raw(db, "qq_group", "qq-p-ev", "r16-4c", moment, "南山变电站扩容消息确认。", channel_name="QqPEv")
    ev_probe_id = db.add_event("南山变电站扩容", "变电站扩容改造。", 0.88, [qq_ev])
    db.execute("DELETE FROM event_items WHERE item_id=?", (wx_nbr_p["memory_id"],))

    monkeypatch.setattr(probe, "salvage_local_evidence", lambda *_a, **_kw: [
        ProbeEvidence(
            "local_chat", "wechat_group", "wx-ok-p", "WxOkP", "normal",
            "南山变电站扩容补查线索", "完整群聊线索。", "", moment.isoformat(), wx_ok_p["memory_id"], 2,
            contributors=(
                {"item_id": wx_ok_p["memory_id"], "source": "wechat_group", "channel_id": "wx-ok-p", "channel_name": "WxOkP"},
                {"item_id": wx_nbr_p["memory_id"], "source": "wechat_group", "channel_id": "wx-nbr-blk", "channel_name": "WxNbrBlk"},
            ),
        )
    ])
    probe_out = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, ev_probe_id, trigger="manual")
    assert probe_out is not None
    assert len(probe_out["finding_sources"][0]["contributors"]) == 2
    blk_probe = filter_blocked_probe(
        probe_out,
        blocked_channel_matcher([{"source": "wechat_group", "channel_id": "wx-nbr-blk", "channel_name": "WxNbrBlk"}]),
    )
    assert blk_probe["findings"] == [] and blk_probe["finding_sources"] == []

    # P1 #7: mid-probe blacklist of one of a mixed event's channels aborts commit.
    mix_qq = _ingest_raw(db, "qq_group", "mix-qq-16", "r16-4d", moment, "北湖数据中心开工。", channel_name="MixQQ16")
    mix_wx = _ingest_raw(db, "wechat_mp", "mix-wx-16", "r16-4e", moment, "北湖数据中心投建消息。", channel_name="MixWX16")
    ev_mix = db.add_event("北湖数据中心开工", "开工报道。", 0.86, [mix_qq, mix_wx])

    def _shrink_mid_probe(*_a, **_kw):
        db.blacklist_channel("qq_group", "mix-qq-16", "MixQQ16")
        return [ProbeEvidence("web", "tavily", "", "", "normal", "外部报道", "外部佐证。", "https://ex/1", moment.isoformat(), "", 0)]

    monkeypatch.setattr(probe, "salvage_local_evidence", _shrink_mid_probe)
    assert probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, ev_mix, trigger="manual") is None
    mix_meta = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_mix,))[0]["meta_json"])
    assert "probe" not in mix_meta

    # 5. P1 #8 & P2 #11: story_link sanitization in get_event_detail / get_topic_events / format_reports,
    # recomputed topic event scores, and GET /api/topics/{topic_id} source_ids + event_count filtering.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    t16_slug = "r16-topic"
    t16_id = stable_id("topic", t16_slug)
    blk_r16 = _ingest_raw(db, "tg_group", "sl-blk", "r16-5a", moment - timedelta(hours=2), "已屏蔽历史线索。", channel_name="SlBlk")
    ok_r16 = _ingest_raw(db, "wechat_mp", "sl-ok", "r16-5b", moment - timedelta(hours=1), "合法阶段线索。", channel_name="SlOk")
    cur_r16 = _ingest_raw(db, "qq_group", "sl-cur", "r16-5c", moment, "当前进展报道。", channel_name="SlCur")
    e_sl_blk = db.add_event("屏蔽历史", "历史。", 0.80, [blk_r16])
    e_sl_ok = db.add_event("合法阶段", "阶段。", 0.82, [ok_r16])
    e_sl_cur = db.add_event("当前进展", "进展。", 0.85, [cur_r16, blk_r16])
    db.execute(
        "UPDATE events SET score=0.91, meta_json=? WHERE memory_id=?",
        (
            json.dumps({
                "consolidation": {"base_score": 0.81, "corroboration_bonus": 0.10},
                "story_link": {
                    "topic_id": t16_id, "topic_slug": t16_slug, "topic_title": "专题16",
                    "related_event_ids": [e_sl_blk, e_sl_ok],
                    "prev_context": "引用被屏蔽前文", "shift": "转折对比", "delta": "最新进展",
                },
            }),
            e_sl_cur,
        ),
    )
    notes.write(t16_id, "topics", "专题16", "说明", "## 现状与定性\n\n跟踪。\n\n## 关键时间线\n\n- 2026-04-17：跟踪\n", (e_sl_blk, e_sl_ok, e_sl_cur), slug=t16_slug)
    db.blacklist_channel("tg_group", "sl-blk", "SlBlk")

    detail_cur = db.get_event_detail(e_sl_cur, "owner@example.test")
    assert detail_cur["story_link"]["related_event_ids"] == [e_sl_ok]
    assert detail_cur["story_link"]["prev_context"] == "" and detail_cur["story_link"]["shift"] == ""
    assert detail_cur["story_link"]["delta"] == "最新进展"

    topic_evs = db.get_topic_events(t16_id)
    cur_in_topic = next(e for e in topic_evs if e["memory_id"] == e_sl_cur)
    assert cur_in_topic["score"] == 0.81
    assert cur_in_topic["story_link"]["related_event_ids"] == [e_sl_ok]
    assert cur_in_topic["story_link"]["prev_context"] == "" and cur_in_topic["story_link"]["shift"] == ""

    db.execute("DELETE FROM reports")
    rep16_id = "rep-16-sl"
    db.execute(
        "INSERT INTO reports VALUES (?,?,?,?,?)",
        (
            rep16_id,
            str(moment.date()),
            "am",
            moment.isoformat(),
            json.dumps({
                "date": str(moment.date()), "period": "am", "headline": "早报", "overview": {"summary": "概览。", "highlights": []},
                "events": [{
                    "memory_id": e_sl_cur, "title": "当前进展", "summary": "进展。", "score": 0.81,
                    "sources": [{"source": "qq_group", "channel_id": "sl-cur", "channel_name": "SlCur", "item_id": cur_r16["memory_id"]}],
                    "story_link": {
                        "topic_id": t16_id, "topic_slug": t16_slug, "topic_title": "专题16",
                        "related_event_ids": [e_sl_blk, e_sl_ok], "prev_context": "屏蔽前文", "shift": "对比", "delta": "新增",
                    },
                }],
            }, ensure_ascii=False),
        ),
    )

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        rep_resp = client.get(f"/api/reports/{rep16_id}", headers=auth_headers)
        assert rep_resp.status_code == 200
        rep_ev = rep_resp.json()["content"]["events"][0]
        card_sl = rep_ev["story_link"]
        meta_sl = rep_ev["meta"]["story_link"]
        assert meta_sl["related_event_ids"] == [e_sl_ok]
        assert meta_sl["prev_context"] == "" and meta_sl["shift"] == ""
        assert card_sl["prev_context"] == "" and card_sl["shift"] == ""

        topic_resp = client.get(f"/api/topics/{t16_id}", headers=auth_headers)
        assert topic_resp.status_code == 200
        topic_body = topic_resp.json()
        assert topic_body["source_ids"] == [e_sl_ok, e_sl_cur]
        assert topic_body["event_count"] == 2

    # 6. P2 #1, P2 #2, P2 #3, P2 #4, P2 #7, P2 #8, P2 #10:
    # has_attributable_survival empty-source, bare uppercase unit conflict without MB false positive,
    # _participating_sources per-item_id separation, filter_blocked_attribution saved_sources priority,
    # _merge_group ID-less perspective via eligible_all_ids, create_topic partial related block abort,
    # _apply_link resolve_event_ids on previous_sources, and _compiled_topic stale title abort.
    assert has_attributable_survival([], [], [{"source": "", "summary": "blank"}], []) is False
    assert has_conflicting_bare_scale_units("Budget 50M", "Budget 50B") is True
    assert has_conflicting_bare_scale_units("Download 50MB patch", "Download 50M rows") is False

    p7_cand = EventCandidate(
        "ev-p7", "标题", "摘要。", (), 0.80, 0.80,
        [
            {"source": "tg_group", "channel_id": "", "channel_name": "SameName", "item_id": "i1"},
            {"source": "tg_group", "channel_id": "", "channel_name": "SameName", "item_id": "i2"},
        ],
        [], False, False,
        {
            "consolidation": {
                "perspectives": [
                    {"source": "tg_group", "channel_id": "cid-1", "channel_name": "SameName", "item_ids": ["i1"], "summary": "s1"},
                    {"source": "tg_group", "channel_id": "cid-2", "channel_name": "SameName", "item_ids": ["i2"], "summary": "s2"},
                ]
            }
        },
        moment.isoformat(),
    )
    aliases7, _ = _participating_sources([p7_cand], deduped_item_ids={"i1"})
    assert list(aliases7["samename"]) == [("tg_group", "cid-2", "")]

    f_src, f_items, f_persp, _, _ = filter_blocked_attribution(
        [{"source": "tg_group", "channel_id": "", "channel_name": "Dup", "item_id": "i-rescue"}],
        [{"memory_id": "i-rescue", "source": "tg_group", "channel_id": "", "channel_name": "Dup"}],
        [{"source": "tg_group", "channel_id": "@bad", "channel_name": "Dup", "item_ids": ["i-rescue"], "summary": "stale"}],
        blocked_channel_matcher([{"source": "tg_group", "channel_id": "@bad", "channel_name": "Dup"}]),
        saved_sources=[{"source": "tg_group", "channel_id": "@good", "channel_name": "Dup", "item_id": "i-rescue"}],
    )
    assert len(f_items) == 1 and len(f_src) == 1 and f_persp == []

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    p_a = _ingest_raw(db, "qq_group", "mg-a", "r16-6a", moment, "一号卫星发射成功。", channel_name="MgA")
    p_b = _ingest_raw(db, "wechat_mp", "mg-b", "r16-6b", moment, "一号卫星入轨稳定。", channel_name="MgB")
    ev_ma = db.add_event("一号卫星发射", "发射摘要。", 0.82, [p_a])
    ev_mb = db.add_event("一号卫星入轨", "入轨摘要。", 0.80, [p_b])
    db.blacklist_channel("qq_group", "blk-mg", "SharedMgName")
    ca = EventCandidate(ev_ma, "一号卫星发射", "发射摘要。", (), 0.82, 0.82,
                        [{"source": "qq_group", "channel_id": "mg-a", "channel_name": "MgA", "item_id": p_a["memory_id"]}],
                        [p_a], False, False, {
                            "consolidation": {
                                "perspectives": [{"source": "qq_group", "channel_name": "SharedMgName", "summary": "发射视角", "item_ids": [p_a["memory_id"]]}]
                            }
                        }, moment.isoformat())
    cb = EventCandidate(ev_mb, "一号卫星入轨", "入轨摘要。", (), 0.80, 0.80,
                        [{"source": "wechat_mp", "channel_id": "mg-b", "channel_name": "MgB", "item_id": p_b["memory_id"]}],
                        [p_b], False, False, {}, moment.isoformat())
    assert _merge_group(db, ResolvedGroup([ca, cb], "一号卫星成功入轨", "发射并入轨。", ()), ca, [ev_mb]) is True
    merged_persps = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (ev_ma,))[0]["meta_json"])["consolidation"]["perspectives"]
    assert any(p.get("summary") == "发射视角" for p in merged_persps)

    # P2 #1a & P2 #1b: create_topic aborts when one related event is blocked mid-link;
    # _compiled_topic aborts when a cited event title changed after snapshot.
    top_cfg16 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    db.blacklist_channel("tg_group", "rel-blk", "RelBlk")
    r_live = _ingest_raw(db, "wechat_mp", "rel-ok", "r16-6c", moment, "航天器测试进展。", channel_name="RelOk")
    r_dead = _ingest_raw(db, "tg_group", "rel-blk-2", "r16-6d", moment, "将被屏蔽关联。", channel_name="RelBlk2")
    e_live = db.add_event("航天器测试", "测试。", 0.80, [r_live])
    e_dead = db.add_event("关联事件", "关联。", 0.80, [r_dead])
    snap_history = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_dead,)))
    db.blacklist_channel("tg_group", "rel-blk-2", "RelBlk2")
    ev_row = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_live,)))[e_live]
    assert topics_mod._apply_link(
        db, notes, ev_row,
        {
            "action": "create_topic", "topic_slug": "r16-new-topic",
            "topic_title": "新专题", "topic_description": "说明",
            "related_event_ids": [e_dead], "delta": "增量",
        },
        {}, snap_history, moment.isoformat(),
    ) is None

    # P2 #1b: stale title fails _compiled_topic
    snap = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_live,)))
    db.execute("UPDATE events SET title='已被更新标题' WHERE memory_id=?", (e_live,))
    cluster = topics_mod._Cluster(stable_id("topic", "r16-dream-stale"), "r16-dream-stale", "新专题", {e_live})
    assert topics_mod._compiled_topic(
        db, notes, cluster, None,
        {"title": "新专题", "description": "说明", "body": f"## 现状与定性\n\n跟踪。\n\n## 关键时间线\n\n- 2026-04-17：推进 [{e_live}]\n", "source_ids": [e_live]},
        snap,
    ) is None

    # P2 #10 & P2 #3b: _apply_link resolves merged previous_sources via resolve_event_ids,
    # and _positive_events preserves highlighted ID-less item bound to an allowed channel_id.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.blacklist_channel("tg_group", "pos-blk", "PosShared")
    r_pos_ok = _ingest_raw(db, "tg_group", "pos-ok", "r16-6e", moment - timedelta(hours=2), "重要高光消息。", channel_name="PosShared", highlighted=True)
    r_pos_nxt = _ingest_raw(db, "wechat_mp", "pos-mp", "r16-6f", moment, "后续阶段跟进消息。", channel_name="PosMp")
    e_merged_src = db.add_event("待合并旧事件", "旧摘要。", 0.80, [])
    e_pos_canon = db.add_event("高光事件", "高光。", 0.85, [r_pos_ok])
    e_pos_nxt = db.add_event("后续跟进", "跟进。", 0.85, [r_pos_nxt])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_pos_ok["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([{"source": "tg_group", "channel_id": "pos-ok", "channel_name": "PosShared", "item_id": r_pos_ok["memory_id"]}]), e_pos_canon))
    db.execute("UPDATE events SET status='merged', merged_into=? WHERE memory_id=?", (e_pos_canon, e_merged_src))
    loaded_pos = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE status='active'"))
    assert e_pos_canon in topics_mod._positive_events(db, loaded_pos)
    t_m_slug = "r16-merged-prev"
    t_m_id = stable_id("topic", t_m_slug)
    notes.write(t_m_id, "topics", "合并测试专题", "说明", "## 现状与定性\n\n跟踪。\n\n## 关键时间线\n\n- 2026-04-17：跟踪\n", (e_merged_src,), slug=t_m_slug, extra_meta={"entity_names": ["卫星"]})
    linked_res = topics_mod._apply_link(
        db, notes, loaded_pos[e_pos_nxt],
        {
            "action": "link_topic", "matched_topic_slug": t_m_slug,
            "related_event_ids": [e_pos_canon], "prev_context": "前文", "delta": "跟进", "shift": "",
        },
        {t_m_slug: notes.get_entry(t_m_id)}, {e_pos_canon: loaded_pos[e_pos_canon]}, moment.isoformat(),
    )
    assert linked_res is not None
    assert notes.get_entry(t_m_id)[0].source_ids == (e_pos_canon, e_pos_nxt)


def test_round17_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import event_sources, filter_blocked_attribution, filter_blocked_probe
    from app.jobs.digest import _refresh_report_analysis
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import consolidate_events
    from app.search import probe
    from app.search.web import ProbeEvidence

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime.now(LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # 1. P1 #1, P1 #2, P2 #3, P2 #4, P2 #5:
    # - Legacy URL+timestamp match without item_id blocks local salvage.
    # - link_event_items preserves saved channel_id on ID-less raw items.
    # - Live allowed raw ID overrides stale blocked saved_sources; authoritative allowed saved_sources rescues stale perspective in _NOT_BLOCKED.
    # - Saved-source channel_id retains high tier in select_probe_candidates and _local_hit.
    # - set_channel_tier replaces differently cased TG spellings cleanly.
    db.set_channel_tier("tg_group", "@WireDesk", "high", "WireDesk")
    assert db.channel_tier_map(["tg_group"])[("tg_group", "wiredesk")] == "high"
    db.set_channel_tier("tg_group", "@wiredesk", "normal")
    assert db.channel_tier_map(["tg_group"])[("tg_group", "wiredesk")] == "normal"

    r_legacy_blk = _ingest_raw(db, "tg_group", "leg-blk17", "r17-1a", now_m, "北港油库临时管制通知。", channel_name="OldAlias", url="https://t.me/leg_blk/1")
    e_leg = db.add_event("北港油库管制", "旧别名消息。", 0.80, [r_legacy_blk])
    db.execute("UPDATE raw_items SET channel_id='', channel_name='NewAlias' WHERE memory_id=?", (r_legacy_blk["memory_id"],))
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([{"source": "tg_group", "channel_id": "leg-blk17", "channel_name": "OldAlias", "url": "https://t.me/leg_blk/1", "timestamp": r_legacy_blk["timestamp"]}]), e_leg),
    )
    db.blacklist_channel("tg_group", "leg-blk17", "OldAlias")
    assert [h for h in salvage_local_evidence(db, ["北港油库临时管制"]) if h.item_id == r_legacy_blk["memory_id"]] == []

    # P1 #2: link_event_items keeps saved channel_id for ID-less blocked item so detail stays 404.
    r_idless_blk = _ingest_raw(db, "tg_group", "blk-saved17", "r17-1b", now_m, "屏蔽频道私密信号。", channel_name="SafeAlias")
    e_keep = db.add_event("待关联事件", "初始。", 0.80, [r_idless_blk])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_idless_blk["memory_id"],))
    r_extra_ok = _ingest_raw(db, "wechat_mp", "wx-ok17", "r17-1c", now_m, "额外合法补充材料。", channel_name="WxOk17")
    db.blacklist_channel("tg_group", "blk-saved17", "RealBlkName")
    assert db.get_event_detail(e_keep, "owner@example.test") is None
    db.link_event_items(e_keep, [r_extra_ok["memory_id"]])
    detail_after_link = db.get_event_detail(e_keep, "owner@example.test")
    assert detail_after_link is not None
    assert all(it["memory_id"] != r_idless_blk["memory_id"] for it in detail_after_link["items"])

    # P2 #3: live allowed raw ID beats stale blocked saved ID; authoritative saved ID overrides stale blocked perspective in local search.
    blk_r17 = blocked_channel_matcher([{"source": "tg_group", "channel_id": "@stale-bad", "channel_name": "StaleBad"}])
    f_src3, f_it3, _, _, _ = filter_blocked_attribution(
        [{"source": "tg_group", "channel_id": "@fixed-good", "channel_name": "StaleBad", "item_id": "i-fixed"}],
        [{"memory_id": "i-fixed", "source": "tg_group", "channel_id": "@fixed-good", "channel_name": "StaleBad"}],
        [], blk_r17,
        saved_sources=[{"source": "tg_group", "channel_id": "@stale-bad", "channel_name": "StaleBad", "item_id": "i-fixed"}],
    )
    assert len(f_it3) == 1 and len(f_src3) == 1

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.blacklist_channel("tg_group", "@stale-bad", "ClashAlias")
    db.set_channel_tier("tg_group", "@hi-saved17", "high", "HiSaved17")
    r_persp_rescue = _ingest_raw(db, "tg_group", "@hi-saved17", "r17-1d", now_m, "星海卫星完成高精度校飞测试。", channel_name="HiSaved17", extra={"tg_kind": "channel"})
    e_rescue = db.add_event("星海卫星校飞", "高精度校飞完成。", 0.75, [r_persp_rescue], meta={
        "consolidation": {"perspectives": [{"source": "tg_group", "channel_id": "@stale-bad", "channel_name": "ClashAlias", "item_ids": [r_persp_rescue["memory_id"]], "summary": "old"}]},
    })
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_persp_rescue["memory_id"],))
    cands17 = select_probe_candidates(
        _config(settings, ACTIVE_SEARCH_ENABLED="true"),
        db, notes, [{"memory_id": e_rescue, "title": "星海卫星校飞", "summary": "高精度校飞完成。", "score": 0.75, "source": "tg_group"}],
    )
    assert [c["memory_id"] for c in cands17] == [e_rescue]
    hits17 = salvage_local_evidence(db, ["星海卫星"])
    rescue_hit = next(h for h in hits17 if h.item_id == r_persp_rescue["memory_id"])
    assert rescue_hit.channel_id == "@hi-saved17" and rescue_hit.channel_tier == "high"

    # 2. P1 #3, P1 #4, P1 #5, P2 #6:
    # - /api/events & _refresh_report_analysis sanitize story_link cleanly.
    # - Merged citation A -> B and deleted UUID citation clear prev_context/shift.
    # - All-blocked topic returns 404 on /api/topics/{id}; _dream_payload drops stale body; probe omits partial topic text; filter_eligible_event_ids excludes category-A email.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_blk17 = _ingest_raw(db, "tg_group", "t17-blk", "r17-2a", now_m - timedelta(hours=3), "被屏蔽历史线索。", channel_name="T17Blk")
    r_m17 = _ingest_raw(db, "wechat_mp", "t17-m", "r17-2b", now_m - timedelta(hours=2), "已并入历史事件。", channel_name="T17M")
    r_ok17 = _ingest_raw(db, "qq_group", "t17-ok", "r17-2c", now_m - timedelta(hours=1), "合法最新事件。", channel_name="T17Ok")
    r_mail_a = _ingest_raw(db, "email", "mail-a17@example.test", "r17-2d", now_m, "待办：签署年度续约合同。", channel_name="MailA17")
    e_t_blk = db.add_event("黑名单历史", "黑名单历史摘要。", 0.80, [r_blk17])
    e_t_old = db.add_event("并入前旧ID", "旧。", 0.80, [])
    e_t_surv = db.add_event("并入后新ID", "新。", 0.82, [r_m17])
    e_t_cur = db.add_event("合法新进展", "进展。", 0.86, [r_ok17])
    e_mail_a = db.add_event("续约合同待办", "需签署续约。", 0.90, [r_mail_a], meta={"email": {"category": "A", "resolved": False, "urgency": "high", "action_required": True}})
    db.execute("UPDATE events SET status='merged', merged_into=? WHERE memory_id=?", (e_t_surv, e_t_old))
    deleted_uuid = stable_id("event", "deleted-uuid-17")
    t_mix_slug, t_dead_slug = "r17-mix-topic", "r17-dead-topic"
    t_mix_id, t_dead_id = stable_id("topic", t_mix_slug), stable_id("topic", t_dead_slug)
    notes.write(t_mix_id, "topics", "混合专题", "说明", "## 现状与定性\n\n含黑名单历史摘要的旧正文。\n\n## 关键时间线\n\n- 2026-12-03：推进\n", (e_t_blk, e_t_cur), slug=t_mix_slug)
    notes.write(t_dead_id, "topics", "全灭专题", "说明", "## 现状与定性\n\n全被屏蔽。", (e_t_blk,), slug=t_dead_slug)
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({
        "story_link": {
            "topic_id": t_mix_id, "topic_slug": t_mix_slug, "topic_title": "混合专题",
            "related_event_ids": [e_t_old], "prev_context": "旧引用上下文", "shift": "转折", "delta": "新增",
        },
    }), e_t_cur))
    db.blacklist_channel("tg_group", "t17-blk", "T17Blk")

    # P1 #4: A -> B substitution clears prev_context/shift; deleted UUID is dropped & clears prev_context/shift.
    san_merged = db.sanitize_story_link({"related_event_ids": [e_t_old], "prev_context": "old", "shift": "sh", "delta": "dl"})
    assert san_merged == {"related_event_ids": [e_t_surv], "prev_context": "", "shift": "", "delta": "dl"}
    san_del = db.sanitize_story_link({"related_event_ids": [deleted_uuid, e_t_surv], "prev_context": "old", "shift": "sh", "delta": "dl"})
    assert san_del == {"related_event_ids": [e_t_surv], "prev_context": "", "shift": "", "delta": "dl"}
    assert db.filter_eligible_event_ids([e_t_cur, e_mail_a]) == [e_t_cur]

    # P1 #5: _dream_payload drops stale body when topic lost a blocked event; _event_context omits topic text.
    dream_ev = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_t_cur,)))
    dream_pay = topics_mod._dream_payload(
        topics_mod._Cluster(t_mix_id, t_mix_slug, "混合专题", {e_t_cur}, notes.get_entry(t_mix_id), (e_t_blk, e_t_cur)),
        dream_ev,
    )
    assert dream_pay["current_topic"]["body"] == ""
    monkeypatch.setattr(probe, "salvage_local_evidence", lambda *_a, **_kw: [])
    monkeypatch.setattr(probe.WebSearchRouter, "search", lambda *_a, **_kw: [])
    captured_probe_ctx: list[dict] = []
    orig_probe_ctx = probe._event_context
    monkeypatch.setattr(probe, "_event_context", lambda *a, **kw: (ctx := orig_probe_ctx(*a, **kw)) and (captured_probe_ctx.append(ctx) or ctx))
    assert probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, e_t_cur, trigger="manual") is not None
    assert captured_probe_ctx[0]["topic"]["text"] == ""
    monkeypatch.setattr(probe, "_event_context", orig_probe_ctx)

    # P1 #3: _refresh_report_analysis keeps sanitized story_link; GET /api/events strips blocked related_event_ids; GET /api/topics/{dead} -> 404.
    rep_cards = [{"memory_id": e_t_cur, "score": 0.86, "story_link": {"related_event_ids": [e_t_old]}}]
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({
        "story_link": {"topic_id": t_mix_id, "topic_slug": t_mix_slug, "topic_title": "混合专题", "related_event_ids": [e_t_blk, e_t_surv], "prev_context": "屏蔽前文", "shift": "变化", "delta": "新增"},
    }), e_t_cur))
    _refresh_report_analysis(db, rep_cards, blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()))
    assert rep_cards[0]["meta"]["story_link"]["related_event_ids"] == [e_t_surv]
    assert rep_cards[0]["story_link"]["prev_context"] == "" and rep_cards[0]["story_link"]["shift"] == ""

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        ev_list = client.get("/api/events", headers=auth_headers).json()
        cur_ev_api = next(e for e in ev_list if e["memory_id"] == e_t_cur)
        assert json.loads(cur_ev_api["meta_json"])["story_link"]["prev_context"] == ""
        assert client.get(f"/api/topics/{t_dead_id}", headers=auth_headers).status_code == 404

        # P1 #10: /api/email/actions excludes blocked category-A email from counts and items.
        assert client.get("/api/email/actions", headers=auth_headers).json()["pending_count"] == 1
        db.blacklist_channel("email", "mail-a17@example.test", "MailA17")
        actions_after_blk = client.get("/api/email/actions", headers=auth_headers).json()
        assert actions_after_blk["pending_count"] == 0 and actions_after_blk["items"] == []

    # 3. P1 #6: _apply_link aborts if event title changed mid-link; _compiled_topic aborts if A merged into B mid-Dream.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_a6 = _ingest_raw(db, "wechat_mp", "ok-a6", "r17-3a", now_m - timedelta(minutes=2), "一号火箭首飞。")
    r_b6 = _ingest_raw(db, "qq_group", "ok-b6", "r17-3b", now_m - timedelta(minutes=1), "一号火箭成功入轨。")
    e_a6 = db.add_event("火箭A", "A旧摘要。", 0.85, [r_a6])
    e_b6 = db.add_event("火箭B", "B新摘要。", 0.86, [r_b6])
    loaded6 = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE status='active'"))
    db.execute("UPDATE events SET summary='已被清洗的新摘要。' WHERE memory_id=?", (e_a6,))
    t6_slug = "r17-topic-6"
    t6_id = stable_id("topic", t6_slug)
    notes.write(t6_id, "topics", "火箭专题", "说明", "## 现状与定性\n\n跟踪。", (e_b6,), slug=t6_slug)
    assert topics_mod._apply_link(
        db, notes, loaded6[e_a6],
        {"action": "link_topic", "matched_topic_slug": t6_slug, "related_event_ids": [e_b6], "delta": "旧文本"},
        {t6_slug: notes.get_entry(t6_id)}, {e_b6: loaded6[e_b6]}, now_m.isoformat(),
    ) is None

    db.execute("UPDATE events SET status='merged', merged_into=? WHERE memory_id=?", (e_b6, e_a6))
    cluster6 = topics_mod._Cluster(t6_id, t6_slug, "火箭专题", {e_a6, e_b6}, notes.get_entry(t6_id), (e_a6, e_b6))
    assert topics_mod._compiled_topic(
        db, notes, cluster6, notes.get_entry(t6_id),
        {"title": "火箭专题", "description": "说明", "body": f"## 现状与定性\n\n更新。\n\n## 关键时间线\n\n- 2026-12-03：推进 [{e_a6}]\n", "source_ids": [e_a6, e_b6]},
        loaded6,
    ) is None

    # 4. P1 #7, P1 #8, P1 #9a, P1 #10 (digest):
    # - WeChat MP dedup skips blocked historical event so allowed same-first-line article runs as new event.
    # - Consolidate refuses blocked event whose only survival was empty-source chat_channels.
    # - filter_blocked_probe strips Tavily duplicate matching blocked Bilibili URL.
    # - digest email_actions excludes blocked category-A email from Markdown & notification count.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    db.execute("DELETE FROM job_state")
    mp_blk_17 = _ingest_raw(db, "wechat_mp", "mp-blk17", "r17-4a", now_m - timedelta(hours=3), "统一行业首行标题\n屏蔽公众号正文。", channel_name="MpBlk17")
    mp_blk_ev = db.add_event("屏蔽公众号文章", "旧屏蔽摘要。", 0.85, [mp_blk_17])
    db.mark_reviewed([mp_blk_17["memory_id"]], "event")
    db.blacklist_channel("wechat_mp", "mp-blk17", "MpBlk17")
    mp_ok_17 = _ingest_raw(db, "wechat_mp", "mp-ok17", "r17-4b", now_m, "统一行业首行标题\n全新合法公众号独立内容。", channel_name="MpOk17")
    mail_blk17 = _ingest_raw(db, "email", "mail-blk17@example.test", "r17-4c", now_m, "待办：被屏蔽邮箱通知。", channel_name="MailBlk17")
    db.add_event("屏蔽待办", "私有摘要。", 0.90, [mail_blk17], meta={"email": {"category": "A", "resolved": False, "urgency": "high", "action_required": True}})
    db.blacklist_channel("email", "mail-blk17@example.test", "MailBlk17")

    monkeypatch.setattr(Analyzer, "analyze_batch", lambda _self, gs, _ref: [Analysis("合法公众号独立事件", "独立内容摘要。", 0.85, ["独立"], []) for _ in gs])
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult([], set(), set()))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))
    cfg17 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    d_res17 = digest._digest(cfg17, db, now_m, "pm")
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (mp_ok_17["memory_id"],))[0]["disposition"] == "event"
    assert [e for e in db.rows("SELECT * FROM events WHERE status='active'") if e["title"] == "合法公众号独立事件"] != []
    assert "email_actions" not in d_res17
    assert not (settings.data / "reports" / f"{now_m.date()}_pm_email_actions.md").exists()

    # P1 #8: Consolidation ignores blocked event whose only chat_channels record has empty source.
    r_leg_tg = _ingest_raw(db, "tg_group", "leg-tg17", "r17-4d", now_m, "联合发布新型储能方案。", channel_name="LegTg17")
    r_ok_wx = _ingest_raw(db, "wechat_mp", "ok-wx17", "r17-4e", now_m, "新型储能方案公布。", channel_name="OkWx17")
    e_leg_tg = db.add_event("新型储能方案发布", "储能方案发布。", 0.90, [r_leg_tg], meta={"chat_channels": [{"source": "", "channel_name": "无名群"}]})
    e_ok_wx = db.add_event("新型储能方案公布", "储能方案公布。", 0.70, [r_ok_wx])
    db.blacklist_channel("tg_group", "leg-tg17", "LegTg17")
    c_out17 = consolidate_events(cfg17, db, Analyzer(cfg17, None, lambda _b: {"message": {"content": "{}"}}), db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (e_leg_tg, e_ok_wx)))
    assert c_out17["merged_groups"] == 0

    # P1 #9a: filter_blocked_probe strips Tavily duplicate with identical blocked Bilibili URL.
    bili_url = "https://www.bilibili.com/video/BV1test17/"
    p9_filtered = filter_blocked_probe({
        "summary": "补查",
        "counts": {"local_chat": 0, "local_archive": 0, "bilibili": 1, "web": 1},
        "chat_highlights": [],
        "web_sources": [
            {"title": "B站视频", "url": bili_url, "provider": "bilibili", "snippet": "b", "channel_id": "up-blk17"},
            {"title": "Tavily转载", "url": bili_url, "provider": "tavily", "snippet": "b"},
        ],
        "findings": [
            {"claim": "bili claim", "source": "bilibili", "kind": "bilibili_search", "url": bili_url},
            {"claim": "tavily claim", "source": "tavily", "kind": "web", "url": bili_url},
        ],
    }, blocked_channel_matcher([{"source": "bilibili", "channel_id": "up-blk17", "channel_name": "UpBlk"}]))
    assert p9_filtered["web_sources"] == [] and p9_filtered["findings"] == []
    assert p9_filtered["counts"]["bilibili"] == 0 and p9_filtered["counts"]["web"] == 0

    # 5. P2 #1 & P2 #2:
    # - P2 #1: Single surviving TG folded copy (1 rep + 1 copy) enters retry queue cleanly and retries 48h later.
    # - P2 #2: probe_event aborts commit when source A becomes blacklisted & B unblocked mid-probe.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    db.execute("DELETE FROM job_state")
    msg21 = "快讯：西南货运枢纽今日正式启用智能调度系统，全线通行能力显著提升。"
    rep21 = _ingest_raw(db, "tg_group", "r21-rep", "r17-5a", now_m - timedelta(seconds=1), msg21, channel_name="R21Rep", extra={"tg_kind": "channel"})
    copy21 = _ingest_raw(db, "tg_group", "r21-copy", "r17-5b", now_m, msg21, channel_name="R21Copy", extra={"tg_kind": "channel"})
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult(
        [ChatTopic("tg_group", "r21-rep", "R21Rep", Analysis("西南枢纽启用", "智能调度启用。", 0.82, ["启用"], []), (rep21["memory_id"],))],
        {rep21["memory_id"]}, {("tg_group", "r21-rep")},
    ))
    def _reduce_r21(*_a, **_kw):
        db.blacklist_channel("tg_group", "r21-rep", "R21Rep")
        return ([ChatEvent(Analysis("西南枢纽被屏蔽摘要", "被屏蔽摘要。", 0.82, ["启用"], []), (rep21["memory_id"],), ())], "已扫描")

    monkeypatch.setattr(digest, "reduce_chat_topics", _reduce_r21)
    cfg21 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="true", TG_DISTILL_ENABLED="true", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    digest._digest(cfg21, db, now_m, "am")
    retry21 = json.loads(db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_STATE,))[0]["value"])
    assert copy21["memory_id"] in retry21

    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult(
        [ChatTopic("tg_group", "r21-copy", "R21Copy", Analysis("单副本重试成功", "智能调度系统启用。", 0.82, ["启用"], []), (copy21["memory_id"],))],
        {copy21["memory_id"]}, {("tg_group", "r21-copy")},
    ))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: (
        [ChatEvent(Analysis("单副本重试成功", "智能调度系统启用。", 0.82, ["启用"], []), (copy21["memory_id"],), ())], "已扫描",
    ))
    digest._digest(cfg21, db, now_m + timedelta(hours=48), "am")
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (copy21["memory_id"],))[0]["disposition"] == "event"

    # P2 #2: source A blocked & source B unblocked mid-probe must abort commit even when len(l_blk) is unchanged.
    e_swap = db.add_event("信源切换事件", "摘要。", 0.85, [])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "wechat_mp", "channel_id": "src-a", "channel_name": "SrcA"},
        {"source": "qq_group", "channel_id": "src-b", "channel_name": "SrcB"},
    ]), e_swap))
    db.blacklist_channel("qq_group", "src-b", "SrcB")

    def _swap_mid_probe(*_a, **_kw):
        db.execute("DELETE FROM channel_blacklist WHERE source='qq_group' AND channel_id='src-b'")
        db.blacklist_channel("wechat_mp", "src-a", "SrcA")
        return [ProbeEvidence("web", "tavily", "", "", "normal", "网页佐证", "佐证内容。", "https://ex/swap", now_m.isoformat(), "", 0)]

    monkeypatch.setattr(probe, "salvage_local_evidence", _swap_mid_probe)
    assert probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, e_swap, trigger="manual") is None


def test_round18_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import event_sources, filter_blocked_attribution, filter_blocked_probe
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline.chat_distill import ChatEvent
    from app.pipeline.consolidate import consolidate_events
    from app.search import probe
    from app.search.web import ProbeEvidence

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime.now(LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # 1. P1 #1, P1 #2, P1 #3, P1 #4, P2 #1:
    # - TG blacklist casefold (@WireDesk blocks @wiredesk on ingest & detail).
    # - link_event_items preserves URL-matched legacy channel_id without item_id.
    # - merge_events preserves saved channel_id when raw_items.channel_id is blank.
    # - _NOT_BLOCKED matches URL-less legacy snapshot by (source, timestamp).
    # - Corrected raw channel_id overrides stale saved blacklist during consolidation merge.
    db.blacklist_channel("tg_group", "@WireDesk", "WireDesk")
    lower_ingested = db.ingest([(CollectedItem.model_validate({
        "source": "tg_group", "channel_id": "@wiredesk", "channel_name": "WireDesk",
        "message_id": "r18-3", "timestamp": now_m, "content": "应当在入库阶段被拦截的变体大小写消息。",
    }), "")])
    assert lower_ingested == []

    db.execute("DELETE FROM channel_blacklist")
    r_leg18 = _ingest_raw(db, "tg_group", "leg18-blk", "r18-1a", now_m, "旧保存快照无item_id。", channel_name="Alias18", url="https://t.me/a18/1")
    e_relink = db.add_event("旧快照重连测试", "旧快照内容。", 0.80, [r_leg18])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_leg18["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "leg18-blk", "channel_name": "OtherName", "url": "https://t.me/a18/1", "timestamp": r_leg18["timestamp"]},
    ]), e_relink))
    db.blacklist_channel("tg_group", "leg18-blk", "TrueBlk18")
    assert db.get_event_detail(e_relink, "owner@example.test") is None
    db.link_event_items(e_relink, [r_leg18["memory_id"]])
    assert db.get_event_detail(e_relink, "owner@example.test") is None

    # P1 #4: URL-less QQ legacy chat item blocked by (source, timestamp) in salvage_local_evidence.
    r_nourl = _ingest_raw(db, "qq_group", "qq18-blk", "r18-4", now_m, "harbor18 港口夜间停泊公告。", channel_name="OtherQQ", url="")
    e_nourl = db.add_event("港口停泊", "公告。", 0.80, [r_nourl])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_nourl["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "qq_group", "channel_id": "qq18-blk", "channel_name": "BlkQQ18", "timestamp": r_nourl["timestamp"]},
    ]), e_nourl))
    db.blacklist_channel("qq_group", "qq18-blk", "BlkQQ18")
    assert [h for h in salvage_local_evidence(db, ["harbor18"]) if h.item_id == r_nourl["memory_id"]] == []

    # P1 #2: merge_events preserves saved channel_id when raw_items.channel_id is blank.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_mg_tg = _ingest_raw(db, "tg_group", "mg18-tg", "r18-2a", now_m, "东港码头二期扩建获批。", channel_name="Mg18Tg")
    r_mg_qq = _ingest_raw(db, "qq_group", "mg18-qq", "r18-2b", now_m, "东港码头二期扩建获批。", channel_name="Mg18Qq")
    e_mg1 = db.add_event("东港二期获批", "扩建获批。", 0.82, [r_mg_tg])
    e_mg2 = db.add_event("东港二期获批", "扩建获批。", 0.80, [r_mg_qq])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_mg_tg["memory_id"],))
    assert db.merge_events(e_mg1, [e_mg2], title="东港二期获批", summary="扩建获批。", score=0.84)
    db.blacklist_channel("tg_group", "mg18-tg", "DifferentName")
    mg_detail = db.get_event_detail(e_mg1, "owner@example.test")
    assert all(it["memory_id"] != r_mg_tg["memory_id"] for it in mg_detail["items"])

    # P2 #1: Corrected live raw channel_id overrides stale saved blacklist ID in merge.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.blacklist_channel("tg_group", "old-bad-p2", "OldBadP2")
    r_fixed = _ingest_raw(db, "tg_group", "new-good-p2", "r18-p2a", now_m, "北星芯片量产正式启动，良率超预期。", channel_name="FixedChan")
    r_peer = _ingest_raw(db, "qq_group", "peer-qq-p2", "r18-p2b", now_m, "北星芯片量产正式启动，良率超预期。", channel_name="PeerQQ")
    e_f1 = db.add_event("北星芯片量产启动", "北星芯片量产正式启动，良率超预期。", 0.85, [r_fixed])
    e_f2 = db.add_event("北星芯片量产启动", "北星芯片量产正式启动，良率超预期。", 0.80, [r_peer])
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "old-bad-p2", "channel_name": "OldBadP2", "item_id": r_fixed["memory_id"]},
    ]), e_f1))
    saved_f1 = json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (e_f1,))[0]["sources"])
    _, _, _, _, blk_p2 = filter_blocked_attribution(
        event_sources(saved_f1, [r_fixed]),
        [r_fixed], [], blocked_channel_matcher(db.list_blacklisted_channels()),
        saved_sources=saved_f1,
    )
    assert blk_p2 == []
    cfg_con18 = _config(settings, MAGPIE_API_KEY="", MEMORY_VECTOR_ENABLED="false")
    c_p2 = consolidate_events(cfg_con18, db, Analyzer(cfg_con18, None, None), db.rows("SELECT * FROM events WHERE status='active'"))
    assert c_p2["merged_groups"] == 1

    # 2. P1 #5 & P1 #8:
    # - Tavily copy matching blocked Bilibili video URL is dropped during probe_event & filter_blocked_probe (including archive_sources match).
    # - probe_event aborts commit if linked topic loses a previously eligible source during probe.
    b_url = "https://www.bilibili.com/video/BV1round18/"
    arch_p5 = filter_blocked_probe({
        "summary": "补查",
        "counts": {"local_chat": 0, "local_archive": 1, "bilibili": 0, "web": 1},
        "chat_highlights": [],
        "archive_sources": [{"source": "tg_group", "channel_id": "arch-blk18", "channel_name": "ArchBlk", "url": b_url}],
        "web_sources": [{"title": "Tavily", "url": b_url, "provider": "tavily", "snippet": "t"}],
        "findings": [{"claim": "tavily claim", "source": "tavily", "kind": "web", "url": b_url}],
    }, blocked_channel_matcher([{"source": "tg_group", "channel_id": "arch-blk18", "channel_name": "ArchBlk"}]))
    assert arch_p5["web_sources"] == [] and arch_p5["findings"] == [] and arch_p5["counts"]["web"] == 0

    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    _ingest_raw(db, "bilibili", "12318", "r18-b5", now_m, "被屏蔽B站视频正文。", channel_name="Up123", url=b_url)
    db.blacklist_channel("bilibili", "12318", "Up123")
    r_p5_ev = _ingest_raw(db, "wechat_mp", "wx18-p5", "r18-5a", now_m, "南湾大桥测试事件。", channel_name="WxP5")
    e_p5 = db.add_event("南湾大桥测试", "测试事件。", 0.85, [r_p5_ev])
    monkeypatch.setattr(probe, "salvage_local_evidence", lambda *_a, **_kw: [])
    monkeypatch.setattr(probe.WebSearchRouter, "search", lambda *_a, **_kw: [
        ProbeEvidence("web", "tavily", "", "", "normal", "B站转载", "转载摘要。", b_url, now_m.isoformat(), "", 0),
    ])
    p5_res = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, e_p5, trigger="manual")
    assert p5_res is not None and p5_res["web_sources"] == [] and p5_res["findings"] == [] and p5_res["counts"]["web"] == 0

    # P1 #8: mid-probe blacklist of linked topic's cited event A aborts commit.
    r_top_a = _ingest_raw(db, "tg_group", "top-a18", "r18-8a", now_m - timedelta(hours=1), "独占关键词AlphaToken的历史进展。", channel_name="TopA18")
    e_top_a = db.add_event("话题A", "AlphaToken 历史。", 0.80, [r_top_a])
    t8_slug = "r18-p8-topic"
    t8_id = stable_id("topic", t8_slug)
    notes.write(t8_id, "topics", "话题18", "说明", "## 现状与定性\n\nAlphaToken 内容。", (e_top_a, e_p5), slug=t8_slug)
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": {"topic_id": t8_id, "topic_slug": t8_slug, "topic_title": "话题18"}}), e_p5))
    db.blacklist_channel("tg_group", "top-b-pre", "Pre")
    # Re-blacklist top-a18 during retrieval (note: clear cooldown first on e_p5)
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": {"topic_id": t8_id, "topic_slug": t8_slug, "topic_title": "话题18"}}), e_p5))

    def _blk_top_a_mid(*_a, **_kw):
        db.blacklist_channel("tg_group", "top-a18", "TopA18")
        return []

    monkeypatch.setattr(probe, "salvage_local_evidence", _blk_top_a_mid)
    monkeypatch.setattr(probe.WebSearchRouter, "search", lambda *_a, **_kw: [])
    assert probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, e_p5, trigger="manual") is None

    # 3. P1 #6, P1 #7, P1 #11, P2 #3:
    # - Hidden topic rejected from /api/memory/index & /api/memory/notes/{id} (404).
    # - link_events_to_topics drops fully-blocked topic from catalog and refuses reviving dead previous_sources.
    # - _apply_link clears prev_context/shift when related event content changed in flight (P2 #3).
    # - _compiled_topic rejects when prompt evidence had A that got blacklisted mid-Dream even if model omitted A from source_ids (P1 #7).
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_dead_t = _ingest_raw(db, "tg_group", "dead-t18", "r18-6a", now_m - timedelta(hours=2), "全被屏蔽专题内容。", channel_name="DeadT18")
    r_new_b = _ingest_raw(db, "wechat_mp", "new-b18", "r18-6b", now_m, "全新同题文章。", channel_name="NewB18")
    e_dead_t = db.add_event("星穹专题", "旧屏蔽历史内容。", 0.80, [r_dead_t])
    e_new_b = db.add_event("星穹专题进展", "新进展。", 0.85, [r_new_b])
    t_hid_slug = "r18-hidden-topic"
    t_hid_id = stable_id("topic", t_hid_slug)
    notes.write(t_hid_id, "topics", "星穹专题", "追踪星穹", "## 现状与定性\n\n私密屏蔽正文。\n\n## 关键时间线\n\n- 2026-12-03：旧\n", (e_dead_t,), slug=t_hid_slug, extra_meta={"entity_names": ["星穹"]})
    db.blacklist_channel("tg_group", "dead-t18", "DeadT18")

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        mem_idx = client.get("/api/memory/index", headers=auth_headers).json()["notes"]
        assert all(n["memory_id"] != t_hid_id for n in mem_idx)
        assert client.get(f"/api/memory/notes/{t_hid_id}", headers=auth_headers).status_code == 404

    loaded_b = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_new_b,)))[e_new_b]
    assert topics_mod._apply_link(
        db, notes, loaded_b,
        {"action": "link_topic", "matched_topic_slug": t_hid_slug, "related_event_ids": [], "delta": "新"},
        {t_hid_slug: notes.get_entry(t_hid_id)}, {}, now_m.isoformat(),
    ) is None

    # P2 #3: related event updated between planning & commit clears prev_context/shift.
    db.execute("DELETE FROM channel_blacklist")
    r_rel3 = _ingest_raw(db, "qq_group", "rel3-18", "r18-p23", now_m - timedelta(hours=1), "港口封锁中。", channel_name="Rel3")
    e_rel3 = db.add_event("港口状态", "港口封锁中。", 0.82, [r_rel3])
    t_ok_slug = "r18-p23-topic"
    t_ok_id = stable_id("topic", t_ok_slug)
    notes.write(t_ok_id, "topics", "港口动态", "追踪", "## 现状与定性\n\n追踪中。", (e_rel3,), slug=t_ok_slug)
    hist_rel3 = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_rel3,)))
    db.execute("UPDATE events SET summary='港口已恢复通行。' WHERE memory_id=?", (e_rel3,))
    topics_mod._apply_link(
        db, notes, loaded_b,
        {"action": "link_topic", "matched_topic_slug": t_ok_slug, "related_event_ids": [e_rel3], "prev_context": "基于封锁状态", "shift": "封锁持续", "delta": "新进展"},
        {t_ok_slug: notes.get_entry(t_ok_id)}, hist_rel3, now_m.isoformat(),
    )
    saved_sl3 = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e_new_b,))[0]["meta_json"])["story_link"]
    assert saved_sl3["prev_context"] == "" and saved_sl3["shift"] == ""

    # P1 #7: _compiled_topic rejects when prompt evidence event e_dead_t is blacklisted mid-Dream even if omitted from source_ids.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("UPDATE events SET status='active' WHERE memory_id=?", (e_dead_t,))
    ev_snap7 = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (e_dead_t, e_new_b)))
    db.blacklist_channel("tg_group", "dead-t18", "DeadT18")
    cl7 = topics_mod._Cluster(t_ok_id, t_ok_slug, "港口动态", {e_dead_t, e_new_b}, notes.get_entry(t_ok_id), (e_dead_t, e_new_b))
    assert topics_mod._compiled_topic(
        db, notes, cl7, notes.get_entry(t_ok_id),
        {"body": f"## 现状与定性\n\n保留旧屏蔽描述。\n\n## 关键时间线\n\n- 2026-12-03：进展 [{e_new_b}]\n", "source_ids": [e_new_b]},
        ev_snap7,
    ) is None

    # 4. P1 #9, P1 #10, P1 #12, P2 #2, P2 #4:
    # - WeChat MP refuses dedup & upgrade when specifically matched article A is blacklisted while unrelated B survives.
    # - digest removes stale email_actions.md when count drops to 0.
    # - hydrate_report_event strips blocked manual item user_note/shared_app in mixed card.
    # - Saved high-tier TG source retains high tier in digest & local search priority=3.
    # - /api/email/actions sanitizes story_link.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.execute("DELETE FROM event_items")
    db.execute("DELETE FROM job_state")
    mp_a_blk = _ingest_raw(db, "wechat_mp", "mp-a18", "r18-9a", now_m - timedelta(hours=2), "专有标题Alpha18\n短文。", channel_name="MpA18", url="https://mp.weixin.qq.com/s?__biz=A18&mid=1&idx=1&sn=1")
    mp_b_ok = _ingest_raw(db, "wechat_mp", "mp-b18", "r18-9b", now_m - timedelta(hours=2), "另一标题Beta18\n合法短文。", channel_name="MpB18", url="https://mp.weixin.qq.com/s?__biz=B18&mid=2&idx=1&sn=2")
    e_ab = db.add_event("合集事件", "合集摘要。", 0.80, [mp_a_blk, mp_b_ok])
    db.mark_reviewed([mp_a_blk["memory_id"], mp_b_ok["memory_id"]], "event")
    mp_in = _ingest_raw(db, "wechat_mp", "mp-in18", "r18-9c", now_m, "专有标题Alpha18\n" + ("长文更新扩展内容。" * 60), channel_name="MpIn18")
    # Blacklist mp-a18 BEFORE _prepare_wechat_mp: A is excluded from existing_rows so mp_in is treated as a fresh group.
    db.blacklist_channel("wechat_mp", "mp-a18", "MpA18")
    ng9, up9 = digest._prepare_wechat_mp(db, [mp_in], (now_m - timedelta(days=1)).isoformat())
    assert len(ng9) == 1 and up9 == []

    # Mixed card structured user_note / shared_app stripped when manual item blocked; saved high-tier TG wins TG_BROADCAST_REPORT_MAX_EVENTS=0.
    r_man_blk = _ingest_raw(db, "manual", "man18-blk", "r18-12a", now_m, "手动分享内容。", channel_name="ManBlk", extra={"user_note": "私密手记18", "shared_app": "SecretApp18"})
    r_wx_ok12 = _ingest_raw(db, "wechat_mp", "wx18-ok", "r18-12b", now_m, "合法补充报道。", channel_name="WxOk12")
    e_mix12 = db.add_event("混合结构化事件", "混合摘要。", 0.85, [r_man_blk, r_wx_ok12])
    card12 = digest.hydrate_report_event(
        {"memory_id": e_mix12, "title": "混合结构化事件", "summary": "混合摘要。", "score": 0.85, "user_note": "私密手记18", "shared_app": "SecretApp18", "sources": []},
        [r_man_blk, r_wx_ok12],
        blocked_channels=blocked_channel_matcher([{"source": "manual", "channel_id": "man18-blk", "channel_name": "ManBlk"}]),
    )
    assert card12["user_note"] == "" and card12["shared_app"] == ""

    # P2 #2: saved-source high-tier TG survives TG_BROADCAST_REPORT_MAX_EVENTS=0 and beats newer normal in local search.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_tiers")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "hi-saved-18", "high", "HiSaved18")
    r_tg_hi = _ingest_raw(db, "tg_group", "hi-saved-18", "r18-p22a", now_m - timedelta(minutes=10), "priority18 关键通知内容。", channel_name="SameName18", extra={"tg_kind": "channel"})
    r_tg_lo = _ingest_raw(db, "tg_group", "lo-norm-18", "r18-p22b", now_m, "priority18 关键通知内容。", channel_name="SameName18", extra={"tg_kind": "channel"})
    e_hi18 = db.add_event("高价值广播18", "重要广播。", 0.85, [r_tg_hi])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_tg_hi["memory_id"],))
    ev_row_hi = db.rows("SELECT * FROM events WHERE memory_id=?", (e_hi18,))[0]
    hi_items_live = db.event_items([e_hi18], full=True).get(e_hi18, [])
    card_hi = digest.hydrate_report_event(ev_row_hi, hi_items_live, channel_tiers=db.channel_tier_map(), blocked_channels=blocked_channel_matcher([]))
    assert card_hi["channel_tier"] == "high"
    top_hit = salvage_local_evidence(db, ["priority18"], limit=1)
    assert len(top_hit) == 1 and top_hit[0].item_id == r_tg_hi["memory_id"] and top_hit[0].channel_tier == "high"

    # P1 #10 & P2 #4: rerun digest unlinks stale email_actions.md when email is blacklisted; /api/email/actions sanitizes story_link.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    r_cite_blk = _ingest_raw(db, "tg_group", "cite18-blk", "r18-p24a", now_m - timedelta(hours=1), "被引用的黑名单事件。", channel_name="CiteBlk")
    e_cite_blk = db.add_event("被引用事件18", "黑名单。", 0.80, [r_cite_blk])
    r_mail18 = _ingest_raw(db, "email", "mail18-ok@example.test", "r18-10a", now_m, "待办：签署年度合同18。", channel_name="Mail18")
    e_mail18 = db.add_event("合同待办18", "签署合同18。", 0.90, [r_mail18], meta={
        "email": {"category": "A", "resolved": False, "urgency": "high", "action_required": True},
        "story_link": {"topic_id": t_ok_id, "topic_slug": t_ok_slug, "topic_title": "港口动态", "related_event_ids": [e_cite_blk], "prev_context": "黑名单上下文", "shift": "转折", "delta": "新增"},
    })
    db.blacklist_channel("tg_group", "cite18-blk", "CiteBlk")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        act_item = client.get("/api/email/actions", headers=auth_headers).json()["items"][0]
        assert act_item["meta"]["story_link"]["related_event_ids"] == []
        assert act_item["story_link"]["prev_context"] == "" and act_item["story_link"]["shift"] == ""

    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult([], set(), set()))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))
    cfg18 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    digest._digest(cfg18, db, now_m, "am")
    actions_md = settings.data / "reports" / f"{now_m.date()}_am_email_actions.md"
    assert actions_md.exists()
    db.blacklist_channel("email", "mail18-ok@example.test", "Mail18")
    res_rerun = digest._digest(cfg18, db, now_m, "am")
    assert "email_actions" not in res_rerun
    assert not actions_md.exists()


def test_round19_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import filter_blocked_probe
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline.consolidate import consolidate_events
    from app.push.fallback_alert import overdue_sources
    from app.search import local as local_mod, probe
    from app.search.web import ProbeEvidence, WebSearchRouter

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime.now(LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # P1 #1 & P2 #4: @WireDesk vs wiredesk normalization across ingest, unblacklist, activity, and overdue_sources.
    _ingest_raw(db, "tg_group", "wiredesk", "r19-0", now_m, "先入库的裸句柄消息。", channel_name="WireDesk")
    db.blacklist_channel("tg_group", "@WireDesk", "WireDesk")
    bare_ingested = db.ingest([(CollectedItem.model_validate({
        "source": "tg_group", "channel_id": "wiredesk", "channel_name": "WireDesk",
        "message_id": "r19-1", "timestamp": now_m, "content": "无@符号的频道句柄也必须被黑名单拦截。",
    }), "")])
    assert bare_ingested == []
    db.mark_source("tg_group", "wiredesk", "WireDesk", hours=1)
    with db.connect() as conn:
        conn.execute(
            "UPDATE channel_watermarks SET last_success=? WHERE source='tg_group' AND channel_id='wiredesk'",
            ((now_m - timedelta(hours=3)).isoformat(),),
        )
    assert all(row["channel_id"] != "wiredesk" for row in overdue_sources(db))
    assert all(
        row["channel_id"] != "wiredesk"
        for row in db.recent_channel_activity((now_m - timedelta(days=1)).isoformat(), (now_m + timedelta(days=1)).isoformat())
    )
    db.blacklist_channel("tg_group", "wiredesk", "WireDesk")
    assert len(db.list_blacklisted_channels()) == 1
    assert db.unblacklist_channel("tg_group", "@wiredesk") is True
    assert db.list_blacklisted_channels() == []

    # P1 #2: _preserve_saved_channel_ids must not assign A's saved ID to B's same-second URL-less blank raw row.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    same_ts = now_m - timedelta(minutes=5)
    r_qq_a = _ingest_raw(db, "qq_group", "qq19-a", "r19-2a", same_ts, "群组A无链接消息正文。", channel_name="SameTsGroup", url="")
    r_qq_b = _ingest_raw(db, "qq_group", "qq19-b", "r19-2b", same_ts, "群组B私密涉黑消息正文。", channel_name="SameTsGroup", url="")
    e_qq_a = db.add_event("事件A19", "摘要A。", 0.80, [r_qq_a])
    e_qq_b = db.add_event("事件B19", "摘要B。", 0.80, [r_qq_b])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id IN (?,?)", (r_qq_a["memory_id"], r_qq_b["memory_id"]))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "qq_group", "channel_id": "qq19-a", "channel_name": "SameTsGroup", "timestamp": r_qq_a["timestamp"]},
    ]), e_qq_a))
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (e_qq_b,))
    db.merge_events(e_qq_a, [e_qq_b], title="合并A与B", summary="合并。", score=0.82)
    db.blacklist_channel("qq_group", "qq19-b", "SameTsGroup")
    detail_merged = db.get_event_detail(e_qq_a, "owner@example.test")
    assert detail_merged is not None
    assert all(item["memory_id"] != r_qq_b["memory_id"] for item in detail_merged["items"])
    assert all("群组B私密涉黑消息正文" not in item["content"] for item in detail_merged["items"])

    # P1 #3: legacy URL without ts in is_legacy_blocked/_NOT_BLOCKED, and legacy probe attribution recovery.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_leg_nots = _ingest_raw(db, "tg_group", "leg19-a", "r19-3a", now_m, "legurl19 旧快照无时间戳专属消息。", channel_name="RenamedA", url="https://t.me/leg19/1")
    e_leg_nots = db.add_event("旧快照无时间戳", "测试。", 0.80, [r_leg_nots])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_leg_nots["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "leg19-a", "channel_name": "OrigBlkName", "url": "https://t.me/leg19/1"},
    ]), e_leg_nots))
    db.blacklist_channel("tg_group", "leg19-a", "OrigBlkName")
    assert db.get_event_detail(e_leg_nots, "owner@example.test") is None
    assert salvage_local_evidence(db, ["legurl19"], limit=5) == []

    r_leg_probe = _ingest_raw(db, "tg_group", "leg19-p", "r19-3b", now_m, "probeleg19 探针归因回溯消息。", channel_name="RenamedP19", url="https://t.me/leg19/2")
    e_leg_probe = db.add_event("探针旧归因", "探针测试。", 0.80, [r_leg_probe])
    r_main_ok = _ingest_raw(db, "wechat_mp", "wx19-ok", "r19-3c", now_m, "probeleg19 主事件允许内容。", channel_name="WxMain19")
    e_main_ok = db.add_event("probeleg19", "probeleg19。", 0.85, [r_main_ok])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_leg_probe["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "leg19-p", "channel_name": "OrigProbeName19", "url": "https://t.me/leg19/2", "timestamp": r_leg_probe["timestamp"]},
    ]), e_leg_probe))
    monkeypatch.setattr(WebSearchRouter, "search", lambda *_a, **_kw: [])
    saved_probe = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true", MAGPIE_API_KEY=""), db, notes, None, e_main_ok, trigger="manual")
    assert saved_probe and saved_probe["chat_highlights"][0]["channel_id"] == "leg19-p"
    db.blacklist_channel("tg_group", "leg19-p", "OrigProbeName19")
    detail_main = db.get_event_detail(e_main_ok, "owner@example.test")
    assert detail_main["meta"]["probe"]["chat_highlights"] == []
    assert detail_main["meta"]["probe"]["findings"] == []

    # P1 #4 & P1 #5: blacklisted raw_items URL (Bilibili BVID & WeChat) suppressed from Tavily + TG permalink probe filtering.
    monkeypatch.undo()
    _ingest_raw(db, "bilibili", "999", "r19-4b", now_m, "黑名单视频4正文。", channel_name="BlkBili", url="https://www.bilibili.com/video/BV1900000004")
    db.blacklist_channel("bilibili", "999", "BlkBili")
    _ingest_raw(db, "wechat_mp", "wx19-blk-arc", "r19-4a", now_m, "黑名单微信归档正文。", channel_name="WxBlkArc19", url="https://mp.weixin.qq.com/s/blk-raw-19")
    db.blacklist_channel("wechat_mp", "wx19-blk-arc", "WxBlkArc19")
    monkeypatch.setattr(WebSearchRouter, "search", lambda *_a, **_kw: [
        ProbeEvidence("web", "tavily", "", "", "normal", "第四视频网页副本", "黑名单视频4副本。", "https://www.bilibili.com/video/BV1900000004?spm_id_from=333.1", now_m.isoformat(), "", 0),
        ProbeEvidence("web", "tavily", "", "", "normal", "黑名单微信网页副本", "黑名单微信归档正文副本。", "https://mp.weixin.qq.com/s/blk-raw-19", now_m.isoformat(), "", 0),
        ProbeEvidence("web", "tavily", "", "", "normal", "正常网页", "正常网页补充。", "https://example.org/clean-19", now_m.isoformat(), "", 0),
    ])
    p4_res = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true", MAGPIE_API_KEY=""), db, notes, None, e_main_ok, trigger="manual")
    assert [ws["url"] for ws in p4_res["web_sources"] if ws["provider"] == "tavily"] == ["https://example.org/clean-19"]

    filtered_bvid_tg = filter_blocked_probe({
        "summary": "s", "counts": {"local_chat": 1, "local_archive": 0, "bilibili": 1, "web": 2},
        "chat_highlights": [
            {"source": "tg_group", "channel_id": "tg19-p5", "channel_name": "TG19", "url": "https://t.me/tg19/55", "snippet": "黑群片段"},
        ],
        "web_sources": [
            {"provider": "bilibili", "channel_id": "up19-p5", "url": "https://www.bilibili.com/video/BV1AbCdEfGh1", "snippet": "B站原"},
            {"provider": "tavily", "url": "https://www.bilibili.com/video/BV1AbCdEfGh1?spm_id_from=333.1", "snippet": "B站副本"},
            {"provider": "tavily", "url": "https://t.me/tg19/55", "snippet": "TG同链副本"},
        ],
        "findings": [
            {"kind": "web", "source": "tavily", "claim": "B站副本结论", "url": "https://www.bilibili.com/video/BV1AbCdEfGh1?spm_id_from=333.1"},
            {"kind": "web", "source": "tavily", "claim": "TG副本结论", "url": "https://t.me/tg19/55"},
        ],
    }, blocked_channel_matcher([{"source": "bilibili", "channel_id": "up19-p5"}, {"source": "tg_group", "channel_id": "tg19-p5"}]))
    assert filtered_bvid_tg["web_sources"] == []
    assert filtered_bvid_tg["counts"]["bilibili"] == 0 and filtered_bvid_tg["counts"]["web"] == 0
    assert filtered_bvid_tg["findings"] == []

    # P1 #6 & P1 #7: _apply_link rebuilds dirty wiki when previous_sources loses a blocked citation & clears prev_context/shift.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_ta = _ingest_raw(db, "tg_group", "ta-blk", "r19-6a", now_m - timedelta(days=2), "专有谣言ALPHA_ONLY。", channel_name="TA")
    r_tb = _ingest_raw(db, "wechat_mp", "tb-ok", "r19-6b", now_m - timedelta(days=1), "客观进展BETA_OK。", channel_name="TB")
    r_tc = _ingest_raw(db, "wechat_mp", "tc-ok", "r19-6c", now_m, "最新确认GAMMA_NEW。", channel_name="TC")
    e_ta = db.add_event("谣言A", "专有谣言ALPHA_ONLY。", 0.80, [r_ta])
    e_tb = db.add_event("进展B", "客观进展BETA_OK。", 0.80, [r_tb])
    e_tc = db.add_event("最新C", "最新确认GAMMA_NEW。", 0.85, [r_tc])
    for eid_t in (e_ta, e_tb, e_tc):
        update_entities(db, ("星河项目", "星河核心"), "星河项目", event_id=eid_t)
    t_slug = "r19-topic-rebuild"
    t_id = stable_id("topic", t_slug)
    notes.write(t_id, "topics", "星河项目追踪", "追踪星河项目", f"## 现状与定性\n\n专有谣言ALPHA_ONLY。\n\n## 关键时间线\n\n- {now_m.date()}：专有谣言ALPHA_ONLY。", (e_ta, e_tb), slug=t_slug, extra_meta={"entity_names": ["星河项目"]})
    db.blacklist_channel("tg_group", "ta-blk", "TA")

    prompts_seen = []

    def _send_rebuild(body):
        prompts_seen.append(json.loads(body["messages"][1]["content"]))
        ev_id = prompts_seen[-1]["events"][0]["event_id"]
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{
                "event_id": ev_id, "action": "link_topic", "matched_topic_slug": t_slug,
                "related_event_ids": [e_tb], "prev_context": "引用ALPHA_ONLY的旧上下文。", "delta": "最新确认GAMMA_NEW。", "shift": "推翻旧说",
            }],
        }, ensure_ascii=False)}}

    cfg_top19 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    topics_mod.link_events_to_topics(cfg_top19, db, notes, Analyzer(cfg_top19, None, _send_rebuild), [{"memory_id": e_tc}], "", moment=now_m)
    rebuilt_note, _ = notes.get_entry(t_id)
    assert "ALPHA_ONLY" not in rebuilt_note.text
    assert set(rebuilt_note.source_ids) == {e_tb, e_tc}
    c_meta = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e_tc,))[0]["meta_json"])["story_link"]
    assert c_meta["prev_context"] == "" and c_meta["shift"] == ""

    # All old citations blocked mid-link -> rebuilt description & wiki must NOT copy old blocked description verbatim.
    db.execute("DELETE FROM channel_blacklist")
    t2_slug = "r19-topic-all-old-blk"
    t2_id = stable_id("topic", t2_slug)
    notes.write(t2_id, "topics", "星河全废", "SECRET_DESC_FROM_A", "## 现状与定性\n\nSECRET_DESC_FROM_A\n\n## 关键时间线\n\n- 2026-12-01：旧闻。", (e_ta,), slug=t2_slug, extra_meta={"entity_names": ["星河项目"]})
    r_td = _ingest_raw(db, "wechat_mp", "td-ok", "r19-6d", now_m, "全新独立事件DELTA_OK。", channel_name="TD")
    e_td = db.add_event("独立D", "全新独立事件DELTA_OK。", 0.85, [r_td])
    update_entities(db, ("星河项目", "星河核心"), "星河项目", event_id=e_td)

    def _send_all_old_blk(body):
        ev_id = json.loads(body["messages"][1]["content"])["events"][0]["event_id"]
        db.blacklist_channel("tg_group", "ta-blk", "TA")
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{"event_id": ev_id, "action": "link_topic", "matched_topic_slug": t2_slug, "related_event_ids": [e_tb], "prev_context": "A上下文", "delta": "DELTA_OK", "shift": "新进展"}]
        }, ensure_ascii=False)}}

    topics_mod.link_events_to_topics(
        cfg_top19, db, notes,
        Analyzer(cfg_top19, None, _send_all_old_blk),
        [{"memory_id": e_td}], "", moment=datetime.now(LOCAL_ZONE) + timedelta(seconds=5),
    )
    rebuilt2, _ = notes.get_entry(t2_id)
    assert "SECRET_DESC_FROM_A" not in rebuilt2.description and "SECRET_DESC_FROM_A" not in rebuilt2.text

    # P1 #8: partially blocked topic loses last eligible citation during retrieval -> probe aborts commit.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM job_state")
    db.blacklist_channel("tg_group", "ta-blk", "TA")
    r_p8 = _ingest_raw(db, "wechat_mp", "p8-ok", "r19-8a", now_m, "高热度触发补查事件。", channel_name="P8Ok", highlighted=True)
    e_p8 = db.add_event("补查P8", "摘要。", 0.90, [r_p8], meta={"story_link": {"topic_id": t_id, "topic_slug": t_slug, "topic_title": "星河项目追踪"}})
    rebuilt_note, rebuilt_meta = notes.get_entry(t_id)
    notes.write(t_id, "topics", rebuilt_note.title, rebuilt_note.description, rebuilt_note.text, (e_ta, e_tb), slug=t_slug, extra_meta=rebuilt_meta)

    def _blk_last_citation(*_a, **_kw):
        db.blacklist_channel("wechat_mp", "tb-ok", "TB")
        return [ProbeEvidence("web", "tavily", "", "", "normal", "网页", "网页正文。", "https://example.org/p8", now_m.isoformat(), "", 0)]

    monkeypatch.setattr(WebSearchRouter, "search", _blk_last_citation)
    assert probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true", MAGPIE_API_KEY=""), db, notes, None, e_p8, trigger="auto") is None
    assert "probe" not in json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e_p8,))[0]["meta_json"])

    # P1 #9 & P2 #1: WeChat per-group survival in _prepare_wechat_mp + upgrade commit reloads fresh raw_items.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    r_hist_a = _ingest_raw(db, "wechat_mp", "mp-hist-a", "r19-p21a", now_m - timedelta(hours=4), "独享标题甲十九\n历史甲正文。", channel_name="HistA", url="")
    r_hist_b = _ingest_raw(db, "wechat_mp", "mp-hist-b", "r19-p21b", now_m - timedelta(hours=3), "独享标题乙十九\n历史乙正文。", channel_name="HistB", url="")
    e_mp_mix = db.add_event("混合历史文章", "摘要。", 0.80, [r_hist_a, r_hist_b])
    r_in_a = _ingest_raw(db, "wechat_mp", "mp-in-a", "r19-p21c", now_m, "独享标题甲十九\n入站甲短文。", channel_name="InA", url="")
    r_in_b = _ingest_raw(db, "wechat_mp", "mp-in-b", "r19-p21d", now_m, "独享标题乙十九\n入站乙短文。", channel_name="InB", url="")
    orig_list_blk = db.list_blacklisted_channels
    blk_calls = 0

    def _blk_hist_a_between_match_and_tx():
        nonlocal blk_calls
        blk_calls += 1
        if blk_calls == 2:
            db.blacklist_channel("wechat_mp", "mp-hist-a", "HistA")
        return orig_list_blk()

    monkeypatch.setattr(db, "list_blacklisted_channels", _blk_hist_a_between_match_and_tx)
    mp_new_groups, _ = digest._prepare_wechat_mp(db, [r_in_a, r_in_b], (now_m - timedelta(hours=12)).isoformat())
    monkeypatch.undo()
    assert {row["memory_id"] for grp in mp_new_groups for row in grp} == {r_in_a["memory_id"]}
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_in_b["memory_id"],))[0]["disposition"] == "deduped"

    # P1 #9: upgrade commit detects historical row channel_id corrected to blacklisted publisher during analyzer.analyze.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    db.blacklist_channel("wechat_mp", "mp-blk-pub", "BlkPub19")
    r_up_old = _ingest_raw(db, "wechat_mp", "mp-wrong-ok", "r19-9old", now_m - timedelta(hours=2), "OLD_EXCLUSIVE_PHRASE_19。", channel_name="WrongOk", url="https://mp.weixin.qq.com/s?__biz=MzC=&mid=303&idx=1&sn=ccc")
    e_up19 = db.add_event("待升级短讯19", "旧摘要。", 0.75, [r_up_old])
    db.mark_reviewed([r_up_old["memory_id"]], "event")
    r_up_new = _ingest_raw(db, "wechat_mp", "mp-up-ok", "r19-9new", now_m, "升级长文正文" * 200, channel_name="UpOk", url="https://mp.weixin.qq.com/s?__biz=MzC=&mid=303&idx=1&sn=ccc")

    def _correct_cid_during_analyze(self, ev_rows, _ref):
        db.execute("UPDATE raw_items SET channel_id='mp-blk-pub' WHERE memory_id=?", (r_up_old["memory_id"],))
        return Analysis("误升级", "包含OLD_EXCLUSIVE_PHRASE_19", 0.85, [], [])

    monkeypatch.setattr(Analyzer, "analyze", _correct_cid_during_analyze)
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    cfg_up19 = _config(settings, MAGPIE_API_KEY="k", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false")
    digest._analyze_pending(cfg_up19, db, Analyzer(cfg_up19, None), "", now_m, False)
    monkeypatch.undo()
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_up_new["memory_id"],)) == []
    assert "OLD_EXCLUSIVE_PHRASE_19" not in db.rows("SELECT summary FROM events WHERE memory_id=?", (e_up19,))[0]["summary"]

    # P1 #10 & P2 #3 & P1 #11:
    # - Absorbed merged report card clears user_note & shared_app when card/snap has blocked manual item.
    # - /api/memory/index & /api/memory/notes/{id} pass slug and stay visible when slug-linked eligible event exists.
    # - _digest reads fresh email_actions + blacklist right before writing *_email_actions.md.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    r_m10 = _ingest_raw(db, "manual", "man19-blk", "r19-10a", now_m, "手记原文。", channel_name="Man19", extra={"user_note": "机密备注19", "shared_app": "SecretApp19"})
    r_w10 = _ingest_raw(db, "wechat_mp", "wx19-allow", "r19-10b", now_m, "合法微信报道19。", channel_name="WxAllow19")
    e_target10 = db.add_event("目标事件19", "目标摘要。", 0.85, [_ingest_raw(db, "wechat_mp", "wx19-t", "r19-10c", now_m, "目标。", channel_name="WxT")])
    e_src10 = db.add_event("待吸收事件19", "混合内容。", 0.85, [r_m10, r_w10])
    rep_card10 = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (e_src10,))[0], db.event_items([e_src10], full=True)[e_src10], blocked_channels=blocked_channel_matcher([]))
    assert rep_card10["user_note"] == "机密备注19" and rep_card10["shared_app"] == "SecretApp19"
    with db.connect() as conn:
        conn.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
            "rep19", str(now_m.date()), "am", now_m.isoformat(),
            json.dumps({"headline": "早报", "overview": {"theme": "", "lines": []}, "events": [rep_card10]}, ensure_ascii=False),
        ))
        conn.execute("INSERT INTO report_events VALUES (?,?,?)", ("rep19", e_src10, now_m.isoformat()))
    db.merge_events(e_target10, [e_src10], title="合并后目标", summary="合并。", score=0.86)
    db.blacklist_channel("manual", "man19-blk", "Man19")

    t3_slug = "r19-slug-visible"
    t3_id = stable_id("topic", t3_slug)
    r_t3_blk = _ingest_raw(db, "tg_group", "t3-blk", "r19-p23a", now_m - timedelta(days=1), "旧黑名单话题源。", channel_name="T3Blk")
    e_t3_blk = db.add_event("旧黑名单事件", "黑。", 0.80, [r_t3_blk])
    db.blacklist_channel("tg_group", "t3-blk", "T3Blk")
    notes.write(t3_id, "topics", "Slug话题19", "描述19", "正文", (e_t3_blk,), slug=t3_slug)
    r_t3_ok = _ingest_raw(db, "wechat_mp", "t3-ok", "r19-p23b", now_m, "Slug直连可用事件。", channel_name="T3Ok")
    db.add_event("Slug可用事件", "可用。", 0.85, [r_t3_ok], meta={"story_link": {"topic_id": t3_id, "topic_slug": t3_slug, "topic_title": "Slug话题19"}})

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        rep_items = client.get("/api/reports/rep19", headers=auth_headers).json()["content"]["events"]
        assert rep_items[0]["user_note"] == "" and rep_items[0]["shared_app"] == ""
        assert client.get(f"/api/topics/{t3_id}", headers=auth_headers).status_code == 200
        assert t3_id in {n["memory_id"] for n in client.get("/api/memory/index", headers=auth_headers).json()["notes"]}
        assert client.get(f"/api/memory/notes/{t3_id}", headers=auth_headers).status_code == 200

    # P1 #11: blocking email sender during summarize_report excludes it from *_email_actions.md & count.
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_mail19 = _ingest_raw(db, "email", "mail19@example.test", "r19-11", now_m, "事务邮件待办19。", channel_name="Mail19")
    db.add_event("待办19", "摘要19。", 0.90, [r_mail19], meta={"email": {"category": "A", "resolved": False, "urgency": "high", "action_required": True}})
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_a, **_kw: MapResult([], set(), set()))
    monkeypatch.setattr(digest, "reduce_chat_topics", lambda *_a, **_kw: ([], ""))

    def _blk_mail_in_summarize(_self, grouped, _ref):
        db.blacklist_channel("email", "mail19@example.test", "Mail19")
        return digest.local_report_overview(grouped)

    monkeypatch.setattr(Analyzer, "summarize_report", _blk_mail_in_summarize)
    cfg19 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false", CONSOLIDATE_ENABLED="false", ACTIVE_SEARCH_ENABLED="false", TOPIC_LINK_ENABLED="false")
    res19 = digest._digest(cfg19, db, now_m, "am")
    assert "email_actions" not in res19
    assert not (settings.data / "reports" / f"{now_m.date()}_am_email_actions.md").exists()

    # P2 #2: high-tier TG with blank raw channel_id + item-bound saved ID survives blacklisted display-name collision & TG_BROADCAST_REPORT_MAX_EVENTS=0.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_tiers")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "hi19-id", "high", "Collide19")
    db.blacklist_channel("tg_group", "blk19-other", "Collide19")
    r_hi19 = _ingest_raw(db, "tg_group", "hi19-id", "r19-p22", now_m, "高价值频道正式公告。", channel_name="Collide19", extra={"tg_kind": "channel"})
    e_hi19 = db.add_event("高价值碰撞19", "公告19。", 0.85, [r_hi19])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_hi19["memory_id"],))
    hi_items19 = db.event_items([e_hi19], full=True).get(e_hi19, [])
    hi_card19 = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (e_hi19,))[0],
        hi_items19,
        channel_tiers=db.channel_tier_map(),
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert hi_card19["channel_tier"] == "high"
    selected19 = digest._select_report_events(
        [hi_card19],
        _config(settings, TG_BROADCAST_REPORT_MAX_EVENTS="0"),
        db,
        db.channel_tier_map(),
    )
    assert len(selected19) == 1


def test_round20_audit_regressions(settings, db, monkeypatch):
    from fastapi.testclient import TestClient

    from app.db import _bilibili_bvid, event_sources, filter_blocked_probe
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline.consolidate import consolidate_events
    from app.pipeline.ingest import ingest_collected, previous_items
    from app.push.fallback_alert import overdue_sources
    from app.search import local as local_mod, probe
    from app.search.web import ProbeEvidence, WebSearchRouter

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime.now(LOCAL_ZONE)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # P1 #1 & P1 #2: ingest blocks t.me URLs & tab-ID/matching-name rows; ingest_collected skips upsert_item_enrichment when blocked.
    db.blacklist_channel("tg_group", "@WireDesk", "WireDesk")
    db.blacklist_channel("qq_group", "qq20-blk", "BlkNameQQ20")
    assert db.ingest([(CollectedItem.model_validate({
        "source": "tg_group", "channel_id": "https://t.me/WireDesk", "channel_name": "Alias",
        "message_id": "r20-1a", "timestamp": now_m, "content": "频道链接上传应被拒绝。",
    }), "")]) == []
    assert db.ingest([(CollectedItem.model_validate({
        "source": "qq_group", "channel_id": "\t", "channel_name": "BlkNameQQ20",
        "message_id": "r20-1b", "timestamp": now_m, "content": "制表符ID同名上传应被拒绝。",
    }), "")]) == []
    assert overdue_sources(db) == []
    assert db.recent_channel_activity((now_m - timedelta(days=1)).isoformat(), (now_m + timedelta(days=1)).isoformat()) == []

    db.execute("DELETE FROM channel_blacklist")
    r_ref20 = _ingest_raw(db, "wechat_mp", "wx20-ref", "r20-2", now_m, "旧正文内容20。", channel_name="WxRef20")
    prev20 = previous_items(db, "wechat_mp", "wx20-ref", ["r20-2"])
    db.blacklist_channel("wechat_mp", "wx20-ref", "WxRef20")
    updated_item = CollectedItem.model_validate({
        "source": "wechat_mp", "channel_id": "wx20-ref", "channel_name": "WxRef20",
        "message_id": "r20-2", "timestamp": now_m, "content": "拉黑后偷改的新正文20。",
    })
    assert ingest_collected([updated_item], settings, db, prev20, allow_vision=False) == []
    assert db.rows("SELECT content FROM raw_items WHERE memory_id=?", (r_ref20["memory_id"],))[0]["content"] == "旧正文内容20。"

    # P1 #3: _preserve_saved_channel_ids counts identified entries too; event_sources keeps saved channel_id when live is blank.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    same_ts20 = now_m - timedelta(minutes=8)
    r_known = _ingest_raw(db, "wechat_mp", "wx20-a", "r20-3a", same_ts20, "同秒已知A。", channel_name="KnownA", url="")
    r_blank = _ingest_raw(db, "wechat_mp", "wx20-b", "r20-3b", same_ts20, "同秒涉黑B。", channel_name="BlkB", url="")
    e_p3a = db.add_event("已知A", "A。", 0.80, [r_known])
    e_p3b = db.add_event("匿名B", "B。", 0.80, [r_blank])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_blank["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "wechat_mp", "channel_id": "wx20-a", "channel_name": "KnownA", "timestamp": r_known["timestamp"]},
    ]), e_p3a))
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (e_p3b,))
    db.merge_events(e_p3a, [e_p3b], title="合并20", summary="合并。", score=0.82)
    db.blacklist_channel("wechat_mp", "wx20-b", "BlkB")
    det3 = db.get_event_detail(e_p3a, "owner@example.test")
    assert all(it["memory_id"] != r_blank["memory_id"] for it in det3["items"])

    r_ren = _ingest_raw(db, "tg_group", "tg20-saved", "r20-3c", now_m, "改名保留归因内容详情说明。", channel_name="NewTgName")
    r_cool_ren = _ingest_raw(db, "coolapk", "cool20-ok", "r20-3d", now_m, "改名保留归因酷安补充内容。", channel_name="Cool20Ok")
    e_ren = db.add_event("改名保留归因内容", "改名保留归因内容详情说明。", 0.80, [r_ren])
    e_cool_ren = db.add_event("改名保留归因内容", "改名保留归因酷安补充内容。", 0.78, [r_cool_ren])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_ren["memory_id"],))
    cfg_con20 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1")
    an_con20 = Analyzer(cfg_con20, None, lambda body: {"finish_reason": "stop", "message": {"content": json.dumps({
        "groups": [{"event_ids": ["E1", "E2"], "title": "改名保留归因内容汇总", "summary": "改名保留归因内容详情说明与酷安补充内容。", "key_points": [], "entities": []}],
    }, ensure_ascii=False)}})
    assert consolidate_events(cfg_con20, db, an_con20, db.rows("SELECT * FROM events WHERE memory_id IN (?,?) ORDER BY created_at DESC", (e_ren, e_cool_ren)))["merged_groups"] == 1
    db.blacklist_channel("tg_group", "tg20-saved", "OrigName20")
    merged_ren_id = next(r["memory_id"] for r in db.rows("SELECT memory_id FROM events WHERE status='active' AND memory_id IN (?,?)", (e_ren, e_cool_ren)))
    det_ren = db.get_event_detail(merged_ren_id, "owner@example.test")
    assert all(it["memory_id"] != r_ren["memory_id"] for it in det_ren["items"])

    # P1 #4: partial/unresolvable topic rebuild replaces dirty description & clears prev_context/shift; slug-only visible API hides blocked wiki prose.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_ta = _ingest_raw(db, "tg_group", "ta20-blk", "r20-4a", now_m - timedelta(days=2), "TA20谣言。", channel_name="TA20")
    r_tb = _ingest_raw(db, "wechat_mp", "tb20-ok", "r20-4b", now_m - timedelta(days=1), "TB20客观事实。", channel_name="TB20")
    r_tc = _ingest_raw(db, "wechat_mp", "tc20-ok", "r20-4c", now_m, "TC20新进展。", channel_name="TC20")
    e_ta = db.add_event("谣言20A", "TA20谣言。", 0.80, [r_ta])
    e_tb = db.add_event("事实20B", "TB20客观事实。", 0.80, [r_tb])
    e_tc = db.add_event("新展20C", "TC20新进展。", 0.85, [r_tc])
    for eid_20 in (e_ta, e_tb, e_tc):
        update_entities(db, ("深蓝专题20", "深蓝核心20"), "深蓝", event_id=eid_20)
    t4_slug = "r20-topic-desc"
    t4_id = stable_id("topic", t4_slug)
    notes.write(t4_id, "topics", "深蓝专题", "UNIQUE_A_DESC_20", "## 现状与定性\n\nUNIQUE_A_DESC_20\n\n## 关键时间线\n\n- 2026-12-01：A", (e_ta, e_tb), slug=t4_slug, extra_meta={"entity_names": ["深蓝专题20"]})
    db.blacklist_channel("tg_group", "ta20-blk", "TA20")
    cfg_top20 = _config(settings, MAGPIE_API_KEY="k", MAGPIE_BASE_URL="https://gateway.test/v1", MEMORY_VECTOR_ENABLED="false")
    topics_mod.link_events_to_topics(
        cfg_top20, db, notes,
        Analyzer(cfg_top20, None, lambda body: {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{"event_id": json.loads(body["messages"][1]["content"])["events"][0]["event_id"], "action": "link_topic", "matched_topic_slug": t4_slug, "related_event_ids": [e_tb], "prev_context": "ctx", "delta": "TC20新进展。", "shift": "转"}]
        }, ensure_ascii=False)}}),
        [{"memory_id": e_tc}], "", moment=datetime.now(LOCAL_ZONE) + timedelta(seconds=5),
    )
    n4, _ = notes.get_entry(t4_id)
    assert "UNIQUE_A_DESC_20" not in n4.description and "UNIQUE_A_DESC_20" not in n4.text

    # Unresolvable citation triggers clean rebuild & clears prev_context/shift.
    t4b_slug = "r20-topic-missing-cit"
    t4b_id = stable_id("topic", t4b_slug)
    notes.write(t4b_id, "topics", "深蓝缺失引用", "MISSING_CIT_DESC_20", "## 现状与定性\n\nMISSING_CIT_DESC_20\n\n## 关键时间线\n\n- 2026-12-01：缺失", ("missing-ev-id-20", e_tb), slug=t4b_slug, extra_meta={"entity_names": ["深蓝专题20"]})
    r_td20 = _ingest_raw(db, "wechat_mp", "td20-ok", "r20-4d", now_m, "TD20独立验证。", channel_name="TD20")
    e_td20 = db.add_event("验证20D", "TD20独立验证。", 0.85, [r_td20])
    update_entities(db, ("深蓝专题20", "深蓝核心20"), "深蓝", event_id=e_td20)
    topics_mod.link_events_to_topics(
        cfg_top20, db, notes,
        Analyzer(cfg_top20, None, lambda body: {"finish_reason": "stop", "message": {"content": json.dumps({
            "links": [{"event_id": json.loads(body["messages"][1]["content"])["events"][0]["event_id"], "action": "link_topic", "matched_topic_slug": t4b_slug, "related_event_ids": [e_tb], "prev_context": "不应保留", "delta": "TD20独立验证。", "shift": "不应保留"}]
        }, ensure_ascii=False)}}),
        [{"memory_id": e_td20}], "", moment=datetime.now(LOCAL_ZONE) + timedelta(seconds=5),
    )
    n4b, _ = notes.get_entry(t4b_id)
    assert "MISSING_CIT_DESC_20" not in n4b.description and "MISSING_CIT_DESC_20" not in n4b.text
    td_sl = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (e_td20,))[0]["meta_json"])["story_link"]
    assert td_sl["prev_context"] == "" and td_sl["shift"] == ""

    # Slug-only visible topic blanks blocked-only wiki prose in APIs while preserving manual note.
    t4c_slug = "r20-slug-blank-wiki"
    t4c_id = stable_id("topic", t4c_slug)
    notes.write(t4c_id, "topics", "仅Slug可见", "BLOCKED_ONLY_DESC_20", "## 现状与定性\n\nBLOCKED_ONLY_BODY_20\n\n## 手动备注\n\n用户保留手记20", (e_ta,), slug=t4c_slug)
    r_slug_ok = _ingest_raw(db, "wechat_mp", "slug20-ok", "r20-4e", now_m, "Slug可用关联。", channel_name="SlugOk20")
    db.add_event("Slug关联20", "可用。", 0.85, [r_slug_ok], meta={"story_link": {"topic_id": t4c_id, "topic_slug": t4c_slug, "topic_title": "仅Slug可见"}})
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        td_resp = client.get(f"/api/topics/{t4c_id}", headers=auth_headers).json()
        assert td_resp["description"] == "" and "BLOCKED_ONLY_BODY_20" not in td_resp["text"] and "用户保留手记20" in td_resp["text"]
        np_resp = client.get(f"/api/memory/notes/{t4c_id}", headers=auth_headers).json()
        assert np_resp["description"] == "" and np_resp["wiki_text"] == "" and np_resp["manual_note"] == "用户保留手记20"

    # P1 #5 & P2 #5: partially-blocked cited event blanks topic description/text in probe planner; dead-citation pinned topic doesn't auto-probe.
    db.execute("DELETE FROM job_state")
    r_mix_blk = _ingest_raw(db, "tg_group", "mix20-blk", "r20-5a", now_m, "黑名单TG贡献句子。", channel_name="MixBlk20")
    r_mix_ok = _ingest_raw(db, "wechat_mp", "mix20-ok", "r20-5b", now_m, "合法微信贡献。", channel_name="MixOk20")
    e_cited_mix = db.add_event("混合引用事件", "混合。", 0.85, [r_mix_blk, r_mix_ok])
    db.blacklist_channel("tg_group", "mix20-blk", "MixBlk20")
    t5_slug = "r20-topic-mix-cited"
    t5_id = stable_id("topic", t5_slug)
    notes.write(t5_id, "topics", "混合引用话题", "SECRET_MIX_DESC_20", "## 现状与定性\n\nSECRET_MIX_BODY_20", (e_cited_mix,), slug=t5_slug, extra_meta={"pinned": True})
    r_p5_ev = _ingest_raw(db, "wechat_mp", "p5-ok", "r20-5c", now_m, "允许单源。", channel_name="P5Ok", highlighted=True)
    e_p5_ev = db.add_event("主查询标题20", "主摘要20。", 0.90, [r_p5_ev], meta={"story_link": {"topic_id": t5_id, "topic_slug": t5_slug, "topic_title": "混合引用话题"}})
    captured_contexts: list[dict] = []
    monkeypatch.setattr(probe, "_expand_queries", lambda _m, ctx: captured_contexts.append(ctx) or ["主查询标题20"])
    monkeypatch.setattr(WebSearchRouter, "search", lambda *_a, **_kw: [])
    probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true", MAGPIE_API_KEY=""), db, notes, None, e_p5_ev, trigger="manual")
    assert captured_contexts and captured_contexts[0]["topic"]["description"] == "" and captured_contexts[0]["topic"]["text"] == ""
    monkeypatch.undo()

    # P2 #5: pinned topic with all citations blocked does NOT qualify low-score single-source event for auto digest probe.
    t5b_slug = "r20-pinned-dead"
    t5b_id = stable_id("topic", t5b_slug)
    notes.write(t5b_id, "topics", "置顶全废", "d", "t", (e_ta,), slug=t5b_slug, extra_meta={"pinned": True})
    r_low20 = _ingest_raw(db, "wechat_mp", "low20-ok", "r20-5d", now_m, "低分单源。", channel_name="Low20")
    e_low20 = db.add_event("低分事件20", "低分。", 0.55, [r_low20], meta={"story_link": {"topic_id": t5b_id, "topic_slug": t5b_slug, "topic_title": "置顶全废"}})
    cand_low20 = [{"memory_id": e_low20, "score": 0.55, "meta": {"story_link": {"topic_id": t5b_id, "topic_slug": t5b_slug}}}]
    assert probe.select_probe_candidates(settings, db, notes, cand_low20) == []
    assert probe.probe_digest_events(_config(settings, ACTIVE_SEARCH_ENABLED="true"), db, notes, None, cand_low20) == {}

    # P1 #6, P1 #7, P1 #8, P2 #6: canonical probe URLs, strict Bilibili host BVID matcher, tab whitespace ID recovery, XHS hidden origin skip.
    assert _bilibili_bvid("https://news.example.com/a?ref=https://www.bilibili.com/video/BV1AbCdEfGh1") == ""
    assert _bilibili_bvid("https://www.bilibili.com/video/BV1AbCdEfGh1?spm_id_from=333.1") == "BV1AbCdEfGh1"

    r_tab_leg = _ingest_raw(db, "tg_group", "tab20-blk", "r20-7a", now_m, "tabprobe20 制表符旧归因内容。", channel_name="RenamedTab20", url="https://t.me/tab20/9")
    e_tab_leg = db.add_event("制表符旧事件", "旧。", 0.80, [r_tab_leg])
    db.execute("UPDATE raw_items SET channel_id='\t' WHERE memory_id=?", (r_tab_leg["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "tg_group", "channel_id": "tab20-blk", "channel_name": "OrigTab20", "url": "https://t.me/tab20/9", "timestamp": r_tab_leg["timestamp"]},
    ]), e_tab_leg))
    _ingest_raw(db, "tg_group", "arc20-tg-blk", "r20-6a", now_m, "tg_arc20_content。", channel_name="ArcTg20", url="https://t.me/arctg20/11")
    db.blacklist_channel("tg_group", "arc20-tg-blk", "ArcTg20")
    _ingest_raw(db, "wechat_mp", "arc20-wx-later", "r20-6b", now_m, "wx_arc20_later。", channel_name="ArcWx20", url="https://mp.weixin.qq.com/s/arc20later")
    r_p6_main = _ingest_raw(db, "wechat_mp", "p6-main", "r20-6c", now_m, "主事件tabprobe20。", channel_name="P6Main", highlighted=True)
    e_p6_main = db.add_event("tabprobe20", "tabprobe20。", 0.90, [r_p6_main])
    _ingest_raw(db, "bilibili", "444", "r20-6b4", now_m, "later_blk_up_20", channel_name="LaterBlkUp", url="https://www.bilibili.com/video/BV2000000004")
    monkeypatch.setattr(WebSearchRouter, "search", lambda *_a, **_kw: [
        ProbeEvidence("web", "tavily", "", "", "normal", "预览参数TG", "tg预览", "https://t.me/s/arctg20/11?single#frag", now_m.isoformat(), "", 0),
        ProbeEvidence("web", "tavily", "", "", "normal", "事后拉黑微信", "wx事后", "https://mp.weixin.qq.com/s/arc20later", now_m.isoformat(), "", 0),
        ProbeEvidence("web", "tavily", "", "", "normal", "第四B站", "bili事后", "https://www.bilibili.com/video/BV2000000004?spm_id_from=333.1", now_m.isoformat(), "", 0),
        ProbeEvidence("web", "tavily", "", "", "normal", "独立文章", "独立文章ref。", "https://news.example.com/a?ref=https://www.bilibili.com/video/BV2000000004", now_m.isoformat(), "", 0),
    ])
    p6_saved = probe.probe_event(_config(settings, ACTIVE_SEARCH_ENABLED="true", MAGPIE_API_KEY=""), db, notes, None, e_p6_main, trigger="manual")
    assert all("arctg20" not in ws["url"] for ws in p6_saved["web_sources"])
    assert p6_saved["chat_highlights"][0]["channel_id"] == "tab20-blk"
    db.blacklist_channel("tg_group", "tab20-blk", "OrigTab20")
    db.blacklist_channel("wechat_mp", "arc20-wx-later", "ArcWx20")
    db.blacklist_channel("bilibili", "444", "LaterBlkUp")
    p6_after = db.get_event_detail(e_p6_main, "owner@example.test")["meta"]["probe"]
    assert p6_after["chat_highlights"] == []
    assert [ws["url"] for ws in p6_after["web_sources"] if ws["provider"] == "tavily"] == ["https://news.example.com/a?ref=https://www.bilibili.com/video/BV2000000004"]
    monkeypatch.undo()

    # P1 #9 & P2 #1: WeChat dedup rejects incoming whose publisher became blocked or history headline changed; upgrade aborts if content changed during analyze.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    r_h20 = _ingest_raw(db, "wechat_mp", "mp20-hist", "r20-9a", now_m - timedelta(hours=3), "标题未改二十\n旧内容。", channel_name="Hist20", url="")
    e_h20 = db.add_event("历史20", "摘要。", 0.80, [r_h20])
    r_in20 = _ingest_raw(db, "wechat_mp", "mp20-in", "r20-9b", now_m, "标题未改二十\n新内容。", channel_name="In20", url="")
    orig_event_items20 = db.event_items

    def _mutate_hist_title_before_tx(event_ids, *, full=False):
        if e_h20 in event_ids:
            db.execute("UPDATE raw_items SET content='完全不同的新标题二十\n新内容。' WHERE memory_id=?", (r_h20["memory_id"],))
        return orig_event_items20(event_ids, full=full)

    monkeypatch.setattr(db, "event_items", _mutate_hist_title_before_tx)
    new_mp20, _ = digest._prepare_wechat_mp(db, [r_in20], (now_m - timedelta(hours=12)).isoformat())
    monkeypatch.undo()
    assert {r["memory_id"] for g in new_mp20 for r in g} == {r_in20["memory_id"]}
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_in20["memory_id"],)) == []

    # P2 #1: content edit during analyzer.analyze aborts WeChat upgrade commit.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    r_up_o = _ingest_raw(db, "wechat_mp", "mp20-uo", "r20-p21a", now_m - timedelta(hours=2), "旧短文。", channel_name="U20", url="https://mp.weixin.qq.com/s?__biz=MzD=&mid=404&idx=1&sn=ddd")
    e_u20 = db.add_event("旧升级20", "旧。", 0.75, [r_up_o])
    db.mark_reviewed([r_up_o["memory_id"]], "event")
    r_up_n = _ingest_raw(db, "wechat_mp", "mp20-un", "r20-p21b", now_m, "旧长文正本" * 200, channel_name="U20n", url="https://mp.weixin.qq.com/s?__biz=MzD=&mid=404&idx=1&sn=ddd")

    def _mutate_new_body_in_analyze(_self, _ev, _ref):
        db.execute("UPDATE raw_items SET content=? WHERE memory_id=?", ("修正后长文" * 200, r_up_n["memory_id"]))
        return Analysis("旧版本摘要", "应当放弃提交的旧摘要", 0.88, [], [])

    monkeypatch.setattr(Analyzer, "analyze", _mutate_new_body_in_analyze)
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    cfg_u20 = _config(settings, MAGPIE_API_KEY="k", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false")
    digest._analyze_pending(cfg_u20, db, Analyzer(cfg_u20, None), "", now_m, False)
    monkeypatch.undo()
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_up_n["memory_id"],)) == []
    assert db.rows("SELECT summary FROM events WHERE memory_id=?", (e_u20,))[0]["summary"] == "旧。"

    # P2 #3 & P2 #4: @WireDesk tier matches bare wiredesk across digest/topics/consolidate; allowed manual note survives unrelated WeChat block.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_tiers")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "@WireDesk", "high", "WireDesk")
    r_wd20 = _ingest_raw(db, "tg_group", "wiredesk", "r20-p23", now_m, "高价值无@句柄正文。", channel_name="WireDesk", extra={"tg_kind": "channel"})
    e_wd20 = db.add_event("WireDesk动态20", "正文。", 0.85, [r_wd20])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_wd20["memory_id"],))
    loaded_wd = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_wd20,)))
    assert loaded_wd[e_wd20].tg_broadcast_only is False
    card_wd = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (e_wd20,))[0],
        db.event_items([e_wd20], full=True)[e_wd20],
        channel_tiers=db.channel_tier_map(),
        blocked_channels=blocked_channel_matcher([]),
    )
    assert card_wd["channel_tier"] == "high" and card_wd["tg_broadcast_only"] is False
    assert digest._select_report_events([card_wd], _config(settings, TG_BROADCAST_REPORT_MAX_EVENTS="0"), db, db.channel_tier_map()) != []
    r_wd20_b = _ingest_raw(db, "tg_group", "norm20-tg", "r20-p23b", now_m, "普通TG对比测试内容。", channel_name="Norm20", extra={"tg_kind": "channel"})
    e_wd20_b = db.add_event("WireDesk高价值测试事件二十", "共同摘要核心事实描述二十，覆盖全部核心事实与结论。", 0.85, [r_wd20_b])
    db.execute("UPDATE events SET title=?, summary=? WHERE memory_id=?", ("WireDesk高价值测试事件二十", "共同摘要核心事实描述二十，覆盖全部核心事实与结论。", e_wd20))
    consolidate_events(
        _config(settings, MAGPIE_API_KEY=""), db, Analyzer(settings, None),
        db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (e_wd20_b, e_wd20)),
    )
    ev_states = {row["memory_id"]: row["status"] for row in db.rows("SELECT memory_id, status FROM events WHERE memory_id IN (?,?)", (e_wd20_b, e_wd20))}
    assert ev_states[e_wd20] == "active" and ev_states[e_wd20_b] == "merged"
    loaded_wd_after = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id=?", (e_wd20,)))
    assert loaded_wd_after[e_wd20].tg_broadcast_only is False

    # P2 #4: allowed manual user_note/shared_app preserved when only unrelated WeChat contributor is blacklisted.
    r_man_ok = _ingest_raw(db, "manual", "man20-ok", "r20-p24a", now_m, "允许手记正文。", channel_name="ManOk20", extra={"user_note": "保留备注20", "shared_app": "KeepApp20"})
    r_wx_blk = _ingest_raw(db, "wechat_mp", "wx20-blk", "r20-p24b", now_m, "无关被拉黑微信。", channel_name="WxBlk20")
    e_t24 = db.add_event("目标24", "目标。", 0.85, [_ingest_raw(db, "wechat_mp", "wx20-t", "r20-p24c", now_m, "目标正文。", channel_name="WxT24")])
    e_m24 = db.add_event("混合24", "摘要。", 0.85, [r_man_ok, r_wx_blk])
    card24 = digest.hydrate_report_event(db.rows("SELECT * FROM events WHERE memory_id=?", (e_m24,))[0], db.event_items([e_m24], full=True)[e_m24], blocked_channels=blocked_channel_matcher([]))
    with db.connect() as conn:
        conn.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
            "rep20-p24", str(now_m.date()), "pm", now_m.isoformat(),
            json.dumps({"headline": "晚报", "overview": {"theme": "", "lines": []}, "events": [card24]}, ensure_ascii=False),
        ))
        conn.execute("INSERT INTO report_events VALUES (?,?,?)", ("rep20-p24", e_m24, now_m.isoformat()))
    db.merge_events(e_t24, [e_m24], title="合并24", summary="合并。", score=0.86)
    db.blacklist_channel("wechat_mp", "wx20-blk", "WxBlk20")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        rep24 = client.get("/api/reports/rep20-p24", headers=auth_headers).json()["content"]["events"][0]
        assert rep24["user_note"] == "保留备注20" and rep24["shared_app"] == "KeepApp20"


def test_round21_audit_regressions(settings, db, monkeypatch):
    import base64
    import io
    import time
    from fastapi.testclient import TestClient
    from PIL import Image
    from app.db import (
        blocked_raw_probe_urls_for_conn,
        canonical_probe_url,
        filter_blocked_probe,
    )
    from app.main import create_app
    from app.memory import topics as topics_mod
    from app.pipeline import ingest as ingest_mod
    from app.push.fallback_alert import overdue_sources
    from app.schemas import ImageRef
    from app.search import web as web_mod

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # P1 #2: whitespace channel_id + blocked display name rejected before OCR/media registration;
    # duplicate with incoming blocked channel_name rejected before upsert_item_enrichment overwrite.
    db.blacklist_channel("tg_group", "blk-ws-21", "BlockedName21")
    buf = io.BytesIO()
    Image.new("RGB", (64, 64), color="red").save(buf, format="PNG")
    img_b64 = base64.b64encode(buf.getvalue()).decode("ascii")

    class _CountingOCR:
        def __init__(self):
            self.calls = 0

        def analyze_image(self, *_a, **_kw):
            self.calls += 1
            return "OCR", "VISION", 0.9

    counting_ocr = _CountingOCR()
    ws_item = CollectedItem.model_validate({
        "source": "tg_group",
        "channel_id": "   ",
        "channel_name": "BlockedName21",
        "message_id": "m21-ws",
        "timestamp": now_m,
        "content": "带图被屏蔽条目",
        "images": [ImageRef(ref=f"data:image/png;base64,{img_b64}")],
    })
    assert ingest_mod.ingest([ws_item], settings, db, ocr=counting_ocr) == []
    assert counting_ocr.calls == 0
    assert db.rows("SELECT media_id FROM media_assets") == []

    db.execute("DELETE FROM channel_blacklist")
    r_dup21 = _ingest_raw(db, "tg_group", "   ", "m21-dup", now_m, "原始合法正文。", channel_name="OldName21")
    db.blacklist_channel("tg_group", "blk21-cid", "NewBlocked21")
    dup_in = CollectedItem.model_validate({
        "source": "tg_group",
        "channel_id": "   ",
        "channel_name": "NewBlocked21",
        "message_id": "m21-dup",
        "timestamp": now_m,
        "content": "不应覆盖的屏蔽新正文",
    })
    assert ingest_mod.ingest_collected([dup_in], settings, db, {}, allow_vision=False) == []
    assert db.rows("SELECT content FROM raw_items WHERE memory_id=?", (r_dup21["memory_id"],))[0]["content"] == "原始合法正文。"

    # P1 #3: topic linking & Dream prompt blank description when partially blocked; _compiled_topic replaces lost citation description.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    r_blk21 = _ingest_raw(db, "tg_group", "blk21-ch", "m21-blk", now_m - timedelta(hours=2), "被拉黑来源文本。", channel_name="Blk21")
    r_ok21 = _ingest_raw(db, "wechat_mp", "ok21-mp", "m21-ok", now_m - timedelta(hours=1), "允许来源最新进展。", channel_name="Ok21")
    r_new21 = _ingest_raw(db, "wechat_mp", "new21-mp", "m21-new", now_m, "新增关联事件正文。", channel_name="New21")
    e_blk21 = db.add_event("屏蔽来源旧事件", "旧摘要包含敏感声称。", 0.85, [r_blk21])
    e_ok21 = db.add_event("安全事件二十一", "安全摘要描述。", 0.85, [r_ok21])
    e_new21 = db.add_event("安全事件新动态", "安全摘要描述与新进展。", 0.85, [r_new21])
    update_entities(db, ("安全事件",), "安全", event_id=e_ok21)
    update_entities(db, ("安全事件",), "安全", event_id=e_new21)
    topic_21 = notes.write(
        stable_id("topic", "sec-21"),
        "topics",
        "安全专题二十一",
        "含旧屏蔽来源声称的旧描述21",
        "## 现状与定性\n进行中\n\n## 关键时间线\n- 2026-12-03：安全事件二十一\n",
        (e_blk21, e_ok21),
        slug="sec-21",
        extra_meta={"event_count": 2, "last_event_at": now_m.isoformat(), "entity_names": ["安全事件"], "pinned": False},
    )
    db.blacklist_channel("tg_group", "blk21-ch", "Blk21")
    link_prompts: list[dict] = []

    class _LinkStub:
        def structured_completion(self, _sys, payload, **_kw):
            link_prompts.append(payload)
            return {"links": [{"event_id": e_new21, "topic_id": topic_21.memory_id, "role": "followup"}]}

    link_events_to_topics(
        _config(settings, MAGPIE_API_KEY="k"), db, notes, _LinkStub(),
        [db.rows("SELECT * FROM events WHERE memory_id=?", (e_new21,))[0]], "", moment=now_m,
    )
    assert link_prompts and link_prompts[0]["events"][0]["candidate_topics"][0]["description"] == ""

    loaded_ev21 = topics_mod._load_events(db, db.rows("SELECT * FROM events WHERE memory_id IN (?,?)", (e_ok21, e_new21)))
    cluster21 = topics_mod._Cluster(
        memory_id=topic_21.memory_id,
        slug="sec-21",
        title="安全专题二十一",
        event_ids={e_ok21, e_new21},
        entry=notes.get_entry(topic_21.memory_id),
        source_ids=(e_blk21, e_ok21),
    )
    dream_pay = topics_mod._dream_payload(cluster21, loaded_ev21)
    assert dream_pay["current_topic"]["description"] == ""
    compiled21 = topics_mod._compiled_topic(
        db, notes, cluster21, cluster21.entry,
        {
            "title": "安全专题二十一",
            "description": "模型生成的干净新描述21",
            "body": "## 现状与定性\n持续更新\n\n## 关键时间线\n- 2026-12-03：安全事件新动态\n",
            "source_ids": [e_ok21, e_new21],
        },
        loaded_ev21,
    )
    assert compiled21 is not None
    assert compiled21["description"] == "模型生成的干净新描述21"

    # P1 #4: /api/events, freshly generated digest/hydrate_report_event, and get_event_detail strip blocked raw probe URLs,
    # including blank-ID raw items whose publisher ID survived only in events.sources.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reports")
    db.execute("DELETE FROM report_events")
    blocked_url_21 = "https://mp.weixin.qq.com/s/blocked-article-21"
    r_raw_blk21 = _ingest_raw(db, "wechat_mp", "blk21-mp-pub", "m21-urlblk", now_m - timedelta(hours=1), "被屏蔽源网页文章。", channel_name="BlkMP21", url=blocked_url_21)
    e_holder21 = db.add_event("占位来源事件", "占位。", 0.85, [r_raw_blk21])
    # Convert r_raw_blk21 to blank live channel_id (ID survives only in e_holder21.sources).
    db.execute("UPDATE raw_items SET channel_id='', channel_name='新改名公众号21' WHERE memory_id=?", (r_raw_blk21["memory_id"],))
    r_target21 = _ingest_raw(db, "wechat_mp", "ok21-mp-pub", "m21-target", now_m, "安全事件独立报道正文。", channel_name="OkMP21", url="https://mp.weixin.qq.com/s/ok-article-21")
    e_target21 = db.add_event("独立事件二十一", "独立摘要。", 0.85, [r_target21])
    probe_payload_21 = {
        "probed_at": now_m.isoformat(),
        "trigger": "manual",
        "queries": ["独立事件"],
        "summary": "发现一条网页线索",
        "findings": [
            {"claim": "来自被屏蔽公众号", "source": "web", "kind": "web", "url": blocked_url_21},
            {"claim": "来自独立允许网页", "source": "web", "kind": "web", "url": "https://example.org/clean-21"},
        ],
        "chat_highlights": [],
        "web_sources": [
            {"title": "Blocked MP", "url": blocked_url_21, "provider": "tavily", "snippet": "blocked"},
            {"title": "Clean Web", "url": "https://example.org/clean-21", "provider": "tavily", "snippet": "clean"},
        ],
        "xhs_queued_keywords": [],
        "counts": {"local_chat": 0, "local_archive": 0, "bilibili": 0, "web": 2},
    }
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"probe": probe_payload_21}), e_target21))
    db.blacklist_channel("wechat_mp", "blk21-mp-pub", "BlkMP21")
    detail21 = db.get_event_detail(e_target21, "long")
    assert detail21 is not None
    assert [w["url"] for w in detail21["meta"]["probe"]["web_sources"]] == ["https://example.org/clean-21"]
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        ev_list21 = client.get("/api/events", headers=auth_headers).json()
        ev_t21 = next(ev for ev in ev_list21 if ev["memory_id"] == e_target21)
        ev_t21_probe = json.loads(ev_t21["meta_json"])["probe"]
        assert [w["url"] for w in ev_t21_probe["web_sources"]] == ["https://example.org/clean-21"]
    hydrated21 = digest.hydrate_report_event(
        db.rows("SELECT * FROM events WHERE memory_id=?", (e_target21,))[0],
        db.event_items([e_target21], full=True)[e_target21],
        blocked_channels=blocked_channel_matcher(db.list_blacklisted_channels()),
        extra_blocked_probe_urls=db.blocked_raw_probe_urls(probe_payload_21),
    )
    assert [w["url"] for w in hydrated21["meta"]["probe"]["web_sources"]] == ["https://example.org/clean-21"]
    rep_card21 = [{"memory_id": e_target21, "meta": {"probe": probe_payload_21}, "score": 0.85, "sources": json.loads(db.rows("SELECT sources FROM events WHERE memory_id=?", (e_target21,))[0]["sources"])}]
    digest._refresh_report_analysis(db, rep_card21, blocked_channel_matcher(db.list_blacklisted_channels()))
    assert [w["url"] for w in rep_card21[0]["meta"]["probe"]["web_sources"]] == ["https://example.org/clean-21"]

    # P1 #5: canonical_probe_url + fresh web probe + filter_blocked_probe reject t.me variants and unseen post 42 from blocked TG handle.
    assert canonical_probe_url("https://t.me/WireDesk/41") == canonical_probe_url("https://t.me/s/wiredesk/41?single")
    assert canonical_probe_url("https://t.me/WireDesk/41") == canonical_probe_url("http://telegram.me/WireDesk/41")
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    _ingest_raw(db, "tg_group", "wiredesk", "41", now_m, "频道41消息", channel_name="WireDesk", url="https://t.me/WireDesk/41")
    db.blacklist_channel("tg_group", "@WireDesk", "WireDesk")
    r_p15 = _ingest_raw(db, "wechat_mp", "ok21-p15", "m21-p15", now_m, "安全事件二十一之独立来源。", channel_name="OkP15")
    e_p15 = db.add_event("独立探测二十一", "独立摘要二十一。", 0.85, [r_p15])
    monkeypatch.setattr(
        web_mod.WebSearchRouter, "search",
        lambda *_a, **_kw: [
            web_mod.ProbeEvidence(kind="tavily", source="tavily", channel_id="", channel_name="WireDesk s", title="s", snippet="sn", url="https://t.me/s/wiredesk/41?single", timestamp=now_m.isoformat()),
            web_mod.ProbeEvidence(kind="tavily", source="tavily", channel_id="", channel_name="WireDesk tg", title="tg", snippet="sn", url="https://telegram.me/WireDesk/41", timestamp=now_m.isoformat()),
            web_mod.ProbeEvidence(kind="tavily", source="tavily", channel_id="", channel_name="WireDesk 42", title="42", snippet="sn", url="https://t.me/WireDesk/42", timestamp=now_m.isoformat()),
            web_mod.ProbeEvidence(kind="tavily", source="tavily", channel_id="", channel_name="Clean News", title="clean", snippet="sn", url="https://example.com/ok-news-21", timestamp=now_m.isoformat()),
        ],
    )
    monkeypatch.setattr("app.search.probe.salvage_local_evidence", lambda *_a, **_kw: [])
    probed15 = probe_event(settings, db, notes, None, e_p15, trigger="manual")
    monkeypatch.undo()
    assert probed15 is not None
    assert [w["url"] for w in probed15["web_sources"]] == ["https://example.com/ok-news-21"]
    filtered15 = filter_blocked_probe(
        {
            "findings": [
                {"claim": "post 42", "source": "tavily", "kind": "tavily", "url": "https://t.me/WireDesk/42"},
                {"claim": "clean", "source": "tavily", "kind": "tavily", "url": "https://example.com/ok-news-21"},
            ],
            "chat_highlights": [],
            "web_sources": [
                {"title": "42", "url": "https://t.me/WireDesk/42", "provider": "tavily", "snippet": "42"},
                {"title": "clean", "url": "https://example.com/ok-news-21", "provider": "tavily", "snippet": "c"},
            ],
            "counts": {"local_chat": 0, "local_archive": 0, "web": 2},
        },
        blocked_channel_matcher(db.list_blacklisted_channels()),
    )
    assert [w["url"] for w in filtered15["web_sources"]] == ["https://example.com/ok-news-21"]

    # P1 #7: 2-item WeChat group with one diverged headline doesn't dedup unrelated item; upgrade aborts on URL mutation.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    r_old17 = _ingest_raw(db, "wechat_mp", "mp21-o", "m21-o17", now_m - timedelta(hours=3), "统一标题二十一\n旧正文。", channel_name="MPO", url="")
    e_old17 = db.add_event("旧公众号事件二十一", "旧。", 0.80, [r_old17])
    r_g1 = _ingest_raw(db, "wechat_mp", "mp21-g1", "m21-g1", now_m, "统一标题二十一\n新版本一。", channel_name="MPG1", url="")
    r_g2 = _ingest_raw(db, "wechat_mp", "mp21-g2", "m21-g2", now_m, "统一标题二十一\n新版本二。", channel_name="MPG2", url="")
    orig_fresh_mp_17 = digest._fresh_mp_rows

    def _diverge_g2(db_arg, item_ids):
        ids = list(item_ids)
        if r_g2["memory_id"] in ids:
            db.execute("UPDATE raw_items SET content='完全无关的其他文章\n别的内容。' WHERE memory_id=?", (r_g2["memory_id"],))
        return orig_fresh_mp_17(db_arg, ids)

    monkeypatch.setattr(digest, "_fresh_mp_rows", _diverge_g2)
    new_mp17, _ = digest._prepare_wechat_mp(db, [r_g1, r_g2], (now_m - timedelta(hours=12)).isoformat())
    monkeypatch.undo()
    assert r_g2["memory_id"] in {r["memory_id"] for g in new_mp17 for r in g}
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_g2["memory_id"],)) == []

    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM reviewed_items")
    r_u21_o = _ingest_raw(db, "wechat_mp", "mp21-uo", "m21-u21o", now_m - timedelta(hours=2), "旧短摘要。", channel_name="U21O", url="https://mp.weixin.qq.com/s?__biz=MzA=&mid=101&idx=1&sn=aaa")
    e_u21 = db.add_event("升级url校验", "旧。", 0.75, [r_u21_o])
    db.mark_reviewed([r_u21_o["memory_id"]], "event")
    r_u21_n = _ingest_raw(db, "wechat_mp", "mp21-un", "m21-u21n", now_m, "长文升级验证正文" * 200, channel_name="U21N", url="https://mp.weixin.qq.com/s?__biz=MzA=&mid=101&idx=1&sn=aaa")

    def _mutate_url_in_analyze(_self, _ev, _ref):
        db.execute("UPDATE raw_items SET url=? WHERE memory_id=?", ("https://mp.weixin.qq.com/s?__biz=MzA=&mid=999&idx=1&sn=bbb", r_u21_n["memory_id"]))
        return Analysis("错误升级标题", "不同文章URL", 0.88, [], [])

    monkeypatch.setattr(Analyzer, "analyze", _mutate_url_in_analyze)
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    cfg_21 = _config(settings, MAGPIE_API_KEY="k", CHAT_DISTILL_ENABLED="false", TG_DISTILL_ENABLED="false")
    digest._analyze_pending(cfg_21, db, Analyzer(cfg_21, None), "", now_m, False)
    monkeypatch.undo()
    assert db.rows("SELECT disposition FROM reviewed_items WHERE item_id=?", (r_u21_n["memory_id"],)) == []
    assert db.rows("SELECT summary FROM events WHERE memory_id=?", (e_u21,))[0]["summary"] == "旧。"

    # P2 #1: local salvage does not assign A's ID/high tier to B when B has blank ID at same timestamp.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM channel_tiers")
    same_ts = datetime.now(timezone.utc) - timedelta(hours=1)
    r_qq_a = _ingest_raw(db, "qq_group", "qq-a", "q21-a", same_ts, "苹果电脑芯片讨论来自频道A，关键字苹果芯片。", channel_name="QQA", url=None)
    r_qq_b = _ingest_raw(db, "qq_group", "qq-b", "q21-b", same_ts, "苹果电脑价格爆料来自频道B，关键字苹果芯片。", channel_name="QQB", url=None)
    db.set_channel_tier("qq_group", "qq-a", "high", "QQA")
    e_qq = db.add_event("苹果芯片QQ讨论", "摘要。", 0.85, [r_qq_a, r_qq_b])
    # Remove item_id from QQA source in events.sources and wipe QQB channel_id in raw_items.
    db.execute(
        "UPDATE events SET sources=? WHERE memory_id=?",
        (json.dumps([
            {"source": "qq_group", "channel_id": "qq-a", "channel_name": "QQA", "timestamp": same_ts.isoformat(timespec="seconds"), "url": None},
            {"source": "qq_group", "channel_id": "qq-b", "channel_name": "QQB", "timestamp": same_ts.isoformat(timespec="seconds"), "url": None, "item_id": r_qq_b["memory_id"]},
        ]), e_qq),
    )
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (r_qq_b["memory_id"],))
    ev_qq_hits = salvage_local_evidence(db, ["苹果芯片"])
    hit_b = [h for h in ev_qq_hits if h.item_id == r_qq_b["memory_id"]]
    assert hit_b and hit_b[0].channel_id != "qq-a" and hit_b[0].channel_tier == "normal"

    # P2 #2: get_event_detail preserves item-bound channel_ids from saved events.sources when live channel_id is blank.
    db.execute("DELETE FROM events")
    db.execute("DELETE FROM raw_items")
    db.execute("DELETE FROM source_profiles")
    r_mp1 = _ingest_raw(db, "wechat_mp", "mp-same-1", "m21-s1", now_m - timedelta(minutes=10), "同名公众号文章1", channel_name="同名公众号")
    r_mp2 = _ingest_raw(db, "wechat_mp", "mp-same-2", "m21-s2", now_m, "同名公众号文章2", channel_name="同名公众号")
    e_same = db.add_event(
        "同名公众号验证", "摘要", 0.86, [r_mp1, r_mp2],
        meta={"consolidation": {"base_score": 0.85, "corroboration_bonus": 0.01, "distinct_channels": 2, "distinct_sources": 1}},
    )
    db.execute(
        "INSERT INTO source_profiles(source,channel_id,channel_name,tags_json,spectrum_json,confidence,updated_at) VALUES (?,?,?,?,?,?,?)",
        ("wechat_mp", "mp-same-1", "同名公众号", json.dumps(["科技"]), json.dumps({"focus": "ai"}), 0.9, now_m.isoformat()),
    )
    db.execute(
        "INSERT INTO source_profiles(source,channel_id,channel_name,tags_json,spectrum_json,confidence,updated_at) VALUES (?,?,?,?,?,?,?)",
        ("wechat_mp", "mp-same-2", "同名公众号", json.dumps(["芯片"]), json.dumps({"focus": "hw"}), 0.9, now_m.isoformat()),
    )
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id IN (?,?)", (r_mp1["memory_id"], r_mp2["memory_id"]))
    det_same = db.get_event_detail(e_same, "owner@example.test")
    assert det_same is not None
    assert {s["channel_id"] for s in det_same["sources"]} == {"mp-same-1", "mp-same-2"}
    assert len(det_same["source_profiles"]) == 2
    assert det_same["score"] == pytest.approx(0.86)

    # P2 #3: GET /api/memory/index blanks description for a blocked-citation topic kept visible via slug-linked eligible event.
    db.execute("DELETE FROM channel_blacklist")
    r_idx_blk = _ingest_raw(db, "tg_group", "idx21-blk", "m21-ib", now_m - timedelta(hours=2), "索引测试被屏蔽引用。", channel_name="Idx21Blk")
    e_idx_blk = db.add_event("索引屏蔽引用", "屏蔽", 0.85, [r_idx_blk])
    r_idx_ok = _ingest_raw(db, "wechat_mp", "idx21-ok", "m21-io", now_m, "索引测试允许关联。", channel_name="Idx21Ok")
    e_idx_ok = db.add_event(
        "索引允许事件", "允许", 0.85, [r_idx_ok],
        meta={"story_link": {"topic_slug": "idx-slug-21", "role": "followup"}},
    )
    t_idx21 = notes.write(
        stable_id("topic", "idx-slug-21"),
        "topics",
        "索引专题21",
        "敏感旧摘要不应在index暴露",
        "## 状态\n进行中\n\n## 时间线\n- 2026-12-03：索引屏蔽引用\n",
        (e_idx_blk,),
        slug="idx-slug-21",
        extra_meta={"event_count": 1, "last_event_at": now_m.isoformat(), "entity_names": [], "pinned": False},
    )
    db.blacklist_channel("tg_group", "idx21-blk", "Idx21Blk")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        idx_notes = client.get("/api/memory/index", headers=auth_headers).json()["notes"]
        t_idx_item = next(n for n in idx_notes if n["memory_id"] == t_idx21.memory_id)
        assert t_idx_item["description"] == ""

    # P2 #4: overdue_sources hides watermark with whitespace channel_id when display name matches blacklist.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_watermarks")
    stale_ts = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
    db.mark_source("tg_group", "\t  ", "TabChan21", hours=6)
    db.execute("UPDATE channel_watermarks SET last_success=? WHERE channel_name='TabChan21'", (stale_ts,))
    db.blacklist_channel("tg_group", "blk-tab-21", "TabChan21")
    assert all(row["channel_name"] != "TabChan21" for row in overdue_sources(db))

    # P2 #5: GET /api/channels/tiers merges @WireDesk high with bare wiredesk activity into 1 high / 0 normal.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM channel_tiers")
    db.execute("DELETE FROM raw_items")
    db.set_channel_tier("tg_group", "@WireDesk", "high", "WireDesk")
    _ingest_raw(db, "tg_group", "wiredesk", "m21-tier", datetime.now(timezone.utc) - timedelta(hours=1), "活跃消息。", channel_name="WireDesk")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        tier_data = client.get("/api/channels/tiers", headers=auth_headers).json()
        assert tier_data["by_source"]["tg_group"]["high"] == 1
        assert tier_data["by_source"]["tg_group"]["normal"] == 0
        assert tier_data["active_channels"][0]["tier"] == "high"

    # P2 #6: blocked_raw_probe_urls_for_conn does not full-scan raw_items under lock; scales cleanly on thousands of rows.
    db.execute("DELETE FROM channel_blacklist")
    db.execute("DELETE FROM raw_items")
    for b_i in range(20):
        db.blacklist_channel("tg_group", f"blk_perf_{b_i}", f"PerfBlk{b_i}")
    with db.transaction(), db.connect() as conn:
        conn.executemany(
            "INSERT INTO raw_items (memory_id, source, channel_id, channel_name, message_id, author, timestamp, content, url, ocr_text, status, received_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (f"perf-{i}", "tg_group", f"chan_{i % 200}", f"Chan{i % 200}", f"pm-{i}", "A",
                 now_m.isoformat(), f"正文 {i}", f"https://t.me/chan_{i % 200}/{i}", "", "active", now_m.isoformat())
                for i in range(5000)
            ],
        )
    with db.connect() as conn:
        t0 = time.perf_counter()
        blk_u, blk_b = blocked_raw_probe_urls_for_conn(conn, ["https://example.com/unrelated-21", "https://t.me/chan_5/99"])
        elapsed = time.perf_counter() - t0
    assert blk_u == set() and blk_b == set()
    assert elapsed < 0.15


def test_round22_surgical_regressions(settings, db):
    from fastapi.testclient import TestClient
    from app.db import canonical_probe_url
    from app.main import create_app

    notes = MarkdownStore(settings.memory, db)
    now_m = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}

    # 1) Empty blacklist + topic whose sole citation merged into an active surviving event keeps its description in /api/memory/index.
    r_m1 = _ingest_raw(db, "wechat_mp", "r22-mp1", "m22-1", now_m - timedelta(hours=1), "合并源文章1", channel_name="R22MP1")
    r_m2 = _ingest_raw(db, "wechat_mp", "r22-mp2", "m22-2", now_m, "合并源文章2", channel_name="R22MP2")
    e_old22 = db.add_event("旧合并引用", "旧摘要", 0.85, [r_m1])
    e_keep22 = db.add_event("新主事件", "新摘要", 0.85, [r_m2])
    t_merged22 = notes.write(
        stable_id("topic", "merged-22"),
        "topics",
        "合并引用专题22",
        "合并后仍应显示的专题描述22",
        "## 现状与定性\n进行中\n\n## 关键时间线\n- 2026-12-03：旧合并引用\n",
        (e_old22,),
        slug="merged-22",
        extra_meta={"event_count": 1, "last_event_at": now_m.isoformat(), "entity_names": [], "pinned": False},
    )
    db.merge_events(e_keep22, [e_old22], title="合并后事件22", summary="摘要", score=0.86)
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        idx22 = client.get("/api/memory/index", headers=auth_headers).json()["notes"]
        t_item22 = next(n for n in idx22 if n["memory_id"] == t_merged22.memory_id)
        assert t_item22["description"] == "合并后仍应显示的专题描述22"

    # 2) canonical_probe_url normalizes WeChat MP tracking query parameters (scene, chksm, etc.).
    assert canonical_probe_url("https://mp.weixin.qq.com/s/abc22?scene=12&chksm=xyz&mpshare=1") == canonical_probe_url("https://mp.weixin.qq.com/s/abc22")























