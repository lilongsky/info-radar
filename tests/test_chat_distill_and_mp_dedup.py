from __future__ import annotations

import json
import re
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from threading import Barrier
from unittest.mock import Mock

import pytest

from app.jobs import digest
from app.memory.dedup import groups, wechat_mp_article_key
from app.memory.retriever import MemoryHit, MemoryRetriever
from app.pipeline.analyze import CHAT_GROUP_SYSTEM, REPORT_SYSTEM, SYSTEM, Analyzer
from app.pipeline.chat_distill import (CHAT_MAP_SYSTEM, CHAT_REDUCE_SYSTEM, MP_SCREEN_SYSTEM, _map_topics,
                                       build_map_batches, map_chat_batches)
from app.pipeline.consolidate import CONSOLIDATE_SYSTEM
from app.pipeline.sanitize import llm_text
from app.schemas import CollectedItem
from app.vector_store import VectorStore


@pytest.fixture
def moment():
    return datetime.now(timezone.utc).replace(microsecond=0)


@pytest.fixture
def online(settings):
    return _configure(settings, MAGPIE_API_KEY="stub-key", MAGPIE_BASE_URL="https://magpie.example.test")


def _configure(settings, **values):
    return replace(settings, values={**settings.values, **values})


def _raw(source, channel, message, timestamp, content, **extra):
    return {"source": source, "channel_id": channel, "channel_name": f"群名-{channel}",
            "message_id": message, "timestamp": timestamp.isoformat(), "content": content, **extra}


def _ingest(db, *rows):
    return db.ingest([(CollectedItem.model_validate(row), row.get("ocr_text", "")) for row in rows])


def _install_magpie(monkeypatch, respond):
    def send(_analyzer, request):
        system, user = request["messages"]
        if system["content"] == REPORT_SYSTEM:
            result = {"highlights": [], "by_source": []}
        else:
            result = respond(system["content"], json.loads(user["content"]), request["reasoning_effort"])
        content = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False)
        return {"finish_reason": "stop", "message": {"content": content}}

    monkeypatch.setattr(digest.Analyzer, "_send", send)
    monkeypatch.setattr(digest, "notify", lambda *_: None)


def _reviewed(db):
    return {row["message_id"]: row["disposition"] for row in db.rows("""
        SELECT r.message_id,ri.disposition FROM reviewed_items ri JOIN raw_items r ON r.memory_id=ri.item_id
        """)}


def _report(db):
    return json.loads(db.rows("SELECT content FROM reports ORDER BY rowid DESC LIMIT 1")[0]["content"])


def _analysis(title, score=0.9):
    return {"title": title, "summary": f"{title}已通过测试。", "score": score,
            "key_points": ["记录可核对的实测依据", "保留独立调查结果"], "entities": ["资料库"]}


def _topic(source, channel, title, score, *refs, summary, key_points=(), entities=()):
    return {"source": source, "channel_id": channel, "channel_name": "模型填的群名", "item_refs": list(refs),
            "title": title, "summary": summary, "score": score, "key_points": key_points, "entities": entities}


def _ref(chat, content):
    return re.search(rf"^\[(I\d+)\] [^\n]*{re.escape(content)}", chat, re.M)[1]


def test_map_batches_follow_current_volume_and_split_in_time_order(settings, moment):
    def row(source, channel, message, size, minutes):
        return _raw(source, channel, message, moment - timedelta(minutes=minutes), "甲" * size, memory_id=message)

    quiet = row("qq_group", "随便取的群", "quiet", 100, 2)
    items = [
        row("qq_group", "极活跃群", "huge-last", 5500, 1),
        quiet, row("wechat_group", "另一个群", "small", 450, 3),
        row("qq_group", "极活跃群", "huge-first", 5500, 3),
        row("wechat_group", "独占群", "large", 8100, 2),
        row("qq_group", "极活跃群", "huge-second", 5500, 2),
    ]

    def members(batches):
        return [[member["memory_id"] for member in batch.refs.values()] for batch in batches]

    batches = build_map_batches(items, settings)
    assert members(batches) == [["huge-first", "huge-second"], ["small", "quiet"], ["large"], ["huge-last"]]
    assert all(len(batch.text) <= 12000 for batch in batches)
    combined = next(batch for batch in batches if len({row["channel_id"] for row in batch.refs.values()}) == 2)
    assert "=== [wechat_group] 群名-另一个群 (channel_id=另一个群) [普通群聊] ===" in combined.text
    assert "=== [qq_group] 群名-随便取的群 (channel_id=随便取的群) [普通群聊] ===" in combined.text
    overridden = build_map_batches(items, _configure(settings, CHAT_MAP_SOLO_MAX_CHARS="10000"))
    assert [ids for ids in members(overridden) if ids[0].startswith("huge-")] == [
        ["huge-first"], ["huge-second"], ["huge-last"],
    ]
    more_active = {**quiet, "content": "乙" * 8100}
    next_batches = build_map_batches([more_active, items[2]], settings)
    assert set(map(tuple, members(next_batches))) == {("quiet",), ("small",)}


def test_map_prioritizes_mixed_batches_with_high_channels_and_keeps_normal_channels(settings, moment):
    items = [
        _raw("qq_group", "old", "old", moment - timedelta(minutes=1), "甲" * 8100, memory_id="old"),
        _raw("wechat_group", "preferred", "preferred", moment, "乙" * 600, memory_id="preferred"),
        _raw("qq_group", "neighbor", "neighbor", moment, "丙" * 100, memory_id="neighbor"),
    ]
    capped = _configure(settings, CHAT_MAP_MAX_BATCHES="1")
    tiers = {("wechat_group", "preferred"): "high"}
    [first] = build_map_batches(items, capped)
    assert [row["memory_id"] for row in first.refs.values()] == ["old"]
    [preferred] = build_map_batches(items, capped, channel_tiers=tiers)
    assert [row["memory_id"] for row in preferred.refs.values()] == ["preferred", "neighbor"]
    assert "(channel_id=preferred) [高价值群聊] ===" in preferred.text
    assert "(channel_id=neighbor) [普通群聊] ===" in preferred.text
    assert len(build_map_batches(items, settings, channel_tiers=tiers)) == 2


def test_chat_map_default_batch_cap_is_40(settings, moment):
    rows = [_raw("qq_group", str(index), str(index), moment + timedelta(seconds=index), "普通内容", memory_id=str(index))
            for index in range(41)]
    batches = build_map_batches(rows, _configure(settings, CHAT_MAP_BIN_MAX_CHANNELS="1"))
    assert [batch.refs["I1"]["memory_id"] for batch in batches] == list(map(str, range(40)))


@pytest.mark.parametrize("failure", ["json", "length", "empty", "missing-topics"])
def test_map_bisects_invalid_answers_and_keeps_successful_items(online, moment, failure):
    evidence = {
        "firmware": ("qq_group", "study", "新版固件修复待机耗电"),
        "bad": ("qq_group", "study", "这条素材始终解析失败"),
        "graphics": ("qq_group", "study", "新版显卡驱动修复掉帧"),
        "backup": ("wechat_group", "backup", "增量备份通过恢复演练"),
    }
    rows = [_raw(source, channel, name, moment + timedelta(seconds=index), body, memory_id=name)
            for index, (name, (source, channel, body)) in enumerate(evidence.items())]
    tiers = {("wechat_group", "backup"): "high"}
    [batch] = build_map_batches(rows, online, channel_tiers=tiers)
    calls = []

    def send(request):
        text = json.loads(request["messages"][1]["content"])["chat"]
        calls.append(text)
        assert re.findall(r"^\[(I\d+)\]", text, re.M) == [f"I{i}" for i in range(1, text.count("\n[I") + 1)]
        if evidence["bad"][2] in text:
            reason, content = {
                "json": ("stop", '{"topics":['),
                "length": ("length", '{"topics":[]}'),
                "empty": ("stop", " "),
                "missing-topics": ("stop", '{}'),
            }[failure]
            return {"finish_reason": reason, "message": {"content": content}}
        topics = []
        for source, channel, body in evidence.values():
            if body in text:
                assert f"=== [{source}]" in text
                assert f"(channel_id={channel}) [{('高价值群聊' if channel == 'backup' else '普通群聊')}] ===" in text
                topics.append(_topic(source, channel, body, 0.85, _ref(text, body), summary=body + "。"))
        return {"finish_reason": "stop", "message": {"content": json.dumps({"topics": topics})}}

    mapped = map_chat_batches(Analyzer(online, Mock(), send), [batch], "")

    assert len(calls) == 5
    assert mapped.reviewed_ids == {"firmware", "graphics", "backup"}
    assert mapped.failed_ids == {"bad"}
    assert mapped.scanned_channels == {("qq_group", "study"), ("wechat_group", "backup")}
    assert [topic.item_ids for topic in mapped.topics] == [("firmware",), ("graphics",), ("backup",)]


def test_map_bisection_stops_after_four_levels(online, moment):
    rows = [_raw("wechat_group", "chat", str(index), moment, "待扫描内容", memory_id=str(index)) for index in range(32)]
    send = Mock(return_value={"finish_reason": "stop", "message": {"content": '{"topics":['}})
    mapped = map_chat_batches(Analyzer(online, Mock(), send), build_map_batches(rows, online), "")

    assert send.call_count == 31
    assert not mapped.reviewed_ids and not mapped.topics
    assert mapped.failed_ids == {row["memory_id"] for row in rows}


@pytest.mark.parametrize(("field", "value", "kept"), [
    ("key_points", ["Rust compiler builds the project", "Venus orbital station is operational"], True),
    ("entities", ["Rust", "Venus"], True),
    ("title", "Venus orbital station", False),
], ids=["point", "entity", "title"])
def test_map_grounding_strips_unsupported_details_and_rejects_unsupported_claims(settings, moment, field, value, kept):
    row = _raw("qq_group", "compiler", "message", moment, "Rust compiler builds the project.", memory_id="item")
    [batch] = build_map_batches([row], settings)
    topic = _topic("qq_group", "compiler", "Build pipeline", 0.9, next(iter(batch.refs)),
                   summary="Rust compiler runs the build pipeline. A Venus orbital station is operational.",
                   key_points=["Rust compiler builds the project"], entities=["Rust"])

    topics = _map_topics(batch, {"topics": [{**topic, field: value}]})
    if kept:
        [result] = topics
        assert result.analysis.title == "Build pipeline"
        assert result.analysis.summary == "Rust compiler runs the build pipeline."
        assert result.analysis.key_points == ("Rust compiler builds the project",)
        assert result.analysis.entities == ("Rust",)
    else:
        assert topics == []


@pytest.mark.parametrize(("tail", "kept"), [
    ("目前尚无官方定论。", True),
    ("群内评价两极分化。大家担心后续算力吃紧变笨。", True),
    ("门票仅需200刀。", False),
    ("群内评价两极分化。" * 20 + "预计于11月12日发布。", False),
    ("详情请查阅字幕。", False),
    ("详情请查看 BV1aa411A7Bz。", False),
], ids=["paraphrase", "two-unmatched", "price", "date-beyond-summary-limit", "video-feature", "video-id"])
def test_map_trims_summary_tail_only_for_missing_overlap(settings, moment, tail, kept):
    summary = "新版固件修复了待机耗电。"
    row = _raw("wechat_group", "firmware", "release", moment, summary, memory_id="release")
    [batch] = build_map_batches([row], settings)
    topic = _topic("wechat_group", "firmware", "新版固件修复待机耗电", 0.8, next(iter(batch.refs)),
                   summary=summary + tail)

    topics = _map_topics(batch, {"topics": [topic]})

    if kept:
        [result] = topics
        assert result.item_ids == ("release",)
        assert result.analysis.summary == summary
    else:
        assert topics == []


@pytest.mark.parametrize("failure", ["timeout", "malformed"])
def test_message_review_and_failed_batches_retry_by_id(online, db, moment, monkeypatch, failure):
    setting = _configure(online, CHAT_MAP_BIN_MAX_CHANNELS="1", LLM_ANALYZE_CONCURRENCY="2")
    start = moment - timedelta(hours=30)
    _ingest(db, *[_raw("qq_group", "same-group", f"water-{i}", start + timedelta(seconds=i), "闲聊注水")
                  for i in range(200)],
            _raw("wechat_group", "flaky", "retry", start, "需重新扫描"),
            _raw("qq_group", "past", "too-old", moment - timedelta(hours=37), "过期内容"),
            _raw("qq_group", "later", "future", moment + timedelta(hours=24), "未来内容"),
            _raw("qq_group", "ignore", "blocked", start, "屏蔽内容"),
            _raw("qq_group", "archived", "archived", start, "已归档内容"))
    db.blacklist_channel("qq_group", "ignore")
    db.execute("UPDATE raw_items SET status='archived' WHERE message_id='archived'")
    phase = 1
    parallel = Barrier(2)
    seen = []

    def respond(system, payload, thinking):
        if system == CHAT_MAP_SYSTEM:
            text = payload["chat"]
            assert thinking == "low"
            seen.append(text)
            assert not any(word in text for word in ("过期内容", "未来内容", "屏蔽内容", "已归档内容"))
            if phase == 1:
                parallel.wait(timeout=5)
                if "需重新扫描" in text:
                    if failure == "timeout":
                        raise TimeoutError("stub timeout")
                    return "{\"topics\":["
                assert len(re.findall(r"^\[I\d+\]", text, re.M)) == 200
                return {"topics": []}
            assert "闲聊注水" not in text
            if "需重新扫描" in text:
                return {"topics": []}
            return {"topics": [_topic("qq_group", "same-group", "固件实测数据", 0.7, _ref(text, "新增干货"),
                                      summary="固件已通过待机功耗测试。")]}
        assert system == CHAT_REDUCE_SYSTEM
        return {"events": [{**_analysis("固件实测数据"), "topic_ids": ["T1"]}], "dropped_topic_ids": []}

    _install_magpie(monkeypatch, respond)
    assert digest._digest(setting, db, moment, "am")["events"] == 0
    assert _reviewed(db) == {f"water-{i}": "filtered" for i in range(200)}
    assert len(seen) == 2

    phase = 2
    next_moment = moment + timedelta(hours=8)
    _ingest(db, _raw("qq_group", "same-group", "new", next_moment - timedelta(minutes=1),
                     "新增干货：固件实测数据。固件已通过待机功耗测试。"))
    assert digest._digest(setting, db, next_moment, "am")["events"] == 1
    assert _reviewed(db) == {**{f"water-{i}": "filtered" for i in range(200)}, "retry": "filtered", "new": "event"}
    assert len(seen) == 4
    assert db.rows("SELECT title FROM events") == [{"title": "固件实测数据"}]


@pytest.mark.parametrize("max_retries", [None, 1], ids=["default-three", "override"])
def test_legacy_chat_retry_queue_records_rounds_and_retires_failed_or_expired_items(
    online, db, moment, monkeypatch, caplog, max_retries,
):
    poisoned, expired, good = _ingest(db,
        _raw("qq_group", "test", "poisoned", moment - timedelta(hours=41), "一直返回无效格式"),
        _raw("qq_group", "test", "expired", moment - timedelta(hours=73), "已超出重试窗口"),
        _raw("qq_group", "test", "good", moment, "增量备份通过恢复测试"),
    )
    db.execute("INSERT INTO job_state VALUES (?,?)", (digest.CHAT_RETRY_STATE, json.dumps([poisoned, expired])))
    setting = online if max_retries is None else _configure(online, CHAT_MAP_MAX_RETRIES=str(max_retries))
    limit = 3 if max_retries is None else max_retries
    maps = []

    def respond(system, payload, _thinking):
        if system == CHAT_REDUCE_SYSTEM:
            return {"events": []}
        assert system == CHAT_MAP_SYSTEM
        chat = payload["chat"]
        maps.append(chat)
        assert "已超出重试窗口" not in chat
        if "一直返回无效格式" in chat:
            return '{"topics":['
        title = "增量备份通过恢复测试"
        return {"topics": [_topic("qq_group", "test", title, 0.8, _ref(chat, title), summary=title + "。") ]}

    _install_magpie(monkeypatch, respond)
    for round_no in range(1, limit + 1):
        digest._digest(setting, db, moment + timedelta(hours=round_no - 1), "am")
        state = {row["name"]: json.loads(row["value"]) for row in db.rows("SELECT * FROM job_state")}
        assert state[digest.CHAT_RETRY_STATE] == [poisoned]
        assert state[digest.CHAT_RETRY_COUNTS] == {poisoned: round_no}
        assert _reviewed(db) == {"expired": "filtered", "good": "event"}
    digest._digest(setting, db, moment + timedelta(hours=limit), "am")
    assert _reviewed(db) == {"expired": "filtered", "good": "event", "poisoned": "filtered"}
    assert db.rows("SELECT item_id FROM event_items") == [{"item_id": good}]
    state = {row["name"]: json.loads(row["value"]) for row in db.rows("SELECT * FROM job_state")}
    assert state[digest.CHAT_RETRY_STATE] == [] and state[digest.CHAT_RETRY_COUNTS] == {}
    assert f"retry expired for item {expired}" in caplog.text
    assert f"retry limit reached for item {poisoned}" in caplog.text

    digest._digest(setting, db, moment + timedelta(hours=limit + 1), "am")
    assert len(maps) == limit + 3  # The first round bisects one malformed batch.


def test_map_batch_cap_defers_a_channel_until_the_next_edition(online, db, moment, monkeypatch):
    config = _configure(online, CHAT_MAP_MAX_BATCHES="1", CHAT_MAP_BIN_MAX_CHANNELS="1")
    _ingest(db, _raw("qq_group", "first", "old", moment - timedelta(hours=34), "最早待处理"),
            _raw("qq_group", "second", "deferred", moment - timedelta(hours=33), "留到下次"))
    maps = []

    def respond(system, payload, _thinking):
        assert system == CHAT_MAP_SYSTEM
        maps.append(payload["chat"])
        return {"topics": []}

    _install_magpie(monkeypatch, respond)
    digest._digest(config, db, moment, "am")
    assert _reviewed(db) == {"old": "filtered"}
    assert db.rows("SELECT value FROM job_state WHERE name=?", (digest.CHAT_RETRY_COUNTS,)) == [{"value": "{}"}]
    assert len(maps) == 1 and "最早待处理" in maps[0]
    digest._digest(config, db, moment + timedelta(hours=8), "am")
    assert _reviewed(db) == {"old": "filtered", "deferred": "filtered"}
    assert len(maps) == 2 and "留到下次" in maps[1]


def test_telegram_distillation_covers_163_sources_and_stays_within_36_hours(online, db, moment, monkeypatch):
    config = _configure(online, CHAT_MAP_MAX_BATCHES="1", CHAT_MAP_BIN_MAX_CHANNELS="1")
    count = 2025
    rows = [_raw("tg_group", f"tg-{index % 163}", f"tg-post-{index}", moment - timedelta(minutes=index % 90 + 1),
                 f"Telegram 内容编号-{index}", extra={"tg_kind": "group" if index % 2 else "channel"})
            for index in range(count)]
    old = moment - timedelta(hours=37)
    old_tg, old_qq, already_reviewed, *_ = _ingest(
        db, _raw("tg_group", "past", "tg-old", old, "过期 Telegram"),
        _raw("qq_group", "past", "qq-old", old, "群聊积压重试"),
        _raw("tg_group", "seen", "tg-reviewed", moment, "已审核 Telegram"),
        _raw("tg_group", "later", "tg-future", moment + timedelta(minutes=1), "未来 Telegram"),
        _raw("tg_group", "ignored", "tg-blocked", moment, "已屏蔽 Telegram"),
    )
    _ingest(db, *rows)
    db.mark_reviewed([already_reviewed], "filtered")
    db.blacklist_channel("tg_group", "ignored")
    db.execute("INSERT INTO job_state VALUES (?,?)", (digest.CHAT_RETRY_STATE, json.dumps([old_tg, old_qq])))
    maps = []

    def respond(system, payload, _thinking):
        assert system == CHAT_MAP_SYSTEM
        maps.append(payload["chat"])
        return {"topics": []}

    _install_magpie(monkeypatch, respond)
    assert digest._digest(config, db, moment, "am")["events"] == 0
    assert len(maps) == 164
    chat = "\n".join(maps)
    assert set(re.findall(r"channel_id=(tg-\d+)", chat)) == {f"tg-{index}" for index in range(163)}
    assert sorted(map(int, re.findall(r"内容编号-(\d+)", chat))) == list(range(count))
    assert "[TG 广播频道]" in chat and "[TG 群聊讨论]" in chat
    assert "群聊积压重试" in chat
    assert not any(value in chat for value in ("过期 Telegram", "已审核 Telegram", "未来 Telegram", "已屏蔽 Telegram"))
    assert _reviewed(db) == {
        "qq-old": "filtered", "tg-reviewed": "filtered", **{f"tg-post-{index}": "filtered" for index in range(count)},
    }
    assert _report(db)["overview"]["chat_digest_note"] == "已扫描 1 个群聊及 163 个 Telegram 来源、提炼 0 项高价值话题"


def test_telegram_map_retries_failed_rows_past_normal_window_and_preserves_disabled_state(online, db, moment, monkeypatch):
    config = _configure(online, CHAT_DISTILL_ENABLED="false", TG_MAP_MAX_BATCHES="1", CHAT_MAP_BIN_MAX_CHANNELS="1")
    failed, still_recent, parked = _ingest(
        db, _raw("tg_group", "older", "tg-expiring", moment - timedelta(hours=35), "将过期的 Telegram"),
        _raw("tg_group", "newer", "tg-recent", moment - timedelta(hours=33), "仍在窗口内的 Telegram"),
        _raw("qq_group", "past", "qq-parked", moment - timedelta(hours=40), "保留群聊重试状态"),
    )
    db.execute("INSERT INTO job_state VALUES (?,?)", (digest.CHAT_RETRY_STATE, json.dumps([parked])))
    maps = []

    def respond(system, payload, _thinking):
        assert system == CHAT_MAP_SYSTEM
        maps.append(payload["chat"])
        if len(maps) == 1:
            raise TimeoutError("stub timeout")
        return {"topics": []}

    _install_magpie(monkeypatch, respond)
    digest._digest(config, db, moment, "am")
    assert _reviewed(db) == {}
    query = "SELECT value FROM job_state WHERE name=?"
    assert set(json.loads(db.rows(query, (digest.CHAT_RETRY_STATE,))[0]["value"])) == {failed, still_recent, parked}
    digest._digest(config, db, moment + timedelta(hours=2), "am")
    assert _reviewed(db) == {"tg-expiring": "filtered"}
    assert "将过期的 Telegram" in maps[0] and "将过期的 Telegram" in maps[1]
    digest._digest(config, db, moment + timedelta(hours=2, minutes=30), "am")
    assert _reviewed(db) == {"tg-expiring": "filtered", "tg-recent": "filtered"}
    assert len(maps) == 3 and "仍在窗口内的 Telegram" in maps[2]
    assert json.loads(db.rows(query, (digest.CHAT_RETRY_STATE,))[0]["value"]) == [parked]


@pytest.mark.parametrize("fallback", ["disabled", "no_key", "reanalyze"])
def test_telegram_retains_sampled_path_without_full_distillation(settings, online, db, moment, monkeypatch, fallback):
    config = settings if fallback == "no_key" else online
    if fallback == "disabled":
        config = _configure(config, TG_DISTILL_ENABLED="false")
    _ingest(db, *[_raw("tg_group", f"tg-{index}", str(index), moment - timedelta(seconds=index),
                       f"Telegram 独立报道 {index}") for index in range(20)])
    seen = []

    def respond(system, payload, _thinking):
        if system == CONSOLIDATE_SYSTEM:
            return {"groups": []}
        assert system == SYSTEM
        seen.append(payload["items"])
        return _analysis("Telegram 报道")

    _install_magpie(monkeypatch, respond)
    assert digest._digest(config, db, moment, "am", reanalyze_recent=fallback == "reanalyze")["events"] == 5
    assert len(seen) == (0 if fallback == "no_key" else 15)
    assert _reviewed(db) == {}
    assert db.rows("SELECT count(*) AS total FROM event_items") == [{"total": 15}]


def test_oversized_message_needs_all_fragments_to_complete_review(online, db, moment, monkeypatch):
    lead = "长条目调查结果：调查记录已完成复核。\n"
    content = lead + "甲" * (60000 - len(lead)) + "乙" * 60000
    _ingest(db, _raw("qq_group", "large-item", "message", moment, content))
    [row] = db.rows("SELECT * FROM raw_items")
    batches = build_map_batches([row], online)
    assert len(batches) == 2 and all(len(batch.text) <= 90000 for batch in batches)
    assert "".join(batch.text.split("\n[I1] ", 1)[1] for batch in batches) == llm_text(row)
    fail_last = True

    def respond(system, payload, _thinking):
        if system == CHAT_MAP_SYSTEM:
            if "甲" not in payload["chat"]:
                if fail_last:
                    raise TimeoutError("stub timeout")
                return {"topics": []}
            return {"topics": [_topic("qq_group", "large-item", "长条目调查结果", 0.8, "I1",
                                      summary="调查记录已完成复核。")]}
        assert system == CHAT_REDUCE_SYSTEM
        return {"events": [{**_analysis("长条目调查结果"), "topic_ids": ["T1"]}]}

    _install_magpie(monkeypatch, respond)
    assert digest._digest(online, db, moment, "am")["events"] == 0
    assert _reviewed(db) == {} and db.rows("SELECT * FROM event_items") == []
    fail_last = False
    assert digest._digest(online, db, moment, "am")["events"] == 1
    assert _reviewed(db) == {"message": "event"}


def test_reduce_merges_cross_group_evidence_and_reads_only_high_score_images(online, db, moment, monkeypatch):
    seen = []
    timestamp = moment - timedelta(minutes=1)
    media = [{"media_id": "image-stub", "role": "inline"}]
    qq, wx, _ = _ingest(db,
                        _raw("qq_group", "qq-model", "qq", timestamp,
                             "QQ 模型实测 13812345678\n开源模型通过测试，记录了性能表现。", media=media,
                             ocr_text="本地 OCR 提取的吞吐数字"),
                        _raw("wechat_group", "wx-model", "wx", timestamp,
                             "微信模型复测：复核了开源模型的性能表现，结果与 QQ 群一致。"),
                        _raw("wechat_group", "wx-water", "low", timestamp,
                             "闲聊配图：群友分享了一张低价值图片。", media=media))
    (online.data / "constitution.md").write_text("关注推理框架的可复现实测", encoding="utf-8")

    def retrieve(_self, query):
        assert "模型实测" in query.text and query.preferences_only
        return [MemoryHit("memory", "推理框架偏好", "重视可复现实测", ("markdown_index",), "preferences")]

    def backfill(_config, _db, rows):
        assert seen == ["map"]
        assert [row["memory_id"] for row in rows] == [qq]
        rows[0]["extra_json"] = json.dumps({"image_notes": [{"vision_text": "图表标注吞吐增加三成"}]})
        seen.append("vision")
        return 1

    def respond(system, payload, thinking):
        assert payload["constitution"] == "关注推理框架的可复现实测"
        if system == CHAT_MAP_SYSTEM:
            seen.append("map")
            text = payload["chat"]
            assert "本地 OCR 提取的吞吐数字" in text and "[手机号]" in text and "13812345678" not in text
            qq_ref, wx_ref, low_ref = (_ref(text, snippet) for snippet in ("QQ 模型实测", "微信模型复测", "闲聊配图"))
            return {"topics": [
                _topic("qq_group", "qq-model", "QQ 模型实测", 0.5, qq_ref, wx_ref, "I999",
                       summary="开源模型通过测试，实测记录了性能表现。",
                       key_points=("开源模型通过测试", "记录了性能表现"), entities=("开源模型",)),
                _topic("wechat_group", "wx-model", "微信模型复测", 0.8, wx_ref,
                       summary="复核了开源模型的性能表现，结果与 QQ 群一致。",
                       key_points=("结果与 QQ 群一致",), entities=("开源模型",)),
                _topic("wechat_group", "wx-water", "低价值图片", 0.49, low_ref,
                       summary="群友分享了一张低价值图片。"),
                _topic("wechat_group", "不存在的群", "群友分享闲聊配图", 0.99, qq_ref, low_ref,
                       summary="群友分享了一张低价值图片。"),
            ]}
        assert system == CHAT_REDUCE_SYSTEM and thinking == "high"
        assert seen == ["map", "vision"]
        assert "重视可复现实测" in payload["preferences"] and payload["scanned_channels"] == 3
        topics = {topic["title"]: topic for topic in payload["topics"]}
        assert set(topics) == {"QQ 模型实测", "微信模型复测", "低价值图片"}
        assert "图表标注吞吐增加三成" in topics["QQ 模型实测"]["summary"]
        assert "图表标注" not in topics["低价值图片"]["summary"]
        seen.append("reduce")
        return {"events": [{**_analysis("两群复核开源模型表现"),
                            "topic_ids": [topics["QQ 模型实测"]["id"], topics["微信模型复测"]["id"], "T999"]}],
                "dropped_topic_ids": [topics["低价值图片"]["id"]]}

    monkeypatch.setattr(MemoryRetriever, "retrieve", retrieve)
    monkeypatch.setattr(digest, "backfill_pending_vision", backfill)
    _install_magpie(monkeypatch, respond)
    assert digest._digest(online, db, moment, "am")["events"] == 1
    assert seen == ["map", "vision", "reduce"]
    assert {row["item_id"] for row in db.rows("SELECT item_id FROM event_items")} == {qq, wx}
    assert _reviewed(db) == {"qq": "event", "wx": "event", "low": "filtered"}
    report = _report(db)
    assert report["overview"]["chat_digest_note"] == "已扫描 3 个群聊、提炼 1 项高价值话题"
    assert report["events"][0]["title"] == "两群复核开源模型表现"
    assert "已扫描 3 个群聊" in next((online.data / "reports").glob("*.md")).read_text(encoding="utf-8")


def test_reduce_failure_preserves_independent_topics_with_identical_items(online, db, moment, monkeypatch):
    [shared, _] = _ingest(db, _raw("qq_group", "double", "two-topics", moment,
                                 "性能和兼容性两项测试。性能数据记录了吞吐变化。兼容性数据列出通过测试的设备。"),
                          _raw("qq_group", "double", "low", moment, "低分内容：低分话题只是简短闲聊。"))

    def respond(system, payload, _thinking):
        if system == CHAT_MAP_SYSTEM:
            shared_ref = _ref(payload["chat"], "性能和兼容性")
            return {"topics": [_topic("qq_group", "double", "性能数据", 0.7, shared_ref,
                                      summary="性能数据记录了吞吐变化。"),
                               _topic("qq_group", "double", "兼容性数据", 0.45, shared_ref,
                                      summary="兼容性数据列出通过测试的设备。"),
                               _topic("qq_group", "double", "低分话题", 0.44, _ref(payload["chat"], "低分内容"),
                                      summary="低分话题只是简短闲聊。")]}
        assert system == CHAT_REDUCE_SYSTEM
        return "{\"events\":["

    _install_magpie(monkeypatch, respond)
    mark_reviewed = db.mark_reviewed

    def interrupted_review(item_ids, disposition):
        item_ids = tuple(item_ids)
        if disposition == "filtered" and item_ids:
            raise RuntimeError("interrupted persistence")
        return mark_reviewed(item_ids, disposition)

    with monkeypatch.context() as failure:
        failure.setattr(db, "mark_reviewed", interrupted_review)
        with pytest.raises(RuntimeError, match="interrupted persistence"):
            digest._digest(online, db, moment, "am")
    assert db.rows("SELECT * FROM events") == [] and _reviewed(db) == {}
    assert digest._digest(online, db, moment, "am")["events"] == 2
    assert {row["title"] for row in db.rows("SELECT title FROM events")} == {"性能数据", "兼容性数据"}
    assert db.rows("SELECT item_id FROM event_items") == [{"item_id": shared}, {"item_id": shared}]
    assert _reviewed(db) == {"two-topics": "event", "low": "filtered"}


def _mp(channel, message, timestamp, title, *, length=20, query="scene=1", url=None):
    return _raw("wechat_mp", channel, message, timestamp, title + "\n" + "正文中的实测观察，" * length,
                url=url or f"https://mp.weixin.qq.com/s?__biz=abc%3D&mid=123&{query}")


@pytest.mark.parametrize(("url", "key"), [
    ("https://mp.weixin.qq.com/s?mid=123&__biz=abc%3D&scene=12&sn=a&chksm=b", "mp:abc=:123:1"),
    ("https://MP.WEIXIN.QQ.COM/s?__biz=abc%3D&mid=123&idx=2", "mp:abc=:123:2"),
    ("http://mp.weixin.qq.com/s/ShortCode?mpshare=1#rd", "mp_short:ShortCode"),
    ("https://example.test/article/?utm_source=foo&edition=1#part", "https://example.test/article?edition=1"),
    ("https://[invalid", ""), ("ftp://example.test/test", ""), ("https:///missing-host", ""), (None, ""),
])
def test_wechat_mp_article_key(url, key):
    assert wechat_mp_article_key(url) == key


def test_mp_dual_channel_merge_prioritizes_full_text_in_the_same_window(online, db, moment, monkeypatch):
    summary, full = _ingest(db,
                            _mp("biz_message", "summary", moment, "本机短摘要的不同标题", query="idx=1&sn=b"),
                            _mp("we-mp-rss", "rss", moment - timedelta(minutes=1), "RSS 的完整文章标题", length=160))

    def respond(system, payload, _thinking):
        assert system == SYSTEM
        assert payload["items"].index("RSS 的完整文章标题") < payload["items"].index("本机短摘要的不同标题")
        return _analysis("同一篇文章")

    _install_magpie(monkeypatch, respond)
    assert digest._digest(online, db, moment, "am")["events"] == 1
    [event] = db.rows("SELECT sources FROM events")
    assert [entry["item_id"] for entry in json.loads(event["sources"])] == [full, summary]
    assert _reviewed(db) == {"summary": "event", "rss": "event"}


@pytest.mark.parametrize("summarize_first", [False, True])
def test_mp_existing_event_links_or_upgrades_in_place(online, db, moment, monkeypatch, summarize_first):
    full = _mp("we-mp-rss", "rss", moment - timedelta(minutes=1), "RSS 深度实测正文", length=160)
    summary = _mp("biz_message", "summary", moment, "本机原始文章标题", query="idx=1&chksm=x")
    first, second = (summary, full) if summarize_first else (full, summary)
    known = _ingest(db, first)[0]
    calls = []

    def respond(system, payload, _thinking):
        assert system == SYSTEM
        calls.append(payload["items"])
        if "RSS 深度实测正文" in payload["items"]:
            return {**_analysis("RSS 深度实测"), "summary": "RSS 正文记录了实测观察。"}
        return {**_analysis("本机原始文章"), "summary": "文章记录了实测观察。"}

    _install_magpie(monkeypatch, respond)
    assert digest._digest(online, db, moment, "am")["events"] == 1
    [first_event] = db.rows("SELECT memory_id,created_at,title,summary FROM events")
    event_id = first_event["memory_id"]
    older = (moment - timedelta(days=2)).isoformat(timespec="seconds")
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (older, event_id))
    db.execute("INSERT INTO feedbacks(memory_id,event_id,actor,vote,note,created_at) VALUES (?,?,?,?,?,?)",
               ("keep-feedback", event_id, "reader", 1, "继续跟踪", older))

    new = _ingest(db, {**second, "timestamp": (moment + timedelta(minutes=2)).isoformat()})[0]
    result = digest._digest(online, db, moment + timedelta(minutes=5), "am")
    [event] = db.rows("SELECT * FROM events")
    assert (event["memory_id"], event["created_at"]) == (event_id, older)
    assert db.rows("SELECT event_id,note FROM feedbacks") == [{"event_id": event_id, "note": "继续跟踪"}]
    assert {row["item_id"] for row in db.rows("SELECT item_id FROM event_items")} == {known, new}
    assert json.loads(event["sources"])[0]["channel_id"] == "we-mp-rss"
    if summarize_first:
        assert len(calls) == 2 and calls[-1].index("RSS 深度实测正文") < calls[-1].index("本机原始文章标题")
        assert event["title"] == "RSS 深度实测" and event["summary"] != first_event["summary"]
        assert result["events"] == 1 and _report(db)["events"][0]["memory_id"] == event_id
        assert _reviewed(db) == {"summary": "event", "rss": "upgraded"}
    else:
        assert len(calls) == 1 and event["summary"] == first_event["summary"]
        assert _reviewed(db) == {"rss": "event", "summary": "deduped"}


def test_mp_title_fallback_matches_aliases_but_keeps_distinct_article_indexes(online, db, moment, monkeypatch):
    title = "同一公众号实测技术报道标题"
    calls = []

    def respond(system, payload, _thinking):
        assert system == SYSTEM
        calls.append(payload["items"])
        return _analysis(title)

    _install_magpie(monkeypatch, respond)
    _ingest(db, _mp("we-mp-rss", "index-one", moment, title, query="idx=1"))
    assert digest._digest(online, db, moment, "am")["events"] == 1

    second = moment + timedelta(minutes=2)
    _ingest(db, _mp("biz_message", "short-alias", second, title, url="https://mp.weixin.qq.com/s/ArticleAlias"))
    assert digest._digest(online, db, second, "am")["events"] == 1
    assert len(calls) == 1 and _reviewed(db)["short-alias"] == "deduped"

    third = second + timedelta(minutes=2)
    _ingest(db, _mp("we-mp-rss", "index-two", third, title, query="idx=2"),
            _mp("biz_message", "index-three", third, title, query="idx=3"))
    assert digest._digest(online, db, third, "am")["events"] == 3
    assert len(calls) == 3
    assert _reviewed(db) == {"index-one": "event", "short-alias": "deduped", "index-two": "event", "index-three": "event"}


def test_mp_history_short_alias_cannot_attach_a_conflicting_article_index(db, moment):
    short = "https://mp.weixin.qq.com/s/SharedAlias"
    first_title = "公众号的第一篇网络实测报道"
    second_title = "公众号的第二篇网络实测报道"
    old_ids = _ingest(db, _mp("we-mp-rss", "index-one", moment, first_title, query="idx=1"),
                      _mp("biz_message", "alias-one", moment, first_title, url=short))
    historical = db.rows("SELECT * FROM raw_items")
    previous = db.add_event(first_title, first_title, 0.8, historical)
    new_ids = _ingest(db, _mp("we-mp-rss", "index-two", moment, second_title, query="idx=2"),
                      _mp("biz_message", "alias-two", moment, second_title, url=short))
    pending = db.rows("SELECT * FROM raw_items WHERE memory_id IN (?,?)", new_ids)

    [new_group], upgrades = digest._prepare_wechat_mp(db, pending, (moment - timedelta(days=14)).isoformat())

    assert {row["memory_id"] for row in new_group} == set(new_ids)
    assert upgrades == [] and _reviewed(db) == {}
    assert {row["memory_id"] for row in db.event_items([previous])[previous]} == set(old_ids)


@pytest.mark.parametrize("short_first", [True, False])
def test_pending_mp_groups_keep_conflicting_indexes_separate_despite_a_shared_alias(moment, short_first):
    short = "https://mp.weixin.qq.com/s/SharedAlias"
    first_title = "公众号的第一篇网络实测报道"
    second_title = "公众号的第二篇网络实测报道"
    aliases = [_mp("biz_message", message, moment, title, url=short)
               for message, title in [("alias-one", first_title), ("alias-two", second_title)]]
    resolved = [_mp("we-mp-rss", message, moment, title, query=query)
                for message, title, query in [("index-one", first_title, "idx=1"), ("index-two", second_title, "idx=2")]]
    rows = aliases + resolved if short_first else resolved + aliases

    grouped = groups([{**row, "memory_id": row["message_id"]} for row in rows])

    assert {frozenset(row["memory_id"] for row in group) for group in grouped} == {
        frozenset(("alias-one", "index-one")), frozenset(("alias-two", "index-two")),
    }


def _mp_articles(db, moment, count):
    _ingest(db, *[_mp("we-mp-rss", str(index), moment - timedelta(seconds=index), f"公众号技术报告编号 {index}",
                      length=40, url=f"https://mp.weixin.qq.com/s/code{index}") for index in range(count)])


def test_mp_screen_sends_every_title_in_bounded_batches_then_marks_rejections(online, db, moment, monkeypatch):
    count = 155
    _mp_articles(db, moment, count)
    config = _configure(online, CHAT_MP_SCREEN_LIMIT="3")
    screened = []
    analyzed = []

    def respond(system, payload, thinking):
        if system == MP_SCREEN_SYSTEM:
            assert thinking == "low" and payload["limit"] == 3
            batch = [line.split(" | ") for line in payload["articles"]]
            assert all(len(fields) == 4 and len(fields[3]) == 200 for fields in batch)
            screened.append([int(fields[2].rsplit(" ", 1)[1]) for fields in batch])
            scores = (0.92, 0.82) if len(screened) == 2 else (0.72, 0.62)
            return {"selected": [{"id": fields[0], "score": score} for fields, score in zip(batch, scores)]}
        assert system == SYSTEM and len(screened) == 2
        index = int(re.search(r"公众号技术报告编号 (\d+)", payload["items"])[1])
        analyzed.append(index)
        return _analysis(f"精读 {index}")

    _install_magpie(monkeypatch, respond)
    assert digest._digest(config, db, moment, "am")["events"] == 3
    assert [len(batch) for batch in screened] == [150, 5]
    assert sorted(screened[0] + screened[1]) == list(range(count))
    assert set(analyzed) == {0, 150, 151}
    assert _reviewed(db) == {str(index): "event" if index in analyzed else "filtered" for index in range(count)}


def test_mp_screen_failure_only_analyzes_latest_and_keeps_remainder_pending(online, db, moment, monkeypatch):
    _mp_articles(db, moment, 17)
    screen_calls = 0

    def respond(system, payload, _thinking):
        nonlocal screen_calls
        if system == MP_SCREEN_SYSTEM:
            screen_calls += 1
            assert len(payload["articles"]) == 17
            raise TimeoutError("stub timeout")
        assert system == SYSTEM
        return _analysis("精读报告")

    _install_magpie(monkeypatch, respond)
    digest._digest(online, db, moment, "am")
    assert _reviewed(db) == {str(index): "event" for index in range(15)}
    digest._digest(online, db, moment + timedelta(minutes=5), "am")
    assert screen_calls == 1
    assert _reviewed(db) == {str(index): "event" for index in range(17)}


@pytest.mark.parametrize("use_magpie", [False, True])
def test_chat_sample_fallback_without_magpie_or_with_distill_disabled(settings, online, db, moment, monkeypatch,
                                                                        use_magpie):
    config = _configure(online, CHAT_DISTILL_ENABLED="false") if use_magpie else settings
    _ingest(db, *[_raw("qq_group", "fallback", f"message-{index}", moment - timedelta(seconds=index),
                       f"独立测试标题编号 {index}\n本地运行结果") for index in range(20)])
    seen = []

    def respond(system, payload, _thinking):
        assert use_magpie and system == CHAT_GROUP_SYSTEM
        seen.append(payload["items"])
        return _analysis("分析报告")

    _install_magpie(monkeypatch, respond)
    assert digest._digest(config, db, moment, "am")["events"] == 15
    assert len(seen) == (15 if use_magpie else 0)
    assert _reviewed(db) == {}
    assert db.rows("SELECT count(*) AS total FROM event_items") == [{"total": 15}]


def test_report_caps_telegram_at_8_broadcast_at_5_qq_and_wechat_at_18_mp_at_15_and_total_at_60(settings, db, moment):
    sources = ("qq_group", "wechat_group", "wechat_mp", "tg_group", "coolapk")
    _ingest(db, *[_raw(source, source, str(index), moment, f"独立报道 {source} {index}")
                  for source in sources for index in range(20)])
    # Add 5 TG human-group items so tg_group can fill 5 broadcast + 3 group = 8 total.
    _ingest(db, *[_raw("tg_group", "tg_chat_group", f"grp-{index}", moment, f"TG 讨论群话题 {index}",
                       extra={"tg_kind": "group"})
                  for index in range(5)])
    for row in db.rows("SELECT * FROM raw_items"):
        score = 0.92 if row["source"] == "tg_group" else 0.9
        db.add_event(row["content"], "报道内容", score, [row])

    assert digest._digest(settings, db, moment, "am")["events"] == 60
    assert sum(event["source"] == "tg_group" for event in _report(db)["events"]) == 5
    config = _configure(settings, DIGEST_MAX_EVENTS="90")
    assert digest._digest(config, db, moment, "am")["events"] == 71
    assert Counter(event["source"] for event in _report(db)["events"]) == {
        "qq_group": 18, "wechat_group": 18, "wechat_mp": 15, "tg_group": 8, "coolapk": 12,
    }


def test_vector_index_uses_configured_batch_limit_and_preserves_explicit_limit(settings, db, moment, monkeypatch):
    ids = _ingest(db, *[_raw("tg_group", "vectors", str(index), moment, f"向量内容 {index}")
                        for index in range(1207)])
    config = _configure(settings, MEMORY_VECTOR_ENABLED="true", VECTOR_INDEX_MAX_PER_RUN="2")
    written = []
    monkeypatch.setattr(VectorStore, "upsert", lambda _store, kind, rows: written.extend(
        (kind, row["memory_id"]) for row in rows
    ))
    store = VectorStore(config)
    assert store.index_new_items(db) == 2
    assert store.index_new_items(db, limit=3) == 3
    assert VectorStore(_configure(settings, MEMORY_VECTOR_ENABLED="true")).index_new_items(db) == 1200
    assert store.index_new_items(db) == 2
    assert store.index_new_items(db) == 0
    assert written == [("items", item_id) for item_id in ids]
