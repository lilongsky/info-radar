from __future__ import annotations

import fcntl
import json
import sys
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from itertools import count
from unittest.mock import Mock

import httpx
import pytest

from app.db import stable_id
from app.jobs import digest
from app.memory import markdown_store, reflect
from app.memory.markdown_store import INDEX_LIMIT, MarkdownStore
from app.memory.reflect import CONSTITUTION_PROMPT_LIMIT, LOCAL_ZONE, constitution, dream_preferences
from app.memory.retriever import MemoryQuery, MemoryRetriever
from app.pipeline.analyze import Analyzer
from app.schemas import IngestItem
from app.vector_store import VectorStore

MONDAY = datetime(2026, 11, 30, 20, tzinfo=LOCAL_ZONE)
SUNDAY = MONDAY - timedelta(days=1)


@pytest.fixture
def online(settings):
    return replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test", "LLM_MODEL_ANALYZE": "test-analyze"})


@pytest.fixture
def notes(settings, db):
    return MarkdownStore(settings.memory, db)


def _utc(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds")


def _vote(db, key, at, *, title=None, note="", vote=-1, status="active", sources=None):
    sources = [{"source": "wechat_mp", "channel_name": "日报频道"}] if sources is None else sources
    event_id = stable_id("event", key)
    feedback_id = stable_id("feedback", key)
    db.execute("INSERT INTO events(memory_id,title,summary,score,sources,created_at) VALUES (?,?,?,?,?,?)",
               (event_id, title or key, "摘要", 0.67, json.dumps(sources, ensure_ascii=False), _utc(at)))
    db.execute("INSERT INTO feedbacks VALUES (?,?,?,?,?,?,?)",
               (feedback_id, event_id, "owner@example.test", vote, note, _utc(at), status))
    return feedback_id, event_id


def _highlight(db, at, key, *, content="高亮内容", highlighted=True, status="active"):
    item = IngestItem(source="manual", channel_id="shortcuts", channel_name="我的高亮", message_id=key,
                      timestamp=at, content=content, batch_meta={"is_manual_highlight": highlighted})
    [memory_id] = db.ingest([(item, "")])
    if status != "active":
        db.execute("UPDATE raw_items SET status=? WHERE memory_id=?", (status, memory_id))
    return memory_id


def _record_dream(db, feedback_count, last_at=_utc(SUNDAY - timedelta(days=7))):
    db.execute("INSERT INTO job_state VALUES ('last_dream_at',?)", (last_at,))
    db.execute("INSERT INTO job_state VALUES ('last_dream_feedback_count',?)", (str(feedback_count),))


def _state(db):
    return {row["name"]: row["value"] for row in db.rows("SELECT * FROM job_state")}


def _snapshot(root):
    return {path.relative_to(root): path.read_bytes() if path.is_file() else None for path in root.rglob("*")}


def _output(*source_ids, summary="- 优先原创实测和有明确证据的技术复盘。"):
    return {
        "preference_notes": [
            {"slug": "  Health_Clickbait!  ", "title": "医疗健康内容筛选", "description": "医疗健康标题党与临床指南",
             "body": "降低焦虑型健康标题党的排序，保留有出处的临床指南。", "source_ids": list(source_ids)},
            {"slug": "core-taste", "title": "技术实测", "description": "原创技术工具复盘",
             "body": "提升包含具体方法与数据的实践文章。", "source_ids": []},
            {"slug": "source-calibration", "title": "频道信号", "description": "公众号与小黑盒来源校准",
             "body": "优先保留可独立核验的原创内容。", "source_ids": []},
        ],
        "constitution_summary": summary,
    }


def _choice(output):
    return {"finish_reason": "stop", "message": {"content": json.dumps(output, ensure_ascii=False)}}


def _analyzer(settings, db, notes, output):
    send = Mock(return_value=_choice(output))
    return Analyzer(settings, MemoryRetriever(settings, db, notes), send), send


def test_memory_index_orders_category_then_date_and_caps_raw_feedback(notes, db, monkeypatch):
    clock = count()
    monkeypatch.setattr(markdown_store, "now", lambda: _utc(MONDAY + timedelta(seconds=next(clock))))
    prior = {category: notes.write(stable_id(category), category, category, "description", "body")
             for category in ("topics", "entities", "preferences")}
    feedback = [notes.write(stable_id("raw feedback", str(index)), "feedbacks", f"vote {index}",
                            "a long feedback description " * 12, "body") for index in range(55)]
    newer_topic = notes.write(stable_id("newer topic"), "topics", "newer topic", "description", "body")
    latest = feedback[-1]
    notes.write(latest.memory_id, "feedbacks", latest.title, latest.description, latest.text, status="archived")

    assert notes.indexed() == [prior["preferences"], newer_topic, prior["topics"], prior["entities"],
                               *reversed(feedback[-13:-1])]
    assert len(notes.index()) <= INDEX_LIMIT
    assert len(notes.all()) == 59
    assert notes.get(latest.memory_id).status == "archived"
    assert notes.get(feedback[0].memory_id) == feedback[0]
    assert db.rows("SELECT status FROM memory_notes WHERE memory_id=?", (latest.memory_id,)) == [{"status": "archived"}]


def test_dream_updates_preferences_and_preserves_handwritten_constitution(online, db, notes):
    old_handwritten = "# 兴趣宪法\n\n## 长期偏好\n\n" + "坚持一手材料。" * 135 + "\n\n"
    handwritten_tail = "手写尾注。\n\n## 补充偏好\n\n- 保持好奇。\n"
    original = old_handwritten + "## 最近反馈整理\n\n- 降低频率 · 旧反馈\n\n" + handwritten_tail
    (online.data / "constitution.md").write_text(original, encoding="utf-8")
    kept_id = stable_id("preference", "health-clickbait")
    stale_id = stable_id("preference", "stale")
    notes.write(kept_id, "preferences", "旧规则", "旧描述", "旧正文", slug="health-clickbait")
    notes.write(stale_id, "preferences", "过时规则", "旧描述", "保留历史正文", slug="stale")
    topic = notes.write(stable_id("health-topic"), "topics", "医疗健康", "医疗健康", "历史事实不参与打分。")
    feedback_id, event_id = _vote(db, "nodule", MONDAY - timedelta(hours=1), title="甲状腺和肺结节专题")
    highlight_id = _highlight(db, MONDAY - timedelta(hours=2), "manual-interest")
    headline = "- 近期多关注有研究数据的内容。"
    answer = _output(feedback_id, event_id, highlight_id, feedback_id, "invented-id", {},
                     summary=headline + "\n- " + "补充说明" * 160)
    analyzer, send = _analyzer(online, db, notes, answer)

    result = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer)

    assert result["status"] == "dreamed"
    assert result["archived_preference_ids"] == [stale_id]
    assert result["constitution_summary"] == headline
    updated = constitution(online)
    assert len(updated) <= CONSTITUTION_PROMPT_LIMIT
    assert updated.startswith(old_handwritten)
    assert handwritten_tail in updated
    assert updated.endswith("## 最近反馈整理\n\n" + headline + "\n")
    assert "旧反馈" not in updated
    assert [path.read_text() for path in (online.data / "constitution_history").glob("*.md")] == [original]
    assert _state(db) == {"last_dream_at": _utc(MONDAY), "last_dream_feedback_count": "1"}

    dreamed = notes.get(kept_id)
    assert dreamed.text == answer["preference_notes"][0]["body"]
    assert dreamed.source_ids == (feedback_id, event_id, highlight_id)
    assert notes.get(stale_id).status == "archived" and notes.get(stale_id).text == "保留历史正文"
    assert notes.get(topic.memory_id) == topic
    assert {note.memory_id for note in notes.indexed() if note.type == "preferences"} == {
        kept_id, stable_id("preference", "core-taste"), stable_id("preference", "source-calibration"),
    }
    assert db.rows("SELECT status FROM memory_notes WHERE memory_id=?", (stale_id,)) == [{"status": "archived"}]
    preferences = analyzer.scoring_preferences("医疗健康", updated)
    assert dreamed.text in preferences and topic.text not in preferences
    assert [hit.memory_id for hit in analyzer.memory.retrieve(MemoryQuery("医疗健康", preferences_only=True))] == [kept_id]

    request = send.call_args.args[0]
    assert request["model"] == "test-analyze" and request["max_tokens"] == 6144
    input_data = json.loads(request["messages"][1]["content"])
    assert "旧反馈" not in input_data["handwritten_constitution"]
    assert input_data["constitution_summary_max_chars"] < 700
    assert {row["slug"] for row in input_data["current_preferences"]} == {"health-clickbait", "stale"}

    notes.write(dreamed.memory_id, dreamed.type, dreamed.title, dreamed.description, dreamed.text, dreamed.source_ids)
    rerun = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer, force=True)
    assert rerun["archived_preference_ids"] == []
    assert constitution(online) == updated
    current_preferences = json.loads(send.call_args.args[0]["messages"][1]["content"])["current_preferences"]
    assert {row["memory_id"]: row["slug"] for row in current_preferences}[kept_id] == "health-clickbait"


def test_dream_sends_redacted_feedback_windows_highlights_and_source_totals(online, db, notes):
    sources = [{"source": "wechat_mp", "channel_name": "user@example.test"},
               {"source": "wechat_mp", "channel_name": "另一公众号"}, {"source": "xiaoheihe"}]
    with db.transaction():
        recent = [_vote(db, f"recent-{index}", MONDAY - timedelta(hours=index + 1),
                        sources=sources if index == 0 else None)[0] for index in range(82)]
        older_note, _ = _vote(db, "older-note", MONDAY - timedelta(days=31), vote=1,
                              note="请保留特例。电话 13800138000。", sources=[{"source": "xiaoheihe"}])
        overflow_note, _ = _vote(db, "overflow-note", MONDAY - timedelta(days=8), note="例外仍有效。")
        old_vote, _ = _vote(db, "old-vote", MONDAY - timedelta(days=33))
        inactive, _ = _vote(db, "inactive", MONDAY - timedelta(hours=1), note="不应输入", status="archived")
        highlights = [_highlight(db, MONDAY - timedelta(hours=index + 1), f"highlight-{index}",
                                 content="private@example.test " + "高亮摘录" * 200) for index in range(21)]
        _highlight(db, MONDAY - timedelta(days=45), "old-highlight")
        _highlight(db, MONDAY - timedelta(hours=1), "unhighlighted", highlighted=False)
        _highlight(db, MONDAY - timedelta(hours=1), "archived-highlight", status="archived")
    (online.data / "constitution.md").write_text("# 手写宪法\n\n邮箱 owner@example.test\n")
    notes.write(stable_id("existing"), "preferences", "旧记忆", "摘要", "内容带有手机号 13900139000")
    analyzer, send = _analyzer(online, db, notes, _output(older_note, highlights[0], old_vote, inactive, highlights[-1]))

    result = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer, dry_run=True)

    request = send.call_args.args[0]["messages"][1]["content"]
    assert all(private not in request for private in ("@example.test", "13800138000", "13900139000"))
    assert "[邮箱]" in request and "[手机号]" in request and "请保留特例" in request
    payload = json.loads(request)
    assert {row["memory_id"] for row in payload["feedbacks"]} == {*recent[:80], older_note, overflow_note}
    assert payload["feedbacks"][0]["score"] == 0.67 and payload["feedbacks"][0]["sources"][0]["source"] == "wechat_mp"
    assert [row["memory_id"] for row in payload["highlights"]] == highlights[:20]
    assert all(len(row["content_excerpt"]) <= 500 for row in payload["highlights"])
    assert payload["source_votes"] == [
        {"source": "wechat_mp", "upvotes": 0, "downvotes": 84},
        {"source": "xiaoheihe", "upvotes": 1, "downvotes": 1},
    ]
    assert result["preference_notes"][0]["source_ids"] == [older_note, highlights[0]]


def test_preview_runs_the_model_and_leaves_data_untouched(online, db, notes):
    (online.data / "constitution.md").write_text("# 用户手写\n")
    stale_id = stable_id("preference", "old")
    notes.write(stale_id, "preferences", "已存在", "摘要", "原始正文")
    _record_dream(db, 3)
    before = _snapshot(online.data)
    analyzer, send = _analyzer(online, db, notes, _output())

    result = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer, force=True, dry_run=True)

    assert result["status"] == "dreamed" and result["dry_run"] is True
    assert result["preference_notes"][0]["memory_id"] == stable_id("preference", "health-clickbait")
    assert result["archived_preference_ids"] == [stale_id]
    assert result["constitution_summary"] == _output()["constitution_summary"]
    send.assert_called_once()
    assert _snapshot(online.data) == before


@pytest.mark.parametrize("lock_name", [".dream.lock", ".digest.lock", ".backup.lock"])
def test_cli_skips_busy_dream_without_initializing_database(online, monkeypatch, capsys, lock_name):
    online.data.mkdir(parents=True)
    send = Mock(return_value=_choice(_output()))
    monkeypatch.setattr(reflect.Settings, "load", classmethod(lambda _cls: online))
    monkeypatch.setattr(Analyzer, "_send", send)
    monkeypatch.setattr(sys, "argv", ["reflect", "--dream", "--force"])

    with (online.data / lock_name).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reflect.main()

    assert json.loads(capsys.readouterr().out) == {
        "status": "skipped", "reason": "busy", "dry_run": False, "active_feedback_count": 0,
        "preference_notes": [], "constitution_summary": "", "archived_preference_ids": [],
    }
    send.assert_not_called()
    assert not (online.data / "radar.db").exists()


@pytest.mark.parametrize(("moment", "last_at", "force", "last_count", "active_count", "expected"), [
    (MONDAY, None, True, 0, 0, "dreamed"),
    (MONDAY, _utc(MONDAY - timedelta(days=7)), False, 1, 1, "dreamed"),
    (MONDAY, _utc(SUNDAY), False, 2, 12, "dreamed"),
    (SUNDAY, _utc(SUNDAY - timedelta(days=7) + timedelta(seconds=1)), False, 2, 11, "skipped"),
    (MONDAY, "invalid", False, 1, 1, "dreamed"),
    (MONDAY, _utc(MONDAY - timedelta(days=7)), False, 1, 0, "skipped"),
    (MONDAY, None, False, 0, 1, "dreamed"),
    (MONDAY, None, False, 0, 0, "skipped"),
])
def test_cadence(online, db, notes, moment, last_at, force, last_count, active_count, expected):
    if last_at is not None:
        _record_dream(db, last_count, last_at)
    for index in range(active_count):
        _vote(db, f"item-{index}", moment - timedelta(hours=1))
    _vote(db, "archived", moment - timedelta(hours=1), status="archived")
    before = _state(db)
    analyzer, send = _analyzer(online, db, notes, _output())

    result = dream_preferences(online, db, notes, moment=moment, analyzer=analyzer, force=force)

    assert result["status"] == expected and result["active_feedback_count"] == active_count
    if expected == "dreamed":
        send.assert_called_once()
        assert _state(db) == {"last_dream_at": _utc(moment), "last_dream_feedback_count": str(active_count)}
    else:
        send.assert_not_called()
        assert _state(db) == before and not notes.all()


@pytest.mark.parametrize("failure", ["missing key", "network", "invalid JSON", "invalid shape"])
def test_fallback_prioritizes_user_notes_and_preserves_preferences(settings, online, db, notes, failure):
    config = settings if failure == "missing key" else online
    existing = notes.write(stable_id("preference", "existing"), "preferences", "已存在的规则", "摘要", "现有偏好")
    _record_dream(db, 0)
    _vote(db, "recent", MONDAY - timedelta(hours=1), title="最新的普通反馈")
    _vote(db, "old", MONDAY - timedelta(days=55), title="较早的事件", note="保留方法透明的一手案例。", vote=1)
    before = _state(db)
    analyzer, send = _analyzer(config, db, notes, _output())
    if failure == "network":
        send.side_effect = httpx.ConnectError("offline")
    elif failure == "invalid JSON":
        send.return_value = {"finish_reason": "stop", "message": {"content": "invalid JSON"}}
    elif failure == "invalid shape":
        reply = _output()
        reply["preference_notes"][-1]["body"] = " "
        send.return_value = _choice(reply)

    result = dream_preferences(config, db, notes, moment=MONDAY, analyzer=analyzer, force=True)

    assert result["status"] == "fallback" and not result["preference_notes"]
    assert result["constitution_summary"].splitlines() == [
        "- 多关注 · 保留方法透明的一手案例。（较早的事件）", "- 降低频率 · 最新的普通反馈",
    ]
    assert constitution(config).endswith(result["constitution_summary"] + "\n")
    assert len(constitution(config)) <= CONSTITUTION_PROMPT_LIMIT
    assert notes.all() == [existing] and _state(db) == before
    assert send.call_count == (0 if failure == "missing key" else 1)


def test_empty_dream_leaves_active_preferences_and_large_handwritten_constitution(online, db, notes):
    handwritten = "# 手写宪法\n\n" + "自定义筛选原则。" * 210 + "\n"
    (online.data / "constitution.md").write_text(handwritten)
    existing = notes.write(stable_id("existing"), "preferences", "现有偏好", "摘要", "保留正文")
    analyzer, send = _analyzer(online, db, notes, {"preference_notes": [], "constitution_summary": ""})

    result = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer, force=True)

    assert result["status"] == "dreamed" and result["constitution_summary"] == ""
    assert result["archived_preference_ids"] == [] and notes.all() == [existing]
    assert constitution(online) == handwritten
    assert json.loads(send.call_args.args[0]["messages"][1]["content"])["constitution_summary_max_chars"] == 0


def test_interrupted_dream_retries_before_archiving_or_marking_success(online, db, notes, monkeypatch):
    stale_id = stable_id("preference", "stale")
    notes.write(stale_id, "preferences", "旧规则", "旧描述", "旧正文")
    _vote(db, "first-feedback", MONDAY - timedelta(hours=1))
    analyzer, _ = _analyzer(online, db, notes, _output())
    write = notes.write

    def interrupted_write(memory_id, *args, **kwargs):
        if memory_id == stable_id("preference", "core-taste"):
            raise OSError("simulated write failure")
        return write(memory_id, *args, **kwargs)

    with monkeypatch.context() as fault:
        fault.setattr(notes, "write", interrupted_write)
        with pytest.raises(OSError, match="simulated write failure"):
            dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer)
    assert notes.get(stale_id).status == "active"
    assert not _state(db) and not (online.data / "constitution.md").exists()

    result = dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer)

    assert result["status"] == "dreamed"
    assert notes.get(stale_id).status == "archived"
    assert len(notes.indexed()) == 3 and _state(db)["last_dream_feedback_count"] == "1"


def test_changed_vector_index_picks_up_dreamed_updates_and_archives(online, db, notes, monkeypatch):
    vectors = VectorStore(replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": "true"}))
    points = {}
    kept_id = stable_id("preference", "health-clickbait")
    stale_id = stable_id("preference", "stale")
    notes.write(kept_id, "preferences", "保留", "旧规则", "旧正文")
    notes.write(stale_id, "preferences", "过期", "旧规则", "过期正文")

    def request(method, path, body):
        assert method == "POST" and "/info_radar_events/" in path
        if path.endswith("/delete?wait=true"):
            for key in body["points"]:
                del points[key]
            return {"result": True}
        return {"result": [{"id": key, "payload": points[key]} for key in body["ids"] if key in points]}

    def upsert(kind, rows):
        assert kind == "events"
        points.update({row["memory_id"]: row for row in rows})

    monkeypatch.setattr(vectors, "_request", request)
    monkeypatch.setattr(vectors, "upsert", upsert)
    assert vectors.index_changed_memory(db, notes) == 2
    analyzer, _ = _analyzer(online, db, notes, _output())
    dream_preferences(online, db, notes, moment=MONDAY, analyzer=analyzer, force=True)

    assert vectors.index_changed_memory(db, notes) == 4
    assert points[kept_id]["text"] == _output()["preference_notes"][0]["body"]
    assert stale_id not in points
    assert vectors.index_changed_memory(db, notes) == 0


def test_pm_digest_does_not_invoke_dreaming(online, db, monkeypatch):
    _vote(db, "first-feedback", SUNDAY - timedelta(days=1))
    send = Mock(return_value=_choice(_output()))
    monkeypatch.setattr(Analyzer, "_send", send)
    monkeypatch.setattr(digest, "_analyze_pending", lambda *_: ([], "", ""))

    result = digest._digest(online, db, SUNDAY, "pm")

    assert result["report_id"] == stable_id("report", str(SUNDAY.date()), "pm")
    send.assert_not_called()
    assert not _state(db)


@pytest.mark.parametrize(("vector_flag", "error", "should_sync"), [
    ("", None, True),
    ("true", RuntimeError("vector backend unavailable"), True),
    ("false", None, False),
])
def test_cli_syncs_changed_memory_after_a_saved_dream(online, monkeypatch, capsys, caplog,
                                                     vector_flag, error, should_sync):
    config = replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": vector_flag})
    index = Mock(side_effect=error)
    monkeypatch.setattr(reflect.Settings, "load", classmethod(lambda _cls: config))
    monkeypatch.setattr(Analyzer, "_send", Mock(return_value=_choice(_output())))
    monkeypatch.setattr(VectorStore, "index_changed_memory", index)
    monkeypatch.setattr(sys, "argv", ["reflect", "--dream", "--force"])

    reflect.main()

    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "dreamed"
    if should_sync:
        index.assert_called_once()
        db, store = index.call_args.args
        assert store.db is db
        assert store.get(result["preference_notes"][0]["memory_id"]).status == "active"
    else:
        index.assert_not_called()
    assert ("Dreaming vector indexing deferred" in caplog.text) is (error is not None)


def test_cli_force_preview_without_an_existing_database(online, monkeypatch, capsys):
    config = replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": "true"})
    send = Mock(return_value=_choice(_output()))
    index = Mock()
    monkeypatch.setattr(reflect.Settings, "load", classmethod(lambda _cls: config))
    monkeypatch.setattr(Analyzer, "_send", send)
    monkeypatch.setattr(VectorStore, "index_changed_memory", index)
    monkeypatch.setattr(sys, "argv", ["reflect", "--dream", "--force", "--dry-run"])

    reflect.main()

    preview = json.loads(capsys.readouterr().out)
    assert preview["status"] == "dreamed" and preview["dry_run"] is True
    assert len(preview["preference_notes"]) == 3
    send.assert_called_once()
    index.assert_not_called()
    assert not config.data.exists()


def test_dream_payload_includes_sample_span_and_conservative_negative_guidance(online, db, monkeypatch):
    _vote(db, "old-fb", SUNDAY - timedelta(days=4), vote=-1)
    _vote(db, "new-fb", SUNDAY, vote=1)
    captured = {}

    def fake_send(self, body):
        captured["system"] = body["messages"][0]["content"]
        captured["payload"] = json.loads(body["messages"][1]["content"])
        return _choice(_output())

    monkeypatch.setattr(Analyzer, "_send", fake_send)
    result = reflect.dream_preferences(online, db, MarkdownStore(online.memory, db), moment=SUNDAY, force=True, dry_run=True)

    assert result["status"] == "dreamed"
    assert captured["payload"]["sample_span_days"] == 4
    assert captured["payload"]["total_feedback_count"] == 2
    assert captured["payload"]["source_votes"] == []
    assert "sample_span_days < 14" in captured["system"]
    assert "严格区分用户显式给出的负向规则" in captured["system"]
