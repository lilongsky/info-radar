from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from app.collectors import dropzone, rss
from app.config import Settings
from app.db import Database
from app.memory.dedup import groups
from app.memory.markdown_store import MarkdownStore
from app.memory.reflect import LOCAL_ZONE, weekly_reflection
from app.memory.retriever import MemoryQuery, MemoryRetriever
from app.pipeline.analyze import Analyzer
from app.schemas import IngestItem


def test_db_search_empty_or_whitespace_returns_nothing(tmp_path: Path):
    db = Database(tmp_path / "radar.db")
    db.initialize()
    db.ingest([(IngestItem(
        source="manual",
        channel_id="ios",
        channel_name="iPhone快捷指令",
        message_id="m-1",
        timestamp=datetime.now(timezone.utc),
        content="unrelated item content",
    ), "")])

    assert db.search("") == []
    assert db.search("   \n\t ") == []
    assert len(db.search("unrelated")) == 1


def test_analyzer_and_dedup_use_ocr_text_for_image_only_items(tmp_path: Path):
    db = Database(tmp_path / "radar.db")
    db.initialize()
    notes = MarkdownStore(tmp_path / "memory", db)
    settings = Settings(tmp_path, {"MAGPIE_API_KEY": "", "MEMORY_VECTOR_ENABLED": "false"})
    row_a = {
        "memory_id": "id-a",
        "source": "manual",
        "channel_id": "ios",
        "channel_name": "iPhone快捷指令",
        "timestamp": "2026-11-25T07:00:00+00:00",
        "content": "",
        "ocr_text": "Apple发布新芯片M6性能提升30%\n更多细节",
        "url": None,
    }
    row_b = {
        "memory_id": "id-b",
        "source": "xiaohongshu",
        "channel_id": "xhs",
        "channel_name": "discover",
        "timestamp": "2026-11-25T07:05:00+00:00",
        "content": "",
        "ocr_text": "Apple发布新芯片M6性能提升30%\n另一段评论",
        "url": None,
    }

    assert len(groups([row_a, row_b])) == 1

    fallback_analyzer = Analyzer(settings, MemoryRetriever(settings, db, notes))
    fallback = fallback_analyzer.analyze([row_a])
    assert fallback.title == "Apple发布新芯片M6性能提升30%"

    captured_queries: list[str] = []

    class FakeMemory:
        def retrieve(self, query: MemoryQuery):
            captured_queries.append(query.text)
            return []

    def fake_send(_body: dict) -> dict:
        return {
            "finish_reason": "stop",
            "message": {"content": json.dumps({
                "title": "M6 芯片发布",
                "summary": "M6性能提升30%。",
                "score": 0.9,
                "entities": ["Apple"],
            }, ensure_ascii=False)},
        }

    llm_settings = Settings(tmp_path, {"MAGPIE_API_KEY": "test-key", "MEMORY_VECTOR_ENABLED": "false"})
    llm_analyzer = Analyzer(llm_settings, FakeMemory(), send=fake_send)
    result = llm_analyzer.analyze([row_a])
    assert result.title == "M6 芯片发布"
    assert captured_queries and "M6" in captured_queries[0]


def test_weekly_reflection_uses_utc_cutoff_matching_feedback_timestamps(tmp_path: Path, monkeypatch):
    db = Database(tmp_path / "radar.db")
    db.initialize()
    settings = Settings(tmp_path, {"MEMORY_VECTOR_ENABLED": "false"})
    notes = MarkdownStore(settings.memory, db)

    sunday_local = datetime(2026, 11, 29, 21, 0, 0, tzinfo=LOCAL_ZONE)
    manual_tail = "\n手写的补充说明。\n\n## 长期偏好\n\n- 保留原文及排版。\n"
    original = "# 偏好\n\n## 最近反馈整理\n\n- 降低频率 · 旧反馈\n\n- 多关注 · 第二条历史记录\n" + manual_tail
    settings.data.mkdir(exist_ok=True)
    (settings.data / "constitution.md").write_text(original)
    # 2 hours AFTER the true 14-day UTC cutoff (13:00Z -> 15:00Z), which fails
    # lexicographical comparison against naive local '+08:00' cutoff ('21:00+08:00').
    in_window_utc = (sunday_local.astimezone(timezone.utc) - timedelta(days=14) + timedelta(hours=2)).isoformat(timespec="seconds")

    item = IngestItem(
        source="manual",
        channel_id="ios",
        channel_name="iPhone",
        message_id="msg-utc",
        timestamp=sunday_local.astimezone(timezone.utc),
        content="测试事件条目",
    )
    item_id = db.ingest([(item, "")])[0]
    row = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))[0]
    event_id = db.add_event("重要技术动态", "摘要", 0.8, [row])
    db.execute(
        "INSERT INTO feedbacks(memory_id,event_id,actor,vote,note,created_at) VALUES (?,?,?,?,?,?)",
        ("fb-utc-1", event_id, "user@example.com", 1, "持续关注", in_window_utc),
    )

    from app.memory import markdown_store

    write = markdown_store.atomic_text
    def interrupt_index(path, content):
        if path.name == "MEMORY.md":
            raise OSError("simulated interruption")
        write(path, content)

    with monkeypatch.context() as fault:
        fault.setattr(markdown_store, "atomic_text", interrupt_index)
        with pytest.raises(OSError, match="simulated interruption"):
            weekly_reflection(settings, db, notes, sunday_local)
    assert weekly_reflection(settings, db, notes, sunday_local) is True
    current = (settings.data / "constitution.md").read_text(encoding="utf-8")
    assert "重要技术动态" in current and "旧反馈" not in current
    assert "第二条历史记录" not in current
    assert current.endswith(manual_tail)
    assert len(notes.indexed()) == 1
    assert [p.read_text() for p in (settings.data / "constitution_history").glob("*.md")] == [original]
    assert weekly_reflection(settings, db, notes, sunday_local) is False


def test_dropzone_isolates_ocr_runtime_error_without_blocking_later_files(tmp_path: Path, monkeypatch):
    settings = Settings(tmp_path, {"MEMORY_VECTOR_ENABLED": "false"})
    db = Database(settings.data / "radar.db")
    db.initialize()
    pending = settings.data / "dropzone" / "pending"
    pending.mkdir(parents=True, exist_ok=True)

    bad_line = json.dumps({
        "source": "manual",
        "channel_id": "ios",
        "channel_name": "iPhone",
        "message_id": "bad-ocr",
        "timestamp": "2026-11-25T15:00:00+08:00",
        "content": "bad image",
    }, ensure_ascii=False)
    good_line = json.dumps({
        "source": "manual",
        "channel_id": "ios",
        "channel_name": "iPhone",
        "message_id": "good-item",
        "timestamp": "2026-11-25T15:01:00+08:00",
        "content": "good item",
    }, ensure_ascii=False)
    (pending / "01-bad.jsonl").write_text(bad_line + "\n", encoding="utf-8")
    (pending / "02-good.jsonl").write_text(good_line + "\n", encoding="utf-8")

    real_ingest = dropzone.ingest

    def flaky_ingest(items, s, d, *, allow_vision, strict_media):
        if any(item.message_id == "bad-ocr" for item in items):
            raise RuntimeError("Apple Vision failed (-1)")
        return real_ingest(items, s, d, allow_vision=allow_vision, strict_media=strict_media)

    monkeypatch.setattr(dropzone, "ingest", flaky_ingest)
    summary = dropzone.collect(settings, db)
    assert summary == {"accepted": 1, "processed": 1, "failed": 1}
    assert (settings.data / "dropzone" / "failed" / "01-bad.jsonl").is_file()
    assert (settings.data / "dropzone" / "processed" / "02-good.jsonl").is_file()
    assert not list(pending.glob("*.jsonl"))


def test_rss_collects_atom_and_clears_error(tmp_path: Path, monkeypatch):
    empty_atom = b"""<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom" xmlns:content="http://purl.org/rss/1.0/modules/content/">
  <title>TechFeed</title>
  <link rel="alternate" href="http://127.0.0.1:14000/feed/all.atom" />
  <id>http://127.0.0.1:14000/feed/all.atom</id>
  <updated>Wed, 25 Nov 2026 23:18:37 +0800</updated>
  <author>TechFeed</author>
</feed>"""
    article = b"""<entry>
    <id>feed-full</id>
    <title>Fulltext Article</title>
    <link href="https://example.test/s/full"/>
    <updated>Wed, 25 Nov 2026 15:00:00 +0800</updated>
    <summary>Short</summary>
    <author>Test account</author>
    <content:encoded>&lt;p&gt;Full article body with complete paragraphs and details.&lt;/p&gt;</content:encoded>
  </entry>"""

    atom = empty_atom
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=atom))
    settings = Settings(tmp_path, {"MEMORY_VECTOR_ENABLED": "false"})
    monkeypatch.setattr(Settings, "http", lambda self, url, timeout=20: httpx.Client(transport=transport))
    db = Database(settings.data / "radar.db")
    db.initialize()
    spec = {
        "id": "tech_feed_all",
        "name": "技术订阅汇总",
        "source": "manual",
        "url": "http://127.0.0.1:14000/feed/all.atom",
        "expected_interval_hours": 24,
    }
    watermark_query = "SELECT error, last_success FROM channel_watermarks WHERE source=? AND channel_id=?"
    watermark_params = (spec["source"], spec["id"])
    assert rss.collect_source(settings, db, spec) == 0
    assert db.rows(watermark_query, watermark_params) == [
        {"error": None, "last_success": db.rows(watermark_query, watermark_params)[0]["last_success"]}
    ]
    assert not db.rows("SELECT message_id FROM raw_items")

    atom = empty_atom.replace(b"</feed>", article + b"</feed>")
    assert rss.collect_source(settings, db, spec) == 1
    row = db.rows("SELECT content, url FROM raw_items WHERE message_id='feed-full'")[0]
    assert "Full article body with complete paragraphs and details." in row["content"]
    assert row["url"] == "https://example.test/s/full"
    watermark = db.rows(watermark_query, watermark_params)[0]
    assert watermark["last_success"] and watermark["error"] is None


def test_rss_handles_none_fields(tmp_path: Path, monkeypatch):
    transport = httpx.MockTransport(lambda req: httpx.Response(200))
    settings = Settings(tmp_path, {"MEMORY_VECTOR_ENABLED": "false"})
    monkeypatch.setattr(Settings, "http", lambda self, url, timeout=20: httpx.Client(transport=transport))
    db = Database(settings.data / "radar.db")
    db.initialize()
    assert rss._entry_body({"summary": None, "content": [{"value": None}, {"value": "<p>ok</p>"}]}) == "ok"
    fake_feed = SimpleNamespace(version="rss20", bozo=False,
                                entries=[{"title": None, "summary": None, "link": None, "id": None}])
    monkeypatch.setattr(rss.feedparser, "parse", lambda _body, **_options: fake_feed)
    assert rss.collect_source(settings, db, {
        "id": "rss_null",
        "name": "Null Fields",
        "source": "xiaoheihe",
        "url": "http://127.0.0.1:11200/null",
        "expected_interval_hours": 12,
    }) == 0
