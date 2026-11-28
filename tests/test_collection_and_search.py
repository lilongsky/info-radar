from __future__ import annotations

import json
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx

from app.collectors import email_imap, rss
from app.config import Settings
from app.db import Database
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MemoryRetriever
from app.pipeline.analyze import Analyzer
from app.pipeline.ingest import ingest
from app.schemas import IngestItem


def test_email_imap_initial_sync_fetches_newest_and_handles_corrupt_cursor(settings, db):
    calls: list[dict] = []

    class HistoryMailbox:
        def __init__(self, *_args, **_kwargs):
            self.folder = self

        def login(self, *_args, **_kwargs):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def set(self, folder, readonly=True):
            assert folder == "INBOX" and readonly is True

        def status(self, _folder, _keys):
            return {"UIDVALIDITY": 99}

        def fetch(self, criteria, *, mark_seen=True, limit=None, reverse=False):
            calls.append({"criteria": str(criteria), "mark_seen": mark_seen, "limit": limit, "reverse": reverse})
            all_msgs = [
                SimpleNamespace(
                    uid=str(uid),
                    subject=f"邮件 {uid}",
                    from_="news@example.test",
                    text=f"正文 {uid}",
                    html="",
                    date=None if uid == 150 else datetime.now(timezone.utc),
                )
                for uid in range(1, 151)
            ]
            first = int(str(criteria).split()[1].split(":")[0])
            eligible = [msg for msg in all_msgs if int(msg.uid) >= first]
            ordered = list(reversed(eligible)) if reverse else eligible
            return ordered[:limit]

    cfg = replace(settings, values={**settings.values, "IMAP_PASS": "secret"})
    spec = {"id": "qq_main", "host": "imap.example.test", "username": "u@example.test", "password_env": "IMAP_PASS"}
    accepted = email_imap.collect_account(cfg, db, spec, {}, connect=HistoryMailbox)
    assert accepted == 100
    assert calls[0]["reverse"] is True
    assert json.loads(db.cursor("email", "qq_main/INBOX")) == {"epoch": 99, "uid": 150}
    uids = {row["message_id"] for row in db.rows("SELECT message_id FROM raw_items WHERE source='email'")}
    assert "99:150" in uids and "99:51" in uids and "99:1" not in uids

    # Subsequent incremental sync uses ascending fetch (reverse=False)
    assert email_imap.collect_account(cfg, db, spec, {}, connect=HistoryMailbox) == 0
    assert calls[1]["reverse"] is False
    db.mark_source("email", "qq_main/INBOX", "qq_main", 24, cursor="not-json")
    assert email_imap.collect_account(cfg, db, spec, {}, connect=HistoryMailbox) == 50
    assert json.loads(db.cursor("email", "qq_main/INBOX"))["uid"] == 100
    assert email_imap.collect_account(cfg, db, spec, {}, connect=HistoryMailbox) == 0
    assert json.loads(db.cursor("email", "qq_main/INBOX"))["uid"] == 150
    assert len(db.rows("SELECT 1 FROM raw_items")) == 150


def test_db_search_recalls_related_chinese_unspaced_and_mixed_queries(tmp_path: Path):
    db = Database(tmp_path / "radar.db")
    db.initialize()
    now_dt = datetime.now(timezone.utc)
    db.ingest([
        (IngestItem(
            source="coolapk", channel_id="c1", channel_name="酷安", message_id="m1",
            timestamp=now_dt, content="4系临时root工具发布，免解BL锁适配多款机型",
        ), ""),
        (IngestItem(
            source="coolapk", channel_id="c1", channel_name="酷安", message_id="m2",
            timestamp=now_dt, content="苹果发布M6芯片：端侧推理性能提升30%",
        ), ""),
        (IngestItem(
            source="coolapk", channel_id="c1", channel_name="酷安", message_id="m3",
            timestamp=now_dt, content="周末露营装备清单推荐",
        ), ""),
    ])

    root_hits = db.search("为啥我的临时root什么驱动都刷不了啊")
    assert any(row["message_id"] == "m1" for row in root_hits)

    chip_hits = db.search("苹果发布M6芯片跑分曝光")
    assert any(row["message_id"] == "m2" for row in chip_hits)

    # Short 2-char CJK fallback and NUL/punctuation safety still work
    assert any(row["message_id"] == "m3" for row in db.search("露营"))
    assert db.search("\x00   \x00") == []


def test_analyzer_handles_null_or_nonlist_entities_and_empty_title(settings, db, item):
    ingest([IngestItem.model_validate(item)], settings, db)
    row = db.rows("SELECT * FROM raw_items")[0]
    cfg = replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})
    retriever = MemoryRetriever(cfg, db, MarkdownStore(cfg.memory, db))

    null_entities = Analyzer(
        cfg,
        retriever,
        lambda _b: {
            "finish_reason": "stop",
            "message": {"content": '{"title":"Mac mini 本地部署","summary":"信息雷达部署在本机。",'
                                   '"score":0.85,"entities":null}'},
        },
    ).analyze([row])
    assert null_entities.title == "Mac mini 本地部署"
    assert null_entities.summary == "信息雷达部署在本机。"
    assert null_entities.score == 0.85
    assert null_entities.entities == ()

    str_entities = Analyzer(
        cfg,
        retriever,
        lambda _b: {
            "finish_reason": "stop",
            "message": {"content": '{"title":"Mac mini 本地部署","summary":"信息雷达部署在本机。",'
                                   '"score":0.8,"entities":"Mac mini"}'},
        },
    ).analyze([row])
    assert str_entities.score == 0.8 and str_entities.entities == ()

    json_entities = Analyzer(
        cfg,
        retriever,
        lambda _b: {
            "finish_reason": "stop",
            "message": {"content": json.dumps({
                "title": "Mac mini 本地部署", "summary": "信息雷达部署在本机。",
                "score": 0.8, "entities": '["Mac mini"]',
            })},
        },
    ).analyze([row])
    assert json_entities.score == 0.8 and json_entities.entities == ()

    null_title = Analyzer(
        cfg,
        retriever,
        lambda _b: {
            "finish_reason": "stop",
            "message": {"content": '{"title":null,"summary":"摘要","score":0.8}'},
        },
    ).analyze([row])
    assert null_title.score == 0.5 and null_title.title != "None"


def test_rss_handles_malformed_dates_whitespace_links_and_null_fields(settings, db, monkeypatch):
    bad_time = time.struct_time((99999, 1, 1, 0, 0, 0, 0, 1, 0))
    fake_feed = SimpleNamespace(
        version="atom10",
        bozo=False,
        entries=[{
            "id": "   ",
            "title": "标题",
            "summary": "正文",
            "link": "\n  https://example.test/post/1  \n",
            "published_parsed": bad_time,
        }],
    )
    transport = httpx.MockTransport(lambda _req: httpx.Response(200, content=b"<feed/>"))
    monkeypatch.setattr(Settings, "http", lambda self, url, timeout=20: httpx.Client(transport=transport))
    monkeypatch.setattr(rss.feedparser, "parse", lambda _b: fake_feed)

    accepted = rss.collect_source(settings, db, {
        "id": "rss_edge",
        "name": "边缘测试源",
        "source": "xiaoheihe",
        "url": "http://127.0.0.1:11200/edge",
        "expected_interval_hours": 12,
    })
    assert accepted == 1
    row = db.rows("SELECT message_id, url FROM raw_items WHERE channel_id='rss_edge'")[0]
    assert row["url"] == "https://example.test/post/1"
    assert row["message_id"] == "https://example.test/post/1"
