"""Unit tests for V1 read-only SQLite bridge (cursor, revisions, scope, hindsight)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from inforadar.adapters.v1_bridge import (
    V1BridgeSource,
    V1HindsightInspectionAdapter,
    map_v1_scope,
)
from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope


class _FakeClock:
    def __init__(self, now: int) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


class _FakeRadarStore:
    def __init__(self) -> None:
        self.rows: list[ArtifactEnvelope] = []

    def add(self, env: ArtifactEnvelope) -> None:
        self.rows.append(env)

    def get_latest_artifact(self, source: str, channel: str, native_id: str) -> ArtifactEnvelope | None:
        matches = [r for r in self.rows if r.source == source and r.channel == channel and r.native_id == native_id]
        if not matches:
            return None
        return max(matches, key=lambda r: r.rev)


def _create_v1_db(db_path: Path) -> None:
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
        CREATE TABLE reviewed_items (
            item_id TEXT PRIMARY KEY, reviewed_at TEXT NOT NULL, disposition TEXT NOT NULL DEFAULT 'reviewed'
        );
        CREATE TABLE events (
            memory_id TEXT PRIMARY KEY, title TEXT NOT NULL, summary TEXT NOT NULL,
            score REAL NOT NULL, sources TEXT NOT NULL, created_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active'
        );
        CREATE TABLE event_items (event_id TEXT, item_id TEXT, PRIMARY KEY (event_id, item_id));
        CREATE TABLE reports (
            memory_id TEXT PRIMARY KEY, day TEXT NOT NULL, edition TEXT NOT NULL,
            created_at TEXT NOT NULL, content TEXT NOT NULL
        );
        CREATE TABLE report_events (
            report_id TEXT NOT NULL, event_id TEXT NOT NULL, delivered_at TEXT NOT NULL,
            PRIMARY KEY (report_id, event_id)
        );
        """
    )
    items = [
        ("m1", "bilibili", "up1", "UP1", "bv1", "A", "2026-12-15T10:00:00+00:00", "视频正文", "https://b23.tv/1", "", "active", "2026-12-15T10:01:00+00:00", 1, "[]", json.dumps({"title": "评测", "subtitle_text": "字幕1", "hot_comments": [{"author": "u1", "text": "实测有用", "likes": 12}], "danmaku": ["真实"]})),
        ("m2", "tg_group", "tg1", "TGCh", "t1", "B", "2026-12-15T10:00:00+00:00", "频道消息", None, "", "active", "2026-12-15T10:01:00+00:00", 0, "[]", json.dumps({"tg_kind": "channel"})),
        ("m3", "tg_group", "tg2", "TGGrp", "t2", "C", "2026-12-15T10:02:00+00:00", "群聊消息", None, "", "active", "2026-12-15T10:02:00+00:00", 0, "[]", json.dumps({"tg_kind": "group"})),
        ("m4", "qq_group", "qq1", "QQ", "q1", "D", "2026-12-15T10:03:00+00:00", "QQ私域消息", None, "", "active", "2026-12-15T10:03:00+00:00", 0, "[]", "{}"),
        ("m5", "manual", "man", "Manual", "man1", "E", "2026-12-15T10:04:00+00:00", "本地笔记", None, "", "active", "2026-12-15T10:04:00+00:00", 0, "[]", "{}"),
    ]
    conn.executemany(
        "INSERT INTO raw_items (memory_id,source,channel_id,channel_name,message_id,author,timestamp,content,url,ocr_text,status,received_at,highlighted,media_json,extra_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        items,
    )
    conn.execute("INSERT INTO reviewed_items VALUES ('m1', '2026-12-15T10:05:00+00:00', 'reviewed')")
    conn.execute("INSERT INTO events VALUES ('ev1', '公开评测事件', 'sum', 0.9, 'bilibili', '2026-12-15T11:00:00+00:00', 'active')")
    conn.execute("INSERT INTO event_items VALUES ('ev1', 'm1')")
    conn.execute("INSERT INTO reports VALUES ('rep1', '2026-12-15', 'pm', '2026-12-15T20:00:00+00:00', 'body')")
    conn.execute("INSERT INTO report_events VALUES ('rep1', 'ev1', '2026-12-15T20:00:00+00:00')")
    conn.commit()
    conn.close()


def test_scope_mapping() -> None:
    assert map_v1_scope("qq_group", {}) == ArtifactScope.PRIVATE
    assert map_v1_scope("wechat_group", {}) == ArtifactScope.PRIVATE
    assert map_v1_scope("email", {}) == ArtifactScope.PRIVATE
    assert map_v1_scope("manual", {}) == ArtifactScope.LOCAL
    assert map_v1_scope("tg_group", {"tg_kind": "channel"}) == ArtifactScope.PUBLIC
    assert map_v1_scope("tg_group", {"tg_kind": "group"}) == ArtifactScope.PRIVATE
    assert map_v1_scope("tg_group", {}) == ArtifactScope.PRIVATE
    for pub in ("bilibili", "coolapk", "xiaoheihe", "xiaohongshu", "wechat_mp"):
        assert map_v1_scope(pub, {}) == ArtifactScope.PUBLIC


def test_incremental_cursor_and_revision_sweep(tmp_path: Path) -> None:
    db = tmp_path / "v1_radar.db"
    _create_v1_db(db)
    store = _FakeRadarStore()
    clock = _FakeClock(1_765_800_000_000)
    bridge = V1BridgeSource(db, clock=clock, radar_store=store)

    b1, c1 = bridge.fetch_batch(None, limit=2)
    assert [e.native_id for e in b1] == ["bv1", "t1"]
    assert b1[0].scope == ArtifactScope.PUBLIC
    assert b1[0].body is not None and b1[0].body.subtitles == ("字幕1",)
    assert b1[1].scope == ArtifactScope.PUBLIC
    for e in b1:
        store.add(e)

    b2, c2 = bridge.fetch_batch(c1, limit=2)
    assert [e.native_id for e in b2] == ["t2", "q1"]
    assert all(e.scope == ArtifactScope.PRIVATE for e in b2)
    for e in b2:
        store.add(e)

    b3, c3 = bridge.fetch_batch(c2, limit=2)
    assert [e.native_id for e in b3] == ["man1"]
    assert b3[0].scope == ArtifactScope.LOCAL
    for e in b3:
        store.add(e)

    b4, c4 = bridge.fetch_batch(c3, limit=2)
    assert b4 == ()
    assert c4 == c3

    # Update Bilibili extra_json & ocr_text in V1 DB; revision sweep must emit rev=2
    conn = sqlite3.connect(str(db))
    conn.execute(
        "UPDATE raw_items SET ocr_text = ?, extra_json = ? WHERE memory_id = 'm1'",
        (
            "补齐截图OCR",
            json.dumps({
                "title": "评测",
                "subtitle_text": "字幕1+字幕2",
                "hot_comments": [{"author": "u1", "text": "实测有用", "likes": 15}],
                "danmaku": ["真实", "补弹幕"],
            }),
        ),
    )
    conn.commit()
    conn.close()

    revs = bridge.sweep_revisions(since_ms=0, limit=50)
    assert len(revs) == 1
    assert revs[0].native_id == "bv1"
    assert revs[0].rev == 2
    assert revs[0].uid != b1[0].uid
    assert revs[0].body is not None
    assert "补齐截图OCR" in revs[0].body.ocr_texts


def test_hindsight_inspection_sanitized_and_missing_db(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        V1BridgeSource(tmp_path / "missing.db").fetch_batch(None)

    db = tmp_path / "v1_radar.db"
    _create_v1_db(db)
    inspector = V1HindsightInspectionAdapter(db)
    records = inspector.fetch_v1_hindsight_records(since_ms=0, limit=10)
    assert len(records) == 5
    by_id = {r["memory_id"]: r for r in records}
    m1 = by_id["m1"]
    assert m1["reviewed"] is True
    assert m1["event_ids"] == ["ev1"]
    assert m1["active_event_ids"] == ["ev1"]
    assert m1["report_ids"] == ["rep1"]
    assert m1["topic_hint"] == "公开评测事件"
    # Ensure private chat text is never returned
    assert "content" not in by_id["m4"]
    assert by_id["m4"]["content_len"] == len("QQ私域消息")
