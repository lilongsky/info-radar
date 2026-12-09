from __future__ import annotations

import base64
import fcntl
import json
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi.testclient import TestClient
from py_vapid import Vapid

from app import main as radar_app
from app.db import stable_id
from app.jobs import collect as collect_job
from app.jobs import digest as digest_job
from app.main import create_app
from app.memory.markdown_store import MarkdownStore, MemoryNoteTooLarge
from app.pipeline.analyze import Analysis, Analyzer
from app.pipeline.embed import gpu_slot
from app.pipeline.ingest import ingest
from app.push import webpush as push_module
from app.push.fallback_alert import overdue_sources, warn_if_overdue
from app.schemas import CollectedItem, IngestItem
from app.search import ProbeEvidence, probe as probe_module
from app.vector_store import VectorStore


def _vapid_priv_and_sub() -> tuple[str, dict]:
    v = Vapid()
    v.generate_keys()
    priv = base64.urlsafe_b64encode(
        v.private_key.private_numbers().private_value.to_bytes(32, "big")
    ).decode().rstrip("=")
    client_key = ec.generate_private_key(ec.SECP256R1())
    client_pub = client_key.public_key().public_bytes(
        serialization.Encoding.X962,
        serialization.PublicFormat.UncompressedPoint,
    )
    sub = {
        "endpoint": "https://web.push.apple.com/QRound6Test",
        "keys": {
            "p256dh": base64.urlsafe_b64encode(client_pub).decode().rstrip("="),
            "auth": base64.urlsafe_b64encode(b"0123456789abcdef").decode().rstrip("="),
        },
    }
    return priv, sub


@pytest.mark.parametrize("subject", ["", "http://127.0.0.1:8787", "radar.example.test"])
def test_webpush_handles_invalid_subject_without_raising_vapid_exception(settings, db, subject, monkeypatch):
    def unexpected_request(*args, **kwargs):
        pytest.fail("Invalid VAPID configuration reached the transport")

    monkeypatch.setattr(push_module.requests.Session, "request", unexpected_request)
    priv, sub = _vapid_priv_and_sub()
    db.execute(
        "INSERT INTO push_subscriptions VALUES (?,?,?,?)",
        (sub["endpoint"], json.dumps(sub), "2026-11-25T00:00:00+00:00", "owner@example.test"),
    )
    cfg = replace(settings, values={
        **settings.values,
        "VAPID_PRIVATE_KEY": priv,
        "VAPID_SUBJECT": subject,
        "PUBLIC_BASE_URL": "",
    })
    assert push_module.notify(cfg, db, "标题", "内容", actor="owner@example.test") == 0


def test_gpu_slot_creates_parent_and_waits_for_brief_contention(settings, tmp_path: Path):
    lock_path = tmp_path / "nested" / "locks" / "gpu.lock"
    cfg = replace(settings, values={**settings.values, "HEAVY_GPU_LOCK_FILE": str(lock_path)})
    with gpu_slot(cfg):
        assert lock_path.exists()

    holder = lock_path.open("a")
    fcntl.flock(holder, fcntl.LOCK_EX)
    try:
        with pytest.raises(BlockingIOError):
            with gpu_slot(cfg, wait_seconds=0):
                pass

        def release_soon():
            time.sleep(0.15)
            fcntl.flock(holder, fcntl.LOCK_UN)
            holder.close()

        worker = threading.Thread(target=release_soon)
        worker.start()
        acquired = False
        with gpu_slot(cfg, wait_seconds=2.0):
            acquired = True
        worker.join()
        assert acquired is True
    finally:
        if not holder.closed:
            holder.close()


def test_gpu_slot_shared_allows_concurrent_readers_and_yields_to_exclusive(settings, tmp_path: Path):
    lock_path = tmp_path / "gpu.lock"
    cfg = replace(settings, values={**settings.values, "HEAVY_GPU_LOCK_FILE": str(lock_path)})
    with gpu_slot(cfg, wait_seconds=0, shared=True):
        with gpu_slot(cfg, wait_seconds=0, shared=True):
            with pytest.raises(BlockingIOError):
                with gpu_slot(cfg, wait_seconds=0):
                    pass

    with gpu_slot(cfg, wait_seconds=0):
        with pytest.raises(BlockingIOError):
            with gpu_slot(cfg, wait_seconds=0, shared=True):
                pass


def test_reports_preserve_actor_feedback_beyond_latest_50_events(settings, db):
    oldest_id = stable_id("ev-r6", "0")
    for idx in range(60):
        eid = stable_id("ev-r6", str(idx))
        db.execute(
            "INSERT INTO events(memory_id,title,summary,score,sources,created_at,status) VALUES (?,?,?,?,?,?,?)",
            (eid, f"事件 {idx}", "摘要", 0.9, "[]", f"2026-11-25T00:{idx:02d}:00+00:00", "active"),
        )
    report_id = stable_id("rep-r6", "2026-11-25", "am")
    payload = {
        "headline": "早报",
        "events": [{"memory_id": oldest_id, "title": "事件 0", "summary": "摘要", "score": 0.9, "sources": []}],
    }
    db.execute(
        "INSERT INTO reports VALUES (?,?,?,?,?)",
        (report_id, "2026-11-25", "am", "2026-11-25T08:00:00+00:00", json.dumps(payload, ensure_ascii=False)),
    )
    cfg = replace(settings, values={**settings.values, "ALLOWED_TS_USERS": "owner@example.test,other@example.test"})
    with TestClient(create_app(cfg), base_url="https://radar.test") as client:
        headers = {
            "Tailscale-User-Login": "owner@example.test",
            "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        }
        assert client.post(
            "/api/feedback",
            headers=headers,
            json={"event_id": oldest_id, "vote": 1, "note": "保留历史反馈"},
        ).status_code == 200
        # Oldest event is outside the newest 50 returned by /api/events
        recent_ids = {row["memory_id"] for row in client.get("/api/events", headers=headers).json()}
        assert oldest_id not in recent_ids
        # Both /api/reports/latest and /api/reports/{id} include the actor's saved feedback
        latest_ev = client.get("/api/reports/latest", headers=headers).json()[0]["content"]["events"][0]
        single_ev = client.get(f"/api/reports/{report_id}", headers=headers).json()["content"]["events"][0]
        for ev in (latest_ev, single_ev):
            assert ev["vote"] == 1
            assert ev["note"] == "保留历史反馈"
        other = {**headers, "Tailscale-User-Login": "other@example.test"}
        other_ev = client.get(f"/api/reports/{report_id}", headers=other).json()["content"]["events"][0]
        assert other_ev["vote"] is None and other_ev["note"] is None


@pytest.mark.parametrize("live_meta", [
    {},
    {"consolidation": {"verification": {"consensus": ["固件已发布。"]}}},
    {"probe": {"probed_at": "2026-11-25T09:00:00+00:00", "counts": {"web": 1}}},
], ids=["no-live-analysis", "live-consolidation", "live-probe"])
def test_reports_clear_stale_snapshot_analysis_for_stored_events(settings, db, item, live_meta):
    [item_id] = db.ingest([(IngestItem.model_validate(item), "")])
    raw = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, raw, meta=live_meta)
    old_summary = {"channel_count": 2, "platform_count": 2, "platforms": ["manual", "qq_group"],
                   "merged_count": 1, "corroboration_bonus": 0.02}
    old_probe = {"probed_at": "2026-11-25T08:00:00+00:00", "counts": {"local_chat": 2}, "summary": "旧补充"}
    snapshot = {
        "memory_id": event_id, "title": "固件发布", "summary": "固件已发布。",
        "source_summary": old_summary, "merged_count": 1, "corroboration_bonus": 0.02,
        "has_probe": True, "probe_counts": old_probe["counts"], "probe_summary": old_probe["summary"],
        "meta_json": json.dumps({"probe": old_probe}),
        "meta": {"consolidation": {"merged_event_ids": ["absorbed"], "corroboration_bonus": 0.02}, "probe": old_probe},
    }
    report_id = stable_id("report", "2026-11-25", "am")
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        report_id, "2026-11-25", "am", "2026-11-25T08:00:00+00:00",
        json.dumps({"events": [snapshot, {**snapshot, "memory_id": "snapshot-only"}]}),
    ))

    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        response = client.get(f"/api/reports/{report_id}")

    assert response.status_code == 200
    live, historical = response.json()["content"]["events"]
    assert live["meta"] == live_meta
    assert live["source_summary"] == {
        "channel_count": 1, "platform_count": 1, "platforms": ["manual"],
        "merged_count": 0, "corroboration_bonus": 0.0, "spectrum": None,
    }
    live_probe = live_meta.get("probe", {})
    assert live["has_probe"] is bool(live_probe)
    assert live["probe_counts"] == live_probe.get("counts", {}) and live["probe_summary"] == ""
    assert historical["source_summary"] == {**old_summary, "spectrum": None}
    assert historical["meta"]["probe"] == old_probe
    assert historical["has_probe"] is True
    assert historical["probe_counts"] == old_probe["counts"] and historical["probe_summary"] == old_probe["summary"]


def test_reports_use_empty_live_sources(settings, db, digest_event):
    morning, event_id, build = digest_event
    [item] = db.event_items([event_id])[event_id]
    primary_url = "https://example.test/firmware/release"
    timestamp = (morning - timedelta(minutes=5)).astimezone(timezone.utc).isoformat()
    db.execute("UPDATE raw_items SET url=?,author=?,timestamp=? WHERE memory_id=?",
               (primary_url, "维护者", timestamp, item["memory_id"]))
    report_id = build(morning, "am")["report_id"]
    [report] = db.rows("SELECT content FROM reports WHERE memory_id=?", (report_id,))
    content = json.loads(report["content"])
    [snapshot] = content["events"]
    assert snapshot["primary_url"] == primary_url
    assert snapshot["channel_name"] == item["channel_name"]
    assert snapshot["timestamp"] == timestamp
    assert snapshot["source_summary"]["platform_count"] == snapshot["source_summary"]["channel_count"] == 1

    # Exercise legacy flattened counts alongside the digest's source summary.
    snapshot.update(platform_count=1, distinct_channels=1)
    content["events"].append({**snapshot, "memory_id": "snapshot-only"})
    db.execute("UPDATE reports SET content=? WHERE memory_id=?", (json.dumps(content), report_id))
    db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (event_id,))
    db.execute("DELETE FROM event_items WHERE event_id=?", (event_id,))
    detail = db.get_event_detail(event_id, "owner@example.test")
    assert detail is not None
    assert detail["sources"] == detail["items"] == []

    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        response = client.get("/api/reports/latest")

    assert response.status_code == 200
    [latest] = response.json()
    live, historical = latest["content"]["events"]
    assert live["sources"] == detail["sources"]
    assert live["source_summary"]["platform_count"] == live["source_summary"]["channel_count"] == 0
    assert live["source_summary"]["platforms"] == []
    assert live["source"] == live["channel_id"] == live["channel_name"] == ""
    assert live["author"] == live["up_name"] == ""
    assert live["source_label"] == "其他来源"
    assert live["primary_url"] is None
    assert live["timestamp"] == detail["created_at"]
    for key in ("sources", "source_summary", "source_label", "channel_name", "primary_url", "author"):
        assert historical[key] == snapshot[key]


def test_reports_recompute_video_and_discovery_fields_from_live_sources(settings, db, item):
    old_bvid, live_bvid = "BV1xx411c7mD", "BV1AB411c7de"
    old_url = f"https://www.bilibili.com/video/{old_bvid}/"
    live_url = f"https://www.bilibili.com/video/{live_bvid}/"
    video = CollectedItem.model_validate({**item, "source": "bilibili", "url": live_url, "extra": {}})
    [item_id] = db.ingest([(video, "")])
    raw = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, raw)
    [live_item] = db.event_items([event_id])[event_id]
    assert "bvid" not in live_item["extra"]

    snapshot = {
        "memory_id": event_id, "title": "固件发布", "source": "bilibili", "primary_url": old_url,
        "sources": [{"source": "bilibili", "url": old_url}],
        "video_meta": {"bvid": old_bvid, "duration": 120}, "up_mid": 123,
        "discovery_bucket": "popular", "discovery_reason": "旧视频的推荐依据",
        "recommendation_reason": "旧视频的推荐依据",
    }
    report_id = stable_id("report", "2026-11-25", "am")
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        report_id, "2026-11-25", "am", "2026-11-25T08:00:00+00:00", json.dumps({"events": [snapshot]}),
    ))
    path = f"/api/reports/{report_id}"
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        switched = client.get(path)
        db.execute("UPDATE events SET sources='[]' WHERE memory_id=?", (event_id,))
        db.execute("DELETE FROM event_items WHERE event_id=?", (event_id,))
        cleared = client.get(path)

    assert switched.status_code == cleared.status_code == 200
    [live] = switched.json()["content"]["events"]
    [empty] = cleared.json()["content"]["events"]
    assert live["primary_url"] == live_url
    assert live["video_meta"]["bvid"] == live_bvid and live["video_meta"]["duration"] == 0
    assert empty["sources"] == []
    assert empty["primary_url"] is None and empty["video_meta"] is None
    for event in (live, empty):
        assert event["up_mid"] is None
        assert event["discovery_bucket"] == event["discovery_reason"] == ""
        assert not event.get("recommendation_reason")


def test_overdue_sources_handles_naive_and_corrupt_timestamps_and_collect_survives_alert_error(
    settings, db, monkeypatch
):
    db.execute(
        "INSERT INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
        ("xiaoheihe", "naive_ch", "朴素时间戳", "2020-01-01T00:00:00", 12, None, None, None),
    )
    db.execute(
        "INSERT INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
        ("xiaoheihe", "bad_ch", "损坏时间戳", "not-a-timestamp", 12, None, None, None),
    )
    rows = {row["channel_id"]: row for row in overdue_sources(db)}
    assert rows["naive_ch"]["overdue"] is True
    assert rows["bad_ch"]["overdue"] is False

    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    indexed_called = []
    monkeypatch.setattr(collect_job, "warn_if_overdue", lambda *_args: (_ for _ in ()).throw(RuntimeError("boom")))
    monkeypatch.setattr(VectorStore, "ensure", lambda self: None)
    monkeypatch.setattr(VectorStore, "index_new_items", lambda self, _db: indexed_called.append("items") or 0)
    monkeypatch.setattr(VectorStore, "index_new_events", lambda self, _db: indexed_called.append("events") or 0)
    monkeypatch.setattr(VectorStore, "index_changed_memory", lambda self, _db, _n: indexed_called.append("memory") or 0)
    result = collect_job.run(enabled)
    assert result["indexed"] == 0
    assert indexed_called == ["items", "events", "memory"]


@pytest.mark.parametrize(("pending_count", "delivered", "notice"), [
    (0, True, None),
    (1, True, ("信息雷达采集超时", "采集源 1")),
    (3, True, ("信息雷达采集超时（3 个源）", "采集源 1、采集源 2、采集源 3")),
    (6, True, ("信息雷达采集超时（6 个源）", "采集源 1、采集源 2、采集源 3 等 6 个")),
    (6, False, ("信息雷达采集超时（6 个源）", "采集源 1、采集源 2、采集源 3 等 6 个")),
])
def test_overdue_notifications_aggregate_and_mark_only_after_delivery(settings, db, monkeypatch,
                                                                         pending_count, delivered, notice):
    overdue_stamp = "2020-01-01T00:00:00+00:00"
    alert_stamp = "2026-11-28T00:00:00+00:00"
    with db.connect() as connection:
        connection.executemany(
            "INSERT INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
            [("email", str(index), f"采集源 {index}", overdue_stamp, 2, None, None, None)
             for index in range(1, pending_count + 1)] + [
                ("email", "already-alerted", "已发告警", overdue_stamp, 2, None, None, overdue_stamp),
                ("qq_group", "quiet", "静默QQ群", overdue_stamp, None, None, None, None),
            ],
        )
    calls = []

    def notify(_settings, _db, title, body):
        calls.append((title, body))
        return delivered

    monkeypatch.setattr("app.push.fallback_alert.notify", notify)
    monkeypatch.setattr("app.push.fallback_alert.now", lambda: alert_stamp)
    assert warn_if_overdue(settings, db) == (pending_count if delivered else 0)
    assert calls == ([notice] if notice is not None else [])
    alerts = {row["channel_id"]: row["alert_at"] for row in db.rows("SELECT channel_id, alert_at FROM channel_watermarks")}
    assert alerts == {**{str(index): alert_stamp if delivered else None for index in range(1, pending_count + 1)},
                      "already-alerted": overdue_stamp, "quiet": None}
    if delivered:
        assert warn_if_overdue(settings, db) == 0
        assert calls == ([notice] if notice is not None else [])


def test_markdown_store_handles_bracket_title_crlf_and_null_source_ids(settings, db):
    notes = MarkdownStore(settings.memory, db)
    bracket_id = stable_id("r6-bracket")
    notes.write(bracket_id, "topics", "[]", "空括号标题", "正文内容")
    assert bracket_id in {note.memory_id for note in notes.indexed()}

    crlf_id = stable_id("r6-crlf")
    notes.write(crlf_id, "topics", "CRLF 笔记", "跨平台编辑", "正文保留")
    path = settings.memory / "topics" / f"{crlf_id}.md"
    raw = path.read_text(encoding="utf-8").replace("source_ids: []", "source_ids:").replace("status: active", "status:")
    path.write_bytes(raw.replace("\n", "\r\n").encode("utf-8"))
    loaded = notes.get(crlf_id)
    assert loaded is not None
    assert loaded.source_ids == ()
    assert loaded.status == "active"
    assert loaded.text == "正文保留"


@pytest.fixture
def digest_event(settings, db, item, monkeypatch):
    morning = datetime(2026, 11, 25, 8, tzinfo=digest_job.LOCAL_ZONE)
    stamp = morning.astimezone(timezone.utc).isoformat()
    db.ingest([(IngestItem.model_validate({**item, "timestamp": stamp}), "")])
    event_id = db.add_event("Mac mini 本地部署", "本地部署信息雷达", 0.9, db.rows("SELECT * FROM raw_items"))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (stamp, event_id))

    def build(moment, edition, *, reanalyze_recent=False):
        monkeypatch.setattr(digest_job, "now", lambda: moment.astimezone(timezone.utc).isoformat())
        return digest_job._digest(settings, db, moment, edition, reanalyze_recent=reanalyze_recent)

    return morning, event_id, build


def test_digest_does_not_repeat_the_morning_event_in_the_evening(db, digest_event):
    morning, event_id, build = digest_event
    am = build(morning, "am")
    pm = build(morning + timedelta(hours=14, minutes=30), "pm")

    assert (am["events"], pm["events"]) == (1, 0)
    assert db.rows("SELECT report_id,event_id FROM report_events") == [{
        "report_id": am["report_id"], "event_id": event_id,
    }]


def test_digest_rerun_keeps_its_own_event_and_replaces_delivery(db, digest_event):
    morning, event_id, build = digest_event
    first = build(morning, "am")
    later = morning + timedelta(minutes=1)
    assert build(later, "am") == first
    assert first["events"] == 1
    assert db.rows("SELECT * FROM report_events") == [{
        "report_id": first["report_id"], "event_id": event_id,
        "delivered_at": later.astimezone(timezone.utc).isoformat(),
    }]
    assert db.rows("SELECT memory_id FROM reports") == [{"memory_id": first["report_id"]}]
    assert build(morning + timedelta(hours=15, minutes=1), "am")["events"] == 0
    assert db.rows("SELECT * FROM report_events") == []


@pytest.mark.parametrize("reanalyze_recent", [False, True], ids=["updated", "reanalyzed"])
def test_digest_reincludes_delivered_events_after_analysis(db, digest_event, monkeypatch, reanalyze_recent):
    morning, event_id, build = digest_event
    assert build(morning, "am")["events"] == 1
    updated_ids = [] if reanalyze_recent else [event_id]
    monkeypatch.setattr(digest_job, "_analyze_pending", lambda *_: (updated_ids, "", ""))
    pm = build(morning + timedelta(hours=14, minutes=30), "pm", reanalyze_recent=reanalyze_recent)

    assert pm["events"] == 1
    assert db.rows("SELECT event_id FROM report_events WHERE report_id=?", (pm["report_id"],)) == [
        {"event_id": event_id},
    ]


def test_digest_saves_and_pushes_when_source_profile_refresh_is_locked(settings, db, digest_event, monkeypatch, caplog):
    morning, event_id, build = digest_event
    refresh = Mock(side_effect=sqlite3.OperationalError("database is locked"))
    notify = Mock()
    monkeypatch.setattr(digest_job, "ensure_source_profiles", refresh)
    monkeypatch.setattr(digest_job, "notify", notify)

    result = build(morning, "am")

    refresh.assert_called_once()
    assert "Digest source profile refresh deferred (OperationalError)" in caplog.text
    assert result["events"] == 1
    [row] = db.rows("SELECT content FROM reports WHERE memory_id=?", (result["report_id"],))
    assert [event["memory_id"] for event in json.loads(row["content"])["events"]] == [event_id]
    assert (settings.data / "reports" / f"{morning.date()}_am.md").is_file()
    notify.assert_called_once_with(settings, db, "信息雷达早报", "已整理 1 条信息。")


@pytest.mark.parametrize("failure", [None, "before-write", "after-write"], ids=["success", "failure", "partial-failure"])
def test_digest_active_search_refreshes_and_delivers_reports(settings, db, digest_event, monkeypatch, caplog, failure):
    morning, event_id, build = digest_event
    settings.values["ACTIVE_SEARCH_ENABLED"] = "true"
    reference = "# 兴趣宪法"
    story_link = {"topic_title": "部署专题", "delta": "新增部署说明。"}
    probe = {"probed_at": morning.isoformat(), "trigger": "auto", "counts": {"web": 2, "local_chat": 1},
             "summary": " \n已找到发布说明。\r\n\t补齐支持机型。 "}

    def link(*_args, **_kwargs):
        db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": story_link}), event_id))

    def active_search(config, database, notes, analyzer, reports, *, constitution):
        assert config is settings and database is db and notes.root == settings.memory.resolve()
        assert isinstance(analyzer, Analyzer) and constitution == reference
        [event] = reports
        assert event["memory_id"] == event_id and event["story_link"]["topic_title"] == story_link["topic_title"]
        assert event["meta"]["story_link"] == story_link
        if failure == "before-write":
            raise RuntimeError("search unavailable")
        database.execute("UPDATE events SET meta_json=? WHERE memory_id=?",
                         (json.dumps({"story_link": story_link, "probe": probe}), event_id))
        if failure == "after-write":
            raise RuntimeError("search stopped after persisting a probe")
        return {event_id: probe}

    search = Mock(side_effect=active_search)
    notify = Mock()
    monkeypatch.setattr(digest_job, "constitution", lambda _settings: reference)
    monkeypatch.setattr(digest_job, "link_events_to_topics", link)
    monkeypatch.setattr(digest_job, "probe_digest_events", search)
    monkeypatch.setattr(digest_job, "notify", notify)

    result = build(morning, "am")

    search.assert_called_once()
    notify.assert_called_once_with(settings, db, "信息雷达早报", "已整理 1 条信息。")
    assert ("Digest active search deferred (RuntimeError)" in caplog.text) is bool(failure)
    assert result["events"] == 1
    [report] = db.rows("SELECT content FROM reports WHERE memory_id=?", (result["report_id"],))
    [event] = json.loads(report["content"])["events"]
    saved_probe = probe if failure != "before-write" else None
    assert event["meta"].get("probe") == saved_probe
    assert event["has_probe"] is bool(saved_probe)
    assert event["probe_counts"] == (probe["counts"] if saved_probe else {})
    assert event["probe_summary"] == (probe["summary"].strip() if saved_probe else "")
    markdown = (settings.data / "reports" / f"{morning.date()}_am.md").read_text()
    assert "> 专题跟进：部署专题" in markdown
    probe_lines = [line for line in markdown.splitlines() if line.startswith("> 主动深挖补充：")]
    assert probe_lines == (["> 主动深挖补充：已找到发布说明。 补齐支持机型。"] if saved_probe else [])


@pytest.mark.parametrize("mode", ["disabled", "reanalyze", "empty"])
def test_digest_skips_active_search_when_inapplicable(settings, digest_event, monkeypatch, mode):
    morning, _event_id, build = digest_event
    settings.values["ACTIVE_SEARCH_ENABLED"] = "false" if mode == "disabled" else "true"
    if mode == "empty":
        settings.values["DIGEST_MAX_EVENTS"] = "0"
    search = Mock()
    monkeypatch.setattr(digest_job, "probe_digest_events", search)
    monkeypatch.setattr(digest_job, "_analyze_pending", lambda *_args: ([], "", ""))

    result = build(morning, "am", reanalyze_recent=mode == "reanalyze")

    assert result["events"] == (0 if mode == "empty" else 1)
    search.assert_not_called()


def test_digest_reanalysis_clears_stale_metadata_from_updated_events(settings, db, digest_event):
    morning, event_id, build = digest_event
    previous = morning.astimezone(timezone.utc) - timedelta(hours=20)
    meta = {
        "story_link": {"topic_title": "过时专题"},
        "consolidation": {"comparison": {"stances": [{"label": "旧观点"}]}},
        "probe": {"probed_at": previous.isoformat(), "summary": "过时探查结果。", "counts": {"web": 1}},
        "extension": {"retained": True},
    }
    older_event = db.add_event("历史报道", "此前更新。", 0.9, [], meta=meta)
    db.execute("UPDATE events SET created_at=?,meta_json=? WHERE memory_id=?",
               (previous.isoformat(), json.dumps(meta), event_id))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?",
               ((previous - timedelta(days=1)).isoformat(), older_event))

    result = build(morning, "am", reanalyze_recent=True)

    stored = {row["memory_id"]: json.loads(row["meta_json"]) for row in db.rows("SELECT memory_id,meta_json FROM events")}
    assert stored == {event_id: {"extension": meta["extension"]}, older_event: meta}
    [report] = db.rows("SELECT content FROM reports WHERE memory_id=?", (result["report_id"],))
    [event] = json.loads(report["content"])["events"]
    assert event["memory_id"] == event_id and event["story_link"] is None
    assert event["meta"] == stored[event_id]
    assert event["has_probe"] is False
    assert event["probe_counts"] == {} and event["probe_summary"] == ""
    markdown = (settings.data / "reports" / f"{morning.date()}_am.md").read_text()
    assert "过时专题" not in markdown
    assert meta["probe"]["summary"] not in markdown


def test_digest_reanalysis_preserves_metadata_for_events_excluded_by_sampling(settings, db, item, monkeypatch):
    moment = datetime(2026, 11, 25, 8, tzinfo=timezone.utc)
    db.ingest([
        (IngestItem.model_validate({
            **item, "message_id": f"post-{index}", "content": f"日报第 {index} 期更新说明。",
            "timestamp": moment - timedelta(minutes=index),
        }), "")
        for index in range(1, 17)
    ])
    meta = {"story_link": {"topic_title": "既有专题"}, "consolidation": {"verification": {"consensus": ["旧结论"]}}}
    event_ids = [
        db.add_event("旧标题", "旧摘要", 0.8, [row], meta=meta)
        for row in db.rows("SELECT * FROM raw_items ORDER BY timestamp DESC")
    ]
    stamp = moment.isoformat()
    db.execute("UPDATE events SET created_at=?", (stamp,))
    monkeypatch.setattr(digest_job, "now", lambda: stamp)
    config = replace(settings, values={**settings.values, "CONSOLIDATE_ENABLED": "false"})

    digest_job._digest(config, db, moment, "am", reanalyze_recent=True)

    saved = {row["memory_id"]: row for row in db.rows("SELECT memory_id,summary,meta_json FROM events")}
    assert len(saved) == len(event_ids) == 16
    untouched = saved[event_ids[15]]
    assert untouched["summary"] == "旧摘要" and json.loads(untouched["meta_json"]) == meta
    for event_id in event_ids[:15]:
        assert saved[event_id]["summary"] != "旧摘要"
        assert json.loads(saved[event_id]["meta_json"]) == {}


@pytest.mark.parametrize(("link_enabled", "reanalyze_recent", "link_fails"), [
    (True, False, False), (False, False, False), (True, True, False), (True, False, True),
], ids=["linked", "disabled", "reanalyze", "partial-failure"])
def test_digest_profiles_and_links_active_events(settings, db, digest_event, item, monkeypatch, caplog,
                                                link_enabled, reanalyze_recent, link_fails):
    morning, event_id, _build = digest_event
    moment = morning.astimezone(timezone.utc)
    stamp = moment.isoformat()
    [absorbed_item] = db.ingest([(IngestItem.model_validate({
        **item, "source": "coolapk", "channel_id": "firmware", "channel_name": "固件讨论", "timestamp": stamp,
    }), "")])
    absorbed_id = db.add_event("待整合", "重复报道", 0.8,
                               db.rows("SELECT * FROM raw_items WHERE memory_id=?", (absorbed_item,)))
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (stamp, absorbed_id))
    # The initial window has a legacy source without its channel ID. Report hydration restores it.
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": item["source"], "channel_name": item["channel_name"], "timestamp": stamp},
    ]), event_id))
    story_link = {
        "topic_id": stable_id("topic", "digest-test"), "topic_slug": "digest-test", "topic_title": "部署专题",
        "prev_context": "已经测试本地部署。", "delta": "新增部署说明。", "shift": "进入使用阶段",
    }
    calls = []
    ensure_profiles = digest_job.ensure_source_profiles

    def consolidate(_settings, database, _analyzer, events, _reference):
        calls.append("consolidate")
        assert {event["memory_id"] for event in events} == {event_id, absorbed_id}
        database.execute("UPDATE events SET status='merged',merged_into=? WHERE memory_id=?", (event_id, absorbed_id))

    def ensure(database, sources):
        calls.append("profiles")
        profiles = ensure_profiles(database, sources)
        assert set(profiles) == {(item["source"], item["channel_id"]), ("coolapk", "firmware")}

    def link(_settings, database, notes, _analyzer, events, _reference, *, vector_store, moment):
        calls.append("link")
        assert database is db and notes.root == settings.memory.resolve()
        assert vector_store is None
        assert moment == morning.astimezone(timezone.utc)
        assert [event["memory_id"] for event in events] == [event_id]
        assert len(database.rows("SELECT source FROM source_profiles")) == 2
        database.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": story_link}), event_id))
        if link_fails:
            raise RuntimeError("topic linking stopped after the first update")

    monkeypatch.setattr(digest_job, "_analyze_pending", lambda *_args: ([], "", ""))
    monkeypatch.setattr(digest_job, "consolidate_events", consolidate)
    monkeypatch.setattr(digest_job, "ensure_source_profiles", ensure)
    monkeypatch.setattr(digest_job, "link_events_to_topics", link)
    monkeypatch.setattr(digest_job, "now", lambda: stamp)
    if not link_enabled:
        settings = replace(settings, values={**settings.values, "TOPIC_LINK_ENABLED": "false"})

    result = digest_job._digest(settings, db, morning, "am", reanalyze_recent=reanalyze_recent)

    linked = link_enabled and not reanalyze_recent
    assert calls == ["consolidate", "profiles"] + (["link"] if linked else [])
    assert result["events"] == 1
    assert ("Digest topic linking deferred (RuntimeError)" in caplog.text) is link_fails
    [report] = db.rows("SELECT content FROM reports WHERE memory_id=?", (result["report_id"],))
    [event] = json.loads(report["content"])["events"]
    assert event["story_link"] == (story_link if linked else None)
    markdown = (settings.data / "reports" / f"{morning.date()}_am.md").read_text()
    assert ("> 专题跟进：部署专题" in markdown) is linked


@pytest.mark.parametrize("mode", ["enabled", "disabled", "invalid-prefix"])
def test_digest_passes_optional_vector_store_to_topic_linker(settings, db, digest_event, monkeypatch, caplog, mode):
    morning, _, _ = digest_event
    values = {**settings.values, "MEMORY_VECTOR_ENABLED": str(mode != "disabled").lower()}
    if mode == "invalid-prefix":
        values["QDRANT_COLLECTION_PREFIX"] = "invalid"
    config = replace(settings, values=values)
    construct = Mock(side_effect=VectorStore)
    link = Mock()
    indexed = []
    monkeypatch.setattr(digest_job, "VectorStore", construct)
    monkeypatch.setattr(digest_job, "link_events_to_topics", link)
    monkeypatch.setattr(digest_job, "now", lambda: morning.astimezone(timezone.utc).isoformat())
    monkeypatch.setattr(VectorStore, "ensure", lambda self: indexed.append(self))
    monkeypatch.setattr(VectorStore, "index_new_events", lambda self, _db: 0)
    monkeypatch.setattr(VectorStore, "index_changed_memory", lambda self, _db, _notes: 0)

    assert digest_job._digest(config, db, morning, "am")["events"] == 1

    assert construct.call_count == int(mode != "disabled")
    assert ("Digest vector store unavailable (ValueError)" in caplog.text) is (mode == "invalid-prefix")
    link.assert_called_once()
    vector_store = link.call_args.kwargs["vector_store"]
    if mode == "enabled":
        assert isinstance(vector_store, VectorStore)
        assert indexed == [vector_store]
    else:
        assert vector_store is None and indexed == []


def test_report_card_and_markdown_include_topic_and_analysis():
    story_link = {"topic_id": "topic-1", "topic_slug": "firmware", "topic_title": "固件跟进", "prev_context": "公测开始。",
                  "delta": "新增待机模式。", "shift": "开始正式推送", "related_event_ids": ["previous"]}
    meta = {"story_link": story_link, "consolidation": {
        "verification": {"conflicts": [{"point": "推送批次"}, {"point": "支持机型"}]},
        "comparison": {"stances": [{"label": "实测"}]},
        "perspectives": [{"source": "coolapk"}, {"source": "qq_group"}],
    }}
    event = digest_job.hydrate_report_event({
        "memory_id": "firmware-launch", "source": "coolapk", "title": "新版固件", "summary": "固件已发布。",
        "key_points": ["开始推送。"], "meta_json": json.dumps(meta),
    }, [])
    assert event["story_link"] == {key: value for key, value in story_link.items() if key != "related_event_ids"}
    assert event["meta"] == meta
    assert event["has_verification"] and event["has_comparison"]
    assert event["conflict_count"] == event["perspectives_count"] == 2

    overview = {"highlights": [], "by_source": [{"source": "coolapk", "label": "酷安", "count": 1, "summary": "固件消息"}]}
    markdown = digest_job._report_markdown("2026-11-25", "早报", overview, {"coolapk": [event]})
    assert "> 专题跟进：固件跟进" in markdown
    assert "> 今日增量：新增待机模式。" in markdown
    assert "> 风向变化：开始正式推送" in markdown
    assert "> 交叉核验：存在 2 处信源表述分歧（详见 Web 端多源研判）" in markdown
    duplicate = {**event, "story_link": {**event["story_link"], "delta": " 固件已发布！ "}, "conflict_count": 0}
    markdown = digest_job._report_markdown("2026-11-25", "早报", overview, {"coolapk": [duplicate]})
    assert "> 专题跟进：固件跟进" in markdown
    assert "> 风向变化：开始正式推送" in markdown
    assert "今日增量" not in markdown and "交叉核验" not in markdown

    legacy = digest_job.hydrate_report_event({"memory_id": "legacy", "meta_json": "invalid"}, [])
    assert legacy["story_link"] is None and legacy["meta"] == {}
    assert not legacy["has_verification"] and not legacy["has_comparison"]
    assert legacy["conflict_count"] == legacy["perspectives_count"] == 0


def test_event_detail_includes_analysis_and_persisted_or_default_channel_profiles(db, item):
    [item_id] = db.ingest([(IngestItem.model_validate(item), "")])
    raw = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    verification = {"consensus": ["固件已发布。"]}
    comparison = {"platform_diffs": [{"platform": "QQ", "focus": "主要关注发布时间。", "tone": "快报"}]}
    perspectives = [{"source": "qq_group", "channel_id": item["channel_id"], "summary": "固件已发布。"}]
    story_link = {"topic_id": "topic-1", "topic_title": "固件跟进", "related_event_ids": ["prev"]}
    meta = {"consolidation": {"verification": verification, "comparison": comparison, "perspectives": perspectives},
            "story_link": story_link}
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, raw, ("开始推送。",), meta=meta)
    source = {"source": "qq_group", "channel_id": item["channel_id"], "channel_name": "发布快报"}
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {**source, "url": "https://example.test/first"}, {**source, "url": "https://example.test/second"},
    ]), event_id))
    db.execute("""
        INSERT INTO source_profiles(source,channel_id,channel_name,tags_json,spectrum_json,source_kind,notes,updated_at)
        VALUES (?,?,?,?,?,?,?,?)
        """, (source["source"], source["channel_id"], source["channel_name"], json.dumps(["首发"]),
              json.dumps({"role": "官方公告"}), "manual", "有人工审核", item["timestamp"]))

    detail = db.get_event_detail(event_id, "owner@example.test")

    assert detail["meta"] == meta
    assert detail["verification"] == verification and detail["comparison"] == comparison
    assert detail["story_link"] == story_link and detail["perspectives"] == perspectives
    assert detail["key_points"] == ["开始推送。"] and detail["items"][0]["memory_id"] == item_id
    assert len(detail["sources"]) == 3
    assert detail["source_profiles"] == [
        {**source, "role": "官方公告", "tags": ["首发"], "source_kind": "manual", "notes": "有人工审核"},
        {"source": "manual", "channel_id": item["channel_id"], "channel_name": item["channel_name"], "role": "手动投喂",
         "tags": ["高优关注"], "source_kind": "auto", "notes": ""},
    ]
    assert len(db.rows("SELECT channel_id FROM source_profiles")) == 1


def test_resolving_email_action_preserves_concurrently_committed_probe(settings, db, monkeypatch):
    event_id = db.add_event("固件更新提醒", "待确认发布进度。", 0.9, [], meta={"email": {"category": "A"}})
    probe = {"probed_at": "2026-11-25T09:00:00+00:00", "trigger": "manual", "summary": "已确认发布进度。"}
    write_attempt = threading.Event()
    original_connect = radar_app.Database.connect

    def observe_write(sql):
        if sql == "BEGIN IMMEDIATE" or sql.startswith("UPDATE events "):
            write_attempt.set()

    @contextmanager
    def trace_resolver(database):
        with original_connect(database) as connection:
            if database is not db:
                connection.set_trace_callback(observe_write)
            yield connection

    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client, ThreadPoolExecutor(max_workers=1) as workers:
        monkeypatch.setattr(radar_app.Database, "connect", trace_resolver)
        # Commit the probe while the resolver is trying to write on its own connection.
        with db.transaction():
            db.execute("UPDATE events SET meta_json=json_set(meta_json, '$.probe', json(?)) WHERE memory_id=?",
                       (json.dumps(probe), event_id))
            action = workers.submit(client.post, f"/api/email/actions/{event_id}/resolve", json={"resolved": True})
            assert write_attempt.wait(timeout=5)
        response = action.result(timeout=5)

    assert response.status_code == 200
    [row] = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (event_id,))
    meta = json.loads(row["meta_json"])
    assert meta["email"]["resolved"] is True
    assert meta["probe"] == probe


def test_event_probe_requires_auth_and_same_origin_and_rejects_missing_events(settings, db, monkeypatch):
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, [])
    merged_id = db.add_event("待合并", "重复报道。", 0.8, [], event_key="merged")
    db.execute("UPDATE events SET status='merged',merged_into=? WHERE memory_id=?", (event_id, merged_id))

    def remove_event_while_probing(*_args, **_kwargs):
        db.execute("DELETE FROM events WHERE memory_id=?", (event_id,))

    probe = Mock(side_effect=remove_event_while_probing)
    monkeypatch.setattr(radar_app, "probe_event", probe)
    path = f"/api/events/{event_id}/probe"
    auth = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}
    action = {**auth, "X-Radar-Request": "1"}

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        response = client.post(path, headers={"X-Radar-Token": auth["X-Radar-Token"], "X-Radar-Request": "1"})
        assert response.status_code == 403 and response.json() == {"detail": "Tailscale identity required"}
        response = client.post(path, headers={"Tailscale-User-Login": auth["Tailscale-User-Login"], "X-Radar-Request": "1"})
        assert response.status_code == 401 and response.json() == {"detail": "Access token required"}
        for headers in (auth, {**action, "X-Radar-Request": "0"}, {**action, "Origin": "https://other.test"}):
            response = client.post(path, headers=headers)
            assert response.status_code == 403
            assert response.json() == {"detail": "Same-origin application request required"}
        for target in ("unknown", merged_id):
            response = client.post(f"/api/events/{target}/probe", headers=action)
            assert response.status_code == 404 and response.json() == {"detail": "Event does not exist"}
        probe.assert_not_called()

        response = client.post(path, headers=action)
        assert response.status_code == 404 and response.json() == {"detail": "Event does not exist"}

    probe.assert_called_once()


def test_event_probe_persists_results_and_returns_enriched_detail(settings, db, item, monkeypatch):
    video = CollectedItem.model_validate({
        **item, "source": "bilibili", "url": "https://www.bilibili.com/video/BV1AB411c7de/",
        "extra": {"owner": {"name": "测试 UP 主"}, "hot_comments": [{"text": "已经推送", "like": 5}]},
    })
    [item_id] = db.ingest([(video, "")])
    raw = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    story_link = {"topic_id": "firmware", "topic_title": "固件跟进"}
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, raw, meta={"story_link": story_link})
    settings.values["ACTIVE_SEARCH_ENABLED"] = "false"
    reference = "# 兴趣宪法"
    hit = ProbeEvidence("web_brave", "brave", title="固件发布说明", url="https://example.test/firmware")
    probe = Mock(wraps=probe_module.probe_event)
    monkeypatch.setattr(radar_app, "constitution", lambda _settings: reference)
    monkeypatch.setattr(radar_app, "probe_event", probe)
    monkeypatch.setattr(probe_module.WebSearchRouter, "search", Mock(return_value=[hit]))
    path = f"/api/events/{event_id}"

    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client:
        before = client.get(path)
        assert before.status_code == 200 and before.json()["probe"] is None
        response = client.post(f"{path}/probe", headers={"Origin": "https://radar.test"})
        after = client.get(path)

    probe.assert_called_once()
    args, kwargs = probe.call_args
    assert args[0] is settings and args[1].path == db.path and args[2].root == settings.memory.resolve()
    assert isinstance(args[3], Analyzer) and args[4] == event_id
    assert kwargs == {"trigger": "manual", "constitution": reference}
    assert response.status_code == after.status_code == 200
    body = response.json()
    assert body["ok"] is True and body["event_id"] == event_id
    detail = body["detail"]
    assert detail == after.json() and detail["story_link"] == story_link
    assert body["probe"] == detail["probe"] == detail["meta"]["probe"]
    assert body["probe"]["trigger"] == "manual" and body["probe"]["counts"]["web"] == 1
    assert body["probe"]["web_sources"][0]["url"] == hit.url
    [entry] = detail["items"]
    assert entry["memory_id"] == item_id and entry["source_label"] == "B站"
    assert entry["extra"]["author"] == "测试 UP 主"
    assert entry["extra"]["hot_comments"] == [{"text": "已经推送", "author": "", "likes": 5}]


@pytest.mark.parametrize("intervening_auto_probe", [False, True], ids=["cleared", "auto-probed"])
def test_event_probe_returns_updated_detail_when_reanalysis_discards_probe(
    settings, db, item, monkeypatch, intervening_auto_probe,
):
    bvid = "BV1AB411c7de"
    video = CollectedItem.model_validate({**item, "source": "bilibili", "url": f"https://www.bilibili.com/video/{bvid}/"})
    [item_id] = db.ingest([(video, "")])
    raw = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, raw)
    title, summary, key_points = "固件分批推送", "首批仅覆盖部分设备。", ["更新范围有限"]
    live_probe = None

    def reanalyze_during_search(_router, _queries, *, deep):
        nonlocal live_probe
        if not deep:
            return [ProbeEvidence("web_brave", "brave", title="首批推送公告", url="https://example.test/release")]
        db.update_event(event_id, title, summary, 0.75, raw, key_points=key_points)
        if intervening_auto_probe:
            live_probe = probe_module.probe_event(settings, db, None, None, event_id, trigger="auto")
            assert live_probe["trigger"] == "auto" and live_probe["counts"]["web"] == 1
        return []

    monkeypatch.setattr(probe_module.WebSearchRouter, "search", reanalyze_during_search)
    path = f"/api/events/{event_id}"
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client:
        response = client.post(f"{path}/probe")
        current = client.get(path)

    assert response.status_code == current.status_code == 200
    detail = current.json()
    assert response.json() == {"ok": True, "event_id": event_id, "probe": live_probe, "detail": detail, "stale": True}
    assert (detail["title"], detail["summary"], detail["key_points"]) == (title, summary, key_points)
    assert detail["probe"] == live_probe
    [entry] = detail["items"]
    assert entry["memory_id"] == item_id and entry["source_label"] == "B站"
    assert entry["extra"]["bvid"] == bvid


@pytest.mark.parametrize("current_probe", [None, {"trigger": "auto", "summary": "新一轮补查"}],
                         ids=["cleared", "superseded"])
def test_event_probe_returns_live_probe_when_commit_changes_before_detail_read(
    settings, db, monkeypatch, current_probe,
):
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, [])

    def probe_then_update(*args, **kwargs):
        committed = probe_module.probe_event(*args, **kwargs)
        assert committed is not None
        assert db.get_event_detail(event_id, "owner@example.test")["meta"]["probe"] == committed
        if current_probe is None:
            db.execute("UPDATE events SET meta_json=json_remove(meta_json,'$.probe') WHERE memory_id=?", (event_id,))
        else:
            db.execute("UPDATE events SET meta_json=json_set(meta_json,'$.probe',json(?)) WHERE memory_id=?",
                       (json.dumps(current_probe), event_id))
        return committed

    monkeypatch.setattr(radar_app, "probe_event", probe_then_update)
    monkeypatch.setattr(probe_module.WebSearchRouter, "search", Mock(return_value=[]))
    path = f"/api/events/{event_id}"
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client:
        response = client.post(f"{path}/probe")
        current = client.get(path)

    assert response.status_code == current.status_code == 200
    detail = current.json()
    assert detail["probe"] == current_probe
    assert response.json() == {"ok": True, "event_id": event_id, "probe": current_probe, "detail": detail, "stale": True}


def test_event_probe_serializes_only_requests_for_the_same_event(settings, db, monkeypatch):
    event_id = db.add_event("固件发布", "固件已发布。", 0.9, [])
    other_id = db.add_event("另一事件", "独立报道。", 0.9, [], event_key="independent")
    first_started = threading.Event()
    release_first = threading.Event()
    second_authenticated = threading.Event()
    second_started = threading.Event()
    require_pwa = radar_app.require_pwa

    def authenticate(request, config, *, action_header):
        actor = require_pwa(request, config, action_header=action_header)
        if request.headers.get("X-Test-Probe") == "second":
            second_authenticated.set()
        return actor

    def save_probe(_config, database, _notes, _analyzer, target, *, trigger, constitution):
        if target != event_id:
            summary = "独立补查"
        elif not first_started.is_set():
            summary = "第一次补查"
            first_started.set()
            assert release_first.wait(timeout=10)
        else:
            summary = "第二次补查"
            second_started.set()
        probe = {"probed_at": "2026-11-25T08:00:00+00:00", "trigger": trigger, "summary": summary}
        database.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"probe": probe}), target))
        return probe

    monkeypatch.setattr(radar_app, "require_pwa", authenticate)
    monkeypatch.setattr(radar_app, "probe_event", save_probe)
    path = f"/api/events/{event_id}/probe"
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client, ThreadPoolExecutor(max_workers=3) as workers:
        first = workers.submit(client.post, path)
        try:
            assert first_started.wait(timeout=5)
            second = workers.submit(client.post, path, headers={"X-Test-Probe": "second"})
            assert second_authenticated.wait(timeout=5)
            other = workers.submit(client.post, f"/api/events/{other_id}/probe").result(timeout=5)
            assert other.status_code == 200 and other.json()["probe"]["summary"] == "独立补查"
            assert not second_started.wait(timeout=0.2)
        finally:
            release_first.set()
        responses = [first.result(timeout=5), second.result(timeout=5)]

    assert second_started.is_set()
    for response, summary in zip(responses, ("第一次补查", "第二次补查"), strict=True):
        assert response.status_code == 200
        body = response.json()
        assert body["probe"] == body["detail"]["probe"] and body["probe"]["summary"] == summary


def test_topic_events_match_links_and_references_in_reverse_chronological_order(db):
    topic_id, slug = stable_id("topic", "firmware"), "firmware"
    older, newest = "2026-11-24T08:00:00+00:00", "2026-11-25T08:00:00+00:00"
    sources = [{"source": "coolapk", "channel_id": "firmware"}]
    link_by_id = {"topic_id": topic_id, "delta": "新增待机模式。"}
    entries = [
        ("c-slug", newest, "active", {"story_link": {"topic_slug": slug}}),
        ("b-id", older, "active", {"story_link": link_by_id}),
        ("a-reference", older, "active", "invalid"),
        ("a-archived", newest, "archived", {"story_link": link_by_id}),
        ("a-merged", newest, "merged", {"story_link": link_by_id}),
        ("a-email", newest, "active", {"story_link": link_by_id, "email": {"category": "A"}}),
        ("a-unrelated", newest, "active", {"story_link": {"topic_id": "different"}}),
    ]
    with db.connect() as conn:
        conn.executemany("""
            INSERT INTO events(memory_id,title,summary,score,sources,created_at,status,meta_json) VALUES (?,?,?,?,?,?,?,?)
            """, [(key, key, "摘要。", 0.9, "invalid" if key == "a-reference" else json.dumps(sources), stamp, status,
                   json.dumps(meta) if isinstance(meta, dict) else meta) for key, stamp, status, meta in entries])

    refs = ("a-reference", "b-id", "a-archived", "a-merged", "a-email")
    timeline = db.get_topic_events(topic_id, slug=slug, source_ids=refs)

    assert [row["memory_id"] for row in timeline] == ["c-slug", "a-reference", "b-id"]
    assert timeline[0]["story_link"] == {"topic_slug": slug}
    assert timeline[1]["sources"] == [] and timeline[1]["story_link"] is None
    assert timeline[2] == {"memory_id": "b-id", "title": "b-id", "summary": "摘要。", "score": 0.9,
                           "created_at": older, "sources": sources, "story_link": link_by_id}
    assert db.get_topic_events(topic_id, slug=slug, source_ids=refs, limit=2) == timeline[:2]
    assert db.get_topic_events(topic_id) == timeline[-1:]


def test_topic_api_reads_timeline_pins_and_saves_manual_remarks(settings, db):
    topic_id = stable_id("topic", "firmware")
    link = {"topic_id": topic_id, "delta": "新增待机模式。"}
    event_id = db.add_event("固件发布", "新增待机模式。", 0.9, [], meta={"story_link": link})
    wiki = "## 现状与定性\n\n固件已发布。"
    MarkdownStore(settings.memory, db).write(
        topic_id, "topics", "固件更新", "", wiki + "\n\n## 手动备注\n\n关注稳定性。",
        (event_id,), status="archived", slug="firmware",
    )
    note_path = f"/api/memory/notes/{topic_id}"
    topic_path = "/api/topics/firmware"
    action = {"X-Radar-Request": "1", "Origin": "https://radar.test"}
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        response = client.get(topic_path)
        assert response.status_code == 200
        topic = response.json()
        assert client.get(f"/api/topics/{topic_id}").json() == topic
        assert topic["status"] == "archived" and topic["pinned"] is False
        assert topic["event_count"] == 1
        [event] = topic["events"]
        assert event["memory_id"] == event_id and event["story_link"] == link

        assert client.put(f"{topic_path}/pin", json={"pinned": True}).status_code == 403
        response = client.put(f"{topic_path}/pin", json={"pinned": True}, headers=action)
        assert response.status_code == 200
        assert response.json() == {"ok": True, "memory_id": topic_id, "pinned": True}
        topic = client.get(topic_path).json()
        assert topic["status"] == "active" and topic["pinned"] is True

        response = client.put(note_path, json={"text": "跟进下一次推送。", "manual_only": True}, headers=action)
        assert response.status_code == 200
        note = response.json()
        assert note["wiki_text"] == wiki and note["manual_note"] == "跟进下一次推送。"
        assert client.get(note_path).json() == note
        assert client.get(topic_path).json()["text"] == note["text"]


def test_pin_topic_returns_413_for_oversized_memory_note(settings, db, monkeypatch):
    topic_id = stable_id("topic", "firmware")
    MarkdownStore(settings.memory, db).write(topic_id, "topics", "固件更新", "", "固件更新记录。")
    message = "Memory note exceeds the 128,000-byte limit"
    pin = Mock(side_effect=MemoryNoteTooLarge(message))
    monkeypatch.setattr(MarkdownStore, "set_topic_pinned", pin)
    with TestClient(create_app(settings), base_url="https://radar.test", raise_server_exceptions=False, headers={
        "Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
        "X-Radar-Request": "1",
    }) as client:
        response = client.put(f"/api/topics/{topic_id}/pin", json={"pinned": True})

    pin.assert_called_once_with(topic_id, True)
    assert response.status_code == 413
    assert response.json() == {"detail": message}


def test_initialize_backfills_legacy_report_events(db, digest_event):
    morning, event_id, build = digest_event
    day = str(morning.date())
    report_id = stable_id("report", day, "am")
    stamp = morning.astimezone(timezone.utc).isoformat()
    content = json.dumps({"events": [{"memory_id": event_id}]})
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (report_id, day, "am", stamp, content))

    db.initialize()
    db.initialize()
    assert db.rows("SELECT * FROM report_events") == [{
        "report_id": report_id, "event_id": event_id, "delivered_at": stamp,
    }]
    assert build(morning + timedelta(hours=14, minutes=30), "pm")["events"] == 0


def test_digest_syncs_changed_memory_vectors_after_entities(settings, db, item, monkeypatch):
    ingest([IngestItem.model_validate({**item, "timestamp": datetime.now(timezone.utc).isoformat()})], settings, db)
    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    calls = []
    def failed_notice(*_args):
        raise RuntimeError("notification backend unavailable")

    monkeypatch.setattr(digest_job, "notify", failed_notice)
    monkeypatch.setattr(
        digest_job.Analyzer,
        "analyze_batch",
        lambda self, groups, ref="": [Analysis("测试事件", "包含实体摘要", 0.9, ("Mac mini",)) for _ in groups],
    )
    monkeypatch.setattr(VectorStore, "ensure", lambda self: calls.append("ensure"))
    monkeypatch.setattr(VectorStore, "index_new_events", lambda self, _db: calls.append("events") or 1)
    monkeypatch.setattr(VectorStore, "index_changed_memory", lambda self, _db, _notes: calls.append("memory") or 1)
    result = digest_job.run(enabled, edition="am")
    assert result["events"] == 1
    assert calls == ["ensure", "events", "memory"]
    assert db.rows("SELECT name FROM entities")[0]["name"] == "Mac mini"


def test_pwa_gzip_compression_and_static_etag_304(settings):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        health = client.get("/health", headers={"Accept-Encoding": "gzip"})
        assert health.status_code == 200
        assert "content-encoding" not in health.headers

        for path in ("/", "/app.js"):
            first = client.get(path, headers={"Accept-Encoding": "gzip"})
            assert first.status_code == 200
            assert first.headers.get("content-encoding") == "gzip"
            assert first.headers.get("cache-control") == "no-cache"
            etag = first.headers.get("etag")
            assert etag and etag.startswith('W/"')

            cached = client.get(path, headers={"If-None-Match": etag, "Accept-Encoding": "gzip"})
            assert cached.status_code == 304
            assert cached.content == b""
            assert cached.headers.get("etag") == etag
            assert cached.headers.get("cache-control") == "no-cache"


def test_latest_reports_stubs_historical_editions_and_hydrates_on_demand(settings, db, item):
    moment = datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
    auth_headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}
    created_reports = []
    for idx in range(3):
        stamp = (moment + timedelta(hours=12 * idx)).isoformat()
        day = (moment + timedelta(hours=12 * idx)).date().isoformat()
        edition = "am" if idx % 2 == 0 else "pm"
        [raw_id] = db.ingest([(IngestItem.model_validate({
            **item, "message_id": f"m-{idx}", "content": f"第 {idx} 期正式事件。", "timestamp": stamp,
        }), "")])
        ev_id = db.add_event(f"事件标题-{idx}", f"事件摘要-{idx}", 0.9, db.rows("SELECT * FROM raw_items WHERE memory_id=?", (raw_id,)))
        db.execute("UPDATE events SET created_at=? WHERE memory_id=?", (stamp, ev_id))
        rep_id = stable_id("report", day, edition)
        content = {"headline": f"日报-{idx}", "llm_enabled": True, "overview": {"highlights": [f"要点-{idx}"]}, "events": [{"memory_id": ev_id}]}
        db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (rep_id, day, edition, stamp, json.dumps(content, ensure_ascii=False)))
        created_reports.append((rep_id, ev_id))

    with TestClient(create_app(settings), base_url="https://radar.test", headers=auth_headers) as client:
        assert client.post(
            "/api/feedback",
            headers={**auth_headers, "X-Radar-Request": "1"},
            json={"event_id": created_reports[0][1], "vote": 1, "note": "历史反馈备注"},
        ).status_code == 200
        res = client.get("/api/reports/latest?full_limit=1", headers={"Accept-Encoding": "gzip"})
        assert res.status_code == 200
        assert res.headers.get("content-encoding") == "gzip"
        rows = res.json()
        assert len(rows) == 3
        assert "summary_only" not in rows[0]
        assert rows[0]["content"]["events"][0]["memory_id"] == created_reports[2][1]
        for older_row in rows[1:]:
            assert older_row["summary_only"] is True
            assert older_row["event_count"] == 1
            assert older_row["content"]["events"] == []
            assert older_row["content"]["overview"] == {}

        oldest_id, oldest_ev_id = created_reports[0]
        detail_res = client.get(f"/api/reports/{oldest_id}")
        assert detail_res.status_code == 200
        detail = detail_res.json()
        assert "summary_only" not in detail
        assert detail["content"]["events"][0]["memory_id"] == oldest_ev_id
        assert detail["content"]["events"][0]["vote"] == 1
        assert detail["content"]["events"][0]["note"] == "历史反馈备注"

        all_full = client.get("/api/reports/latest").json()
        assert all("summary_only" not in r and len(r["content"]["events"]) == 1 for r in all_full)
        all_full_explicit = client.get("/api/reports/latest?full_limit=3").json()
        assert all("summary_only" not in r and len(r["content"]["events"]) == 1 for r in all_full_explicit)


def test_blocking_email_sender_during_summarize_excludes_email_actions(settings, db, monkeypatch):
    moment = datetime.now(timezone.utc)
    [raw_id] = db.ingest([(IngestItem.model_validate({
        "source": "email", "channel_id": "mail@example.test", "channel_name": "Mail",
        "message_id": "mail-action-1", "timestamp": moment - timedelta(minutes=5),
        "content": "事务邮件待办。请处理账单。",
    }), "")])
    [raw_row] = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (raw_id,))
    db.add_event("待办1", "摘要1。", 0.90, [raw_row],
                 meta={"email": {"category": "A", "resolved": False, "urgency": "high", "action_required": True}})
    monkeypatch.setattr(Analyzer, "analyze_batch", lambda *_a, **_kw: [])
    monkeypatch.setattr(digest_job, "map_chat_batches", lambda *_a, **_kw: ([], set(), set()))

    def block_during_summarize(_self, grouped, _ref):
        db.blacklist_channel("email", "mail@example.test", "Mail")
        return digest_job.local_report_overview(grouped)

    monkeypatch.setattr(Analyzer, "summarize_report", block_during_summarize)
    cfg = replace(settings, values={
        **settings.values,
        "MAGPIE_API_KEY": "k", "MAGPIE_BASE_URL": "https://gateway.test/v1",
        "CHAT_DISTILL_ENABLED": "false", "CONSOLIDATE_ENABLED": "false",
        "ACTIVE_SEARCH_ENABLED": "false", "TOPIC_LINK_ENABLED": "false",
    })
    res = digest_job._digest(cfg, db, moment, "am")
    assert "email_actions" not in res
    assert not (settings.data / "reports" / f"{moment.date()}_am_email_actions.md").exists()
