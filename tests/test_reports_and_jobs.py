from __future__ import annotations

import base64
import fcntl
import json
import threading
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi.testclient import TestClient
from py_vapid import Vapid

from app.db import stable_id
from app.jobs import collect as collect_job
from app.jobs import digest as digest_job
from app.main import create_app
from app.memory.markdown_store import MarkdownStore
from app.pipeline.analyze import Analysis
from app.pipeline.embed import gpu_slot
from app.pipeline.ingest import ingest
from app.push import webpush as push_module
from app.push.fallback_alert import overdue_sources, warn_if_overdue
from app.schemas import IngestItem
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
                ("wechat_group", "quiet", "静默微信群", overdue_stamp, None, None, None, None),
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


def test_digest_syncs_changed_memory_vectors_after_entities_and_reflection(settings, db, item, monkeypatch):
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
