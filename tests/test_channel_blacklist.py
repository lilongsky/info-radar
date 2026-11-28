from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from random import Random

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from app.collectors import dropzone
from app.jobs import digest
from app.main import create_app
from app.pipeline import ocr
from app.pipeline.ingest import ingest
from app.push.fallback_alert import overdue_sources, warn_if_overdue
from app.schemas import IngestItem


def _auth(settings):
    return {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}


def _picture(path, seed=1, size=(320, 220), kind="PNG"):
    image = Image.frombytes("L", (32, 32), Random(seed).randbytes(1024))
    image.resize(size).save(path, kind)
    return path


def test_channel_blacklist_crud_validation_and_tailnet_csrf(settings, db):
    db.mark_source("qq_group", "10086", "测试 QQ 群", 6)

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        headers = _auth(settings)
        assert client.get("/api/channels/blacklist", headers=headers).json() == {"items": []}

        # Falls back to channel_watermarks.channel_name when omitted.
        created = client.post("/api/channels/blacklist", headers=headers,
                              json={"source": "qq_group", "channel_id": "10086"})
        assert created.status_code == 200
        payload = created.json()
        assert payload["source"] == "qq_group"
        assert payload["channel_id"] == "10086"
        assert payload["channel_name"] == "测试 QQ 群"
        assert payload["source_label"] == "QQ"

        # Idempotent upsert updates name/reason cleanly.
        updated = client.post("/api/channels/blacklist", headers=headers, json={
            "source": "qq_group", "channel_id": "10086", "channel_name": "测试 QQ 群(屏蔽)", "reason": "水群",
        })
        assert updated.status_code == 200
        assert updated.json()["channel_name"] == "测试 QQ 群(屏蔽)"
        assert updated.json()["reason"] == "水群"

        # Second entry for ordering check (backdate first row to avoid same-second ties).
        db.execute("UPDATE channel_blacklist SET created_at='2026-01-01T00:00:00+00:00' WHERE source='qq_group' AND channel_id='10086'")
        wx = client.post("/api/channels/blacklist", headers=headers, json={
            "source": "wechat_group", "channel_id": "wx@chatroom", "channel_name": "微信水群",
        })
        assert wx.status_code == 200

        listed = client.get("/api/channels/blacklist", headers=headers).json()["items"]
        assert [(row["source"], row["channel_id"], row["source_label"]) for row in listed] == [
            ("wechat_group", "wx@chatroom", "微信"),
            ("qq_group", "10086", "QQ"),
        ]

        # Validation errors.
        assert client.post("/api/channels/blacklist", headers=headers,
                           json={"source": "invalid_src", "channel_id": "123"}).status_code == 422
        assert client.post("/api/channels/blacklist", headers=headers,
                           json={"source": "qq_group", "channel_id": "   "}).status_code == 422
        assert client.delete("/api/channels/blacklist?source=qq_group&channel_id=%20%20",
                             headers=headers).status_code == 422

        # Delete removes and returns removed bool.
        deleted = client.delete("/api/channels/blacklist?source=qq_group&channel_id=10086", headers=headers)
        assert deleted.status_code == 200 and deleted.json() == {
            "removed": True, "source": "qq_group", "channel_id": "10086",
        }
        again = client.delete("/api/channels/blacklist?source=qq_group&channel_id=10086", headers=headers)
        assert again.status_code == 200 and again.json()["removed"] is False

    # Tailnet mode requires X-Radar-Request: 1 on POST/DELETE.
    host = "radar.example-tailnet.ts.net"
    cfg = replace(settings, values={**settings.values, "PWA_TAILSCALE_AUTH": "true",
                                    "PUBLIC_BASE_URL": f"https://{host}", "PWA_ACCESS_TOKEN": ""})
    app = ProxyHeadersMiddleware(create_app(cfg))
    ts_headers = {"Tailscale-User-Login": "owner@example.test", "X-Forwarded-For": "100.118.255.109",
                  "X-Forwarded-Proto": "https", "X-Forwarded-Host": host}
    with TestClient(app, base_url="http://127.0.0.1:8787", client=("127.0.0.1", 1)) as client:
        assert client.get("/api/channels/blacklist", headers=ts_headers).status_code == 200
        assert client.post("/api/channels/blacklist", headers=ts_headers,
                           json={"source": "qq_group", "channel_id": "10086"}).status_code == 403
        assert client.delete("/api/channels/blacklist?source=qq_group&channel_id=10086",
                             headers=ts_headers).status_code == 403
        assert client.post("/api/channels/blacklist", headers={**ts_headers, "X-Radar-Request": "1"},
                           json={"source": "qq_group", "channel_id": "10086"}).status_code == 200


def test_system_sync_watermark_cannot_be_blacklisted(settings, db):
    message = "系统同步心跳通道不支持拉黑"
    with pytest.raises(ValueError, match=message):
        db.blacklist_channel("qq_group", " __offline_sync__ ")
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        response = client.post("/api/channels/blacklist", headers=_auth(settings),
                               json={"source": "qq_group", "channel_id": " __offline_sync__ "})
    assert response.status_code == 400
    assert response.json() == {"detail": message}
    assert db.list_blacklisted_channels() == []


def test_ingest_and_api_ingest_skip_blacklisted_channels_before_ocr(settings, db, item, tmp_path, monkeypatch):
    inbox = settings.data / "dropzone"
    media = inbox / "media"
    media.mkdir(parents=True)
    blocked_img = _picture(media / "blocked.png", seed=11)

    db.blacklist_channel("qq_group", "blocked-qq", "广告群")
    monkeypatch.setattr(ocr, "apple_vision", lambda _img: pytest.fail("Blacklisted item must not trigger OCR"))

    blocked_msg = IngestItem.model_validate({
        **item, "source": "qq_group", "channel_id": "blocked-qq", "channel_name": "广告群",
        "message_id": "m-blocked", "content": "广告消息", "images": [{"ref": str(blocked_img)}],
    })
    normal_msg = IngestItem.model_validate({
        **item, "source": "qq_group", "channel_id": "good-qq", "channel_name": "正常群",
        "message_id": "m-good", "content": "有价值的群聊讨论",
    })

    ids = ingest([blocked_msg, normal_msg], settings, db)
    assert len(ids) == 1
    assert db.rows("SELECT channel_id FROM raw_items") == [{"channel_id": "good-qq"}]
    assert db.rows("SELECT channel_id FROM channel_watermarks") == [{"channel_id": "good-qq"}]
    assert db.rows("SELECT * FROM media_assets") == []

    # Also verify POST /api/ingest reports ignored count and accurate duplicates.
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        resp = client.post("/api/ingest", headers={"Authorization": "Bearer " + settings.get("INGEST_BEARER_TOKEN")},
                           json=[blocked_msg.model_dump(mode="json"), normal_msg.model_dump(mode="json")])
        assert resp.status_code == 200
        assert resp.json() == {"accepted": 0, "duplicates": 1, "ignored": 1, "ids": []}


def test_dropzone_skips_blacklisted_and_cleans_orphaned_media(settings, db, item, monkeypatch):
    root = settings.data / "dropzone"
    (root / "pending").mkdir(parents=True)
    media = root / "media"
    media.mkdir()
    blocked_img = _picture(media / "blocked-drop.png", seed=21)
    good_img = _picture(media / "good-drop.png", seed=22)

    db.blacklist_channel("wechat_group", "wx-blocked@chatroom", "摸鱼水群")
    seen_ocr = []

    def recognize(picture):
        seen_ocr.append(picture.size)
        return [("正常群截图文字", 0.98)]

    monkeypatch.setattr(ocr, "apple_vision", recognize)
    blocked_payload = {
        **item, "source": "wechat_group", "channel_id": "wx-blocked@chatroom", "channel_name": "摸鱼水群",
        "message_id": "wx-1", "content": "水群内容", "images": [{"ref": str(blocked_img)}],
    }
    good_payload = {
        **item, "source": "wechat_group", "channel_id": "wx-good@chatroom", "channel_name": "AI 研究群",
        "message_id": "wx-2", "content": "重要技术总结", "images": [{"ref": str(good_img)}],
    }
    raw = json.dumps(blocked_payload).encode() + b"\n" + json.dumps(good_payload).encode() + b"\n"
    (root / "pending/batch.jsonl").write_bytes(raw)

    summary = dropzone.collect(settings, db)
    assert summary == {"accepted": 1, "processed": 1, "failed": 0}
    assert len(seen_ocr) == 1
    assert not blocked_img.exists() and not good_img.exists()
    assert (root / "processed/batch.jsonl").is_file()
    assert db.rows("SELECT channel_id FROM raw_items") == [{"channel_id": "wx-good@chatroom"}]


def test_watermarks_alerts_and_digest_exclude_and_restore_blacklisted_channels(settings, db, item, monkeypatch):
    moment = datetime.now(timezone.utc)
    blocked_msg = IngestItem.model_validate({
        **item, "source": "qq_group", "channel_id": "qq-muted", "channel_name": "旧水群",
        "message_id": "old-1", "timestamp": moment - timedelta(minutes=10),
        "content": "旧水群里的普通聊天内容，测试本地黑名单过滤。",
    })
    good_msg = IngestItem.model_validate({
        **item, "source": "qq_group", "channel_id": "qq-active", "channel_name": "精华群",
        "message_id": "good-1", "timestamp": moment - timedelta(minutes=5),
        "content": "精华群里的重要发布说明与实测结论。",
    })
    assert len(ingest([blocked_msg, good_msg], settings, db)) == 2
    old_stamp = (moment - timedelta(hours=12)).isoformat(timespec="seconds")
    db.execute("UPDATE channel_watermarks SET last_success=?, expected_interval_hours=2", (old_stamp,))

    db.blacklist_channel("qq_group", "qq-muted", "旧水群")

    # Overdue sources & alert notification exclude blacklisted group.
    visible = overdue_sources(db)
    assert [row["channel_id"] for row in visible] == ["qq-active"]

    pushed = []
    monkeypatch.setattr("app.push.fallback_alert.notify", lambda _s, _d, _t, body: pushed.append(body) or 1)
    assert warn_if_overdue(settings, db) == 1
    assert pushed == ["精华群"]

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        headers = _auth(settings)
        wm = client.get("/api/watermarks", headers=headers)
        assert wm.status_code == 200
        assert [row["channel_id"] for row in wm.json()] == ["qq-active"]

        # Unblacklist restores historical watermark cleanly.
        assert client.delete("/api/channels/blacklist?source=qq_group&channel_id=qq-muted",
                             headers=headers).status_code == 200
        wm_restored = client.get("/api/watermarks", headers=headers)
        assert [row["channel_id"] for row in wm_restored.json()] == ["qq-active", "qq-muted"]

    # Re-blacklist before digest: previously ingested items from qq-muted are excluded from digest.
    db.blacklist_channel("qq_group", "qq-muted", "旧水群")
    digest.run(settings, "am")
    digested_channels = db.rows("""
        SELECT r.channel_id FROM event_items ei JOIN raw_items r ON r.memory_id = ei.item_id
        """)
    assert [row["channel_id"] for row in digested_channels] == ["qq-active"]


def test_frontend_assets_include_collapsible_and_blacklist_ui(settings, db):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        html = client.get("/")
        js = client.get("/app.js")
        css = client.get("/styles.css")
        assert html.status_code == 200
        assert js.status_code == 200
        assert css.status_code == 200
        assert "#channel-blacklist-host" not in html.text or 'id="channel-blacklist-host"' in html.text
        for token in ('id="watermark-toggle-all"', 'id="channel-blacklist-host"',
                      'id="channel-context-menu"', 'id="channel-action-sheet"',
                      'id="collect-refresh"', 'id="notes-toggle-more"', 'id="notes-search"'):
            assert token in html.text
        for token in ("/api/channels/blacklist", "radar-watermark-groups-open", "watermark-swipe-item",
                      "/api/collect/refresh", "source-section-summary", "watermark-group-collapse"):
            assert token in js.text
        assert ".watermark-group" in css.text and ".action-sheet" in css.text and ".source-section-summary" in css.text
