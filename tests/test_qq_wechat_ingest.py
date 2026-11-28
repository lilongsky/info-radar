from __future__ import annotations

import hashlib
import io
import json
import os
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import Random

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import media_cache
from app.collectors import dropzone
from app.jobs import digest
from app.main import create_app
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MemoryRetriever
from app.pipeline import ocr
from app.pipeline.analyze import CHAT_GROUP_SYSTEM, SERENDIPITY_SYSTEM, SYSTEM, Analyzer, _local_analyze
from app.pipeline.ingest import ingest
from app.pipeline.sanitize import source_display_label
from app.schemas import CollectedItem, IngestItem


@pytest.fixture
def inbox(settings):
    root = settings.data / "dropzone"
    (root / "pending").mkdir(parents=True)
    (root / "media").mkdir()
    return root


@pytest.fixture
def heartbeat():
    return {
        "schema": "sync_heartbeat_v1",
        "batch_id": "batch_20261127T040000Z_0123abcd",
        "producer": "MacBook",
        "scanned_at": "2026-11-27T12:00:00.123456+08:00",
        "sources": {"qq_group": {"enabled": True, "ok": True, "exported_items": 0, "active_channels": 4}},
    }


def _write_heartbeat(inbox, prefix, payload):
    path = inbox / "pending" / f"{prefix}_heartbeat.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_dropzone_accepts_zero_item_heartbeat(settings, db, inbox, heartbeat):
    status = heartbeat["sources"]["qq_group"]
    heartbeat["sources"].update(wechat_group=status, wechat_mp={**status, "enabled": False})
    path = _write_heartbeat(inbox, "empty", heartbeat)

    assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 1, "failed": 0, "heartbeats": 1}
    assert not path.exists() and json.loads((inbox / "processed" / path.name).read_bytes()) == heartbeat
    assert db.rows("SELECT * FROM raw_items") == []
    assert db.rows("SELECT * FROM channel_watermarks ORDER BY source") == [
        {"source": source, "channel_id": "__offline_sync__", "channel_name": label,
         "last_success": "2026-11-27T04:00:00.123456+00:00", "expected_interval_hours": 26.0,
         "error": None, "cursor": None, "alert_at": None}
        for source, label in (("qq_group", "QQ 群离线同步（MacBook）"), ("wechat_group", "微信群离线同步（MacBook）"))
    ]


def test_dropzone_records_heartbeat_after_jsonl(settings, db, item, inbox, heartbeat, monkeypatch):
    _write_heartbeat(inbox, "00", heartbeat)
    (inbox / "pending/99.jsonl").write_bytes(_jsonl({**item, "source": "qq_group"}))
    record = db.record_sync_heartbeat

    def record_after_ingest(value):
        assert db.rows("SELECT message_id FROM raw_items") == [{"message_id": item["message_id"]}]
        assert (inbox / "processed/99.jsonl").is_file()
        record(value)

    monkeypatch.setattr(db, "record_sync_heartbeat", record_after_ingest)
    assert dropzone.collect(settings, db) == {"accepted": 1, "processed": 2, "failed": 0, "heartbeats": 1}


@pytest.mark.parametrize(("field", "value"), [
    ("schema", "sync_heartbeat_v2"),
    ("batch_id", "batch_20261127T040000Z_0123ABCD"),
    ("producer", ""),
    ("scanned_at", "2026-11-27T12:00:00"),
    ("expected_interval_hours", 0),
    ("expected_interval_hours", 721),
    ("unexpected", True),
    ("sources", {}),
    ("sources", {"email": {"enabled": True, "ok": True, "exported_items": 0, "active_channels": 0}}),
    ("sources", {"qq_group": {"enabled": True, "ok": True, "exported_items": -1, "active_channels": 0}}),
    ("sources", {"qq_group": {"enabled": True, "ok": True, "exported_items": 0, "active_channels": -1}}),
    ("sources", {"qq_group": {"enabled": True, "ok": True, "exported_items": 0, "active_channels": 0, "extra": 1}}),
    ("sources", {"qq_group": {"enabled": True, "ok": False, "exported_items": 0, "active_channels": 0,
                              "error": "x" * 501}}),
])
def test_dropzone_moves_invalid_heartbeat_to_failed(settings, db, inbox, heartbeat, field, value):
    path = _write_heartbeat(inbox, "invalid", {**heartbeat, field: value})
    assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 0, "failed": 1}
    assert not path.exists() and (inbox / "failed" / path.name).is_file()
    assert db.rows("SELECT * FROM channel_watermarks") == []


def test_dropzone_bounds_heartbeat_reads_and_skips_non_files(settings, db, inbox, heartbeat):
    pending = inbox / "pending"
    payload = json.dumps(heartbeat).encode()
    boundary = payload.ljust(262144, b" ")
    (pending / "boundary_heartbeat.json").write_bytes(boundary)
    (pending / "oversize_heartbeat.json").write_bytes(boundary + b" ")
    (pending / "malformed_heartbeat.json").write_bytes(b"{broken json")
    outside = inbox / "outside.json"
    outside.write_bytes(payload)
    symlink = pending / "link_heartbeat.json"
    symlink.symlink_to(outside)
    directory = pending / "dir_heartbeat.json"
    directory.mkdir()

    assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 1, "failed": 2, "heartbeats": 1}
    assert (inbox / "processed/boundary_heartbeat.json").read_bytes() == boundary
    assert (inbox / "failed/oversize_heartbeat.json").read_bytes() == boundary + b" "
    assert (inbox / "failed/malformed_heartbeat.json").read_bytes() == b"{broken json"
    assert symlink.is_symlink() and directory.is_dir() and outside.read_bytes() == payload


@pytest.mark.parametrize("ok", [True, False])
def test_dropzone_ignores_heartbeat_older_than_last_success(settings, db, inbox, heartbeat, ok):
    _write_heartbeat(inbox, "latest", heartbeat)
    assert dropzone.collect(settings, db)["heartbeats"] == 1
    db.execute("UPDATE channel_watermarks SET error='saved error', alert_at='saved alert'")
    saved = db.rows("SELECT * FROM channel_watermarks")
    status = {**heartbeat["sources"]["qq_group"], "ok": ok, "error": "old error"}
    path = _write_heartbeat(inbox, "older", {
        **heartbeat, "scanned_at": "2026-11-27T08:00:00.123455+04:00", "expected_interval_hours": 12,
        "sources": {"qq_group": status},
    })
    assert dropzone.collect(settings, db)["heartbeats"] == 1
    assert (inbox / "processed" / path.name).is_file()
    assert db.rows("SELECT * FROM channel_watermarks") == saved


def test_dropzone_failed_heartbeat_preserves_success_and_alert_until_recovery(settings, db, inbox, heartbeat):
    _write_heartbeat(inbox, "initial", heartbeat)
    assert dropzone.collect(settings, db)["heartbeats"] == 1
    db.execute("UPDATE channel_watermarks SET alert_at='sent alert'")
    [saved] = db.rows("SELECT * FROM channel_watermarks")
    failed_status = {**heartbeat["sources"]["qq_group"], "ok": False}
    _write_heartbeat(inbox, "failure", {
        **heartbeat, "scanned_at": "2026-11-27T06:00:00Z", "expected_interval_hours": 30,
        "sources": {"qq_group": {**failed_status, "error": "  联系 13800138000 或 owner@example.com  "},
                    "wechat_mp": {**failed_status, "error": "   "}},
    })
    assert dropzone.collect(settings, db)["heartbeats"] == 1
    query = "SELECT * FROM channel_watermarks ORDER BY source"
    [qq, mp] = db.rows(query)
    assert qq == {**saved, "expected_interval_hours": 30, "error": "联系 [手机号] 或 [邮箱]"}
    assert mp == {"source": "wechat_mp", "channel_id": "__offline_sync__", "channel_name": "公众号离线同步（MacBook）",
                  "last_success": None, "expected_interval_hours": 30, "error": "MacBook 离线同步失败",
                  "cursor": None, "alert_at": None}

    _write_heartbeat(inbox, "recovered", {**heartbeat, "scanned_at": "2026-11-27T07:00:00Z"})
    assert dropzone.collect(settings, db)["heartbeats"] == 1
    assert db.rows(query) == [
        {**saved, "last_success": "2026-11-27T07:00:00+00:00", "error": None, "alert_at": None}, mp,
    ]


@pytest.mark.parametrize("operation", ["open", "rename"])
def test_dropzone_keeps_heartbeat_pending_on_io_error(settings, db, inbox, heartbeat, monkeypatch, operation):
    path = _write_heartbeat(inbox, "deferred", heartbeat)
    original = getattr(Path, operation)

    def postpone(candidate, *args, **kwargs):
        if candidate == path:
            raise OSError("temporary I/O error")
        return original(candidate, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, operation, postpone)
        assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 0, "failed": 0, "deferred": 1}
    assert json.loads(path.read_bytes()) == heartbeat
    assert list((inbox / "failed").iterdir()) == []
    assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 1, "failed": 0, "heartbeats": 1}
    assert len(db.rows("SELECT * FROM channel_watermarks")) == 1


def _picture(path, seed, size=(1200, 650), kind="PNG"):
    image = Image.frombytes("L", (32, 32), Random(seed).randbytes(1024))
    image.resize(size).save(path, kind)
    return path


def _jsonl(item):
    return json.dumps(item).encode() + b"\n"


def _older_than_one_day(path):
    old = time.time() - 25 * 3600
    os.utime(path, (old, old), follow_symlinks=False)


def _dashboard_headers(settings):
    return {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}


@pytest.mark.parametrize(("source", "kind"), [("qq_group", "PNG"), ("wechat_group", "JPEG"), ("wechat_mp", "WEBP")])
def test_dropzone_caches_image_and_preserves_other_pending_references(settings, db, item, inbox, monkeypatch,
                                                             caplog, source, kind):
    media = inbox / "media"
    image = _picture(media / "群聊截图.upload", seed=1, kind=kind)
    original = image.read_bytes()
    deferred = _picture(media / "deferred.png", seed=2, size=(320, 260))
    folder = media / "nested"
    folder.mkdir()
    uploading = _picture(folder / "还在写入.png", seed=3)
    orphan, fresh = media / "orphan.png", media / "fresh.png"
    for path in (orphan, fresh):
        path.touch()
    outside = settings.root / "external.png"
    outside.touch()
    symlink = media / "symlink.png"
    symlink.symlink_to(outside)
    for path in (deferred, uploading, orphan, symlink):
        _older_than_one_day(path)

    pending = inbox / "pending"
    message = {**item, "source": source, "images": [{"ref": str(image)}]}
    (pending / "01-ready.jsonl").write_bytes(_jsonl(message))
    (pending / "02-deferred.jsonl").write_bytes(_jsonl({
        **message, "message_id": "deferred", "images": [{"ref": str(deferred)}],
    }))
    # Its image path has been written, but the producer has not finished the JSON yet.
    (pending / "03-writing.tmp").write_text('{"images":[{"ref":\n' + json.dumps(f"{folder}/./{uploading.name}"))

    def recognize(picture):
        if picture.width == 320:
            raise RuntimeError("OCR unavailable for the next export")
        return [("截图里的测试结果", 0.99)]

    monkeypatch.setattr(ocr, "apple_vision", recognize)
    assert dropzone.collect(settings, db) == {"accepted": 1, "processed": 1, "failed": 0, "deferred": 1}
    assert (inbox / "processed/01-ready.jsonl").read_bytes() == _jsonl(message)
    assert (pending / "02-deferred.jsonl").is_file()
    assert not image.exists() and not orphan.exists()
    assert all(path.is_file() for path in (deferred, uploading, fresh, outside))
    assert symlink.is_symlink()

    [stored] = db.rows("SELECT ocr_text,media_json,extra_json FROM raw_items")
    [asset] = db.rows("SELECT * FROM media_assets")
    media_id = asset["media_id"]
    ext = kind.lower()
    cache_path = settings.data.resolve() / "media_cache" / f"{media_id}.{ext}"
    assert asset["url"] == f"ingest://sha256/{hashlib.sha256(original).hexdigest()}"
    assert (asset["local_path"], asset["mime_type"], asset["source"]) == (str(cache_path), f"image/{ext}", source)
    assert cache_path.read_bytes() == original
    assert (asset["width"], asset["height"], asset["ocr_text"], asset["vision_text"]) == (1200, 650, "截图里的测试结果", "")
    assert stored["ocr_text"] == "截图里的测试结果"
    assert json.loads(stored["media_json"]) == [{
        "media_id": media_id, "role": "inline", "width": 1200, "height": 650,
        "ocr_text": "截图里的测试结果", "vision_text": "",
    }]
    assert json.loads(stored["extra_json"])["image_notes"] == [{
        "media_id": media_id, "ocr_text": "截图里的测试结果", "vision_text": "",
    }]

    monkeypatch.setattr(media_cache, "_download", lambda *_: pytest.fail("Ingest media never uses the network"))
    with TestClient(create_app(settings), headers=_dashboard_headers(settings)) as client:
        url = f"/api/media/{media_id}"
        for width in (480, 960):
            response = client.get(url, params={"w": width})
            assert response.status_code == 200 and response.headers["content-type"] == "image/jpeg"
            with Image.open(io.BytesIO(response.content)) as thumbnail:
                assert thumbnail.width == width
        assert client.get(url).content == original
        cache_path.unlink()
        assert client.get(url, params={"w": 480}).status_code == 404
    assert "Ingest image is missing from the local cache" in caplog.text


def test_dropzone_separates_bad_lines_and_skips_only_bad_images(settings, db, item, inbox, caplog):
    image = _picture(inbox / "media" / "valid.png", seed=4)
    bad_image = {"ref": "data:image/png;base64,invalid!"}
    good_image = {"ref": str(image), "ocr_text": "供应方识别文字"}
    mixed = {**item, "source": "qq_group", "content": "保留群聊讨论正文", "images": [bad_image, good_image]}
    mp_post = {**item, "source": "wechat_mp", "message_id": "article", "content": "保留公众号正文"}
    bad_json = b"{\r\n"
    bad_schema = b'{"source":"wechat_group"}\r\n'
    submitted = _jsonl(mixed) + bad_json + _jsonl(mp_post) + bad_schema
    (inbox / "pending/mixed.jsonl").write_bytes(submitted)

    with TestClient(create_app(settings)) as client:
        response = client.post("/api/ingest", json=mixed, headers={
            "Authorization": "Bearer " + settings.get("INGEST_BEARER_TOKEN"),
        })
    assert response.status_code == 422
    assert db.rows("SELECT * FROM raw_items") == []

    assert dropzone.collect(settings, db) == {"accepted": 2, "processed": 1, "failed": 1}
    assert (inbox / "processed/mixed.jsonl").read_bytes() == submitted
    [failed] = (inbox / "failed").glob("mixed-failed-????????.jsonl")
    assert failed.read_bytes() == bad_json + bad_schema
    [asset] = db.rows("SELECT media_id,local_path FROM media_assets")
    assert Path(asset["local_path"]).is_file() and not image.exists()
    [article, chat] = db.rows("SELECT content,media_json,ocr_text FROM raw_items ORDER BY message_id")
    assert article["content"] == mp_post["content"] and article["media_json"] == "[]"
    assert chat["content"] == mixed["content"] and chat["ocr_text"] == "供应方识别文字"
    assert [ref["media_id"] for ref in json.loads(chat["media_json"])] == [asset["media_id"]]
    assert "Skipping rejected ingest image 1 from qq_group" in caplog.text


def test_only_eligible_static_images_are_cached(settings, db, item, inbox, monkeypatch):
    media = inbox / "media"
    static = _picture(media / "static.png", seed=8, size=(150, 150))
    small = _picture(media / "small.png", seed=9, size=(149, 180))
    sticker = _picture(media / "sticker.png", seed=10, size=(180, 180))
    animation = media / "animation.png"
    frames = [Image.new("RGB", (180, 180), color) for color in ("white", "blue")]
    frames[0].save(animation, save_all=True, append_images=frames[1:], duration=100, loop=0)
    message = IngestItem.model_validate({**item, "images": [
        {"ref": str(static), "ocr_text": "边界尺寸截图"}, {"ref": str(small)},
        {"ref": str(sticker), "is_sticker": True}, {"ref": str(animation)},
    ]})
    monkeypatch.setattr(ocr, "apple_vision", lambda _: pytest.fail("Ignored media should skip OCR"))
    assert len(ingest([message], settings, db)) == 1
    [asset] = db.rows("SELECT width,height,local_path FROM media_assets")
    assert (asset["width"], asset["height"]) == (150, 150)
    assert Path(asset["local_path"]).read_bytes() == static.read_bytes()


def test_ingest_rejects_symlinked_cache_directory(settings, db, item, inbox):
    target = settings.root / "cache-target"
    target.mkdir()
    (settings.data / "media_cache").symlink_to(target, target_is_directory=True)
    picture = _picture(inbox / "media/picture.png", seed=11)
    with TestClient(create_app(settings)) as client:
        response = client.post("/api/ingest", json={**item, "images": [
            {"ref": str(picture), "ocr_text": "供应方识别文字"},
        ]}, headers={"Authorization": "Bearer " + settings.get("INGEST_BEARER_TOKEN")})
    assert response.status_code == 422
    assert db.rows("SELECT * FROM raw_items") == [] and list(target.iterdir()) == []


@pytest.mark.parametrize("limit", ["MAX_BODY", "MAX_BATCH"])
def test_dropzone_moves_oversize_files_whole(settings, db, item, inbox, monkeypatch, limit):
    first = _jsonl(item)
    raw = first + _jsonl({**item, "message_id": "overflow"})
    monkeypatch.setattr(dropzone, limit, len(raw) - 1 if limit == "MAX_BODY" else 1)
    (inbox / "pending/oversize.jsonl").write_bytes(raw)
    assert dropzone.collect(settings, db) == {"accepted": 0, "processed": 0, "failed": 1}
    assert (inbox / "failed/oversize.jsonl").read_bytes() == raw
    assert db.rows("SELECT * FROM raw_items") == []


def test_reingest_merges_media_without_overwriting_existing_item(settings, db, item, inbox):
    first = _picture(inbox / "media/first.png", seed=5, size=(260, 230))
    second = _picture(inbox / "media/second.png", seed=6, size=(250, 220))
    source = "wechat_group"
    legacy = CollectedItem(**{**item, "source": source}, ocr_text="早期索引文字", extra={"tag": "保留"})
    [memory_id] = db.ingest([(legacy, "")])
    for image, text in ((first, "首张截图文字"), (second, "第二张截图文字"), (first, "首张截图文字")):
        updated = IngestItem.model_validate({**item, "source": source, "content": "重投正文", "images": [
            {"ref": str(image), "ocr_text": text},
        ]})
        assert ingest([updated], settings, db, allow_vision=False) == []
    [row] = db.rows("SELECT * FROM raw_items")
    assert row["memory_id"] == memory_id and row["content"] == item["content"]
    assert row["ocr_text"] == "早期索引文字\n首张截图文字\n第二张截图文字"
    extra = json.loads(row["extra_json"])
    refs = json.loads(row["media_json"])
    assert extra["tag"] == "保留"
    assert [(ref["width"], ref["ocr_text"]) for ref in refs] == [(260, "首张截图文字"), (250, "第二张截图文字")]
    assert [note["media_id"] for note in extra["image_notes"]] == [ref["media_id"] for ref in refs]
    assert len(db.rows("SELECT * FROM media_assets")) == 2


@pytest.mark.parametrize(("source", "label"), [("qq_group", "QQ"), ("wechat_group", "微信")])
def test_chat_analysis_uses_group_context_and_backfills_long_slice(settings, db, item, inbox, monkeypatch, source, label):
    cfg = replace(settings, values={**settings.values, "MAGPIE_BASE_URL": "https://magpie.example.test/v1",
                                    "MAGPIE_API_KEY": "test-key"})
    picture = _picture(inbox / "media/vision.png", seed=7, size=(300, 210))
    original = picture.read_bytes()
    body = ("[14:04 王五]: 打卡\n"
            "[14:05 张三] (回复 李四「之前有没有实测」): 新版推理引擎支持动态批处理。\n"
            "[14:06 李四]: 压测显示吞吐提高三成。\n"
            "[14:07 王五]: 仍需验证高负载时的尾延迟。\n"
            + "\n".join(f"[14:10 张三]: 长时间压测保留第{n}轮原始记录以供复核。" for n in range(15)))
    message = {**item, "source": source, "channel_name": "推理工具讨论群", "content": body,
               "images": [{"ref": str(picture)}]}
    (inbox / "pending/chat.jsonl").write_bytes(_jsonl(message))
    monkeypatch.setattr(ocr, "apple_vision", lambda _: [("弱识别", 0.4)])
    monkeypatch.setattr(ocr, "describe_image_vision", lambda *_a, **_kw: pytest.fail("Unexpected peak-hour Vision"))
    assert dropzone.collect(cfg, db, allow_vision=False)["accepted"] == 1
    assert not picture.exists()
    [asset] = db.rows("SELECT * FROM media_assets")
    assert asset["ocr_text"] == "弱识别" and asset["vision_text"] == ""
    pending = db.rows("SELECT * FROM raw_items")
    [row] = pending
    local = _local_analyze(pending)
    assert local.title == "新版推理引擎支持动态批处理。"
    assert "吞吐提高三成" in local.summary
    assert "仍需验证高负载时的尾延迟。" in local.key_points
    assert not any("[14:" in part or "回复" in part or "打卡" in part
                   for part in (local.title, local.summary, *local.key_points))
    assert source_display_label(source) == label

    def describe(_settings, data, mime_type, *, prompt):
        assert data == original and mime_type == "image/png" and prompt == ocr.VISION_PROMPT
        return "折线图显示吞吐在高并发下提高三成"

    monkeypatch.setattr(digest, "describe_image_vision", describe)
    assert digest.backfill_pending_vision(cfg, db, pending) == 1
    vision_text = db.get_media(asset["media_id"])["vision_text"]
    assert vision_text == "折线图显示吞吐在高并发下提高三成"
    [persisted] = db.rows("SELECT extra_json,ocr_text FROM raw_items")
    assert persisted["ocr_text"] == f"弱识别\n{vision_text}"
    assert json.loads(persisted["extra_json"])["image_notes"][0]["vision_text"] == vision_text
    assert row["extra_json"] == persisted["extra_json"]
    assert digest.backfill_pending_vision(cfg, db, pending) == 0

    prompts = []

    def respond(payload):
        system, user = payload["messages"]
        prompts.append(system["content"])
        if system["content"] == CHAT_GROUP_SYSTEM:
            evidence = json.loads(user["content"])["items"]
            assert f"[{label}·推理工具讨论群 " in evidence
            assert "[14:05 张三] (回复 李四「之前有没有实测」):" in evidence
            assert f"配图解读：{vision_text}" in evidence
        return {"finish_reason": "stop", "message": {"content": json.dumps({
            "title": "推理引擎动态批处理压测", "summary": "讨论群实测吞吐提高三成。尾延迟仍待验证。",
            "key_points": ["吞吐提高三成", "仍待验证高负载的尾延迟"], "score": 0.8,
        })}}

    memory = MemoryRetriever(cfg, db, MarkdownStore(cfg.memory, db))
    analyzer = Analyzer(cfg, memory, send=respond)
    assert analyzer.analyze(pending).title == "推理引擎动态批处理压测"
    analyzer.analyze([row, {**row, "source": "wechat_mp"}])
    analyzer.analyze([{**row, "channel_id": "discovery"}])
    assert prompts == [CHAT_GROUP_SYSTEM, SYSTEM, SERENDIPITY_SYSTEM]


def test_digest_considers_up_to_90_candidates(settings, db, item):
    sources = ("email", "coolapk", "xiaoheihe", "tg_group", "qq_group", "wechat_group", "wechat_mp")
    timestamp = datetime.now(timezone.utc) - timedelta(minutes=2)
    rows = [IngestItem.model_validate({
        **item, "source": source, "message_id": str(index), "timestamp": timestamp - timedelta(seconds=index),
        "content": f"{source} 独立测试报道第{index}篇\n条目给出了实测结果。",
    }) for source in sources for index in range(17)]
    assert len(ingest(rows, settings, db)) == 119
    digest.run(settings, "am")
    counts = db.rows("""
        SELECT r.source,count(*) AS total FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
        GROUP BY r.source
        """)
    assert {row["source"] for row in counts} == set(sources)
    assert sum(row["total"] for row in counts) == 90
    assert max(row["total"] for row in counts) <= 15
