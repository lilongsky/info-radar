from __future__ import annotations

import base64
import io
import json
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import main as main_module
from app import security
from app.collectors import dropzone
from app.db import Database, stable_id
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MarkdownIndexRetriever, MemoryQuery, QdrantVectorRetriever
from app.pipeline import ocr


def _png_bytes(size=(180, 185)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, "white").save(buf, "PNG")
    return buf.getvalue()


def _jpeg_bytes(size=(180, 185)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, "white").save(buf, "JPEG")
    return buf.getvalue()


def test_inline_base64_accepts_ios_shortcut_line_breaks_and_jpg_alias(tmp_path: Path):
    png = _png_bytes()
    raw_b64 = base64.b64encode(png).decode()
    wrapped = "\r\n".join(raw_b64[i : i + 76] for i in range(0, len(raw_b64), 76)) + "\n"
    assert security.image_bytes(f"data:image/PNG;base64,{wrapped}", tmp_path, ()) == png

    jpeg = _jpeg_bytes()
    jpeg_b64 = base64.b64encode(jpeg).decode()
    wrapped_jpeg = "\n".join(jpeg_b64[i : i + 76] for i in range(0, len(jpeg_b64), 76))
    assert security.image_bytes(f"data:image/jpg;base64,{wrapped_jpeg}", tmp_path, ()) == jpeg

    with pytest.raises(security.MediaRejected):
        security.image_bytes("data:image/png;base64,!!!invalid!!!", tmp_path, ())
    with pytest.raises(security.MediaRejected):
        security.image_bytes("data:image/png;base64,   \r\n", tmp_path, ())
    with pytest.raises(security.MediaRejected):
        security.image_bytes(f"data:image/jpg;base64,{raw_b64}", tmp_path, ())


def test_ingest_returns_503_on_ocr_runtime_error_and_trims_vapid_key(settings, item, monkeypatch):
    cfg = replace(settings, values={**settings.values, "VAPID_PUBLIC_KEY": "  pub-key-123 \n"})

    def broken_vision(_image):
        raise RuntimeError("Apple Vision failed (-1)")

    monkeypatch.setattr(ocr, "apple_vision", broken_vision)
    with TestClient(main_module.create_app(cfg), base_url="https://radar.test") as client:
        owner_headers = {
            "Tailscale-User-Login": "owner@example.test",
            "X-Radar-Token": cfg.get("PWA_ACCESS_TOKEN"),
        }
        key_resp = client.get("/api/push/vapid-public-key", headers=owner_headers)
        assert key_resp.status_code == 200 and key_resp.json() == {"key": "pub-key-123"}

        ingest_headers = {"Authorization": "Bearer " + cfg.get("INGEST_BEARER_TOKEN")}
        encoded = base64.b64encode(_png_bytes()).decode()
        resp = client.post("/api/ingest", headers=ingest_headers,
                           json={**item, "images": [{"ref": "data:image/png;base64," + encoded}]})
        assert resp.status_code == 503
        assert resp.json()["detail"] == "OCR backend unavailable"
        assert client.post("/api/ingest", headers=ingest_headers, json=item).json()["accepted"] == 1


def test_dropzone_retries_valid_image_after_ocr_recovers(settings, db, item, monkeypatch):
    pending = settings.data / "dropzone/pending"
    pending.mkdir(parents=True)
    image = "data:image/png;base64," + base64.b64encode(_png_bytes()).decode()
    screenshot = pending / "01-image.jsonl"
    original = json.dumps({**item, "images": [{"ref": image}]})
    screenshot.write_text(original)
    (pending / "02-text.jsonl").write_text(json.dumps({**item, "message_id": "text"}))
    (pending / "03-invalid.jsonl").write_text("{")

    def offline(_image):
        raise RuntimeError("temporarily unavailable")

    monkeypatch.setattr(ocr, "apple_vision", offline)
    assert dropzone.collect(settings, db) == {"accepted": 1, "processed": 1, "failed": 1, "deferred": 1}
    assert screenshot.read_text() == original
    assert (pending.parent / "failed/03-invalid.jsonl").exists()

    monkeypatch.setattr(ocr, "apple_vision", lambda _image: [("恢复测试", 0.99)])
    assert dropzone.collect(settings, db) == {"accepted": 1, "processed": 1, "failed": 0}
    assert (pending.parent / "processed" / screenshot.name).read_text() == original
    assert db.rows("SELECT ocr_text FROM raw_items WHERE message_id=?", (item["message_id"],)) == [
        {"ocr_text": "恢复测试"}
    ]
    assert dropzone.collect(settings, db)["accepted"] == 0


def test_markdown_index_retriever_matches_chinese_unspaced_queries(tmp_path: Path):
    db = Database(tmp_path / "radar.db")
    db.initialize()
    notes = MarkdownStore(tmp_path / "memory", db)
    hit_id = stable_id("cn-note-m6")
    other_id = stable_id("cn-note-game")
    pref_id = stable_id("cn-note-pref")
    notes.write(hit_id, "topics", "苹果M6芯片", "持续关注端侧推理性能", "正文：关注苹果M6端侧算力")
    notes.write(other_id, "topics", "Steam史低折扣", "游戏促销跟踪", "正文：游戏打折")
    notes.write(pref_id, "preferences", "个人偏好", "总体阅读偏好", "正文：偏爱技术深度报道")

    retriever = MarkdownIndexRetriever(notes)
    hits = retriever.retrieve(MemoryQuery("苹果M6芯片跑分曝光端侧推理大幅提升"))
    assert [hit.memory_id for hit in hits] == [hit_id]

    empty_hits = retriever.retrieve(MemoryQuery("   "))
    assert [hit.memory_id for hit in empty_hits] == [pref_id]


def test_qdrant_retriever_skips_malformed_payloads_without_crashing():
    class FakeVectors:
        def search(self, _text: str, _limit: int) -> list[dict]:
            return [
                {"id": "missing-title", "payload": {"text": "only text"}},
                {"id": "missing-text", "payload": {"title": "only title"}},
                {"id": "bad-payload", "payload": "not-a-dict"},
                {"payload": {"title": "no id", "text": "skip"}},
                {"id": "valid-1", "payload": {"title": "完整条目", "text": "正常内容"}},
            ]

    hits = QdrantVectorRetriever(FakeVectors()).retrieve(MemoryQuery("test"))
    assert [(hit.memory_id, hit.title, hit.text) for hit in hits] == [
        ("missing-title", "", "only text"),
        ("valid-1", "完整条目", "正常内容"),
    ]


@pytest.mark.parametrize("blocked_operation", ["open", "rename"])
def test_pending_file_io_failure_keeps_other_files_moving(settings, db, item, monkeypatch, blocked_operation):
    pending = settings.data / "dropzone/pending"
    pending.mkdir(parents=True)
    first = pending / "01-retry.jsonl"
    first.write_text(json.dumps(item))
    (pending / "02-ready.jsonl").write_text(json.dumps({**item, "message_id": "second"}))
    original = getattr(Path, blocked_operation)

    def block_first(path, *args, **kwargs):
        if path == first:
            raise PermissionError("temporary file access failure")
        return original(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, blocked_operation, block_first)
        summary = dropzone.collect(settings, db)
    assert summary["processed"] == 1 and summary["deferred"] == 1
    assert first.exists() and (pending.parent / "processed/02-ready.jsonl").exists()
    assert dropzone.collect(settings, db)["processed"] == 1
    assert db.rows("SELECT count(*) AS n FROM raw_items") == [{"n": 2}]


def test_collect_continues_after_bad_source_config_and_temporary_ocr_outage(settings, db, item, monkeypatch, caplog):
    from app.jobs import collect

    config = settings.root / "config"
    config.mkdir()
    (config / "channels.yaml").write_text(
        "rss_sources:\n  - id: incomplete\n  - {id: reachable, source: manual, name: sample}\n")
    (config / "email_accounts.yaml").write_text(
        "accounts:\n  - {host: mail.invalid}\n  - {id: enabled}\n")
    monkeypatch.setattr(collect.rss, "collect_source",
                        lambda settings, db, spec, *, remaining_run_budget, allow_vision: 5)
    monkeypatch.setattr(collect.email_imap, "collect_account", lambda *args, allow_vision: 2)
    pending = settings.data / "dropzone/pending"
    pending.mkdir(parents=True)
    image = "data:image/png;base64," + base64.b64encode(_png_bytes()).decode()
    (pending / "01-image.jsonl").write_text(json.dumps({**item, "images": [{"ref": image}]}))
    (pending / "02-text.jsonl").write_text(json.dumps({**item, "message_id": "text"}))

    def offline(image):
        raise RuntimeError("backend temporarily unavailable")

    monkeypatch.setattr(ocr, "apple_vision", offline)
    first = collect.run(settings)
    assert first["reachable"] == 5 and first["enabled"] == 2
    assert "Skipping RSS source 1" in caplog.text and "Skipping mail account 1" in caplog.text
    assert first["dropzone"] == {"accepted": 1, "processed": 1, "failed": 0, "deferred": 1}
    monkeypatch.setattr(ocr, "apple_vision", lambda image: [("正常", .99)])
    assert collect.run(settings)["dropzone"] == {"accepted": 1, "processed": 1, "failed": 0}
    assert collect.run(settings)["dropzone"]["accepted"] == 0
    assert db.rows("SELECT count(*) AS n FROM raw_items") == [{"n": 2}]


@pytest.mark.parametrize(("filename", "contents"), [
    ("channels.yaml", "rss_sources: ["),
    ("channels.yaml", "rss_sources: null"),
    ("email_accounts.yaml", "- unexpected root"),
])
def test_unreadable_source_config_leaves_dropzone_available(settings, db, item, filename, contents, caplog):
    from app.jobs import collect

    config = settings.root / "config"
    config.mkdir()
    (config / filename).write_text(contents)
    pending = settings.data / "dropzone/pending"
    pending.mkdir(parents=True)
    (pending / "ready.jsonl").write_text(json.dumps(item))
    result = collect.run(settings)
    assert result["dropzone"]["accepted"] == 1
    assert "Skipping" in caplog.text
