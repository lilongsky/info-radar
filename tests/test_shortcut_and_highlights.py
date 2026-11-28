from __future__ import annotations

import base64
import io
import json
import subprocess
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from PIL import Image, ImageDraw

from app.db import Database, stable_id
from app.jobs import digest
from app.main import create_app
from app.memory.entities import update_entities
from app.pipeline import ocr as ocr_mod
from app.pipeline.sanitize import llm_text
from app.pipeline.shortcut_http import Page
from app.schemas import IngestItem
from app.vector_store import VectorStore


@pytest.fixture(autouse=True)
def offline_shortcut_links(monkeypatch):
    monkeypatch.setattr("app.pipeline.shortcut_url.get", lambda _settings, url, *args, **kwargs: Page(url, 404))


def _make_png(size: tuple[int, int] = (320, 200), text: str = "INFO RADAR") -> bytes:
    img = Image.new("RGB", size, "white")
    draw = ImageDraw.Draw(img)
    draw.text((16, 16), text, fill="black")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _pwa_headers(settings) -> dict[str, str]:
    return {
        "Tailscale-User-Login": "owner@example.test",
        "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }


def _ingest_headers(settings) -> dict[str, str]:
    return {"Authorization": f"Bearer {settings.get('INGEST_BEARER_TOKEN')}"}


def test_shortcut_ingest_auth_and_empty_payload(settings):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        assert client.post("/api/ingest/shortcut", json={"text": "hello"}).status_code == 401
        assert client.post("/api/ingest/shortcut", headers=_ingest_headers(settings), json={}).status_code == 422


def test_shortcut_ingest_multipart_multi_image_and_cropped_banner(settings, db, monkeypatch):
    monkeypatch.setattr(ocr_mod, "apple_vision", lambda _img: [("Apple Vision 识别文字", 0.96)])
    banner = _make_png((600, 60), "CROPPED")
    card = _make_png((320, 240), "MAIN")

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        resp = client.post(
            "/api/ingest/shortcut",
            headers=_ingest_headers(settings),
            data={
                "text": "52 小红书精选笔记 http://xhslink.com/a/abc123】 复制后打开",
                "title": "IMG_1234.HEIC",
                "note": "对比看看这个方案",
            },
            files=[
                ("images", ("banner.png", banner, "image/png")),
                ("file", ("card.png", card, "image/png")),
            ],
        )
        assert resp.status_code == 200, resp.text
        payload = resp.json()
        assert payload["accepted"] == 1
        assert payload["duplicates"] == 0
        assert payload["images"] == 2
        assert payload["ocr_chars"] > 0
        assert payload["url"] == "http://xhslink.com/a/abc123"
        assert payload["shared_app"] == "小红书"
        assert "小红书" in payload["summary"]

        # Repeat submission is idempotently deduplicated
        resp2 = client.post(
            "/api/ingest/shortcut",
            headers=_ingest_headers(settings),
            data={
                "text": "52 小红书精选笔记 http://xhslink.com/a/abc123】 复制后打开",
                "title": "IMG_1234.HEIC",
                "note": "对比看看这个方案",
            },
            files=[
                ("images", ("banner.png", banner, "image/png")),
                ("file", ("card.png", card, "image/png")),
            ],
        )
        assert resp2.status_code == 200
        assert resp2.json()["accepted"] == 0
        assert resp2.json()["duplicates"] == 1

    rows = db.rows("SELECT * FROM raw_items")
    assert len(rows) == 1
    row = rows[0]
    assert row["highlighted"] == 1
    assert row["source"] == "manual"
    assert row["url"] == "http://xhslink.com/a/abc123"
    extra = json.loads(row["extra_json"])
    assert extra["user_note"] == "对比看看这个方案"
    assert extra["shared_app"] == "小红书"
    rendered = llm_text(row)
    assert "用户批注：对比看看这个方案" in rendered
    assert "分享来源App：小红书" in rendered


def test_shortcut_ingest_b64_variants_and_heic_sips_fallback(settings, db, monkeypatch):
    monkeypatch.setattr(ocr_mod, "apple_vision", lambda _img: [("OCR文本", 0.95)])
    img1 = _make_png((240, 180), "ONE")
    img2 = _make_png((240, 180), "TWO")
    b64_1 = base64.b64encode(img1).decode("ascii")
    wrapped_b64_2 = base64.encodebytes(img2).decode("ascii")  # 76-column wrapped

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        # Multi-image <<<IMG>>> separator + wrapped base64 + Bilibili link
        resp = client.post(
            "/api/ingest/shortcut",
            headers=_ingest_headers(settings),
            data={
                "text": "【硬核评测】 https://b23.tv/xyz999",
                "images_b64": f"{b64_1}<<<IMG>>>{wrapped_b64_2}",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["accepted"] == 1
        assert data["images"] == 2
        assert data["shared_app"] == "B站"
        assert data["url"] == "https://b23.tv/xyz999"

        # Real HEIC conversion via sips (if supported) or mocked sips fallback
        heic_tmp = settings.data / "sample.heic"
        png_tmp = settings.data / "sample.png"
        png_tmp.write_bytes(img1)
        sips_ok = subprocess.run(
            ["/usr/bin/sips", "-s", "format", "heic", str(png_tmp), "--out", str(heic_tmp)],
            capture_output=True,
        ).returncode == 0
        heic_bytes = heic_tmp.read_bytes() if sips_ok and heic_tmp.is_file() else b"FAKE_HEIC_BYTES"
        if not sips_ok:
            def fake_sips(cmd, **_kw):
                Path(cmd[-1]).write_bytes(img2)
                return subprocess.CompletedProcess(cmd, 0)
            monkeypatch.setattr("app.pipeline.shortcut_ingest.subprocess.run", fake_sips)

        resp_heic = client.post(
            "/api/ingest/shortcut",
            headers=_ingest_headers(settings),
            data={"note": "HEIC 实测"},
            files=[("image", ("IMG_0001.HEIC", heic_bytes, "image/heic"))],
        )
        assert resp_heic.status_code == 200, resp_heic.text
        assert resp_heic.json()["accepted"] == 1
        assert resp_heic.json()["images"] == 1


def test_shortcut_ingest_schedules_background_vector_indexing(settings, monkeypatch):
    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    indexed_calls = []
    monkeypatch.setattr(VectorStore, "ensure", lambda self: indexed_calls.append("ensure"))
    monkeypatch.setattr(VectorStore, "index_new_items", lambda self, _db: indexed_calls.append("index") or 1)

    with TestClient(create_app(enabled), base_url="https://radar.test") as client:
        resp = client.post(
            "/api/ingest/shortcut",
            headers=_ingest_headers(enabled),
            json={"text": "即时向量索引测试", "url": "https://github.com/openai/openai-python"},
        )
        assert resp.status_code == 200
        assert resp.json()["accepted"] == 1
        assert resp.json()["shared_app"] == "GitHub"

    assert indexed_calls == ["ensure", "index"]


def test_digest_isolates_highlights_in_top_bucket_without_quota_eviction(settings, db, monkeypatch):
    monkeypatch.setattr(ocr_mod, "apple_vision", lambda _img: [("图内重点参数", 0.95)])
    configured = replace(settings, values={**settings.values, "DIGEST_MAX_EVENTS": "2"})
    base = datetime.now(timezone.utc)

    # 5 regular items across sources (exceeds DIGEST_MAX_EVENTS=2)
    normal_items = [
        IngestItem(
            source="coolapk", channel_id="coolapk_hot", channel_name="酷安热榜",
            message_id=f"reg-{i}", timestamp=base - timedelta(minutes=i),
            content=f"普通资讯条目 {i} 号正文内容", url=f"https://www.coolapk.com/feed/{100 + i}",
        )
        for i in range(5)
    ]
    db.ingest([(it, "") for it in normal_items])

    # 3 highlighted items via shortcut API (including one with wechat_mp-like url & note)
    with TestClient(create_app(configured), base_url="https://radar.test") as client:
        for idx in range(3):
            res = client.post(
                "/api/ingest/shortcut",
                headers=_ingest_headers(configured),
                data={
                    "text": f"手动投喂重要情报 {idx} 号 https://mp.weixin.qq.com/s/test_{idx}",
                    "note": f"重点跟进 {idx}",
                },
            )
            assert res.status_code == 200 and res.json()["accepted"] == 1

    summary = digest.run(configured, "am")
    # 3 highlighted + 2 regular (DIGEST_MAX_EVENTS=2 applies ONLY to regular events)
    assert summary["events"] == 5

    report_row = db.rows("SELECT * FROM reports ORDER BY created_at DESC LIMIT 1")[0]
    content = json.loads(report_row["content"])
    by_source = [(entry["source"], entry["count"]) for entry in content["overview"]["by_source"]]
    assert by_source[0] == ("manual", 3)
    assert sum(count for _, count in by_source) == 5

    # Verify /api/reports/latest hydrates highlighted, user_note, shared_app, and bucket order
    with TestClient(create_app(configured), base_url="https://radar.test") as client:
        api_res = client.get("/api/reports/latest", headers=_pwa_headers(configured))
        assert api_res.status_code == 200
        [latest_report] = api_res.json()
        events = latest_report["content"]["events"]
        assert len(events) == 5
        hl_events = [ev for ev in events if ev["highlighted"]]
        reg_events = [ev for ev in events if not ev["highlighted"]]
        assert len(hl_events) == 3
        assert len(reg_events) == 2
        assert all(ev["user_note"].startswith("重点跟进") for ev in hl_events)
        assert all(ev["shared_app"] == "微信" for ev in hl_events)
        assert latest_report["content"]["overview"]["by_source"][0]["source"] == "manual"


def test_update_entities_merges_summaries_and_records_event_entities(db, item):
    id1 = db.ingest([(IngestItem.model_validate({**item, "message_id": "e1", "content": "第一条"}), "")])[0]
    id2 = db.ingest([(IngestItem.model_validate({**item, "message_id": "e2", "content": "第二条"}), "")])[0]
    r1 = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (id1,))[0]
    r2 = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (id2,))[0]
    ev1 = db.add_event("事件一", "第一条摘要", 0.8, [r1])
    ev2 = db.add_event("事件二", "第二条摘要", 0.9, [r2])

    update_entities(db, ("Apple",), "发布 M6 芯片", event_id=ev1)
    update_entities(db, ("Apple",), "公布新款 Mac mini", event_id=ev2)

    ent = db.rows("SELECT * FROM entities WHERE memory_id=?", (stable_id("entity", "apple"),))[0]
    assert "发布 M6 芯片" in ent["summary"]
    assert "公布新款 Mac mini" in ent["summary"]

    links = db.rows("SELECT event_id FROM event_entities WHERE entity_id=? ORDER BY event_id", (ent["memory_id"],))
    assert {row["event_id"] for row in links} == {ev1, ev2}
