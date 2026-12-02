import io
import json
import sys
import threading
from collections import Counter
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from random import Random

import httpx
import pytest
from PIL import Image

from app import media_cache
from app.config import Settings
from app.db import Database
from app.jobs import collect, digest
from app.pipeline import ocr as ocr_module, pricing
from app.pipeline.analyze import REPORT_SYSTEM, Analyzer
from app.pipeline.image_reader import read_item_images
from app.pipeline.ocr import COVER_VISION_PROMPT, VISION_PROMPT, OCR
from app.schemas import CollectedItem

MAGPIE_URL = "https://magpie.example.test/v1"


def _configure(settings, **values):
    return replace(settings, values={**settings.values, **values})


@pytest.fixture
def magpie(settings):
    return _configure(settings, MAGPIE_API_KEY="test-key", MAGPIE_BASE_URL=MAGPIE_URL)


@pytest.mark.parametrize(("stamp", "peak"), [
    ("2026-11-23T08:59", False),
    ("2026-11-23T09:00", True),
    ("2026-11-23T11:59", True),
    ("2026-11-23T12:00", False),
    ("2026-11-23T13:59", False),
    ("2026-11-23T14:00", True),
    ("2026-11-23T17:59", True),
    ("2026-11-23T18:00", False),
    ("2026-11-28T09:00", False),
    ("2026-11-29T14:00", False),
    ("2026-11-23T01:00+00:00", True),
    ("2026-11-23T04:00+00:00", False),
    ("2026-11-27T17:00+00:00", False),
])
def test_beijing_peak_and_scheduled_overrides(settings, stamp, peak):
    moment = datetime.fromisoformat(stamp)
    assert pricing.is_deepseek_peak(moment) is peak
    assert pricing.allow_scheduled_llm(settings, moment) is (not peak)
    assert pricing.allow_scheduled_llm(settings, moment, allow_peak=True)
    disabled = _configure(settings, LLM_OFFPEAK_ONLY_SCHEDULED="false")
    assert pricing.allow_scheduled_llm(disabled, moment)


@pytest.mark.parametrize(("option", "offpeak_only", "expected"), [
    ([], "true", False), (["--allow-peak"], "true", True), ([], "false", True),
])
def test_collect_cli_applies_peak_policy(settings, monkeypatch, capsys, option, offpeak_only, expected):
    class PeakClock(datetime):
        @classmethod
        def now(cls, zone):
            assert zone == pricing.BEIJING_ZONE
            return cls(2026, 11, 23, 9, tzinfo=zone)

    config = _configure(settings, LLM_OFFPEAK_ONLY_SCHEDULED=offpeak_only)
    monkeypatch.setattr(pricing, "datetime", PeakClock)
    monkeypatch.setattr(Settings, "load", lambda: config)
    monkeypatch.delenv("XPC_SERVICE_NAME", raising=False)
    seen = []

    def run(settings, rebuild_vectors, *, allow_vision):
        assert settings == config and not rebuild_vectors
        seen.append(allow_vision)
        return {}

    monkeypatch.setattr(collect, "run", run)
    monkeypatch.setattr(sys, "argv", ["collect", *option])
    collect.main()
    assert seen == [expected]
    capsys.readouterr()
    monkeypatch.setattr(sys, "argv", ["collect", "--dry-run", *option])
    collect.main()
    assert json.loads(capsys.readouterr().out)["allow_vision"] is expected
    assert seen == [expected]


def _png(seed, compression=6):
    width, height = 240 + seed, 180
    image = Image.frombytes("L", (width, height), Random(seed).randbytes(width * height))
    output = io.BytesIO()
    image.save(output, "PNG", compress_level=compression)
    return output.getvalue()


@pytest.mark.parametrize("same_sha", [True, False])
def test_ocr_cache_upgrades_between_peak_and_offpeak(settings, db, same_sha):
    original = _png(1, compression=1)
    current = original if same_sha else _png(1, compression=9)
    vision_calls = []

    def describe(data):
        vision_calls.append(data)
        return "  图表显示续航增加  \n  电压稳定  "

    ocr = OCR(settings, db, lambda _: [("弱识别", 0.4)], describe)
    assert ocr.run(original, allow_vision=False) == "弱识别"
    assert vision_calls == []
    assert db.rows("SELECT ocr_text FROM ocr_cache") == [{"ocr_text": "弱识别"}]

    def unexpected_ocr(_):
        pytest.fail("Apple Vision should reuse cached text")

    ocr = OCR(settings, db, unexpected_ocr, describe)
    expected = "弱识别", "图表显示续航增加\n电压稳定", 0.4
    assert ocr.analyze_image(current, allow_vision=True) == expected
    assert ocr.analyze_image(original, allow_vision=False) == expected
    assert ocr.analyze_image(current, allow_vision=True) == expected
    assert vision_calls == [current]
    rows = db.rows("SELECT phash,ocr_text,avg_confidence FROM ocr_cache")
    assert len(rows) == (1 if same_sha else 2) and len({row["phash"] for row in rows}) == 1
    assert all(row["ocr_text"] == "弱识别\n[画面解读] 图表显示续航增加\n电压稳定"
               and row["avg_confidence"] == 0.4 for row in rows)


def test_offpeak_image_reader_spends_budget_only_on_needed_upgrade(magpie, db, item, monkeypatch):
    urls = [f"https://image.coolapk.com/{kind}.png" for kind in ("strong", "weak")]
    data = dict(zip(urls, (_png(1), _png(2)), strict=True))
    monkeypatch.setattr(media_cache, "_download", lambda url, _: data[url])
    media = [{"media_id": db.register_media(url, "coolapk")} for url in urls]
    post = CollectedItem(**{**item, "source": "coolapk"}, media=media)
    recognized, described = [], []

    def recognize(image):
        recognized.append(image.width)
        return [("这段文字已通过清晰识别", 0.98)] if image.width == 241 else [("弱字", 0.4)]

    def describe(image):
        described.append(image)
        return "补充图表解读"

    ocr = OCR(magpie, db, recognize, describe)
    read_item_images(magpie, db, post, remaining_run_budget=[2], ocr=ocr, allow_vision=False)
    assert described == []
    updates = []
    update = db.update_media_cache

    def record_update(media_id, *args, **kwargs):
        updates.append(media_id)
        update(media_id, *args, **kwargs)

    monkeypatch.setattr(db, "update_media_cache", record_update)
    budget = [1]
    read_item_images(magpie, db, post, remaining_run_budget=budget, ocr=ocr)
    assert recognized == [241, 242] and described == [data[urls[1]]]
    assert budget == [0] and updates == [media[1]["media_id"]]
    assert [note["vision_text"] for note in post.extra["image_notes"]] == ["", "补充图表解读"]


def _rss(*items):
    return f'<rss version="2.0"><channel><title>测试</title>{"".join(items)}</channel></rss>'


def _rss_item(guid, title, html):
    return (f'<item><guid isPermaLink="false">{guid}</guid><title>{title}</title>'
            f'<description><![CDATA[{html}]]></description></item>')


def _analysis_answer(title):
    return {"finish_reason": "stop", "message": {"content": json.dumps({
        "title": title, "summary": "提供本次测试数据。详细数据附在原文。", "score": 0.8,
        "key_points": ["记录了本轮测试", "提供详细测试数据"],
    })}}


def test_peak_collect_keeps_local_media_and_digest_backfills_before_analysis(magpie, db, monkeypatch):
    config = _configure(magpie, LLM_VISION_CONCURRENCY="2")
    bvid = "BV1xx411c7mD"
    cover = "https://i0.hdslb.com/peak.png"
    inline = "https://image.coolapk.com/peak.png"
    pictures = {cover: _png(1), inline: _png(2)}
    feeds = {
        "https://rss.example.test/inline": _rss(
            _rss_item("inline-a", "便携终端排行榜数据" * 32, f'<p>详见配图</p><img src="{inline}">'),
            _rss_item("inline-b", "另一篇独立报道", f'<p>图中公布数据</p><img src="{inline}">'),
        ),
    }
    specs = [{"url": "https://rss.example.test/inline", "source": "coolapk", "id": "coolapk", "name": "coolapk"}]
    main_thread = threading.get_ident()
    parallel_vision = threading.Barrier(2)
    can_describe = False
    vision_prompts, analyzes, syntheses, reads = [], [], [], []
    descriptions = {COVER_VISION_PROMPT: "封面的数据对比图", VISION_PROMPT: "内联图公布了榜单"}
    lock = threading.Lock()
    original_connect = Database.connect

    def connect(self):
        assert threading.get_ident() == main_thread
        return original_connect(self)

    def recognize(image):
        assert threading.get_ident() == main_thread
        reads.append(image.width)
        return [("低置信封面字" if image.width == 241 else "低置信配图字", 0.45)]

    def respond(request):
        if str(request.url) in feeds:
            return httpx.Response(200, text=feeds[str(request.url)])
        assert str(request.url) == MAGPIE_URL + "/chat/completions"
        messages = json.loads(request.content)["messages"]
        user = messages[-1]
        if isinstance(user["content"], list):
            assert can_describe and threading.get_ident() != main_thread
            prompt = user["content"][0]["text"]
            with lock:
                vision_prompts.append(prompt)
            parallel_vision.wait(timeout=5)
            choice = {"message": {"content": f"  {descriptions[prompt]}  "}}
        elif messages[0]["content"] == REPORT_SYSTEM:
            assert threading.get_ident() == main_thread
            assert len(db.rows("SELECT * FROM events")) == 3
            syntheses.append(user["content"])
            choice = {"finish_reason": "stop", "message": {"content": '{"highlights":[],"by_source":[]}'}}
        else:
            assert Counter(vision_prompts) == Counter(descriptions.keys())
            evidence = json.loads(user["content"])["items"]
            with lock:
                analyzes.append(evidence)
            choice = _analysis_answer(f"报告事件 {len(evidence)}")
        return httpx.Response(200, json={"choices": [choice]})

    transport = httpx.MockTransport(respond)
    monkeypatch.setattr(Settings, "http", lambda self, url, timeout=20: httpx.Client(transport=transport))
    monkeypatch.setattr(Settings, "yaml", lambda self, name: {"rss_sources": specs} if name == "channels.yaml" else {})
    monkeypatch.setattr(Database, "connect", connect)
    monkeypatch.setattr(media_cache, "_download", lambda url, _: pictures[url])
    monkeypatch.setattr(ocr_module, "apple_vision", recognize)

    cover_id = db.register_media(cover, "bilibili", role="cover", caption="视频封面")
    cover_ocr_text = OCR(config, db).run(pictures[cover], allow_vision=False)
    cover_cached = media_cache.ensure_cached(config, db, cover_id)
    assert cover_cached is not None
    db.update_media_cache(cover_id, str(cover_cached[0]), cover_cached[1], 241, 180, ocr_text=cover_ocr_text)
    db.ingest([(CollectedItem(
        source="bilibili", channel_id="manual_bili", channel_name="视频投稿", message_id=bvid,
        timestamp=datetime.now(timezone.utc), content="掌机续航专项测试\n增加一小时",
        url=f"https://www.bilibili.com/video/{bvid}/",
        media=[{"media_id": cover_id, "url": cover, "role": "cover", "caption": "视频封面"}],
        extra={"bvid": bvid, "cover_url": cover}, ocr_text=cover_ocr_text,
    ), cover_ocr_text)])

    result = collect.run(config, allow_vision=False)
    assert result["coolapk"] == 2
    assets = db.rows("SELECT * FROM media_assets")
    assert len(assets) == 2 and all(Path(asset["local_path"]).is_file() for asset in assets)
    assert {asset["ocr_text"] for asset in assets} == {"低置信封面字", "低置信配图字"}
    assert all(not asset["vision_text"] for asset in assets) and vision_prompts == []

    can_describe = True
    result = digest.run(config, "am")
    assert result["events"] == 3 and len(syntheses) == 1
    assert Counter(reads) == Counter({241: 1, 242: 1})
    assert len(analyzes) == 3
    assert sum("封面画面：封面的数据对比图" in text for text in analyzes) == 1
    assert sum("配图解读：内联图公布了榜单" in text for text in analyzes) == 2
    for row in db.rows("SELECT * FROM raw_items"):
        extra = json.loads(row["extra_json"])
        if row["source"] == "bilibili":
            assert extra["cover_vision"] == "封面的数据对比图"
        else:
            assert extra["image_notes"][0]["vision_text"] == "内联图公布了榜单"
            assert row["ocr_text"].splitlines() == ["低置信配图字", "内联图公布了榜单"]
    assert all("[画面解读] " in row["ocr_text"] for row in db.rows("SELECT ocr_text FROM ocr_cache"))
    report = json.loads(db.rows("SELECT content FROM reports")[0]["content"])
    for event in report["events"]:
        if event["source"] == "bilibili":
            assert event["video_meta"]["cover_vision"] == "封面的数据对比图"
        else:
            assert event["images"][0]["vision_text"] == "内联图公布了榜单"


def test_digest_vision_budget_reuses_saved_cover_by_url(magpie, db, item, monkeypatch):
    config = _configure(magpie, IMAGE_READ_MAX_PER_DIGEST="1")
    urls = [f"https://image.coolapk.com/digest-{index}.png" for index in range(2)]
    media = [{"media_id": db.register_media(url, "coolapk")} for url in urls]
    cover_url = "https://i0.hdslb.com/legacy.png"
    cover = db.register_media(cover_url, "bilibili", role="cover")
    db.execute("UPDATE media_assets SET ocr_text=?,vision_text=? WHERE media_id=?", ("封面副标题", "已有封面解读", cover))
    posts = [CollectedItem(**{**item, "source": "coolapk", "message_id": str(index)}, media=[ref])
             for index, ref in enumerate(media)]
    posts.append(CollectedItem(**{**item, "source": "bilibili", "message_id": "legacy"},
                               extra={"bvid": "BV1xx411c7mD", "cover_url": cover_url}))
    db.ingest([(post, "") for post in posts])
    pending = db.rows("SELECT * FROM raw_items ORDER BY rowid")
    downloads = []

    def download(url, _hosts):
        downloads.append(url)
        return _png(1)

    monkeypatch.setattr(media_cache, "_download", download)
    monkeypatch.setattr(ocr_module, "apple_vision", lambda _: [("弱字", 0.4)])
    monkeypatch.setattr(digest, "describe_image_vision", lambda *args, **kwargs: "新增配图解读")
    assert digest.backfill_pending_vision(config, db, pending) == 1
    assert downloads == urls[:1]
    assert json.loads(pending[0]["extra_json"])["image_notes"][0]["vision_text"] == "新增配图解读"
    assert pending[1]["ocr_text"] == ""
    assert json.loads(pending[2]["extra_json"])["cover_vision"] == "已有封面解读"
    assert pending[2]["ocr_text"] == "封面副标题"


def test_analyze_batch_prepares_on_main_thread_and_keeps_group_order(magpie, item):
    config = _configure(magpie, LLM_ANALYZE_CONCURRENCY="2")
    main_thread = threading.get_ident()
    groups = [[{**item, "content": title + "。记录了本轮测试，提供本次测试数据。详细数据附在原文。"}]
              for title in ("第一组先准备的报道", "第二组后准备的报道")]
    retrievals = []

    class Memory:
        def retrieve(self, query):
            assert threading.get_ident() == main_thread
            retrievals.append(query.text)
            return []

    started = threading.Barrier(2)
    second_finished = threading.Event()
    completions = []

    def send(body):
        assert threading.get_ident() != main_thread
        assert retrievals == [group[0]["content"] for group in groups]
        payload = json.loads(body["messages"][1]["content"])
        assert payload["preferences"].startswith("测试兴趣宪法")
        started.wait(timeout=5)
        if "先准备" in payload["items"]:
            assert second_finished.wait(timeout=5)
            completions.append("第一组")
            return _analysis_answer("第一组")
        completions.append("第二组")
        second_finished.set()
        return _analysis_answer("第二组")

    result = Analyzer(config, Memory(), send=send).analyze_batch(groups, "测试兴趣宪法")
    assert completions == ["第二组", "第一组"]
    assert [analysis.title for analysis in result] == ["第一组", "第二组"]


def test_llm_concurrency_allows_up_to_ten():
    assert Settings(Path("."), {"LLM_ANALYZE_CONCURRENCY": "10"}).llm_concurrency("LLM_ANALYZE_CONCURRENCY") == 10
    assert Settings(Path("."), {"LLM_ANALYZE_CONCURRENCY": "20"}).llm_concurrency("LLM_ANALYZE_CONCURRENCY") == 10
    assert Settings(Path("."), {"LLM_ANALYZE_CONCURRENCY": "0"}).llm_concurrency("LLM_ANALYZE_CONCURRENCY") == 1


def test_llm_reasoning_effort_and_timeout():
    assert Settings(Path("."), {}).llm_reasoning_effort(None) == "high"
    assert Settings(Path("."), {"LLM_THINKING_ENABLED": "false"}).llm_reasoning_effort(None) == "low"
    assert Settings(Path("."), {"LLM_THINKING_ENABLED": "false"}).llm_reasoning_effort(True) == "high"
    assert Settings(Path("."), {"LLM_REASONING_EFFORT": "max"}).llm_reasoning_effort(True) == "max"
    assert Settings(Path("."), {"LLM_REASONING_EFFORT": "invalid"}).llm_reasoning_effort(True) == "high"
    assert Settings(Path("."), {"LLM_REASONING_EFFORT": "max"}).llm_reasoning_effort(False) == "low"
    assert Settings(Path("."), {}).llm_timeout("LLM_TIMEOUT_SECONDS", 180) == 180
    assert Settings(Path("."), {"LLM_TIMEOUT_SECONDS": "5"}).llm_timeout("LLM_TIMEOUT_SECONDS", 180) == 15
    assert Settings(Path("."), {"LLM_TIMEOUT_SECONDS": "900"}).llm_timeout("LLM_TIMEOUT_SECONDS", 180) == 600
    assert Settings(Path("."), {"LLM_TIMEOUT_SECONDS": "bad"}).llm_timeout("LLM_TIMEOUT_SECONDS", 180) == 180
