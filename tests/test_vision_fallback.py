import base64
import io
import json
from collections import Counter
from dataclasses import replace
from random import Random

import httpx
import pytest
from PIL import Image

from app import media_cache
from app.collectors import rss
from app.config import Settings
from app.jobs import collect
from app.pipeline import ocr as ocr_module
from app.pipeline.image_reader import body_text_length, image_budget_for_item, read_item_images
from app.pipeline.ocr import OCR, OCRUnavailable, describe_image_vision
from app.pipeline.sanitize import llm_text
from app.schemas import CollectedItem
from app.security import MediaRejected

MAGPIE_URL = "https://magpie.example.test/v1"
VISION_URL = MAGPIE_URL + "/chat/completions"
RSS_SPEC = {"id": "rss_images", "source": "coolapk", "name": "酷安图文", "url": "https://rss.example.test/posts"}


def _settings(settings, **values):
    return replace(settings, values={**settings.values, **values})


@pytest.fixture
def magpie(settings):
    return _settings(settings, MAGPIE_BASE_URL=MAGPIE_URL + "/", MAGPIE_API_KEY="test-key")


def _encode(image, format="PNG", **options):
    buffer = io.BytesIO()
    image.save(buffer, format, **options)
    return buffer.getvalue()


def _picture(seed=0, compression=6):
    size = (240, 180)
    image = Image.frombytes("L", size, Random(seed).randbytes(size[0] * size[1]))
    return _encode(image, compress_level=compression)


def _mock_http(monkeypatch, respond):
    transport = httpx.MockTransport(respond)

    def client(_settings, _url, timeout=20):
        return httpx.Client(transport=transport, timeout=timeout)

    monkeypatch.setattr(Settings, "http", client)


def _completion(text):
    return httpx.Response(200, json={"choices": [{"message": {"content": text}}]})


def _image_request(request):
    assert str(request.url) == VISION_URL
    assert request.headers["authorization"] == "Bearer test-key"
    assert request.extensions["timeout"]["read"] == 60
    body = json.loads(request.content)
    assert body["reasoning_effort"] == "low" and body["max_tokens"] == 2048
    assert "thinking" not in body
    [message] = body["messages"]
    assert message["role"] == "user"
    prompt, image = message["content"]
    header, encoded = image["image_url"]["url"].split(",", 1)
    assert header.endswith(";base64")
    return body["model"], prompt["text"], header[5:-7], base64.b64decode(encoded, validate=True)


@pytest.mark.parametrize(("text", "confidence", "expected"), [
    (" \n\t ", 1, True),
    ("测试 ABC123", 0.749, True),
    ("甲AB12", 0.99, True),
    ("AB12中文!@#%^&*", 0.99, True),
    ("AB12中文 !@#%^&", 0.75, False),
    ("更新说明  Version 12", 0.95, False),
])
def test_needs_vision_fallback(settings, db, text, confidence, expected):
    assert OCR(settings, db).needs_vision_fallback(text, confidence) is expected


def test_fallback_settings_override_and_invalid_values(settings, db):
    custom = _settings(settings, OCR_VISION_MIN_CONFIDENCE="0.50", OCR_VISION_MIN_CHARS="3")
    assert not OCR(custom, db).needs_vision_fallback("AB甲", 0.55)
    invalid = _settings(settings, OCR_VISION_MIN_CONFIDENCE="NaN", OCR_VISION_MIN_CHARS="oops")
    assert OCR(invalid, db).needs_vision_fallback("AB甲", 0.74)
    disabled = _settings(settings, OCR_VISION_FALLBACK_ENABLED="false")
    assert not OCR(disabled, db).needs_vision_fallback("", 0.0)


def test_confident_ocr_never_calls_vision(settings, db):
    ocr = OCR(settings, db, lambda _: [("这是清晰文字", 0.94)], lambda _: pytest.fail("Unexpected vision call"))
    assert ocr.analyze_image(_picture()) == ("这是清晰文字", "", 0.94)
    assert ocr.run(_picture()) == "这是清晰文字"


@pytest.mark.parametrize("blocked", ["feature", "call", "no-key"])
def test_blocks_vision_without_losing_ocr(settings, db, monkeypatch, blocked):
    callback = None if blocked == "no-key" else lambda _: pytest.fail("Unexpected vision call")
    if blocked == "feature":
        settings = _settings(settings, OCR_VISION_FALLBACK_ENABLED="false")
    monkeypatch.setattr(Settings, "http", lambda *_a, **_kw: pytest.fail("Unexpected network request"))
    ocr = OCR(settings, db, lambda _: [("短字", 0.1)], callback)
    assert ocr.analyze_image(_picture(), allow_vision=blocked != "call") == ("短字", "", 0.1)


@pytest.mark.parametrize(("recognized", "text", "confidence"), [
    ([("  模糊文字  ", 0.4)], "模糊文字", 0.4),
    ([], "", 0.0),
])
def test_vision_fallback_cache_reuses_sha256_and_phash(settings, db, recognized, text, confidence):
    first, recompressed = _picture(compression=1), _picture(compression=9)
    assert first != recompressed
    calls = []

    def describe(data):
        calls.append(data)
        return "  图表显示续航提高  "

    ocr = OCR(settings, db, lambda _: recognized, describe)
    combined = (text + "\n" if text else "") + "[画面解读] 图表显示续航提高"
    assert ocr.run(first) == combined
    repeat = OCR(settings, db, lambda _: pytest.fail("Re-ran OCR"), lambda _: pytest.fail("Re-ran vision"))
    assert repeat.analyze_image(first) == (text, "图表显示续航提高", confidence)
    assert repeat.analyze_image(recompressed) == (text, "图表显示续航提高", confidence)
    assert repeat.run(recompressed) == combined
    rows = db.rows("SELECT * FROM ocr_cache")
    assert len(rows) == 2 and len({row["phash"] for row in rows}) == 1
    assert all(row["ocr_text"] == combined and row["avg_confidence"] == confidence for row in rows)
    assert calls == [first]


@pytest.mark.parametrize("error", [None, RuntimeError("Vision offline"), httpx.ConnectError("No connection")])
def test_vision_failure_keeps_local_result(settings, db, error):
    calls = []

    def describe(data):
        calls.append(data)
        if error:
            raise error
        return ""

    data = _picture()
    ocr = OCR(settings, db, lambda _: [("局部文字", 0.42)], describe)
    assert ocr.analyze_image(data) == ("局部文字", "", 0.42)
    assert ocr.run(data, allow_vision=False) == "局部文字"
    assert ocr.run(data) == "局部文字"
    assert calls == [data, data]


def test_supplied_text_keeps_its_own_ocr_and_reuses_similar_vision(settings, db):
    ocr = OCR(settings, db, lambda _: pytest.fail("Unexpected recognition"), lambda _: "供应图解")
    assert ocr.analyze_image(_picture(compression=1), supplied="初版") == ("初版", "供应图解", 1.0)
    ocr.vision_describe = lambda _: pytest.fail("Unexpected vision call")
    assert ocr.analyze_image(_picture(compression=9), supplied="修订") == ("修订", "供应图解", 1.0)


def test_ocr_image_guards_and_existing_cache(settings, db):
    def unexpected(_):
        pytest.fail("Image should bypass recognition and vision")

    ocr = OCR(settings, db, unexpected, unexpected)
    assert ocr.analyze_image(b"invalid", sticker=True) == ("", "", 0.0)
    assert ocr.run(_encode(Image.new("RGB", (149, 200)))) == ""
    frames = [Image.new("RGB", (200, 200), color) for color in ("red", "blue")]
    gif = _encode(frames[0], "GIF", save_all=True, append_images=frames[1:])
    assert ocr.analyze_image(gif) == ("", "", 0.0)
    with pytest.raises(MediaRejected, match="dimensions"):
        ocr.analyze_image(_encode(Image.new("1", (8000, 6100))))
    assert not db.rows("SELECT * FROM ocr_cache")
    data = _picture()
    assert ocr.run(data, supplied="一段已有的识别文本") == "一段已有的识别文本"
    assert ocr.analyze_image(data, supplied="新内容") == ("一段已有的识别文本", "", 1.0)


@pytest.mark.parametrize(("transform", "expected_size"), [
    ("dimensions", (1600, 800)),
    ("bytes", (600, 400)),
    ("orientation", (200, 300)),
])
def test_describe_normalizes_images_before_sending(magpie, monkeypatch, transform, expected_size):
    if transform == "dimensions":
        data = _encode(Image.new("RGBA", (2200, 1100), "white"))
        assert len(data) < 600_000
    elif transform == "bytes":
        data = _encode(Image.frombytes("RGB", (600, 400), Random(8).randbytes(720_000)))
        assert len(data) > 600_000
    else:
        exif = Image.Exif()
        exif[274] = 6
        data = _encode(Image.new("RGB", (300, 200), "white"), "JPEG", exif=exif)

    def respond(request):
        model, prompt, mime_type, sent = _image_request(request)
        assert model == "deepseek-v4.1-flash"
        assert prompt == "请提取这张图片中的关键文字，并用 1–3 句简洁中文概括画面或图表传递的核心信息；只陈述可见内容，不要编造。"
        assert mime_type == "image/jpeg" and sent != data
        with Image.open(io.BytesIO(sent)) as image:
            assert (image.format, image.mode, image.size) == ("JPEG", "RGB", expected_size)
            assert 274 not in image.getexif()
        return _completion("  测试图表  ")

    _mock_http(monkeypatch, respond)
    assert describe_image_vision(magpie, data) == "测试图表"


@pytest.mark.parametrize(("format", "mime"), [("PNG", "image/png"), ("JPEG", "image/jpeg"), ("WEBP", "image/webp")])
def test_describe_keeps_small_supported_images(magpie, monkeypatch, format, mime):
    data = _encode(Image.new("RGB", (210, 170), "white"), format)

    def respond(request):
        assert _image_request(request) == ("custom-vision-model", "自定义提示", mime, data)
        return _completion("要点")

    _mock_http(monkeypatch, respond)
    cfg = _settings(magpie, LLM_MODEL_VISION="custom-vision-model")
    assert describe_image_vision(cfg, data, prompt="自定义提示") == "要点"


@pytest.mark.parametrize("missing", ["MAGPIE_API_KEY", "MAGPIE_BASE_URL"])
def test_describe_requires_credentials_before_decoding(magpie, monkeypatch, missing):
    def unexpected(*_a, **_kw):
        pytest.fail("Image should not be decoded or sent")

    monkeypatch.setattr(Settings, "http", unexpected)
    monkeypatch.setattr(Image, "open", unexpected)
    assert describe_image_vision(_settings(magpie, **{missing: " \t "}), b"invalid") == ""


@pytest.mark.parametrize(("status", "payload"), [(503, {}), (200, {"choices": []}), (200, {"choices": [{}]})])
def test_describe_fails_soft_on_http_or_response_errors(magpie, monkeypatch, status, payload):
    _mock_http(monkeypatch, lambda _: httpx.Response(status, json=payload))
    assert describe_image_vision(magpie, _picture()) == ""
    assert describe_image_vision(magpie, b"not an image") == ""


@pytest.mark.parametrize(("length", "budget"), [(0, 2), (119, 2), (120, 1), (279, 1), (280, 0)])
def test_body_budget_excludes_title_tags_source_and_links(settings, item, length, budget):
    prefix = "[酷安·热榜 11-25 08:10]"
    title = "公告" * 145
    content = f"{prefix} {title}\n\n{prefix} {'字' * length}  #话题# https://example.test/ \t#另一个#"
    post = CollectedItem(**{**item, "source": "coolapk", "content": content},
                         media=[{"role": "inline", "media_id": "image"}])
    assert body_text_length(content, title) == length
    assert image_budget_for_item(settings, post, title) == budget
    custom = _settings(settings, IMAGE_READ_SHORT_TEXT_THRESHOLD="200", IMAGE_READ_MAX_PER_ITEM="3")
    assert image_budget_for_item(custom, post, title) == (3 if length < 200 else budget)
    assert image_budget_for_item(settings, post.model_copy(update={"media": []}), title) == 0
    video = post.model_copy(update={"source": "bilibili", "extra": {"bvid": "BV1xx411c7mD"}})
    assert image_budget_for_item(settings, video, title) == 0


def test_media_text_reused_without_cache_access_or_run_budget(settings, db, item, monkeypatch):
    url = "https://image.coolapk.com/known.png"
    media_id = db.register_media(url, "coolapk", caption="旧说明")
    db.execute("UPDATE media_assets SET ocr_text=?,vision_text=? WHERE media_id=?", ("旧图文字", "已有画面结论", media_id))
    post = CollectedItem(**{**item, "source": "coolapk"}, ocr_text="独立文字\n旧图文字",
                         media=[{"media_id": media_id, "url": url, "role": "inline", "caption": "新说明"}])
    monkeypatch.setattr(media_cache, "ensure_cached", lambda *_: pytest.fail("Should reuse the media asset"))
    budget = [0]
    read_item_images(settings, db, post, remaining_run_budget=budget)
    assert budget == [0]
    assert post.extra["image_notes"] == [{"media_id": media_id, "caption": "新说明",
                                          "ocr_text": "旧图文字", "vision_text": "已有画面结论"}]
    assert post.ocr_text == "独立文字\n旧图文字\n已有画面结论"


@pytest.mark.parametrize("error", [OCRUnavailable("OCR offline"), MediaRejected("Invalid image"), OSError("File gone")])
def test_image_reader_fails_soft_per_image(settings, db, item, monkeypatch, error):
    urls = [f"https://image.coolapk.com/soft-{index}.png" for index in range(2)]
    pictures = {url: _picture(index) for index, url in enumerate(urls)}
    media = [{"media_id": db.register_media(url, "coolapk"), "url": url} for url in urls]
    post = CollectedItem(**{**item, "source": "coolapk"}, media=media)
    monkeypatch.setattr(media_cache, "_download", lambda url, _: pictures[url])
    ocr = OCR(settings, db)

    def analyze(data, *, allow_vision):
        if data == pictures[urls[0]]:
            raise error
        return "第二张可检索文字", "", 0.97

    monkeypatch.setattr(ocr, "analyze_image", analyze)
    budget = [2]
    read_item_images(settings, db, post, remaining_run_budget=budget, ocr=ocr)
    assert budget == [0]
    assert [note["media_id"] for note in post.extra["image_notes"]] == [media[1]["media_id"]]
    assert post.ocr_text == "第二张可检索文字"


def _rss_feed(*entries):
    entries_xml = []
    for guid, title, body, urls in entries:
        images = "".join(f'<img src="{url}" alt="截图 {index}">' for index, url in enumerate(urls, 1))
        entries_xml.append(f"""
          <item><guid isPermaLink="false">{guid}</guid><title>{title}</title>
            <description><![CDATA[<p>{body}</p>{images}]]></description>
          </item>""")
    return (f'<rss version="2.0"><channel><title>图片</title><description>图文</description>'
            f'<link>{RSS_SPEC["url"]}</link>{"".join(entries_xml)}</channel></rss>').encode()


def test_rss_short_text_uses_vision_and_long_text_only_eager_caches(magpie, db, monkeypatch):
    short_images = [f"https://image.coolapk.com/short-{index}.png" for index in range(5)]
    long_images = ["https://image.coolapk.com/long.png"]
    feed = _rss_feed(("short", "很长的标题" * 70, "测速 #性能# https://example.test/detail", short_images),
                     ("long", "正文很长", "详" * 280, long_images))
    pictures = {url: _picture(index) for index, url in enumerate(short_images + long_images)}
    downloads, reads, vision = [], [], []

    def download(url, _hosts):
        downloads.append(url)
        return pictures[url]

    def recognize(image):
        reads.append(image.size)
        return [(f"弱字{len(reads)}", 0.4)]

    def respond(request):
        if str(request.url) == RSS_SPEC["url"]:
            return httpx.Response(200, content=feed)
        _, _, mime, sent = _image_request(request)
        assert mime == "image/png"
        vision.append(sent)
        return _completion(f"性能验证关键结果 {len(vision)}")

    _mock_http(monkeypatch, respond)
    monkeypatch.setattr(media_cache, "_download", download)
    monkeypatch.setattr(ocr_module, "apple_vision", recognize)
    assert rss.collect_source(magpie, db, RSS_SPEC) == 2
    assert reads == [(240, 180)] * 2
    assert vision == [pictures[url] for url in short_images[:2]]
    assert Counter(downloads) == Counter(short_images[:4] + long_images)
    rows = {row["message_id"]: row for row in db.rows("SELECT * FROM raw_items")}
    short, long = rows["short"], rows["long"]
    assert long["ocr_text"] == "" and "image_notes" not in json.loads(long["extra_json"])
    notes = json.loads(short["extra_json"])["image_notes"]
    assert [(note["caption"], note["ocr_text"], note["vision_text"]) for note in notes] == [
        ("截图 1", "弱字1", "性能验证关键结果 1"), ("截图 2", "弱字2", "性能验证关键结果 2"),
    ]
    asset = db.get_media(notes[0]["media_id"])
    assert (asset["ocr_text"], asset["vision_text"], asset["width"], asset["height"]) == ("弱字1", "性能验证关键结果 1", 240, 180)
    assert db.search("性能验证关键结果")[0]["memory_id"] == short["memory_id"]
    event_id = db.add_event("短图文", "性能测试", 0.7, [short])
    [detail] = db.get_event_detail(event_id, "owner@example.test")["items"]
    assert detail["images"][0]["vision_text"] == "性能验证关键结果 1"

    prompt = llm_text(short)
    assert "配图解读：性能验证关键结果 1（图内文字：弱字1）" in prompt
    assert prompt.count("弱字1") == prompt.count("性能验证关键结果 1") == 1
    assert rss.collect_source(magpie, db, RSS_SPEC) == 0
    assert len(reads) == len(vision) == 2
    assert Counter(downloads) == Counter(short_images[:4] + long_images)


def test_rss_backfills_unchanged_media_over_separate_runs(settings, db, monkeypatch):
    urls = [f"https://image.coolapk.com/backfill-{index}.png" for index in range(2)]
    feed = _rss_feed(*[(str(index), "图片", "短正文", [url]) for index, url in enumerate(urls)])
    downloads = []

    def download(url, _hosts):
        downloads.append(url)
        return _picture(urls.index(url))

    _mock_http(monkeypatch, lambda _: httpx.Response(200, content=feed))
    monkeypatch.setattr(media_cache, "_download", download)
    monkeypatch.setattr(ocr_module, "apple_vision", lambda _: [("充分清晰的足量文字", 0.9)])
    assert rss.collect_source(_settings(settings, IMAGE_READ_MAX_PER_RUN="0"), db, RSS_SPEC) == 2
    before = db.rows("SELECT media_json FROM raw_items")
    assert db.rows("SELECT ocr_text FROM raw_items") == [{"ocr_text": ""}, {"ocr_text": ""}]
    limited = _settings(settings, IMAGE_READ_MAX_PER_RUN="1")
    for expected in (1, 2):
        assert rss.collect_source(limited, db, RSS_SPEC) == 0
        assert db.rows("SELECT count(*) AS count FROM raw_items WHERE ocr_text<>''") == [{"count": expected}]
    assert db.rows("SELECT media_json FROM raw_items") == before
    assert downloads == urls
    assert len(db.search("充分清晰")) == 2


def test_collection_shares_one_run_budget_across_rss_sources(settings, db, monkeypatch):
    settings = _settings(settings, IMAGE_READ_MAX_PER_RUN="1")
    first_spec = {**RSS_SPEC, "id": "rss_coolapk", "source": "coolapk", "url": "https://rss.example.test/coolapk"}
    second_spec = {**RSS_SPEC, "id": "rss_xiaoheihe", "source": "xiaoheihe", "url": "https://rss.example.test/xiaoheihe"}
    first_url = "https://image.coolapk.com/budget.png"
    second_url = "https://img.xiaoheihe.cn/budget.png"
    feeds = {
        first_spec["url"]: _rss_feed(("first", "RSS 图片一", "短", [first_url])),
        second_spec["url"]: _rss_feed(("second", "RSS 图片二", "短", [second_url])),
    }

    _mock_http(monkeypatch, lambda request: httpx.Response(200, content=feeds[str(request.url)]))
    monkeypatch.setattr(Settings, "yaml", lambda *_: {"rss_sources": [first_spec, second_spec]})
    monkeypatch.setattr(media_cache, "_download", lambda url, _: _picture(1 if url == first_url else 2))
    monkeypatch.setattr(ocr_module, "apple_vision", lambda _: [("图片专有识别文字", 0.94)])
    result = collect.run(settings)
    assert (result[first_spec["id"]], result[second_spec["id"]]) == (1, 1)
    assert db.rows("SELECT source,ocr_text FROM raw_items ORDER BY source") == [
        {"source": "coolapk", "ocr_text": "图片专有识别文字"}, {"source": "xiaoheihe", "ocr_text": ""},
    ]
    assert collect.run(settings)[second_spec["id"]] == 0
    assert db.rows("SELECT source,ocr_text FROM raw_items ORDER BY source") == [
        {"source": "coolapk", "ocr_text": "图片专有识别文字"}, {"source": "xiaoheihe", "ocr_text": "图片专有识别文字"},
    ]


def test_llm_text_prefers_vision_keeps_distinct_ocr_and_keeps_unrelated_text(item):
    row = {**item, "ocr_text": "发布计划\n版本代号\n[画面解读] 两阶段发布计划\n另存的一段文字",
           "extra": {"image_notes": [{"ocr_text": "发布计划\n版本代号", "vision_text": "两阶段发布计划"}]}}
    result = llm_text(row)
    assert "配图解读：两阶段发布计划（图内文字：版本代号）" in result
    assert result.count("发布计划") == result.count("版本代号") == 1
    assert "另存的一段文字" in result
