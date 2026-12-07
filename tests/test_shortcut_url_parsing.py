from __future__ import annotations

import asyncio
import base64
import fcntl
import gzip
import io
import ipaddress
import json
import plistlib
import socket
import ssl
import subprocess
import sys
import time
import zlib
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import urlsplit

import certifi
import httpx
import pytest
from fastapi.testclient import TestClient
from PIL import Image
from starlette.datastructures import Headers

from app import main, security
from app.jobs import digest
from app.pipeline import ocr, shortcut_render, shortcut_url
from app.pipeline.analyze import Analyzer, _local_analyze
from app.pipeline.sanitize import llm_content
from app.pipeline.shortcut_html import ShortcutHTML
from app.pipeline.shortcut_http import FetchError, get
from app.pipeline.shortcut_ingest import ingest_shortcut, parse_shortcut_payload
from app.schemas import CollectedItem, IngestItem
from app.vector_store import VectorStore

SHORT = "https://xhslink.cn/o/example"
NOTE_ID = "650000000000000000000001"
NOTE_URL = f"https://www.xiaohongshu.com/discovery/item/{NOTE_ID}"
SHARE = "【小红书】上有超棒的笔记，快来瞧瞧！"


class Response(io.BytesIO):
    def __init__(self, status, headers, body):
        super().__init__(body)
        self.status = status
        self.headers = headers

    def getheader(self, name):
        return self.headers.get(name)


@pytest.fixture
def web(monkeypatch, settings):
    settings.values.setdefault("SHORTCUT_RENDERER", "none")

    class Web:
        def __init__(self):
            self.routes = {}
            self.requests = []
            self.connections = []
            self.dns = []
            self.answers = {}

        def add(self, url, *, status=200, body=b"", **headers):
            target = urlsplit(url)
            key = (target.hostname, target.path or "/", target.query)
            self.routes[key] = (status, {name.replace("_", "-"): value for name, value in headers.items()}, body)

        def addresses(self, host, *_args, **_kwargs):
            self.dns.append(host)
            try:
                literal = str(ipaddress.ip_address(host))
            except ValueError:
                literal = "1.1.1.1"
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443))
                    for ip in self.answers.get(host, (literal,))]

        def connect(self, host, address, *, timeout, port, context=None):
            assert address == "1.1.1.1"
            assert 0 < timeout <= 7
            self.connections.append((host, port, context))

            class Connection:
                def request(conn, method, path, headers):
                    assert method == "GET"
                    parsed = urlsplit(path)
                    key = host, parsed.path, parsed.query
                    self.requests.append((key, headers))
                    conn.response = self.routes[key]

                def getresponse(conn):
                    return Response(*conn.response)

                def close(conn):
                    pass

            return Connection()

    stub = Web()
    monkeypatch.setattr(security.socket, "getaddrinfo", stub.addresses)
    monkeypatch.setattr(security, "_PinnedHTTPS", stub.connect)
    monkeypatch.setattr(security, "_PinnedHTTP", stub.connect)
    return stub


def _mock_proxy(monkeypatch, respond):
    client = httpx.Client
    options = []

    def make_client(**kwargs):
        options.append(kwargs)
        return client(transport=httpx.MockTransport(respond), timeout=kwargs["timeout"], follow_redirects=True)

    monkeypatch.setattr("app.config.httpx.Client", make_client)
    return options


def _png(color):
    image = Image.new("RGB", (320, 250), color)
    data = io.BytesIO()
    image.save(data, "PNG")
    return data.getvalue()


def _row(db, item_id):
    return db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))[0]


def _submit(settings, db, payload):
    headers = Headers({"Content-Type": "application/json"})
    parsed = asyncio.run(parse_shortcut_payload(headers, json.dumps(payload).encode()))
    return ingest_shortcut(parsed, settings, db)


def _deadline():
    return time.monotonic() + 5


@pytest.mark.parametrize("source,stored,shared,extra", [
    ("email", "https://example.test/article?ref=docs&lang=zh", "https://example.test:443/article?lang=zh&ref=docs&utm_source=ios", {}),
    ("xiaohongshu", NOTE_URL, f"https://xhslink.com/o/test?feed_id={NOTE_ID}&spm=ios", {}),
    ("bilibili", "https://www.bilibili.com/video/BV1xx411c7mD/", "https://www.bilibili.com/video/av42?spm=ios", {"aid": 42}),
    ("tg_group", "https://t.me/PublicChannel/30", "https://telegram.me/s/publicchannel/30?embed=1", {}),
    ("coolapk", "https://www.coolapk.com/feed/1234", "https://coolapk.com/feed/1234?utm_medium=share", {}),
    ("xiaoheihe", "https://www.heybox.cn/share?link_id=7788", "https://api.xiaoheihe.cn/v3/bbs/app/api/web/share?link_id=7788", {}),
    ("wechat_mp", "https://mp.weixin.qq.com/s?sn=fixture", "https://mp.weixin.qq.com/s?__biz=demo&mid=122&idx=1&sn=fixture", {}),
])
def test_local_lookup_uses_content_identity_without_network(settings, db, item, monkeypatch, source, stored, shared, extra):
    content = "本地已经采集到对应内容，正文包含可用于核对的说法和出处。" * 5
    current = CollectedItem.model_validate({**item, "source": source, "url": stored, "content": content, "extra": extra})
    db.ingest([(current, "")])
    db.ingest([(current.model_copy(update={"source": "manual", "url": shared, "content": "手工分享" * 30}), "")])
    [inactive] = db.ingest([(current.model_copy(update={"url": shared, "message_id": "inactive", "content": "过期采集" * 30}), "")])
    db.execute("UPDATE raw_items SET status='deleted' WHERE memory_id=?", (inactive,))
    monkeypatch.setattr(security, "public_addresses", lambda *_: pytest.fail("local hit must not resolve DNS"))
    monkeypatch.setattr(shortcut_render, "render_url", lambda *_a, **_k: pytest.fail("local hit must not open Chrome"))
    result = shortcut_url.resolve_url(settings, db, shared, deadline=_deadline())
    assert result.parser == "local-db" and result.body == content


def test_local_enrichment_copies_media_and_ocr_without_touching_original(settings, db, item, monkeypatch):
    url = "https://www.bilibili.com/video/BV1xx411c7mD/"
    cover = db.register_media("https://i0.hdslb.com/cover", "bilibili", "cover")
    content = "视频原文和资料链接 https://example.test/research\n" + "详情和测试条件均已记录。" * 10
    extra = {"video_meta": {"duration": 45}, "shared_app": "B站", "title": "视频标题"}
    source = CollectedItem.model_validate({**item, "source": "bilibili", "author": "原作者", "url": url,
                                          "content": content, "media": [{"media_id": cover, "role": "cover"}], "extra": extra})
    [source_id] = db.ingest([(source, "视频原有 OCR")])
    before = _row(db, source_id)
    monkeypatch.setattr(ocr, "apple_vision", lambda _image: [("用户截图 OCR", 0.99)])
    monkeypatch.setattr(shortcut_url, "get", lambda *_a, **_k: pytest.fail("local hit must not download"))
    note = "配合 https://example.test/note 阅读"
    [item_id] = _submit(settings, db, {"url": url + "?utm_source=shortcut", "user_note": note,
                                     "images_b64": base64.b64encode(_png("beige")).decode()})["ids"]
    original_media = json.loads(_row(db, item_id)["media_json"])
    assert shortcut_url.enrich_shortcut_url(settings, db, item_id)["parser"] == "local-db"
    saved = _row(db, item_id)
    assert saved["content"] == content and saved["author"] == "原作者"
    assert json.loads(saved["media_json"]) == [*original_media, {"media_id": cover, "role": "cover"}]
    assert saved["ocr_text"] == "用户截图 OCR\n视频原有 OCR"
    assert json.loads(saved["extra_json"])["video_meta"] == extra["video_meta"]
    assert json.loads(saved["extra_json"])["user_note"] == note and _row(db, source_id) == before


@pytest.mark.parametrize("variant", ["state", "og"])
def test_xhs_get_redirect_and_html_preserve_screenshot_and_note(settings, db, web, monkeypatch, variant):
    canonical = NOTE_URL + "?xsec_token=test-token%3D&xsec_source=app_share"
    web.add(SHORT, status=302, Location=canonical + "&utm_source=mobile")
    urls = [f"https://image.xhscdn.com/{index}.png" for index in range(5)]
    for media in urls[:4]:
        web.add(media, body=_png("lightblue"))
    og = '<meta property="og:title" content="网页元信息标题"><meta property="og:description" content="网页摘要">'
    og += '<meta name="author" content="网页作者"><meta property="og:image" content="//image.xhscdn.com/0.png">'
    state_payload = json.dumps({
        "note": {
            "noteDetailMap": {
                NOTE_ID: {
                    "note": {
                        "title": "真实笔记标题",
                        "desc": "正文记录了专利检索流程。\n第二段介绍代理流程。保留 undefined 字段。",
                        "user": {"nickname": "笔记作者"},
                        "video": {"subtitles": [{"text": "视频里的字幕"}]},
                        "imageList": [{"urlDefault": link} for link in urls],
                    },
                    "comments": {"list": [{"content": "读者分享了复核经验。"}]},
                }
            }
        }
    }, ensure_ascii=False).replace('"真实笔记标题"', '"真实笔记标题","x":undefined')
    state_script = f"<script>window.__INITIAL_STATE__ = {state_payload};</script>"
    web.add(canonical + "&utm_source=mobile", body=(og + (state_script if variant == "state" else "")).encode(),
            Content_Type="text/html")

    note = "  这条用来调研\n保留原样  "
    raw = f"Clipboard 2026年11月28日 03.46\n分享预览 {SHORT}{SHARE}\n前往【小红书】一探究竟吧！\n￥ABc123xyz￥"
    monkeypatch.setattr(ocr, "apple_vision", lambda _image: [("配图文字可检索", 0.99)])
    with TestClient(main.create_app(settings)) as client:
        response = client.post("/api/ingest/shortcut", headers={"Authorization": "Bearer ingestion-token"},
                               data={"text": raw, "user_note": note},
                               files={"image": ("screenshot.png", _png("white"), "image/png")})
        duplicate = client.post("/api/ingest/shortcut", headers={"Authorization": "Bearer ingestion-token"},
                                data={"text": raw, "user_note": note},
                                files={"image": ("screenshot.png", _png("white"), "image/png")})
    assert response.status_code == 200
    assert duplicate.json()["duplicates"] == 1
    row = _row(db, response.json()["ids"][0])
    extra = json.loads(row["extra_json"])
    expected_images = 4 if variant == "state" else 1
    assert [host for host, _, _ in (key for key, _ in web.requests)] == [
        "xhslink.cn", "www.xiaohongshu.com", *(["image.xhscdn.com"] * expected_images)
    ]
    assert web.dns[:2] == ["xhslink.cn", "www.xiaohongshu.com"]
    assert row["url"] == extra["canonical_url"] == canonical
    assert extra["original_url"] == SHORT
    assert extra["raw_shortcut_text"] == raw and extra["user_note"] == note
    assert extra["shared_app"] == "小红书" and extra["url_parse"]["parser"] == "xiaohongshu-html"
    assert extra["url_parse"]["parsed_at"]
    media = json.loads(row["media_json"])
    assert len(media) == 1 + expected_images and db.get_media(media[0]["media_id"])["url"].startswith("ingest://")
    assert all(db.get_media(image["media_id"])["local_path"] for image in media)
    assert "配图文字可检索" in row["ocr_text"]
    if variant == "state":
        assert extra["url_parse"]["status"] == "parsed"
        assert row["author"] == "笔记作者"
        assert all(text in row["content"] for text in (
            "真实笔记标题", "专利检索流程", "第二段介绍代理流程", "undefined", "视频里的字幕", "读者分享了复核经验"
        ))
        for phrase in ("专利检索流程", "笔记作者", "配图文字可检索"):
            assert db.search(phrase)[0]["memory_id"] == row["memory_id"]
    else:
        assert extra["url_parse"]["status"] == "partial"
        assert row["author"] == "网页作者"
        assert "网页元信息标题" in row["content"] and "网页摘要" in row["content"]
    assert not db.search("分享预览")


@pytest.mark.parametrize("identifier,query", [("BV1xx411c7mD", "bvid=BV1xx411c7mD"), ("av42", "aid=42")])
def test_bilibili_video_shortcut_metadata(settings, db, web, identifier, query, monkeypatch):
    short = "https://b23.tv/test"
    web.add(short, status=301, Location=f"https://www.bilibili.com/video/{identifier}/?spm=share")
    view = {"bvid": "BV1xx411c7mD", "title": "从零制作电路板", "desc": "逐步介绍打样流程和小批量焊接。",
            "owner": {"name": "测试UP", "mid": 42}, "pic": "https://i0.hdslb.com/cover.png", "duration": 245,
            "stat": {"view": 800, "like": 55}}
    web.add(f"https://api.bilibili.com/x/web-interface/view?{query}", body=json.dumps({"data": view}).encode())
    web.add(view["pic"], body=_png("gray"))
    monkeypatch.setattr(ocr, "apple_vision", lambda _image: [("封面测试文字", 0.98)])
    item_id = _submit(settings, db, {"url": short})["ids"][0]
    shortcut_url.enrich_shortcut_url(settings, db, item_id)
    row = _row(db, item_id)
    event = db.add_event("视频标题", "打样流程", 0.5, [row], key_points=("小批量焊接",))
    saved = db.rows("SELECT * FROM events WHERE memory_id=?", (event,))[0]
    video = digest.hydrate_report_event(saved, db.event_items([event])[event])
    assert video["shared_app"] == "B站" and video["author"] == "测试UP"
    assert video["primary_url"] == "https://www.bilibili.com/video/BV1xx411c7mD/"
    assert video["video_meta"]["duration"] == 245 and video["video_meta"]["stat"]["view"] == 800
    assert video["video_meta"]["stat"]["like"] == 55 and video["images"][0]["role"] == "cover"
    assert "打样流程" in row["content"]


def test_bilibili_opus_html_fallback(settings, db, web):
    url = "https://www.bilibili.com/opus/123"
    web.add(url, body='<title>专栏标题</title><div class="opus-module-content">专栏原文与推导</div>'.encode())
    result = shortcut_url.resolve_url(settings, db, url, deadline=_deadline())
    assert (result.parser, result.title, result.body) == ("bilibili-html", "专栏标题", "专栏原文与推导")


def test_wechat_article_body_and_author(settings, db, web):
    url = "https://mp.weixin.qq.com/s/test"
    html = '''<h1 id="activity-name">公众号原文标题</h1><a id="js_name">测试公众号</a>
    <meta name="description" content="文章摘要"><header>页面推广</header>
    <div id="js_content"><section>原创内容第一段</section><p>实验数据第二段</p><script>伪正文</script>
    <img data-src="https://mmbiz.qpic.cn/inline"></div>'''
    html = '<!--' + 'x' * 3_930_000 + '-->' + html
    web.add(url, body=html.encode(), Content_Type="text/html; charset=utf-8")
    result = shortcut_url.resolve_url(settings, db, url, deadline=_deadline())
    assert (result.parser, result.title, result.author) == ("wechat-mp", "公众号原文标题", "测试公众号")
    assert "原创内容第一段" in result.body and "实验数据第二段" in result.body
    assert "页面推广" not in result.body and "伪正文" not in result.body
    assert result.extra["description"] == "文章摘要"
    assert result.images == ("https://mmbiz.qpic.cn/inline",)


def test_telegram_public_post_uses_embed_and_channel_home_uses_description(settings, db, web, monkeypatch):
    post = "https://t.me/publicchannel/55"
    web.add(post + "?embed=1&mode=tme", body=b'''<div class="tgme_widget_message_owner_name"><span>News Room</span></div>
            <div class="tgme_widget_message_text">The announcement.<br>See the <a href="https://example.test/release">full release</a>.</div>
            <a class="tgme_widget_message_photo_wrap" style="background-image:url('https://cdn.example.test/photo.jpg')"></a>''')
    home = "https://t.me/publicchannel"
    web.add(home, body=b'''<div>Download for Mac</div><div class="tgme_page_title">News Room</div>
            <div class="tgme_page_description">Release notes and announcements.<br>Preview channel<br>View in Telegram</div>''')
    monkeypatch.setattr(shortcut_render, "render_url", lambda *_a, **_k: pytest.fail("Telegram embed is the fast path"))
    result = shortcut_url.resolve_url(settings, db, post, deadline=_deadline())
    assert result.parser == "telegram-embed" and result.author == "News Room"
    assert result.body == "The announcement.\nSee the full release (https://example.test/release)."
    assert result.images == ("https://cdn.example.test/photo.jpg",)
    assert web.requests[0][0] == ("t.me", "/publicchannel/55", "embed=1&mode=tme")
    result = shortcut_url.resolve_url(settings, db, home, deadline=_deadline())
    assert (result.parser, result.title, result.body) == ("telegram-channel", "News Room", "Release notes and announcements.")


@pytest.mark.parametrize("url", ["https://www.coolapk.com/feed/321", "https://www.heybox.cn/share?link_id=789",
                                 "https://api.xiaoheihe.cn/v3/bbs/app/api/web/share?link_id=789"])
def test_known_spa_skips_static_fetch(settings, db, web, monkeypatch, url):
    render = Mock(return_value=shortcut_url.ParsedLink(url, "playwright", "帖子标题", "帖子详情", "作者"))
    monkeypatch.setattr(shortcut_render, "render_url", render)
    deadline = _deadline()
    result = shortcut_url.resolve_url(settings, db, url, deadline=deadline, allow_vision=False)
    render.assert_called_once_with(settings, db, url, deadline=deadline, allow_vision=False)
    assert result.body == "帖子详情" and not web.requests


def test_trafilatura_extracts_article_and_keeps_link_targets(settings, db, web, monkeypatch):
    url = "https://example.test/article"
    reference = "https://example.test/sources"
    web.add(url, body=(f'<html><head><title>Lab notes</title></head><body><nav>Account navigation</nav><article>'
                       f'<p>The authors attach <a href="{reference}">the experiment archive</a> with repeatable measurements.</p>'
                       '<p>The next paragraph describes test inputs, reported results, and how the study was reviewed.</p>'
                       '</article></body></html>').encode())
    monkeypatch.setattr(shortcut_render, "render_url", lambda *_a, **_k: pytest.fail("article should pass quality gate"))
    result = shortcut_url.resolve_url(settings, db, url, deadline=_deadline())
    assert result.parser == "html" and reference in result.body and "Account navigation" not in result.body


@pytest.mark.parametrize("html", [b'<meta property="og:description" content="Share card">',
                                  b"<article>Enable JavaScript to view this page.</article>",
                                  b"<article>Short initial text.</article>"])
def test_quality_gate_escalates_static_results_and_passes_vision_by_default(settings, db, web, monkeypatch, html):
    url = "https://example.test/dynamic"
    web.add(url, body=html)
    rendered = shortcut_url.ParsedLink(url, "playwright", "Rendered title", "Rendered content with details.", ocr_text="Screen text")
    render = Mock(return_value=rendered)
    monkeypatch.setattr(shortcut_render, "render_url", render)
    [item_id] = _submit(settings, db, {"url": url})["ids"]
    assert shortcut_url.enrich_shortcut_url(settings, db, item_id, allow_vision=True)["parser"] == "playwright"
    assert render.call_args.kwargs["allow_vision"] is True
    assert _row(db, item_id)["ocr_text"] == "Screen text"


def test_browser_routes_reject_unsafe_addresses_and_skip_fonts(settings, web):
    web.answers["mixed.example.test"] = ("1.1.1.1", "192.168.1.10")
    for url, kind, allowed in [("https://example.test:8443/frame", "document", True),
                               ("https://example.test/font", "font", False),
                               ("https://example.test/sound", "media", False),
                               ("https://mixed.example.test/image", "image", False),
                               ("file:///etc/hosts", "document", False)]:
        route = Mock(request=SimpleNamespace(url=url, resource_type=kind))
        shortcut_render._route(route, security.public_addresses)
        assert route.continue_.called is allowed and route.abort.called is not allowed
    assert web.dns == ["example.test", "mixed.example.test"]


@pytest.mark.parametrize("frames", ["public_iframe", "sparse", "app_only"])
def test_browser_scans_public_frames_and_closes_before_screenshot_ocr(settings, db, web, monkeypatch, frames):
    chrome = settings.root / "chrome"
    chrome.touch()
    settings.values.update(SHORTCUT_RENDERER="playwright", SHORTCUT_CHROME_PATH=str(chrome))
    url = "https://www.coolapk.com/feed/123" if frames == "app_only" else "https://example.test/share"
    page = Mock(url=url, goto=Mock(return_value=SimpleNamespace(ok=True)), screenshot=Mock(return_value=b"png"))
    sparse = Mock(url=url)
    sparse.locator.return_value.evaluate.return_value = ("<title>Share</title>", "", [])
    if frames == "app_only":
        sparse.locator.return_value.evaluate.return_value = (
            "<title>图文分享 - 酷安</title>", "图文分享\n请用酷安手机APP扫码查看详情", [],
        )
    page.frames = [sparse]
    if frames == "public_iframe":
        frame = Mock(url="https://frame.example.test/post")
        body = "The embedded article expands on the topic with original figures and supporting references. " * 4
        frame.locator.return_value.evaluate.return_value = (f"<article>{body}</article>", body, ["/cover.png"])
        private = Mock(url="http://127.0.0.1/")
        page.frames.extend([frame, private])
    browser, context = Mock(), Mock()
    browser.new_context.return_value = context
    context.new_page.return_value = page
    root = Mock()
    root.attach_mock(page.close, "page_close")
    root.attach_mock(context.close, "context_close")
    root.attach_mock(browser.close, "browser_close")
    playwright = Mock()
    playwright.chromium.launch.return_value = browser
    monkeypatch.setattr(shortcut_render, "sync_playwright", lambda: nullcontext(playwright))
    monkeypatch.setattr(shortcut_render, "_browser_network", lambda *_: nullcontext([]))

    def analyze(_png, *, allow_vision):
        assert [call[0] for call in root.mock_calls] == ["page_close", "context_close", "browser_close"]
        assert allow_vision is True
        return "截图 OCR", "视觉模型读出的完整内容", 0.9

    analyze_image = Mock(side_effect=analyze)
    monkeypatch.setattr(shortcut_render, "OCR", Mock(return_value=SimpleNamespace(analyze_image=analyze_image)))
    result = shortcut_render.render_url(settings, db, url, deadline=_deadline(), allow_vision=True)
    assert context.route.call_args.args[0] == "**/*"
    assert playwright.chromium.launch.call_args.kwargs["executable_path"] == str(chrome)
    assert page.goto.call_args.kwargs["wait_until"] == "domcontentloaded"
    assert context.new_page.called and browser.new_context.call_args.kwargs["viewport"] == {"width": 1280, "height": 1800}
    if frames == "public_iframe":
        assert result.body == body.strip() and result.images == ("https://frame.example.test/cover.png",)
        private.locator.assert_not_called()
        page.screenshot.assert_not_called()
        analyze_image.assert_not_called()
    elif frames == "sparse":
        analyze_image.assert_called_once_with(b"png", allow_vision=True)
        assert "视觉模型读出的完整内容" in result.body and "截图 OCR" in result.ocr_text
    else:
        assert result.status == "failed" and result.reason == "access_restricted"
        page.screenshot.assert_not_called()
        analyze_image.assert_not_called()


def test_shortcut_generator_exports_url_coercion_and_link_detector(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "build_shortcut.py"
    output = tmp_path / "unsigned.shortcut"
    subprocess.run([sys.executable, str(script), "--url", "https://radar.example.test", "--token", "fixture",
                    "--output", str(output)], check=True, capture_output=True)
    plist = plistlib.loads(output.read_bytes())
    actions = [(action["WFWorkflowActionIdentifier"], action["WFWorkflowActionParameters"])
               for action in plist["WFWorkflowActions"]]
    [coercion] = [value for aid, action in actions if aid == "is.workflow.actions.gettext"
                  for value in action["WFTextActionText"]["Value"].get("attachmentsByRange", {}).values()
                  if "Aggrandizements" in value]
    assert coercion["VariableName"] == "Repeat Item"
    assert coercion["Aggrandizements"] == [{"Type": "WFCoercionVariableAggrandizement", "WFCoercionItemClass": "WFURLContentItem"}]
    assert "ActionExtension" in plist["WFWorkflowTypes"]
    endpoints = [action for aid, action in actions if aid == "is.workflow.actions.downloadurl"]
    assert len(endpoints) == 1 and endpoints[0]["WFHTTPMethod"] == "POST"
    assert endpoints[0]["WFURL"]["Value"]["string"] == "https://radar.example.test/api/ingest/shortcut"
    assert {"is.workflow.actions.detect.link", "is.workflow.actions.getitemname", "is.workflow.actions.notification"} <= {
        aid for aid, _ in actions
    }
    stack = []
    ask_depths = []
    for index, (aid, action) in enumerate(actions):
        if aid in {"is.workflow.actions.conditional", "is.workflow.actions.repeat.each"}:
            mode = action["WFControlFlowMode"]
            if mode == 0:
                stack.append(action["GroupingIdentifier"])
            elif mode == 2:
                assert stack.pop() == action["GroupingIdentifier"]
        if aid == "is.workflow.actions.ask":
            ask_depths.append(len(stack))
        if aid == "is.workflow.actions.text.combine":
            prev_aid, prev_action = actions[index - 1]
            assert prev_aid == "is.workflow.actions.conditional"
            assert prev_action["WFControlFlowMode"] == 0 and prev_action["WFCondition"] == 100
            list_name = action["text"]["Value"]["VariableName"]
            assert prev_action["WFInput"]["Variable"]["Value"]["VariableName"] == list_name
    assert stack == [] and ask_depths == [0]


@pytest.mark.parametrize("closed", [True, False])
def test_deep_html_keeps_title_visible_text_metadata_and_state(settings, db, web, closed):
    url = "https://example.test/deep"
    html = ('<title>深层网页标题</title>' + '<article>' * 230
            + '<meta name="description" content="深处的网页摘要">'
            '<script>window.__INITIAL_STATE__ = {"note": "深处的数据"};</script>'
            '<section hidden>隐藏推广</section><p>深层正文仍然可读。</p>'
            + ('</article>' * 230 if closed else ''))
    web.add(url, body=html.encode(), Content_Type="text/html; charset=utf-8")

    result = shortcut_url.resolve_url(settings, db, url, deadline=_deadline())

    assert (result.status, result.title, result.body) == ("parsed", "深层网页标题", "深层正文仍然可读。")
    assert result.extra["description"] == "深处的网页摘要"
    assert ShortcutHTML(html).state == {"note": "深处的数据"}


def test_generic_page_decodes_and_uses_final_platform(settings, db, web):
    short = "https://t.co/test"
    target = "https://github.com/example/article"
    web.add(short, status=302, Location=target)
    html = '''<meta charset="gbk"><title>开源文档</title><meta name="author" content="文档作者">
    <meta property="og:site_name" content="GitHub"><nav>顶部导航</nav><main>外部容器
    <article><h1>开源文档</h1><p>如何编译硬件固件。环境依赖如下。</p>
    <aside>广告推广</aside><footer>网站页脚</footer><noscript>请启用浏览器</noscript><style>a{}</style></article></main>'''
    web.add(target, body=html.encode("gb18030"), Content_Type="text/html")
    item_id = _submit(settings, db, {"url": short})["ids"][0]
    state = shortcut_url.enrich_shortcut_url(settings, db, item_id)
    row = _row(db, item_id)
    extra = json.loads(row["extra_json"])
    assert state["status"] == "parsed" and state["parser"] == "html"
    assert extra["shared_app"] == extra["site_name"] == "GitHub"
    assert extra["original_url"] == short and row["url"] == target and row["author"] == "文档作者"
    assert "环境依赖" in row["content"] and row["content"].count("开源文档") == 1
    assert all(noise not in row["content"] for noise in ("外部容器", "顶部导航", "广告推广", "网站页脚", "启用浏览器"))


def test_x_fallback_uses_only_public_status_id(settings, db, web):
    url = "https://x.com/user/status/123456789?share_token=ignored"
    web.add("https://t.co/post", status=302, Location=url)
    web.add(url, status=403)
    web.add("https://publish.twitter.com/oembed?url=https%3A%2F%2Ftwitter.com%2Fi%2Fstatus%2F123456789&omit_script=true",
            status=404)
    web.add("https://api.fxtwitter.com/2/status/123456789",
            body=json.dumps({"status": {"text": "新成果已发布。 https://t.co/related", "author": {"name": "发布者"}}}).encode())
    result = shortcut_url.resolve_url(settings, db, "https://t.co/post", deadline=_deadline())
    assert (result.parser, result.body, result.author) == ("x-fxtwitter", "新成果已发布。 https://t.co/related", "发布者")
    assert result.url == "https://x.com/i/status/123456789"
    assert all("share_token" not in query for (host, _, query), _ in web.requests if host != "x.com")


@pytest.mark.parametrize("url", ["http://127.0.0.1:8080/x", "http://[::1]/", "http://10.1.0.1:8080/", "http://192.168.1.1/",
                                 "http://172.16.1.1/", "https://100.64.0.5:8443/", "http://169.254.1.1/", "http://0.0.0.0/",
                                 "https://[fd7a:115c:a1e0::1]:8443/", "https://[::ffff:127.0.0.1]/", "https://224.0.0.1/",
                                 "https://[4000::1]/", "https://outside.test/"])
def test_dns_rejects_non_public_addresses(settings, web, url):
    web.answers["outside.test"] = ("1.1.1.1", "10.1.0.1")
    with pytest.raises(FetchError, match="unsafe_address"):
        get(settings, url, _deadline())
    assert not web.requests


@pytest.mark.parametrize("url", ["file:///etc/hosts", "ftp://example.test/", "https://u:p@example.test/",
                                 "http://example.test:0/", "http://example.test:65536/", "http://bad_host.test:8080/",
                                 "https://example.test\\@127.0.0.1/"])
def test_invalid_urls_ports_and_credentials_are_rejected_without_dns(settings, web, url):
    with pytest.raises(FetchError, match="unsafe_url"):
        get(settings, url, _deadline())
    assert not web.dns and not web.requests


@pytest.mark.parametrize("scheme,port", [("http", 8080), ("https", 8443)])
def test_public_custom_port_is_kept_for_connection_host_and_relative_redirect(settings, db, web, scheme, port):
    origin = f"{scheme}://example.test:{port}"
    web.add(origin + "/start", status=302, Location="/article")
    web.add(origin + "/article", body=b"<title>Public article</title><article>Article text.</article>")

    result = shortcut_url.resolve_url(settings, db, origin + "/start#fragment", deadline=_deadline())

    assert (result.url, result.status, result.body) == (origin + "/article", "parsed", "Article text.")
    assert web.connections == [("example.test", port, None)] * 2
    assert [headers["Host"] for _, headers in web.requests] == [f"example.test:{port}"] * 2


def test_redirect_to_private_ip_is_rejected_after_valid_initial_request(settings, web):
    web.add("https://example.test/start", status=302, Location="https://redirect.test/step")
    web.add("https://redirect.test/step", status=307, Location="http://127.0.0.1/admin")
    with pytest.raises(FetchError, match="unsafe_address"):
        get(settings, "https://example.test/start", _deadline())
    assert web.dns == ["example.test", "redirect.test", "127.0.0.1"]
    assert len(web.requests) == 2


@pytest.mark.parametrize("encoding,compress", [("gzip", gzip.compress), ("deflate", zlib.compress),
    ("deflate", lambda data: zlib.compress(data, wbits=-zlib.MAX_WBITS))], ids=["gzip", "zlib", "raw-deflate"])
def test_http_compressed_html_is_parsed(settings, db, web, encoding, compress):
    url = "https://example.test/article"
    web.add(url, body=compress(b"<title>Compressed title</title><article>Readable text.</article>"),
            Content_Encoding=encoding)

    result = shortcut_url.resolve_url(settings, db, url, deadline=_deadline())

    assert (result.status, result.title, result.body) == ("parsed", "Compressed title", "Readable text.")
    assert web.requests[0][1]["Accept-Encoding"] == "gzip, deflate"


@pytest.mark.parametrize("headers,body", [({"Content_Length": "1025"}, b""), ({}, b"a" * 1025),
    ({"Content_Encoding": "gzip"}, gzip.compress(b"a" * 1025)),
    ({"Content_Encoding": "deflate"}, zlib.compress(b"a" * 1025, wbits=-zlib.MAX_WBITS))])
def test_http_content_limits_even_without_length_or_with_compression(settings, web, headers, body):
    url = "https://example.test/article"
    web.add(url, body=body, **headers)
    with pytest.raises(FetchError, match="response_too_large"):
        get(settings, url, _deadline(), max_bytes=1024)


def test_pinned_https_loads_outbound_ca_only_for_configured_host(settings, web, tmp_path, monkeypatch):
    ca_file = tmp_path / "upstream-ca.pem"
    ca_file.write_bytes(Path(certifi.where()).read_bytes())
    settings.values.update(OUTBOUND_CA_FILE=ca_file.name, OUTBOUND_CA_HOSTS="api.bilibili.com")
    monkeypatch.setattr(ssl, "create_default_context", lambda: ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
    api = "https://api.bilibili.com:8443/ca"
    web.add(api, status=302, Location="https://example.test/ca")
    web.add("https://example.test/ca", body=b"ok")

    assert get(settings, api, _deadline()).body == b"ok"
    assert [(host, port) for host, port, _ in web.connections] == [("api.bilibili.com", 8443), ("example.test", 443)]
    context = web.connections[0][2]
    assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
    assert context.cert_store_stats()["x509_ca"] > 0
    assert web.connections[1][2] is None


def test_proxy_selection_is_per_hop_and_preserves_ssrf_checks(settings, web, monkeypatch):
    first = "https://api.bilibili.com:8443/start"
    second = "http://example.test:8080/step"
    direct = "https://public.excluded.test:8443/exit"
    private = "https://tailnet.test:8443/private"
    settings.values.update(HTTPS_PROXY="http://https-proxy.test:3128", HTTP_PROXY="http://http-proxy.test:3128",
                           NO_PROXY=".excluded.test", OUTBOUND_CA_HOSTS="api.bilibili.com",
                           OUTBOUND_CA_FILE=certifi.where())
    web.add(direct, status=307, Location=private)
    web.answers["tailnet.test"] = ("100.64.0.5",)
    proxy_requests = []

    def respond(request):
        url = str(request.url)
        proxy_requests.append(url)
        assert request.url.host == web.dns[-1]
        assert request.headers["Host"] == urlsplit(url).netloc
        return httpx.Response(302, headers={"Location": {first: second, second: direct}[url]})

    options = _mock_proxy(monkeypatch, respond)
    with pytest.raises(FetchError, match="unsafe_address"):
        get(settings, first, _deadline())

    assert web.dns == ["api.bilibili.com", "example.test", "public.excluded.test", "tailnet.test"]
    assert proxy_requests == [first, second]
    assert web.connections == [("public.excluded.test", 8443, None)]
    assert [entry["proxy"] for entry in options] == ["http://https-proxy.test:3128", "http://http-proxy.test:3128"]
    assert all(entry["trust_env"] is False and 0 < entry["timeout"] <= 7 for entry in options)
    assert isinstance(options[0]["verify"], ssl.SSLContext) and options[1]["verify"] is True


def test_proxied_http_stream_shares_decoding_and_size_limit(settings, web, monkeypatch):
    settings.values.update(HTTPS_PROXY="http://proxy.test:3128")
    data = b"article " * 128

    def respond(request):
        assert request.headers["Accept-Encoding"] == "gzip, deflate"
        return httpx.Response(200, headers={"Content-Encoding": "deflate"}, stream=httpx.ByteStream(zlib.compress(data)))

    _mock_proxy(monkeypatch, respond)
    url = "https://example.test/article"
    assert get(settings, url, _deadline(), max_bytes=len(data)).body == data
    with pytest.raises(FetchError, match="response_too_large"):
        get(settings, url, _deadline(), max_bytes=len(data) - 1)
    assert not web.connections


def test_endpoint_sends_response_before_url_enrichment_then_indexes(settings, db, monkeypatch):
    configured = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    app = main.create_app(configured)
    sent = []

    def resolve(*_args, **_kwargs):
        assert sent == ["response"]
        return shortcut_url.ParsedLink("https://example.test/article", "html", "抓取到的原文", "已经解析的正文内容")

    def index(_settings, database):
        saved = database.rows("SELECT content,extra_json FROM raw_items")[0]
        assert json.loads(saved["extra_json"])["url_parse"]["status"] == "parsed"
        assert "已经解析的正文内容" in saved["content"]
        sent.append("index")

    monkeypatch.setattr(shortcut_url, "resolve_url", resolve)
    monkeypatch.setattr(main, "_index_shortcut_vectors", index)

    async def receive():
        return {"type": "http.request", "body": json.dumps({"url": "https://example.test/article"}).encode(),
                "more_body": False}

    response_body = bytearray()

    async def send(message):
        if message["type"] == "http.response.start":
            assert message["status"] == 200
        if message["type"] == "http.response.body":
            response_body.extend(message["body"])
            if not message.get("more_body", False):
                result = json.loads(response_body)
                assert json.loads(_row(db, result["ids"][0])["extra_json"])["url_parse"] == {"status": "pending"}
                sent.append("response")

    asyncio.run(app({"type": "http", "method": "POST", "path": "/api/ingest/shortcut", "query_string": b"",
                     "headers": [(b"content-type", b"application/json"), (b"authorization", b"Bearer ingestion-token")]},
                    receive, send))
    assert sent == ["response", "index"]


def test_shortcut_enrichment_defers_while_single_lock_is_held(settings, db, web):
    url = "https://example.test/locked"
    web.add(url, body=b"<article>Readable text.</article>")
    item_id = _submit(settings, db, {"url": url})["ids"][0]
    with (settings.data / ".shortcut-url.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert shortcut_url.enrich_shortcut_url(settings, db, item_id) is None
        assert shortcut_url.needs_url_enrichment(_row(db, item_id)) and not web.requests

    assert shortcut_url.enrich_shortcut_url(settings, db, item_id)["status"] == "parsed"


def test_digest_backfills_pending_shortcuts_with_limit_before_analysis(settings, db, web):
    settings = replace(settings, values={**settings.values, "SHORTCUT_URL_DIGEST_MAX_ITEMS": "1"})
    url = "https://example.test/digest"
    row = _submit(settings, db, {"text": "分享预览 " + url})["ids"][0]
    older = _submit(settings, db, {"url": "https://example.test/older", "timestamp": "2020-01-01T00:00:00Z"})["ids"][0]
    db.execute("UPDATE raw_items SET timestamp=datetime('now','-1 minute') || '+00:00' WHERE memory_id=?", (older,))
    web.add(url, body='<title>日报卡片标题</title><article>解析后的技术正文。说明如何缩短流程。</article>'.encode())
    result = digest.run(settings, "am")
    report = json.loads(db.rows("SELECT content FROM reports WHERE memory_id=?", (result["report_id"],))[0]["content"])
    event = next(event for event in report["events"] if event["primary_url"] == url)
    assert "解析后的技术正文" in event["summary"] and "缩短流程" in "".join(event["key_points"])
    assert len(web.requests) == 1
    assert json.loads(_row(db, row)["extra_json"])["url_parse"]["status"] == "parsed"
    assert json.loads(_row(db, older)["extra_json"])["url_parse"]["status"] == "pending"


@pytest.mark.parametrize("include_pending", [False, True], ids=["parsed", "mixed"])
def test_parsed_article_and_note_keep_reference_urls_through_analysis_and_hydration(settings, db, web, include_pending):
    url = "https://example.test/long-article"
    reference = "https://github.com/example/search-tool"
    note_reference = "https://docs.example.test/research"
    intro = f"复现实验步骤见 {reference}"
    note = f"对照复核记录 {note_reference}"
    html = (f'<title>检索实验报告</title><article><p>复现实验步骤见 <a href="{reference}">{reference}</a></p>'
            + '<p>索引按文档分批生成，实验记录分别保存采样规则、复核过程和推导结论。</p>' * 60
            + f'<p>{SHARE}</p></article>')
    web.add(url, body=html.encode(), Content_Type="text/html; charset=utf-8")
    item_id = _submit(settings, db, {"text": f"{url} {SHARE}", "user_note": note})["ids"][0]
    assert shortcut_url.enrich_shortcut_url(settings, db, item_id)["status"] == "parsed"
    row = _row(db, item_id)

    assert len(row["content"]) > 1000 and intro in row["content"] and SHARE not in row["content"]
    assert json.loads(row["extra_json"])["user_note"] == note
    legacy = {**row, "content": row["content"].replace(intro, f"{intro} {SHARE}", 1)}
    material = llm_content(legacy)
    assert all(link in material for link in (reference, note_reference)) and SHARE not in material
    local_summary = _local_analyze([legacy]).summary
    assert reference in local_summary and SHARE not in local_summary

    rows = [row]
    share_noise = f"{SHORT} {SHARE}"
    if include_pending:
        pending_id = _submit(settings, db, {"text": share_noise})["ids"][0]
        rows.append(_row(db, pending_id))
    summary = f"{intro} {share_noise}" if include_pending else intro
    points = (intro, note, share_noise) if include_pending else (intro, note)
    answer = {"title": "检索实验报告", "summary": summary, "key_points": points, "score": 0.81}
    send = Mock(return_value={"finish_reason": "stop", "message": {"content": json.dumps(answer)}})
    online = replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})
    analyzed = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send).analyze(rows)

    materials = json.loads(send.call_args.args[0]["messages"][1]["content"])["items"]
    assert all(link in materials for link in (reference, note_reference)) and SHORT not in materials and SHARE not in materials
    assert analyzed.score == 0.81 and analyzed.summary == intro and analyzed.key_points == (intro, note)

    event_id = db.add_event(analyzed.title, summary, analyzed.score, rows, key_points=points)
    event = db.rows("SELECT * FROM events WHERE memory_id=?", (event_id,))[0]
    hydrated = digest.hydrate_report_event(event, db.event_items([event_id])[event_id])
    assert hydrated["summary"] == intro and hydrated["key_points"] == [intro, note] and hydrated["user_note"] == note


@pytest.mark.parametrize("enrich", [False, True], ids=["unresolved", "failed"])
def test_legacy_shortcut_cleans_summary_and_snapshot_without_losing_note_url(settings, db, web, item, enrich):
    web.add(SHORT, status=404)
    raw = f"Clipboard 2026年11月28日 03.46\n专利行业观察\n{SHORT} {SHARE}\n复制这段文字，打开【小红书】一键直达笔记。\nabc123xyz901"
    legacy = IngestItem.model_validate({**item, "channel_id": "shortcut", "content": raw, "url": SHORT})
    item_id = db.ingest([(legacy, "")])[0]
    note_reference = "https://docs.example.test/patents"
    note = f"  知识产权相关 {note_reference}  "
    db.execute("UPDATE raw_items SET extra_json=? WHERE memory_id=?", (json.dumps({"user_note": note}), item_id))
    event_id = db.add_event("专利行业观察", SHORT + SHARE, 0.5, [_row(db, item_id)], key_points=(SHORT + SHARE,))
    if enrich:
        state = shortcut_url.enrich_shortcut_url(settings, db, item_id)
    updated = _row(db, item_id)
    if enrich:
        assert updated["content"] == "专利行业观察"
        extra = json.loads(updated["extra_json"])
        assert state["status"] == "failed" and updated["url"] == SHORT and extra["raw_shortcut_text"] == raw
        assert extra["user_note"] == note
    assert note_reference in llm_content(updated) and SHORT not in llm_content(updated)
    event = db.rows("SELECT * FROM events WHERE memory_id=?", (event_id,))[0]
    hydrated = digest.hydrate_report_event(event, db.event_items([event_id])[event_id])
    local = _local_analyze([updated])
    assert hydrated["primary_url"] == SHORT and hydrated["user_note"] == note
    for summary, points in [(local.summary, local.key_points), (hydrated["summary"], hydrated["key_points"])]:
        assert "知识产权相关" in summary and note_reference in summary and "链接解析受限" in "".join(points)
        assert all(text not in summary + "".join(points) for text in (SHORT, SHARE, "abc123xyz901", "Clipboard"))


def test_digest_revisits_event_created_while_shortcut_was_pending(settings, db, web):
    url = "https://example.test/retry"
    item_id = _submit(settings, db, {"url": url, "note": "调研备忘"})["ids"][0]
    web.add(url, status=503)
    report = digest.run(settings, "am")
    event = db.rows("SELECT * FROM events")[0]
    assert "链接解析受限" in event["summary"]
    assert json.loads(_row(db, item_id)["extra_json"])["url_parse"]["status"] == "pending"

    web.add(url, body='<title>调研结果</title><article>原文论证了方案的可行性。并解释了适用范围。</article>'.encode())
    assert digest.run(settings, "am")["report_id"] == report["report_id"]
    [updated] = db.rows("SELECT * FROM events")
    assert updated["memory_id"] == event["memory_id"]
    assert "原文论证了方案的可行性" in updated["summary"] and "链接解析受限" not in updated["summary"]
    assert json.loads(updated["meta_json"])["shortcut_url_analysis"] == {item_id: 2}


def test_item_and_event_vectors_refresh_even_behind_existing_cursor(settings, db, monkeypatch):
    configured = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    item_id = _submit(settings, db, {"text": "分享预览 https://example.test/article"})["ids"][0]
    row = _row(db, item_id)
    event_id = db.add_event("原标题", "老摘要", 0.5, [row])
    db.execute("INSERT INTO job_state VALUES ('vector_item_rowid','100'), ('vector_event_rowid','100')")
    monkeypatch.setattr(shortcut_url, "resolve_url", lambda *_a, **_kw: shortcut_url.ParsedLink(
        row["url"], "html", "新标题", "新正文快照"))
    vectors = VectorStore(configured)
    writes = []
    monkeypatch.setattr(vectors, "upsert", lambda kind, entries: writes.extend((kind, entry) for entry in entries))
    assert vectors.index_new_items(db) == 0
    shortcut_url.enrich_shortcut_url(settings, db, item_id)
    db.update_event(event_id, "新标题", "新正文摘要", 0.6, [_row(db, item_id)])
    assert vectors.index_new_items(db) == 1
    assert vectors.index_new_events(db) == 1
    assert [(kind, row["memory_id"], row["text"].strip()) for kind, row in writes] == [
        ("items", item_id, "新标题\n新正文快照"), ("events", event_id, "新正文摘要"),
    ]
    assert vectors.index_new_items(db) == vectors.index_new_events(db) == 0


def test_vector_refresh_preserves_new_revision_during_embedding(settings, db, monkeypatch):
    configured = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    item_id = _submit(settings, db, {"text": "初始分享", "url": "https://example.test/article"})["ids"][0]
    db.execute("UPDATE raw_items SET content='第一版',extra_json='{}' WHERE memory_id=?", (item_id,))
    store = VectorStore(configured)
    written = []

    def edit_during_write(_kind, rows):
        if rows:
            written.append(rows[0]["text"].strip())
            if len(written) == 1:
                db.execute("UPDATE raw_items SET content='更新的第二版' WHERE memory_id=?", (item_id,))

    monkeypatch.setattr(store, "upsert", edit_during_write)
    assert store.index_new_items(db) == 1
    assert store.index_new_items(db) == 1
    assert store.index_new_items(db) == 0
    assert written == ["第一版", "更新的第二版"]


def test_shortcut_render_skips_playwright_and_stays_retryable_when_gpu_lock_busy(settings, db, web, monkeypatch, tmp_path):
    lock_path = tmp_path / "gpu.lock"
    cfg = replace(settings, values={**settings.values, "HEAVY_GPU_LOCK_FILE": str(lock_path)})
    url = "https://example.test/js-app"
    web.add(url, body=b"<html><body><div id='app'></div></body></html>")
    item_id = _submit(cfg, db, {"url": url})["ids"][0]

    chrome = tmp_path / "Google Chrome"
    chrome.write_text("", encoding="utf-8")
    cfg = replace(cfg, values={
        **cfg.values,
        "SHORTCUT_RENDERER": "playwright",
        "SHORTCUT_CHROME_PATH": str(chrome),
    })
    monkeypatch.setattr(shortcut_render, "sync_playwright", lambda: pytest.fail("Playwright must not launch while GPU locked"))

    with lock_path.open("w") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rendered = shortcut_render.render_url(cfg, db, url, deadline=_deadline())
        assert rendered is not None and rendered.status == "failed" and rendered.reason == "gpu_busy"

        state = shortcut_url.enrich_shortcut_url(cfg, db, item_id)
        assert state["reason"] == "gpu_busy" and state["status"] == "pending"
        assert shortcut_url.needs_url_enrichment(_row(db, item_id))

    partial_url = "https://example.test/partial-js"
    web.add(partial_url, body=b"<html><head><title>Preview</title><meta property='og:description' content='Short summary text.'></head><body></body></html>")
    partial_id = _submit(cfg, db, {"url": partial_url})["ids"][0]
    with lock_path.open("w") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for _ in range(4):
            partial_state = shortcut_url.enrich_shortcut_url(cfg, db, partial_id)
            assert partial_state["status"] == "partial" and partial_state["reason"] == "gpu_busy"
            assert partial_state["attempts"] == 0
            assert shortcut_url.needs_url_enrichment(_row(db, partial_id))

    short_parsed_url = "https://example.test/short-parsed"
    web.add(short_parsed_url, body=b"<html><title>Short</title><article><p>Brief note text.</p></article></html>")
    short_id = _submit(cfg, db, {"url": short_parsed_url})["ids"][0]
    with lock_path.open("w") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        short_state = shortcut_url.enrich_shortcut_url(cfg, db, short_id)
        assert short_state["status"] == "partial" and short_state["reason"] == "gpu_busy"
        assert short_state["attempts"] == 0
        assert shortcut_url.needs_url_enrichment(_row(db, short_id))

