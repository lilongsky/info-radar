import io
import json
import re
import shutil
import socket
import subprocess
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import media_cache, security
from app.collectors import rss
from app.config import Settings
from app.db import now
from app.jobs import digest
from app.main import create_app
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MemoryRetriever
from app.pipeline.analyze import Analyzer, _local_analyze
from app.pipeline.ingest import ingest
from app.schemas import CollectedItem, IngestItem

OWNER = {"Tailscale-User-Login": "owner@example.test"}
BVID = "BV1xx411c7mD"
VIDEO_URL = f"https://www.bilibili.com/video/{BVID}/"
COVER_URL = "https://i0.hdslb.com/bfs/archive/cover.png"


@pytest.fixture
def png():
    buffer = io.BytesIO()
    Image.new("RGB", (24, 16), "white").save(buffer, "PNG")
    return buffer.getvalue()


def _mock_http(monkeypatch, respond):
    transport = httpx.MockTransport(respond)
    monkeypatch.setattr(Settings, "http", lambda _self, _url, timeout=20: httpx.Client(
        transport=transport, timeout=timeout,
    ))


def _auth(settings):
    return {**OWNER, "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}


def _dns_answer(address):
    family = socket.AF_INET6 if ":" in address else socket.AF_INET
    sockaddr = (address, 443, 0, 0) if family == socket.AF_INET6 else (address, 443)
    return (family, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", sockaddr)


def test_coolapk_rich_rss_backfills_existing_item(settings, db, item, monkeypatch):
    spec = {"id": "coolapk_hot", "name": "酷安热榜", "source": "coolapk", "url": "https://rss.example.test/coolapk",
            "expected_interval_hours": 2}
    original = IngestItem.model_validate({
        **item, "source": spec["source"], "channel_id": spec["id"], "channel_name": spec["name"],
        "message_id": "coolapk-42", "content": "旧版保存的正文", "url": "https://www.coolapk.com/feed/42",
    })
    [item_id] = ingest([original], settings, db)
    assert db.rows("SELECT media_json FROM raw_items") == [{"media_json": "[]"}]

    feed = """<?xml version="1.0" encoding="utf-8"?>
    <rss version="2.0"><channel><title>酷安热榜</title><link>https://www.coolapk.com/</link>
      <description>酷安动态</description>
      <item><title>新版 &amp; 体验</title><guid isPermaLink="false">coolapk-42</guid>
        <link>https://www.coolapk.com/feed/42</link>
        <description><![CDATA[
          <p>第一批    更新&nbsp; <strong>已经</strong>
            发布。</p>
          <p><img data-src="//image.coolapk.com/first.png" src="https://image.coolapk.com/pixel.png"
                  alt="备用说明"></p>
          <p class="image-caption muted">更新&nbsp;  <em>设置</em>   截图</p>
          <div>改进    续航<br>继续使用。</div>
          <img src="http://image.coolapk.com/second.png" alt="性能   截图">
          <img src="https://image.coolapk.com/first.png#duplicate">
          <img src="https://image.coolapk.com/tracking.gif" width="1" height="1">
          <script>hidden content</script>
        ]]></description>
      </item>
    </channel></rss>"""

    def respond(request):
        assert str(request.url) == spec["url"]
        return httpx.Response(200, content=feed.encode())

    _mock_http(monkeypatch, respond)
    cache_ids = []
    monkeypatch.setattr(media_cache, "ensure_cached", lambda _settings, _db, media_id: cache_ids.append(media_id))

    assert rss.collect_source(settings, db, spec) == 0
    [row] = db.rows("SELECT memory_id,content,media_json FROM raw_items")
    assert row["memory_id"] == item_id
    assert row["content"] == "新版 & 体验\n第一批 更新 已经 发布。\n\n改进 续航\n继续使用。"
    images = json.loads(row["media_json"])
    assert [(image["url"], image["caption"], image["role"]) for image in images] == [
        ("https://image.coolapk.com/first.png", "更新 设置 截图", "inline"),
        ("http://image.coolapk.com/second.png", "性能 截图", "inline"),
    ]
    assert cache_ids == [image["media_id"] for image in images]
    assert {entry["media_id"] for entry in db.rows("SELECT media_id FROM media_assets")} == set(cache_ids)
    assert rss.collect_source(settings, db, spec) == 0
    assert db.rows("SELECT memory_id,content,media_json FROM raw_items") == [row]
    # The failed download leaves both images eligible for backfill on the next poll.
    assert cache_ids == [image["media_id"] for image in images] * 2


@pytest.mark.parametrize(("host", "address"), [
    ("cdn.coolapk.com", "10.0.0.1"),
    ("cdn.coolapk.com", "127.0.0.1"),
    ("cdn.coolapk.com", "::1"),
    ("coolapk.com.unlisted.test", None),
    ("notcoolapk.com", None),
])
def test_media_allowlist_and_public_dns(settings, db, monkeypatch, host, address):
    assert media_cache.allowed_host("coolapk.com", media_cache.CDN_HOSTS)
    assert media_cache.allowed_host("i0.hdslb.com", media_cache.CDN_HOSTS)
    assert not media_cache.allowed_host("image.coolapk.com.unlisted.test", media_cache.CDN_HOSTS)

    def resolve(name, port, **_kwargs):
        assert address is not None, "Unlisted hosts must be rejected before DNS"
        assert (name, port) == (host, 443)
        return [_dns_answer("8.8.8.8"), _dns_answer(address)]

    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    monkeypatch.setattr(media_cache, "_request_image", lambda *_: pytest.fail("Rejected address reached the network"))
    media_id = db.register_media(f"https://{host}/image.png", "coolapk")
    assert media_cache.ensure_cached(settings, db, media_id) is None
    assert db.get_media(media_id)["local_path"] is None
    assert not (settings.data / "media_cache").exists()


def test_media_revalidates_redirects_before_connecting(settings, db, monkeypatch):
    resolved = []

    def resolve(host, *_args, **_kwargs):
        resolved.append(host)
        return [_dns_answer("8.8.8.8" if host == "cdn.coolapk.com" else "127.0.0.1")]

    def redirect(scheme, host, addresses, path):
        assert (scheme, host, addresses, path) == ("https", "cdn.coolapk.com", ("8.8.8.8",), "/image.png")
        return "https://private.coolapk.com/image.png"

    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    monkeypatch.setattr(media_cache, "_request_image", redirect)
    media_id = db.register_media("https://cdn.coolapk.com/image.png", "coolapk")
    assert media_cache.ensure_cached(settings, db, media_id) is None
    assert resolved == ["cdn.coolapk.com", "private.coolapk.com"]


@pytest.mark.parametrize("tls_available", [True, False])
def test_media_http_url_and_atomic_cache_write(settings, db, monkeypatch, png, tls_available):
    media_id = db.register_media("http://i0.hdslb.com/cover art.png?size=large#preview", "bilibili")
    root = settings.data / "media_cache"
    final = root / f"{media_id}.png"
    monkeypatch.setattr(socket, "getaddrinfo", lambda *_a, **_kw: [_dns_answer("8.8.8.8")])
    schemes = []

    def request(scheme, host, addresses, path):
        schemes.append(scheme)
        assert (host, addresses, path) == ("i0.hdslb.com", ("8.8.8.8",), "/cover%20art.png?size=large")
        if scheme == "https" and not tls_available:
            raise OSError("TLS unavailable")
        return png

    monkeypatch.setattr(media_cache, "_request_image", request)
    original_replace = Path.replace
    renames = []

    def publish(temp, target):
        assert target == final and temp.parent == target.parent
        assert temp.read_bytes() == png and not target.exists()
        assert db.get_media(media_id)["local_path"] is None
        renames.append(temp)
        if len(renames) == 1:
            raise OSError("Interrupted before publication")
        return original_replace(temp, target)

    monkeypatch.setattr(Path, "replace", publish)
    assert media_cache.ensure_cached(settings, db, media_id) is None
    assert list(root.iterdir()) == []
    assert db.get_media(media_id)["local_path"] is None
    assert media_cache.ensure_cached(settings, db, media_id) == (final, "image/png")
    assert final.read_bytes() == png and list(root.iterdir()) == [final]
    assert len(renames) == 2 and all(not temp.exists() for temp in renames)
    asset = db.get_media(media_id)
    assert (asset["local_path"], asset["mime_type"], asset["width"], asset["height"]) == (str(final), "image/png", 24, 16)
    assert media_cache.ensure_cached(settings, db, media_id) == (final, "image/png")
    assert schemes == (["https"] if tls_available else ["https", "http"]) * 2


def test_media_endpoint_auth_and_cache_control(settings, db, monkeypatch, png):
    media_id = db.register_media(COVER_URL, "bilibili", role="cover")
    monkeypatch.setattr(media_cache, "_download", lambda *_: png)
    path = f"/api/media/{media_id}"
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        for headers, code in [
            ({}, 403),
            ({**_auth(settings), "Tailscale-User-Login": "other@example.test"}, 403),
            (OWNER, 401),
            ({**OWNER, "X-Radar-Token": "wrong"}, 401),
        ]:
            result = client.get(path, headers=headers)
            assert result.status_code == code
            assert result.headers["cache-control"] == "no-store"
        assert db.get_media(media_id)["local_path"] is None

        login = client.post("/api/auth/login", headers=OWNER, json={"token": settings.get("PWA_ACCESS_TOKEN")})
        assert login.status_code == 200
        result = client.get(path, headers=OWNER)
        assert result.status_code == 200
        assert result.content == png
        assert result.headers["content-type"] == "image/png"
        assert result.headers["cache-control"] == "private, max-age=604800, immutable"
        assert result.headers["x-content-type-options"] == "nosniff"
        missing = client.get("/api/media/missing", headers=OWNER)
        assert missing.status_code == 404 and missing.headers["cache-control"] == "no-store"


@pytest.mark.parametrize("path", ["/", "/sw.js", "/app.js", "/styles.css", "/manifest.json"])
def test_pwa_asset_security_headers(settings, path):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        response = client.get(path)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-cache"
    assert response.headers["content-security-policy"] == (
        "default-src 'self'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'"
    )
    if path == "/app.js":
        assert not re.search(r"\b(?:innerHTML|outerHTML|insertAdjacentHTML)\b", response.text)
        assert r"/^https?:\/\//i.test(url)" in response.text
        for name in ("getSourceSummary", "renderSourceCoverage", "consolidation-badge", "source-more-btn"):
            assert name in response.text
    if path == "/styles.css":
        for name in ("secondary-source-badge", "consolidation-badge", "source-more-btn", "extra-sources"):
            assert f".{name}" in response.text


def test_reader_displays_fallback_for_empty_email_items():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to execute the PWA rendering functions")
    app = Path(__file__).resolve().parents[1] / "app" / "web" / "app.js"
    script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const source = fs.readFileSync(process.argv[1], "utf8");
class Element {
  constructor(tag, text, className) {
    this.tag = tag;
    this.textContent = text || "";
    this.className = className || "";
    this.children = [];
  }
  get childElementCount() { return this.children.length; }
  append(...elements) {
    this.children.push(...elements.flatMap(element => element.fragment ? element.children : [element]));
  }
}
const document = {createDocumentFragment: () => Object.assign(new Element(), {fragment: true})};
const element = (tag, text, className) => new Element(tag, text, className);
const renderProse = (text, title) => text && text.trim() !== (title || "").trim() ? element("p", text) : null;
const renderMeta = () => element("div", "metadata");
const proxyImages = images => images || [];
const imageButton = () => element("button");
const renderVideoDetails = () => element("div", "video");
const detailSection = (_title, content) => content;
const render = vm.runInNewContext(source.slice(source.indexOf("function renderEventDetail("),
  source.indexOf("async function openReader(")) + "renderEventDetail;",
  {document, element, renderProse, renderMeta, proxyImages, imageButton, renderVideoDetails, detailSection});
const empty = {source: "email", content: "Subject", images: [], extra: {}};
const status = render({items: [empty]}, "Subject").children[0].children[0];
assert.equal(status.className, "detail-status");
assert.equal(status.textContent, "此邮件无纯文本正文（可能仅含未缓存图片），请前往原邮件客户端查看完整内容。");
const multiple = render({items: [empty, {...empty, content: ""}]}, "Subject");
assert.equal(multiple.children[0].children[1].className, "detail-status");
assert.equal(multiple.children[1].children[1].className, "detail-status");
assert.equal(render({items: [{...empty, source: "manual"}]}, "Subject").children[0].children[0].textContent,
  "暂无全文。");
for (const populated of [
  {...empty, content: "Body"},
  {...empty, images: [{caption: "", role: "inline"}]},
  {...empty, ocr_text: "Recognized text"},
  {...empty, extra: {bvid: "video"}},
]) {
  assert.ok(render({items: [populated]}, "Subject").children[0].children.every(child => child.className !== "detail-status"));
}
"""
    result = subprocess.run([node, "-e", script, str(app)], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_pwa_source_coverage_and_channel_links_toggle():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to execute the PWA rendering functions")
    app = Path(__file__).resolve().parents[1] / "app" / "web" / "app.js"
    script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const source = fs.readFileSync(process.argv[1], "utf8");
const section = (start, end) => source.slice(source.indexOf(start), source.indexOf(end));
class Element {
  constructor() {
    this.children = [];
    this.dataset = {};
    this.attributes = {};
    this.handlers = {};
  }
  append(...elements) {
    this.children.push(...elements.flatMap(element => element.fragment ? element.children : [element]));
  }
  setAttribute(key, value) { this.attributes[key] = value; }
  addEventListener(event, callback) { this.handlers[event] = callback; }
}
const document = {
  createElement: () => new Element(),
  createDocumentFragment: () => Object.assign(new Element(), {fragment: true}),
};
const {renderMeta, renderEventFooter} = vm.runInNewContext(
  section("function element(", "function proxyImages(")
    + section("const feedbackState = ", "function reportEvent(")
    + "({renderMeta, renderEventFooter});",
  {document}
);
const link = (source, channel_id, name) => ({source, channel_id, url: "https://example.test/" + name});
const sources = [
  link("tg_group", "one", "primary"), link("tg_group", "one", "same-channel"),
  link("tg_group", "one", "extra-message"),
  link("coolapk", "one", "coolapk"), link("coolapk", "one", "extra-coolapk"),
  link("tg_group", "two", "two"), link("wechat_mp", "three", "three"),
  {source: "qq_group", channel_id: "bad", url: "javascript:void(0)"},
];
const event = {
  source: "tg_group", primary_url: sources[0].url, sources,
  source_summary: {platform_count: 2, platforms: ["tg_group", "coolapk"], channel_count: 4, spectrum: [1, {}]},
  classification: {version: 99, categories: null},
};
const coverage = renderMeta(event, null).children;
const badges = coverage.filter(child => child.className === "source-badge secondary-source-badge");
assert.deepEqual(badges.map(badge => badge.dataset.source), ["coolapk"]);
assert.equal(coverage.find(child => child.className === "consolidation-badge").textContent, "整合 4 个来源");
const historical = renderMeta({source: "tg_group", sources: sources.slice(0, 6)}, null).children;
assert.equal(historical.find(child => child.className === "consolidation-badge").textContent, "整合 3 个来源");
assert.equal(renderMeta({source: "tg_group"}, null).children.length, 1);
const highlightedEvent = {
  highlighted: true, source: "tg_group",
  sources: [link("tg_group", "one", "tg"), link("coolapk", "two", "cool")],
  source_summary: {platform_count: 2, platforms: ["tg_group", "coolapk"], channel_count: 2},
};
const hiBadges = renderMeta(highlightedEvent, null).children.filter(c => c.className.includes("source-badge"));
assert.deepEqual(hiBadges.map(b => [b.textContent, b.dataset.source]), [["我的投喂", "manual"], ["TG", "tg_group"], ["酷安", "coolapk"]]);
const actions = renderEventFooter(event, null).children[0].children[0].children;
const primary = actions.find(child => child.className === "original-link");
assert.equal(primary.textContent, "原文 ↗");
assert.deepEqual(actions.filter(child => child.className === "source-link").map(child => child.href),
  [sources[1].url, sources[3].url]);
const toggle = actions.find(child => child.className === "source-more-btn");
const extra = actions.find(child => child.className === "extra-sources");
assert.equal(toggle.textContent, "+2 个来源");
assert.equal(toggle.attributes["aria-expanded"], "false");
assert.equal(extra.hidden, true);
assert.deepEqual(extra.children.map(child => child.href), [sources[5].url, sources[6].url]);
toggle.handlers.click();
assert.equal(toggle.attributes["aria-expanded"], "true");
assert.equal(extra.hidden, false);
toggle.handlers.click();
assert.equal(toggle.attributes["aria-expanded"], "false");
assert.equal(extra.hidden, true);
const liveFooter = renderEventFooter(event, null).children[0];
assert.equal(liveFooter.children[1].children.filter(child => child.className === "vote-btn").length, 2);

const urls = Array.from({length: 4}, (_, index) => `https://example.test/anonymous-${index}`);
const anonymous = urls.map(url => ({source: "tg_group", url}));
const snapshot = renderEventFooter({
  source: "tg_group", sources: [...anonymous, anonymous[2]], has_full_content: false, vote: 1, note: "历史批注",
}, null);
const [snapshotActions, snapshotCurate] = snapshot.children[0].children;
assert.equal(snapshotActions.children.find(child => child.className === "original-link").href, urls[0]);
assert.deepEqual(snapshotActions.children.filter(child => child.className === "source-link").map(child => child.href),
  urls.slice(1, 3));
const snapshotToggle = snapshotActions.children.find(child => child.className === "source-more-btn");
const snapshotExtra = snapshotActions.children.find(child => child.className === "extra-sources");
assert.equal(snapshotToggle.textContent, "+1 个来源");
snapshotToggle.handlers.click();
assert.equal(snapshotExtra.hidden, false);
assert.deepEqual(snapshotExtra.children.map(child => child.href), [urls[3]]);
assert.equal(snapshotActions.children.some(child => child.className === "expand-button"), false);
assert.equal(snapshotCurate.children.length, 0);
assert.equal(snapshot.children.length, 1);
"""
    result = subprocess.run([node, "-e", script, str(app)], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_local_analysis_cleans_source_prefix_and_extracts_points():
    prefix = "[酷安·数码热榜 11-25 08:10]"
    result = _local_analyze([{
        "source": "coolapk", "channel_name": "数码热榜", "ocr_text": "",
        "content": f"{prefix} 固件体验\n{prefix} 1. 更新   分批推送。\n2. 新增省电模式。\n3. 已修复待机故障。",
    }])
    assert result.title == "固件体验"
    assert result.summary == "更新 分批推送。新增省电模式。"
    assert result.key_points == ("更新 分批推送。", "新增省电模式。", "已修复待机故障。")


def test_magpie_structured_analysis_and_report_overview(settings, db, item, monkeypatch):
    settings = replace(settings, values={
        **settings.values, "MAGPIE_API_KEY": "fixture-key", "MAGPIE_BASE_URL": "https://magpie.example.test/v1",
    })
    ingest([IngestItem.model_validate({**item, "source": "coolapk", "content":
           "固件更新已开始分批推送，首批设备已收到更新。设置新增省电模式。联系 user@example.test"})], settings, db)
    prefix = "[酷安·数码热榜 11-25 08:10]"
    prompts = []

    def respond(request):
        assert str(request.url) == "https://magpie.example.test/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer fixture-key"
        body = json.loads(request.content)
        sent = json.loads(body["messages"][1]["content"])
        prompts.append(sent)
        if "items" in sent:
            assert sent["items"].startswith("[酷安·验收 ")
            assert "user@example.test" not in sent["items"] and "[邮箱]" in sent["items"]
            result = {
                "title": f"{prefix} 固件更新", "summary": f"{prefix} 固件更新：首批设备已开始推送。省电模式可在设置中开启。",
                "key_points": [f"{prefix} 1. 分批推送", "2. 新增省电模式", "分批推送"], "score": 0.82,
                "entities": ["固件", "固件", "省电模式"],
            }
        else:
            assert [row["source"] for row in sent["by_source"]] == ["coolapk", "bilibili"]
            assert sent["by_source"][0]["events"][0]["key_points"] == ["分批推送", "新增省电模式"]
            result = {
                "highlights": [f"{prefix} 多个设备获得续航更新。", "续航测试覆盖不同固件。"],
                "by_source": [{"source": "coolapk", "summary": f"{prefix} 更新正在分批进行。"}],
            }
        return httpx.Response(200, json={"choices": [
            {"finish_reason": "stop", "message": {"content": json.dumps(result, ensure_ascii=False)}},
        ]})

    _mock_http(monkeypatch, respond)
    analyzer = Analyzer(settings, MemoryRetriever(settings, db, MarkdownStore(settings.memory, db)))
    analysis = analyzer.analyze(db.rows("SELECT * FROM raw_items"))
    assert analysis.title == "固件更新" and analysis.summary == "首批设备已开始推送。省电模式可在设置中开启。"
    assert analysis.key_points == ("分批推送", "新增省电模式")
    assert analysis.score == 0.82 and analysis.entities == ("固件", "省电模式")
    overview = analyzer.summarize_report({
        "coolapk": [{"title": analysis.title, "summary": analysis.summary, "key_points": list(analysis.key_points)}],
        "bilibili": [{"title": "续航测评", "summary": "实际增幅为一小时。", "key_points": []}],
    })
    assert len(prompts) == 2
    assert overview == {
        "highlights": ["多个设备获得续航更新。", "续航测试覆盖不同固件。"],
        "by_source": [
            {"source": "coolapk", "label": "酷安", "count": 1, "summary": "更新正在分批进行。", "top_titles": ["固件更新"]},
            {"source": "bilibili", "label": "B站", "count": 1, "summary": "实际增幅为一小时。", "top_titles": ["续航测评"]},
        ],
    }


def test_digest_balances_collection_and_report_slots_by_source(settings, db, item):
    recent = datetime.now(timezone.utc) - timedelta(minutes=5)
    inputs = [
        IngestItem.model_validate({
            **item, "source": source, "message_id": f"{source}-{index}", "timestamp": stamp - timedelta(seconds=index),
            "content": f"{source} 独立报道第{index}篇\n新增的事实为条目{index}。",
        })
        for source, count, stamp in [
            ("coolapk", 65, recent), ("wechat_mp", 3, recent - timedelta(hours=4)), ("xiaoheihe", 2, recent - timedelta(hours=5)),
        ]
        for index in range(count)
    ]
    assert len(ingest(inputs, settings, db)) == 70
    configured = replace(settings, values={**settings.values, "CONSOLIDATE_ENABLED": "false"})
    result = digest.run(configured, "am")
    assert result["events"] == 17
    analyzed = db.rows("SELECT r.source FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id")
    assert Counter(row["source"] for row in analyzed) == {"coolapk": 15, "wechat_mp": 3, "xiaoheihe": 2}
    [saved] = db.rows("SELECT * FROM reports WHERE memory_id=?", (result["report_id"],))
    content = json.loads(saved["content"])
    assert Counter(event["source"] for event in content["events"]) == {"coolapk": 12, "wechat_mp": 3, "xiaoheihe": 2}
    assert {row["source"]: row["count"] for row in content["overview"]["by_source"]} == {
        "coolapk": 12, "wechat_mp": 3, "xiaoheihe": 2,
    }
    assert 1 <= len(content["overview"]["highlights"]) <= 4
    markdown = (settings.data / "reports" / f"{saved['day']}_am.md").read_text()
    assert all(label in markdown for label in ("## 本期要点总览", "酷安（12 条）", "公众号（3 条）", "小黑盒（2 条）"))
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        response = client.get("/api/reports/latest", headers=_auth(settings))
        assert response.status_code == 200
        assert response.json()[0]["content"] == content


def test_legacy_report_hydration_and_full_detail(settings, db, item):
    media_id = db.register_media(COVER_URL, "bilibili", role="cover", caption="旧版封面")
    db.execute("UPDATE media_assets SET ocr_text=?,vision_text=? WHERE media_id=?", ("封面识别", "封面描述", media_id))
    prefix = "[B站·旧频道 11-25 08:10]"
    title = "旧版视频标题"
    body = "新版固件已发布。新版本增加待机模式。"
    full_text = f"{title}\n{body}\n" + "完整正文" * 1700 + "最后一句。"
    [item_id] = ingest([CollectedItem.model_validate({
        **item, "source": "bilibili", "channel_id": "legacy_channel", "channel_name": "旧频道", "author": "旧作者",
        "content": f"{prefix} {full_text}", "url": VIDEO_URL,
        "media": [{"media_id": media_id, "url": COVER_URL, "role": "cover", "caption": "本文封面"}],
        "extra": {"bvid": BVID, "owner": {"name": "旧版 UP 主"}, "cover_ocr": "封面识别", "cover_vision": "封面描述",
                  "subtitle_status": "needs_cookie", "hot_comments": [{"text": "旧版评论", "like": 8}]},
    })], settings, db)
    [raw] = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
    event_id = db.add_event(f"{prefix} {title}", f"{prefix} {body}", 0.72, [raw])
    sources = [{name: raw[name] for name in ("source", "channel_name", "timestamp", "url")}]
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps(sources), event_id))
    legacy = {"events": [
        {"memory_id": event_id, "title": f"{prefix} {title}", "summary": f"{prefix} {body}", "score": 0.72, "sources": sources},
        {"memory_id": "snapshot", "title": "历史条目", "summary": "仅保存在旧报中。", "score": 0.5,
         "sources": [{"source": "manual", "url": "javascript:void(0)"}]},
    ]}
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        "legacy-report", "2026-11-24", "pm", now(), json.dumps(legacy, ensure_ascii=False),
    ))

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        headers = _auth(settings)
        response = client.get("/api/reports/latest", headers=headers)
        assert response.status_code == 200
        [report] = response.json()
        content = report["content"]
        assert content["headline"] == "晚报" and content["llm_enabled"] is False
        assert content["overview"]["highlights"] == [body, "仅保存在旧报中。"]
        assert [(row["source"], row["count"]) for row in content["overview"]["by_source"]] == [
            ("bilibili", 1), ("manual", 1),
        ]
        event, snapshot = content["events"]
        assert event["memory_id"] == event_id and event["title"] == title and event["summary"] == body
        assert event["key_points"][:2] == ["视频内容「新版固件已发布。」", "封面文字「封面识别」，封面画面「封面描述」"]
        assert event["author"] == "旧作者" and event["channel_id"] == "legacy_channel" and event["score"] == 0.72
        assert event["primary_url"] == VIDEO_URL and event["has_full_content"] is True
        assert event["sources"][0]["author"] == "旧作者" and len(event["sources"]) == 1
        assert event["source_summary"] == {"channel_count": 1, "platform_count": 1, "platforms": ["bilibili"],
                                           "merged_count": 0, "corroboration_bonus": 0.0, "spectrum": None}
        assert event["classification"] is None and event["meta"] == {}
        assert event["images"][0]["caption"] == "本文封面" and event["video_meta"]["cover_vision"] == "封面描述"
        assert event["video_meta"]["subtitle_status"] == "needs_cookie" and event["video_meta"]["has_subtitles"] is False
        assert event["video_meta"]["hot_comments_count"] == 1 and event["video_meta"]["danmaku_count"] == 0
        assert snapshot["has_full_content"] is False and snapshot["title"] == "历史条目"
        assert snapshot["primary_url"] is None and snapshot["sources"][0]["url"] is None
        assert client.get("/api/reports/legacy-report", headers=headers).json() == report

        response = client.get(f"/api/events/{event_id}", headers=headers)
        assert response.status_code == 200
        assert response.json()["meta"] == {} and response.json()["perspectives"] == []
        [entry] = response.json()["items"]
        assert entry["content"] == full_text and len(entry["content"]) > 6000
        assert entry["author"] == "旧作者" and entry["timestamp"] == raw["timestamp"] and entry["url"] == VIDEO_URL
        assert entry["images"][0]["proxy_url"] == event["images"][0]["proxy_url"]
        assert entry["extra"]["author"] == "旧版 UP 主"
        assert entry["extra"]["hot_comments"] == [{"text": "旧版评论", "author": "", "likes": 8}]
        assert entry["extra"]["tags"] == [] and entry["extra"]["danmaku"] == []
        assert client.get("/api/events/snapshot", headers=headers).status_code == 404
        db.execute("UPDATE events SET status='archived' WHERE memory_id=?", (event_id,))
        assert client.get(f"/api/events/{event_id}", headers=headers).status_code == 404


def test_report_source_coverage_and_detail_perspectives(settings, db, item):
    originals = [
        CollectedItem.model_validate({
            **item, "source": source, "channel_id": "official", "channel_name": channel,
            "url": f"https://example.test/{source}/release", "content": statement,
        })
        for source, channel, statement in [
            ("tg_group", "维护频道", "星洲固件已上线。"), ("coolapk", "酷安论坛", "论坛确认固件已上线。"),
        ]
    ]
    ids = db.ingest([(row, "") for row in originals])
    stored_items = [db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))[0] for item_id in ids]
    perspectives = [{"source": row.source, "channel_name": row.channel_name, "summary": row.content, "url": row.url}
                    for row in originals]
    event_id = db.add_event("星洲固件上线", "星洲固件已上线。", 0.82, stored_items,
                            meta={"consolidation": {"corroboration_bonus": 0.02, "perspectives": perspectives}})
    digest.run(settings, "am")

    with TestClient(create_app(settings), base_url="https://radar.test", headers=_auth(settings)) as client:
        [event] = client.get("/api/reports/latest").json()[0]["content"]["events"]
        assert event["primary_url"] == originals[0].url
        assert event["source_summary"] == {
            "channel_count": 2, "platform_count": 2, "platforms": ["tg_group", "coolapk"], "merged_count": 0,
            "corroboration_bonus": 0.02, "spectrum": None,
        }
        detail = client.get(f"/api/events/{event_id}").json()
        assert detail["perspectives"] == perspectives
        assert {row["memory_id"] for row in detail["items"]} == set(ids)
