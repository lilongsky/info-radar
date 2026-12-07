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
    if path == "/":
        html = response.text
        tabs = re.search(r'<div id="reader-tabs"[^>]*role="tablist"[^>]* hidden>(.*?)</div>', html, re.S)
        assert tabs and html.index('id="reader-meta"') < tabs.start() < html.index('id="reader-body"')
        assert re.findall(r'data-reader-tab="([^"]+)"', tabs[1]) == ["analysis", "timeline", "raw"]
        actions = re.search(r'<div class="reader-header-actions">(.*?)</div>', html, re.S)
        assert actions and re.search(r'<button id="reader-probe"[^>]*>深挖此话题</button>', actions[1])
        assert re.search(r'<p id="reader-probe-time"[^>]* hidden></p>', html)
        assert re.search(r'<p id="reader-probe-status"[^>]*role="status"></p>', html)
        assert re.findall(r"<script\b[^>]*>.*?</script>", html, re.S) == ['<script type="module" src="/app.js"></script>']
        assert not re.search(r"<style\b|\s(?:style|on\w+)\s*=", html, re.I)
    if path == "/app.js":
        assert not re.search(r"\b(?:innerHTML|outerHTML|insertAdjacentHTML)\b", response.text)
        assert r"/^https?:\/\//i.test(url)" in response.text
        for name in ("getSourceSummary", "renderSourceCoverage", "consolidation-badge", "source-more-btn",
                     "#reader-tabs", "renderVerification", "renderComparison", "renderTopicTimeline", "topicDetailCache",
                     "detail.story_link", "detail.source_profiles", "/api/topics/", "story-delta-callout"):
            assert name in response.text
    if path == "/styles.css":
        for name in ("secondary-source-badge", "consolidation-badge", "source-more-btn", "extra-sources", "reader-tabs",
                     "topic-badge", "comparison-badge", "conflict-badge", "conflict-positions", "topic-timeline"):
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
const isChatItem = () => false;
const renderChatTranscript = () => null;
const render = vm.runInNewContext(source.slice(source.indexOf("function renderEventDetail("),
  source.indexOf("const readerList =")) + "renderEventDetail;",
  {document, element, renderProse, renderMeta, proxyImages, imageButton, renderVideoDetails, detailSection,
    isChatItem, renderChatTranscript});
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
  get childElementCount() { return this.children.length; }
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
const {renderMeta, renderEventFooter, renderEvent} = vm.runInNewContext(
  section("function element(", "function proxyImages(")
    + section("const feedbackState = ", "function reportEvent(")
    + section("function reportEvent(", "/* Reports View */")
    + "({renderMeta, renderEventFooter, renderEvent});",
  {document, renderPreviewMedia: () => null}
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
assert.equal(coverage.find(child => child.className === "consolidation-badge cross-platform-badge").textContent, "跨 2 平台 · 4 来源");
const historical = renderMeta({source: "tg_group", sources: sources.slice(0, 6)}, null).children;
assert.equal(historical.find(child => child.className === "consolidation-badge cross-platform-badge").textContent, "跨 2 平台 · 3 来源");
const sameSource = renderMeta({
  source: "tg_group",
  sources: [link("tg_group", "one", "a"), link("tg_group", "two", "b"), link("tg_group", "three", "c"), link("tg_group", "four", "d")],
  source_summary: {platform_count: 1, platforms: ["tg_group"], channel_count: 4},
}, null).children;
assert.equal(sameSource.find(child => child.className === "consolidation-badge same-source-badge").textContent, "同源折叠 4 频道");
assert.equal(renderMeta({source: "tg_group"}, null).children.length, 1);
const story = {topic_title: "<b>部署专题</b>", delta: "开放推送", shift: "进入稳定版"};
const assessed = renderMeta({...event, story_link: story, conflict_count: 2, has_comparison: true}, null).children;
assert.equal(assessed.find(child => child.className === "topic-badge").textContent, "专题 · <b>部署专题</b>");
assert.equal(assessed.find(child => child.className === "conflict-badge").textContent, "2 处分歧");
assert.equal(assessed.some(child => child.className === "comparison-badge"), false);
const compared = renderMeta({...event, has_comparison: true}, null).children;
assert.equal(compared.find(child => child.className === "comparison-badge").textContent, "多方视角");
const storyCard = renderEvent({...event, title: "固件进展", story_link: story, has_full_content: false}, []);
const copy = storyCard.children.find(child => child.className === "event-preview").children[0];
assert.equal(copy.children.find(child => child.className === "story-delta-callout").textContent,
  "今日增量：开放推送 · 风向：进入稳定版");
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


@pytest.fixture
def run_reader_js():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is required to execute the PWA reader")
    app = Path(__file__).resolve().parents[1] / "app" / "web" / "app.js"
    harness = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

class Element extends EventTarget {
  constructor(tag = "div") {
    super();
    this.tag = tag;
    this.children = [];
    this.dataset = {};
    this.style = {};
    this.attributes = new Map();
    this.className = this.text = this.value = "";
    const classes = () => this.className.split(/\s+/).filter(Boolean);
    this.classList = {
      contains: name => classes().includes(name),
      add: name => { this.className = [...new Set([...classes(), name])].join(" "); },
      remove: (...names) => { this.className = classes().filter(name => !names.includes(name)).join(" "); },
      toggle: (name, force = !classes().includes(name)) => {
        if (force) this.classList.add(name);
        else this.classList.remove(name);
        return force;
      },
    };
  }
  set textContent(value) { this.text = String(value ?? ""); this.children = []; }
  get textContent() { return this.text + this.children.map(child => child.textContent).join(""); }
  get childElementCount() { return this.children.length; }
  append(...nodes) {
    for (const node of nodes.flatMap(node => node?.tag === "#fragment" ? node.children : [node])) {
      if (!(node instanceof Element)) continue;
      node.parent = this;
      this.children.push(node);
    }
  }
  prepend(node) { node.parent = this; this.children.unshift(node); }
  replaceChildren(...nodes) { this.textContent = ""; this.append(...nodes); }
  setAttribute(name, value) { this.attributes.set(name, String(value)); }
  getAttribute(name) { return this.attributes.get(name) ?? null; }
  removeAttribute(name) { this.attributes.delete(name); }
  matches(selector) {
    if (selector.startsWith("#")) return this.id === selector.slice(1);
    if (selector.startsWith(".")) return this.classList.contains(selector.slice(1));
    if (selector === "[data-reader-tab]") return "readerTab" in this.dataset;
    if (selector === "[data-report-event-id]") return "reportEventId" in this.dataset;
    if (selector === "[data-feedback-id]") return "feedbackId" in this.dataset;
    return this.tag === selector;
  }
  querySelectorAll(selector) {
    const [parent, child] = selector.split(" ");
    if (child) return this.querySelectorAll(parent).flatMap(node => node.querySelectorAll(child));
    return this.children.flatMap(node => [
      ...(node.matches(selector) ? [node] : []), ...node.querySelectorAll(selector),
    ]);
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] ?? null; }
  closest(selector) { return this.matches(selector) ? this : this.parent?.closest(selector) ?? null; }
  contains(node) { return this === node || this.children.some(child => child.contains(node)); }
  getBoundingClientRect() { return {bottom: 0, top: 0}; }
  focus() {}
  showModal() { this.open = true; }
  close() { this.open = false; this.dispatchEvent(new Event("close")); }
  click() { this.dispatchEvent(new Event("click")); }
}

const body = new Element("body");
const nodes = new Map();
function mount(id, parent = body, tag) {
  const node = new Element(tag);
  node.id = id;
  nodes.set(id, node);
  parent.append(node);
  return node;
}
const dialog = mount("reader-dialog", body, "dialog");
const readerHeader = mount("reader-header", dialog);
const probeButton = mount("reader-probe", readerHeader, "button");
const probeTime = mount("reader-probe-time", dialog, "p");
const probeStatus = mount("reader-probe-status", dialog, "p");
const readerBody = mount("reader-body", dialog);
const standaloneProbe = mount("reader-probe-panel", dialog);
const tabs = mount("reader-tabs", dialog);
const tab = name => nodes.get("reader-tab-" + name);
for (const name of ["analysis", "timeline", "raw"]) {
  mount("reader-tab-" + name, tabs, "button").dataset.readerTab = name;
}
const grabber = new Element();
grabber.className = "sheet-grabber";
dialog.append(grabber);
mount("image-lightbox").append(new Element("figure"));
const pinnedRow = new Element();
pinnedRow.className = "memory-pinned";
const memory = mount("memory");
memory.append(pinnedRow);
const subtitle = new Element();
subtitle.className = "row-subtitle";
mount("constitution-row", pinnedRow).append(subtitle);
mount("notes", memory);
const noteForm = mount("note-form", memory, "form");
noteForm.hidden = true;
const editorHead = new Element();
editorHead.className = "editor-head";
noteForm.append(editorHead);
mount("note-type-badge", editorHead, "span");
mount("note-title", editorHead, "h3");
mount("note-desc", editorHead, "p");
mount("note-dirty", noteForm, "span");
mount("note-save", noteForm, "button");
const noteLabel = new Element("label");
noteLabel.setAttribute("for", "note-text");
noteLabel.textContent = "记忆正文";
noteForm.append(noteLabel);
mount("note-text", noteForm, "textarea").labels = [noteLabel];
const document = Object.assign(new EventTarget(), {
  body, documentElement: new Element("html"),
  createElement: tag => new Element(tag),
  createDocumentFragment: () => new Element("#fragment"),
  querySelectorAll: selector => body.querySelectorAll(selector),
  querySelector: selector => {
    if (!/^#[\w-]+$/.test(selector)) return body.querySelector(selector);
    const id = selector.slice(1);
    return nodes.get(id) || mount(id);
  },
});
const $ = selector => document.querySelector(selector);
$("#content").hidden = true;

const replies = new Map();
const requests = [];
const unexpected = [];
function respond(path, payload, method = "GET", status = 200) {
  const key = method + " " + path;
  if (!replies.has(key)) replies.set(key, []);
  replies.get(key).push({payload, status});
}
async function fetch(path, {method, body, headers, signal}) {
  requests.push({path, method, body: body && JSON.parse(body), headers, signal});
  const key = method + " " + path;
  const queue = replies.get(key);
  if (!queue?.length) {
    unexpected.push(key);
    throw new Error("Unexpected fetch: " + key);
  }
  // Let deferred responses arrive even after abort so the reader's own guards run.
  const reply = queue.shift();
  const payload = await reply.payload;
  return {ok: reply.status >= 200 && reply.status < 300, status: reply.status,
    headers: {get: () => null}, json: async () => payload};
}
function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return {promise, resolve};
}
const signal = () => new AbortController().signal;
const settle = () => new Promise(resolve => setImmediate(resolve));
function assertTab(name) {
  assert.equal(tabs.hidden, false);
  assert.equal(tab(name).hidden, false);
  assert.equal(tab(name).getAttribute("aria-selected"), "true");
  assert.equal(readerBody.getAttribute("aria-labelledby"), tab(name).id);
}

respond("/api/reports/latest?full_limit=1", []);
respond("/api/email/actions?limit=1", {pending_count: 0});
respond("/api/undercurrent?limit=1", {findings: [], count: 0});
const context = vm.createContext({
  document, fetch, AbortController, URL, navigator: {},
  window: Object.assign(new EventTarget(), {innerWidth: 1200, scrollY: 0, scrollTo() {}}),
  localStorage: {getItem: () => null, setItem() {}},
  setTimeout: (callback, delay) => setTimeout(callback, delay).unref(),
  clearTimeout,
});
const app = process.argv[1];
const startup = vm.runInContext('"use strict";\n' + fs.readFileSync(app, "utf8"), context, {filename: app});
const {openReader, fetchEventDetail, eventDetailCache, fetchTopicDetail, topicDetailCache,
  renderEventFooter, reports, show} = vm.runInContext(
  `({openReader, fetchEventDetail, eventDetailCache, fetchTopicDetail, topicDetailCache,
    renderEventFooter, reports, show})`, context,
);
const topic = {memory_id: "topic-id", slug: "firmware-tracking", title: "固件跟进", description: "追踪推送进展"};
const topicPath = "/api/topics/" + topic.memory_id;
const slugPath = "/api/topics/" + topic.slug;
"""

    def run(scenario):
        script = harness + """
(async () => {
  await startup;
  assert.match($("#reports").textContent, /暂无日报/);
""" + scenario + """
  assert.deepEqual(unexpected, []);
  assert.deepEqual([...replies].filter(([, queue]) => queue.length).map(([key]) => key), []);
})().then(() => console.log("passed"), error => {
  console.error(error);
  process.exitCode = 1;
});
"""
        result = subprocess.run([node, "-e", script, str(app)], capture_output=True, text=True, timeout=10)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == "passed"

    return run


def test_pwa_reader_hides_probe_action_on_older_server(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "legacy", title: "原始简报"};
respond("/api/events/legacy", {items: [{content: "既有简报全文"}]});
await openReader(event, new Element("button"));
assert.match(readerBody.textContent, /既有简报全文/);
assert.equal(probeButton.hidden, true);
assert.equal(probeTime.hidden, true);
assert.equal(standaloneProbe.hidden, true);
probeButton.click();
assert.equal(requests.some(request => request.method === "POST"), false);
""")


def test_pwa_report_cards_show_probe_badges(run_reader_js):
    run_reader_js(r"""
const events = [
  {title: "联网核实", has_probe: true, probe_counts: {web: 2}},
  {title: "本地深挖", has_probe: true, probe_counts: {local_archive: 1, web: 0}},
  {title: "缺少计数", has_probe: true},
  {title: "尚未深挖", has_probe: false, probe_counts: {web: 2}},
].map((event, index) => ({memory_id: "event-" + index, source: "coolapk", ...event}));
respond("/api/reports/latest?full_limit=1", [{day: "2026-11-24", edition: "am", content: {events}}]);
assert.equal(await reports(), true);
const badges = $("#reports").querySelectorAll(".event-card").map(card => card.querySelector(".probe-badge"));
assert.deepEqual(badges.filter(badge => !badge.hidden).map(badge => badge.textContent),
  ["已联网核实", "已主动深挖", "已主动深挖"]);
assert.equal(badges[0].dataset.verified, "true");
assert.equal(badges[3].hidden, true);
""")


def test_pwa_reader_submits_probe_and_renders_structured_evidence(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release/v3 +1", title: "开始推送", source: "coolapk", has_comparison: true};
const eventPath = "/api/events/release%2Fv3%20%2B1";
const path = eventPath + "/probe";
const comparison = summary => ({stances: [{label: "实测反馈", summary, sources: ["酷安论坛"]}]});
const reportsPath = "/api/reports/latest?full_limit=1";
const report = {day: "2026-11-24", edition: "am", content: {events: [event]}};
const otherEdition = {...report, edition: "pm", content: {events: [{...event}]}};
respond(reportsPath, [report, otherEdition]);
assert.equal(await reports(), true);
const card = $("#reports").querySelector(".event-card");
const previousStamp = new Date(Date.now() - 10 * 60_000).toISOString();
respond(eventPath, {
  comparison: comparison("旧对比"), probe: {trigger: "auto", probed_at: previousStamp, summary: "自动补充"},
});
card.querySelector(".expand-button").click();
await settle();
assertTab("analysis");
assert.equal(readerHeader.querySelector("#reader-probe"), probeButton);
assert.equal(probeButton.hidden, false);
assert.equal(probeButton.textContent, "重新深挖");
assert.equal(probeTime.hidden, false);
assert.match(probeTime.textContent, /^上次深挖：\d{2}-\d{2} \d{2}:\d{2}（10 分钟前）$/);
assert.match(readerBody.querySelector(".probe-panel").textContent, /自动深挖.*自动补充/);

const pending = deferred();
respond(path, pending.promise, "POST");
probeButton.click();
assert.equal(probeButton.disabled, true);
assert.equal(probeButton.textContent, "正在深挖…");
assert.equal(probeButton.getAttribute("aria-busy"), "true");
probeButton.click();
const submissions = requests.filter(request => request.path === path);
assert.deepEqual(submissions.map(request => request.method), ["POST"]);
assert.equal(submissions[0].headers["X-Radar-Request"], "1");

const announcement = "https://example.test/announcement";
const review = "http://example.test/review";
const claim = "<img src=x onerror=alert(1)>公告确认分批推送";
const probe = {
  trigger: "manual", probed_at: new Date().toISOString(), summary: "厂商公布了分批推送范围。",
  findings: [
    {claim, kind: "web_brave", source: "厂商公告", url: announcement},
    {claim: "档案有历史版本", kind: "local_archive", source: "版本档案", url: ""},
    {claim: "群聊补充机型", kind: "local_chat", source: "qq_group", url: "javascript:alert(1)"},
    {claim: "评测复现推送", kind: "web_tavily", source: "媒体评测", url: "//example.test/review"},
  ],
  chat_highlights: [
    {channel_name: "固件测试群", source: "qq_group", channel_tier: "high", snippet: "两台设备收到推送"},
    {channel_name: "一般讨论群", source: "wechat_group", channel_tier: "normal", snippet: "仍在等待"},
  ],
  web_sources: [
    {title: "公告原文", url: announcement, provider: "brave", snippet: "更新分批开放"},
    {title: "媒体实测", url: review, provider: "tavily", snippet: "首批支持三款设备"},
    {title: "无效网址", url: "https://", provider: "brave"},
    {title: "不安全网页", url: "JaVaScRiPt:alert(1)", provider: "brave"},
    {title: "数据网址", url: "data:text/html,<script>alert(1)</script>", provider: "tavily"},
  ],
  counts: {local_chat: 1, local_archive: 1, web: 2},
};
const detail = {comparison: comparison("新对比"), items: [{content: "刷新后的原始素材"}], probe};
pending.resolve({ok: true, event_id: event.memory_id, probe, detail});
await settle();
assertTab("analysis");
assert.match(readerBody.textContent, /各方表述对比.*新对比/);
assert.equal(probeButton.disabled, false);
assert.equal(probeButton.textContent, "重新深挖");
assert.equal(probeButton.getAttribute("aria-busy"), null);
assert.equal(probeTime.hidden, false);
assert.match(probeTime.textContent, /^上次深挖：\d{2}-\d{2} \d{2}:\d{2}（刚刚）$/);
assert.equal(probeStatus.textContent, "");
const panel = readerBody.querySelector(".probe-panel");
assert.equal(panel.querySelector("h3").textContent, "主动深挖补充");
assert.equal(panel.querySelector("time").dateTime, probe.probed_at);
assert.match(panel.textContent, /手动深挖.*厂商公布了分批推送范围/);
const [findings, chats, sources] = panel.querySelectorAll(".probe-list");
assert.deepEqual(findings.querySelectorAll(".analysis-tag").map(tag => tag.textContent),
  ["Brave 检索", "存量档案", "群聊打捞", "Tavily 核验"]);
assert.equal(findings.querySelector("p").textContent, claim);
assert.match(findings.textContent, /厂商公告.*档案有历史版本.*QQ.*群聊补充机型/);
assert.equal(panel.querySelector("img"), null);
assert.deepEqual(chats.children.map(row => row.textContent), ["固件测试群★QQ 群两台设备收到推送", "一般讨论群微信群仍在等待"]);
assert.deepEqual(sources.querySelectorAll(".analysis-tag").map(tag => tag.textContent), ["Brave", "Tavily"]);
assert.match(sources.textContent, /公告原文.*更新分批开放.*媒体实测.*首批支持三款设备/);
assert.deepEqual(panel.querySelectorAll("a").map(link => [link.href, link.target, link.rel]),
  [announcement, announcement, review].map(href => [href, "_blank", "noopener noreferrer"]));
assert.equal($("#reports").querySelector(".event-card"), card);
assert.equal(card.querySelector(".probe-badge").textContent, "已联网核实");
assert.equal(card.querySelector(".probe-badge").hidden, false);
for (const {content} of [report, otherEdition]) {
  const [entry] = content.events;
  assert.equal(entry.has_probe, true);
  assert.deepEqual(entry.probe_counts, probe.counts);
  assert.equal(entry.probe_summary, probe.summary);
}
const cached = await fetchEventDetail(event.memory_id, signal());
assert.equal(cached.probe, probe);
assert.equal(cached.items[0].content, "刷新后的原始素材");
""")


def test_pwa_reader_renders_single_source_probe_and_accepts_probe_only_response(run_reader_js):
    run_reader_js(r"""
const initial = {trigger: "auto", summary: "事件自带的补充证据"};
const event = {memory_id: "single", title: "单源消息", source: "manual", probe: initial};
const path = "/api/events/single";
respond(path, {items: [{content: "保留单源全文"}]});
await openReader(event, new Element("button"));
assert.equal(tabs.hidden, true);
assert.equal(probeButton.hidden, false);
assert.equal(standaloneProbe.hidden, false);
assert.match(standaloneProbe.textContent, /自动深挖.*事件自带的补充证据/);

const probe = {trigger: "manual", summary: "找到存量档案。", counts: {local_archive: 1, web: 0}};
respond(path + "/probe", {ok: true, event_id: event.memory_id, probe}, "POST");
probeButton.click();
await settle();
assert.equal(tabs.hidden, true);
assert.match(readerBody.textContent, /保留单源全文/);
assert.match(standaloneProbe.textContent, /手动深挖.*找到存量档案/);
assert.equal($("#reader-meta").querySelector(".probe-badge").textContent, "已主动深挖");
const cached = await fetchEventDetail(event.memory_id, signal());
assert.equal(cached.probe, probe);
assert.equal(cached.items[0].content, "保留单源全文");
""")


def test_pwa_probe_web_sources_use_host_for_blank_titles(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送"};
const sources = [
  {title: "", url: "https://news.example.test/release", snippet: "厂商公告全文"},
  {title: " \t\n", url: "http://updates.example.test:8080/details", snippet: "更新适用机型"},
  {title: "", url: "javascript:alert(1)", snippet: "不安全网址"},
];
respond("/api/events/release", {probe: {trigger: "manual", web_sources: sources}});
await openReader(event, new Element("button"));

assert.equal(standaloneProbe.hidden, false);
const links = standaloneProbe.querySelectorAll("a");
assert.deepEqual(links.map(link => [
  link.href, link.querySelector(".probe-web-title").textContent, link.target, link.rel,
]), [
  [sources[0].url, "news.example.test", "_blank", "noopener noreferrer"],
  [sources[1].url, "updates.example.test", "_blank", "noopener noreferrer"],
]);
assert.match(links[0].textContent, /厂商公告全文/);
assert.match(links[1].textContent, /更新适用机型/);
""")


def test_pwa_probe_failure_restores_the_reader_action_and_allows_retry(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "single", title: "单源消息", source: "manual"};
const path = "/api/events/single";
respond(path, {items: [{content: "仍可阅读的全文"}], probe: null});
await openReader(event, new Element("button"));

respond(path + "/probe", {detail: "Internal Server Error"}, "POST", 500);
probeButton.click();
assert.equal(probeButton.disabled, true);
await settle();
assert.equal(dialog.open, true);
assert.match(readerBody.textContent, /仍可阅读的全文/);
assert.equal(probeStatus.textContent, "深挖失败，请稍后重试。");
assert.equal(probeButton.disabled, false);
assert.equal(probeButton.textContent, "深挖此话题");
assert.equal(probeTime.hidden, true);
assert.equal(probeButton.getAttribute("aria-busy"), null);

respond(path + "/probe", {ok: true, probe: {trigger: "manual", probed_at: "2026-11-24T10:30:00Z", summary: "已完成重试"}}, "POST");
probeButton.click();
assert.equal(probeStatus.textContent, "");
await settle();
assert.match(standaloneProbe.textContent, /已完成重试/);
assert.equal(probeButton.textContent, "重新深挖");
assert.equal(probeTime.hidden, false);
assert.match(probeTime.textContent, /^上次深挖：\d{2}-\d{2} \d{2}:\d{2}/);
""")


def test_pwa_probe_opens_analysis_for_multiple_sources_while_detail_loads(run_reader_js):
    run_reader_js(r"""
const event = {
  memory_id: "multi", title: "多源消息", sources: [{source: "coolapk"}, {source: "tg_group"}], has_probe: false,
};
const path = "/api/events/multi";
const earlier = deferred();
respond(path, earlier.promise);
const opening = openReader(event, new Element("button"));
const detailRequest = requests.at(-1);
const probe = {trigger: "manual", summary: "对比了两个来源。"};
respond(path + "/probe", {ok: true, probe, detail: {...event, probe}}, "POST");
probeButton.click();
await settle();
assertTab("analysis");
assert.equal(detailRequest.signal.aborted, true);
assert.equal(standaloneProbe.hidden, true);
assert.match(readerBody.querySelector(".probe-panel").textContent, /对比了两个来源/);

earlier.resolve({...event, items: [{content: "过期的全文"}]});
await opening;
assertTab("analysis");
assert.match(readerBody.querySelector(".probe-panel").textContent, /对比了两个来源/);
""")


def test_pwa_probe_completion_during_report_reload_leaves_cards_and_other_reader_unchanged(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", source: "coolapk", has_probe: false};
const reportsPath = "/api/reports/latest?full_limit=1";
const edition = event => [{day: "2026-11-24", edition: "am", content: {events: [{...event}]}}];
respond(reportsPath, edition(event));
assert.equal(await reports(), true);
const earlierDetail = deferred();
respond("/api/events/release", earlierDetail.promise);
const opening = openReader(event, new Element("button"));
const pending = deferred();
respond("/api/events/release/probe", pending.promise, "POST");
probeButton.click();

const staleReports = deferred();
const staleSnapshot = edition(event);
respond(reportsPath, staleReports.promise);
const reloading = reports();
respond("/api/events/next", {items: [{content: "另一件事的全文"}]});
await openReader({memory_id: "next", title: "另一件事"}, new Element("button"));
assert.equal(probeButton.disabled, false);
const probe = {trigger: "manual", summary: "找到了推送公告。", counts: {web: 1}};
pending.resolve({ok: true, probe, detail: {items: [{content: "推送全文"}], probe}});
await settle();
assert.equal($("#reader-title").textContent, "另一件事");
assert.match(readerBody.textContent, /另一件事的全文/);
assert.equal(standaloneProbe.hidden, true);
assert.equal($("#reports").querySelector(".probe-badge").hidden, true);

earlierDetail.resolve({items: [{content: "过期的推送详情"}]});
await opening;
staleReports.resolve(staleSnapshot);
assert.equal(await reloading, true);
assert.equal($("#reports").querySelector(".probe-badge").hidden, true);
respond("/api/events/release", {items: [{content: "重新获取的推送全文"}], probe});
dialog.close();
$("#reports").querySelector(".expand-button").click();
await settle();
assert.match(readerBody.textContent, /重新获取的推送全文/);
assert.match(standaloneProbe.textContent, /找到了推送公告/);
""")


def test_pwa_delayed_probe_keeps_refreshed_report_unverified_after_reader_closes(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", source: "coolapk"};
const eventPath = "/api/events/release";
const reportsPath = "/api/reports/latest?full_limit=1";
const edition = entry => [{day: "2026-11-24", edition: "am", content: {events: [entry]}}];
const readEvent = () => $("#reports").querySelector(".expand-button").click();
respond(reportsPath, edition(event));
assert.equal(await reports(), true);
respond(eventPath, {items: [{content: "原始全文"}], probe: null});
readEvent();
await settle();
assert.match(readerBody.textContent, /原始全文/);

const late = deferred();
respond(eventPath + "/probe", late.promise, "POST");
probeButton.click();
const submission = requests.at(-1);
assert.equal(submission.method, "POST");
$("#reader-close").click();
assert.equal(dialog.open, false);

const refreshed = {...event, title: "更新后的推送", has_probe: false, probe_counts: {}, probe_summary: ""};
respond(reportsPath, edition(refreshed));
$("#reload-reports").click();
await settle();
assert.match($("#reports").textContent, /更新后的推送/);
assert.equal($("#reports").querySelector(".probe-badge").hidden, true);

const probe = {trigger: "manual", summary: "过期深挖摘要", counts: {web: 1}};
assert.equal(submission.signal.aborted, false);
late.resolve({ok: true, probe, detail: {items: [{content: "迟到的过期全文"}], probe}});
await settle();
const badge = $("#reports").querySelector(".probe-badge");
assert.equal(badge.hidden, true);
assert.equal(badge.textContent, "");
assert.equal(badge.title, "");
assert.equal(refreshed.has_probe, false);
assert.deepEqual(refreshed.probe_counts, {});
assert.equal(refreshed.probe_summary, "");

const detail = {items: [{content: "刷新后的全文"}], probe: null};
respond(eventPath, detail);
readEvent();
await settle();
assert.equal(requests.at(-1).method, "GET");
assert.equal(requests.at(-1).path, eventPath);
assert.equal(eventDetailCache.get(event.memory_id), detail);
assert.match(readerBody.textContent, /刷新后的全文/);
assert.equal(standaloneProbe.hidden, true);
assert.equal($("#reader-meta").querySelector(".probe-badge").hidden, true);
""")


@pytest.mark.parametrize("keep_reader_open", [False, True], ids=["reader-closed", "reader-open"])
def test_pwa_delayed_probe_discards_detail_after_report_reload(run_reader_js, keep_reader_open):
    run_reader_js(
        f"const keepReaderOpen = {json.dumps(keep_reader_open)};\n"
        + r"""
const event = {memory_id: "release", title: "开始推送"};
const reportsPath = "/api/reports/latest?full_limit=1";
const eventPath = "/api/events/release";
const edition = () => [{day: "2026-11-24", edition: "am", content: {events: [{...event}]}}];
const readEvent = () => $("#reports").querySelector(".expand-button").click();
respond(reportsPath, edition());
assert.equal(await reports(), true);
respond(eventPath, {items: [{content: "最早的全文"}], probe: null});
readEvent();
await settle();
assert.match(readerBody.textContent, /最早的全文/);

const late = deferred();
respond(eventPath + "/probe", late.promise, "POST");
probeButton.click();
assert.equal(probeButton.disabled, true);
respond(reportsPath, edition());
assert.equal(await reports(), true);
if (!keepReaderOpen) dialog.close();

const fresh = deferred();
respond(eventPath, fresh.promise);
const probe = {trigger: "manual", summary: "过期深挖摘要"};
late.resolve({ok: true, probe, detail: {items: [{content: "迟到的过期全文"}], probe}});
await settle();
assert.equal(eventDetailCache.has(event.memory_id), false);
assert.doesNotMatch(readerBody.textContent, /迟到的过期全文/);
assert.doesNotMatch(standaloneProbe.textContent, /过期深挖摘要/);

const detailRequests = () => requests.filter(request => request.method === "GET" && request.path === eventPath);
assert.equal(detailRequests().length, keepReaderOpen ? 2 : 1);
if (!keepReaderOpen) readEvent();
assert.equal(dialog.open, true);
assert.equal(detailRequests().length, 2);

const refreshed = {
  items: [{content: "刷新后的全文"}],
  probe: {trigger: "manual", summary: "刷新的深挖摘要"},
};
fresh.resolve(refreshed);
await settle();
assert.equal(eventDetailCache.get(event.memory_id), refreshed);
assert.match(readerBody.textContent, /刷新后的全文/);
assert.match(standaloneProbe.textContent, /刷新的深挖摘要/);
"""
    )


def test_pwa_reader_opens_undercurrent_detail_with_get_and_signal(run_reader_js):
    run_reader_js(r"""
const ucPath = "/api/undercurrent/uc%2F1";
respond(ucPath, {
  memory_id: "uc/1",
  source: "wechat_group",
  items: [{source: "wechat_group", content: "群友讨论原始记录"}],
});
await openReader({
  memory_id: "uc/1",
  title: "群聊异动标题",
  source: "wechat_group",
  _isUndercurrent: true,
});
const req = requests.at(-1);
assert.equal(req.method, "GET");
assert.equal(req.path, ucPath);
assert.ok(req.signal);
assert.equal(req.signal.aborted, false);
assert.equal(req.headers["X-Radar-Request"], undefined);
assert.match(readerBody.textContent, /群友讨论原始记录/);
assert.equal(probeButton.hidden, true);

dialog.close();
const late = deferred();
respond("/api/undercurrent/uc%2F2", late.promise);
const pendingOpen = openReader({
  memory_id: "uc/2",
  title: "关闭中断测试",
  source: "wechat_group",
  _isUndercurrent: true,
});
const abortReq = requests.at(-1);
assert.equal(abortReq.method, "GET");
assert.equal(abortReq.path, "/api/undercurrent/uc%2F2");
assert.equal(abortReq.signal.aborted, false);
dialog.close();
assert.equal(abortReq.signal.aborted, true);
late.resolve({memory_id: "uc/2", source: "wechat_group", items: [{source: "wechat_group", content: "迟到的群聊记录"}]});
await pendingOpen;
await settle();
assert.doesNotMatch(readerBody.textContent, /迟到的群聊记录/);
""")


def test_pwa_delayed_probe_updates_report_badge_after_event_reopens(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", has_probe: false};
const eventPath = "/api/events/release";
respond("/api/reports/latest?full_limit=1", [{day: "2026-11-24", edition: "am", content: {events: [event]}}]);
assert.equal(await reports(), true);
const card = $("#reports").querySelector(".event-card");
const badge = card.querySelector(".probe-badge");
const expand = card.querySelector(".expand-button");
assert.equal(badge.hidden, true);

const firstDetail = deferred();
respond(eventPath, firstDetail.promise);
expand.click();
const openingRequest = requests.at(-1);
const startEpoch = vm.runInContext("detailCacheEpoch", context);
const versions = vm.runInContext("eventDetailVersions", context);
const startVersion = versions.get(event.memory_id);
const late = deferred();
respond(eventPath + "/probe", late.promise, "POST");
probeButton.click();

$("#reader-close").click();
assert.equal(dialog.open, false);
assert.equal(openingRequest.signal.aborted, true);
const reopened = {items: [{content: "重新打开的全文"}]};
respond(eventPath, reopened);
expand.click();
await settle();
assert.equal(dialog.open, true);
assert.match(readerBody.textContent, /重新打开的全文/);
assert.equal(eventDetailCache.get(event.memory_id), reopened);
assert.equal(vm.runInContext("detailCacheEpoch", context), startEpoch);
assert.ok(versions.get(event.memory_id) > startVersion);

const fresh = deferred();
respond(eventPath, fresh.promise);
const probe = {trigger: "manual", summary: "已核对发布公告", counts: {web: 1}};
late.resolve({ok: true, probe, detail: {items: [{content: "迟到的过期全文"}], probe}});
await settle();
assert.equal(badge.hidden, false);
assert.equal(badge.textContent, "已联网核实");
assert.equal(badge.dataset.verified, "true");
assert.equal(event.has_probe, true);
assert.equal(eventDetailCache.has(event.memory_id), false);
assert.doesNotMatch(readerBody.textContent, /迟到的过期全文/);
assert.equal(requests.filter(request => request.path === eventPath && request.method === "GET").length, 3);

firstDetail.resolve({items: [{content: "第一次打开的全文"}]});
await settle();
assert.equal(eventDetailCache.has(event.memory_id), false);
const refreshed = {items: [{content: "刷新后的全文"}], probe};
fresh.resolve(refreshed);
await settle();
assert.equal(eventDetailCache.get(event.memory_id), refreshed);
assert.match(readerBody.textContent, /刷新后的全文/);
""")


@pytest.mark.parametrize("outcome", ["stale", "stale-with-probe", "missing-probe"])
def test_pwa_probe_syncs_returned_detail_without_caching_stale_result(run_reader_js, outcome):
    run_reader_js(
        f"const outcome = {json.dumps(outcome)};\n"
        + r"""
const previousProbe = {trigger: "auto", summary: "旧证据", counts: {web: 1}};
const event = {
  memory_id: "release", title: "开始推送", has_probe: true,
  probe_counts: previousProbe.counts, probe_summary: previousProbe.summary,
};
const eventPath = "/api/events/release";
respond("/api/reports/latest?full_limit=1", [{day: "2026-11-24", edition: "am", content: {events: [event]}}]);
assert.equal(await reports(), true);
const card = $("#reports").querySelector(".event-card");
const reportBadge = card.querySelector(".probe-badge");
assert.equal(reportBadge.hidden, false);
assert.equal(reportBadge.textContent, "已联网核实");
assert.equal(reportBadge.title, "旧证据");
const previous = {items: [{content: "最早的全文"}], probe: previousProbe};
respond(eventPath, previous);
card.querySelector(".expand-button").click();
await settle();
assert.match(standaloneProbe.textContent, /旧证据/);
assert.equal(eventDetailCache.get(event.memory_id), previous);

const probe = outcome === "stale-with-probe" ? {trigger: "auto", summary: "已有证据", counts: {web: 1}} : null;
const detail = {items: [{content: "重分析后的全文"}], probe};
const payload = outcome === "missing-probe" ? {ok: true, detail} : {ok: true, stale: true, probe, detail};
respond(eventPath + "/probe", payload, "POST");
probeButton.click();
await settle();

assert.equal(eventDetailCache.has(event.memory_id), false);
assert.match(readerBody.textContent, /重分析后的全文/);
assert.equal(probeStatus.textContent, "");
assert.equal(probeButton.disabled, false);
assert.equal(standaloneProbe.hidden, !probe);
assert.doesNotMatch(standaloneProbe.textContent, /旧证据/);
assert.equal(event.has_probe, Boolean(probe));
assert.equal(event.probe_summary, probe?.summary ?? "");
assert.deepEqual(Object.entries(event.probe_counts), Object.entries(probe?.counts ?? {}));
for (const parent of [card, $("#reader-meta")]) {
  const badge = parent.querySelector(".probe-badge");
  assert.equal(badge.hidden, !probe);
  assert.equal(badge.textContent, probe ? "已联网核实" : "");
  assert.equal(badge.title, probe?.summary ?? "");
  assert.equal(badge.dataset.verified, String(Boolean(probe)));
}
"""
    )


def test_pwa_reopening_report_card_after_probe_clear_keeps_findings_hidden_on_detail_error(run_reader_js):
    run_reader_js(r"""
const previous = {
  trigger: "auto", summary: "旧深挖摘要", counts: {web: 1},
  findings: [{claim: "旧深挖发现", source: "brave", kind: "web_brave"}],
};
const event = {
  memory_id: "release", title: "开始推送", has_probe: true,
  probe_counts: previous.counts, probe_summary: previous.summary, probe: previous,
  meta: {probe: previous, classification: "news"},
};
const path = "/api/events/release";
respond("/api/reports/latest?full_limit=1", [{day: "2026-11-24", edition: "am", content: {events: [event]}}]);
assert.equal(await reports(), true);
const card = $("#reports").querySelector(".event-card");
const expand = card.querySelector(".expand-button");
respond(path, {probe: previous});
expand.click();
await settle();
assert.match(standaloneProbe.textContent, /旧深挖发现/);

const pending = deferred();
respond(path + "/probe", pending.promise, "POST");
probeButton.click();
dialog.close();
pending.resolve({ok: true, stale: true, probe: null, detail: {probe: null}});
await settle();
assert.equal(card.querySelector(".probe-badge").hidden, true);
assert.equal(event.probe, null);
assert.deepEqual(event.meta, {classification: "news"});

respond(path, {detail: "Internal Server Error"}, "GET", 500);
expand.click();
assert.equal(standaloneProbe.hidden, true);
await settle();
assert.match(readerBody.textContent, /操作失败/);
assert.equal($("#reader-meta").querySelector(".probe-badge").hidden, true);
assert.doesNotMatch(standaloneProbe.textContent, /旧深挖摘要|旧深挖发现/);
""")


def test_pwa_reader_switches_between_comparison_and_topic_timeline(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", source: "tg_group"};
const story_link = {
  topic_id: topic.memory_id, topic_slug: topic.slug, prev_context: "固件完成测试",
  delta: "开放分批推送", shift: "进入稳定版",
};
respond("/api/events/release", {
  story_link,
  verification: {
    consensus: ["固件已推送"], single_source: [{claim: "支持更多型号", source: "用户讨论"}],
    conflicts: [{point: "推送范围", positions: [{source: "公告", stance: "分批开放"}, {source: "论坛", stance: "全部开放"}]}],
  },
  comparison: {stances: [{label: "实测反馈", summary: "首批用户已收到更新", sources: ["酷安论坛"]}]},
  perspectives: [{source: "coolapk", channel_id: "forum", title: "论坛首发实测", summary: "两台设备收到推送"}],
  source_profiles: [{source: "coolapk", channel_id: "forum", role: "社区实测"}],
  items: [{content: "固件公告全文"}],
});
await openReader(event, new Element("button"));
assert.equal(dialog.open, true);
assertTab("analysis");
assert.match(readerBody.textContent, /事实交叉核验.*多源共识.*固件已推送.*单源待核实.*支持更多型号/);
assert.match(readerBody.querySelector(".conflict-card").textContent, /推送范围.*公告分批开放.*论坛全部开放/);
assert.match(readerBody.textContent, /各方表述对比.*首批用户已收到更新/);
assert.match(readerBody.textContent, /各来源视角快照.*社区实测.*论坛首发实测.*两台设备收到推送/);

tab("raw").click();
assertTab("raw");
assert.match(readerBody.textContent, /固件公告全文/);

const abandoned = deferred();
respond(topicPath, abandoned.promise);
tab("timeline").click();
assertTab("timeline");
assert.match(readerBody.textContent, /正在加载专题时间线/);
tab("analysis").click();
assertTab("analysis");
assert.equal(requests.at(-1).signal.aborted, true);
abandoned.resolve({...topic, title: "过期专题"});
await settle();
assert.match(readerBody.textContent, /首批用户已收到更新/);

respond(topicPath, {...topic, text: "已确认首批推送。", events: [{...event, story_link}]});
tab("timeline").click();
await settle();
assertTab("timeline");
assert.equal(readerBody.querySelector(".topic-header").querySelector("h3").textContent, topic.title);
assert.match(readerBody.querySelector(".topic-current").textContent, /固件完成测试.*开放分批推送.*进入稳定版/);
assert.equal(readerBody.querySelector(".topic-episode").getAttribute("aria-current"), "true");
assert.match(readerBody.querySelector(".topic-wiki").textContent, /专题 Wiki.*已确认首批推送/);
tab("analysis").click();
tab("timeline").click();
await settle();
assert.match(readerBody.textContent, /固件跟进/);
assert.equal(requests.filter(request => request.path === topicPath).length, 2);

const note = {...topic, type: "topics", wiki_text: "已确认首批推送。", manual_note: "继续观察。"};
respond("/api/constitution", {text: ""});
respond("/api/memory/index", {notes: [note]});
respond("/api/channels/tiers", {});
respond("/api/memory/notes/" + topic.memory_id, note);
readerBody.querySelector(".topic-actions .btn-tinted").click();
await settle();
assert.equal(dialog.open, false);
assert.equal($("#note-form").hidden, false);
assert.equal($("#note-text").value, note.manual_note);
""")


def test_pwa_reader_opens_slug_only_nested_episode(run_reader_js):
    run_reader_js(r"""
const current = {memory_id: "release", title: "开始推送", story_link: {topic_id: topic.memory_id}};
const earlier = {
  memory_id: "preview", title: "公开测试", summary: "旧事件摘要", created_at: "2026-11-24T08:00:00Z",
  story_link: {topic_slug: topic.slug, delta: "测试版开放下载"},
};
const detail = {...topic, events: [current, earlier]};
respond("/api/events/release", current);
respond(topicPath, detail);
await openReader(current, new Element("button"));
await settle();
assertTab("timeline");
assert.match(readerBody.querySelector(".topic-timeline").textContent, /测试版开放下载/);
assert.doesNotMatch(readerBody.textContent, /旧事件摘要/);

respond("/api/events/preview", earlier);
respond(slugPath, {...detail});
const episode = readerBody.querySelector(".topic-episode-title");
assert.equal(episode.textContent, earlier.title);
episode.click();
await settle();
assertTab("timeline");
assert.equal($("#reader-title").textContent, earlier.title);
assert.match(readerBody.querySelector(".topic-header").textContent, /固件跟进.*追踪推送进展/);
assert.match(readerBody.querySelector(".topic-current").textContent, /测试版开放下载/);
const selected = readerBody.querySelectorAll(".topic-episode").find(row => row.getAttribute("aria-current") === "true");
assert.match(selected.textContent, /公开测试当前/);

const pin = readerBody.querySelector(".topic-pin");
const pinPath = topicPath + "/pin";
respond(pinPath, {pinned: true}, "PUT");
pin.click();
await settle();
assert.equal(requests.at(-1).path, pinPath);
assert.equal(requests.at(-1).headers["X-Radar-Request"], "1");
assert.deepEqual(requests.at(-1).body, {pinned: true});
assert.equal(pin.getAttribute("aria-pressed"), "true");
for (const [key, path] of [[topic.memory_id, topicPath], [topic.slug, slugPath]]) {
  respond(path, {...detail, pinned: true});
  assert.equal((await fetchTopicDetail(key, signal())).pinned, true);
}
respond(pinPath, {pinned: false}, "PUT");
pin.click();
await settle();
assert.deepEqual(requests.at(-1).body, {pinned: false});
assert.equal(pin.getAttribute("aria-pressed"), "false");
assert.equal(topicDetailCache.has(topic.memory_id), false);
assert.equal(topicDetailCache.has(topic.slug), false);
""")


def test_pwa_report_reload_ignores_stale_event_and_topic_details(run_reader_js):
    run_reader_js(r"""
for (const [resource, fetchDetail] of [["events", fetchEventDetail], ["topics", fetchTopicDetail]]) {
  const base = "/api/" + resource + "/";
  respond(base + "cached", {memory_id: "cached", title: "之前缓存"});
  assert.equal((await fetchDetail("cached", signal())).title, "之前缓存");

  const late = deferred();
  const invalidated = deferred();
  respond(base + "in-flight", late.promise);
  respond(base + "invalidated", invalidated.promise);
  const requestSignal = signal();
  const pending = fetchDetail("in-flight", requestSignal);
  const pendingInvalidated = fetchDetail("invalidated", signal());
  respond("/api/reports/latest?full_limit=1", []);
  assert.equal(await reports(), true);
  assert.equal(requestSignal.aborted, false);

  respond(base + "cached", {memory_id: "cached", title: "重新读取"});
  assert.equal((await fetchDetail("cached", signal())).title, "重新读取");
  respond(base + "in-flight", {memory_id: "in-flight", title: "最新详情"});
  assert.equal((await fetchDetail("in-flight", signal())).title, "最新详情");
  late.resolve({memory_id: "in-flight", title: "迟到的旧详情"});
  assert.equal(await pending, undefined);
  assert.equal((await fetchDetail("in-flight", signal())).title, "最新详情");

  invalidated.resolve({memory_id: "invalidated", title: "已经失效"});
  assert.equal(await pendingInvalidated, undefined);
  respond(base + "invalidated", {memory_id: "invalidated", title: "重新读取"});
  assert.equal((await fetchDetail("invalidated", signal())).title, "重新读取");
}
""")


def test_pwa_report_reload_discards_in_flight_wiki_in_open_timeline(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", story_link: {topic_id: topic.memory_id}};
const late = deferred();
respond("/api/events/release", event);
respond(topicPath, late.promise);
await openReader(event, new Element("button"));
assert.equal(dialog.open, true);
assertTab("timeline");
assert.match(readerBody.textContent, /正在加载专题时间线/);
const original = requests.at(-1);
assert.equal(original.path, topicPath);

respond("/api/reports/latest?full_limit=1", []);
assert.equal(await reports(), true);
assert.equal(original.signal.aborted, false);

const fresh = deferred();
respond(topicPath, fresh.promise);
late.resolve({...topic, text: "过期的专题 Wiki"});
await settle();
assert.equal(dialog.open, true);
assertTab("timeline");
assert.equal(topicDetailCache.has(topic.memory_id), false);
assert.doesNotMatch(readerBody.textContent, /过期的专题 Wiki/);
assert.equal(readerBody.querySelector(".topic-wiki"), null);
assert.match(readerBody.textContent, /正在加载专题时间线/);
assert.equal(requests.filter(request => request.path === topicPath).length, 2);

const refreshed = {...topic, text: "更新后的专题 Wiki"};
fresh.resolve(refreshed);
await settle();
assert.equal(topicDetailCache.get(topic.memory_id), refreshed);
assert.match(readerBody.querySelector(".topic-wiki").textContent, /更新后的专题 Wiki/);
""")


@pytest.mark.parametrize(
    ("new_key_field", "response_order"),
    [
        (None, "report-first"),
        (None, "topic-first"),
        (None, "superseded"),
        ("topic_id", "report-first"),
        ("topic_slug", "report-first"),
    ],
    ids=["cleared", "cleared-during-reload", "cleared-by-newer-reload", "relinked-by-id", "relinked-by-slug"],
)
def test_pwa_report_reload_uses_current_story_link_in_open_timeline(run_reader_js, new_key_field, response_order):
    run_reader_js(
        f"const [newKeyField, responseOrder] = {json.dumps([new_key_field, response_order])};\n"
        + r"""
const reportsPath = "/api/reports/latest?full_limit=1";
const event = {
  memory_id: "release", title: "开始推送", source: "manual",
  story_link: {topic_id: topic.memory_id, topic_title: topic.title, delta: "旧专题增量"},
};
const report = {day: "2026-11-24", edition: "am", content: {events: [event]}};
respond(reportsPath, [report]);
assert.equal(await reports(), true);

const late = deferred();
respond("/api/events/release", {...event, items: [{content: "事件原文"}]});
respond(topicPath, late.promise);
$("#reports").querySelector(".expand-button").click();
await settle();
assert.equal(dialog.open, true);
assertTab("timeline");
const topicRequests = () => requests.filter(({path}) => path.startsWith("/api/topics/")).map(({path}) => path);
assert.deepEqual(topicRequests(), [topicPath]);

const reload = deferred();
respond(reportsPath, reload.promise);
const reloading = reports();
const oldTopic = {...topic, text: "旧专题 Wiki", events: [event]};
const topicFinishesFirst = responseOrder !== "report-first";
if (topicFinishesFirst) {
  late.resolve(oldTopic);
  await settle();
  assert.deepEqual(topicRequests(), [topicPath]);
  assert.match(readerBody.textContent, /正在加载专题时间线/);
}

const nextTopic = {memory_id: "new-topic-id", slug: "new-topic-slug", title: "新专题", text: "新专题 Wiki"};
const key = newKeyField === "topic_id" ? nextTopic.memory_id : nextTopic.slug;
const nextLink = newKeyField ? {[newKeyField]: key, topic_title: nextTopic.title, delta: "新专题增量"} : null;
const nextPath = "/api/topics/" + key;
if (nextLink) respond(nextPath, nextTopic);
const refreshed = [{...report, content: {events: [{...event, story_link: nextLink}]}}];
if (responseOrder === "superseded") {
  respond(reportsPath, refreshed);
  assert.equal(await reports(), true);
} else {
  reload.resolve(refreshed);
  assert.equal(await reloading, true);
}
if (!topicFinishesFirst) late.resolve(oldTopic);
await settle();

assert.equal(dialog.open, true);
assert.deepEqual(topicRequests(), nextLink ? [topicPath, nextPath] : [topicPath]);
assert.doesNotMatch(readerBody.textContent, /旧专题 Wiki|旧专题增量/);
assert.equal(topicDetailCache.has(topic.memory_id), false);
if (nextLink) {
  assertTab("timeline");
  assert.match(readerBody.querySelector(".topic-wiki").textContent, /新专题 Wiki/);
  assert.match(readerBody.querySelector(".topic-current").textContent, /新专题增量/);
  assert.equal($("#reader-meta").querySelector(".topic-badge").textContent, "专题 · 新专题");
  tab("raw").click();
  assertTab("raw");
  tab("timeline").click();
  await settle();
  assertTab("timeline");
  assert.match(readerBody.querySelector(".topic-current").textContent, /新专题增量/);
  assert.deepEqual(topicRequests(), [topicPath, nextPath]);
} else {
  assert.equal(tabs.hidden, true);
  assert.equal(tab("timeline").hidden, true);
  assert.equal(tab("timeline").getAttribute("aria-selected"), "false");
  assert.equal(readerBody.getAttribute("aria-labelledby"), null);
  assert.equal(readerBody.querySelector(".topic-wiki"), null);
  assert.equal(readerBody.querySelector(".topic-current"), null);
  assert.equal($("#reader-meta").querySelector(".topic-badge"), null);
  assert.match(readerBody.textContent, /事件原文/);
}
if (responseOrder === "superseded") {
  reload.resolve([report]);
  assert.equal(await reloading, false);
}
"""
    )


def test_pwa_feedback_after_report_reload_only_updates_attached_cards(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "mail", title: "账单扣费失败", source: "email"};
const path = "/api/reports/latest?full_limit=1";
const report = {day: "2026-11-24", edition: "am", content: {events: [event]}};
const reportCard = () => $("#reports").querySelector(".event-card");
const vote = card => card.querySelector(".vote-btn");
respond(path, [report]);
assert.equal(await reports(), true);
const oldReportCard = reportCard();

const mailList = $("#mail-actions-list");
const oldMailCard = renderEventFooter({...event}, null);
const mailCard = renderEventFooter({...event}, null);
mailList.append(oldMailCard);
mailList.replaceChildren(mailCard);

respond(path, [report]);
assert.equal(await reports(), true);
assert.notEqual(reportCard(), oldReportCard);
respond("/api/feedback", {vote: 1}, "POST");
vote(mailCard).click();
await settle();

assert.deepEqual(requests.at(-1).body, {event_id: event.memory_id, vote: 1, note: ""});
for (const card of [mailCard, reportCard()]) assert.equal(vote(card).getAttribute("aria-pressed"), "true");
for (const card of [oldMailCard, oldReportCard]) assert.equal(vote(card).getAttribute("aria-pressed"), "false");
""")


def test_pwa_feedback_note_save_invalidates_in_flight_event_detail(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "release", title: "开始推送", note: "旧批注", vote: 1};
const form = renderEventFooter(event, null).querySelector(".feedback-note-bar");
const late = deferred();
const eventPath = "/api/events/release";
respond(eventPath, late.promise);
const opening = openReader(event, new Element("button"));

form.querySelector("input").value = "新批注";
respond("/api/feedback", {vote: 1}, "POST");
form.dispatchEvent(new Event("submit", {cancelable: true}));
await settle();
assert.deepEqual(requests.at(-1).body, {event_id: "release", vote: 1, note: "新批注"});
assert.equal(event.note, "新批注");

const fresh = deferred();
respond(eventPath, fresh.promise);
late.resolve({...event, note: "旧批注", items: [{content: "失效的全文"}]});
await settle();
assert.equal(dialog.open, true);
assert.doesNotMatch(readerBody.textContent, /失效的全文/);
assert.match(readerBody.textContent, /正在加载全文/);

fresh.resolve({...event, items: [{content: "刷新后的全文"}]});
await opening;
assert.match(readerBody.textContent, /刷新后的全文/);
assert.equal((await fetchEventDetail(event.memory_id, signal())).note, "新批注");
""")


def test_pwa_topic_note_save_invalidates_in_flight_id_and_slug_reads(run_reader_js):
    run_reader_js(r"""
const wikiText = "## 现状与定性\n\n固件即将推送。";
const note = {...topic, type: "topics", text: wikiText, wiki_text: wikiText, manual_note: ""};
const notePath = "/api/memory/notes/" + topic.memory_id;
const byId = deferred();
const bySlug = deferred();
respond(topicPath, byId.promise);
respond(slugPath, bySlug.promise);
const oldId = fetchTopicDetail(topic.memory_id, signal());
const oldSlug = fetchTopicDetail(topic.slug, signal());
respond("/api/topics/another", {memory_id: "another", title: "另一个专题"});
await fetchTopicDetail("another", signal());

respond("/api/constitution", {text: ""});
respond("/api/memory/index", {notes: [note]});
respond("/api/channels/tiers", {});
respond(notePath, note);
await show("memory", {note});
const editor = $("#note-form");
const textarea = $("#note-text");
const wiki = editor.querySelector(".topic-wiki");
assert.equal(editor.hidden, false);
assert.equal(wiki.hidden, false);
assert.equal(wiki.open, true);
assert.equal(wiki.querySelector("pre").textContent, wikiText);
assert.deepEqual(editor.querySelectorAll("textarea"), [textarea]);
assert.equal(textarea.labels[0].textContent, "手动备注");
assert.equal(textarea.value, "");
assert.equal($("#note-save").disabled, true);

const manualNote = "继续观察推送范围。";
const submitted = manualNote + "\n";
textarea.value = submitted;
textarea.dispatchEvent(new Event("input"));
assert.equal($("#note-dirty").textContent, "未保存");
assert.equal($("#note-save").disabled, false);

const saving = deferred();
respond(notePath, saving.promise, "PUT");
editor.dispatchEvent(new Event("submit", {cancelable: true}));
assert.equal($("#note-dirty").textContent, "正在保存…");
await settle();
assert.deepEqual(requests.at(-1).body, {text: submitted, manual_only: true});

const updatedWiki = "## 现状与定性\n\n固件已经开始推送。";
const saved = {
  ...note, manual_note: manualNote, wiki_text: updatedWiki,
  text: [updatedWiki, "## 手动备注", manualNote].join("\n\n"),
};
saving.resolve(saved);
await settle();
assert.equal($("#note-dirty").textContent, "已保存");
assert.equal($("#note-save").disabled, true);
assert.equal(wiki.querySelector("pre").textContent, updatedWiki);
assert.equal(textarea.value, submitted);

byId.resolve({...topic, text: note.text});
bySlug.resolve({...topic, text: note.text});
assert.deepEqual(await Promise.all([oldId, oldSlug]), [undefined, undefined]);
respond(topicPath, saved);
assert.equal((await fetchTopicDetail(topic.memory_id, signal())).text, saved.text);
respond(slugPath, saved);
assert.equal((await fetchTopicDetail(topic.slug, signal())).text, saved.text);
assert.equal((await fetchTopicDetail("another", signal())).title, "另一个专题");
""")


def test_pwa_splits_legacy_topic_markdown_and_keeps_full_editing_for_other_notes(run_reader_js):
    run_reader_js(r"""
const wikiStart = [
  "## 现状与定性", "", "````md", "## 手动备注", "```", "## 仍在代码块中", "````",
].join("\n");
const remarks = [
  "继续观察。", "", "~~~md", "# 示例", "## 示例章节", "~~~", "", "### 下一步", "", "记录推送范围。",
].join("\n");
const wikiEnd = "## 附件\n\n生成的补充资料。";
const wikiText = [wikiStart, wikiEnd].join("\n\n");
const legacy = {
  ...topic, type: "topics", wiki_text: wikiText,
  text: [wikiStart, "##\t手动备注  ", remarks, wikiEnd].join("\n\n").replace(/\n/g, "\r\n"),
};
const preference = {memory_id: "preference", type: "preferences", title: "关注方向", text: "## 手动备注\n\n关注固件更新。"};
const topicNotePath = "/api/memory/notes/" + topic.memory_id;
const preferencePath = "/api/memory/notes/" + preference.memory_id;
respond("/api/constitution", {text: ""});
respond("/api/memory/index", {notes: [legacy, preference]});
respond("/api/channels/tiers", {});
respond(topicNotePath, legacy);
await show("memory", {note: legacy});

const editor = $("#note-form");
const textarea = $("#note-text");
const wiki = editor.querySelector(".topic-wiki");
assert.equal(wiki.querySelector("pre").textContent, wikiText);
assert.equal(textarea.value, remarks);
textarea.value = "";
textarea.dispatchEvent(new Event("input"));
assert.equal($("#note-dirty").textContent, "未保存");
respond(topicNotePath, {...legacy, text: wikiText, wiki_text: wikiText, manual_note: ""}, "PUT");
editor.dispatchEvent(new Event("submit", {cancelable: true}));
await settle();
const topicSave = requests.at(-1);
assert.equal(topicSave.path, topicNotePath);
assert.equal(topicSave.method, "PUT");
assert.deepEqual(topicSave.body, {text: "", manual_only: true});
assert.equal($("#note-dirty").textContent, "已保存");
assert.equal($("#note-save").disabled, true);
assert.equal(textarea.value, "");
assert.equal(wiki.querySelector("pre").textContent, wikiText);

respond(preferencePath, preference);
$("#notes").querySelectorAll(".memory-note-btn").find(row => row.dataset.memoryId === preference.memory_id).click();
await settle();
assert.equal(wiki.hidden, true);
assert.equal(textarea.labels[0].textContent, "记忆正文");
assert.equal(textarea.value, preference.text);

const preferenceEdit = preference.text + "\n\n也关注正式版。";
textarea.value = preferenceEdit;
textarea.dispatchEvent(new Event("input"));
respond(preferencePath, {...preference, text: preferenceEdit}, "PUT");
editor.dispatchEvent(new Event("submit", {cancelable: true}));
await settle();
assert.deepEqual(requests.at(-1).body, {text: preferenceEdit});
assert.equal($("#note-dirty").textContent, "已保存");
""")


def test_pwa_topic_editor_preserves_full_note_on_older_server(run_reader_js):
    run_reader_js(r"""
const note = {...topic, type: "topics", text: "## 现状\n\n固件已发布。\n\n## 手动备注\n\n继续观察。"};
const path = "/api/memory/notes/" + note.memory_id;
respond("/api/constitution", {text: ""});
respond("/api/memory/index", {notes: [note]});
respond("/api/channels/tiers", {});
respond(path, note);
await show("memory", {note});

const textarea = $("#note-text");
assert.equal(textarea.labels[0].textContent, "记忆正文");
assert.equal(textarea.value, note.text);
const text = note.text + "\n\n核对推送范围。";
textarea.value = text;
textarea.dispatchEvent(new Event("input"));
respond(path, {...note, text}, "PUT");
$("#note-form").dispatchEvent(new Event("submit", {cancelable: true}));
await settle();
assert.deepEqual(requests.at(-1).body, {text});
assert.equal($("#note-dirty").textContent, "已保存");
""")


def test_pwa_reader_formats_tg_group_chat_transcript(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "tg-chat", title: "工具链运行时架构讨论", source: "tg_group"};
const longQuote = "确实，但很多人把“接入底层能力”和“完成稳定交付”这两件事混为一谈了。实际上决定可靠性的往往是执行循环、上下文压缩、权限隔离与失败恢复等外围编排机制。";
const content = [
  `[13:06 用户甲]: (回复 ${longQuote}) 请问能把本地执行循环做到线上同款稳定性吗？`,
  "[13:06 用户甲]: 补充一句，调用成本也很关键。",
  "[13:06 ~成员乙~]: (回复 请问能把本地执行循环做到线上同款稳定性吗？) 可以接近可用水平，但仍存在明显边界。",
  "- 差距集中在工程化细节：基准测试通过率约为 50.0%–66.7%。",
  "- 关键瓶颈在于全链路协同调优。",
  "",
  "总结：想要体验接近可以做到，代价是持续的维护投入。",
  "https://example.test/runtime-eval",
  "javascript:alert(1)",
  "转发自 示例科技圈",
].join("\n");
respond("/api/events/tg-chat", {
  items: [{source: "tg_group", extra: {tg_kind: "group"}, content}],
});
await openReader(event, new Element("button"));

const transcript = readerBody.querySelector(".chat-transcript");
assert.ok(transcript);
assert.equal(transcript.tag, "ol");
assert.equal(readerBody.querySelector(".reader-prose"), null);
const messages = transcript.querySelectorAll(".chat-message");
assert.equal(messages.length, 3);
assert.equal(messages[0].classList.contains("is-continuation"), false);
assert.equal(messages[0].querySelector(".chat-speaker").textContent, "用户甲");
assert.equal(messages[0].querySelector(".chat-time").textContent, "13:06");
assert.equal(messages[1].classList.contains("is-continuation"), true);
assert.equal(messages[1].querySelector(".chat-message-head"), null);
assert.equal(messages[1].querySelector(".chat-text").textContent, "补充一句，调用成本也很关键。");

const expandableQuote = messages[0].querySelector(".chat-reply");
assert.equal(expandableQuote.classList.contains("is-expandable"), true);
assert.equal(expandableQuote.getAttribute("aria-expanded"), "false");
assert.equal(expandableQuote.querySelector(".chat-reply-author").textContent, "回复");
assert.equal(expandableQuote.querySelector(".chat-reply-text").textContent, longQuote);
expandableQuote.click();
assert.equal(expandableQuote.classList.contains("is-expanded"), true);
assert.equal(expandableQuote.getAttribute("aria-expanded"), "true");
const spaceEvent = new Event("keydown");
spaceEvent.key = " ";
expandableQuote.dispatchEvent(spaceEvent);
assert.equal(expandableQuote.classList.contains("is-expanded"), false);
assert.equal(expandableQuote.getAttribute("aria-expanded"), "false");

const shortQuote = messages[2].querySelector(".chat-reply");
assert.equal(shortQuote.classList.contains("is-expandable"), false);
const bulletList = messages[2].querySelector(".chat-list");
assert.equal(bulletList.tag, "ul");
assert.equal(bulletList.querySelectorAll("li").map(li => li.textContent).join("|"),
  "差距集中在工程化细节：基准测试通过率约为 50.0%–66.7%。|关键瓶颈在于全链路协同调优。");
const link = messages[2].querySelector(".chat-link");
assert.equal(link.tag, "a");
assert.equal(link.href, "https://example.test/runtime-eval");
assert.equal(link.target, "_blank");
assert.equal(link.rel, "noopener noreferrer");
assert.equal(messages[2].querySelectorAll(".chat-link").length, 1);
assert.match(messages[2].textContent, /javascript:alert\(1\)/);
assert.equal(messages[2].querySelector(".chat-forward").textContent, "转发自 示例科技圈");
""")


def test_pwa_reader_formats_qq_and_wechat_group_edge_cases(run_reader_js):
    run_reader_js(r"""
const event = {memory_id: "qq-chat", title: "群聊讨论", source: "qq_group"};
const qqContent = [
  "[22:49 成员甲[北区/一队]]: 有谁整理过配置说明吗？",
  "[23:01 成员乙[南区]] (回复 成员甲[北区/一队]「有谁整理过配置说明吗？」): @成员甲[北区/一队] 直接看示例文档",
  "[18:13 成员丙] (回复 群友丁(临时备注「那个示例标题 (测试截断…」): 正常的",
].join("\n");
const wechatContent = [
  "[00:35 路人戊]: 新工具链太好用了。",
  "[00:36 路人己] (回复 路人庚「这个套餐恢复原价之后消耗真快」): 现在调整方案了吗",
].join("\n");
respond("/api/events/qq-chat", {
  items: [
    {source: "qq_group", channel_name: "测试技术群", author: "成员甲", timestamp: "2026-12-01T14:49:00Z", content: qqContent},
    {source: "wechat_group", channel_name: "测试交流群", author: "路人己", timestamp: "2026-12-01T16:35:00Z", content: wechatContent},
  ],
});
await openReader(event, new Element("button"));

const transcripts = readerBody.querySelectorAll(".chat-transcript");
assert.equal(transcripts.length, 2);
const qqMessages = transcripts[0].querySelectorAll(".chat-message");
assert.equal(qqMessages.length, 3);
assert.equal(qqMessages[0].querySelector(".chat-speaker").textContent, "成员甲[北区/一队]");
assert.equal(qqMessages[1].querySelector(".chat-speaker").textContent, "成员乙[南区]");
assert.equal(qqMessages[1].querySelector(".chat-reply-author").textContent, "回复 · 成员甲[北区/一队]");
assert.equal(qqMessages[1].querySelector(".chat-reply-text").textContent, "有谁整理过配置说明吗？");
assert.equal(qqMessages[1].querySelector(".chat-text").textContent, "@成员甲[北区/一队] 直接看示例文档");

assert.equal(qqMessages[2].querySelector(".chat-speaker").textContent, "成员丙");
assert.equal(qqMessages[2].querySelector(".chat-reply-author").textContent, "回复 · 群友丁(临时备注");
assert.equal(qqMessages[2].querySelector(".chat-reply-text").textContent, "那个示例标题 (测试截断…");
assert.equal(qqMessages[2].querySelector(".chat-text").textContent, "正常的");

const wechatMessages = transcripts[1].querySelectorAll(".chat-message");
assert.equal(wechatMessages.length, 2);
assert.equal(wechatMessages[1].querySelector(".chat-reply-author").textContent, "回复 · 路人庚");
assert.equal(wechatMessages[1].querySelector(".chat-reply-text").textContent, "这个套餐恢复原价之后消耗真快");
""")


def test_pwa_reader_keeps_tg_channel_and_articles_in_prose(run_reader_js):
    run_reader_js(r"""
const channelEvent = {memory_id: "tg-chan", title: "频道公告", source: "tg_group"};
respond("/api/events/tg-chan", {
  items: [
    {source: "tg_group", extra: {tg_kind: "channel"}, content: "[10:00 频道播报]: 这是一条单行频道快讯。\n\n第二段正文内容。"},
    {source: "wechat_mp", extra: {}, content: "前言\n[10:00 引用]: 这不是群聊。"},
  ],
});
await openReader(channelEvent, new Element("button"));

assert.equal(readerBody.querySelector(".chat-transcript"), null);
assert.equal(readerBody.querySelectorAll(".reader-prose").length, 2);
""")


def test_pwa_probe_formats_chat_highlights_and_escapes_html(run_reader_js):
    run_reader_js(r"""
const xss = "<img src=x onerror=alert(1)>";
const event = {memory_id: "probe-chat", title: "深度讨论", source: "coolapk"};
const probe = {
  trigger: "manual",
  summary: "补充群聊讨论。",
  chat_highlights: [
    {
      channel_name: "示例科技群",
      source: "tg_group",
      channel_tier: "high",
      snippet: `[13:06 管理员] (回复 ${xss}) 实测可用。\n[13:07 群友] 同感\n第一点结论`,
    },
    {
      channel_name: "测试微信群",
      source: "wechat_group",
      channel_tier: "normal",
      snippet: "[09:12 张三]: 微信群也能结构化渲染",
    },
    {
      channel_name: "纯文本群",
      source: "qq_group",
      channel_tier: "normal",
      snippet: "第一行纯文本\n第二行纯文本",
    },
  ],
};
respond("/api/events/probe-chat", {items: [{source: "coolapk", content: "正文"}], probe});
await openReader(event, new Element("button"));

const list = standaloneProbe.querySelector(".chat-transcript");
assert.ok(list);
assert.equal(list.tag, "ol");
assert.equal(list.classList.contains("is-compact"), true);
const cards = standaloneProbe.querySelectorAll(".probe-card");
assert.equal(cards.length, 3);
const tgMsgs = cards[0].querySelectorAll(".chat-message");
assert.equal(tgMsgs.length, 2);
assert.equal(tgMsgs[0].querySelector(".chat-speaker").textContent, "管理员");
assert.equal(tgMsgs[0].querySelector(".chat-reply-text").textContent, xss);
assert.equal(tgMsgs[0].querySelector(".chat-text").textContent, "实测可用。");
assert.equal(tgMsgs[1].querySelector(".chat-text").textContent, "同感\n第一点结论");
assert.equal(cards[0].querySelector("img"), null);

const wechatList = cards[1].querySelector(".chat-transcript");
assert.ok(wechatList);
assert.equal(wechatList.classList.contains("is-compact"), true);
assert.equal(cards[1].querySelector(".chat-speaker").textContent, "张三");
assert.equal(cards[2].querySelector(".chat-transcript"), null);
assert.equal(cards[2].querySelector(".probe-chat-plain").textContent, "第一行纯文本\n第二行纯文本");
""")


def test_pwa_chat_styles_define_transcript_and_plain_fallback():
    css = (Path(__file__).resolve().parents[1] / "app" / "web" / "styles.css").read_text(encoding="utf-8")
    for token in (".chat-transcript", ".chat-message", ".chat-reply", ".chat-list", ".probe-chat-plain"):
        assert token in css
    assert "white-space: pre-wrap" in css


def test_pwa_historical_report_stub_loads_on_selection(run_reader_js):
    run_reader_js(r"""
const newest = {
  memory_id: "rep-new",
  day: "2026-12-03",
  edition: "pm",
  content: {headline: "晚报", events: [{memory_id: "ev-new", title: "最新事件", source: "coolapk"}]},
};
const olderStub = {
  memory_id: "rep-old",
  day: "2026-12-03",
  edition: "am",
  summary_only: true,
  event_count: 1,
  content: {headline: "早报", overview: {}, events: []},
};
const olderFull = {
  memory_id: "rep-old",
  day: "2026-12-03",
  edition: "am",
  content: {headline: "早报", overview: {}, events: [{memory_id: "ev-old", title: "历史事件正文", source: "coolapk"}]},
};
respond("/api/reports/latest?full_limit=1", [newest, olderStub]);
respond("/api/reports/rep-old", olderFull);
assert.equal(await reports(), true);
const chips = $("#reports").querySelectorAll(".edition-chip");
assert.equal(chips.length, 2);
chips[1].click();
await settle();
assert.equal(requests.some(r => r.path === "/api/reports/rep-old"), true);
assert.match($("#reports").textContent, /历史事件正文/);
""")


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
