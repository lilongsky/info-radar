from __future__ import annotations

import codecs
import json
import re
from dataclasses import dataclass, field
from html.parser import HTMLParser
from urllib.parse import urljoin

from trafilatura import bare_extraction

from ..media_cache import allowed_host
from .sanitize import clean_lines, clean_shortcut_promo, json_value
from .shortcut_http import FetchError, Page, target_url

_CHARSET = re.compile(r"\bcharset\s*=\s*['\"]?\s*([\w.-]+)", re.I)
_HTML_CHARSET = re.compile(rb"<meta\b[^>]{0,1024}\bcharset\s*=\s*['\"]?\s*([\w.-]+)", re.I)
_IGNORED = {"script", "style", "noscript", "nav", "footer", "aside", "svg", "template", "iframe"}
_VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
_BLOCKS = {"article", "br", "div", "li", "main", "p", "section", "tr", "figure", "blockquote", "pre"} | {
    f"h{index}" for index in range(1, 7)
}
_REGIONS = {"title", "h1", "body", "main", "article", "p", "pre", "blockquote"}
_CONTENT_REGIONS = {"article", "main", "wechat_body", "xhs_body", "bilibili_body", "tg_body", "tg_description"}
_SIGNIFICANT_IDS = {
    "js_content": "wechat_body", "activity-name": "wechat_title", "js_name": "wechat_author",
    "article-content": "bilibili_body", "read-article-holder": "bilibili_body", "opus-module-content": "bilibili_body",
    "note-text": "xhs_body", "detail-desc": "xhs_body", "detail-title": "xhs_title",
    "tgme_widget_message_text": "tg_body", "tgme_widget_message_owner_name": "tg_author",
    "tgme_page_title": "tg_title", "tgme_page_description": "tg_description",
}
_INITIAL_STATE = re.compile(r"(?:window\s*\.\s*)?__INITIAL_STATE__\s*=\s*")
_JS_VALUE = re.compile(r'"(?:\\.|[^"\\])*"|\bundefined\b')
_PHOTO_URL = re.compile(r"url\(\s*['\"]?([^'\")]+)")
_SELF_LINK = re.compile(r"\[(https?://[^\]\s]+)\]\(\1\)")
_WALL_TITLE = re.compile(
    r"(?:小红书(?:\s*-\s*你的生活兴趣社区)?|小红书网页端|微信公众平台|安全验证|访问受限|登录|请先登录"
    r"|图文分享\s*-\s*酷安|小黑盒|just a moment[.…]*|(?:please )?sign in|log in|access denied|enable javascript|x|twitter)"
    r"[!！。\s]*\Z", re.I,
)
_SHELL = re.compile(r"<script\b|telegram-widget\.js|\b(?:enable|turn on) javascript\b|\bjust a moment\.{1,3}|"
                    r"checking your browser before accessing|you need to enable javascript", re.I)
_APP_WALL = re.compile(r"请用酷安手机APP\s*扫码查看详情|^(?:返回\s+)?立即下载小黑盒APP\s+3亿steam玩家必备应用"
                       r"|^App 内打开\s+小黑盒\s+高能玩家聚集地\s+打开看看\s*$", re.I)
_VISIBLE_DOM = """html => {
    const area = document.querySelector('article, main, [role=main]') || document.body;
    const images = Array.from(area?.querySelectorAll('img') || [])
        .filter(img => img.naturalWidth >= 120 && img.naturalHeight >= 80 && !img.closest('nav, aside, footer'))
        .slice(0, 8).map(img => img.currentSrc || img.src);
    return [html.outerHTML.slice(0, 8000000), area?.innerText.slice(0, 120000) || '', images];
}"""
MIN_ARTICLE_CHARS = 80


@dataclass(frozen=True)
class ParsedLink:
    url: str
    parser: str
    title: str = ""
    body: str = ""
    author: str = ""
    images: tuple[str, ...] = ()
    extra: dict = field(default_factory=dict)
    status: str = "parsed"
    reason: str = ""
    media: tuple[dict, ...] = ()
    ocr_text: str = ""


def has_article_text(text: str) -> bool:
    return bool(text and not (_WALL_TITLE.fullmatch(text) or _SHELL.search(text)))


def enough_text(result: ParsedLink) -> bool:
    return (result.status == "parsed" and has_article_text(result.body)
            and sum(not char.isspace() for char in result.body) >= MIN_ARTICLE_CHARS)


def image_urls(url: str, values) -> tuple[str, ...]:
    result = {}
    for value in values:
        if not isinstance(value, str) or not value.strip():
            continue
        try:
            result[target_url(urljoin(url, value.strip())).geturl()] = None
        except ValueError:
            continue
        if len(result) == 4:
            break
    return tuple(result)


def page_text(page: Page) -> str:
    if page.body.startswith(codecs.BOM_UTF8):
        return page.body.decode("utf-8-sig", errors="replace")
    if page.body.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        return page.body.decode("utf-16", errors="replace")
    declared = _CHARSET.search(page.content_type)
    meta = _HTML_CHARSET.search(page.body[:8192])
    encodings = [declared[1] if declared else "", meta[1].decode("ascii") if meta else "", "utf-8", "gb18030", "cp1252"]
    for encoding in dict.fromkeys(filter(None, encodings)):
        try:
            return page.body.decode(encoding)
        except (LookupError, UnicodeError):
            continue
    return page.body.decode("utf-8", errors="replace")


def _json_state(script: str) -> dict:
    match = _INITIAL_STATE.search(script)
    if not match:
        return {}
    encoded = script[match.end():]
    decoder = json.JSONDecoder()
    try:
        if encoded.startswith("JSON.parse("):
            quoted, _ = decoder.raw_decode(encoded.removeprefix("JSON.parse(").lstrip())
            return json_value(quoted, {})
        try:
            state, _ = decoder.raw_decode(encoded)
        except ValueError:
            state, _ = decoder.raw_decode(_JS_VALUE.sub(lambda token: "null" if token[0] == "undefined" else token[0], encoded))
        return json_value(state, {})
    except (ValueError, RecursionError):
        return {}


@dataclass
class _Region:
    depth: int
    kind: str
    start: int
    href: str = ""


class ShortcutHTML(HTMLParser):
    def __init__(self, html: str):
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.state: dict = {}
        self.images: list[str] = []
        self._text: list[str] = []
        self._stack: list[tuple[str, bool]] = []
        self._regions: list[_Region] = []
        self._spans: dict[str, list[tuple[int, int]]] = {}
        self.feed(html)
        self.close()
        self._finish(0)

    @property
    def _hidden(self) -> bool:
        return bool(self._stack and self._stack[-1][1])

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        hidden = self._hidden or tag in _IGNORED or "hidden" in attrs or attrs.get("aria-hidden") == "true"
        if not hidden:
            classes = (attrs.get("class") or "").split()
            if tag == "meta":
                name = (attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or "").lower()
                if name and (value := (attrs.get("content") or "").strip()):
                    self.meta.setdefault(name, value[:8000])
            elif tag in _BLOCKS:
                self._text.append("\n")
            if tag == "img" and any(region.kind in _CONTENT_REGIONS for region in self._regions):
                if image := attrs.get("data-src") or attrs.get("src"):
                    self.images.append(image)
            elif "tgme_widget_message_photo_wrap" in classes:
                if photo := _PHOTO_URL.search(attrs.get("style") or ""):
                    self.images.append(photo[1])
            if tag not in _VOID and len(self._regions) < 200:
                selectors = [attrs.get("id", ""), *classes]
                kind = next((_SIGNIFICANT_IDS[name] for name in selectors if name in _SIGNIFICANT_IDS), "")
                kind = kind or (tag if tag in _REGIONS else "")
                href = attrs.get("href") or ""
                if kind:
                    self._regions.append(_Region(len(self._stack), kind, len(self._text)))
                elif (tag == "a" and href.startswith(("http://", "https://"))
                      and any(region.kind in _CONTENT_REGIONS for region in self._regions)):
                    self._regions.append(_Region(len(self._stack), "link", len(self._text), href))
        if tag not in _VOID:
            self._stack.append((tag, hidden))

    def _finish(self, index: int) -> None:
        while self._regions and self._regions[-1].depth >= index:
            region = self._regions.pop()
            if region.start < len(self._text):
                if region.href:
                    if region.href not in self._joined(region.start, len(self._text)):
                        self._text.append(f" ({region.href})")
                    continue
                spans = self._spans.setdefault(region.kind, [])
                if len(spans) < 2048:
                    spans.append((region.start, len(self._text)))
        del self._stack[index:]

    def handle_endtag(self, tag):
        if tag in _VOID:
            return
        for index in range(len(self._stack) - 1, -1, -1):
            name, hidden = self._stack[index]
            if name == tag:
                self._finish(index)
                if not hidden and tag in _BLOCKS:
                    self._text.append("\n")
                break

    def handle_data(self, data):
        if not self._hidden:
            self._text.append(re.sub(r"\s+", " ", data))
        elif not self.state and self._stack[-1][0] == "script":
            self.state = _json_state(data)

    def region(self, kind: str) -> str:
        if spans := self._spans.get(kind):
            return self._joined(*max(spans, key=lambda span: span[1] - span[0]))
        return ""

    def _joined(self, start: int, end: int) -> str:
        return clean_lines(re.sub(r" +", " ", "".join(self._text[start:end])))

    def body(self) -> str:
        if main := self.region("article") or self.region("main"):
            return main
        spans = sorted(span for tag in ("p", "pre", "blockquote") for span in self._spans.get(tag, []))
        # Overlapping or nested blocks contribute their text once.
        paragraphs = []
        end = 0
        for start, stop in spans:
            if stop > end and (text := self._joined(max(start, end), stop)):
                paragraphs.append(text)
                end = stop
        body = "\n\n".join(paragraphs)
        if len(body) >= 30:
            return body
        return body or self.region("body") or self._joined(0, len(self._text))


def html_result(url: str, parser: str, doc: ShortcutHTML, *, body: str = "", title: str = "", author: str = "",
                article: dict | None = None, images=(), reason: str = "") -> ParsedLink:
    article = article or {}
    meta = doc.meta
    title = clean_shortcut_promo(title or meta.get("og:title") or article.get("title") or doc.region("title")
                                 or doc.region("h1"))
    if _WALL_TITLE.fullmatch(title):
        if not has_article_text(body) or len(body) < MIN_ARTICLE_CHARS:
            return ParsedLink(url, parser, status="failed", reason="access_restricted")
        title = doc.region("h1") or ""
    description = clean_shortcut_promo(meta.get("og:description") or meta.get("description")
                                       or article.get("description") or "")
    body = clean_shortcut_promo(_SELF_LINK.sub(r"\1", body))
    body = body if body != title and has_article_text(body) else ""
    if description == title or not has_article_text(description):
        description = ""
    author = clean_shortcut_promo(author or meta.get("author") or meta.get("article:author")
                                  or article.get("author") or "")
    extra = {key: value for key, value in {
        "description": description, "site_name": meta.get("og:site_name") or article.get("sitename"),
    }.items() if value}
    pictures = image_urls(url, (meta.get("og:image"), meta.get("twitter:image"), article.get("image"),
                                *doc.images, *images))
    status = "parsed" if body else "partial" if description or title or pictures else "failed"
    return ParsedLink(url, parser, title, body or description, author, pictures, extra, status,
                      "" if body else reason or ("metadata_only" if status == "partial" else "no_readable_text"))


def extract_article(url: str, html: str, parser: str, *, doc: ShortcutHTML | None = None,
                    visible: str = "", images=(), reason: str = "") -> ParsedLink:
    doc = doc or ShortcutHTML(html)
    try:
        document = bare_extraction(html, url=url, include_comments=False, with_metadata=True, include_links=True)
    except (ValueError, RecursionError):
        document = None
    fields = ("title", "author", "text", "description", "sitename", "image")
    article = document if isinstance(document, dict) else {key: getattr(document, key, None) for key in fields}
    body = article.get("text") or ""
    if not has_article_text(body) or body in {doc.region("title"), article.get("title")}:
        body = doc.region("bilibili_body") or doc.body()
    visible = clean_shortcut_promo(visible)
    if len(body) < MIN_ARTICLE_CHARS and len(visible) > len(body) and has_article_text(visible):
        body = visible
    return html_result(url, parser, doc, body=body, article=article, images=images, reason=reason)


def rendered_article(frame, target, *, timeout: float) -> ParsedLink:
    html, visible, images = frame.locator("html").evaluate(_VISIBLE_DOM, timeout=timeout)
    url = target.geturl()
    if allowed_host(target.hostname, ("coolapk.com", "xiaoheihe.cn", "heybox.cn")) and _APP_WALL.search(visible.strip()):
        return ParsedLink(url, "playwright", status="failed", reason="access_restricted")
    return extract_article(url, html, "playwright", visible=visible, images=images)
