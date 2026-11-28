from __future__ import annotations

import codecs
import json
import re
from dataclasses import dataclass
from html.parser import HTMLParser

from .sanitize import clean_lines, json_value
from .shortcut_http import Page

_CHARSET = re.compile(r"\bcharset\s*=\s*['\"]?\s*([\w.-]+)", re.I)
_HTML_CHARSET = re.compile(rb"<meta\b[^>]{0,1024}\bcharset\s*=\s*['\"]?\s*([\w.-]+)", re.I)
_IGNORED = {"script", "style", "noscript", "nav", "footer", "aside", "svg", "template", "iframe"}
_VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
_BLOCKS = {"article", "br", "div", "li", "main", "p", "section", "tr", "figure", "blockquote", "pre"} | {
    f"h{index}" for index in range(1, 7)
}
_REGIONS = {"title", "h1", "body", "main", "article", "p", "pre", "blockquote"}
_SIGNIFICANT_IDS = {
    "js_content": "wechat_body", "activity-name": "wechat_title", "js_name": "wechat_author",
    "article-content": "bilibili_body", "read-article-holder": "bilibili_body", "opus-module-content": "bilibili_body",
    "note-text": "xhs_body", "detail-desc": "xhs_body", "detail-title": "xhs_title",
}
_INITIAL_STATE = re.compile(r"(?:window\s*\.\s*)?__INITIAL_STATE__\s*=\s*")
_JS_VALUE = re.compile(r'"(?:\\.|[^"\\])*"|\bundefined\b')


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


class ShortcutHTML(HTMLParser):
    def __init__(self, html: str):
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.state: dict = {}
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
            if tag == "meta":
                name = (attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or "").lower()
                if name and (value := (attrs.get("content") or "").strip()):
                    self.meta.setdefault(name, value[:8000])
            elif tag in _BLOCKS:
                self._text.append("\n")
            if tag not in _VOID and len(self._regions) < 200:
                selectors = [attrs.get("id", ""), *(attrs.get("class") or "").split()]
                kind = next((_SIGNIFICANT_IDS[name] for name in selectors if name in _SIGNIFICANT_IDS), "")
                kind = kind or (tag if tag in _REGIONS else "")
                if kind:
                    self._regions.append(_Region(len(self._stack), kind, len(self._text)))
        if tag not in _VOID:
            self._stack.append((tag, hidden))

    def _finish(self, index: int) -> None:
        while self._regions and self._regions[-1].depth >= index:
            region = self._regions.pop()
            if region.start < len(self._text):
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
