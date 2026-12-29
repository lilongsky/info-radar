"""Shared HTTP/TLS, hashing, HTML, timestamp, and health helpers for native collectors."""

from __future__ import annotations

import calendar
import hashlib
import json
import os
import re
import ssl
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import parse_qs, urlsplit

import httpx

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, CommentItem, MediaAttachment, StorageTier

_BLOCK_TAGS = frozenset({"p", "br", "li", "div", "hr", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote"})
_NON_TEXT_TAGS = frozenset({"script", "style", "template", "noscript"})
_VOID_TAGS = frozenset({"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"})
_PIXEL_RE = re.compile(r"(?:^|/)(?:1x1|pixel|spacer|tracking-pixel)(?:\.[a-z]+)?$", re.I)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_MAX_CONTENT_CHARS = 120_000


@dataclass(frozen=True, slots=True)
class CollectResult:
    """Outcome summary returned by a single native collector execution."""

    source: str
    artifacts: tuple[ArtifactEnvelope, ...] = ()
    fetched_count: int = 0
    errors: tuple[str, ...] = ()
    meta: dict[str, Any] = field(default_factory=dict)
    cursor_updates: dict[str, str] = field(default_factory=dict)
    on_commit: list[Callable[[], None]] = field(default_factory=list)


class NativeCollectorProtocol(Protocol):
    source_name: str
    def collect(self, *, limit: int = 200) -> CollectResult: ...


def now_ms() -> int: return int(time.time() * 1000)
def _env_get(env: Mapping[str, str] | None, key: str, default: str = "") -> str:
    return str((env if env is not None else os.environ).get(key, default) or "").strip()
def _env_csv(env: Mapping[str, str] | None, key: str, default: str = "") -> set[str]:
    return {p.strip().lower() for p in _env_get(env, key, default).split(",") if p.strip()}


def resolve_http_proxy(scheme: str, host: str, env: Mapping[str, str] | None = None) -> str | None:
    """Resolve optional HTTP(S) proxy while honoring NO_PROXY bypass rules."""
    lh = host.lower()
    if lh in {"localhost", "127.0.0.1", "::1"}:
        return None
    excluded = _env_csv(env, "NO_PROXY", "localhost,127.0.0.1,::1,.ts.net")
    if lh in excluded or any(lh.endswith(r) for r in excluded if r.startswith(".")):
        return None
    key = "HTTPS_PROXY" if scheme.lower() == "https" else "HTTP_PROXY"
    return (_env_get(env, key) or _env_get(env, key.lower())) or None


def outbound_ssl_context(host: str, env: Mapping[str, str] | None = None) -> ssl.SSLContext | None:
    """Load an extra CA bundle ONLY when OUTBOUND_CA_HOSTS explicitly allowlists the host."""
    allowlist = _env_csv(env, "OUTBOUND_CA_HOSTS")
    if not allowlist or host.lower() not in allowlist:
        return None
    ca_path = _env_get(env, "OUTBOUND_CA_FILE")
    if not ca_path:
        return None
    ca_file = Path(ca_path).expanduser()
    if not ca_file.is_file():
        return None
    ctx = ssl.create_default_context()
    ctx.load_verify_locations(cafile=str(ca_file))
    ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
    return ctx


def build_http_client(
    url: str, *, env: Mapping[str, str] | None = None, timeout: float = 20.0,
    follow_redirects: bool = False, headers: Mapping[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
) -> httpx.Client:
    """Build an httpx.Client with strict timeout, no implicit env leaks, and optional CA pinning."""
    target = urlsplit(url)
    host = (target.hostname or "").lower()
    ssl_ctx = outbound_ssl_context(host, env) if target.scheme.lower() == "https" else None
    proxy = None if transport is not None else resolve_http_proxy(target.scheme, host, env)
    return httpx.Client(
        timeout=httpx.Timeout(timeout), trust_env=False, proxy=proxy,
        verify=ssl_ctx if ssl_ctx is not None else True, follow_redirects=follow_redirects,
        headers=dict(headers) if headers else None, transport=transport,
    )


def safe_http_url(raw: object) -> str | None:
    """Validate and return an http(s) URL without credentials, or None."""
    if not isinstance(raw, str) or not (val := raw.strip()):
        return None
    try:
        parsed = urlsplit(val)
    except ValueError:
        return None
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname or parsed.username is not None:
        return None
    return val[:4000]


def safe_image_url(raw: object) -> str:
    """Normalize an image URL and filter tracking pixels / emoji assets."""
    if not isinstance(raw, str) or not (val := raw.strip()):
        return ""
    if val.startswith("//"):
        val = "https:" + val
    try:
        p = urlsplit(val)
        if p.scheme.lower() not in {"http", "https"} or not p.hostname or p.username is not None:
            return ""
        q = parse_qs(p.query)
        is_1x1 = q.get("width", q.get("w")) == ["1"] and q.get("height", q.get("h")) == ["1"]
        if "/we-emoji/" in p.path.lower() or _PIXEL_RE.search(p.path) or is_1x1:
            return ""
        return p._replace(fragment="").geturl()[:4000]
    except ValueError:
        return ""


def clean_text(value: object) -> str:
    """Normalize whitespace and strip unsafe ASCII control characters."""
    if not isinstance(value, str):
        return ""
    out: list[str] = []
    blank_run = 0
    for raw_line in _CTRL_RE.sub("", value).replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        line = re.sub(r"[ \t]+", " ", raw_line).strip()
        if not line:
            blank_run += 1
            if blank_run <= 1 and out:
                out.append("")
        else:
            blank_run = 0
            out.append(line)
    while out and not out[-1]:
        out.pop()
    return "\n".join(out)


def article_content(title: str, *parts: str) -> str:
    """Assemble title + body sections without duplicating the title prefix."""
    clean_title = clean_text(title)
    content = clean_title
    for raw in parts:
        part = clean_text(raw)
        if not part or part in content:
            continue
        if not content or part.startswith(content + "\n"):
            content = part
        else:
            content += ("\n" if content == clean_title else "\n\n") + part
    return content[:_MAX_CONTENT_CHARS]


def _px(raw: object) -> int | None:
    if not isinstance(raw, str):
        return None
    t = raw.strip().lower().removesuffix("px").strip()
    if not re.fullmatch(r"\d{1,5}(?:\.\d+)?", t):
        return None
    try:
        return int(float(t))
    except (ValueError, OverflowError):
        return None


def _is_hidden_style(style: str) -> bool:
    if not style:
        return False
    low = style.lower()
    return bool(re.search(r"display\s*:\s*none|visibility\s*:\s*hidden|opacity\s*:\s*0(?:\.0+)?(?:\s*!important)?(?:\s*;|\s*$)", low))


def _is_beacon_img(attrs: Mapping[str, str | None]) -> bool:
    w, h = _px(attrs.get("width")), _px(attrs.get("height"))
    return "hidden" in attrs or (w is not None and w <= 4) or (h is not None and h <= 4) or _is_hidden_style(attrs.get("style") or "")


class RichHTMLParser(HTMLParser):
    """Minimal safe HTML-to-text parser ignoring scripts, hidden blocks, and tracking pixels."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.images: list[dict[str, str]] = []
        self._hidden: list[str] = []
        self._hidden_box: list[str] = []

    @property
    def text(self) -> str:
        return clean_text(re.sub(r" +", " ", "".join(self.parts)))

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        amap = dict(attrs)
        if tag in _NON_TEXT_TAGS:
            self._hidden.append(tag)
        if tag not in _VOID_TAGS and ("hidden" in amap or _is_hidden_style(amap.get("style") or "")):
            self._hidden_box.append(tag)
        if self._hidden or self._hidden_box:
            return
        if tag == "img" and not _is_beacon_img(amap):
            url = next((u for k in ("data-src", "data-original", "src") if (u := safe_image_url(amap.get(k)))), "")
            if url:
                self.images.append({"url": url, "alt": " ".join((amap.get("alt") or "").split())})
        elif tag in _BLOCK_TAGS:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if self._hidden_box and self._hidden_box[-1] == tag:
            self._hidden_box.pop()
        if self._hidden:
            if self._hidden[-1] == tag:
                self._hidden.pop()
            return
        if not self._hidden_box and tag in _BLOCK_TAGS - {"br", "hr"}:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._hidden and not self._hidden_box:
            self.parts.append(re.sub(r"\s+", " ", data))


def parse_html_rich(html: str) -> RichHTMLParser:
    parser = RichHTMLParser()
    parser.feed(html)
    parser.close()
    return parser


def normalize_timestamp_ms(value: object, *, default_ms: int | None = None) -> int | None:
    """Normalize datetime, struct_time, epoch sec/ms, or ISO-8601 string into UTC epoch ms."""
    if value is None or isinstance(value, bool):
        return default_ms
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, time.struct_time):
        try:
            return int(calendar.timegm(value) * 1000)
        except (OverflowError, OSError, TypeError, ValueError):
            return default_ms
    if isinstance(value, (int, float)):
        num = float(value)
        return int(num if num >= 100_000_000_000 else num * 1000) if num > 0 else default_ms
    if isinstance(value, str) and (text := value.strip()):
        text = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            dt = datetime.fromisoformat(text)
            return int((dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)).timestamp() * 1000)
        except ValueError:
            return default_ms
    return default_ms


def compute_canonical_digest(body: ArtifactBody) -> str:
    payload = {
        "title": body.title or "", "text": body.text, "author": body.author or "",
        "url": body.url or "", "canonical_url": body.canonical_url or "",
        "quote_text": body.quote_text or "", "subtitles": list(body.subtitles),
        "hot_comments": [{"id": c.comment_id, "author": c.author, "text": c.text, "likes": c.likes} for c in body.hot_comments],
        "danmaku": list(body.danmaku), "ocr_texts": list(body.ocr_texts),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def compute_artifact_uid(source: str, channel: str, native_id: str, canonical_digest: str) -> str:
    return hashlib.sha256(f"{source}\0{channel}\0{native_id}\0{canonical_digest}".encode("utf-8")).hexdigest()[:32]


def build_artifact_envelope(
    *, source: str, channel: str, native_id: str, scope: ArtifactScope, text: str,
    title: str | None = None, author: str | None = None, url: str | None = None,
    canonical_url: str | None = None, posted_ms: int | None = None,
    received_ms: int | None = None, known_ms: int | None = None, rev: int = 1,
    hot_comments: Sequence[CommentItem] = (), media: Sequence[MediaAttachment] = (),
    ocr_texts: Sequence[str] = (), tags: Sequence[str] = (),
    channel_kind: str | None = None, reply_to_native_id: str | None = None,
    quote_text: str | None = None,
) -> ArtifactEnvelope:
    """Construct a validated immutable hot-tier ArtifactEnvelope with stable UID."""
    stamp = known_ms if known_ms is not None else now_ms()
    clean_url = safe_http_url(url)
    body = ArtifactBody(
        title=clean_text(title)[:300] or None if title else None,
        text=clean_text(text)[:_MAX_CONTENT_CHARS],
        author=clean_text(author)[:250] or None if author else None,
        url=clean_url, canonical_url=safe_http_url(canonical_url) or clean_url,
        reply_to_native_id=reply_to_native_id,
        quote_text=clean_text(quote_text)[:2000] or None if quote_text else None,
        hot_comments=tuple(hot_comments), media=tuple(media),
        ocr_texts=tuple(t for t in (clean_text(x) for x in ocr_texts) if t),
        tags=tuple(dict.fromkeys(clean_text(t) for t in tags if clean_text(t)))[:20],
        channel_kind=channel_kind,
    )
    uid = compute_artifact_uid(source, channel, native_id, compute_canonical_digest(body))
    return ArtifactEnvelope(
        uid=uid, source=source, channel=channel, native_id=native_id[:500],
        rev=max(1, rev), posted_ms=posted_ms,
        received_ms=received_ms if received_ms is not None else stamp, known_ms=stamp,
        scope=scope, storage=StorageTier.HOT, fmt=1, body=body, archive_ref=None,
    )


def check_we_mp_rss_health(
    *, base_url: str | None = None, admin_url: str | None = None,
    env: Mapping[str, str] | None = None, timeout: float = 3.0,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Probe the local we-mp-rss service without raising and return structured status."""
    raw_base = base_url if base_url is not None else (_env_get(env, "WE_MP_RSS_BASE_URL") or "http://127.0.0.1:14000")
    raw_admin = admin_url if admin_url is not None else _env_get(env, "WE_MP_RSS_ADMIN_URL")
    vb = (safe_http_url(raw_base) or "").rstrip("/")
    va = (safe_http_url(raw_admin) if raw_admin else vb or "").rstrip("/")
    if not vb:
        return {"reachable": False, "base_url": raw_base, "admin_url": va, "version": "", "error": "InvalidURL"}
    probe_url = f"{vb}/api/v1/wx/sys/base_info"
    try:
        with build_http_client(probe_url, env=env, timeout=timeout, follow_redirects=False, transport=transport) as client:
            resp = client.get(probe_url)
            resp.raise_for_status()
            payload = resp.json()
        if not isinstance(payload, dict) or payload.get("code") != 0:
            code = payload.get("code") if isinstance(payload, dict) else "invalid"
            return {"reachable": False, "base_url": vb, "admin_url": va, "version": "", "error": f"APIError({code})"}
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        ver = str(data.get("docker_version") or data.get("core_version") or data.get("api_version") or "").strip()
        return {"reachable": True, "base_url": vb, "admin_url": va, "version": ver, "error": ""}
    except (httpx.HTTPError, httpx.InvalidURL, ValueError, TypeError) as exc:
        return {"reachable": False, "base_url": vb, "admin_url": va, "version": "", "error": type(exc).__name__}
