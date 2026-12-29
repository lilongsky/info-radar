"""Read-only native Xiaoheihe hot news collector."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import time
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlencode, urlsplit

import httpx

from inforadar.adapters.sources.common import (
    CollectResult,
    article_content,
    build_artifact_envelope,
    build_http_client,
    clean_text,
    normalize_timestamp_ms,
    now_ms,
    safe_image_url,
)
from inforadar.contracts.artifact import (
    ArtifactEnvelope,
    ArtifactScope,
    CommentItem,
    MediaAttachment,
)
from inforadar.ports.source_config import SourceConfigStorePort

SOURCE = "xiaoheihe"
NEWS_CHANNEL_ID = "xiaoheihe_news"
API_BASE = "https://api.xiaoheihe.cn"
HOT_NEWS_PATH = "/bbs/app/hot_news/main_list"
LINK_TREE_PATH = "/bbs/app/link/tree"
SHARE_URL_TEMPLATE = "https://api.xiaoheihe.cn/v3/bbs/app/api/web/share?link_id={link_id}"
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_COMMON_PARAMS = {
    "os_type": "web",
    "app": "heybox",
    "client_type": "mobile",
    "version": "999.0.3",
    "x_client_type": "web",
    "x_os_type": "Mac",
    "x_app": "heybox",
    "heybox_id": "-1",
}
_HKEY_ALPHABET = "JKMNPQRTX1234OABCDFG56789H"
_CUBE_EMOJI_RE = re.compile(r"\[cube_[^\]\n]{1,24}\]")
_MIN_VIDEO_TEXT_CHARS = 20
_MAX_IMAGES = 4
_MAX_HOT_COMMENTS = 3
_MAX_SEEN_IDS = 500
_CURSOR_KEY = f"cursor:{SOURCE}:{NEWS_CHANNEL_ID}"


def _gf_o(val: int) -> int:
    return ((val << 1) ^ 27) & 255 if (val & 128) else (val << 1)


def _gf_a(val: int) -> int:
    return _gf_o(val) ^ val


def _gf_i(val: int) -> int:
    return _gf_a(_gf_o(val))


def _gf_r(val: int) -> int:
    return _gf_i(_gf_a(_gf_o(val)))


def _gf_n(val: int) -> int:
    return _gf_r(val) ^ _gf_i(val) ^ _gf_a(val)


def _hkey_checksum(ords: list[int]) -> int:
    return (
        (_gf_n(ords[0]) ^ _gf_r(ords[1]) ^ _gf_i(ords[2]) ^ _gf_a(ords[3]))
        + (_gf_a(ords[0]) ^ _gf_n(ords[1]) ^ _gf_r(ords[2]) ^ _gf_i(ords[3]))
        + (_gf_i(ords[0]) ^ _gf_a(ords[1]) ^ _gf_n(ords[2]) ^ _gf_r(ords[3]))
        + (_gf_r(ords[0]) ^ _gf_i(ords[1]) ^ _gf_a(ords[2]) ^ _gf_n(ords[3]))
    ) % 100


def sign_url(raw_url: str, *, timestamp: int | None = None, nonce: str | None = None) -> str:
    """Sign a Xiaoheihe API URL with hkey, _time, and nonce query parameters."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    nonce = nonce or hashlib.md5(secrets.token_bytes(16)).hexdigest().upper()
    parts = urlsplit(raw_url)
    path = "/" + "/".join(seg for seg in parts.path.split("/") if seg) + "/"
    nonce_digits = re.sub(r"\D", "", nonce + _HKEY_ALPHABET)
    u = hashlib.md5(nonce_digits.encode("utf-8")).hexdigest().lower()
    d = re.sub(r"\D", "", hashlib.md5(f"{ts + 1}{path}{u}".encode("utf-8")).hexdigest())[:9].ljust(9, "0")
    value = int(d)
    prefix_chars = []
    for _ in range(5):
        prefix_chars.append(_HKEY_ALPHABET[value % 26])
        value //= 26
    prefix = "".join(prefix_chars)
    suffix = _hkey_checksum([ord(ch) for ch in prefix[-4:]])
    sig = f"hkey={prefix}{suffix:02d}&_time={ts}&nonce={nonce}"
    query = f"{parts.query}&{sig}" if parts.query else sig
    return parts._replace(query=query).geturl()


def _clean_xh_text(value: object) -> str:
    if not isinstance(value, str):
        return ""
    return clean_text(_CUBE_EMOJI_RE.sub("", value))


def _extract_link_text(value: object) -> str:
    if not isinstance(value, str):
        return ""
    stripped = value.lstrip()
    if stripped.startswith("["):
        try:
            blocks = json.loads(stripped)
        except ValueError:
            blocks = None
        if isinstance(blocks, list):
            parts = [
                part
                for block in blocks
                if isinstance(block, Mapping)
                and "post_guide_card" not in block
                and block.get("type") in (None, "text")
                and (part := _clean_xh_text(block.get("text")))
            ]
            return clean_text("\n\n".join(parts))
    return _clean_xh_text(value)


def _link_id(value: object) -> int | None:
    if type(value) is int and value > 0:
        return value
    if isinstance(value, str) and value.strip().isdigit():
        parsed = int(value.strip())
        return parsed if parsed > 0 else None
    return None


def _nonneg_int(value: object) -> int:
    return value if type(value) is int and value >= 0 else 0


def _extract_images(row: Mapping[str, Any]) -> tuple[MediaAttachment, ...]:
    urls: list[str] = []
    seen: set[str] = set()
    for field in ("imgs", "thumbs"):
        candidates = row.get(field)
        if not isinstance(candidates, list):
            continue
        for raw in candidates:
            url = safe_image_url(raw)
            if url and url not in seen:
                seen.add(url)
                urls.append(url)
                if len(urls) >= _MAX_IMAGES:
                    return tuple(
                        MediaAttachment(sha256=hashlib.sha256(u.encode("utf-8")).hexdigest(), object_ref=u)
                        for u in urls
                    )
    return tuple(
        MediaAttachment(sha256=hashlib.sha256(u.encode("utf-8")).hexdigest(), object_ref=u)
        for u in urls
    )


def _extract_topics(row: Mapping[str, Any]) -> tuple[str, ...]:
    topics: list[str] = []
    raw_topics = row.get("topics")
    if not isinstance(raw_topics, list):
        return ()
    for entry in raw_topics:
        name = _clean_xh_text(entry.get("name") if isinstance(entry, Mapping) else entry)
        if name and name not in topics:
            topics.append(name)
    return tuple(topics[:6])


def _load_seen(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except ValueError:
        return []
    if isinstance(parsed, Mapping) and isinstance(parsed.get("seen_ids"), list):
        return [str(x) for x in parsed["seen_ids"] if isinstance(x, str)][-_MAX_SEEN_IDS:]
    return []


class XiaoheiheCollector:
    """Read-only collector for Xiaoheihe hot gaming news and top comments."""

    source_name = SOURCE

    def __init__(
        self,
        store: SourceConfigStorePort,
        *,
        env: Mapping[str, str] | None = None,
        timeout: float = 20.0,
        fetch_comments: bool = True,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._store = store
        self._env = env
        self._timeout = timeout
        self._fetch_comments = fetch_comments
        self._transport = transport

    def _fetch_detail(
        self,
        client: httpx.Client,
        link_id: int,
    ) -> tuple[str, str, tuple[CommentItem, ...]]:
        query = urlencode({**_COMMON_PARAMS, "link_id": link_id, "page": 1, "limit": 5, "is_first": 1})
        url = sign_url(f"{API_BASE}{LINK_TREE_PATH}?{query}")
        try:
            resp = client.get(url)
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, Mapping) or payload.get("status") != "ok":
                return "", "", ()
            result = payload.get("result") if isinstance(payload.get("result"), Mapping) else {}
            link = result.get("link") if isinstance(result.get("link"), Mapping) else {}
            user = link.get("user") if isinstance(link.get("user"), Mapping) else {}
            author = _clean_xh_text(user.get("username"))[:250]
            detail_text = _extract_link_text(link.get("text"))
            comments: list[CommentItem] = []
            for idx, entry in enumerate(result.get("comments") or ()):
                if not isinstance(entry, Mapping):
                    continue
                nested = entry.get("comment")
                primary = nested[0] if isinstance(nested, list) and nested and isinstance(nested[0], Mapping) else entry
                text = _clean_xh_text(primary.get("text"))
                if not text:
                    continue
                c_user = primary.get("user") if isinstance(primary.get("user"), Mapping) else {}
                c_author = _clean_xh_text(c_user.get("username"))[:80]
                comments.append(
                    CommentItem(
                        comment_id=str(primary.get("commentid") or f"{link_id}-c{idx}"),
                        author=c_author,
                        text=text[:300],
                        likes=_nonneg_int(primary.get("up")),
                    )
                )
                if len(comments) >= _MAX_HOT_COMMENTS:
                    break
            return author, detail_text, tuple(comments)
        except (httpx.HTTPError, ValueError, TypeError):
            return "", "", ()

    def collect(self, *, limit: int = 20) -> CollectResult:
        """Fetch latest Xiaoheihe hot news list and emit public ArtifactEnvelopes."""
        if self._store.is_channel_blacklisted(SOURCE, NEWS_CHANNEL_ID):
            return CollectResult(source=SOURCE, meta={"blacklisted": True})
        configured = self._store.list_source_feeds(source=SOURCE)
        if configured and not any(f.enabled for f in configured):
            return CollectResult(source=SOURCE, meta={"disabled": True})
        query = urlencode({**_COMMON_PARAMS, "offset": 0, "limit": max(1, min(limit, 50))})
        list_url = sign_url(f"{API_BASE}{HOT_NEWS_PATH}?{query}")
        known_ms = now_ms()
        seen_list = _load_seen(self._store.get_collector_kv(_CURSOR_KEY))
        seen_set = set(seen_list)
        artifacts: list[ArtifactEnvelope] = []
        errors: list[str] = []
        cursor_updates: dict[str, str] = {}
        fetched = 0
        try:
            with build_http_client(
                API_BASE,
                env=self._env,
                timeout=self._timeout,
                follow_redirects=False,
                headers={"User-Agent": USER_AGENT},
                transport=self._transport,
            ) as client:
                resp = client.get(list_url)
                resp.raise_for_status()
                payload = resp.json()
                if not isinstance(payload, Mapping) or payload.get("status") != "ok":
                    return CollectResult(source=SOURCE, errors=("Xiaoheihe API returned non-ok status",))
                result = payload.get("result") if isinstance(payload.get("result"), Mapping) else {}
                links = result.get("links") if isinstance(result.get("links"), list) else []
                fetched = len(links)
                for row in links:
                    if not isinstance(row, Mapping):
                        continue
                    lid = _link_id(row.get("linkid"))
                    title = _clean_xh_text(row.get("title"))[:250]
                    if lid is None or not title:
                        continue
                    desc = _clean_xh_text(row.get("description"))
                    media = _extract_images(row)
                    if bool(row.get("has_video")) and len(re.sub(r"\s+", "", desc)) < _MIN_VIDEO_TEXT_CHARS:
                        continue
                    if not desc and not media:
                        continue
                    url = SHARE_URL_TEMPLATE.format(link_id=lid)
                    if url in seen_set:
                        continue
                    author, detail_text, hot_comments = (
                        self._fetch_detail(client, lid) if self._fetch_comments else ("", "", ())
                    )
                    body_text = detail_text if len(detail_text) > len(desc) else desc
                    posted_ms = normalize_timestamp_ms(row.get("modify_at") or row.get("create_at"), default_ms=known_ms)
                    artifacts.append(
                        build_artifact_envelope(
                            source=SOURCE,
                            channel=NEWS_CHANNEL_ID,
                            native_id=url,
                            scope=ArtifactScope.PUBLIC,
                            title=title,
                            text=article_content(title, body_text),
                            author=author or None,
                            url=url,
                            posted_ms=posted_ms,
                            known_ms=known_ms,
                            hot_comments=hot_comments,
                            media=media,
                            tags=_extract_topics(row),
                            channel_kind="news",
                        )
                    )
                    seen_set.add(url)
                    seen_list.append(url)
                    if len(artifacts) >= limit:
                        break
        except (httpx.HTTPError, ValueError, OSError) as exc:
            errors.append(f"{SOURCE}: {type(exc).__name__}")
        if artifacts:
            cursor_updates[_CURSOR_KEY] = json.dumps({"seen_ids": seen_list[-_MAX_SEEN_IDS:]}, ensure_ascii=False)
        return CollectResult(
            source=SOURCE, artifacts=tuple(artifacts), fetched_count=fetched,
            errors=tuple(errors), meta={"channel": NEWS_CHANNEL_ID}, cursor_updates=cursor_updates,
        )
