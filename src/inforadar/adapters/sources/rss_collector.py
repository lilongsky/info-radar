"""Native RSS, RSSHub, and we-mp-rss Atom/RSS collector."""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Mapping, Sequence
from typing import Any

import feedparser
import httpx

from inforadar.adapters.sources.common import (
    CollectResult,
    article_content,
    build_artifact_envelope,
    build_http_client,
    check_we_mp_rss_health,
    clean_text,
    normalize_timestamp_ms,
    now_ms,
    parse_html_rich,
    safe_http_url,
    safe_image_url,
)
from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, MediaAttachment
from inforadar.contracts.sources import SourceFeedRecord
from inforadar.ports.source_config import SourceConfigStorePort

_MAX_FEED_BYTES = 12_000_000
_MAX_ENTRIES_PER_FEED = 100
_MAX_SEEN_IDS = 500
_DEFAULT_RSS_SOURCES = ("rss", "wechat_mp", "rsshub", "coolapk")
_CURSOR_PREFIX = "cursor:rss:"


def _entry_html_bodies(entry: Mapping[str, Any]) -> list[str]:
    content_parts = [
        part.get("value")
        for part in (entry.get("content") or ())
        if isinstance(part, Mapping)
    ]
    return [item for item in (*content_parts, entry.get("summary")) if isinstance(item, str) and item.strip()]


def _extract_body_and_media(
    entry: Mapping[str, Any],
) -> tuple[str, tuple[MediaAttachment, ...]]:
    parsed_bodies = [(p.text, p.images) for html in _entry_html_bodies(entry) if (p := parse_html_rich(html))]
    parsed_bodies.sort(key=lambda pair: len(pair[0]), reverse=True)
    text = parsed_bodies[0][0] if parsed_bodies else ""
    seen_urls: dict[str, str] = {}
    for _, imgs in parsed_bodies:
        for img in imgs:
            url = img.get("url", "")
            if url and url not in seen_urls:
                seen_urls[url] = img.get("alt", "")
    for key in ("media_thumbnail", "media_content", "enclosures"):
        for ref in entry.get(key) or ():
            if not isinstance(ref, Mapping):
                continue
            if (
                key != "media_thumbnail"
                and ref.get("medium") != "image"
                and not str(ref.get("type", "")).startswith("image/")
            ):
                continue
            url = safe_image_url(ref.get("url") or ref.get("href"))
            if url and url not in seen_urls:
                seen_urls[url] = ""
    media = tuple(
        MediaAttachment(sha256=hashlib.sha256(url.encode("utf-8")).hexdigest(), object_ref=url)
        for url in list(seen_urls)[:8]
    )
    return text, media


def _entry_author(entry: Mapping[str, Any]) -> str:
    detail = entry.get("author_detail")
    detail_name = detail.get("name") if isinstance(detail, Mapping) else None
    for candidate in (entry.get("author"), detail_name, entry.get("dc:creator")):
        if isinstance(candidate, str) and candidate.strip():
            return parse_html_rich(candidate).text[:250]
    return ""


def _parse_feed_bytes(data: bytes) -> Any:
    stream = io.BytesIO(data)
    try:
        feed = feedparser.parse(stream, sanitize_html=False, resolve_relative_uris=False)
    except TypeError as err:
        if "unexpected keyword argument" not in str(err):
            raise
        feed = feedparser.parse(io.BytesIO(data))
    if not getattr(feed, "version", None) and not getattr(feed, "entries", None):
        raise ValueError("Invalid RSS or Atom feed")
    if getattr(feed, "bozo", False) and not getattr(feed, "entries", None):
        raise ValueError("Malformed RSS or Atom feed")
    return feed


def _load_cursor(raw: str | None) -> tuple[int, list[str]]:
    if not raw:
        return 0, []
    try:
        data = json.loads(raw)
    except ValueError:
        return 0, []
    if not isinstance(data, Mapping):
        return 0, []
    try:
        last_ms = max(0, int(data.get("last_seen_ms") or 0))
    except (TypeError, ValueError):
        last_ms = 0
    raw_ids = data.get("seen_ids")
    seen_ids = [str(x) for x in raw_ids if isinstance(x, str)][:_MAX_SEEN_IDS] if isinstance(raw_ids, list) else []
    return last_ms, seen_ids


def _format_cursor(last_ms: int, seen_ids: Sequence[str]) -> str:
    deduped = list(dict.fromkeys(seen_ids))[-_MAX_SEEN_IDS:]
    return json.dumps({"last_seen_ms": last_ms, "seen_ids": deduped}, ensure_ascii=False)


def _fetch_feed_bytes(
    url: str,
    *,
    env: Mapping[str, str] | None,
    timeout: float,
    transport: httpx.BaseTransport | None,
) -> bytes:
    with build_http_client(url, env=env, timeout=timeout, follow_redirects=False, transport=transport) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            buf = bytearray()
            for chunk in resp.iter_bytes():
                if len(buf) + len(chunk) > _MAX_FEED_BYTES:
                    raise ValueError("RSS response exceeds size limit")
                buf.extend(chunk)
            return bytes(buf)


class RssCollector:
    """Collects enabled RSS, RSSHub, and we-mp-rss feeds into ArtifactEnvelopes."""

    source_name = "rss"

    def __init__(
        self,
        store: SourceConfigStorePort,
        *,
        env: Mapping[str, str] | None = None,
        sources: Sequence[str] = _DEFAULT_RSS_SOURCES,
        timeout: float = 20.0,
        transport: httpx.BaseTransport | None = None,
        check_we_mp_health: bool = True,
    ) -> None:
        self._store = store
        self._env = env
        self._sources = tuple(sources)
        self._timeout = timeout
        self._transport = transport
        self._check_we_mp_health = check_we_mp_health

    def _enabled_feeds(self) -> list[SourceFeedRecord]:
        feeds: list[SourceFeedRecord] = []
        for src in self._sources:
            for feed in self._store.list_source_feeds(source=src, enabled_only=True):
                if not self._store.is_channel_blacklisted(feed.source, feed.feed_key):
                    feeds.append(feed)
        return feeds

    def _collect_single_feed(
        self,
        feed: SourceFeedRecord,
        *,
        per_feed_limit: int,
        known_ms: int,
    ) -> tuple[list[ArtifactEnvelope], int, dict[str, str]]:
        url = safe_http_url(feed.url)
        if not url:
            raise ValueError(f"Invalid or forbidden feed URL scheme for {feed.source}/{feed.feed_key}")
        raw_bytes = _fetch_feed_bytes(url, env=self._env, timeout=self._timeout, transport=self._transport)
        parsed = _parse_feed_bytes(raw_bytes)
        cursor_key = f"{_CURSOR_PREFIX}{feed.source}:{feed.feed_key}"
        last_seen_ms, prev_seen = _load_cursor(self._store.get_collector_kv(cursor_key))
        seen_set = set(prev_seen)
        new_seen = list(prev_seen)
        high_ms = last_seen_ms
        artifacts: list[ArtifactEnvelope] = []
        entries = list(getattr(parsed, "entries", ()) or ())[:_MAX_ENTRIES_PER_FEED]
        for entry in entries:
            if len(artifacts) >= per_feed_limit:
                break
            if not isinstance(entry, Mapping):
                continue
            title_raw = entry.get("title")
            title = parse_html_rich(title_raw).text[:300] if isinstance(title_raw, str) else ""
            body_text, media = _extract_body_and_media(entry)
            link = safe_http_url(entry.get("link"))
            if not (title or body_text or link or media):
                continue
            raw_id = entry.get("id")
            native_id = raw_id.strip() if isinstance(raw_id, str) and raw_id.strip() else ""
            if not native_id:
                native_id = link or hashlib.sha256(f"{title}\n{body_text}".encode("utf-8")).hexdigest()
            native_id = native_id[:500]
            posted_ms = normalize_timestamp_ms(
                entry.get("published_parsed")
                or entry.get("updated_parsed")
                or entry.get("published")
                or entry.get("updated"),
                default_ms=known_ms,
            )
            if native_id in seen_set:
                continue
            if last_seen_ms and posted_ms is not None and posted_ms <= last_seen_ms and not prev_seen:
                continue
            seen_set.add(native_id)
            new_seen.append(native_id)
            if posted_ms is not None and posted_ms > high_ms:
                high_ms = posted_ms
            tags = [clean_text(t.get("term")) for t in (entry.get("tags") or ()) if isinstance(t, Mapping)]
            if feed.name:
                tags.append(feed.name)
            artifacts.append(
                build_artifact_envelope(
                    source=feed.source,
                    channel=feed.feed_key,
                    native_id=native_id,
                    scope=ArtifactScope.PUBLIC,
                    title=title or None,
                    text=article_content(title, body_text),
                    author=_entry_author(entry) or feed.name or None,
                    url=link,
                    posted_ms=posted_ms,
                    known_ms=known_ms,
                    media=media,
                    tags=tuple(t for t in tags if t),
                    channel_kind="wechat_mp" if feed.source == "wechat_mp" else "feed",
                )
            )
        cursor_updates = {cursor_key: _format_cursor(high_ms, new_seen)} if (artifacts or not prev_seen) else {}
        return artifacts, len(entries), cursor_updates

    def collect(self, *, limit: int = 200) -> CollectResult:
        """Fetch all enabled RSS/RSSHub/we-mp-rss feeds with deferred cursor updates."""
        known_ms = now_ms()
        feeds = self._enabled_feeds()
        meta: dict[str, Any] = {"feeds_total": len(feeds), "feeds_ok": 0, "feeds_failed": 0}
        if self._check_we_mp_health and any(f.source == "wechat_mp" for f in feeds):
            meta["we_mp_rss"] = check_we_mp_rss_health(env=self._env, transport=self._transport)
        artifacts: list[ArtifactEnvelope] = []
        errors: list[str] = []
        cursor_updates: dict[str, str] = {}
        fetched = 0
        for feed in feeds:
            remaining = max(0, limit - len(artifacts))
            if remaining == 0:
                break
            try:
                batch, seen_entries, updates = self._collect_single_feed(
                    feed,
                    per_feed_limit=min(_MAX_ENTRIES_PER_FEED, remaining),
                    known_ms=known_ms,
                )
                artifacts.extend(batch)
                cursor_updates.update(updates)
                fetched += seen_entries
                meta["feeds_ok"] += 1
            except (httpx.HTTPError, ValueError, RuntimeError, OSError) as exc:
                meta["feeds_failed"] += 1
                errors.append(f"{feed.source}/{feed.feed_key}: {type(exc).__name__}")
        return CollectResult(
            source=self.source_name,
            artifacts=tuple(artifacts[:limit]),
            fetched_count=fetched,
            errors=tuple(errors),
            meta=meta,
            cursor_updates=cursor_updates,
        )
