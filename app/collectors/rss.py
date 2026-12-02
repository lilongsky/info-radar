from __future__ import annotations

import calendar
import hashlib
import re
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

import feedparser

from .. import media_cache
from ..config import Settings
from ..db import Database
from ..pipeline.image_reader import image_run_budget, read_item_images
from ..pipeline.ingest import ingest_collected
from ..pipeline.sanitize import clean_lines, json_value, strip_media_player_noise, strip_source_prefix
from ..schemas import CollectedItem


BLOCK_TAGS = {"p", "br", "li", "div", "hr", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote"}
NON_TEXT_TAGS = {"script", "style", "template"}
PIXEL = re.compile(r"(?:^|/)(?:1x1|pixel|spacer|tracking-pixel)(?:\.[a-z]+)?$", re.I)


def image_url(raw: object) -> str:
    if not isinstance(raw, str):
        return ""
    value = raw.strip()
    if value.startswith("//"):
        value = "https:" + value
    try:
        target = urlsplit(value)
        if target.scheme not in {"http", "https"} or not target.hostname or target.username is not None:
            return ""
        query = parse_qs(target.query)
        if ("/we-emoji/" in target.path.lower() or PIXEL.search(target.path)
                or (query.get("width", query.get("w")) == ["1"] and query.get("height", query.get("h")) == ["1"])):
            return ""
        return target._replace(fragment="").geturl()
    except ValueError:
        return ""


def _html_text(parts: list[str]) -> str:
    return clean_lines(re.sub(r" +", " ", "".join(parts)))


class _RichHTMLParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.images: list[dict[str, str]] = []
        self.hidden: list[str] = []
        self.last_image: dict[str, str] | None = None
        self.caption: list[str] | None = None

    @property
    def text(self) -> str:
        return _html_text(self.parts)

    def handle_starttag(self, tag, attrs):
        if tag in NON_TEXT_TAGS:
            self.hidden.append(tag)
        if self.hidden:
            return
        attrs = dict(attrs)
        if tag == "img":
            sizes = [(attrs.get(key) or "").strip().lower() for key in ("width", "height")]
            self.last_image = None
            if all(size in {"0", "0px", "1", "1px"} for size in sizes):
                return
            urls = (image_url(attrs.get(key)) for key in ("data-src", "data-original", "src"))
            if url := next((value for value in urls if value), ""):
                self.last_image = {"url": url, "alt": " ".join((attrs.get("alt") or "").split()), "caption": ""}
                self.images.append(self.last_image)
        elif tag == "p" and self.last_image and "image-caption" in (attrs.get("class") or "").split():
            self.caption = []
        elif tag in BLOCK_TAGS:
            (self.caption if self.caption is not None else self.parts).append("\n")

    def handle_endtag(self, tag):
        if self.hidden:
            if self.hidden[-1] == tag:
                self.hidden.pop()
            return
        if tag == "p" and self.caption is not None:
            if self.last_image is not None:
                self.last_image["caption"] = _html_text(self.caption)
            self.caption = None
            self.last_image = None
        elif tag in BLOCK_TAGS - {"br", "hr"} and self.caption is None:
            self.parts.append("\n")

    def handle_data(self, data):
        if self.hidden:
            return
        data = re.sub(r"\s+", " ", data)
        if self.caption is not None:
            self.caption.append(data)
        else:
            self.parts.append(data)
            if data.strip():
                self.last_image = None


def _parse_html(html: str) -> _RichHTMLParser:
    parser = _RichHTMLParser()
    parser.feed(html)
    parser.close()
    return parser


def plain_text(html: str) -> str:
    return _parse_html(html).text


def _entry_html(entry: dict) -> list[str]:
    bodies = [part.get("value") for part in entry.get("content") or () if isinstance(part, dict)]
    return [body for body in [*bodies, entry.get("summary")] if isinstance(body, str) and body]


def _rich_body(bodies: list[str]) -> tuple[str, list[dict[str, str]], str]:
    parsed = []
    original_content = ""
    for html in bodies:
        part = _parse_html(html)
        original_text = part.text
        if len(original_text) > len(original_content):
            original_content = original_text
        parsed.append((clean_lines(strip_media_player_noise(original_text)), part.images))
    parsed.sort(key=lambda part: len(part[0]), reverse=True)
    images = {}
    for _, inline in parsed:
        for image in inline:
            known = images.setdefault(image["url"], image)
            for key in ("alt", "caption"):
                known[key] = known[key] or image[key]
    return (parsed[0][0] if parsed else ""), list(images.values()), original_content


def _entry_body(entry: dict) -> str:
    return _rich_body(_entry_html(entry))[0]


def article_content(title: str, *parts: str) -> str:
    content = clean_lines(strip_source_prefix(title))
    for part in parts:
        part = clean_lines(strip_source_prefix(part))
        if not part or part in content:
            continue
        if not content or part.startswith(content + "\n"):
            content = part
        else:
            content += ("\n" if content == title else "\n\n") + part
    return content[:120_000]


def _entry_author(entry: dict) -> str:
    detail = json_value(entry.get("author_detail"), {})
    for value in (entry.get("author"), detail.get("name"), entry.get("dc:creator")):
        if isinstance(value, str) and value.strip():
            return plain_text(value)[:250]
    return ""


def _entry_images(entry: dict, inline: list[dict]) -> list[dict]:
    images = {image["url"]: image for image in inline}
    for key in ("media_thumbnail", "media_content", "enclosures"):
        for ref in entry.get(key) or ():
            if not isinstance(ref, dict):
                continue
            if key != "media_thumbnail" and ref.get("medium") != "image" and not str(ref.get("type", "")).startswith("image/"):
                continue
            if url := image_url(ref.get("url") or ref.get("href")):
                images.setdefault(url, {"url": url, "alt": "", "caption": ""})
    return list(images.values())


def _entry_timestamp(entry: dict) -> datetime:
    published = entry.get("published_parsed") or entry.get("updated_parsed")
    if published:
        try:
            return datetime.fromtimestamp(calendar.timegm(published), timezone.utc)
        except (OverflowError, OSError, TypeError, ValueError):
            pass
    return datetime.now(timezone.utc)


def collect_source(settings: Settings, db: Database, spec: dict, *,
                   remaining_run_budget: list[int] | None = None, allow_vision: bool = True) -> int:
    url, source, channel_id, name = (spec[key] for key in ("url", "source", "id", "name"))
    hours = spec.get("expected_interval_hours")
    with settings.http(url) as client, client.stream("GET", url) as response:
        response.raise_for_status()
        chunks = bytearray()
        for chunk in response.iter_bytes():
            if len(chunks) + len(chunk) > 12_000_000:
                raise ValueError("RSS response exceeds size limit")
            chunks.extend(chunk)
    data = bytes(chunks)
    try:
        feed = feedparser.parse(data, sanitize_html=False, resolve_relative_uris=False)
    except TypeError as error:
        if not str(error).endswith(("unexpected keyword argument 'sanitize_html'",
                                    "unexpected keyword argument 'resolve_relative_uris'")):
            raise
        feed = feedparser.parse(data)
    if not feed.version or (feed.bozo and not feed.entries):
        raise ValueError("Invalid RSS or Atom feed")
    entries = {}
    for entry in feed.entries[:100]:
        time = _entry_timestamp(entry)
        title_raw = entry.get("title")
        title = plain_text(title_raw) if isinstance(title_raw, str) else ""
        bodies = _entry_html(entry)
        content, images, original_content = _rich_body(bodies)
        images = _entry_images(entry, images)
        link_raw = entry.get("link")
        link = link_raw.strip() if isinstance(link_raw, str) else ""
        if not (title or content or link or images):
            continue
        identity_raw = entry.get("id")
        identity = identity_raw.strip() if isinstance(identity_raw, str) else ""
        if not identity:
            # Match the fallback ID from before player noise was stripped.
            identity = link or hashlib.sha256((title + original_content).encode()).hexdigest()
        item = CollectedItem(
            source=source, channel_id=channel_id, channel_name=name, message_id=identity[:500],
            timestamp=time, content=article_content(title, content), author=_entry_author(entry),
            url=link[:4000] if link.lower().startswith(("https://", "http://")) else None,
            batch_meta={"expected_interval_hours": hours},
        )
        entries.setdefault(item.message_id, (item, title, images))

    previous = {}
    if entries:
        marks = ",".join("?" for _ in entries)
        previous = {row["message_id"]: row for row in db.rows(f"""
            SELECT message_id,status,content,author,ocr_text,media_json,extra_json FROM raw_items
            WHERE source=? AND channel_id=? AND message_id IN ({marks})
            """, (source, channel_id, *entries))}
    items = []
    cache_ids: dict[str, None] = {}
    attempted_media: set[str] = set()
    if remaining_run_budget is None:
        remaining_run_budget = image_run_budget(settings)
    for item, title, images in entries.values():
        old = previous.get(item.message_id, {})
        # Housekeeping may have pruned this entry while an earlier entry was being enriched.
        if old.get("status") == "pruned" or db.rows("""
            SELECT 1 FROM raw_items WHERE source=? AND channel_id=? AND message_id=? AND status='pruned'
            """, (source, channel_id, item.message_id)):
            continue
        old_media = json_value(old.get("media_json"), [])
        registered = {image["url"]: image for image in old_media
                      if isinstance(image, dict) and isinstance(image.get("url"), str)}
        media = []
        for image in images:
            url = image["url"]
            caption = (image["caption"] or image["alt"])[:1000]
            known = registered.pop(url, {})
            role = known.get("role", "inline")
            media_id = known.get("media_id")
            if not media_id or (caption and caption != known.get("caption")):
                media_id = db.register_media(url, source, role=role, caption=caption)
            media.append({"media_id": media_id, "url": url, "role": role, "caption": caption or known.get("caption", "")})
        media.extend(registered.values())
        item.media = media
        if media:
            item.extra = json_value(old.get("extra_json"), {})
            item.extra["title"] = title
            item.ocr_text = old.get("ocr_text", "")
            read_item_images(settings, db, item, remaining_run_budget=remaining_run_budget,
                             title=title, attempted_media=attempted_media, allow_vision=allow_vision)
            if media != old_media:
                for ref in media[:4]:
                    if media_id := ref.get("media_id"):
                        cache_ids[media_id] = None
        items.append(item)
    ids = ingest_collected(items, settings, db, previous, allow_vision=allow_vision)
    if entries or source != "wechat_mp":
        db.mark_source(source, channel_id, name, hours)
    else:
        db.mark_source(source, channel_id, name, hours, error="微信公众号源尚未提供文章")
    for media_id in cache_ids:
        if media_id in attempted_media:
            continue
        try:
            asset = db.get_media(media_id)
            if asset and not (asset["ocr_text"] or asset["vision_text"]):
                media_cache.ensure_cached(settings, db, media_id)
        except Exception:
            continue
    return len(ids)
