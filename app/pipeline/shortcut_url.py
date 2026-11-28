from __future__ import annotations

import fcntl
import http.client
import json
import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from urllib.parse import SplitResult, parse_qs, urlencode, urljoin, urlsplit

from .. import media_cache
from ..collectors.rss import article_content
from ..config import Settings
from ..db import Database, now
from ..schemas import CollectedItem
from ..security import MAX_IMAGE_BYTES
from .image_reader import merge_image_notes
from .ocr import OCR, OCRUnavailable
from .sanitize import (STAT_KEYS, clean_lines, clean_shortcut_promo, clean_shortcut_share_text, extract_bvid,
                       is_shortcut_url, json_value, video_url)
from .shortcut_html import ShortcutHTML, page_text
from .shortcut_http import FetchError, Page, get, remaining, target_url
from .shortcut_ingest import infer_shared_app

log = logging.getLogger(__name__)
_MAX_ATTEMPTS = 3
_RETRYABLE = {"timeout", "network_error", "dns_error", "upstream_error", "rate_limited", "detail_unavailable"}
_XHS_PATH = re.compile(r"/(?:discovery/item|explore|user/profile/[a-zA-Z0-9_-]+)/([a-fA-F0-9]{24})/?\Z")
_BILI_PATH = re.compile(r"/video/(BV[0-9A-Za-z]{10}|av[0-9]{1,18})/?\Z")
_TWEET_PATH = re.compile(r"/(?:[A-Za-z0-9_]+/status|i/web/status)/([0-9]{1,22})(?:/(?:photo|video)/\d+)?/?\Z")
_WALL_TITLE = re.compile(
    r"(?:小红书(?:\s*-\s*你的生活兴趣社区)?|小红书网页端|微信公众平台|安全验证|访问受限|登录|请先登录"
    r"|just a moment[.…]*|(?:please )?sign in|log in|access denied|enable javascript|x|twitter)[!！。\s]*\Z", re.I
)
_BILI_BASE = "https://api.bilibili.com"
_BILI_HEADERS = {"User-Agent": media_cache.USER_AGENT, "Referer": "https://www.bilibili.com/"}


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


def _text(value: object) -> str:
    if isinstance(value, str):
        return clean_lines(value.encode("utf-8", errors="replace").decode("utf-8"))
    return ""


def _num(value: object) -> int:
    return value if type(value) is int and value >= 0 else 0


def _https_url(value: object) -> str:
    if not isinstance(value, str):
        return ""
    raw = value.strip()
    if raw.startswith("//"):
        raw = "https:" + raw
    elif raw.startswith("http://"):
        raw = "https://" + raw.removeprefix("http://")
    try:
        target = urlsplit(raw)
    except ValueError:
        return ""
    return target._replace(fragment="").geturl() if target.scheme == "https" and target.hostname else ""


def _matches_host(url: SplitResult, domains: tuple[str, ...]) -> bool:
    return media_cache.allowed_host(url.hostname or "", domains)


def _xhs_note(url: SplitResult) -> re.Match | None:
    return _XHS_PATH.fullmatch(url.path) if _matches_host(url, ("xiaohongshu.com",)) else None


def _bili_video(url: SplitResult) -> re.Match | None:
    return _BILI_PATH.fullmatch(url.path) if _matches_host(url, ("bilibili.com",)) else None


def _tweet(url: SplitResult) -> re.Match | None:
    return _TWEET_PATH.fullmatch(url.path) if _matches_host(url, ("x.com", "twitter.com")) else None


def _platform_target(url: SplitResult) -> bool:
    return bool(_xhs_note(url) or _bili_video(url) or _tweet(url))


def _images(url: str, values) -> tuple[str, ...]:
    result = {}
    for value in values:
        if not isinstance(value, str) or not value:
            continue
        raw = "https:" + value.strip() if value.strip().startswith("//") else value.strip()
        try:
            image = target_url(urljoin(url, raw)).geturl()
        except ValueError:
            continue
        result[image] = None
        if len(result) == 4:
            break
    return tuple(result)


def _failed(url: str, parser: str, reason: str) -> ParsedLink:
    return ParsedLink(url, parser, status="failed", reason=reason)


def _check_page(page: Page) -> None:
    status = page.status
    if status is not None and 200 <= status < 300:
        return
    reason = {
        401: "access_restricted", 403: "access_restricted", 404: "not_found", 410: "not_found", 429: "rate_limited",
    }.get(status, "upstream_error" if status and status >= 500 else "unavailable")
    raise FetchError(reason)


def _html(page: Page) -> ShortcutHTML:
    _check_page(page)
    mime = page.content_type.partition(";")[0].strip().lower()
    if mime and mime not in {"text/html", "application/xhtml+xml", "text/plain"}:
        raise FetchError("unsupported_content")
    return ShortcutHTML(page_text(page))


def _json(page: Page) -> dict:
    _check_page(page)
    try:
        return json_value(json.loads(page.body), {})
    except (ValueError, RecursionError):
        raise FetchError("invalid_response") from None


def _html_result(page: Page, doc: ShortcutHTML, parser: str, *, body: str, title: str = "", author: str = "",
                 reason: str = "") -> ParsedLink:
    meta = doc.meta
    title = clean_shortcut_promo(title or meta.get("og:title") or doc.region("title") or doc.region("h1"))
    if _WALL_TITLE.fullmatch(title):
        return _failed(page.url, parser, "access_restricted")
    description = clean_shortcut_promo(meta.get("og:description") or meta.get("description") or "")
    body = clean_shortcut_promo(body)
    if body == title:
        body = ""
    if not body and description == title:
        description = ""
    if not body and not description:
        return _failed(page.url, parser, reason or "no_readable_text")
    author = clean_shortcut_promo(author or meta.get("author") or meta.get("article:author") or "")
    extra = {key: value for key, value in {"description": description, "site_name": meta.get("og:site_name")}.items() if value}
    return ParsedLink(page.url, parser, title, body or description, author,
                      _images(page.url, (meta.get("og:image"), meta.get("twitter:image"))), extra,
                      status="parsed" if body else "partial", reason="" if body else reason or "metadata_only")


def _xhs_image_url(image: dict) -> str:
    infos = json_value(image.get("infoList"), [])
    fallback = json_value(infos[0], {}).get("url") if infos else None
    for candidate in (image.get("urlDefault"), image.get("url"), image.get("urlPre"), fallback):
        if isinstance(candidate, str) and candidate.strip():
            raw = candidate.strip()
            return "https:" + raw if raw.startswith("//") else raw
    return ""


def _xhs_subtitle_text(value: object, download: Callable[[str], bytes]) -> str:
    if isinstance(value, str):
        return _text(value)[:12_000]
    tracks = json_value(value, [])
    for track in tracks:
        if not isinstance(track, dict):
            continue
        if isinstance(direct := track.get("text"), str) and direct.strip():
            return _text(direct)[:12_000]
        url = _https_url(track.get("url"))
        if not url:
            continue
        try:
            srt = download(url).decode("utf-8-sig")
        except (OSError, http.client.HTTPException, ValueError):
            continue
        cues = []
        for block in re.split(r"\r?\n\s*\r?\n", srt):
            for line in block.splitlines():
                if re.match(r"^\d{2}:\d{2}:\d{2}[,.]\d{3}\s+-->", line):
                    cues.append(block.split(line, 1)[1].strip())
                    break
        if text := _text("\n".join(cues)):
            return text[:12_000]
    return ""


def _xhs_result(settings: Settings, url: str, feed_id: str, detail: dict, deadline: float, parser: str) -> ParsedLink:
    note = json_value(detail.get("note"), {})
    headline = clean_shortcut_promo(_text(note.get("title")) or _text(note.get("displayTitle")))
    author = json_value(note.get("user"), {})
    name = _text(author.get("nickname")) or _text(author.get("nickName"))
    video = json_value(note.get("video"), {})

    def download_subtitle(src: str) -> bytes:
        page = get(settings, src, deadline, max_bytes=512_000)
        _check_page(page)
        return page.body

    subtitles = _xhs_subtitle_text(video.get("subtitles") or video.get("subTitles") or note.get("subtitles"),
                                   download=download_subtitle)
    comments = json_value(detail.get("comments"), {}).get("list")
    if comments is None:
        comments = detail.get("comments")
    hot = [_text(json_value(comment, {}).get("content"))[:1200] for comment in json_value(comments, [])[:5]]
    blocks = [_text(note.get("desc"))]
    if subtitles:
        blocks.append("【字幕】\n" + subtitles)
    if any(hot):
        blocks.append("【热评】\n" + "\n".join(filter(None, hot)))
    images = _images(url, (_xhs_image_url(json_value(image, {})) for image in json_value(note.get("imageList"), [])))
    if not images:
        images = _images(url, (_xhs_image_url(json_value(note.get("cover"), {})),))
    body = clean_shortcut_promo("\n\n".join(filter(None, blocks)))
    if not body and not headline and not images:
        return _failed(url, parser, "detail_unavailable")
    return ParsedLink(url, parser, headline, body, name, images, {"xhs_feed_id": feed_id})


def _xhs_html(settings: Settings, page: Page, canonical: str, feed_id: str, deadline: float, reason: str) -> ParsedLink:
    doc = _html(page)
    if not (note_match := _xhs_note(urlsplit(page.url))) or note_match[1] != feed_id:
        return _failed(canonical, "xiaohongshu-html", reason or "access_restricted")
    note_state = json_value(doc.state.get("note"), {})
    details = json_value(note_state.get("noteDetailMap", doc.state.get("noteDetailMap")), {})
    detail = json_value(details.get(feed_id), {})
    if detail and "note" not in detail:
        detail = {"note": detail}
    elif not detail:
        note = json_value(note_state.get("noteData") or note_state.get("noteInfo") or note_state, {})
        if note.get("noteId", feed_id) == feed_id:
            detail = {"note": note}
    if detail:
        result = _xhs_result(settings, canonical, feed_id, detail, deadline, "xiaohongshu-html")
        if result.body:
            return result
    result = _html_result(page, doc, "xiaohongshu-html", body=doc.region("xhs_body"),
                          title=doc.region("xhs_title"), reason=reason)
    return replace(result, url=canonical, extra={**result.extra, "xhs_feed_id": feed_id})


def _resolve_xhs(settings: Settings, page: Page, target: SplitResult, feed_id: str, deadline: float) -> ParsedLink:
    query = parse_qs(target.query)
    token = query.get("xsec_token", [""])[0]
    source = query.get("xsec_source", [""])[0]
    params = {key: value for key, value in (("xsec_token", token), ("xsec_source", source)) if value}
    canonical = target._replace(query=urlencode(params)).geturl()
    try:
        html = get(settings, page.url, deadline) if page.status is None else page
        return _xhs_html(settings, html, canonical, feed_id, deadline, "")
    except FetchError as error:
        return _failed(canonical, "xiaohongshu-html", error.reason)


def _bili_view_fields(view: dict) -> dict:
    owner, stat = (json_value(view.get(key), {}) for key in ("owner", "stat"))
    fields = dict(
        aid=_num(view.get("aid")),
        cid=_num(view.get("cid")),
        title=_text(view.get("title"))[:250],
        desc=_text(view.get("desc"))[:60_000],
        duration=_num(view.get("duration")),
        tname=_text(view.get("tname"))[:100],
        author=_text(owner.get("name"))[:250],
        up_mid=_num(owner.get("mid")),
        stat={name: _num(stat.get(name)) for name in STAT_KEYS if name in stat},
    )
    if pic := _https_url(view.get("pic")):
        fields["cover_url"] = pic
    return fields


def _resolve_bilibili(settings: Settings, page: Page, video_id: str, deadline: float) -> ParsedLink:
    params = {"aid": video_id[2:]} if video_id.startswith("av") else {"bvid": video_id}
    url = _BILI_BASE + "/x/web-interface/view?" + urlencode(params)
    try:
        payload = _json(get(settings, url, min(deadline, time.monotonic() + 8),
                            allowed_hosts=("api.bilibili.com",), headers=dict(_BILI_HEADERS)))
        view = json_value(payload.get("data"), {}) if payload.get("code", 0) == 0 else {}
        fields = _bili_view_fields(view)
        fields.update(title=clean_shortcut_promo(fields["title"]), desc=clean_shortcut_promo(fields["desc"]))
        bvid = extract_bvid(view.get("bvid"), video_id)
        if bvid and fields["title"]:
            canonical = video_url(bvid)
            meta = {key: fields[key] for key in ("duration", "stat", "tname", "up_mid")}
            fields.update(bvid=bvid, video_url=canonical, video_meta={"bvid": bvid, **meta})
            return ParsedLink(canonical, "bilibili-api", fields["title"], fields["desc"], fields["author"],
                              _images(canonical, (fields.get("cover_url"),)), fields)
    except FetchError:
        pass
    html = get(settings, page.url, deadline) if page.status is None else page
    return _html_result(html, _html(html), "bilibili-html", body="")


def _resolve_tweet(settings: Settings, page: Page, status_id: str, deadline: float) -> ParsedLink:
    canonical = f"https://x.com/i/status/{status_id}"
    try:
        html = get(settings, page.url, min(deadline, time.monotonic() + 4)) if page.status is None else page
        if _tweet(urlsplit(html.url)):
            result = _html_result(html, _html(html), "x-html", body="")
            if result.status != "failed":
                return result
    except FetchError:
        pass
    oembed = "https://publish.twitter.com/oembed?" + urlencode({
        "url": f"https://twitter.com/i/status/{status_id}", "omit_script": "true",
    })
    try:
        data = _json(get(settings, oembed, min(deadline, time.monotonic() + 5), allowed_hosts=("publish.twitter.com",)))
        if body := clean_shortcut_promo(ShortcutHTML(_text(data.get("html"))).region("p")):
            return ParsedLink(canonical, "x-oembed", body=body, author=_text(data.get("author_name")))
    except FetchError:
        pass
    try:
        payload = _json(get(settings, f"https://api.fxtwitter.com/2/status/{status_id}", deadline,
                            allowed_hosts=("api.fxtwitter.com",)))
        post = json_value(payload.get("status") or payload.get("tweet"), {})
        if body := clean_shortcut_promo(_text(post.get("text"))):
            author = _text(json_value(post.get("author"), {}).get("name"))
            return ParsedLink(canonical, "x-fxtwitter", body=body, author=author)
    except FetchError as error:
        return _failed(canonical, "x", error.reason)
    return _failed(canonical, "x", "no_readable_text")


def resolve_url(settings: Settings, db: Database, url: str, *, deadline: float) -> ParsedLink:
    del db
    canonical = ""
    parser = "html"
    try:
        page = get(settings, url, deadline, stop_at=_platform_target)
        canonical = page.url
        target = urlsplit(canonical)
        if match := _xhs_note(target):
            parser = "xiaohongshu"
            return _resolve_xhs(settings, page, target, match[1], deadline)
        if match := _bili_video(target):
            parser = "bilibili-html"
            return _resolve_bilibili(settings, page, match[1], deadline)
        if match := _tweet(target):
            return _resolve_tweet(settings, page, match[1], deadline)
        if target.hostname == "mp.weixin.qq.com":
            parser = "wechat-mp"
            doc = _html(page)
            return _html_result(page, doc, parser, body=doc.region("wechat_body"), title=doc.region("wechat_title"),
                                author=doc.region("wechat_author"))
        if _matches_host(target, ("bilibili.com",)):
            parser = "bilibili-html"
            doc = _html(page)
            return _html_result(page, doc, parser, body=doc.region("bilibili_body") or doc.body())
        return _html_result(page, (doc := _html(page)), parser, body=doc.body())
    except FetchError as error:
        return _failed(canonical, parser, error.reason)
    except (ValueError, OSError, RecursionError) as error:
        log.warning("Shortcut URL parsing failed (%s)", type(error).__name__)
        return _failed(canonical, parser, "invalid_content")


def needs_url_enrichment(row: dict) -> bool:
    if not is_shortcut_url(row):
        return False
    extra = json_value(row.get("extra_json"), {})
    state = json_value(extra.get("url_parse"), {})
    status = state.get("status")
    return (status in (None, "pending")
            or (status == "partial" and state.get("reason") in _RETRYABLE
                and state.get("attempts", 0) in range(_MAX_ATTEMPTS)))


def _read_images(result: ParsedLink, row: dict, settings: Settings, db: Database, deadline: float,
                 *, allow_vision: bool) -> CollectedItem:
    item = CollectedItem.model_construct(source=row["source"], extra={}, media=[], ocr_text="")
    ocr = OCR(settings, db)

    def download(src: str) -> bytes:
        headers = {"Referer": "https://www.xiaohongshu.com/"} if result.parser.startswith("xiaohongshu-") else None
        page = get(settings, src, deadline, headers=headers, max_bytes=MAX_IMAGE_BYTES)
        _check_page(page)
        return page.body

    readings = []
    for url in result.images:
        if time.monotonic() >= deadline:
            break
        is_cover = url == result.extra.get("cover_url")
        role, caption = ("cover", "视频封面") if is_cover else ("inline", "")
        media_id = db.register_media(url, row["source"], role, caption)
        if not (cached := media_cache.ensure_cached(settings, db, media_id, downloader=download)):
            continue
        item.media.append({"media_id": media_id, "role": role, "caption": caption})
        try:
            path, mime = cached
            text, vision, _ = ocr.analyze_image(path.read_bytes(), allow_vision=allow_vision and time.monotonic() < deadline)
            asset = db.get_media(media_id)
            if asset and (text or vision):
                db.update_media_cache(media_id, str(path), mime, asset["width"], asset["height"],
                                      ocr_text=text or None, vision_text=vision or None)
                readings.append({"media_id": media_id, "caption": caption, "ocr_text": text, "vision_text": vision})
                if is_cover:
                    item.extra.update(cover_ocr=text, cover_vision=vision)
        except (OCRUnavailable, OSError, ValueError):
            continue
    merge_image_notes(item, readings)
    return item


def enrich_shortcut_url(settings: Settings, db: Database, item_id: str, *, deadline: float | None = None,
                        allow_vision: bool = True) -> dict | None:
    deadline = deadline if deadline is not None else time.monotonic() + 65
    if time.monotonic() >= deadline:
        return None
    with (db.path.parent / ".shortcut-url.lock").open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return None
        rows = db.rows("SELECT * FROM raw_items WHERE memory_id=? AND status='active'", (item_id,))
        if not rows or not needs_url_enrichment(row := rows[0]):
            return None
        extra = json_value(row["extra_json"], {})
        previous = json_value(extra.get("url_parse"), {})
        original_url = _text(extra.get("original_url")) or row["url"]
        result = resolve_url(settings, db, original_url, deadline=deadline)
        attempts = previous.get("attempts", 0)
        attempts = attempts + 1 if type(attempts) is int else 1
        status, canonical, title = result.status, result.url, result.title
        if status == "failed" and previous.get("status") == "partial":
            status, canonical, title = "partial", row["url"], _text(previous.get("title"))
        elif status == "failed" and result.reason in _RETRYABLE and attempts < _MAX_ATTEMPTS:
            status = "pending"
        if result.status != "failed":
            content = article_content(title, result.body)
        else:
            content = row["content"] if status == "partial" else clean_shortcut_share_text(row["content"])
        media = _read_images(result, row, settings, db, deadline, allow_vision=allow_vision)
        patch = {**result.extra, **media.extra, "original_url": original_url, "canonical_url": canonical or None,
                 "url_parse": {"status": status, "parser": result.parser, "parsed_at": now(), "reason": result.reason,
                               "title": title, "attempts": attempts,
                               "retryable": result.reason in _RETRYABLE and attempts < _MAX_ATTEMPTS}}
        if title:
            patch["title"] = title
        if "raw_shortcut_text" not in extra:
            patch["raw_shortcut_text"] = row["content"]
        if shared_app := infer_shared_app(canonical) or _text(extra.get("shared_app")) or infer_shared_app(original_url):
            patch["shared_app"] = shared_app
        db.upsert_item_enrichment(row["source"], row["channel_id"], row["message_id"], content=content,
                                  author=result.author[:250], url=canonical or None, ocr_text=media.ocr_text,
                                  extra_json=json.dumps(patch, ensure_ascii=False),
                                  media_json=json.dumps(media.media, ensure_ascii=False), merge_images=True)
        return patch["url_parse"]
