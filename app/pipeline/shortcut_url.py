from __future__ import annotations

import fcntl
import http.client
import json
import logging
import re
import time
from collections.abc import Callable
from dataclasses import replace
from urllib.parse import SplitResult, parse_qs, parse_qsl, urlencode, urlsplit

from .. import media_cache
from ..collectors.rss import article_content
from ..config import Settings
from ..db import Database, now
from ..schemas import CollectedItem
from ..security import MAX_IMAGE_BYTES
from . import shortcut_render
from .image_reader import merge_image_notes
from .ocr import OCR, OCRUnavailable
from .sanitize import (STAT_KEYS, clean_lines, clean_shortcut_promo, clean_shortcut_share_text, extract_bvid,
                       is_shortcut_url, json_value, video_url)
from .shortcut_html import MIN_ARTICLE_CHARS, ParsedLink, ShortcutHTML, enough_text, extract_article, html_result, image_urls, page_text
from .shortcut_http import FetchError, Page, get, remaining, target_url
from .shortcut_ingest import infer_shared_app

log = logging.getLogger(__name__)
_MAX_ATTEMPTS = 3
_RETRYABLE = {"timeout", "network_error", "dns_error", "upstream_error", "rate_limited", "detail_unavailable", "gpu_busy"}
_XHS_PATH = re.compile(r"/(?:discovery/item|explore|user/profile/[a-zA-Z0-9_-]+)/([a-fA-F0-9]{24})/?\Z")
_BILI_PATH = re.compile(r"/video/(BV[0-9A-Za-z]{10}|av[0-9]{1,18})/?\Z")
_TWEET_PATH = re.compile(r"/(?:[A-Za-z0-9_]+/status|i/web/status)/([0-9]{1,22})(?:/(?:photo|video)/\d+)?/?\Z")
_COOLAPK_PATH = re.compile(r"/feed/([0-9]+)/?\Z")
_TG_USERNAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_]{3,31}")
_XHS_HOSTS = ("xiaohongshu.com", "xhslink.cn", "xhslink.com")
_HEYBOX_HOSTS = ("xiaoheihe.cn", "heybox.cn")
_TG_HOSTS = ("t.me", "telegram.me")
_TRACKING = {"spm", "spm_id_from", "fbclid", "gclid", "msclkid"}
_TG_PROMO = re.compile(r"^(?:Download for Mac|Preview channel|View in Telegram)\s*$", re.I | re.M)
_BILI_BASE = "https://api.bilibili.com"
_BILI_HEADERS = {"User-Agent": media_cache.USER_AGENT, "Referer": "https://www.bilibili.com/"}
_LOCAL_EXTRA = ("title", "description", "site_name", "shared_app", "video_meta", "video_url", "bvid", "aid",
                "duration", "stat", "tname", "up_mid", "cover_url", "cover_ocr", "cover_vision", "image_notes")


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


def _xhs_id(url: SplitResult) -> str:
    if match := _xhs_note(url):
        return match[1]
    if _matches_host(url, _XHS_HOSTS):
        feed = parse_qs(url.query).get("feed_id", [""])[0]
        if re.fullmatch(r"[a-fA-F0-9]{24}", feed):
            return feed
    return ""


def _bili_video(url: SplitResult) -> re.Match | None:
    return _BILI_PATH.fullmatch(url.path) if _matches_host(url, ("bilibili.com",)) else None


def _tweet(url: SplitResult) -> re.Match | None:
    return _TWEET_PATH.fullmatch(url.path) if _matches_host(url, ("x.com", "twitter.com")) else None


def _telegram(url: SplitResult) -> tuple[str, str, bool] | None:
    if not _matches_host(url, _TG_HOSTS):
        return None
    path = url.path.strip("/").removeprefix("s/")
    if match := re.fullmatch(r"c/([0-9]{1,19})/([0-9]{1,10})", path):
        return match[1], match[2], True
    channel, _, post = path.partition("/")
    if _TG_USERNAME.fullmatch(channel) and channel not in {"c", "joinchat", "s"} and (
        not post or re.fullmatch(r"[0-9]{1,10}", post)
    ):
        return channel.lower(), post, False
    return None


def _browser_first(url: SplitResult) -> bool:
    return _matches_host(url, _HEYBOX_HOSTS) or bool(
        _matches_host(url, ("coolapk.com",)) and _COOLAPK_PATH.fullmatch(url.path))


def _platform_target(url: SplitResult) -> bool:
    return bool(_xhs_id(url) or _bili_video(url) or _tweet(url) or _telegram(url) or _browser_first(url))


def _normalized(url: SplitResult) -> str:
    params = [(name, value) for name, value in parse_qsl(url.query, keep_blank_values=True)
              if not name.lower().startswith("utm_") and name.lower() not in _TRACKING]
    netloc = url.netloc
    if url.port == (443 if url.scheme == "https" else 80):
        netloc = netloc.rsplit(":", 1)[0]
    return url._replace(netloc=netloc, path=url.path or "/", query=urlencode(sorted(params, key=lambda pair: pair[0]))).geturl()


def _identity(url: SplitResult) -> tuple[str, ...]:
    if feed := _xhs_id(url):
        return "xiaohongshu", feed.lower()
    if match := _bili_video(url):
        return "bilibili", match[1]
    if _matches_host(url, ("coolapk.com",)) and (match := _COOLAPK_PATH.fullmatch(url.path)):
        return "coolapk", match[1]
    if _matches_host(url, _HEYBOX_HOSTS):
        post = parse_qs(url.query).get("link_id", [""])[0]
        if post.isascii() and post.isdigit():
            return "xiaoheihe", post
    if (telegram := _telegram(url)) and telegram[1]:
        channel, post, private = telegram
        return "tg_group", str(private), channel, post
    if url.hostname == "mp.weixin.qq.com":
        query = dict(parse_qsl(url.query))
        if (account := query.get("__biz")) and (mid := query.get("mid")) and (idx := query.get("idx")):
            return "wechat_mp", account, idx, mid
        if sn := query.get("sn"):
            return "wechat_mp", sn
    if match := _tweet(url):
        return "x", match[1]
    return "url", _normalized(url)


def _local_link(db: Database, target: SplitResult) -> ParsedLink | None:
    key = _identity(target)
    source, marker = key[0], key[-1]
    sn = parse_qs(target.query).get("sn", [""])[0] if source == "wechat_mp" else ""
    needle = (target.path.rstrip("/") or target.hostname) if source == "url" else marker
    if source == "bilibili" and marker.startswith("av"):
        needle = marker[2:]
    query = """
        SELECT source,message_id,url,content,author,media_json,ocr_text,extra_json FROM raw_items
        WHERE status='active'
          AND (message_id=? OR instr(lower(url),?)>0 OR (?!='' AND instr(url,?)>0)
               OR (source=? AND instr(extra_json,?)>0)) AND length(content)>=?
    """
    args = (marker, needle.lower(), sn, sn, source, needle, MIN_ARTICLE_CHARS, source)
    other_sources = "source NOT IN ('manual',?)"
    scopes = (other_sources,) if source == "url" else ("source=?", other_sources)
    rows = (row for scope in scopes for row in db.rows(f"{query} AND {scope} ORDER BY rowid DESC", args))
    for row in rows:
        extra = json_value(row["extra_json"], {})
        urls = (row["url"], extra.get("canonical_url"), extra.get("original_url"), extra.get("video_url"))
        saved = ""
        for url in urls:
            if not isinstance(url, str) or not url:
                continue
            try:
                candidate = target_url(url)
            except FetchError:
                continue
            if _identity(candidate) == key or (sn and candidate.hostname == target.hostname
                                               and parse_qs(candidate.query).get("sn") == [sn]):
                saved = candidate.geturl()
                break
        if not saved and source == row["source"]:
            if (source == "xiaohongshu" and marker == row["message_id"].lower()) or (
                source == "bilibili" and marker in (extra.get("bvid"), f"av{extra.get('aid')}")
            ):
                saved = _normalized(target)
        if saved:
            metadata = {name: extra[name] for name in _LOCAL_EXTRA if name in extra}
            if source == "bilibili" and not metadata.get("video_meta") and extra.get("bvid"):
                metadata["video_meta"] = {name: metadata[name] for name in ("bvid", "duration", "stat", "tname", "up_mid")
                                          if name in metadata}
            result = ParsedLink(saved, "local-db", _text(extra.get("title")), row["content"], row["author"],
                                extra=metadata,
                                media=tuple(json_value(row["media_json"], [])), ocr_text=row["ocr_text"])
            if enough_text(result):
                return result
    return None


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


def _html(page: Page) -> str:
    _check_page(page)
    mime = page.content_type.partition(";")[0].strip().lower()
    if mime and mime not in {"text/html", "application/xhtml+xml", "text/plain"}:
        raise FetchError("unsupported_content")
    return page_text(page)


def _json(page: Page) -> dict:
    _check_page(page)
    try:
        return json_value(json.loads(page.body), {})
    except (ValueError, RecursionError):
        raise FetchError("invalid_response") from None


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
    images = image_urls(url, (_xhs_image_url(json_value(image, {})) for image in json_value(note.get("imageList"), [])))
    if not images:
        images = image_urls(url, (_xhs_image_url(json_value(note.get("cover"), {})),))
    body = clean_shortcut_promo("\n\n".join(filter(None, blocks)))
    if not body and not headline and not images:
        return _failed(url, parser, "detail_unavailable")
    return ParsedLink(url, parser, headline, body, name, images, {"xhs_feed_id": feed_id})


def _xhs_html(settings: Settings, page: Page, canonical: str, feed_id: str, deadline: float, reason: str) -> ParsedLink:
    html = _html(page)
    doc = ShortcutHTML(html)
    if _identity(target_url(page.url)) != ("xiaohongshu", feed_id.lower()):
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
    result = (html_result(page.url, "xiaohongshu-html", doc, body=body, title=doc.region("xhs_title"), reason=reason)
              if (body := doc.region("xhs_body")) else
              extract_article(page.url, html, "xiaohongshu-html", doc=doc, reason=reason))
    return replace(result, url=canonical, extra={**result.extra, "xhs_feed_id": feed_id})


def _resolve_xhs(settings: Settings, page: Page, target: SplitResult, feed_id: str,
                 deadline: float) -> ParsedLink:
    query = parse_qs(target.query)
    token = query.get("xsec_token", [""])[0]
    source = query.get("xsec_source", [""])[0]
    params = {key: value for key, value in (("xsec_token", token), ("xsec_source", source),
                                            ("feed_id", query.get("feed_id", [""])[0])) if value}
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


def _resolve_bilibili(settings: Settings, video_id: str, deadline: float) -> ParsedLink | None:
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
            video_meta = {key: fields[key] for key in ("duration", "stat", "tname", "up_mid")}
            fields.update(bvid=bvid, video_url=canonical, video_meta={"bvid": bvid, **video_meta})
            return ParsedLink(canonical, "bilibili-api", fields["title"], fields["desc"], fields["author"],
                              image_urls(canonical, (fields.get("cover_url"),)), fields)
    except FetchError:
        pass
    return None


def _resolve_tweet(settings: Settings, status_id: str, deadline: float) -> ParsedLink | None:
    canonical = f"https://x.com/i/status/{status_id}"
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
        payload = _json(get(settings, f"https://api.fxtwitter.com/2/status/{status_id}", min(deadline, time.monotonic() + 5),
                            allowed_hosts=("api.fxtwitter.com",)))
        post = json_value(payload.get("status") or payload.get("tweet"), {})
        if body := clean_shortcut_promo(_text(post.get("text"))):
            author = _text(json_value(post.get("author"), {}).get("name"))
            return ParsedLink(canonical, "x-fxtwitter", body=body, author=author)
    except FetchError:
        pass
    return None


def _resolve_telegram(settings: Settings, target: tuple[str, str, bool], deadline: float) -> ParsedLink | None:
    channel, post, private = target
    if private:
        return None
    url = f"https://t.me/{channel}" + (f"/{post}" if post else "")
    page = get(settings, url + "?embed=1&mode=tme" if post else url, min(deadline, time.monotonic() + 5),
               allowed_hosts=("t.me",))
    doc = ShortcutHTML(_html(page))
    if post:
        return html_result(url, "telegram-embed", doc, body=doc.region("tg_body"), title=doc.region("tg_author"),
                           author=doc.region("tg_author"), images=doc.images)
    description = doc.region("tg_description") or doc.meta.get("og:description", "")
    return html_result(url, "telegram-channel", doc, body=_TG_PROMO.sub("", description), title=doc.region("tg_title"))


def _static_link(page: Page, target: SplitResult) -> ParsedLink:
    html = _html(page)
    if target.hostname == "mp.weixin.qq.com":
        doc = ShortcutHTML(html)
        if body := doc.region("wechat_body"):
            return html_result(page.url, "wechat-mp", doc, body=body, title=doc.region("wechat_title"),
                               author=doc.region("wechat_author"))
        return extract_article(page.url, html, "wechat-mp", doc=doc)
    parser = "bilibili-html" if _matches_host(target, ("bilibili.com",)) else "x-html" if _tweet(target) else "html"
    return extract_article(page.url, html, parser)


def resolve_url(settings: Settings, db: Database, url: str, *, deadline: float,
                allow_vision: bool = True) -> ParsedLink:
    try:
        target = target_url(url)
    except FetchError as error:
        return _failed("", "html", error.reason)
    if local := _local_link(db, target):
        return local
    canonical = target.geturl()
    static_until = min(deadline, time.monotonic() + 18)
    result = _failed(canonical, "html", "no_readable_text")
    try:
        page = get(settings, canonical, static_until, stop_at=_platform_target)
        canonical = page.url
        final = target_url(canonical)
        if _identity(final) != _identity(target) and (local := _local_link(db, final)):
            return local
        if feed_id := _xhs_id(final):
            result = _resolve_xhs(settings, page, final, feed_id, static_until)
        elif not _browser_first(final):
            fast = None
            try:
                if match := _bili_video(final):
                    fast = _resolve_bilibili(settings, match[1], static_until)
                elif telegram := _telegram(final):
                    fast = _resolve_telegram(settings, telegram, static_until)
                elif match := _tweet(final):
                    fast = _resolve_tweet(settings, match[1], static_until)
            except FetchError:
                pass
            if fast and fast.status == "parsed":
                return fast
            try:
                html = page if page.status is not None else get(settings, canonical, static_until)
                result = _static_link(html, target_url(html.url))
            except FetchError:
                if not fast:
                    raise
                result = fast
            if fast and result.status == "failed":
                result = fast
    except FetchError as error:
        result = _failed(canonical, "html", error.reason)
        if error.reason in {"unsafe_url", "unsafe_address", "not_found", "unsupported_content"}:
            return result
    except (ValueError, OSError, RecursionError) as error:
        log.warning("Shortcut URL parsing failed (%s)", type(error).__name__)
        result = _failed(canonical, "html", "invalid_content")
    if not enough_text(result) and time.monotonic() < deadline:
        rendered = shortcut_render.render_url(settings, db, result.url or canonical, deadline=deadline, allow_vision=allow_vision)
        if rendered and rendered.reason == "gpu_busy" and result.status in {"partial", "parsed"}:
            return replace(result, status="partial", reason="gpu_busy")
        if rendered and (rendered.status == "parsed" and (result.status != "parsed" or len(rendered.body) > len(result.body))
                         or result.status == "failed"):
            return replace(rendered, title=rendered.title or result.title, author=rendered.author or result.author,
                           images=image_urls(rendered.url, (*rendered.images, *result.images)),
                           extra={**result.extra, **rendered.extra})
    return result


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
    item = CollectedItem.model_construct(source=row["source"], extra={}, media=list(result.media), ocr_text=result.ocr_text)
    if not result.images:
        return item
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
        result = resolve_url(settings, db, original_url, deadline=deadline, allow_vision=allow_vision)
        prev_attempts = previous.get("attempts", 0) if type(previous.get("attempts")) is int else 0
        attempts = prev_attempts if result.reason == "gpu_busy" else prev_attempts + 1
        status, canonical, title = result.status, result.url, result.title
        if status == "failed" and previous.get("status") == "partial":
            status, canonical, title = "partial", row["url"], _text(previous.get("title"))
        elif status == "failed" and result.reason in _RETRYABLE and attempts < _MAX_ATTEMPTS:
            status = "pending"
        if result.parser == "local-db":
            content = result.body
        elif result.status != "failed":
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
        shared_app = (_text(result.extra.get("shared_app")) or infer_shared_app(canonical)
                      or _text(extra.get("shared_app")) or infer_shared_app(original_url))
        if shared_app:
            patch["shared_app"] = shared_app
        db.upsert_item_enrichment(row["source"], row["channel_id"], row["message_id"], content=content,
                                  author=result.author[:250], url=canonical or None, ocr_text=media.ocr_text,
                                  extra_json=json.dumps(patch, ensure_ascii=False),
                                  media_json=json.dumps(media.media, ensure_ascii=False), merge_images=True)
        return patch["url_parse"]
