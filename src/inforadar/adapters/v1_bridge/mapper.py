"""Pure row-to-ArtifactEnvelope mapping for the V1 read-only SQLite bridge."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from inforadar.contracts.artifact import (
    ArtifactBody,
    ArtifactEnvelope,
    ArtifactScope,
    CommentItem,
    MediaAttachment,
    StorageTier,
)

_PUBLIC_SOURCES = frozenset({"bilibili", "coolapk", "xiaoheihe", "xiaohongshu", "wechat_mp"})
_PRIVATE_SOURCES = frozenset({"qq_group", "wechat_group", "email"})


def parse_iso_ms(raw: str | None) -> int | None:
    """Parse an ISO-8601 timestamp string into epoch milliseconds."""
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def ms_to_iso_utc(ms: int) -> str:
    """Format epoch milliseconds as a UTC ISO-8601 string."""
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat()


def map_v1_scope(source: str, extra: Mapping[str, Any]) -> ArtifactScope:
    """Map V1 source and extra metadata to V2 ArtifactScope (fail-closed to private)."""
    if source == "manual":
        return ArtifactScope.LOCAL
    if source in _PRIVATE_SOURCES:
        return ArtifactScope.PRIVATE
    if source == "tg_group":
        kind = str(extra.get("tg_kind") or "").strip().lower()
        return ArtifactScope.PUBLIC if kind == "channel" else ArtifactScope.PRIVATE
    if source in _PUBLIC_SOURCES:
        return ArtifactScope.PUBLIC
    return ArtifactScope.PRIVATE


def _safe_json_obj(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            loaded = json.loads(raw)
            if isinstance(loaded, dict):
                return loaded
        except json.JSONDecodeError:
            return {}
    return {}


def _safe_json_list(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return list(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            loaded = json.loads(raw)
            if isinstance(loaded, list):
                return loaded
        except json.JSONDecodeError:
            return []
    return []


def compact_subtitle_text(text: str, max_chars: int) -> str:
    """Compact an overly long subtitle string via head+mid+tail sampling."""
    if max_chars <= 0 or len(text) <= max_chars:
        return text
    sep = "\n...\n"
    if max_chars < 30:
        return text[:max_chars]
    budget = max_chars - 2 * len(sep)
    head_len = int(budget * 0.45)
    mid_len = int(budget * 0.25)
    tail_len = budget - head_len - mid_len
    mid_start = (len(text) - mid_len) // 2
    mid_start = max(head_len, min(mid_start, len(text) - tail_len - mid_len))
    return f"{text[:head_len]}{sep}{text[mid_start:mid_start + mid_len]}{sep}{text[-tail_len:]}"


def _extract_subtitles(extra: Mapping[str, Any], max_subtitle_chars: int = 0) -> tuple[str, ...]:
    out: list[str] = []
    for key in ("subtitle_text", "subtitles"):
        val = extra.get(key)
        if isinstance(val, str) and val.strip():
            out.append(val.strip())
        elif isinstance(val, list):
            for entry in val:
                if isinstance(entry, str) and entry.strip():
                    out.append(entry.strip())
                elif isinstance(entry, Mapping):
                    txt = str(entry.get("text") or entry.get("content") or "").strip()
                    if txt:
                        out.append(txt)
    if max_subtitle_chars > 0 and out:
        combined = "\n".join(out)
        if len(combined) > max_subtitle_chars:
            return (compact_subtitle_text(combined, max_subtitle_chars),)
    return tuple(out)


def _extract_hot_comments(extra: Mapping[str, Any]) -> tuple[CommentItem, ...]:
    raw_list = extra.get("hot_comments")
    if not isinstance(raw_list, list):
        return ()
    items: list[CommentItem] = []
    for idx, entry in enumerate(raw_list):
        if isinstance(entry, str) and entry.strip():
            items.append(CommentItem(comment_id=f"hc-{idx}", text=entry.strip()))
        elif isinstance(entry, Mapping):
            text = str(entry.get("text") or entry.get("content") or "").strip()
            if not text:
                continue
            likes_raw = entry.get("likes") if entry.get("likes") is not None else entry.get("up")
            try:
                likes = max(0, int(likes_raw or 0))
            except (TypeError, ValueError):
                likes = 0
            posted = entry.get("posted_ms")
            if posted is None and isinstance(entry.get("timestamp"), str):
                posted = parse_iso_ms(entry.get("timestamp"))
            parent = entry.get("parent_comment_id")
            items.append(
                CommentItem(
                    comment_id=str(entry.get("comment_id") or entry.get("id") or f"hc-{idx}"),
                    author=str(entry.get("author") or ""),
                    speaker_role=str(entry.get("speaker_role") or "hot_comment"),
                    text=text,
                    posted_ms=int(posted) if isinstance(posted, int) else None,
                    likes=likes,
                    parent_comment_id=str(parent) if parent is not None else None,
                )
            )
    return tuple(items)


def _extract_danmaku(extra: Mapping[str, Any]) -> tuple[str, ...]:
    raw_list = extra.get("danmaku")
    if not isinstance(raw_list, list):
        return ()
    out: list[str] = []
    for entry in raw_list:
        if isinstance(entry, str) and entry.strip():
            out.append(entry.strip())
        elif isinstance(entry, Mapping):
            txt = str(entry.get("text") or "").strip()
            if txt:
                out.append(txt)
    return tuple(out)


def _extract_media(media_raw: list[Any]) -> tuple[MediaAttachment, ...]:
    out: list[MediaAttachment] = []
    for entry in media_raw:
        if not isinstance(entry, Mapping):
            continue
        seed = str(entry.get("sha256") or entry.get("media_id") or entry.get("url") or "")
        if not seed:
            continue
        sha = str(entry.get("sha256") or hashlib.sha256(seed.encode("utf-8")).hexdigest())
        mime = str(entry.get("mime_type") or "image/jpeg")
        obj_ref = entry.get("object_ref") or entry.get("local_path") or entry.get("media_id")
        out.append(
            MediaAttachment(
                sha256=sha,
                mime_type=mime,
                phash=str(entry["phash"]) if entry.get("phash") else None,
                ocr_text=str(entry["ocr_text"]) if entry.get("ocr_text") else None,
                width=int(entry["width"]) if isinstance(entry.get("width"), int) else None,
                height=int(entry["height"]) if isinstance(entry.get("height"), int) else None,
                object_ref=str(obj_ref) if obj_ref is not None else None,
            )
        )
    return tuple(out)


def _extract_ocr_texts(ocr_text: str, extra: Mapping[str, Any]) -> tuple[str, ...]:
    out: list[str] = []
    if ocr_text.strip():
        out.append(ocr_text.strip())
    for key in ("cover_ocr", "cover_vision"):
        val = extra.get(key)
        if isinstance(val, str) and val.strip():
            out.append(val.strip())
    notes = extra.get("image_notes")
    if isinstance(notes, list):
        for note in notes:
            if isinstance(note, str) and note.strip():
                out.append(note.strip())
            elif isinstance(note, Mapping):
                txt = str(note.get("text") or note.get("ocr") or "").strip()
                if txt:
                    out.append(txt)
    elif isinstance(notes, str) and notes.strip():
        out.append(notes.strip())
    return tuple(out)


def _extract_tags(extra: Mapping[str, Any]) -> tuple[str, ...]:
    tags: list[str] = []
    for key in ("tags", "topics"):
        val = extra.get(key)
        if isinstance(val, list):
            for entry in val:
                if isinstance(entry, str) and entry.strip():
                    tags.append(entry.strip())
                elif isinstance(entry, Mapping) and entry.get("name"):
                    tags.append(str(entry["name"]).strip())
    return tuple(dict.fromkeys(tags))


def compute_canonical_digest(body: ArtifactBody) -> str:
    """Compute a stable SHA-256 content digest used for UID and revision detection."""
    payload = {
        "title": body.title or "",
        "text": body.text,
        "author": body.author or "",
        "url": body.url or "",
        "canonical_url": body.canonical_url or "",
        "quote_text": body.quote_text or "",
        "subtitles": list(body.subtitles),
        "hot_comments": [
            {"id": c.comment_id, "author": c.author, "text": c.text, "likes": c.likes}
            for c in body.hot_comments
        ],
        "danmaku": list(body.danmaku),
        "ocr_texts": list(body.ocr_texts),
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def compute_artifact_uid(source: str, channel: str, native_id: str, canonical_digest: str) -> str:
    """Derive globally unique revision-specific UID from origin tuple and content digest."""
    key = f"{source}\0{channel}\0{native_id}\0{canonical_digest}".encode("utf-8")
    return hashlib.sha256(key).hexdigest()[:32]


def map_v1_row_to_envelope(
    row: Mapping[str, Any],
    *,
    known_ms: int,
    rev: int = 1,
    max_subtitle_chars: int = 0,
) -> ArtifactEnvelope:
    """Convert a V1 raw_items row mapping into an immutable V2 ArtifactEnvelope."""
    source = str(row["source"])
    channel = str(row.get("channel_id") or row.get("channel_name") or "")
    native_id = str(row.get("message_id") or row.get("memory_id") or "")
    extra = _safe_json_obj(row.get("extra_json"))
    media_raw = _safe_json_list(row.get("media_json"))

    title_raw = extra.get("title") or extra.get("email_subject")
    title = str(title_raw).strip() if isinstance(title_raw, str) and title_raw.strip() else None
    url = str(row["url"]) if row.get("url") else None
    canon = extra.get("canonical_url") or url
    reply_to = extra.get("reply_to_native_id") or extra.get("reply_to_message_id")
    quote_raw = extra.get("quote_text") or extra.get("user_note")

    body = ArtifactBody(
        title=title,
        text=str(row.get("content") or ""),
        author=str(row["author"]) if row.get("author") else None,
        url=url,
        canonical_url=str(canon) if canon else None,
        reply_to_native_id=str(reply_to) if reply_to is not None else None,
        quote_text=str(quote_raw) if isinstance(quote_raw, str) and quote_raw else None,
        subtitles=_extract_subtitles(extra, max_subtitle_chars=max_subtitle_chars),
        hot_comments=_extract_hot_comments(extra),
        danmaku=_extract_danmaku(extra),
        media=_extract_media(media_raw),
        ocr_texts=_extract_ocr_texts(str(row.get("ocr_text") or ""), extra),
        tags=_extract_tags(extra),
        channel_kind=str(extra["tg_kind"]) if extra.get("tg_kind") else None,
    )
    digest = compute_canonical_digest(body)
    uid = compute_artifact_uid(source, channel, native_id, digest)
    received_ms = parse_iso_ms(row.get("received_at"))
    if received_ms is None:
        received_ms = known_ms
    posted_ms = parse_iso_ms(row.get("timestamp"))

    return ArtifactEnvelope(
        uid=uid,
        source=source,
        channel=channel,
        native_id=native_id,
        rev=rev,
        posted_ms=posted_ms,
        received_ms=received_ms,
        known_ms=known_ms,
        scope=map_v1_scope(source, extra),
        storage=StorageTier.HOT,
        fmt=1,
        body=body,
        archive_ref=None,
    )
