from __future__ import annotations

import hashlib
import io
import json
import logging

from PIL import Image
from pydantic import TypeAdapter

from .. import media_cache
from ..config import Settings
from ..db import Database, blocked_channel_matcher, stable_id
from ..schemas import CollectedItem, IngestItem
from ..security import MAX_INLINE_CHARS, MediaRejected, image_bytes
from .image_reader import merge_image_notes
from .ocr import OCR, OCRUnavailable
from .sanitize import merge_image_entries

log = logging.getLogger(__name__)
MAX_BATCH = 200
MAX_BODY = 22_000_000
ITEMS = TypeAdapter(list[IngestItem])


def parse_items(data: bytes) -> list[IngestItem]:
    if len(data) > MAX_BODY:
        raise MediaRejected("Ingest request exceeds size limit")
    value = json.loads(data)
    if not isinstance(value, list):
        value = [value]
    if not value or len(value) > MAX_BATCH:
        raise MediaRejected("Invalid ingest batch size")
    return ITEMS.validate_python(value)


def _inline_size(ref: str) -> int:
    return len(ref.partition(",")[2]) if ref.startswith("data:") else 0


def _static_image(data: bytes, *, minimum_dimension: int = 150) -> tuple[str, int, int] | None:
    try:
        with Image.open(io.BytesIO(data)) as picture:
            ext = (picture.format or "").lower()
            width, height = picture.size
            if ext not in {"png", "jpeg", "webp"} or width * height > 48_000_000:
                raise MediaRejected("Image format or dimensions rejected")
            animated = getattr(picture, "is_animated", False) or getattr(picture, "n_frames", 1) > 1
            picture.verify()
    except MediaRejected:
        raise
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError) as error:
        raise MediaRejected("Image decoder rejected the input") from error
    return None if animated or min(width, height) < minimum_dimension else (ext, width, height)


def ingest_image(data: bytes, source: str, settings: Settings, db: Database, ocr: OCR, *,
                 allow_vision: bool, sticker: bool = False, supplied: str = "", allow_unread: bool = False) -> dict | None:
    minimum_dimension = 1 if source == "tg_group" else 40 if source == "email" else 150
    if sticker or (details := _static_image(data, minimum_dimension=minimum_dimension)) is None:
        return None
    ext, width, height = details
    try:
        options = {"minimum_dimension": 40} if source == "email" and min(width, height) < 150 else {}
        text, vision, _ = ocr.analyze_image(data, supplied=supplied, allow_vision=allow_vision, **options)
    except OCRUnavailable:
        if source not in {"tg_group", "email"} and not allow_unread:
            raise
        # Keep attachments available for reading and for a later OCR retry.
        text = vision = ""
    url = media_cache.INGEST_URL_PREFIX + hashlib.sha256(data).hexdigest()
    media_id = db.register_media(url, source, role="inline")
    path = media_cache.store_ingested_image(settings, media_id, ext, data)
    db.update_media_cache(media_id, str(path), media_cache.MIME_TYPES[ext], width, height,
                          ocr_text=text or None, vision_text=vision or None)
    return {"media_id": media_id, "role": "inline", "width": width, "height": height,
            "ocr_text": text, "vision_text": vision}


def ingest(items: list[IngestItem], settings: Settings, db: Database, ocr: OCR | None = None, *,
           allow_vision: bool = True, strict_media: bool = True, allow_unread: bool = False,
           preserve_extra_on_duplicate: bool = False) -> list[str]:
    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    eligible = [
        item for item in items
        if not blocked({"source": item.source, "channel_id": item.channel_id, "channel_name": item.channel_name})
    ]
    if not eligible:
        return []
    if strict_media and sum(_inline_size(image.ref) for item in eligible for image in item.images) > MAX_INLINE_CHARS:
        raise MediaRejected("Combined inline images exceed 20 MB")
    media = settings.data / "dropzone" / "media"
    allowed_hosts = settings.csv("IMAGE_URL_HOSTS")
    ocr = ocr or OCR(settings, db)
    inline_size = 0
    prepared = []
    enrichments = []
    for item in eligible:
        refs = []
        # Collected email attachments have a per-image limit rather than a shared request limit.
        email_media = item.source == "email" and not strict_media
        for index, image in enumerate(item.images, start=1):
            size = _inline_size(image.ref)
            try:
                if not email_media and inline_size + size > MAX_INLINE_CHARS:
                    raise MediaRejected("Combined inline images exceed 20 MB")
                data = image_bytes(image.ref, media, allowed_hosts)
                if ref := ingest_image(data, item.source, settings, db, ocr, allow_vision=allow_vision,
                                       sticker=image.is_sticker, supplied=image.ocr_text, allow_unread=allow_unread):
                    refs.append(ref)
                if not email_media:
                    inline_size += size
            except MediaRejected as error:
                if strict_media:
                    raise
                log.warning("Skipping rejected ingest image %d from %s: %s", index, item.source, error)
        chat_extra = (
            {k: v for k, v in item.chat_meta.model_dump(exclude_none=True).items() if v}
            if getattr(item, "chat_meta", None) is not None else {}
        )
        if refs or chat_extra:
            readings = [{key: ref[key] for key in ("media_id", "ocr_text", "vision_text")} for ref in refs
                        if ref["ocr_text"] or ref["vision_text"]]
            if isinstance(item, CollectedItem):
                merged_extra = {**chat_extra, **item.extra}
                enriched = item.model_copy(update={
                    "media": merge_image_entries(item.media, refs) if refs else item.media,
                    "extra": merged_extra,
                })
            else:
                enriched = CollectedItem(**item.model_dump(), media=merge_image_entries([], refs) if refs else [],
                                         extra=chat_extra)
            if readings:
                merge_image_notes(enriched, readings)
            item = enriched
            if refs:
                enrichments.append(enriched)
        prepared.append((item, ""))

    ids = db.ingest(prepared)
    if len(ids) < len(eligible):
        for item in enrichments:
            extra = {"image_notes": item.extra["image_notes"]} if "image_notes" in item.extra else {}
            db.upsert_item_enrichment(item.source, item.channel_id, item.message_id,
                                      ocr_text=item.ocr_text, media_json=json.dumps(item.media, ensure_ascii=False),
                                      extra_json=json.dumps(extra if preserve_extra_on_duplicate else item.extra,
                                                            ensure_ascii=False), merge_images=True)
    return ids


def previous_items(db: Database, source: str, channel_id: str, message_ids: list[str]) -> dict[str, dict]:
    if not message_ids:
        return {}
    marks = ",".join("?" for _ in message_ids)
    return {row["message_id"]: row for row in db.rows(f"""
        SELECT message_id,content,author,ocr_text,media_json,extra_json FROM raw_items
        WHERE source=? AND channel_id=? AND message_id IN ({marks})
        """, (source, channel_id, *message_ids))}


def ingest_collected(items: list[CollectedItem], settings: Settings, db: Database, previous: dict[str, dict], *,
                     allow_vision: bool = True) -> list[str]:
    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    eligible = [
        item for item in items
        if not blocked({"source": item.source, "channel_id": item.channel_id, "channel_name": item.channel_name})
    ]
    if not eligible:
        return []
    ids = ingest(eligible, settings, db, allow_vision=allow_vision)
    accepted = set(ids)
    for item in eligible:
        if stable_id("item", item.source, item.channel_id, item.message_id) in accepted:
            continue
        extra_json = json.dumps(item.extra, ensure_ascii=False) if item.extra else None
        media_json = json.dumps(item.media, ensure_ascii=False) if item.media else None
        fields = dict(content=item.content, author=item.author, ocr_text=item.ocr_text,
                      media_json=media_json, extra_json=extra_json)
        old = previous.get(item.message_id, {})
        changed = {key: value for key, value in fields.items() if value and value != old.get(key)}
        if changed:
            db.upsert_item_enrichment(item.source, item.channel_id, item.message_id, **changed)
    return ids
