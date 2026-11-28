from __future__ import annotations

import re
from itertools import islice

from .. import media_cache
from ..config import Settings
from ..db import Database
from ..schemas import CollectedItem
from .ocr import OCR, OCRUnavailable
from .sanitize import CHAT_GROUP_SOURCES, clean_lines, json_value, merge_image_entries, merge_ocr_text, strip_source_prefix

HASHTAG = re.compile(r"#[^#\r\n]+#")
URL = re.compile(r"(?:https?://|www\.)[^\s<>\"'，。！？；：、（）【】「」]+", re.IGNORECASE)


def body_text_length(content: str, title: str = "") -> int:
    body = clean_lines(strip_source_prefix(content))
    heading = clean_lines(strip_source_prefix(title))
    if heading and (body == heading or body.startswith(heading + "\n")):
        body = body[len(heading):]
    body = HASHTAG.sub("", URL.sub("", body))
    return sum(not char.isspace() for char in body)


def _nonnegative_int(settings: Settings, name: str, default: int) -> int:
    try:
        return max(0, settings.integer(name, default))
    except ValueError:
        return default


def image_run_budget(settings: Settings) -> list[int]:
    return [_nonnegative_int(settings, "IMAGE_READ_MAX_PER_RUN", 16)]


def image_budget_for_item(settings: Settings, item: CollectedItem, title: str = "") -> int:
    if not item.media or (item.source == "bilibili" and item.extra.get("bvid")):
        return 0
    if item.source == "tg_group":
        # Telegram already caps attachments at collection time, including on long chat slices.
        return min(4, len(item.media))
    max_per_item = _nonnegative_int(settings, "IMAGE_READ_MAX_PER_ITEM", 2)
    if item.source == "xiaohongshu":
        return min(max_per_item, len(item.media))
    if item.source in CHAT_GROUP_SOURCES:
        return max_per_item
    body_length = body_text_length(item.content, title)
    short_threshold = _nonnegative_int(settings, "IMAGE_READ_SHORT_TEXT_THRESHOLD", 120)
    if body_length < short_threshold:
        return max_per_item
    return min(1, max_per_item) if body_length < 280 else 0


def inline_image_refs(media: list[dict]) -> dict[str, dict]:
    return {media_id: ref for ref in media
            if isinstance(ref, dict) and isinstance(media_id := ref.get("media_id"), str) and media_id
            and (ref.get("role") or "inline") == "inline"}


def merge_image_notes(item: CollectedItem, readings: list[dict]) -> None:
    notes = merge_image_entries(json_value(item.extra.get("image_notes"), []), readings)
    if notes:
        item.extra["image_notes"] = notes
        item.ocr_text = merge_ocr_text(item.ocr_text, *(note.get(key) for note in notes
                                                       for key in ("ocr_text", "vision_text")))


def read_item_images(settings: Settings, db: Database, item: CollectedItem, *,
                     remaining_run_budget: list[int], title: str = "", ocr: OCR | None = None,
                     attempted_media: set[str] | None = None, allow_vision: bool = True) -> None:
    item_budget = image_budget_for_item(settings, item, title)
    if not item_budget:
        return
    if attempted_media is None:
        attempted_media = set()
    ocr = ocr if ocr is not None else OCR(settings, db)
    notes = []
    for media_id, ref in islice(inline_image_refs(item.media).items(), item_budget):
        asset = db.get_media(media_id)
        if not asset:
            continue
        text, vision = clean_lines(asset["ocr_text"]), clean_lines(asset["vision_text"])
        if (not vision and (not text or (allow_vision and ocr.vision_available))
                and remaining_run_budget[0] > 0 and media_id not in attempted_media):
            attempted_media.add(media_id)
            try:
                if cached := media_cache.ensure_cached(settings, db, media_id):
                    path, mime_type = cached
                    if data := path.read_bytes():
                        local = ocr.analyze_image(data, allow_vision=False) if text else None
                        if local is None or (not local[1] and ocr.needs_vision_fallback(local[0], local[2])):
                            remaining_run_budget[0] -= 1
                            local = ocr.analyze_image(data, allow_vision=allow_vision)
                        recognized, description, _ = local
                        recognized, description = clean_lines(recognized) or text, clean_lines(description)
                        if (recognized, description) != (text, vision):
                            asset = db.get_media(media_id) or asset
                            db.update_media_cache(media_id, str(path), mime_type, asset["width"], asset["height"],
                                                  ocr_text=recognized or None, vision_text=description or None)
                        text, vision = recognized, description
            except (OCRUnavailable, OSError, ValueError):
                pass
        if text or vision:
            notes.append({"media_id": media_id, "caption": ref.get("caption") or asset["caption"],
                          "ocr_text": text, "vision_text": vision})

    merge_image_notes(item, notes)
