from __future__ import annotations

import base64
import binascii
import hashlib
import io
import json
import logging
import plistlib
import re
import subprocess
import tempfile
from collections.abc import AsyncIterator, Iterable
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from PIL import Image, ImageOps
from starlette.datastructures import Headers, UploadFile
from starlette.formparsers import MultiPartParser

from ..config import Settings
from ..db import Database
from ..schemas import CollectedItem, ImageRef
from ..security import MAX_IMAGE_BYTES, MediaRejected
from .ingest import MAX_BODY, ingest
from .ocr import OCR
from .sanitize import SHORTCUT_URL, clean_shortcut_share_text, strip_url_trailing

log = logging.getLogger(__name__)

_BASE64_WS = str.maketrans("", "", " \t\r\n")
_DEFAULT_IMAGE_TITLE = re.compile(
    r"^(?:img[_-]?\d+|image(?:[_-]?\d+)?|photo(?:[_-]?\d+)?|"
    r"screenshot[\s_-]*[\d.-]*|截屏[\s_-]*[\d.-]*|图片[\s_-]*\d*)$",
    re.IGNORECASE,
)
_APP_DOMAIN_MAP: tuple[tuple[tuple[str, ...], str], ...] = (
    (("xiaohongshu.com", "xhslink.com", "xhslink.cn"), "小红书"),
    (("bilibili.com", "b23.tv"), "B站"),
    (("mp.weixin.qq.com", "weixin.qq.com"), "微信"),
    (("x.com", "twitter.com", "t.co"), "X"),
    (("zhihu.com", "zhuanlan.zhihu.com"), "知乎"),
    (("coolapk.com",), "酷安"),
    (("xiaoheihe.cn", "heybox.cn"), "小黑盒"),
    (("douban.com",), "豆瓣"),
    (("github.com",), "GitHub"),
    (("youtube.com", "youtu.be"), "YouTube"),
    (("t.me", "telegram.me"), "Telegram"),
    (("weibo.com", "weibo.cn"), "微博"),
    (("douyin.com", "iesdouyin.com"), "抖音"),
    (("kuaishou.com", "gifshow.com"), "快手"),
    (("v2ex.com",), "V2EX"),
    (("arxiv.org",), "arXiv"),
    (("reddit.com", "redd.it"), "Reddit"),
)
_DATA_URI_SPLIT_RE = re.compile(r"(?=data:image/)", re.IGNORECASE)
_PIL_TO_MIME_EXT = {"PNG": "png", "JPEG": "jpeg", "WEBP": "webp"}
MAX_SHORTCUT_DIM = 3072
MAX_DIRECT_DIM = 4096


def _extract_urls(text: str) -> list[str]:
    urls: list[str] = []
    seen: set[str] = set()
    for match in SHORTCUT_URL.findall(text or ""):
        cleaned = strip_url_trailing(match)
        if not cleaned.lower().startswith(("http://", "https://")):
            continue
        try:
            host = urlsplit(cleaned).hostname
        except ValueError:
            continue
        if not host:
            continue
        if cleaned not in seen:
            seen.add(cleaned)
            urls.append(cleaned)
    return urls


def infer_shared_app(url: str | None) -> str:
    if not url:
        return ""
    try:
        host = (urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""
    if not host:
        return ""
    for domains, label in _APP_DOMAIN_MAP:
        if any(host == domain or host.endswith("." + domain) for domain in domains):
            return label
    return ""


def _parse_bool(value: object, default: bool = True) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in {"true", "1", "yes", "on"}:
            return True
        if norm in {"false", "0", "no", "off"}:
            return False
    return default


def _parse_timestamp(value: object) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError:
            return datetime.now(timezone.utc)
    else:
        return datetime.now(timezone.utc)
    return dt if dt.utcoffset() is not None else dt.replace(tzinfo=timezone.utc)


def _clean_title(title: str, *, has_body_or_images: bool) -> str:
    cleaned = title.strip()
    if not cleaned:
        return ""
    stem = Path(cleaned).stem if "." in cleaned else cleaned
    if has_body_or_images and (_DEFAULT_IMAGE_TITLE.match(cleaned) or _DEFAULT_IMAGE_TITLE.match(stem)):
        return ""
    return cleaned


def _decode_base64_blob(raw: str) -> bytes:
    text = raw.strip()
    if text.lower().startswith("data:"):
        _, sep, payload = text.partition(",")
        if not sep:
            raise MediaRejected("Invalid inline image data URI")
        text = payload
    compact = text.translate(_BASE64_WS)
    if not compact:
        raise MediaRejected("Empty inline image payload")
    try:
        return base64.b64decode(compact, validate=True)
    except (ValueError, binascii.Error) as error:
        raise MediaRejected("Invalid base64 image payload") from error


def _convert_heic_via_sips(data: bytes) -> bytes:
    with tempfile.TemporaryDirectory(prefix="inforadar_shortcut_") as tmp:
        root = Path(tmp)
        src = root / "input.img"
        dst = root / "output.jpg"
        src.write_bytes(data)
        try:
            subprocess.run(
                ["/usr/bin/sips", "-s", "format", "jpeg", "-s", "formatOptions", "85", str(src), "--out", str(dst)],
                check=True,
                capture_output=True,
                timeout=10,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise MediaRejected("Unsupported or unreadable image format") from error
        if not dst.is_file() or not dst.stat().st_size:
            raise MediaRejected("Image conversion produced empty output")
        return dst.read_bytes()


def _normalize_image_bytes(data: bytes) -> tuple[str, bytes]:
    if not data:
        raise MediaRejected("Empty image payload")

    def _from_pil(raw: bytes) -> tuple[str, bytes]:
        with Image.open(io.BytesIO(raw)) as img:
            fmt = (img.format or "").upper()
            width, height = img.size
            if min(width, height) < 32:
                raise MediaRejected("Image dimensions too small")
            if width * height > 96_000_000:
                raise MediaRejected("Image dimensions exceed limit")
            animated = getattr(img, "is_animated", False) or getattr(img, "n_frames", 1) > 1
            if (
                fmt in _PIL_TO_MIME_EXT
                and not animated
                and min(width, height) >= 150
                and len(raw) <= MAX_IMAGE_BYTES
                and max(width, height) <= MAX_DIRECT_DIM
                and width * height <= 48_000_000
            ):
                img.verify()
                return _PIL_TO_MIME_EXT[fmt], raw

            oriented = ImageOps.exif_transpose(img)
            if oriented.mode in ("RGBA", "LA") or (oriented.mode == "P" and "transparency" in oriented.info):
                rgba = oriented.convert("RGBA")
                canvas = Image.new("RGB", rgba.size, (255, 255, 255))
                canvas.paste(rgba, mask=rgba.split()[-1])
                rgb = canvas
            else:
                rgb = oriented.convert("RGB")
            if max(rgb.size) > MAX_SHORTCUT_DIM:
                rgb.thumbnail((MAX_SHORTCUT_DIM, MAX_SHORTCUT_DIM), Image.Resampling.LANCZOS)
            if min(rgb.size) < 150:
                padded = Image.new("RGB", (max(rgb.width, 150), max(rgb.height, 150)), (255, 255, 255))
                padded.paste(rgb, ((padded.width - rgb.width) // 2, (padded.height - rgb.height) // 2))
                rgb = padded
            out = io.BytesIO()
            rgb.save(out, format="JPEG", quality=85, optimize=True)
            encoded = out.getvalue()
            if len(encoded) > MAX_IMAGE_BYTES:
                raise MediaRejected("Converted image exceeds 15 MB")
            return "jpeg", encoded

    try:
        return _from_pil(data)
    except MediaRejected:
        raise
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        converted = _convert_heic_via_sips(data)
        return _from_pil(converted)


def _split_base64_items(value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        items: list[str] = []
        for entry in value:
            if isinstance(entry, dict):
                ref = entry.get("ref")
                if isinstance(ref, str) and ref.strip():
                    items.append(ref.strip())
            elif isinstance(entry, str) and entry.strip():
                items.extend(_split_base64_items(entry))
        return items
    if not isinstance(value, str):
        return []
    text = value.strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return _split_base64_items(parsed)
        except json.JSONDecodeError:
            pass
    if "<<<IMG>>>" in text:
        return [part.strip() for part in text.split("<<<IMG>>>") if part.strip()]
    if text.lower().count("data:image/") > 1:
        return [part.strip() for part in _DATA_URI_SPLIT_RE.split(text) if part.strip()]
    return [text]


def _append_unique(target: list[str], values: Iterable[str]) -> None:
    seen = set(target)
    for value in values:
        cleaned = value.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            target.append(cleaned)


async def _parse_multipart(headers: Headers, body: bytes) -> tuple[dict[str, list[str]], list[tuple[str, str, bytes]]]:
    async def _stream() -> AsyncIterator[bytes]:
        yield body

    parser = MultiPartParser(headers, _stream(), max_files=24, max_fields=64, max_part_size=MAX_BODY)
    form = await parser.parse()
    fields: dict[str, list[str]] = {}
    files: list[tuple[str, str, bytes]] = []
    try:
        for key, value in form.multi_items():
            norm_key = key.strip().lower()
            if isinstance(value, UploadFile):
                data = await value.read()
                files.append((value.filename or "", value.content_type or "", data))
            else:
                fields.setdefault(norm_key, []).append(str(value))
    finally:
        await form.close()
    return fields, files


def _extract_from_text_attachment(filename: str, content_type: str, data: bytes) -> tuple[str | None, list[str]] | None:
    suffix = Path(filename).suffix.lower()
    ctype = content_type.lower()
    if suffix == ".webloc":
        try:
            parsed = plistlib.loads(data)
            if isinstance(parsed, dict) and isinstance(raw_url := parsed.get("URL"), str) and raw_url.strip():
                return None, _extract_urls(raw_url)
        except (ValueError, plistlib.InvalidFileException):
            return "", []
        return "", []
    if suffix == ".url":
        text = data.decode("utf-8-sig", errors="replace")
        urls: list[str] = []
        for line in text.splitlines():
            key, sep, val = line.partition("=")
            if sep and key.strip().lower() == "url":
                urls.extend(_extract_urls(val))
        return None, urls
    if suffix == ".txt" or (ctype.startswith("text/plain") and suffix not in {".png", ".jpg", ".jpeg", ".webp", ".heic", ".heif"}):
        text = data.decode("utf-8-sig", errors="replace").strip()
        return text, _extract_urls(text)
    return None


async def parse_shortcut_payload(headers: Headers, body: bytes) -> dict:
    if len(body) > MAX_BODY:
        raise MediaRejected("Ingest request exceeds size limit")

    content_type = (headers.get("content-type") or "").split(";", 1)[0].strip().lower()
    fields: dict[str, list[str]] = {}
    json_payload: dict | None = None
    files: list[tuple[str, str, bytes]] = []

    if content_type == "multipart/form-data":
        fields, files = await _parse_multipart(headers, body)
    elif content_type == "application/x-www-form-urlencoded":
        parsed = parse_qs(body.decode("utf-8-sig"), keep_blank_values=False)
        fields = {key.strip().lower(): vals for key, vals in parsed.items()}
    elif content_type == "application/json" or (not content_type and body.lstrip().startswith((b"{", b"["))):
        parsed_json = json.loads(body.decode("utf-8-sig"))
        if isinstance(parsed_json, list):
            if len(parsed_json) != 1 or not isinstance(parsed_json[0], dict):
                raise ValueError("JSON array must contain a single shortcut object")
            json_payload = parsed_json[0]
        elif isinstance(parsed_json, dict):
            json_payload = parsed_json
        else:
            raise ValueError("Invalid JSON shortcut payload")
    else:
        text_body = body.decode("utf-8-sig", errors="replace")
        if text_body.strip():
            fields["text"] = [text_body]

    def get_values(*names: str) -> list[str]:
        vals: list[str] = []
        if json_payload is not None:
            lowered = {str(k).strip().lower(): v for k, v in json_payload.items()}
            for name in names:
                if name in lowered and lowered[name] is not None:
                    raw_val = lowered[name]
                    if isinstance(raw_val, list):
                        vals.extend(str(entry) for entry in raw_val if entry is not None)
                    else:
                        vals.append(str(raw_val))
        for name in names:
            vals.extend(fields.get(name, ()))
        return vals

    texts: list[str] = []
    titles: list[str] = []
    urls: list[str] = []
    notes: list[str] = []
    raw_image_blobs: list[bytes] = []
    attachment_names: list[str] = []

    raw_texts = get_values("text", "content", "body")
    raw_notes = get_values("note", "user_note")
    _append_unique(texts, raw_texts)
    _append_unique(titles, get_values("title", "name"))
    _append_unique(notes, raw_notes)
    for raw_url_field in get_values("url", "urls"):
        _append_unique(urls, _extract_urls(raw_url_field))

    for filename, ctype, data in files:
        if not data:
            continue
        text_extract = _extract_from_text_attachment(filename, ctype, data)
        if text_extract is not None:
            extracted_text, extracted_urls = text_extract
            if extracted_text:
                raw_texts.append(extracted_text)
                _append_unique(texts, [extracted_text])
            _append_unique(urls, extracted_urls)
            continue
        suffix = Path(filename).suffix.lower()
        if ctype == "application/pdf" or suffix == ".pdf" or data.startswith(b"%PDF-"):
            if filename:
                attachment_names.append(filename)
            continue
        raw_image_blobs.append(data)

    b64_candidates: list[str] = []
    if json_payload is not None:
        lowered_json = {str(k).strip().lower(): v for k, v in json_payload.items()}
        for key in ("images_b64", "image_b64", "images"):
            if key in lowered_json:
                b64_candidates.extend(_split_base64_items(lowered_json[key]))
    for key in ("images_b64", "image_b64", "images"):
        for val in fields.get(key, ()):
            b64_candidates.extend(_split_base64_items(val))

    for candidate in b64_candidates[:12]:
        raw_image_blobs.append(_decode_base64_blob(candidate))

    normalized_images: list[tuple[str, bytes]] = []
    skipped_image_errors = 0
    for blob in raw_image_blobs[:12]:
        try:
            normalized_images.append(_normalize_image_bytes(blob))
        except MediaRejected as error:
            skipped_image_errors += 1
            log.warning("Skipping shortcut image: %s", error)

    for text_piece in texts:
        _append_unique(urls, _extract_urls(text_piece))

    primary_url = urls[0] if urls else None
    user_note = "\n".join(dict.fromkeys(note for note in raw_notes if note != ""))

    has_body_or_images = bool(texts or urls or normalized_images or user_note)
    clean_titles = [t for title in titles if (t := _clean_title(title, has_body_or_images=has_body_or_images))]

    content_parts: list[str] = []
    seen_parts: set[str] = set()
    for part in [*clean_titles, *texts]:
        stripped = part.strip()
        if not stripped:
            continue
        if stripped == primary_url and len(texts) == 1 and not clean_titles:
            content_parts.append(stripped)
            seen_parts.add(stripped)
        elif stripped not in seen_parts:
            seen_parts.add(stripped)
            content_parts.append(stripped)
    content = "\n\n".join(content_parts)
    if not content and primary_url:
        content = primary_url
    if not content and user_note.strip():
        content = user_note.strip()

    if not content and not primary_url and not normalized_images:
        if skipped_image_errors:
            raise MediaRejected("图片无法解码或尺寸过小")
        if attachment_names:
            raise MediaRejected("暂不支持纯 PDF/文件投喂，请分享链接、文字或截图")
        raise ValueError("未检测到可投喂的文本、链接或图片")

    app_override = next((v.strip() for v in get_values("source_app", "app") if v.strip()), "")
    shared_app = app_override or infer_shared_app(primary_url)
    channel_id = next((v.strip() for v in get_values("channel_id") if v.strip()), "shortcut")
    channel_name = next((v.strip() for v in get_values("channel_name") if v.strip()), "快捷指令")
    author = next((v.strip() for v in get_values("author") if v.strip()), "")
    ts_raw = next((v.strip() for v in get_values("timestamp") if v.strip()), "")
    timestamp = _parse_timestamp(ts_raw)
    hl_raw = get_values("highlight", "is_manual_highlight")
    is_highlight = _parse_bool(hl_raw[0], True) if hl_raw else True

    image_refs = [
        ImageRef(ref=f"data:image/{ext};base64,{base64.b64encode(img_bytes).decode("ascii")}")
        for ext, img_bytes in normalized_images
    ]
    image_hashes = sorted(hashlib.sha256(img_bytes).hexdigest() for _, img_bytes in normalized_images)

    explicit_msg_id = next((v.strip() for v in get_values("message_id") if v.strip()), "")
    if explicit_msg_id:
        message_id = explicit_msg_id[:500]
    else:
        fingerprint = json.dumps({
            "url": primary_url or "",
            "urls": urls[1:],
            "content": content,
            "note": "\n".join(notes).strip(),
            "images": image_hashes,
        }, sort_keys=True, ensure_ascii=False)
        message_id = "sc_" + hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:40]

    extra: dict[str, object] = {}
    if raw_texts:
        extra["raw_shortcut_text"] = "\n\n".join(dict.fromkeys(raw_texts))
    if primary_url:
        content = clean_shortcut_share_text(content)
        extra.setdefault("raw_shortcut_text", "")
        extra.update(original_url=primary_url[:4000], url_parse={"status": "pending"})
    elif raw_texts:
        content = clean_shortcut_share_text(content) or content
    if user_note:
        extra["user_note"] = user_note
    if shared_app:
        extra["shared_app"] = shared_app[:60]
    if len(urls) > 1:
        extra["urls"] = urls
    if attachment_names:
        extra["attachments"] = attachment_names[:10]

    item = CollectedItem(
        source="manual",
        channel_id=channel_id[:250],
        channel_name=channel_name[:250],
        message_id=message_id,
        author=author[:250],
        timestamp=timestamp,
        content=content[:120_000],
        url=primary_url[:4000] if primary_url else None,
        images=image_refs,
        batch_meta={"is_manual_highlight": is_highlight},
        extra=extra,
    )
    return {
        "item": item,
        "image_count": len(image_refs),
        "shared_app": shared_app,
        "user_note": user_note,
        "url": primary_url,
    }


def ingest_shortcut(parsed: dict, settings: Settings, db: Database, ocr: OCR | None = None) -> dict:
    item: CollectedItem = parsed["item"]
    blocked = db.blacklisted_channels()
    if (item.source, item.channel_id) in blocked:
        return {
            "ok": True,
            "accepted": 0,
            "duplicates": 0,
            "ignored": 1,
            "ids": [],
            "images": parsed["image_count"],
            "ocr_chars": 0,
            "url": parsed["url"],
            "shared_app": parsed["shared_app"],
            "summary": "该通道已屏蔽，已忽略",
        }
    ids = ingest([item], settings, db, ocr=ocr, allow_vision=not item.url, strict_media=False, allow_unread=bool(item.url),
                 preserve_extra_on_duplicate=True)
    ocr_chars = 0
    if ids:
        rows = db.rows("SELECT ocr_text FROM raw_items WHERE memory_id=?", (ids[0],))
        if rows:
            ocr_chars = len((rows[0]["ocr_text"] or "").strip())
    accepted = len(ids)
    duplicates = 0 if accepted else 1
    if duplicates:
        summary = "重复内容，已跳过"
    else:
        details: list[str] = []
        if parsed["shared_app"]:
            details.append(parsed["shared_app"])
        if parsed["image_count"]:
            details.append(f"含 {parsed["image_count"]} 张图")
        if ocr_chars:
            details.append(f"OCR {ocr_chars} 字")
        if parsed["user_note"]:
            details.append("含批注")
        suffix = "（" + " · ".join(details) + "）" if details else ""
        summary = f"已入库我的投喂{suffix}"
    return {
        "ok": True,
        "accepted": accepted,
        "duplicates": duplicates,
        "ignored": 0,
        "ids": ids,
        "images": parsed["image_count"],
        "ocr_chars": ocr_chars,
        "url": parsed["url"],
        "shared_app": parsed["shared_app"],
        "summary": summary,
    }
