from __future__ import annotations

import base64
import hashlib
import io
import math
import re

import httpx
import imagehash
from PIL import ExifTags, Image, ImageOps, UnidentifiedImageError

from ..config import Settings
from ..db import Database
from ..security import MediaRejected
from .sanitize import VISION_PREFIX, clean_lines

VISION_PROMPT = "请提取这张图片中的关键文字，并用 1–3 句简洁中文概括画面或图表传递的核心信息；只陈述可见内容，不要编造。"
COVER_VISION_PROMPT = "用 1–2 句中文描述这张 B 站视频封面中的文字和画面。仅描述可见信息。"
MEANINGFUL_CHAR = re.compile(r"[A-Za-z0-9\u4e00-\u9fff]")


class OCRUnavailable(RuntimeError):
    """The configured text recognition backend could not process a decoded image."""


def describe_image_vision(settings: Settings, data: bytes, mime_type: str = "image/jpeg", *,
                          prompt: str | None = None) -> str:
    key = settings.get("MAGPIE_API_KEY").strip()
    base_url = settings.get("MAGPIE_BASE_URL").strip()
    if not key or not base_url:
        return ""
    url = base_url.rstrip("/") + "/chat/completions"
    try:
        with Image.open(io.BytesIO(data)) as source:
            orientation = source.getexif().get(ExifTags.Base.Orientation)
            mime_type = Image.MIME.get(source.format, mime_type)
            with ImageOps.exif_transpose(source) as image:
                if (max(image.size) > 1600 or len(data) > 600_000 or orientation in range(2, 9)
                        or source.format not in {"PNG", "JPEG", "WEBP"}):
                    image.thumbnail((1600, 1600), Image.Resampling.LANCZOS)
                    stream = io.BytesIO()
                    image.convert("RGB").save(stream, "JPEG", quality=85)
                    data, mime_type = stream.getvalue(), "image/jpeg"
        image_url = f"data:{mime_type};base64,{base64.b64encode(data).decode('ascii')}"
        body = {
            "model": settings.get("LLM_MODEL_VISION", "deepseek-v4.1-flash"),
            "reasoning_effort": settings.llm_reasoning_effort(False),
            "max_tokens": max(256, settings.integer("LLM_VISION_MAX_TOKENS", 2048)),
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": VISION_PROMPT if prompt is None else prompt},
                {"type": "image_url", "image_url": {"url": image_url}},
            ]}],
        }
        with settings.http(url, timeout=settings.llm_timeout("LLM_VISION_TIMEOUT_SECONDS", 60)) as client:
            response = client.post(url, json=body, headers={"Authorization": f"Bearer {key}"})
            response.raise_for_status()
            text = response.json()["choices"][0]["message"]["content"]
            return clean_lines(text) if isinstance(text, str) else ""
    except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError, KeyError, IndexError, TypeError, SyntaxError,
            UnidentifiedImageError, Image.DecompressionBombError):
        return ""


def _combined_text(ocr_text: str, vision_text: str) -> str:
    return "\n".join(filter(None, (ocr_text, VISION_PREFIX + vision_text if vision_text else "")))


def _cached_analysis(row: dict) -> tuple[str, str, float]:
    text = row["ocr_text"]
    if text.startswith(VISION_PREFIX) and (vision_text := text.removeprefix(VISION_PREFIX)):
        return "", vision_text, row["avg_confidence"]
    ocr_text, _, vision_text = text.partition("\n" + VISION_PREFIX)
    return (ocr_text if vision_text else text), vision_text, row["avg_confidence"]


def apple_vision(image: Image.Image) -> list[tuple[str, float]]:
    import Quartz
    import Vision
    from Foundation import NSData

    stream = io.BytesIO()
    image.convert("RGB").save(stream, "PNG")
    content = stream.getvalue()
    data = NSData.dataWithBytes_length_(content, len(content))
    source = Quartz.CGImageSourceCreateWithData(data, None)
    cg_image = Quartz.CGImageSourceCreateImageAtIndex(source, 0, None)
    request = Vision.VNRecognizeTextRequest.alloc().init()
    request.setRecognitionLevel_(Vision.VNRequestTextRecognitionLevelAccurate)
    request.setRecognitionLanguages_(["zh-Hans", "en-US"])
    request.setUsesLanguageCorrection_(True)
    handler = Vision.VNImageRequestHandler.alloc().initWithCGImage_options_(cg_image, None)
    ok, error = handler.performRequests_error_([request], None)
    if not ok:
        raise RuntimeError(f"Apple Vision failed ({error.code() if error else 'unknown'})")
    results = []
    for observation in request.results() or []:
        candidates = observation.topCandidates_(1)
        if candidates:
            candidate = candidates[0]
            results.append((str(candidate.string()), float(candidate.confidence())))
    return results


class OCR:
    def __init__(self, settings: Settings, db: Database, recognize=None, vision_describe=None):
        self.settings = settings
        self.db = db
        self.recognize = recognize or apple_vision
        self.vision_describe = vision_describe

    def needs_vision_fallback(self, text: str, avg_confidence: float) -> bool:
        if not self.settings.flag("OCR_VISION_FALLBACK_ENABLED", True):
            return False
        try:
            min_confidence = float(self.settings.get("OCR_VISION_MIN_CONFIDENCE", "0.75"))
        except ValueError:
            min_confidence = 0.75
        if not math.isfinite(min_confidence):
            min_confidence = 0.75
        try:
            min_chars = self.settings.integer("OCR_VISION_MIN_CHARS", 6)
        except ValueError:
            min_chars = 6
        char_count = sum(not char.isspace() for char in text)
        meaningful = len(MEANINGFUL_CHAR.findall(text))
        return (not char_count or avg_confidence < min_confidence or meaningful < min_chars
                or 2 * meaningful < char_count)

    @property
    def vision_available(self) -> bool:
        return self.vision_describe is not None or bool(
            self.settings.get("MAGPIE_API_KEY").strip() and self.settings.get("MAGPIE_BASE_URL").strip()
        )

    def _cache_entry(self, sha: str) -> dict | None:
        rows = self.db.rows("SELECT sha256,phash,ocr_text,avg_confidence FROM ocr_cache WHERE sha256=?", (sha,))
        return rows[0] if rows else None

    def cached_analysis(self, content: bytes) -> tuple[str, str, float] | None:
        cached = self._cache_entry(hashlib.sha256(content).hexdigest())
        return _cached_analysis(cached) if cached else None

    def _upsert_vision(self, sha: str, fingerprint: str, ocr_text: str, vision_text: str,
                       confidence: float) -> None:
        self.db.execute("""
            INSERT INTO ocr_cache(sha256,phash,ocr_text,avg_confidence) VALUES (?,?,?,?)
            ON CONFLICT(sha256) DO UPDATE SET ocr_text=excluded.ocr_text, avg_confidence=excluded.avg_confidence
            """, (sha, fingerprint, _combined_text(ocr_text, vision_text), confidence))

    def cache_vision(self, content: bytes, vision_text: str) -> None:
        cached = self._cache_entry(hashlib.sha256(content).hexdigest())
        if cached and vision_text:
            text, existing_vision, confidence = _cached_analysis(cached)
            if not existing_vision:
                self._upsert_vision(cached["sha256"], cached["phash"], text, vision_text, confidence)

    def _vision_fallback(self, content: bytes, text: str, confidence: float) -> str:
        if not self.needs_vision_fallback(text, confidence):
            return ""
        try:
            result = (self.vision_describe(content) if self.vision_describe is not None
                      else describe_image_vision(self.settings, content))
            return clean_lines(result) if isinstance(result, str) else ""
        except Exception:
            return ""

    def run(self, content: bytes, *, sticker: bool = False, supplied: str = "", allow_vision: bool = True) -> str:
        ocr_text, vision_text, _ = self.analyze_image(
            content, sticker=sticker, supplied=supplied, allow_vision=allow_vision,
        )
        return _combined_text(ocr_text, vision_text)

    def analyze_image(self, content: bytes, *, sticker: bool = False, supplied: str = "",
                      allow_vision: bool = True, minimum_dimension: int = 150) -> tuple[str, str, float]:
        if sticker:
            return "", "", 0.0
        can_describe = allow_vision and self.vision_available
        sha = hashlib.sha256(content).hexdigest()
        if cached := self._cache_entry(sha):
            ocr_text, vision_text, confidence = _cached_analysis(cached)
            if can_describe and not vision_text and (vision_text := self._vision_fallback(content, ocr_text, confidence)):
                self._upsert_vision(sha, cached["phash"], ocr_text, vision_text, confidence)
            return ocr_text, vision_text, confidence
        try:
            with Image.open(io.BytesIO(content)) as source:
                if (source.format == "GIF" or min(source.size) < minimum_dimension
                        or getattr(source, "is_animated", False)):
                    return "", "", 0.0
                if source.width * source.height > 48_000_000:
                    raise MediaRejected("Image dimensions exceed limit")
                image = ImageOps.exif_transpose(source)
        except (UnidentifiedImageError, OSError, Image.DecompressionBombError) as error:
            raise MediaRejected("Image decoder rejected the input") from error
        fingerprint = str(imagehash.phash(image))
        numeric = int(fingerprint, 16)
        similar = None
        if not supplied or (can_describe and self.needs_vision_fallback(supplied, 1.0)):
            for row in self.db.rows("SELECT sha256,phash,ocr_text,avg_confidence FROM ocr_cache"):
                if (int(row["phash"], 16) ^ numeric).bit_count() <= 4:
                    similar = row
                    break
        if similar:
            ocr_text, vision_text, confidence = _cached_analysis(similar)
            if supplied:
                ocr_text, confidence = supplied, 1.0
        else:
            ocr_text, confidence = (supplied, 1.0) if supplied else self._recognize(image)
            vision_text = ""
        if can_describe and not vision_text and (vision_text := self._vision_fallback(content, ocr_text, confidence)):
            if similar:
                shared_text, _, shared_confidence = _cached_analysis(similar)
                self._upsert_vision(similar["sha256"], similar["phash"], shared_text, vision_text, shared_confidence)
            self._upsert_vision(sha, fingerprint, ocr_text, vision_text, confidence)
        else:
            self.db.execute("INSERT OR IGNORE INTO ocr_cache VALUES (?,?,?,?)",
                            (sha, fingerprint, _combined_text(ocr_text, vision_text), confidence))
        return ocr_text, vision_text, confidence

    def _recognize(self, image: Image.Image) -> tuple[str, float]:
        threshold = self.settings.integer("OCR_LONG_IMAGE_THRESHOLD_PX", 2200)
        size = self.settings.integer("OCR_SLICE_HEIGHT_PX", 1600)
        overlap = self.settings.integer("OCR_SLICE_OVERLAP_PX", 150)
        if not 0 <= overlap < size:
            raise ValueError("Invalid OCR tile overlap")
        if image.height <= threshold:
            tiles = [image]
        else:
            stride = size - overlap
            tiles = (image.crop((0, y, image.width, min(y + size, image.height)))
                     for y in range(0, image.height - overlap, stride))
        lines = {}
        for tile in tiles:
            try:
                results = self.recognize(tile)
            except (RuntimeError, ImportError) as error:
                raise OCRUnavailable("OCR backend unavailable") from error
            for phrase, confidence in results:
                phrase = phrase.strip()
                if phrase:
                    lines[phrase] = max(lines.get(phrase, 0), confidence)
        return "\n".join(lines), sum(lines.values()) / len(lines) if lines else 0.0
