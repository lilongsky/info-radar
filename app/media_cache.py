from __future__ import annotations

import http.client
import io
import logging
import re
import sqlite3
import tempfile
from collections.abc import Callable
from pathlib import Path
from urllib.parse import quote, urljoin, urlsplit

from PIL import ExifTags, Image, ImageOps, features

from . import security
from .config import Settings
from .db import Database, stable_id
from .security import MAX_IMAGE_BYTES, MediaRejected

logger = logging.getLogger("inforadar.media")

CDN_HOSTS = ("coolapk.com", "hdslb.com", "xiaoheihe.cn", "max-c.com", "qpic.cn",
             "sinaimg.cn", "zhimg.com", "biliimg.com", "res.wx.qq.com", "wx.qlogo.cn", "mmbiz.qlogo.cn",
             "xhscdn.com", "xiaohongshu.com")
USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
MIME_TYPES = {"jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp", "gif": "image/gif"}
INGEST_URL_PREFIX = "ingest://sha256/"
REDIRECTS = {301, 302, 303, 307, 308}
SAFE_REJECTIONS = {
    "Image redirect lacks a location", "Image download rejected", "Image exceeds 15 MB",
    "Image host did not resolve", "Image host is not allowed", "Image redirect limit reached",
    "Image host resolves outside public unicast space", "Image format or dimensions rejected",
    "Image cache directory is a symlink", "Thumbnail cache directory is a symlink",
    "Ingest image is missing from the local cache",
}


def _warn_failure(media_id: str, url: str, error: Exception, reason: str) -> None:
    try:
        host = (urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        host = ""
    if not re.fullmatch(r"[a-z0-9.-]{1,253}", host):
        host = "unknown"
    if isinstance(error, MediaRejected) and str(error) in SAFE_REJECTIONS:
        reason = str(error)
    logger.warning("media_id=%s host=%s error=%s reason=%s", media_id, host, type(error).__name__, reason)


def allowed_host(host: str, suffixes: tuple[str, ...]) -> bool:
    for suffix in suffixes:
        domain = suffix.lower().strip(".")
        if domain and (host == domain or host.endswith("." + domain)):
            return True
    return False


def _request_image(scheme: str, host: str, addresses: tuple[str, ...], path: str, *,
                   port: int | None = None) -> bytes | str:
    connection = security._PinnedHTTPS if scheme == "https" else security._PinnedHTTP
    for index, address in enumerate(addresses):
        conn = connection(host, address, **({"port": port} if port is not None else {}))
        try:
            conn.request("GET", path, headers={
                "Accept": "*/*",
                "User-Agent": USER_AGENT,
            })
            response = conn.getresponse()
            if response.status in REDIRECTS:
                if not (location := response.getheader("Location")):
                    raise MediaRejected("Image redirect lacks a location")
                return location
            length = response.getheader("Content-Length")
            if response.status != 200 or (length and int(length) > MAX_IMAGE_BYTES):
                raise MediaRejected("Image download rejected")
            content = response.read(MAX_IMAGE_BYTES + 1)
            if len(content) > MAX_IMAGE_BYTES:
                raise MediaRejected("Image exceeds 15 MB")
            return content
        except (OSError, http.client.HTTPException):
            if index == len(addresses) - 1:
                raise
        finally:
            conn.close()
    raise MediaRejected("Image host did not resolve")


def _download_image(url: str, suffixes: tuple[str, ...] | None) -> bytes:
    max_hops = 3 if suffixes is not None else 4
    for hop in range(max_hops):
        target = urlsplit(url)
        host = (target.hostname or "").lower().rstrip(".")
        port = {"http": 80, "https": 443}.get(target.scheme)
        if (port is None or not host or (suffixes is not None and target.port not in (None, port))
                or target.username is not None
                or target.password is not None or (suffixes is not None and not allowed_host(host, suffixes))):
            raise MediaRejected("Image host is not allowed")
        addresses = security.public_addresses(host)
        path = quote(target.path or "/", safe="/%:@!$&'()*+,;=-._~")
        if target.query:
            path += "?" + quote(target.query, safe="/%:@!?$&'()*+,;=-._~")
        scheme = "https" if suffixes is not None else target.scheme
        try:
            options = {"port": target.port} if suffixes is None and target.port not in (None, port) else {}
            result = _request_image(scheme, host, addresses, path, **options)
        except (OSError, http.client.HTTPException, ValueError):
            if suffixes is None or target.scheme != "http":
                raise
            scheme = "http"
            result = _request_image(scheme, host, addresses, path)
        if isinstance(result, bytes):
            if len(result) > MAX_IMAGE_BYTES:
                raise MediaRejected("Image exceeds 15 MB")
            return result
        if hop == max_hops - 1:
            break
        base = target._replace(scheme=scheme, netloc=host).geturl() if suffixes is not None else url
        url = urljoin(base, result)
    raise MediaRejected("Image redirect limit reached")


def _download(url: str, suffixes: tuple[str, ...]) -> bytes:
    return _download_image(url, suffixes)


def download_public_image(url: str) -> bytes:
    return _download_image(url, None)


def _inspect(data: bytes) -> tuple[str, int, int]:
    ext = "gif" if data.startswith((b"GIF87a", b"GIF89a")) else security._media_type(data)
    with Image.open(io.BytesIO(data)) as image:
        width, height = image.size
        if image.format != ext.upper() or width * height > 48_000_000:
            raise MediaRejected("Image format or dimensions rejected")
        image.verify()
    return ext, width, height


def _write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".image-", delete=False) as handle:
        temp = Path(handle.name)
        try:
            handle.write(data)
            handle.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def _cache_root(settings: Settings) -> Path:
    root = settings.data.resolve() / "media_cache"
    if root.is_symlink():
        raise MediaRejected("Image cache directory is a symlink")
    return root


def store_ingested_image(settings: Settings, media_id: str, ext: str, data: bytes) -> Path:
    root = _cache_root(settings)
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{media_id}.{ext}"
    if not path.is_symlink() and path.is_file():
        try:
            if path.stat().st_size == len(data):
                return path
        except FileNotFoundError:
            pass
    _write(path, data)
    return path


def _thumbnail(root: Path, original: Path, mime_type: str, media_id: str, url: str,
               bucket: int) -> tuple[Path, str]:
    source_stat = original.stat()
    with Image.open(original) as image:
        width, height = image.size
        if width * height > 48_000_000:
            raise MediaRejected("Image format or dimensions rejected")
        if image.getexif().get(ExifTags.Base.Orientation) in (5, 6, 7, 8):
            width, height = height, width
        animated = getattr(image, "is_animated", False) or getattr(image, "n_frames", 1) > 1
        if not animated and width <= bucket and height <= bucket * 2 and source_stat.st_size <= 120_000:
            return original, mime_type

        image.seek(0)
        has_alpha = any(band.lower() == "a" for band in image.getbands()) or "transparency" in image.info
        if has_alpha:
            ext = "webp" if features.check("webp") else "png"
        else:
            ext = "jpeg"
        directory = root / "thumbs"
        if directory.is_symlink():
            raise MediaRejected("Thumbnail cache directory is a symlink")
        path = directory / f"{media_id}_w{bucket}.{ext}"
        size = (bucket, bucket * 3)
        if not path.is_symlink() and path.is_file():
            cached_stat = path.stat()
            if cached_stat.st_mtime_ns >= source_stat.st_mtime_ns:
                try:
                    if cached_stat.st_size > MAX_IMAGE_BYTES:
                        raise ValueError("Invalid thumbnail size")
                    with Image.open(path) as cached:
                        if cached.format != ext.upper() or cached.width > size[0] or cached.height > size[1]:
                            raise ValueError("Invalid thumbnail format or dimensions")
                        cached.load()
                    return path, MIME_TYPES[ext]
                except (OSError, ValueError, SyntaxError, Image.DecompressionBombError) as error:
                    _warn_failure(media_id, url, error, "Cached thumbnail is invalid")

        ImageOps.exif_transpose(image, in_place=True)
        mode = "RGBA" if has_alpha else "RGB"
        frame = image if image.mode == mode else image.convert(mode)
        frame.thumbnail(size, Image.Resampling.LANCZOS)
        save_options = {"quality": 82, "optimize": True} if ext == "jpeg" else {}
        output = io.BytesIO()
        frame.save(output, format=ext.upper(), **save_options)

    directory.mkdir(parents=True, exist_ok=True)
    _write(path, output.getvalue())
    return path, MIME_TYPES[ext]


def _original(settings: Settings, db: Database, media_id: str, asset: dict, root: Path,
              downloader: Callable[[str], bytes] | None) -> tuple[Path, str]:
    if asset["local_path"] and asset["mime_type"] in MIME_TYPES.values():
        try:
            path = Path(asset["local_path"]).resolve()
            if path.is_relative_to(root) and path.is_file() and 0 < path.stat().st_size <= MAX_IMAGE_BYTES:
                return path, asset["mime_type"]
        except (FileNotFoundError, RuntimeError):
            pass
    if asset["url"].startswith(INGEST_URL_PREFIX):
        raise MediaRejected("Ingest image is missing from the local cache")
    data = (downloader(asset["url"]) if downloader is not None
            else _download(asset["url"], CDN_HOSTS + settings.csv("IMAGE_URL_HOSTS")))
    if len(data) > MAX_IMAGE_BYTES:
        raise MediaRejected("Image exceeds 15 MB")
    ext, width, height = _inspect(data)
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{media_id}.{ext}"
    _write(path, data)
    mime_type = MIME_TYPES[ext]
    db.update_media_cache(media_id, str(path), mime_type, width, height)
    return path, mime_type


def ensure_cached(settings: Settings, db: Database, media_id: str, *,
                  max_width: int | None = None,
                  downloader: Callable[[str], bytes] | None = None) -> tuple[Path, str] | None:
    asset = db.get_media(media_id)
    if not asset or media_id != stable_id("media", asset["url"]):
        return None
    try:
        root = _cache_root(settings)
        path, mime_type = _original(settings, db, media_id, asset, root, downloader)
    except (OSError, http.client.HTTPException, ValueError, SyntaxError, Image.DecompressionBombError,
            sqlite3.Error) as error:
        _warn_failure(media_id, asset["url"], error, "Original image download, validation or cache write failed")
        return None
    if max_width is None:
        return path, mime_type
    try:
        return _thumbnail(root, path, mime_type, media_id, asset["url"], 480 if max_width <= 640 else 960)
    except Exception as error:
        _warn_failure(media_id, asset["url"], error, "Thumbnail generation failed")
        return path, mime_type
