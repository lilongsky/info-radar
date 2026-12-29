"""ThreadingHTTPServer serving static `web/` ES Modules and `/api/*` JSON routes."""

from __future__ import annotations

import gzip
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.jobs import AppRuntime

_MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".webmanifest": "application/manifest+json",
}


_WRITE_PREFIXES = (
    "/api/watches",
    "/api/settings",
    "/api/intents",
    "/api/feedback",
    "/api/push/subscribe",
    "/api/push/test",
    "/api/sources",
    "/api/channels",
    "/api/constitution",
    "/api/email",
    "/api/ingest",
    "/api/collect",
    "/api/bilibili/follows",
    "/api/bilibili/discovery",
    "/api/telegram/accounts",
    "/api/telegram/channels",
    "/api/telegram/config",
    "/api/xiaohongshu/config",
    "/api/dossiers",
    "/api/dream",
)


def _origin_allowed(origin: str, host_header: str) -> bool:
    if not origin:
        return True
    orig = urlsplit(origin)
    if orig.scheme.lower() not in {"http", "https"} or not orig.hostname:
        return False
    orig_host = orig.hostname.lower()
    req = urlsplit(f"http://{host_header}") if host_header else None
    req_host = (req.hostname or "").lower() if req else ""
    if not req_host or orig_host != req_host:
        return False
    orig_port = orig.port if orig.port is not None else (443 if orig.scheme.lower() == "https" else 80)
    if orig_host in {"127.0.0.1", "localhost", "::1"}:
        req_port = req.port if (req is not None and req.port is not None) else 80
        return orig_port == req_port
    if req is not None and req.port is not None:
        return orig_port == req.port
    return True


def _needs_write_lock(path: str) -> bool:
    return any(path == p or path.startswith(p + "/") for p in _WRITE_PREFIXES)


_GZIP_MIN_BYTES = 512
_STATIC_CACHE_MAX = 64
_STATIC_CACHE: dict[Path, tuple[int, int, bytes, bytes | None, str]] = {}
_STATIC_CACHE_LOCK = threading.Lock()


def _accepts_gzip(header: str) -> bool:
    for part in (header or "").split(","):
        tok = part.strip().lower()
        if not tok.startswith("gzip"):
            continue
        if ";" not in tok:
            return True
        for param in tok.split(";")[1:]:
            k, _, v = param.strip().partition("=")
            if k.strip() == "q":
                try:
                    return float(v.strip()) > 0
                except ValueError:
                    return False
        return True
    return False


def _etag_matches(inm: str, etag: str) -> bool:
    if not inm or not etag:
        return False
    target = etag.removeprefix("W/").strip()
    for part in inm.split(","):
        cand = part.strip()
        if cand == "*" or cand.removeprefix("W/").strip() == target:
            return True
    return False


def _make_etag(data: bytes) -> str:
    return f'"{hashlib.sha256(data).hexdigest()[:16]}"'


def _load_static_entry(candidate: Path) -> tuple[bytes, bytes | None, str]:
    st = candidate.stat()
    with _STATIC_CACHE_LOCK:
        cached = _STATIC_CACHE.get(candidate)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2], cached[3], cached[4]
    raw = candidate.read_bytes()
    gz = gzip.compress(raw, compresslevel=6) if len(raw) >= _GZIP_MIN_BYTES else None
    etag = _make_etag(raw)
    with _STATIC_CACHE_LOCK:
        if len(_STATIC_CACHE) >= _STATIC_CACHE_MAX:
            _STATIC_CACHE.clear()
        _STATIC_CACHE[candidate] = (st.st_mtime_ns, st.st_size, raw, gz, etag)
    return raw, gz, etag


def _make_handler(rt: AppRuntime) -> type[BaseHTTPRequestHandler]:
    web_root = Path(rt.web_root).resolve()
    write_lock = getattr(rt, "write_lock", None) or threading.RLock()

    class InfoRadarHttpHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 15.0

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self, status: int, content_type: str, data: bytes, *,
            cache_control: str = "no-store", etag: str | None = None,
            gz_data: bytes | None = None, head_only: bool = False,
        ) -> None:
            use_cache = status == 200 and cache_control != "no-store"
            eff_etag = etag if etag is not None else (_make_etag(data) if use_cache else None)
            if use_cache and eff_etag and _etag_matches(self.headers.get("If-None-Match", ""), eff_etag):
                self.send_response(304)
                self.send_header("ETag", eff_etag)
                self.send_header("Cache-Control", cache_control)
                self.send_header("Vary", "Accept-Encoding")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            payload = data
            use_gzip = False
            if status == 200 and len(data) >= _GZIP_MIN_BYTES and _accepts_gzip(self.headers.get("Accept-Encoding", "")):
                compressed = gz_data if gz_data is not None else gzip.compress(data, compresslevel=5)
                if len(compressed) < len(data):
                    payload = compressed
                    use_gzip = True
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Vary", "Accept-Encoding")
            if eff_etag:
                self.send_header("ETag", eff_etag)
            if use_gzip:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if not head_only:
                self.wfile.write(payload)

        def _send_json(
            self, status: int, payload: dict[str, Any], *,
            cache_control: str = "no-store", head_only: bool = False,
        ) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, "application/json; charset=utf-8", encoded, cache_control=cache_control, head_only=head_only)

        def _serve_static(self, url_path: str, *, head_only: bool = False) -> None:
            rel = "index.html" if url_path in {"", "/"} else url_path.lstrip("/")
            candidate = (web_root / rel).resolve()
            if not candidate.is_relative_to(web_root) or not candidate.is_file():
                self._send_json(404, {"error": f"static file not found: {url_path}"}, head_only=head_only)
                return
            mime = _MIME_TYPES.get(candidate.suffix.lower(), "application/octet-stream")
            raw, gz, etag = _load_static_entry(candidate)
            self._send_bytes(200, mime, raw, cache_control="no-cache", etag=etag, gz_data=gz, head_only=head_only)

        def _read_body_or_error(self) -> bytes | None:
            raw_len = self.headers.get("Content-Length", "0") or "0"
            try:
                length = int(raw_len)
            except ValueError:
                self.close_connection = True
                self._send_json(400, {"error": "invalid Content-Length"})
                return None
            if length < 0 or length > 1_048_576:
                self.close_connection = True
                self._send_json(413, {"error": "payload too large (max 1 MiB)"})
                return None
            if length > 0:
                ctype = (self.headers.get("Content-Type", "") or "").split(";", 1)[0].strip().lower()
                if ctype != "application/json":
                    self.close_connection = True
                    self._send_json(415, {"error": "Content-Type must be application/json"})
                    return None
            return self.rfile.read(length) if length > 0 else b""

        def _dispatch_with_body(self, method: str) -> None:
            parsed = urlsplit(self.path)
            if not parsed.path.startswith("/api/"):
                self._send_json(404, {"error": f"{method} only supported on /api/*"})
                return
            if not _origin_allowed(self.headers.get("Origin", ""), self.headers.get("Host", "")):
                self._send_json(403, {"error": "cross-origin request rejected"})
                return
            body = self._read_body_or_error()
            if body is None:
                return
            if method == "POST" and not body and parsed.path not in {"/api/ingest", "/api/ingest/shortcut"}:
                ctype = (self.headers.get("Content-Type", "") or "").split(";", 1)[0].strip().lower()
                xrw = (self.headers.get("X-Requested-With", "") or "").strip().lower()
                if ctype != "application/json" and xrw != "fetch":
                    self._send_json(415, {"error": "POST requires application/json or X-Requested-With: fetch"})
                    return
            try:
                if _needs_write_lock(parsed.path):
                    with write_lock:
                        status, payload = handle_api_request(method, parsed.path, parsed.query, body, rt, headers=self.headers)
                else:
                    status, payload = handle_api_request(method, parsed.path, parsed.query, body, rt, headers=self.headers)
            except Exception as exc:
                self._send_json(500, {"error": f"internal error: {exc}"[:200]})
                return
            self._send_json(status, payload)

        def _dispatch_read(self, *, head_only: bool = False) -> None:
            parsed = urlsplit(self.path)
            if parsed.path.startswith("/api/") and not parsed.path.endswith(".js"):
                try:
                    status, payload = handle_api_request("GET", parsed.path, parsed.query, b"", rt, headers=self.headers)
                except Exception as exc:
                    self._send_json(500, {"error": f"internal error: {exc}"[:200]}, head_only=head_only)
                    return
                cc = "no-cache" if status == 200 else "no-store"
                self._send_json(status, payload, cache_control=cc, head_only=head_only)
                return
            try:
                self._serve_static(parsed.path, head_only=head_only)
            except Exception as exc:
                self._send_json(500, {"error": f"static serve error: {exc}"[:200]}, head_only=head_only)

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch_read(head_only=False)

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch_read(head_only=True)

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch_with_body("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch_with_body("PUT")

        def do_DELETE(self) -> None:  # noqa: N802
            self._dispatch_with_body("DELETE")

    return InfoRadarHttpHandler


class _DaemonThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def create_http_server(
    rt: AppRuntime,
    host: str = "127.0.0.1",
    port: int = 18421,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to host:port serving web/ and /api/*."""
    handler_cls = _make_handler(rt)
    return _DaemonThreadingHTTPServer((host, port), handler_cls)


def serve_http(
    rt: AppRuntime,
    host: str = "127.0.0.1",
    port: int = 18421,
) -> None:
    """Start blocking HTTP server until KeyboardInterrupt."""
    server = create_http_server(rt, host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
