"""ThreadingHTTPServer serving static `web/` ES Modules and `/api/*` JSON routes."""

from __future__ import annotations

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
)


def _origin_allowed(origin: str, host_header: str) -> bool:
    if not origin:
        return True
    orig_host = (urlsplit(origin).hostname or "").lower()
    if not orig_host:
        return False
    req_host = (urlsplit(f"http://{host_header}").hostname or "").lower() if host_header else ""
    if orig_host in {"127.0.0.1", "localhost", "::1"} or orig_host.endswith(".ts.net"):
        return True
    return bool(req_host and orig_host == req_host)


def _needs_write_lock(path: str) -> bool:
    return any(path == p or path.startswith(p + "/") for p in _WRITE_PREFIXES)


def _make_handler(rt: AppRuntime) -> type[BaseHTTPRequestHandler]:
    web_root = Path(rt.web_root).resolve()
    write_lock = getattr(rt, "write_lock", None) or threading.RLock()

    class InfoRadarHttpHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 15.0

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(self, status: int, content_type: str, data: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, "application/json; charset=utf-8", encoded)

        def _serve_static(self, url_path: str) -> None:
            rel = "index.html" if url_path in {"", "/"} else url_path.lstrip("/")
            candidate = (web_root / rel).resolve()
            if not candidate.is_relative_to(web_root) or not candidate.is_file():
                self._send_json(404, {"error": f"static file not found: {url_path}"})
                return
            mime = _MIME_TYPES.get(candidate.suffix.lower(), "application/octet-stream")
            self._send_bytes(200, mime, candidate.read_bytes())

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
            try:
                if _needs_write_lock(parsed.path):
                    with write_lock:
                        status, payload = handle_api_request(method, parsed.path, parsed.query, body, rt)
                else:
                    status, payload = handle_api_request(method, parsed.path, parsed.query, body, rt)
            except Exception as exc:
                self._send_json(500, {"error": f"internal error: {exc}"[:200]})
                return
            self._send_json(status, payload)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            if parsed.path.startswith("/api/") and not parsed.path.endswith(".js"):
                try:
                    status, payload = handle_api_request("GET", parsed.path, parsed.query, b"", rt)
                except Exception as exc:
                    self._send_json(500, {"error": f"internal error: {exc}"[:200]})
                    return
                self._send_json(status, payload)
                return
            try:
                self._serve_static(parsed.path)
            except Exception as exc:
                self._send_json(500, {"error": f"static serve error: {exc}"[:200]})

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
