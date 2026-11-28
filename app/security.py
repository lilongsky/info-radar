from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import http.client
import ipaddress
import os
import re
import socket
import ssl
import stat
import time
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from fastapi import HTTPException, Request

from .config import Settings

MAX_IMAGE_BYTES = 15_000_000
MAX_INLINE_CHARS = 20_000_000
SIGNED_COOKIE = "radar_session"
SESSION_SECONDS = 21_600
TAILSCALE_NETWORKS = (ipaddress.ip_network("100.64.0.0/10"),
                      ipaddress.ip_network("fd7a:115c:a1e0::/48"))
GLOBAL_IPV6_UNICAST = ipaddress.ip_network("2000::/3")


class MediaRejected(ValueError):
    pass


def _matches(value: str, expected: str) -> bool:
    return bool(expected) and hmac.compare_digest(value.encode(), expected.encode())


def bearer(request: Request) -> str:
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    return token if scheme.lower() == "bearer" else ""


def identity(request: Request, settings: Settings) -> str:
    login = request.headers.get("tailscale-user-login", "").strip().casefold()
    allowed = {account.casefold() for account in settings.csv("ALLOWED_TS_USERS")}
    if login not in allowed or not login:
        raise HTTPException(status_code=403, detail="Tailscale identity required")
    return login


def _session_signature(login: str, secret: str, expires: str) -> str:
    data = f"info-radar:session:{login}:{expires}".encode()
    return hmac.new(secret.encode(), data, hashlib.sha256).hexdigest()


def session_value(login: str, secret: str) -> str:
    expires = str(int(time.time()) + SESSION_SECONDS)
    return expires + "." + _session_signature(login, secret, expires)


def _valid_session(cookie: str, login: str, token: str) -> bool:
    expires, separator, signature = cookie.partition(".")
    return (bool(separator) and expires.isascii() and expires.isdigit() and len(expires) <= 16
            and int(expires) > int(time.time()) and _matches(signature, _session_signature(login, token, expires)))


def _private_serve_request(request: Request, settings: Settings) -> bool:
    # Tailscale Serve supplies the identity and forwarding headers to the loopback backend.
    # Uvicorn derives the client address and scheme from this trusted proxy connection.
    server = request.scope.get("server")
    if not server or not request.client or request.headers.get("tailscale-funnel-request"):
        return False
    try:
        public = urlsplit(settings.get("PUBLIC_BASE_URL").strip())
        client = ipaddress.ip_address(request.client.host)
        forwarded_host = request.headers.get("x-forwarded-host", "").casefold()
        return (ipaddress.ip_address(server[0]).is_loopback
                and any(client in network for network in TAILSCALE_NETWORKS)
                and public.scheme == request.url.scheme == "https"
                and (public.hostname or "").endswith(".ts.net")
                and forwarded_host == public.netloc.casefold())
    except ValueError:
        return False


def require_pwa(request: Request, settings: Settings, *, action_header: str | None = None) -> str:
    login = identity(request, settings)
    tailnet = settings.flag("PWA_TAILSCALE_AUTH")
    if tailnet:
        if not _private_serve_request(request, settings):
            raise HTTPException(status_code=403, detail="Private Tailscale HTTPS required")
    else:
        token = settings.get("PWA_ACCESS_TOKEN")
        header = request.headers.get("x-radar-token") or bearer(request)
        cookie = request.cookies.get(SIGNED_COOKIE, "")
        if not token or not (_matches(header, token) or _valid_session(cookie, login, token)):
            raise HTTPException(status_code=401, detail="Access token required")
    if request.method not in {"GET", "HEAD", "OPTIONS"}:
        required = action_header or ("x-radar-request" if tailnet else None)
        # Cross-origin browser requests cannot send the action header without CORS permission.
        if required and request.headers.get(required) != "1":
            raise HTTPException(status_code=403, detail="Same-origin application request required")
        if action_header and (origin := request.headers.get("origin")):
            public = urlsplit(settings.get("PUBLIC_BASE_URL").strip()) if tailnet else request.url
            if origin.casefold() != f"{public.scheme}://{public.netloc}".casefold():
                raise HTTPException(status_code=403, detail="Same-origin application request required")
    return login


def require_ingest(request: Request, settings: Settings) -> None:
    if not _matches(bearer(request), settings.get("INGEST_BEARER_TOKEN")):
        raise HTTPException(status_code=401, detail="Ingest token required")


def public_addresses(host: str) -> tuple[str, ...]:
    results = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    addresses = tuple(dict.fromkeys(answer[4][0] for answer in results))
    if not addresses:
        raise MediaRejected("Image host did not resolve")
    for address in addresses:
        ip = ipaddress.ip_address(address)
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        if (not ip.is_global or ip.is_multicast or ip.is_reserved or ip.is_loopback or ip.is_link_local
                or ip.is_unspecified or any(ip in network for network in TAILSCALE_NETWORKS)
                or (ip.version == 6 and (ip not in GLOBAL_IPV6_UNICAST or ip.sixtofour or ip.scope_id))):
            raise MediaRejected("Image host resolves outside public unicast space")
    return addresses


class _PinnedHTTP(http.client.HTTPConnection):
    def __init__(self, host: str, address: str, *, timeout: float = 8, port: int = 80):
        super().__init__(host, port, timeout=timeout)
        self.address = address

    def connect(self) -> None:
        self.sock = socket.create_connection((self.address, self.port), self.timeout)


class _PinnedHTTPS(http.client.HTTPSConnection):
    def __init__(self, host: str, address: str, *, timeout: float = 8, port: int = 443,
                 context: ssl.SSLContext | None = None):
        super().__init__(host, port, timeout=timeout, context=context or ssl.create_default_context())
        self.address = address

    def connect(self) -> None:
        sock = socket.create_connection((self.address, self.port), self.timeout)
        try:
            self.sock = self._context.wrap_socket(sock, server_hostname=self.host)
        except BaseException:
            sock.close()
            raise


def _download_image(url: str, allowlist: tuple[str, ...]) -> bytes:
    allowed = {host.lower().rstrip(".") for host in allowlist}
    for hop in range(3):
        target = urlsplit(url)
        host = (target.hostname or "").lower().rstrip(".")
        if (target.scheme != "https" or not host or host not in allowed
                or target.username is not None or target.password is not None
                or target.port not in (None, 443)):
            raise MediaRejected("Image URL must use an allowed HTTPS hostname")
        addresses = public_addresses(host)
        conn = _PinnedHTTPS(host, addresses[0])
        try:
            suffix = target.path or "/"
            if target.query:
                suffix += "?" + target.query
            conn.request("GET", suffix, headers={"Accept": "image/png,image/jpeg,image/webp"})
            response = conn.getresponse()
            if response.status in {301, 302, 303, 307, 308}:
                location = response.getheader("Location")
                if hop == 2 or not location:
                    raise MediaRejected("Image redirect limit reached")
                url = urljoin(url, location)
                continue
            length = response.getheader("Content-Length")
            if response.status != 200 or (length and int(length) > MAX_IMAGE_BYTES):
                raise MediaRejected("Image download rejected")
            return response.read(MAX_IMAGE_BYTES + 1)
        finally:
            conn.close()
    raise MediaRejected("Image redirect limit reached")


def _read_local(ref: str, media: Path) -> bytes:
    path = Path(ref)
    if not path.is_absolute() or ".." in path.parts:
        raise MediaRejected("Image path must be an absolute path inside the dropzone")
    root = media.resolve()
    path = path.resolve(strict=True)
    if path == root or not path.is_relative_to(root):
        raise MediaRejected("Image path is outside the dropzone")

    # Resolve once, then retain directory descriptors while opening the file.
    components = path.relative_to(root).parts
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(root, dir_flags)
    try:
        for component in components[:-1]:
            child = os.open(component, dir_flags, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open(components[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, "rb") as image:
            meta = os.fstat(image.fileno())
            if not stat.S_ISREG(meta.st_mode) or meta.st_size > MAX_IMAGE_BYTES:
                raise MediaRejected("Image file type or size rejected")
            return image.read(MAX_IMAGE_BYTES + 1)
    finally:
        os.close(parent)


def _media_type(data: bytes) -> str:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    raise MediaRejected("Only PNG, JPEG and WebP images are accepted")


INLINE_IMAGE_TYPES = {
    "data:image/png;base64": "png",
    "data:image/jpeg;base64": "jpeg",
    "data:image/jpg;base64": "jpeg",
    "data:image/webp;base64": "webp",
}
_BASE64_WS = str.maketrans("", "", " \t\r\n")


def image_bytes(ref: str, media: Path, allowlist: tuple[str, ...]) -> bytes:
    declared = ""
    try:
        if ref.startswith("data:"):
            encoding, sep, encoded = ref.partition(",")
            declared = INLINE_IMAGE_TYPES.get(encoding.strip().lower(), "")
            if not sep or not declared or len(encoded) > MAX_INLINE_CHARS:
                raise MediaRejected("Inline image encoding or size rejected")
            compact = encoded.translate(_BASE64_WS)
            if not compact:
                raise MediaRejected("Inline image encoding or size rejected")
            data = base64.b64decode(compact, validate=True)
        elif ref.startswith(("https://", "http://")):
            data = _download_image(ref, allowlist)
        else:
            data = _read_local(ref, media)
        if len(data) > MAX_IMAGE_BYTES:
            raise MediaRejected("Image size exceeds 15 MB")
        identified = _media_type(data)
        if declared and identified != declared:
            raise MediaRejected("Image data does not match its MIME type")
        return data
    except MediaRejected:
        raise
    except (OSError, ValueError, binascii.Error, http.client.HTTPException) as error:
        raise MediaRejected("Image could not be read") from error
