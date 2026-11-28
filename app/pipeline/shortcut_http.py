from __future__ import annotations

import http.client
import ipaddress
import re
import time
import zlib
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from urllib.parse import SplitResult, quote, urljoin, urlsplit

import httpx

from .. import media_cache, security
from ..config import Settings

MAX_PAGE_BYTES = 3_000_000
MAX_REDIRECTS = 6
SOCKET_TIMEOUT = 7.0
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
_PORTS = {"http": 80, "https": 443}


class FetchError(ValueError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Page:
    url: str
    status: int | None
    content_type: str = ""
    body: bytes = b""


def remaining(deadline: float) -> float:
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise FetchError("timeout")
    return seconds


def target_url(url: str) -> SplitResult:
    try:
        if len(url) > 4000 or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in url):
            raise ValueError
        target = urlsplit(url)
        host = (target.hostname or "").rstrip(".").encode("idna").decode("ascii").lower()
        port = target.port
        if (target.scheme not in _PORTS or port == 0
                or target.username is not None or not host or len(host) > 253 or "\\" in url or "%" in host):
            raise ValueError
        try:
            ipaddress.ip_address(host)
        except ValueError:
            if not all(_HOST_LABEL.fullmatch(part) for part in host.split(".")):
                raise ValueError from None
        netloc = f"[{host}]" if ":" in host else host
        if port is not None:
            netloc += f":{port}"
        return target._replace(netloc=netloc, fragment="")
    except ValueError:
        raise FetchError("unsafe_url") from None


def _body(chunks: Iterable[bytes], header: Callable[[str], str | None], deadline: float, max_bytes: int) -> bytes:
    length = header("Content-Length")
    if length and (not length.isascii() or not length.isdecimal() or len(length) > 10):
        raise FetchError("invalid_response")
    if length and int(length) > max_bytes:
        raise FetchError("response_too_large")
    data = bytearray()
    for chunk in chunks:
        remaining(deadline)
        if len(data) + len(chunk) > max_bytes:
            raise FetchError("response_too_large")
        data.extend(chunk)
    encoding = (header("Content-Encoding") or "identity").lower().strip()
    if encoding == "identity":
        return bytes(data)
    if encoding == "gzip":
        windows = (16 + zlib.MAX_WBITS,)
    elif encoding == "deflate":
        windows = (zlib.MAX_WBITS, -zlib.MAX_WBITS)
    else:
        raise FetchError("unsupported_encoding")
    for window in windows:
        try:
            decoded = zlib.decompressobj(window)
            result = decoded.decompress(data, max_bytes + 1)
        except zlib.error:
            continue
        if len(result) > max_bytes:
            raise FetchError("response_too_large")
        if decoded.eof:
            return result
    raise FetchError("invalid_response")


def _response(url: str, status: int, header: Callable[[str], str | None], chunks: Iterable[bytes],
              deadline: float, max_bytes: int) -> Page | str:
    remaining(deadline)
    if status in media_cache.REDIRECTS:
        if location := header("Location"):
            return location
        raise FetchError("missing_redirect")
    body = _body(chunks, header, deadline, max_bytes) if 200 <= status < 300 else b""
    remaining(deadline)
    return Page(url, status, header("Content-Type") or "", body)


def _pinned_request(settings: Settings, target: SplitResult, addresses: tuple[str, ...], deadline: float,
                    max_bytes: int, headers: dict[str, str]) -> Page | str:
    url = target.geturl()
    host = target.hostname
    port = target.port or _PORTS[target.scheme]
    tls = target.scheme == "https"
    context = settings.outbound_ssl_context(host) if tls else None
    path = quote(target.path or "/", safe="/%:@!$&'()*+,;=-._~")
    if target.query:
        path += "?" + quote(target.query, safe="/%:@!?$&'()*+,;=-._~[]")
    reason = "network_error"
    for address in addresses[:3]:
        attempt_until = min(deadline, time.monotonic() + SOCKET_TIMEOUT)
        timeout = remaining(attempt_until)
        conn = (security._PinnedHTTPS(host, address, timeout=timeout, port=port, context=context) if tls
                else security._PinnedHTTP(host, address, timeout=timeout, port=port))
        try:
            conn.request("GET", path, headers=headers)
            with conn.getresponse() as response:
                chunks = iter(lambda: response.read1(65_536), b"")
                return _response(url, response.status, response.getheader, chunks, attempt_until, max_bytes)
        except TimeoutError:
            reason = "timeout"
        except (OSError, http.client.HTTPException):
            reason = "timeout" if time.monotonic() >= attempt_until else "network_error"
        finally:
            conn.close()
    raise FetchError(reason)


def _proxy_request(settings: Settings, url: str, deadline: float, max_bytes: int,
                   headers: dict[str, str]) -> Page | str:
    attempt_until = min(deadline, time.monotonic() + SOCKET_TIMEOUT)
    try:
        with settings.http(url, timeout=remaining(attempt_until)) as client:
            with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
                return _response(url, response.status_code, response.headers.get, response.iter_raw(),
                                 attempt_until, max_bytes)
    except httpx.TimeoutException:
        raise FetchError("timeout") from None
    except (httpx.HTTPError, httpx.InvalidURL, OSError):
        raise FetchError("network_error") from None


def get(settings: Settings, url: str, deadline: float, *, stop_at: Callable[[SplitResult], bool] | None = None,
        allowed_hosts: tuple[str, ...] = (), headers: dict[str, str] | None = None,
        max_bytes: int = MAX_PAGE_BYTES) -> Page:
    request_headers = {"User-Agent": media_cache.USER_AGENT, "Accept": "*/*", "Accept-Encoding": "gzip, deflate",
                       "Connection": "close", **(headers or {})}
    visited = set()
    for hop in range(MAX_REDIRECTS + 1):
        remaining(deadline)
        target = target_url(url)
        if allowed_hosts and (target.scheme != "https" or target.hostname not in allowed_hosts):
            raise FetchError("unsafe_url")
        if target in visited:
            raise FetchError("redirect_loop")
        visited.add(target)
        try:
            addresses = security.public_addresses(target.hostname)
        except security.MediaRejected:
            raise FetchError("unsafe_address") from None
        except OSError:
            raise FetchError("dns_error") from None
        remaining(deadline)
        if stop_at and stop_at(target):
            return Page(target.geturl(), None)
        if hop == 0:
            first_netloc = target.netloc
        elif not allowed_hosts or target.netloc != first_netloc:
            request_headers = {key: value for key, value in request_headers.items()
                               if key.lower() not in {"cookie", "authorization", "referer"}}
        hop_headers = {**request_headers, "Host": target.netloc}
        if settings.http_proxy(target.scheme, target.hostname):
            result = _proxy_request(settings, target.geturl(), deadline, max_bytes, hop_headers)
        else:
            result = _pinned_request(settings, target, addresses, deadline, max_bytes, hop_headers)
        if isinstance(result, Page):
            return result
        if hop < MAX_REDIRECTS:
            try:
                if any(ord(char) < 32 or ord(char) == 127 for char in result):
                    raise ValueError
                url = urljoin(target.geturl(), result)
            except ValueError:
                raise FetchError("unsafe_url") from None
    raise FetchError("redirect_limit")
