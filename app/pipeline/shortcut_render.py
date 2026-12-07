from __future__ import annotations

import fcntl
import ipaddress
import socket
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import replace
from functools import cache
from pathlib import Path
from select import select
from socketserver import StreamRequestHandler, ThreadingTCPServer
from ssl import SSLSocket, create_default_context
from threading import Thread
from urllib.parse import unquote, urlsplit

from playwright.sync_api import Error as PlaywrightError, TimeoutError as PlaywrightTimeout, sync_playwright
from python_socks import ProxyError, ProxyType
from python_socks.sync import Proxy

from .. import security
from ..config import Settings
from ..db import Database
from .embed import gpu_slot
from .ocr import OCR, OCRUnavailable
from .sanitize import merge_ocr_text
from .shortcut_html import ParsedLink, enough_text, has_article_text, rendered_article
from .shortcut_http import FetchError, remaining, target_url

CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"


def _route(route, addresses) -> None:
    with suppress(PlaywrightError):
        try:
            if route.request.resource_type in {"media", "font"}:
                route.abort()
                return
            addresses(target_url(route.request.url).hostname)
        except (ValueError, OSError):
            route.abort()
        else:
            route.continue_()


class _TLSUpstream:
    def connect(self, dest_host, dest_port, timeout):
        with socket.create_connection((dest_host, dest_port), timeout) as stream:
            return create_default_context().wrap_socket(stream, server_hostname=dest_host)


def _outbound_proxy(url: str):
    proxy = urlsplit(url)
    if proxy.scheme in {"http", "https"}:
        tls = proxy.scheme == "https"
        return Proxy.create(ProxyType.HTTP, proxy.hostname, proxy.port or (443 if tls else 80),
                            unquote(proxy.username or ""), unquote(proxy.password or ""),
                            forward=_TLSUpstream() if tls else None)
    return Proxy.from_url(url.replace("socks5h://", "socks5://", 1))


@contextmanager
def _browser_network(settings: Settings, deadline: float, addresses):
    # Playwright skips redirect hops. Chrome sends all connections through these SOCKS listeners,
    # including hops that the route callback misses. Each connection uses a checked IP.
    class Tunnel(StreamRequestHandler):
        def handle(self):
            try:
                self.request.settimeout(min(7, remaining(deadline)))
                if self.rfile.read(3) != b"\x05\x01\x00":
                    return
                self.wfile.write(b"\x05\x00")
                version, command, _, kind = self.rfile.read(4)
                if version != 5 or command != 1:
                    return
                if kind == 3:
                    host = self.rfile.read(ord(self.rfile.read(1))).decode("ascii")
                else:
                    host = str(ipaddress.ip_address(self.rfile.read({1: 4, 4: 16}[kind])))
                port = int.from_bytes(self.rfile.read(2), "big")
                scheme = self.server.scheme
                authority = f"[{host}]" if ":" in host else host
                target = target_url(f"{scheme}://{authority}:{port}")
                configured = settings.http_proxy(scheme, target.hostname)
                proxy = _outbound_proxy(configured) if configured else None
                for address in addresses(target.hostname):
                    timeout = min(7, remaining(deadline))
                    try:
                        peer = (proxy.connect(address, port, timeout)
                                if proxy else socket.create_connection((address, port), timeout=timeout))
                        break
                    except (OSError, ProxyError):
                        continue
                else:
                    return
                with peer:
                    self.wfile.write(b"\x05\x00\x00\x01" + bytes(6))
                    while True:
                        timeout = remaining(deadline)
                        readable = [peer] if isinstance(peer, SSLSocket) and peer.pending() else select([self.request, peer], [], [], timeout)[0]
                        if not readable:
                            return
                        for source in readable:
                            if not (data := source.recv(65_536)):
                                return
                            (peer if source is self.request else self.request).sendall(data)
            except (OSError, ValueError, TypeError, KeyError):
                return

    with ExitStack() as stack:
        endpoints = []
        for scheme in ("http", "https"):
            server = stack.enter_context(ThreadingTCPServer(("127.0.0.1", 0), Tunnel))
            server.scheme = scheme
            server.daemon_threads = True
            Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
            stack.callback(server.shutdown)
            endpoints.append(f"{scheme}=socks5://127.0.0.1:{server.server_address[1]}")
        yield ["--proxy-server=" + ";".join(endpoints), "--proxy-bypass-list=<-loopback>",
               "--force-webrtc-ip-handling-policy=disable_non_proxied_udp"]


def render_url(settings: Settings, db: Database, url: str, *, deadline: float,
               allow_vision: bool = True) -> ParsedLink | None:
    if settings.get("SHORTCUT_RENDERER", "playwright").strip().lower() in {"none", "off", "0"}:
        return None
    chrome = Path(settings.get("SHORTCUT_CHROME_PATH", CHROME)).expanduser()
    if not chrome.is_file():
        return None
    best, png, restricted = None, None, False
    addresses = cache(security.public_addresses)
    try:
        url = target_url(url).geturl()
        settings.data.mkdir(parents=True, exist_ok=True)
        with ExitStack() as gpu_stack:
            try:
                gpu_stack.enter_context(gpu_slot(settings, wait_seconds=0, shared=True))
            except BlockingIOError:
                return ParsedLink(url, "playwright", status="failed", reason="gpu_busy")
            with (settings.data / ".shortcut-browser.lock").open("ab") as lock, ExitStack() as stack:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                args = stack.enter_context(_browser_network(settings, deadline, addresses))
                playwright = stack.enter_context(sync_playwright())
                browser = playwright.chromium.launch(executable_path=str(chrome), headless=True, args=args,
                                                      chromium_sandbox=True, timeout=min(8, remaining(deadline)) * 1000)
                stack.callback(browser.close)
                context = browser.new_context(viewport={"width": 1280, "height": 1800}, service_workers="block")
                stack.callback(context.close)
                context.route("**/*", lambda route: _route(route, addresses))
                page = context.new_page()
                stack.callback(page.close)
                response = None
                with suppress(PlaywrightTimeout):
                    response = page.goto(url, wait_until="domcontentloaded", timeout=min(18, remaining(deadline)) * 1000)
                if response is not None and not response.ok:
                    return None
                with suppress(PlaywrightTimeout):
                    page.wait_for_load_state("networkidle", timeout=min(3.5, remaining(deadline)) * 1000)
                for frame in page.frames:
                    try:
                        target = target_url(frame.url)
                        if target.hostname == "turing.captcha.gtimg.com":
                            restricted = True
                            continue
                        addresses(target.hostname)
                        result = rendered_article(frame, target, timeout=min(1, remaining(deadline)) * 1000)
                    except (ValueError, OSError, PlaywrightError):
                        continue
                    restricted |= result.reason == "access_restricted"
                    rank = (result.status == "parsed", len(result.body))
                    if result.status != "failed" and (best is None or rank > (best.status == "parsed", len(best.body))):
                        best = replace(result, url=page.url)
                if restricted and (best is None or not enough_text(best)):
                    return ParsedLink(page.url, "playwright", status="failed", reason="access_restricted")
                if best is None or not enough_text(best):
                    with suppress(PlaywrightError):
                        png = page.screenshot(timeout=min(3, remaining(deadline)) * 1000)
    except (OSError, FetchError, PlaywrightError):
        pass
    if png:
        try:
            remaining(deadline)
            text, vision, _ = OCR(settings, db).analyze_image(png, allow_vision=allow_vision)
            if has_article_text(reading := merge_ocr_text(text, vision)):
                best = best or ParsedLink(url, "playwright")
                return replace(best, body=merge_ocr_text(best.body, reading), ocr_text=reading, status="parsed", reason="")
        except (OCRUnavailable, OSError, ValueError):
            pass
    return best
