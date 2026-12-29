"""Bilibili Web QR login, secure cookie storage (0600), and WBI signing helpers."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import tempfile
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import parse_qs, quote, urlencode, urlsplit

import httpx
import segno

QR_BASE = "https://passport.bilibili.com/x/passport-login/web/qrcode"
NAV_URL = "https://api.bilibili.com/x/web-interface/nav"
DEFAULT_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
COOKIE_NAMES = ("SESSDATA", "bili_jct", "DedeUserID")
QR_TTL_SEC = 300.0
MAX_QR_ENTRIES = 12
_BVID_RE = re.compile(r"(?<![0-9A-Za-z])BV[0-9A-Za-z]{10}(?![0-9A-Za-z])")
_QR_KEY_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_MIXIN_KEY_ENC_TAB = (
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35,
    27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13,
    37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4,
    22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
)
SCAN_STATES: dict[int, tuple[str, str]] = {
    86101: ("waiting", "请使用手机 B 站 App 扫码登录。"),
    86090: ("scanned", "已扫码，请在手机 B 站 App 中确认登录。"),
    86038: ("expired", "二维码已过期，请重新生成。"),
}


class BilibiliAuthError(RuntimeError):
    """Sanitized Bilibili auth error that never exposes cookie secrets."""


def extract_bvid(*values: object) -> str:
    """Extract the first valid BV ID from candidate strings."""
    for value in values:
        if isinstance(value, str) and (match := _BVID_RE.search(value)):
            return match.group(0)
    return ""


def mixin_key(img_url: str, sub_url: str) -> str:
    """Derive the 32-char WBI mixin key from nav wbi_img URLs."""
    keys = [PurePosixPath(urlsplit(url).path).stem for url in (img_url, sub_url)]
    if any(len(k) != 32 for k in keys):
        return ""
    raw = "".join(keys)
    return "".join(raw[idx] for idx in _MIXIN_KEY_ENC_TAB[:32])


def sign_wbi(params: Mapping[str, Any], key: str, *, timestamp: int | None = None) -> str:
    """Return WBI-signed query string (`...&wts=...&w_rid=...`)."""
    if not key:
        raise ValueError("WBI mixin key must not be empty")
    merged = {**params, "wts": int(time.time()) if timestamp is None else int(timestamp)}
    cleaned = [
        (str(name), re.sub(r"[!'()*]", "", str(value)))
        for name, value in sorted(merged.items(), key=lambda pair: str(pair[0]))
    ]
    query = urlencode(cleaned, quote_via=quote)
    digest = hashlib.md5((query + key).encode("utf-8"), usedforsecurity=False).hexdigest()
    return f"{query}&w_rid={digest}"


def render_qr_svg_data_uri(payload: str) -> str:
    """Encode a QR payload string as a base64 SVG data URI via segno."""
    if not payload:
        raise ValueError("QR payload must not be empty")
    buf = io.BytesIO()
    segno.make(payload).save(buf, kind="svg", xmldecl=False, scale=5, border=2)
    encoded = base64.b64encode(buf.getvalue()).decode("ascii")
    return f"data:image/svg+xml;base64,{encoded}"


def cookie_file_path(data_dir: Path) -> Path:
    """Return the canonical Bilibili cookie JSON path under data_dir/sessions/."""
    return Path(data_dir) / "sessions" / "bilibili_cookies.json"


def load_cookies(data_dir: Path) -> dict[str, str]:
    """Load persisted Bilibili cookies if present; return empty dict on missing/corrupt."""
    path = cookie_file_path(data_dir)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {
        name: val.strip()
        for name in COOKIE_NAMES
        if isinstance((val := raw.get(name)), str) and val.strip()
    }


def save_cookies(data_dir: Path, cookies: Mapping[str, str]) -> Path:
    """Atomically persist Bilibili cookies with 0600 permissions under 0700 dir."""
    path = cookie_file_path(data_dir)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    sanitized = {name: str(cookies.get(name, "")).strip() for name in COOKIE_NAMES}
    payload = json.dumps(sanitized, ensure_ascii=False, separators=(",", ":"))
    fd, tmp_name = tempfile.mkstemp(prefix=".bili_cookies_", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_path.replace(path)
        os.chmod(path, 0o600)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return path


def clear_cookies(data_dir: Path) -> None:
    """Delete persisted Bilibili cookie file if it exists."""
    cookie_file_path(data_dir).unlink(missing_ok=True)


def _extract_qr_data(response: httpx.Response) -> dict[str, Any]:
    payload = response.json()
    if not isinstance(payload, dict) or payload.get("code") != 0 or not isinstance(payload.get("data"), dict):
        raise BilibiliAuthError("Invalid Bilibili QR response")
    return payload["data"]


def _extract_poll_cookies(response: httpx.Response, redirect_url: object) -> dict[str, str]:
    try:
        query = parse_qs(urlsplit(redirect_url).query) if isinstance(redirect_url, str) else {}
    except ValueError:
        query = {}
    jar = {c.name: c.value.strip() for c in response.cookies.jar if c.value}
    return {
        name: jar.get(name) or (query.get(name, [""])[0]).strip()
        for name in COOKIE_NAMES
    }


class BilibiliAuthManager:
    """Manages Bilibili Web QR login, cookie persistence, and status verification."""

    def __init__(
        self,
        data_dir: Path,
        *,
        http_factory: Callable[[], httpx.Client] | None = None,
        timeout: float = 15.0,
        clock_monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._timeout = timeout
        self._monotonic = clock_monotonic
        self._http_factory = http_factory or self._default_client
        self._lock = threading.Lock()
        self._pending: dict[str, dict[str, Any]] = {}

    def _default_client(self) -> httpx.Client:
        return httpx.Client(
            timeout=self._timeout,
            follow_redirects=False,
            headers={"User-Agent": DEFAULT_UA, "Referer": "https://www.bilibili.com/"},
        )

    def _prune_locked(self, now_mono: float) -> None:
        expired = [k for k, v in self._pending.items() if now_mono - v["created_at"] >= QR_TTL_SEC]
        for key in expired:
            self._pending.pop(key, None)

    def _get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        cookies: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        with self._http_factory() as client:
            for name, val in (cookies or {}).items():
                if val:
                    client.cookies.set(name, val, domain="api.bilibili.com")
            resp = client.get(url, params=dict(params) if params else None, follow_redirects=False)
            resp.raise_for_status()
            return resp

    def generate_qr(self, *, mode: str = "login") -> dict[str, Any]:
        """Generate a Bilibili Web login QR code returning an SVG data URI."""
        if mode not in {"login", "import_follows"}:
            raise ValueError("Invalid QR login mode")
        try:
            data = _extract_qr_data(self._get(f"{QR_BASE}/generate"))
        except (httpx.HTTPError, ValueError) as exc:
            raise BilibiliAuthError(f"Failed to generate Bilibili QR ({type(exc).__name__})") from None
        qr_url = data.get("url")
        qr_key = data.get("qrcode_key")
        if (
            not isinstance(qr_url, str)
            or not qr_url.startswith("https://")
            or not urlsplit(qr_url).hostname
            or not isinstance(qr_key, str)
            or not _QR_KEY_RE.fullmatch(qr_key)
        ):
            raise BilibiliAuthError("Invalid Bilibili QR payload")
        svg_uri = render_qr_svg_data_uri(qr_url)
        with self._lock:
            now_mono = self._monotonic()
            self._prune_locked(now_mono)
            if len(self._pending) >= MAX_QR_ENTRIES:
                self._pending.pop(next(iter(self._pending)), None)
            self._pending[qr_key] = {"created_at": now_mono, "mode": mode}
        return {
            "qrcode_key": qr_key,
            "mode": mode,
            "qr_data_uri": svg_uri,
            "expires_in": 180,
        }

    def poll_qr(self, qrcode_key: str) -> dict[str, Any]:
        """Poll a pending QR session; persists 0600 cookies on login confirmation."""
        if not _QR_KEY_RE.fullmatch(qrcode_key):
            raise KeyError("Unknown Bilibili QR key")
        with self._lock:
            self._prune_locked(self._monotonic())
            entry = self._pending.get(qrcode_key)
        if entry is None:
            raise KeyError("Unknown or expired Bilibili QR key")
        try:
            response = self._get(f"{QR_BASE}/poll", params={"qrcode_key": qrcode_key})
            data = _extract_qr_data(response)
        except (httpx.HTTPError, ValueError) as exc:
            raise BilibiliAuthError(f"Failed to poll Bilibili QR ({type(exc).__name__})") from None
        code = data.get("code")
        if type(code) is not int:
            raise BilibiliAuthError("Invalid Bilibili QR status code")
        with self._lock:
            self._prune_locked(self._monotonic())
            if self._pending.get(qrcode_key) is not entry:
                raise KeyError("Unknown or expired Bilibili QR key")
            if code in SCAN_STATES:
                status, message = SCAN_STATES[code]
                if status == "expired":
                    self._pending.pop(qrcode_key, None)
                return {"status": status, "message": message}
            if code != 0:
                raise BilibiliAuthError("Unexpected Bilibili QR status code")
            cookies = _extract_poll_cookies(response, data.get("url"))
            if not cookies.get("SESSDATA"):
                raise BilibiliAuthError("Missing Bilibili session cookie after confirmation")
            self._pending.pop(qrcode_key, None)
            mode = entry["mode"]

        if mode == "import_follows":
            return {"status": "confirmed", "mode": mode, "cookies": cookies}
        save_cookies(self._data_dir, cookies)
        nav = self._fetch_nav(cookies)
        logged_in, uname, mid = nav if nav is not None else (True, "", None)
        return {
            "status": "confirmed",
            "mode": mode,
            "logged_in": logged_in,
            "uname": uname,
            "mid": mid,
        }

    def _fetch_nav(self, cookies: Mapping[str, str]) -> tuple[bool, str, int | None] | None:
        try:
            payload = self._get(NAV_URL, cookies=cookies).json()
        except (httpx.HTTPError, OSError, ValueError):
            return None
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return None
        uname = data.get("uname") if isinstance(data.get("uname"), str) else ""
        mid = data.get("mid") if type(data.get("mid")) is int else None
        return bool(data.get("isLogin")), uname, mid

    def fetch_wbi_key(self, cookies: Mapping[str, str] | None = None) -> str:
        """Fetch current WBI mixin key from Bilibili nav API (empty string on failure)."""
        active = dict(cookies) if cookies is not None else load_cookies(self._data_dir)
        try:
            payload = self._get(NAV_URL, cookies=active).json()
        except (httpx.HTTPError, OSError, ValueError):
            return ""
        data = payload.get("data") if isinstance(payload, dict) else None
        wbi = data.get("wbi_img") if isinstance(data, dict) else None
        if not isinstance(wbi, dict):
            return ""
        try:
            return mixin_key(str(wbi.get("img_url") or ""), str(wbi.get("sub_url") or ""))
        except ValueError:
            return ""

    def status(self) -> dict[str, Any]:
        """Verify stored cookie validity without exposing secret cookie values."""
        cookies = load_cookies(self._data_dir)
        if not cookies.get("SESSDATA"):
            return {
                "configured": False,
                "logged_in": False,
                "uname": "",
                "mid": None,
                "message": "未登录（登录后可解锁字幕与关注动态）",
            }
        nav = self._fetch_nav(cookies)
        if nav is None:
            return {
                "configured": True,
                "logged_in": False,
                "uname": "",
                "mid": None,
                "message": "暂时无法验证 B 站登录状态。",
            }
        logged_in, uname, mid = nav
        message = (f"已登录：{uname}" if uname else "已登录 B 站") if logged_in else "B 站登录已失效，请重新扫码。"
        return {"configured": True, "logged_in": logged_in, "uname": uname, "mid": mid, "message": message}

    def logout(self) -> dict[str, Any]:
        """Remove locally persisted cookies and clear pending QR flows."""
        with self._lock:
            clear_cookies(self._data_dir)
            self._pending.clear()
        return {"configured": False, "logged_in": False, "uname": "", "mid": None}
