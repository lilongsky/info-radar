"""Multi-account Telethon auth helper (QR SVG data URI, phone+2FA, channel sync, 0600 sessions)."""

from __future__ import annotations

import asyncio
import base64
import io
import os
import re
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import segno

from inforadar.contracts.sources import PlatformAccountRecord, TelegramChannelRecord
from inforadar.ports.source_config import SourceConfigStorePort

_ACCOUNT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SESSION_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")
_PHONE_RE = re.compile(r"\+?\d[\d\s\-()]{6,}\d")
_PROXY_SCHEMES = {"socks5": "socks5", "socks5h": "socks5", "socks4": "socks4", "socks4a": "socks4", "http": "http"}
_QR_TTL_SEC, _PHONE_TTL_SEC = 120.0, 300.0

class TelegramAuthError(RuntimeError):
    """Sanitized Telegram auth error guaranteed never to contain phone numbers or session bytes."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def redact_phone(text: str) -> str:
    return _PHONE_RE.sub("[PHONE]", text or "")

def validate_account_id(account_id: str) -> str:
    cleaned = (account_id or "").strip()
    if not _ACCOUNT_ID_RE.fullmatch(cleaned):
        raise ValueError("Invalid Telegram account_id")
    return cleaned

def parse_api_id(raw: str | int) -> int:
    text = str(raw).strip()
    digits = text.lstrip("0")
    if text.isascii() and text.isdecimal() and digits and len(digits) <= 10 and int(digits) <= 2**31 - 1:
        return int(digits)
    raise TelegramAuthError("TG_API_ID must be a positive 32-bit integer")

def parse_proxy_url(proxy_url: str | None) -> tuple[Any, ...] | None:
    raw = (proxy_url or "").strip()
    if not raw:
        return None
    try:
        p = urlsplit(raw)
        scheme = _PROXY_SCHEMES.get(p.scheme.lower())
        if not scheme or not p.hostname or not p.port or p.path not in {"", "/"} or p.query or p.fragment or any(ch.isspace() or ord(ch) < 32 for ch in raw):
            raise ValueError
    except ValueError:
        raise TelegramAuthError("Invalid TG_PROXY_URL") from None
    return (scheme, p.hostname, p.port, True, unquote(p.username) if p.username is not None else None, unquote(p.password) if p.password is not None else None)


def session_path(data_dir: Path, account_id: str = "default", *, session_name: str = "") -> Path:
    """Return a distinct Telethon session path per account strictly under data_dir/sessions/."""
    acct = validate_account_id(account_id)
    cleaned = (session_name or "").strip()
    if cleaned and _SESSION_NAME_RE.fullmatch(cleaned) and ".." not in cleaned:
        fname = cleaned if cleaned.endswith(".session") else f"{cleaned}.session"
    else:
        fname = f"tg_{acct}.session"
    sessions_dir = (Path(data_dir) / "sessions").resolve()
    target = (sessions_dir / fname).resolve()
    if target.parent != sessions_dir:
        raise ValueError("Invalid Telegram session path")
    return target


def ensure_session_permissions(path: Path) -> Path:
    """Ensure sessions dir is 0700 and session file (+ SQLite sidecars) exist with mode 0600."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)
    for suffix in ("-journal", "-wal", "-shm"):
        sidecar = Path(f"{path}{suffix}")
        if sidecar.exists():
            os.chmod(sidecar, 0o600)
    return path


def render_qr_svg_data_uri(payload: str) -> str:
    if not payload:
        raise ValueError("QR payload must not be empty")
    buf = io.BytesIO()
    segno.make(payload).save(buf, kind="svg", xmldecl=False, scale=5, border=2)
    return f"data:image/svg+xml;base64,{base64.b64encode(buf.getvalue()).decode('ascii')}"


def _sanitize_user_profile(user: Any) -> dict[str, str]:
    name = " ".join(p for p in (getattr(user, "first_name", "") or "", getattr(user, "last_name", "") or "") if p).strip()
    username = str(getattr(user, "username", "") or "").strip()
    phone = str(getattr(user, "phone", "") or "").lstrip("+")
    if phone:
        name = name.replace(f"+{phone}", "[PHONE]").replace(phone, "[PHONE]")
        username = username.replace(phone, "")
    return {"external_user_id": str(getattr(user, "id", "") or ""), "display_name": redact_phone(name), "username": redact_phone(username)}


def _peer_metadata(entity: Any) -> dict[str, str] | None:
    cls_name, raw_id = type(entity).__name__, getattr(entity, "id", None)
    if cls_name in {"Chat", "ChatForbidden"}:
        kind, is_chan = "group", False
    elif cls_name in {"Channel", "ChannelForbidden"}:
        kind, is_chan = ("group" if (getattr(entity, "megagroup", False) or getattr(entity, "gigagroup", False)) else "channel"), True
    else:
        return None
    if not isinstance(raw_id, int) or raw_id <= 0:
        return None
    try:
        from telethon import types, utils
        cid = str(utils.get_peer_id(entity))
    except Exception:
        try:
            from telethon import types, utils
            cid = str(utils.get_peer_id(types.PeerChannel(raw_id) if is_chan else types.PeerChat(raw_id)))
        except Exception:
            cid = f"-100{raw_id}" if is_chan else f"-{raw_id}"
    return {"channel_id": cid, "title": str(getattr(entity, "title", None) or cid)[:250], "username": str(getattr(entity, "username", None) or ""), "kind": kind}


@dataclass
class _PendingAuth:
    account_id: str
    method: str
    client: Any = field(repr=False)
    expires_at: float
    phone: str = field(default="", repr=False)
    phone_code_hash: str = field(default="", repr=False)
    qr_login: Any = field(default=None, repr=False)
    wait_task: asyncio.Task[Any] | None = field(default=None, repr=False)
    needs_password: bool = False


class TelegramAuthManager:
    """Multi-account Telethon login, session cleanup, and dialog-to-channel sync manager."""

    def __init__(
        self, store: SourceConfigStorePort, *, data_dir: Path,
        api_id: str | int | None = None, api_hash: str | None = None, proxy_url: str | None = None,
        client_factory: Callable[..., Any] | None = None, clock_monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._store, self._data_dir = store, Path(data_dir)
        self._api_id_raw = api_id if api_id is not None else os.environ.get("TG_API_ID", "")
        self._api_hash = (api_hash if api_hash is not None else os.environ.get("TG_API_HASH", "")).strip()
        self._proxy_url = proxy_url if proxy_url is not None else os.environ.get("TG_PROXY_URL", "")
        self._client_factory = client_factory
        self._monotonic = clock_monotonic
        self._flows: dict[str, _PendingAuth] = {}

    def _default_client(self, sess_path: Path, api_id: int, api_hash: str, proxy: tuple[Any, ...] | None, *, receive_updates: bool) -> Any:
        from telethon import TelegramClient
        return TelegramClient(
            str(sess_path), api_id, api_hash, proxy=proxy, receive_updates=receive_updates,
            device_model="Mac mini", system_version="macOS 15", app_version="1.0.0",
            timeout=15, connection_retries=2, flood_sleep_threshold=0,
        )

    def _account_session_path(self, account_id: str) -> Path:
        acct = validate_account_id(account_id)
        existing = self._store.get_platform_account(acct)
        sname = existing.session_name if existing and existing.session_name else ""
        return session_path(self._data_dir, acct, session_name=sname)

    def _build_client(self, account_id: str, *, receive_updates: bool = False) -> Any:
        if not self._api_id_raw or not self._api_hash:
            raise TelegramAuthError("TG_API_ID and TG_API_HASH must be configured")
        api_id, proxy = parse_api_id(self._api_id_raw), parse_proxy_url(self._proxy_url)
        sess = ensure_session_permissions(self._account_session_path(account_id))
        if self._client_factory is not None:
            return self._client_factory(sess, api_id, self._api_hash, proxy)
        return self._default_client(sess, api_id, self._api_hash, proxy, receive_updates=receive_updates)

    def _save_account_profile(self, account_id: str, user: Any, *, label: str = "") -> PlatformAccountRecord:
        profile, existing, now_iso = _sanitize_user_profile(user), self._store.get_platform_account(account_id), _now_iso()
        sname = self._account_session_path(account_id).name
        return self._store.upsert_platform_account(PlatformAccountRecord(
            account_id=account_id, platform="telegram", label=label or (existing.label if existing else account_id),
            session_name=sname, external_user_id=profile["external_user_id"],
            display_name=profile["display_name"], username=profile["username"],
            enabled=existing.enabled if existing else True, meta_json=dict(existing.meta_json) if existing else {},
            created_at=existing.created_at if existing and existing.created_at else now_iso, updated_at=now_iso,
        ))

    def delete_account_session(self, account: PlatformAccountRecord | str) -> bool:
        """Delete an account's session file and SQLite sidecars strictly inside data_dir/sessions/."""
        if isinstance(account, PlatformAccountRecord):
            acct_id, sname = validate_account_id(account.account_id), account.session_name
        else:
            acct_id = validate_account_id(account)
            existing = self._store.get_platform_account(acct_id)
            sname = existing.session_name if existing else ""
        for k, flow in list(self._flows.items()):
            if flow.account_id == acct_id:
                if flow.wait_task and not flow.wait_task.done():
                    flow.wait_task.cancel()
                self._flows.pop(k, None)
        target = session_path(self._data_dir, acct_id, session_name=sname)
        removed = False
        for path in (target, *(Path(f"{target}{suf}") for suf in ("-journal", "-wal", "-shm"))):
            if path.exists():
                path.unlink(missing_ok=True)
                removed = True
        return removed

    def set_account_enabled(self, account_id: str, enabled: bool) -> PlatformAccountRecord | None:
        acct = validate_account_id(account_id)
        existing = self._store.get_platform_account(acct)
        if existing is None or existing.platform != "telegram":
            return None
        return self._store.upsert_platform_account(existing.model_copy(update={"enabled": bool(enabled), "updated_at": _now_iso()}))

    def list_accounts(self) -> list[PlatformAccountRecord]:
        return list(self._store.list_platform_accounts(platform="telegram"))

    async def _finalize(self, auth_key: str, flow: _PendingAuth, user: Any) -> dict[str, Any]:
        self._flows.pop(auth_key, None)
        ensure_session_permissions(self._account_session_path(flow.account_id))
        acct = self._save_account_profile(flow.account_id, user)
        await flow.client.disconnect()
        return {"status": "confirmed", "account_id": acct.account_id, "username": acct.username, "display_name": acct.display_name}

    async def _abort_flow(self, auth_key: str, flow: _PendingAuth) -> None:
        self._flows.pop(auth_key, None)
        if flow.wait_task and not flow.wait_task.done():
            flow.wait_task.cancel()
        await flow.client.disconnect()

    async def start_qr_login(self, account_id: str = "default") -> dict[str, Any]:
        acct = validate_account_id(account_id)
        # Telethon 1.46 requires receive_updates=True to receive LoginToken push confirmations.
        client = self._build_client(acct, receive_updates=True)
        await client.connect()
        try:
            qr = await client.qr_login()
        except Exception as exc:
            await client.disconnect()
            raise TelegramAuthError(redact_phone(f"QR login init failed ({type(exc).__name__})")) from None
        key = secrets.token_urlsafe(24)
        wait_task = asyncio.create_task(qr.wait(timeout=_QR_TTL_SEC))
        self._flows[key] = _PendingAuth(account_id=acct, method="qr", client=client, expires_at=self._monotonic() + _QR_TTL_SEC, qr_login=qr, wait_task=wait_task)
        return {"auth_key": key, "account_id": acct, "status": "waiting", "qr_data_uri": render_qr_svg_data_uri(str(qr.url)), "expires_in": int(_QR_TTL_SEC)}

    async def poll_qr_login(self, auth_key: str, *, wait_timeout: float = 0.25) -> dict[str, Any]:
        flow = self._flows.get(auth_key)
        if flow is None or flow.method != "qr" or self._monotonic() >= flow.expires_at:
            if flow is not None:
                await self._abort_flow(auth_key, flow)
            return {"status": "expired"}
        if flow.needs_password:
            return {"status": "password_required", "auth_key": auth_key}
        task = flow.wait_task
        if task is None:
            task = asyncio.create_task(flow.qr_login.wait(timeout=max(1.0, flow.expires_at - self._monotonic())))
            flow.wait_task = task
        if not task.done():
            await asyncio.wait({task}, timeout=wait_timeout)
        if not task.done():
            return {"status": "waiting", "auth_key": auth_key}
        try:
            user = task.result()
        except TimeoutError:
            await self._abort_flow(auth_key, flow)
            return {"status": "expired"}
        except Exception as exc:
            if type(exc).__name__ == "SessionPasswordNeededError":
                flow.needs_password = True
                return {"status": "password_required", "auth_key": auth_key}
            await self._abort_flow(auth_key, flow)
            raise TelegramAuthError(redact_phone(f"QR login failed ({type(exc).__name__})")) from None
        return await self._finalize(auth_key, flow, user)

    async def start_phone_login(self, phone: str, account_id: str = "default") -> dict[str, Any]:
        acct, cleaned_phone = validate_account_id(account_id), (phone or "").strip()
        if not cleaned_phone:
            raise TelegramAuthError("Phone number is required")
        client = self._build_client(acct, receive_updates=False)
        await client.connect()
        try:
            sent = await client.send_code_request(cleaned_phone)
        except Exception as exc:
            await client.disconnect()
            raise TelegramAuthError(redact_phone(f"Phone code request failed ({type(exc).__name__})")) from None
        key = secrets.token_urlsafe(24)
        self._flows[key] = _PendingAuth(account_id=acct, method="phone", client=client, expires_at=self._monotonic() + _PHONE_TTL_SEC, phone=cleaned_phone, phone_code_hash=str(getattr(sent, "phone_code_hash", "")))
        return {"auth_key": key, "account_id": acct, "status": "code_sent", "expires_in": int(_PHONE_TTL_SEC)}

    async def submit_code(self, auth_key: str, code: str, *, password: str = "") -> dict[str, Any]:
        flow = self._flows.get(auth_key)
        if flow is None or flow.method != "phone" or self._monotonic() >= flow.expires_at:
            self._flows.pop(auth_key, None)
            return {"status": "expired"}
        try:
            user = await flow.client.sign_in(phone=flow.phone, code=code.strip(), phone_code_hash=flow.phone_code_hash)
        except Exception as exc:
            if type(exc).__name__ == "SessionPasswordNeededError":
                return await self.submit_password(auth_key, password) if password else (setattr(flow, "needs_password", True) or {"status": "password_required", "auth_key": auth_key})
            raise TelegramAuthError(redact_phone(f"Code verification failed ({type(exc).__name__})")) from None
        return await self._finalize(auth_key, flow, user)

    async def submit_password(self, auth_key: str, password: str) -> dict[str, Any]:
        flow = self._flows.get(auth_key)
        if flow is None or self._monotonic() >= flow.expires_at:
            self._flows.pop(auth_key, None)
            return {"status": "expired"}
        try:
            user = await flow.client.sign_in(password=password)
        except Exception as exc:
            raise TelegramAuthError(redact_phone(f"2FA sign-in failed ({type(exc).__name__})")) from None
        return await self._finalize(auth_key, flow, user)

    async def sync_channels(self, account_id: str = "default", *, limit: int = 500) -> list[TelegramChannelRecord]:
        acct = validate_account_id(account_id)
        existing_map = {c.channel_id: c for c in self._store.list_telegram_channels(account_id=acct, enabled_only=False)}
        client = self._build_client(acct, receive_updates=False)
        await client.connect()
        try:
            dialogs = await client.get_dialogs(limit=limit)
        finally:
            await client.disconnect()
        now_iso, synced = _now_iso(), []
        for dialog in dialogs:
            meta = _peer_metadata(getattr(dialog, "entity", dialog))
            if meta is None:
                continue
            prev = existing_map.get(meta["channel_id"])
            synced.append(self._store.upsert_telegram_channel(TelegramChannelRecord(
                account_id=acct, channel_id=meta["channel_id"], title=meta["title"], username=meta["username"],
                kind=meta["kind"], enabled=prev.enabled if prev else False,
                expected_interval_hours=prev.expected_interval_hours if prev else 12.0,
                sync_media=prev.sync_media if prev else True, media_mode=prev.media_mode if prev else "on_demand",
                updated_at=now_iso,
            )))
        return synced
