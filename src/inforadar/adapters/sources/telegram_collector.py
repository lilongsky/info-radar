"""Multi-account read-only Telethon collector enforcing V2 tightened TG chat-only burst grouping."""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from inforadar.adapters.sources.telegram_auth import (
    TelegramAuthError, ensure_session_permissions, parse_api_id,
    parse_proxy_url, redact_phone, session_path, validate_account_id,
)
from inforadar.adapters.sources.telegram_pacing import (
    TelegramPacingConfig, compute_fetch_limit, is_flood_wait,
    load_pacing_config, passes_initial_lookback, rotate_channels, rr_cursor_key, save_pacing_config,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.sources import TelegramChannelRecord
from inforadar.ports.source_config import SourceConfigStorePort

TG_SOURCE, BURST_MAX_GAP_MS = "tg_group", 10 * 60 * 1000
BURST_MAX_ITEM_CHARS, BURST_MAX_TOTAL_CHARS = 160, 1200
_TG_HEADLINE_MARKERS = ("#", "【", "「", "⚡", "✖️", "📰", "网友投稿")
_URL_RE = re.compile(r"(?:https?://|www\.|t\.me/)", re.IGNORECASE)
_URL_ENTITY_NAMES = frozenset({"MessageEntityUrl", "MessageEntityTextUrl"})
_NUMBERED_LIST_RE = re.compile(r"^\s*(?:\d+[.、)）]|[一二三四五六七八九十]+[、.])", re.MULTILINE)


@dataclass(frozen=True, slots=True)
class TelegramCollectResult:
    """CollectResult-compatible outcome with deferred cursor updates."""
    source: str = "telegram"
    artifacts: tuple[ArtifactEnvelope, ...] = ()
    fetched_count: int = 0
    errors: tuple[str, ...] = ()
    meta: dict[str, Any] = field(default_factory=dict)
    cursor_updates: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RawTelegramMessage:
    """Normalized read-only Telegram message snapshot."""
    account_id: str
    channel_id: str
    channel_kind: str  # "group" | "channel"
    msg_id: int
    sender_id: str
    sender_name: str
    text: str
    posted_ms: int | None
    url: str | None = None
    reply_to_msg_id: int | None = None
    is_broadcast: bool = False
    has_url_entity: bool = False


def _now_ms() -> int: return int(time.time() * 1000)
def cursor_key(account_id: str, channel_id: str) -> str: return f"tg:{account_id}:{channel_id}:last_msg_id"


def _compute_uid(channel: str, native_id: str, body: ArtifactBody) -> str:
    """Match V1 bridge canonical digest/UID formula exactly to avoid duplicate revisions."""
    payload = {
        "title": body.title or "", "text": body.text, "author": body.author or "",
        "url": body.url or "", "canonical_url": body.canonical_url or "",
        "quote_text": body.quote_text or "", "subtitles": list(body.subtitles),
        "hot_comments": [{"id": c.comment_id, "author": c.author, "text": c.text, "likes": c.likes} for c in body.hot_comments],
        "danmaku": list(body.danmaku), "ocr_texts": list(body.ocr_texts),
    }
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    return hashlib.sha256(f"{TG_SOURCE}\0{channel}\0{native_id}\0{digest}".encode("utf-8")).hexdigest()[:32]


def is_burst_candidate(msg: RawTelegramMessage) -> bool:
    """Enforce V2 tightened TG chat-only burst eligibility rules (incl. hidden URL entities)."""
    if msg.is_broadcast or msg.channel_kind.strip().lower() in {"channel", "broadcast"} or msg.has_url_entity:
        return False
    if msg.posted_ms is None or not msg.sender_id.strip():
        return False
    text = (msg.text or "").strip()
    if not text or len(text) > BURST_MAX_ITEM_CHARS or "\n\n" in text or text.count("\n") > 1:
        return False
    return not (_URL_RE.search(text) or any(m in text for m in _TG_HEADLINE_MARKERS) or _NUMBERED_LIST_RE.search(text))


def _format_burst_line(msg: RawTelegramMessage) -> str:
    stamp = datetime.fromtimestamp(msg.posted_ms / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M") if msg.posted_ms is not None else "--:--"
    return f"[{stamp} {(msg.sender_name or msg.sender_id or 'anon').strip()}] {(msg.text or '').strip()}"


def _to_envelope(group: Sequence[RawTelegramMessage], known_ms: int) -> ArtifactEnvelope:
    first, last = group[0], group[-1]
    scope = ArtifactScope.PUBLIC if first.channel_kind.strip().lower() == "channel" else ArtifactScope.PRIVATE
    author = (first.sender_name or first.sender_id or "").strip() or None
    if len(group) == 1:
        native_id, text = str(first.msg_id), (first.text or "").strip()
        reply_to, posted_ms = (str(first.reply_to_msg_id) if first.reply_to_msg_id else None), first.posted_ms
    else:
        native_id = f"burst:{first.channel_id}:{first.msg_id}:{last.msg_id}"
        text = "\n".join(_format_burst_line(m) for m in group)
        posted = [m.posted_ms for m in group if m.posted_ms is not None]
        reply_to, posted_ms = None, (min(posted) if posted else None)
    body = ArtifactBody(text=text, author=author, url=first.url, canonical_url=first.url, reply_to_native_id=reply_to, channel_kind=first.channel_kind)
    return ArtifactEnvelope(
        uid=_compute_uid(first.channel_id, native_id, body), source=TG_SOURCE, channel=first.channel_id,
        native_id=native_id, rev=1, posted_ms=posted_ms, received_ms=known_ms, known_ms=known_ms,
        scope=scope, storage=StorageTier.HOT, fmt=1, body=body,
    )


def group_tg_bursts(
    messages: Sequence[RawTelegramMessage], *, known_ms: int | None = None,
    max_gap_ms: int = BURST_MAX_GAP_MS, max_total_chars: int = BURST_MAX_TOTAL_CHARS,
) -> list[ArtifactEnvelope]:
    """Group consecutive eligible group-chat messages from the same sender bounded by burst_start_ts."""
    now_ms = _now_ms() if known_ms is None else known_ms
    slots: list[list[RawTelegramMessage]] = []
    active: list[RawTelegramMessage] | None = None
    active_chars = 0
    for msg in sorted(messages, key=lambda m: (m.channel_id, m.msg_id)):
        if not is_burst_candidate(msg):
            active, active_chars = None, 0
            slots.append([msg])
            continue
        line_len = len(_format_burst_line(msg))
        if (
            active is None or active[0].channel_id != msg.channel_id or active[0].account_id != msg.account_id
            or active[0].sender_id != msg.sender_id or active[0].posted_ms is None or msg.posted_ms is None
            or abs(msg.posted_ms - active[0].posted_ms) > max_gap_ms or active_chars + 1 + line_len > max_total_chars
        ):
            active, active_chars = [msg], line_len
            slots.append(active)
        else:
            active.append(msg)
            active_chars += 1 + line_len
    return [_to_envelope(slot, now_ms) for slot in slots]


def _extract_sender(msg: Any) -> tuple[str, str]:
    sender = getattr(msg, "sender", None)
    sid = getattr(msg, "sender_id", None)
    if sid is None and sender is not None:
        sid = getattr(sender, "id", None)
    name = ""
    if sender is not None:
        name = " ".join(p for p in (getattr(sender, "first_name", "") or "", getattr(sender, "last_name", "") or "") if p).strip()
        name = name or str(getattr(sender, "title", "") or getattr(sender, "username", "") or "")
    return (str(sid) if sid is not None else ""), redact_phone(name)


def _message_url(channel: TelegramChannelRecord, msg_id: int) -> str | None:
    if channel.username:
        return f"https://t.me/{channel.username}/{msg_id}"
    if re.fullmatch(r"-?\d+", channel.channel_id):
        try:
            from telethon import utils
            real_id, peer_cls = utils.resolve_id(int(channel.channel_id))
            if peer_cls.__name__ == "PeerChannel": return f"https://t.me/c/{real_id}/{msg_id}"
        except Exception: return None
    return None


def _resolve_peer_arg(channel_id: str) -> str | int | Any:
    if not re.fullmatch(r"-?\d+", channel_id):
        return channel_id
    num = int(channel_id)
    try:
        from telethon import utils
        real_id, peer_cls = utils.resolve_id(num)
        return peer_cls(real_id)
    except Exception:
        return num


def _has_url_entities(msg: Any) -> bool:
    return any(type(ent).__name__ in _URL_ENTITY_NAMES for ent in getattr(msg, "entities", None) or ())


def _normalize_telethon_message(account_id: str, channel: TelegramChannelRecord, msg: Any) -> RawTelegramMessage | None:
    msg_id = getattr(msg, "id", None)
    raw_text = str(getattr(msg, "message", None) or getattr(msg, "text", None) or "").strip()
    if not isinstance(msg_id, int) or msg_id <= 0 or not raw_text:
        return None
    dt = getattr(msg, "date", None)
    posted_ms = int((dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).timestamp() * 1000) if isinstance(dt, datetime) else None
    sender_id, sender_name = _extract_sender(msg)
    reply_msg_id = getattr(getattr(msg, "reply_to", None), "reply_to_msg_id", None)
    return RawTelegramMessage(
        account_id=account_id, channel_id=channel.channel_id, channel_kind=channel.kind,
        msg_id=msg_id, sender_id=sender_id, sender_name=sender_name, text=raw_text,
        posted_ms=posted_ms, url=_message_url(channel, msg_id),
        reply_to_msg_id=int(reply_msg_id) if isinstance(reply_msg_id, int) else None,
        is_broadcast=channel.kind.lower() == "channel" or bool(getattr(msg, "post", False)),
        has_url_entity=_has_url_entities(msg),
    )


class TelegramCollector:
    """Multi-account read-only Telethon collector emitting V2 ArtifactEnvelopes and deferred cursors."""

    source_name = "telegram"

    def __init__(
        self, store: SourceConfigStorePort, *, data_dir: Path,
        api_id: str | int | None = None, api_hash: str | None = None, proxy_url: str | None = None,
        client_factory: Callable[[Path, int, str, tuple[Any, ...] | None], Any] | None = None,
    ) -> None:
        self._store, self._data_dir = store, Path(data_dir)
        self._api_id_raw = api_id if api_id is not None else os.environ.get("TG_API_ID", "")
        self._api_hash = (api_hash if api_hash is not None else os.environ.get("TG_API_HASH", "")).strip()
        self._proxy_url = proxy_url if proxy_url is not None else os.environ.get("TG_PROXY_URL", "")
        self._client_factory = client_factory or self._default_client_factory

    @staticmethod
    def _default_client_factory(sess_path: Path, api_id: int, api_hash: str, proxy: tuple[Any, ...] | None) -> Any:
        from telethon import TelegramClient
        return TelegramClient(
            str(sess_path), api_id, api_hash, proxy=proxy, receive_updates=False,
            device_model="Mac mini", system_version="macOS 15", app_version="1.0.0",
            timeout=15, connection_retries=2, flood_sleep_threshold=0,
        )

    def _is_blacklisted(self, channel: TelegramChannelRecord) -> bool:
        return any(
            self._store.is_channel_blacklisted(src, cid)
            for src in (TG_SOURCE, "telegram")
            for cid in ((channel.channel_id, channel.username) if channel.username else (channel.channel_id,))
        )

    def _build_client(self, account_id: str) -> Any:
        acct = validate_account_id(account_id)
        if not self._api_id_raw or not self._api_hash:
            raise TelegramAuthError("TG_API_ID and TG_API_HASH must be configured")
        acct_rec = self._store.get_platform_account(acct)
        sname = acct_rec.session_name if acct_rec and acct_rec.session_name else ""
        sess = ensure_session_permissions(session_path(self._data_dir, acct, session_name=sname))
        return self._client_factory(sess, parse_api_id(self._api_id_raw), self._api_hash, parse_proxy_url(self._proxy_url))

    async def _fetch_channel(
        self, client: Any, acct: str, ch: TelegramChannelRecord, *, sem: asyncio.Semaphore,
        abort: asyncio.Event, fetch_limit: int, min_id: int, known_ms: int, pacing: TelegramPacingConfig,
    ) -> tuple[str, int, int, list[RawTelegramMessage], str | None, bool]:
        if abort.is_set() or fetch_limit <= 0:
            return ch.channel_id, min_id, min_id, [], None, False
        async with sem:
            if abort.is_set():
                return ch.channel_id, min_id, min_id, [], None, False
            try:
                raw_msgs = await client.get_messages(_resolve_peer_arg(ch.channel_id), limit=max(1, fetch_limit), min_id=min_id, reverse=(min_id > 0))
            except Exception as exc:
                if is_flood_wait(exc):
                    abort.set()
                return ch.channel_id, min_id, min_id, [], f"{acct}:{ch.channel_id}:{type(exc).__name__}", True
        parsed, max_id, cutoff_ms = [], min_id, pacing.initial_lookback_ms
        for m in sorted((m for m in (raw_msgs or []) if isinstance(getattr(m, "id", None), int)), key=lambda m: m.id):
            if m.id <= min_id:
                continue
            max_id = max(max_id, m.id)
            norm = _normalize_telethon_message(acct, ch, m)
            if norm is None or (min_id == 0 and not passes_initial_lookback(norm.posted_ms, known_ms=known_ms, lookback_ms=cutoff_ms)):
                continue
            parsed.append(norm)
        return ch.channel_id, min_id, max_id, parsed, None, True

    async def collect_account(
        self, account_id: str, *, limit_per_channel: int | None = None, remaining_budget: int | None = None,
        cursor_updates: dict[str, str] | None = None, errors: list[str] | None = None,
    ) -> list[ArtifactEnvelope]:
        """Collect new messages with round-robin order, bounded concurrency, and FloodWait stop."""
        acct, pacing = validate_account_id(account_id), load_pacing_config(self._store)
        eff_limit = pacing.limit_per_channel if limit_per_channel is None else max(1, limit_per_channel)
        enabled = [c for c in self._store.list_telegram_channels(account_id=acct, enabled_only=True) if not self._is_blacklisted(c)]
        channels = rotate_channels(enabled, self._store.get_collector_kv(rr_cursor_key(acct)))
        if pacing.channels_per_run > 0: channels = channels[:pacing.channels_per_run]
        if not channels:
            return []
        known_ms, envelopes = _now_ms(), []
        sem, abort = asyncio.Semaphore(pacing.channel_concurrency), asyncio.Event()
        client = self._build_client(acct)
        await client.connect()
        try:
            tasks = []
            for ch in channels:
                raw_cursor = self._store.get_collector_kv(cursor_key(acct, ch.channel_id))
                min_id = int(raw_cursor) if raw_cursor and raw_cursor.isdigit() else 0
                flim = compute_fetch_limit(min_id=min_id, default_limit=eff_limit, pacing=pacing, remaining_budget=remaining_budget)
                tasks.append(self._fetch_channel(client, acct, ch, sem=sem, abort=abort, fetch_limit=flim, min_id=min_id, known_ms=known_ms, pacing=pacing))
            last_scanned: str | None = None
            for cid, min_id, max_id, parsed, err, attempted in await asyncio.gather(*tasks):
                if attempted:
                    last_scanned = cid
                if err is not None:
                    if errors is not None: errors.append(err)
                    continue
                if remaining_budget is not None and len(envelopes) >= remaining_budget:
                    continue
                if parsed:
                    batch = group_tg_bursts(parsed, known_ms=known_ms)
                    envelopes.extend(batch[:max(0, remaining_budget - len(envelopes))] if remaining_budget is not None else batch)
                if cursor_updates is not None and max_id > min_id:
                    cursor_updates[cursor_key(acct, cid)] = str(max_id)
            if cursor_updates is not None and last_scanned is not None:
                cursor_updates[rr_cursor_key(acct)] = last_scanned
        finally:
            await client.disconnect()
        return envelopes

    def get_pacing_config(self) -> TelegramPacingConfig: return load_pacing_config(self._store)
    def save_pacing_config(self, payload: dict[str, Any]) -> TelegramPacingConfig: return save_pacing_config(self._store, payload)

    async def collect_all_with_cursors(self, *, limit: int = 200) -> TelegramCollectResult:
        pacing = load_pacing_config(self._store)
        accounts = list(self._store.list_platform_accounts(platform="telegram", enabled_only=True))
        if not accounts or limit <= 0:
            return TelegramCollectResult(source="telegram")
        per_acct = limit if len(accounts) == 1 else max(1, limit // len(accounts))

        async def _run_one(acct_id: str) -> tuple[list[ArtifactEnvelope], dict[str, str], list[str]]:
            ac, ae = {}, []
            try:
                envs = await self.collect_account(acct_id, limit_per_channel=min(per_acct, pacing.limit_per_channel), remaining_budget=per_acct, cursor_updates=ac, errors=ae)
                return envs, ac, ae
            except Exception as exc:
                ae.append(f"{acct_id}:{type(exc).__name__}")
                return [], ac, ae

        out, errors, cursors = [], [], {}
        for envs, ac, ae in await asyncio.gather(*(_run_one(a.account_id) for a in accounts)):
            out.extend(envs); cursors.update(ac); errors.extend(ae)
        return TelegramCollectResult(source="telegram", artifacts=tuple(out), fetched_count=len(out), errors=tuple(errors), cursor_updates=cursors)

    def _run_sync(self, coro: Any) -> Any:
        try: asyncio.get_running_loop()
        except RuntimeError: return asyncio.run(coro)
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(asyncio.run, coro).result()

    def collect(self, *, limit: int = 200) -> TelegramCollectResult:
        """Synchronous NativeCollectorProtocol entrypoint with deferred cursor updates."""
        return self._run_sync(self.collect_all_with_cursors(limit=limit))
