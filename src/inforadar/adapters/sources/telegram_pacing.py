"""Telegram collection pacing: initial lookback, round-robin rotation, and FloodWait detection."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar

T = TypeVar("T")

_HOUR_MS = 3_600_000
TG_CONFIG_KV_KEY = "telegram:config"


def _env_int(name: str, default: int, *, min_value: int = 1) -> int:
    raw = os.environ.get(name, "")
    if not raw.strip():
        return default
    try:
        return max(min_value, int(raw))
    except ValueError:
        return default


def _clamp_int(val: Any, lo: int, hi: int, name: str) -> int:
    if isinstance(val, bool):
        raise ValueError(f"{name} must be an integer")
    try:
        return max(lo, min(hi, int(val)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be an integer") from exc


@dataclass(frozen=True, slots=True)
class TelegramPacingConfig:
    """Resolved per-run pacing limits read from collector_kv over environment defaults."""

    initial_limit_per_channel: int
    initial_lookback_hours: int
    limit_per_channel: int
    channel_concurrency: int
    channels_per_run: int = 0

    @property
    def initial_lookback_ms(self) -> int:
        return self.initial_lookback_hours * _HOUR_MS

    def to_dict(self) -> dict[str, int]:
        return {
            "initial_limit_per_channel": self.initial_limit_per_channel,
            "initial_lookback_hours": self.initial_lookback_hours,
            "limit_per_channel": self.limit_per_channel,
            "channel_concurrency": self.channel_concurrency,
            "channels_per_run": self.channels_per_run,
        }


def load_pacing_config(store: Any = None) -> TelegramPacingConfig:
    """Merge persisted `telegram:config` KV overrides over os.environ defaults."""
    base = TelegramPacingConfig(
        initial_limit_per_channel=_env_int("TG_INITIAL_LIMIT_PER_CHANNEL", 20),
        initial_lookback_hours=_env_int("TG_INITIAL_LOOKBACK_HOURS", 48, min_value=0),
        limit_per_channel=_env_int("TG_LIMIT_PER_CHANNEL", 30),
        channel_concurrency=_env_int("TG_CHANNEL_CONCURRENCY", 3),
        channels_per_run=_env_int("TG_CHANNELS_PER_RUN", 0, min_value=0),
    )
    getter = getattr(store, "get_collector_kv", None)
    if not callable(getter):
        return base
    raw = getter(TG_CONFIG_KV_KEY)
    if not raw:
        return base
    try:
        data = json.loads(raw)
        if not isinstance(data, Mapping):
            return base
        return _merge_pacing(base, data)
    except (ValueError, TypeError):
        return base


def _merge_pacing(base: TelegramPacingConfig, payload: Mapping[str, Any]) -> TelegramPacingConfig:
    return TelegramPacingConfig(
        initial_limit_per_channel=_clamp_int(payload["initial_limit_per_channel"], 1, 200, "initial_limit_per_channel") if "initial_limit_per_channel" in payload else base.initial_limit_per_channel,
        initial_lookback_hours=_clamp_int(payload["initial_lookback_hours"], 0, 720, "initial_lookback_hours") if "initial_lookback_hours" in payload else base.initial_lookback_hours,
        limit_per_channel=_clamp_int(payload["limit_per_channel"], 1, 200, "limit_per_channel") if "limit_per_channel" in payload else base.limit_per_channel,
        channel_concurrency=_clamp_int(payload["channel_concurrency"], 1, 10, "channel_concurrency") if "channel_concurrency" in payload else base.channel_concurrency,
        channels_per_run=_clamp_int(payload["channels_per_run"], 0, 500, "channels_per_run") if "channels_per_run" in payload else base.channels_per_run,
    )


def save_pacing_config(store: Any, payload: Mapping[str, Any]) -> TelegramPacingConfig:
    """Validate and persist Telegram pacing config to `collector_kv`."""
    updated = _merge_pacing(load_pacing_config(store), payload)
    store.set_collector_kv(TG_CONFIG_KV_KEY, json.dumps(updated.to_dict(), ensure_ascii=False))
    return updated


def rr_cursor_key(account_id: str) -> str:
    """Collector KV key storing last scanned channel_id for round-robin rotation."""
    return f"tg:{account_id}:rr_cursor"


def rotate_channels(
    channels: Sequence[T],
    last_channel_id: str | None,
    *,
    channel_id_fn=lambda c: c.channel_id,
) -> list[T]:
    """Rotate channels list to start immediately after last_channel_id."""
    items = list(channels)
    if not items or not last_channel_id:
        return items
    for idx, ch in enumerate(items):
        if channel_id_fn(ch) == last_channel_id:
            return items[idx + 1:] + items[:idx + 1]
    return items


def is_flood_wait(exc: BaseException) -> bool:
    """Return True when an exception indicates a Telegram FloodWait rate limit."""
    return "FloodWait" in type(exc).__name__ or hasattr(exc, "seconds")


def compute_fetch_limit(
    *,
    min_id: int,
    default_limit: int,
    pacing: TelegramPacingConfig,
    remaining_budget: int | None = None,
) -> int:
    """Compute message fetch limit for a single channel given min_id and budgets."""
    cap = pacing.initial_limit_per_channel if min_id == 0 else default_limit
    if remaining_budget is not None:
        cap = min(cap, max(0, remaining_budget))
    return cap


def passes_initial_lookback(posted_ms: int | None, *, known_ms: int, lookback_ms: int) -> bool:
    """Return True when a min_id==0 message falls inside the initial lookback window."""
    if posted_ms is None:
        return False
    return posted_ms >= known_ms - lookback_ms
