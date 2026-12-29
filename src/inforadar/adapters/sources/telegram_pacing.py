"""Telegram collection pacing: initial lookback, round-robin rotation, and FloodWait detection."""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TypeVar

T = TypeVar("T")

_HOUR_MS = 3_600_000


def _env_int(name: str, default: int, *, min_value: int = 1) -> int:
    raw = os.environ.get(name, "")
    if not raw.strip():
        return default
    try:
        return max(min_value, int(raw))
    except ValueError:
        return default


@dataclass(frozen=True, slots=True)
class TelegramPacingConfig:
    """Resolved per-run pacing limits read from environment variables."""

    initial_limit_per_channel: int
    initial_lookback_hours: int
    limit_per_channel: int
    channel_concurrency: int

    @property
    def initial_lookback_ms(self) -> int:
        return self.initial_lookback_hours * _HOUR_MS


def load_pacing_config() -> TelegramPacingConfig:
    """Read TG pacing tunables from os.environ with safe defaults."""
    return TelegramPacingConfig(
        initial_limit_per_channel=_env_int("TG_INITIAL_LIMIT_PER_CHANNEL", 20),
        initial_lookback_hours=_env_int("TG_INITIAL_LOOKBACK_HOURS", 48, min_value=0),
        limit_per_channel=_env_int("TG_LIMIT_PER_CHANNEL", 30),
        channel_concurrency=_env_int("TG_CHANNEL_CONCURRENCY", 3),
    )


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
