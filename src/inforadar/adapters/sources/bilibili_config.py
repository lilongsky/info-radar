"""Persistent Bilibili discovery & anti-echo-chamber configuration (`collector_kv`)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

BILI_CONFIG_KV_KEY = "bilibili:config"
BILI_SEARCH_CURSOR_KV = "bilibili:search:cursor"


@dataclass(frozen=True, slots=True)
class BilibiliDiscoveryConfig:
    """User-tunable Bilibili discovery limits and round-robin keywords."""

    popular_enabled: bool = True
    popular_limit: int = 20
    fetch_subtitles: bool = True
    discovery_keywords: tuple[str, ...] = ()
    keywords_per_run: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "popular_enabled": self.popular_enabled,
            "popular_limit": self.popular_limit,
            "fetch_subtitles": self.fetch_subtitles,
            "discovery_keywords": list(self.discovery_keywords),
            "keywords_per_run": self.keywords_per_run,
        }


def _clean_keywords(raw: Any) -> tuple[str, ...]:
    if isinstance(raw, str):
        parts = [p.strip() for p in raw.replace("，", ",").replace("\n", ",").split(",")]
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        parts = [str(p).strip() for p in raw]
    else:
        return ()
    return tuple(dict.fromkeys(p[:64] for p in parts if p))[:50]


def _clamp_int(val: Any, default: int, lo: int, hi: int) -> int:
    if isinstance(val, bool) or val is None:
        return default
    try:
        return max(lo, min(hi, int(val)))
    except (TypeError, ValueError):
        return default


def coerce_discovery_config(payload: Mapping[str, Any], base: BilibiliDiscoveryConfig | None = None) -> BilibiliDiscoveryConfig:
    """Validate and merge a partial mapping into a BilibiliDiscoveryConfig."""
    cur = base or BilibiliDiscoveryConfig()
    if "popular_enabled" in payload:
        if not isinstance(payload["popular_enabled"], bool):
            raise ValueError("popular_enabled must be a boolean")
        pop_en = payload["popular_enabled"]
    else:
        pop_en = cur.popular_enabled
    if "fetch_subtitles" in payload:
        if not isinstance(payload["fetch_subtitles"], bool):
            raise ValueError("fetch_subtitles must be a boolean")
        fetch_sub = payload["fetch_subtitles"]
    else:
        fetch_sub = cur.fetch_subtitles
    pop_lim = _clamp_int(payload.get("popular_limit"), cur.popular_limit, 1, 50) if "popular_limit" in payload else cur.popular_limit
    kpr = _clamp_int(payload.get("keywords_per_run"), cur.keywords_per_run, 0, 10) if "keywords_per_run" in payload else cur.keywords_per_run
    kws = _clean_keywords(payload.get("discovery_keywords")) if "discovery_keywords" in payload else cur.discovery_keywords
    return BilibiliDiscoveryConfig(
        popular_enabled=pop_en, popular_limit=pop_lim, fetch_subtitles=fetch_sub,
        discovery_keywords=kws, keywords_per_run=kpr,
    )


def load_discovery_config(store: Any, *, default_fetch_subtitles: bool = True) -> BilibiliDiscoveryConfig:
    """Load persisted BilibiliDiscoveryConfig from collector_kv or return defaults."""
    base = BilibiliDiscoveryConfig(fetch_subtitles=default_fetch_subtitles)
    getter = getattr(store, "get_collector_kv", None)
    if not callable(getter):
        return base
    raw = getter(BILI_CONFIG_KV_KEY)
    if not raw:
        return base
    try:
        parsed = json.loads(raw)
        return coerce_discovery_config(parsed, base) if isinstance(parsed, Mapping) else base
    except (ValueError, TypeError):
        return base


def save_discovery_config(store: Any, payload: Mapping[str, Any] | BilibiliDiscoveryConfig) -> BilibiliDiscoveryConfig:
    """Validate and save BilibiliDiscoveryConfig to collector_kv."""
    cur = load_discovery_config(store)
    cfg = payload if isinstance(payload, BilibiliDiscoveryConfig) else coerce_discovery_config(payload, cur)
    store.set_collector_kv(BILI_CONFIG_KV_KEY, json.dumps(cfg.to_dict(), ensure_ascii=False))
    return cfg


def pick_round_robin_keywords(cfg: BilibiliDiscoveryConfig, last_cursor: str | None) -> list[str]:
    """Select up to `keywords_per_run` keywords rotating after the last searched keyword."""
    kws = list(cfg.discovery_keywords)
    count = max(0, min(cfg.keywords_per_run, len(kws)))
    if not kws or count == 0:
        return []
    last_kw = (last_cursor or "").split("@", 1)[0].strip()
    start = 0
    if last_kw in kws:
        start = (kws.index(last_kw) + 1) % len(kws)
    return [kws[(start + i) % len(kws)] for i in range(count)]
