"""Human-readable channel label resolver and hindsight auto-refresh helper."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

CHANNEL_NAMES_KV_KEY = "channel_names_cache"

_BUILTIN_LABELS: dict[str, str] = {
    "bilibili:bilibili_popular": "B 站热门",
    "bilibili:dynamic": "B 站关注动态",
    "xiaohongshu:home_feed": "小红书首页推荐",
    "coolapk:coolapk_hot": "酷安热榜",
}

_SOURCE_ALIASES: dict[str, tuple[str, ...]] = {
    "tg_group": ("telegram",),
    "telegram": ("tg_group",),
    "email": ("mail",),
    "mail": ("email",),
    "wechat_mp": ("rss",),
    "coolapk": ("rss",),
}


def clean_channel_id(raw: Any) -> str:
    """Trim whitespace and strip stray wrapping single/double quotes."""
    return str(raw or "").strip().strip("'\"")


class ChannelLabelResolver:
    """Resolves `(source, channel)` to human-readable display names without DB I/O per row."""

    def __init__(self, rt: Any) -> None:
        self._map: dict[str, str] = dict(_BUILTIN_LABELS)
        self._rules: dict[str, tuple[str, str]] = {}
        store = getattr(rt, "source_config_store", None)
        if store is None:
            return
        self._load_kv_cache(store)
        self._load_feeds(store)
        self._load_telegram_channels(store)
        self._load_rules(store)

    def _put(self, source: str, channel_id: str, name: str, *, overwrite: bool = False) -> None:
        src = str(source or "").strip().lower()
        cid = clean_channel_id(channel_id)
        label = str(name or "").strip()
        if not src or not cid or not label:
            return
        key = f"{src}:{cid}"
        if overwrite or key not in self._map:
            self._map[key] = label

    def _load_kv_cache(self, store: Any) -> None:
        getter = getattr(store, "get_collector_kv", None)
        if not callable(getter):
            return
        try:
            raw = getter(CHANNEL_NAMES_KV_KEY)
            data = json.loads(raw) if raw else {}
        except (ValueError, TypeError):
            return
        if not isinstance(data, Mapping):
            return
        for key, val in data.items():
            src, sep, cid = str(key).partition(":")
            if sep and isinstance(val, str) and val.strip():
                self._put(src, cid, val)

    def _load_feeds(self, store: Any) -> None:
        fn = getattr(store, "list_source_feeds", None)
        if not callable(fn):
            return
        try:
            feeds = fn(enabled_only=False) or ()
        except Exception:
            return
        for f in feeds:
            src = str(getattr(f, "source", "") or "")
            name = str(getattr(f, "name", "") or "").strip()
            if not name:
                continue
            self._put(src, str(getattr(f, "feed_key", "") or ""), name, overwrite=True)
            self._put(src, name, name)

    def _load_telegram_channels(self, store: Any) -> None:
        fn = getattr(store, "list_telegram_channels", None)
        if not callable(fn):
            return
        try:
            channels = fn(enabled_only=False) or ()
        except Exception:
            return
        for ch in channels:
            title = str(getattr(ch, "title", "") or "").strip()
            cid = str(getattr(ch, "channel_id", "") or "")
            uname = str(getattr(ch, "username", "") or "")
            if not title:
                continue
            for src in ("tg_group", "telegram"):
                self._put(src, cid, title, overwrite=True)
                if uname:
                    self._put(src, uname, title, overwrite=True)

    def _load_rules(self, store: Any) -> None:
        fn = getattr(store, "list_channel_rules", None)
        if not callable(fn):
            return
        try:
            rules = fn() or ()
        except Exception:
            return
        for r in rules:
            src = str(getattr(r, "source", "") or "").strip().lower()
            cid = clean_channel_id(getattr(r, "channel_id", ""))
            cname = str(getattr(r, "channel_name", "") or "").strip()
            rkind = str(getattr(r, "rule_kind", "") or "")
            tier = str(getattr(r, "tier", "") or "")
            if cname:
                self._put(src, cid, cname, overwrite=True)
            if src and cid:
                # Prefer blacklist over tier if both exist for the same channel.
                prev = self._rules.get(f"{src}:{cid}")
                if prev is None or rkind == "blacklist":
                    self._rules[f"{src}:{cid}"] = (rkind, tier)

    def resolve(self, source: str, channel: str, *, sample_tag: str = "") -> str:
        src = str(source or "").strip().lower()
        cid = clean_channel_id(channel)
        if not cid:
            return sample_tag.strip() or ""
        if (hit := self._map.get(f"{src}:{cid}")):
            return hit
        for alias in _SOURCE_ALIASES.get(src, ()):
            if (hit := self._map.get(f"{alias}:{cid}")):
                return hit
        if sample_tag and sample_tag.strip():
            return sample_tag.strip()
        return cid

    def rule_for(self, source: str, channel: str) -> tuple[str, str]:
        src = str(source or "").strip().lower()
        cid = clean_channel_id(channel)
        return self._rules.get(f"{src}:{cid}", ("", ""))


def handle_hindsight_request(rt: Any, qs: dict[str, list[str]], latest_issue_ms: int, issue_count: int) -> tuple[int, dict[str, Any]]:
    """Serve cached hindsight report or auto-refresh when stale/empty."""
    force_refresh = ((qs.get("refresh") or [""])[0]).strip().lower() in {"1", "true", "yes"}
    cached = Path(rt.data_root) / "reports" / "hindsight_baseline.json"
    data: dict[str, Any] | None = None
    if not force_refresh and cached.is_file():
        try:
            loaded = json.loads(cached.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
        except (OSError, ValueError):
            data = None

    needs_refresh = force_refresh or data is None
    if not needs_refresh and data is not None:
        gen_ms = int(data.get("generated_ms") or 0)
        v2_pub = int((((data.get("v2_funnel") or {}).get("stage_counts") or {}).get("published")) or 0)
        if (latest_issue_ms > 0 and gen_ms < latest_issue_ms) or (v2_pub == 0 and issue_count > 0):
            needs_refresh = True

    if needs_refresh:
        cached.parent.mkdir(parents=True, exist_ok=True)
        report = rt.hindsight_fn(None, 7, 500, str(cached))
        return 200, report
    return 200, data or {}
