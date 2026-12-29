"""HTTP routes for Bilibili/Telegram discovery config, channel watermarks, and test Web Push."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs

from inforadar.entrypoints.http.channel_labels import ChannelLabelResolver, clean_channel_id

_BILI_TIERS = frozenset({"core", "normal", "muted"})
_TG_MEDIA_MODES = frozenset({"off", "on_demand", "always"})
_BILI_KV = "bilibili:config"
_TG_KV = "telegram:config"
_DEFAULT_BILI_CFG: dict[str, Any] = {
    "popular_enabled": True, "popular_limit": 20, "fetch_subtitles": True,
    "discovery_keywords": [], "keywords_per_run": 1,
}
_DEFAULT_TG_CFG: dict[str, Any] = {
    "initial_lookback_hours": 48, "initial_limit_per_channel": 20,
    "limit_per_channel": 30, "channels_per_run": 0, "channel_concurrency": 3,
}


def _parse_json_obj(body_bytes: bytes) -> tuple[dict[str, Any] | None, str | None]:
    if not body_bytes:
        return {}, None
    try:
        parsed = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        return None, f"invalid JSON: {exc}"
    return (parsed, None) if isinstance(parsed, dict) else (None, "JSON body must be an object")


def _clamp_int(val: Any, lo: int, hi: int, name: str) -> int:
    if isinstance(val, bool):
        raise ValueError(f"{name} must be an integer")
    try:
        return max(lo, min(hi, int(val)))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _read_kv_dict(store: Any, key: str, defaults: dict[str, Any]) -> dict[str, Any]:
    out = dict(defaults)
    getter = getattr(store, "get_collector_kv", None)
    if callable(getter):
        try:
            raw = getter(key)
            parsed = json.loads(raw) if raw else {}
            if isinstance(parsed, dict):
                out.update(parsed)
        except (ValueError, TypeError):
            pass
    return out


def _get_bili_cfg(rt: Any) -> dict[str, Any]:
    col = (getattr(rt, "native_collectors", None) or {}).get("bilibili")
    if callable(fn := getattr(col, "get_discovery_config", None)):
        res = fn()
        return res.to_dict() if hasattr(res, "to_dict") else dict(res)
    return _read_kv_dict(getattr(rt, "source_config_store", None), _BILI_KV, _DEFAULT_BILI_CFG)


def _save_bili_cfg(rt: Any, payload: dict[str, Any]) -> dict[str, Any]:
    cur = _get_bili_cfg(rt)
    updated = dict(cur)
    for bkey in ("popular_enabled", "fetch_subtitles"):
        if bkey in payload:
            if not isinstance(payload[bkey], bool):
                raise ValueError(f"{bkey} must be a boolean")
            updated[bkey] = payload[bkey]
    if "popular_limit" in payload:
        updated["popular_limit"] = _clamp_int(payload["popular_limit"], 1, 50, "popular_limit")
    if "keywords_per_run" in payload:
        updated["keywords_per_run"] = _clamp_int(payload["keywords_per_run"], 0, 10, "keywords_per_run")
    if "discovery_keywords" in payload:
        raw_kw = payload["discovery_keywords"]
        if isinstance(raw_kw, str):
            parts = [p.strip() for p in raw_kw.replace("，", ",").replace("\n", ",").split(",")]
        elif isinstance(raw_kw, list):
            parts = [str(p).strip() for p in raw_kw]
        else:
            raise ValueError("discovery_keywords must be a list or comma-separated string")
        updated["discovery_keywords"] = list(dict.fromkeys(p[:64] for p in parts if p))[:50]

    col = (getattr(rt, "native_collectors", None) or {}).get("bilibili")
    if callable(fn := getattr(col, "save_discovery_config", None)):
        res = fn(updated)
        return res.to_dict() if hasattr(res, "to_dict") else dict(res)
    store = getattr(rt, "source_config_store", None)
    if store is None:
        raise RuntimeError("source_config_store not configured")
    store.set_collector_kv(_BILI_KV, json.dumps(updated, ensure_ascii=False))
    return updated


def _get_tg_cfg(rt: Any) -> dict[str, Any]:
    col = (getattr(rt, "native_collectors", None) or {}).get("telegram")
    if callable(fn := getattr(col, "get_pacing_config", None)):
        res = fn()
        return res.to_dict() if hasattr(res, "to_dict") else dict(res)
    return _read_kv_dict(getattr(rt, "source_config_store", None), _TG_KV, _DEFAULT_TG_CFG)


def _save_tg_cfg(rt: Any, payload: dict[str, Any]) -> dict[str, Any]:
    cur = _get_tg_cfg(rt)
    updated = dict(cur)
    bounds = {
        "initial_lookback_hours": (0, 720),
        "initial_limit_per_channel": (1, 200),
        "limit_per_channel": (1, 200),
        "channels_per_run": (0, 500),
        "channel_concurrency": (1, 10),
    }
    for key, (lo, hi) in bounds.items():
        if key in payload:
            updated[key] = _clamp_int(payload[key], lo, hi, key)

    col = (getattr(rt, "native_collectors", None) or {}).get("telegram")
    if callable(fn := getattr(col, "save_pacing_config", None)):
        res = fn(updated)
        return res.to_dict() if hasattr(res, "to_dict") else dict(res)
    store = getattr(rt, "source_config_store", None)
    if store is None:
        raise RuntimeError("source_config_store not configured")
    store.set_collector_kv(_TG_KV, json.dumps(updated, ensure_ascii=False))
    return updated


def _handle_bili_group_tier(rt: Any, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    store = getattr(rt, "source_config_store", None)
    if store is None:
        return 503, {"error": "source_config_store not configured"}
    group_name = str(payload.get("group_name") or "").strip()
    tier = str(payload.get("tier") or "").strip().lower()
    if not group_name:
        return 400, {"error": "group_name is required"}
    if tier not in _BILI_TIERS:
        return 400, {"error": "tier must be core, normal, or muted"}
    follows = store.list_bilibili_follows(limit=5000)
    updated = 0
    for f in follows:
        matches = (group_name == "特别关注" and bool(f.special)) or (group_name in (f.group_names or ()))
        if matches:
            store.upsert_bilibili_follow(f.model_copy(update={"tier": tier}))
            updated += 1
    return 200, {"updated": updated, "group_name": group_name, "tier": tier}


def _handle_tg_channels_batch(rt: Any, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    store = getattr(rt, "source_config_store", None)
    if store is None:
        return 503, {"error": "source_config_store not configured"}
    acct_id = str(payload.get("account_id") or "").strip()
    if not acct_id:
        return 400, {"error": "account_id is required"}
    updates: dict[str, Any] = {}
    if "enabled" in payload:
        if not isinstance(payload["enabled"], bool):
            return 400, {"error": "enabled must be a boolean"}
        updates["enabled"] = payload["enabled"]
    if "media_mode" in payload:
        mm = str(payload["media_mode"] or "").strip().lower()
        if mm not in _TG_MEDIA_MODES:
            return 400, {"error": "media_mode must be off, on_demand, or always"}
        updates["media_mode"] = mm
    if "expected_interval_hours" in payload:
        raw_h = payload["expected_interval_hours"]
        if raw_h is None or raw_h == "":
            updates["expected_interval_hours"] = None
        else:
            if isinstance(raw_h, bool):
                return 400, {"error": "expected_interval_hours must be a number"}
            try:
                val = float(raw_h)
            except (TypeError, ValueError):
                return 400, {"error": "expected_interval_hours must be a number"}
            if val < 0:
                return 400, {"error": "expected_interval_hours must be >= 0"}
            updates["expected_interval_hours"] = val
    raw_ids = payload.get("channel_ids")
    target_ids = {str(x).strip() for x in raw_ids} if isinstance(raw_ids, list) else None
    updated = 0
    for ch in store.list_telegram_channels(account_id=acct_id, enabled_only=False):
        if target_ids is not None and ch.channel_id not in target_ids:
            continue
        if updates:
            store.upsert_telegram_channel(ch.model_copy(update=updates))
            updated += 1
    return 200, {"updated": updated}


def _handle_channel_watermarks(rt: Any, qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    src_filter = ((qs.get("source") or [""])[0]).strip().lower()
    try:
        hours = max(1, min(720, int((qs.get("hours") or ["24"])[0] or "24")))
    except ValueError:
        hours = 24
    try:
        limit = max(1, min(1000, int((qs.get("limit") or ["300"])[0] or "300")))
    except ValueError:
        limit = 300
    since_ms = max(0, rt.clock.now_ms() - hours * 3_600_000)
    wm_fn = getattr(rt.radar_store, "summarize_channel_watermarks", None)
    raw_rows = list(wm_fn(since_ms, limit=limit if not src_filter else max(limit, 500))) if callable(wm_fn) else []
    resolver = ChannelLabelResolver(rt)
    out: list[dict[str, Any]] = []
    for row in raw_rows:
        src = str(row.get("source") or "")
        if src_filter and src.lower() != src_filter:
            continue
        raw_ch = str(row.get("channel") or "")
        cid = clean_channel_id(raw_ch)
        sample_tag = str(row.get("sample_tag") or "")
        rule_kind, tier = resolver.rule_for(src, cid)
        out.append({
            "source": src,
            "channel_id": cid,
            "channel_name": resolver.resolve(src, raw_ch, sample_tag=sample_tag),
            "recent_count": int(row.get("recent_count") or 0),
            "total_count": int(row.get("total_count") or 0),
            "last_ms": int(row.get("last_ms") or 0),
            "rule_kind": rule_kind,
            "tier": tier,
        })
        if len(out) >= limit:
            break
    return 200, {"channels": out}


def _handle_push_test(rt: Any) -> tuple[int, dict[str, Any]]:
    sender = getattr(getattr(rt, "delivery", None), "send_test_push", None)
    if not callable(sender):
        return 503, {"ok": False, "sent": 0, "failed": 0, "detail": "当前环境不支持 Web Push 测试推送"}
    res = sender()
    detail = str(res.get("detail") or "")
    if not res.get("ok"):
        if any(tok in detail for tok in ("未配置", "无已保存", "损坏")):
            return 400, res
        if "未安装" in detail:
            return 503, res
        return 502, res
    return 200, res


def dispatch_platform_config_route(
    method: str, path: str, query_string: str, body_bytes: bytes, rt: Any,
) -> tuple[int, dict[str, Any]] | None:
    """Dispatch platform discovery config, channel watermark, and test push endpoints."""
    qs = parse_qs(query_string)
    if method == "GET" and path == "/api/bilibili/discovery/config":
        return 200, _get_bili_cfg(rt)
    if method == "PUT" and path == "/api/bilibili/discovery/config":
        payload, err = _parse_json_obj(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid body"}
        try:
            return 200, _save_bili_cfg(rt, payload)
        except ValueError as exc:
            return 400, {"error": str(exc)}
        except RuntimeError as exc:
            return 503, {"error": str(exc)}
    if method == "POST" and path == "/api/bilibili/follows/group-tier":
        payload, err = _parse_json_obj(body_bytes)
        return (400, {"error": err or "invalid body"}) if (err or payload is None) else _handle_bili_group_tier(rt, payload)
    if method == "GET" and path == "/api/telegram/config":
        return 200, _get_tg_cfg(rt)
    if method == "PUT" and path == "/api/telegram/config":
        payload, err = _parse_json_obj(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid body"}
        try:
            return 200, _save_tg_cfg(rt, payload)
        except ValueError as exc:
            return 400, {"error": str(exc)}
        except RuntimeError as exc:
            return 503, {"error": str(exc)}
    if method == "POST" and path == "/api/telegram/channels/batch":
        payload, err = _parse_json_obj(body_bytes)
        return (400, {"error": err or "invalid body"}) if (err or payload is None) else _handle_tg_channels_batch(rt, payload)
    if method == "GET" and path == "/api/channels/watermarks":
        return _handle_channel_watermarks(rt, qs)
    if method == "POST" and path == "/api/push/test":
        return _handle_push_test(rt)
    return None
