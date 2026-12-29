"""HTTP routes for Bilibili, Telegram, and Xiaohongshu platform auth and management."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import threading
import time
from typing import Any
from urllib.parse import parse_qs, unquote

from pydantic import ValidationError

from inforadar.contracts.sources import PlatformAccountRecord, TelegramChannelRecord

_BILI_TIERS = frozenset({"core", "normal", "muted"})
_TG_MEDIA_MODES = frozenset({"off", "on_demand", "always"})
_TG_LOOP_LOCK = threading.Lock()
_TG_LOOP: asyncio.AbstractEventLoop | None = None


def _run_maybe_async(res: Any, timeout: float = 30.0) -> Any:
    """Run coroutines on a persistent daemon loop so Telethon clients survive multi-step auth."""
    if not inspect.isawaitable(res):
        return res
    global _TG_LOOP
    with _TG_LOOP_LOCK:
        if _TG_LOOP is None or _TG_LOOP.is_closed():
            loop = asyncio.new_event_loop()
            threading.Thread(target=loop.run_forever, daemon=True, name="radar-tg-loop").start()
            _TG_LOOP = loop
        loop = _TG_LOOP
    return asyncio.run_coroutine_threadsafe(res, loop).result(timeout=timeout)


def _iso_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _parse_json_object(body_bytes: bytes) -> tuple[dict[str, Any] | None, str | None]:
    if not body_bytes:
        return {}, None
    try:
        parsed = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        return None, f"invalid JSON: {exc}"
    return (parsed, None) if isinstance(parsed, dict) else (None, "JSON body must be an object")


def _parse_limit(raw: str | None, default: int, max_val: int) -> int:
    try:
        return max(1, min(max_val, int(raw))) if raw else default
    except ValueError:
        return default


def _parse_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    return val.strip().lower() in {"1", "true", "yes", "on"} if isinstance(val, str) else bool(val)


def _call_service(obj: Any, method_names: tuple[str, ...], *args: Any, **kwargs: Any) -> Any:
    if obj is None:
        raise RuntimeError("service not configured")
    for name in method_names:
        if callable(fn := getattr(obj, name, None)):
            return _run_maybe_async(fn(*args, **kwargs))
    raise RuntimeError(f"service missing method {method_names[0]}")


def _normalize_payload(res: Any) -> dict[str, Any]:
    if isinstance(res, list):
        items = [x.model_dump(mode="json") if hasattr(x, "model_dump") else x for x in res]
        return {"synced": len(items), "items": items}
    data = dict(res) if isinstance(res, dict) else (dict(res.model_dump(mode="json")) if hasattr(res, "model_dump") else {"result": res})
    data.pop("cookies", None)
    if "qr_data_uri" in data and "qr_svg_data_uri" not in data:
        data["qr_svg_data_uri"] = data["qr_data_uri"]
    if "is_logged_in" in data and "logged_in" not in data:
        data["logged_in"] = bool(data["is_logged_in"])
    if "auth_key" in data:
        data.setdefault("token", data["auth_key"])
        data.setdefault("phone_code_hash", data["auth_key"])
    return data


def _invoke_http(obj: Any, names: tuple[str, ...], *args: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
    try:
        return 200, _normalize_payload(_call_service(obj, names, *args, **kwargs))
    except KeyError as exc:
        return 404, {"error": str(exc)}
    except RuntimeError as exc:
        msg = str(exc)
        return (503 if "not configured" in msg or "missing method" in msg else 502), {"error": msg[:200]}
    except Exception as exc:
        return 502, {"error": str(exc)[:200]}


def _handle_bilibili(method: str, path: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store = getattr(rt, "source_config_store", None)
    svc = getattr(rt, "bilibili_auth", None)
    collector = (getattr(rt, "native_collectors", None) or {}).get("bilibili")

    if method == "GET" and path == "/api/bilibili/status":
        follow_count = len(store.list_bilibili_follows(limit=5000)) if store is not None else 0
        if svc is None:
            return 200, {"logged_in": False, "available": False, "follow_count": follow_count, "account": None, "error": "bilibili_auth not wired"}
        try:
            return 200, {"available": True, "follow_count": follow_count, **_normalize_payload(_call_service(svc, ("get_status", "status")))}
        except Exception as exc:
            return 200, {"logged_in": False, "available": True, "follow_count": follow_count, "account": None, "error": str(exc)[:200]}
    if method == "POST" and path == "/api/bilibili/qr/generate":
        return _invoke_http(svc, ("generate_qr", "qr_generate"))
    if method == "POST" and path == "/api/bilibili/qr/poll":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        key = str(payload.get("qrcode_key") or payload.get("key") or "").strip()
        return _invoke_http(svc, ("poll_qr", "qr_poll"), key) if key else (400, {"error": "qrcode_key is required"})
    if method == "POST" and path == "/api/bilibili/logout":
        return _invoke_http(svc, ("logout",))
    if method == "GET" and path == "/api/bilibili/follows":
        if store is None:
            return 503, {"error": "source_config_store not available"}
        tier_raw = ((qs.get("tier") or [None])[0] or "").strip().lower() or None
        if tier_raw is not None and tier_raw not in _BILI_TIERS:
            return 400, {"error": "tier must be core, normal, or muted"}
        query = ((qs.get("query") or [None])[0] or "").strip() or None
        follows = store.list_bilibili_follows(tier=tier_raw, query=query, limit=_parse_limit((qs.get("limit") or [None])[0], 500, 2000))
        return 200, {"follows": [f.model_dump(mode="json") for f in follows]}
    if method in {"PUT", "POST"} and path.startswith("/api/bilibili/follows/") and path.endswith("/tier"):
        if store is None:
            return 503, {"error": "source_config_store not available"}
        raw_mid = unquote(path[len("/api/bilibili/follows/") : -len("/tier")].strip("/"))
        try:
            mid = int(raw_mid)
        except ValueError:
            return 400, {"error": f"invalid mid: {raw_mid}"}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        tier = str(payload.get("tier") or "").strip().lower()
        if tier not in _BILI_TIERS:
            return 400, {"error": "tier must be core, normal, or muted"}
        existing = next((f for f in store.list_bilibili_follows(limit=5000) if f.mid == mid), None)
        if existing is None:
            return 404, {"error": f"bilibili follow not found: {mid}"}
        saved = store.upsert_bilibili_follow(existing.model_copy(update={"tier": tier, "updated_at": _iso_now()}))
        return 200, {"follow": saved.model_dump(mode="json")}
    if method == "POST" and path == "/api/bilibili/follows/sync":
        st, data = _invoke_http(collector or svc, ("sync_follows",))
        if st == 200 and "items" in data:
            data["follows"] = data.pop("items")
        return st, data
    if method == "POST" and path == "/api/bilibili/discovery":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        lim = payload.get("limit", 20)
        eff_lim = max(1, min(50, lim)) if (isinstance(lim, int) and not isinstance(lim, bool)) else 20
        st, data = _invoke_http(collector, ("discover", "search_discovery", "search_videos"), str(payload.get("keyword") or "").strip(), limit=eff_lim)
        if st == 200 and "synced" in data:
            data["count"] = data.pop("synced")
        return st, data
    return 404, {"error": f"unknown endpoint: {method} {path}"}


def _handle_telegram_auth(path: str, body_bytes: bytes, svc: Any) -> tuple[int, dict[str, Any]]:
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    action = path[len("/api/telegram/auth/") :].strip("/")
    acct_id = str(payload.get("account_id") or "default").strip()
    auth_key = str(payload.get("auth_key") or payload.get("token") or payload.get("phone_code_hash") or "").strip()
    if action == "qr/start":
        return _invoke_http(svc, ("start_qr_login", "qr_start"), acct_id)
    if action == "qr/poll":
        return _invoke_http(svc, ("poll_qr_login", "qr_poll"), auth_key or acct_id)
    if action == "phone/send-code":
        phone = str(payload.get("phone") or "").strip()
        return _invoke_http(svc, ("start_phone_login", "send_phone_code"), phone, acct_id) if phone else (400, {"error": "phone is required"})
    if action == "phone/verify":
        code = str(payload.get("code") or "").strip()
        if not code or not auth_key:
            return 400, {"error": "auth_key (or phone_code_hash) and code are required"}
        return _invoke_http(svc, ("submit_code", "verify_phone_code"), auth_key, code, password=str(payload.get("password") or ""))
    if action == "2fa":
        password = str(payload.get("password") or "")
        return _invoke_http(svc, ("submit_password", "submit_2fa", "verify_2fa"), auth_key or acct_id, password) if password else (400, {"error": "password is required"})
    return 404, {"error": f"unknown telegram auth action: {action}"}


def _handle_telegram(method: str, path: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store, svc = getattr(rt, "source_config_store", None), getattr(rt, "telegram_auth", None)
    if method == "POST" and path.startswith("/api/telegram/auth/"):
        return _handle_telegram_auth(path, body_bytes, svc)
    if store is None:
        return 503, {"error": "source_config_store not available"}
    if method == "GET" and path == "/api/telegram/accounts":
        return 200, {"accounts": [a.model_dump(mode="json") for a in store.list_platform_accounts(platform="telegram")], "available": svc is not None}
    if method == "POST" and path == "/api/telegram/accounts":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        label = str(payload.get("label") or "").strip()
        if not label:
            return 400, {"error": "label is required"}
        acct_id = str(payload.get("account_id") or "").strip() or f"tg_{hashlib.sha256(f'{label}:{time.time_ns()}'.encode()).hexdigest()[:10]}"
        now = _iso_now()
        try:
            rec = PlatformAccountRecord(account_id=acct_id, platform="telegram", label=label, session_name=str(payload.get("session_name") or acct_id).strip(), enabled=_parse_bool(payload.get("enabled"), True), created_at=now, updated_at=now)
        except ValidationError as exc:
            return 400, {"error": str(exc)}
        return 201, {"account": store.upsert_platform_account(rec).model_dump(mode="json")}
    if method in {"PUT", "POST"} and path.startswith("/api/telegram/accounts/") and path.endswith("/toggle"):
        acct_id = unquote(path[len("/api/telegram/accounts/") : -len("/toggle")].strip("/"))
        existing = store.get_platform_account(acct_id)
        if existing is None or existing.platform != "telegram":
            return 404, {"error": f"telegram account not found: {acct_id}"}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        new_enabled = payload.get("enabled") if "enabled" in payload else (not existing.enabled)
        if not isinstance(new_enabled, bool):
            return 400, {"error": "enabled must be a boolean"}
        return 200, {"account": store.upsert_platform_account(existing.model_copy(update={"enabled": new_enabled, "updated_at": _iso_now()})).model_dump(mode="json")}
    if method == "DELETE" and path.startswith("/api/telegram/accounts/"):
        acct_id = unquote(path[len("/api/telegram/accounts/") :].strip("/"))
        existing = store.get_platform_account(acct_id)
        if existing is None or existing.platform != "telegram" or not store.delete_platform_account(acct_id):
            return 404, {"error": f"telegram account not found: {acct_id}"}
        del_sess = getattr(svc, "delete_account_session", None)
        if callable(del_sess):
            try:
                _run_maybe_async(del_sess(existing))
            except Exception:
                pass
        return 200, {"deleted": True, "account_id": acct_id}
    if method == "GET" and path == "/api/telegram/channels":
        acct_id = ((qs.get("account_id") or [None])[0] or "").strip() or None
        chs = store.list_telegram_channels(account_id=acct_id, enabled_only=_parse_bool((qs.get("enabled_only") or [None])[0], False))
        return 200, {"channels": [c.model_dump(mode="json") for c in chs]}
    if method == "POST" and path == "/api/telegram/channels/sync":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        st, data = _invoke_http(svc, ("sync_channels",), str(payload.get("account_id") or "default").strip())
        if st == 200 and "items" in data:
            data["channels"] = data.pop("items")
        return st, data
    if method == "PUT" and path.startswith("/api/telegram/channels/"):
        parts = [unquote(p) for p in path[len("/api/telegram/channels/") :].strip("/").split("/")]
        if len(parts) != 2 or not parts[0] or not parts[1]:
            return 400, {"error": "expected /api/telegram/channels/<account_id>/<channel_id>"}
        acct_id, ch_id = parts
        existing = next((c for c in store.list_telegram_channels(account_id=acct_id) if c.channel_id == ch_id), None)
        if existing is None:
            return 404, {"error": f"telegram channel not found: {acct_id}/{ch_id}"}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        updates: dict[str, Any] = {"updated_at": _iso_now()}
        for bkey in ("enabled", "sync_media"):
            if bkey in payload:
                if not isinstance(payload[bkey], bool):
                    return 400, {"error": f"{bkey} must be a boolean"}
                updates[bkey] = payload[bkey]
        if "media_mode" in payload:
            mm = str(payload["media_mode"] or "").strip().lower()
            if mm not in _TG_MEDIA_MODES:
                return 400, {"error": "media_mode must be off, on_demand, or always"}
            updates["media_mode"] = mm
        if "expected_interval_hours" in payload:
            iv = payload["expected_interval_hours"]
            if iv is not None and (isinstance(iv, bool) or not isinstance(iv, (int, float)) or iv < 0):
                return 400, {"error": "expected_interval_hours must be null or >= 0"}
            updates["expected_interval_hours"] = float(iv) if iv is not None else None
        saved = store.upsert_telegram_channel(TelegramChannelRecord.model_validate({**existing.model_dump(), **updates}))
        return 200, {"channel": saved.model_dump(mode="json")}
    return 404, {"error": f"unknown endpoint: {method} {path}"}


def _handle_xiaohongshu(method: str, path: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store = getattr(rt, "source_config_store", None)
    collector = (getattr(rt, "native_collectors", None) or {}).get("xiaohongshu")
    svc = getattr(rt, "xhs_service", None) or collector
    client = getattr(svc, "_client", None) or svc

    if method == "GET" and path == "/api/xiaohongshu/status":
        base_url = os.environ.get("XHS_MCP_BASE_URL", "")
        if svc is None:
            return 200, {"ok": False, "logged_in": False, "available": False, "base_url": base_url, "error": "xiaohongshu collector not wired"}
        try:
            res = _normalize_payload(_call_service(client, ("get_status", "status", "login_status")))
            logged_in = bool(res.get("logged_in", False))
            ok = bool(res.get("ok", True))
            return 200, {**res, "ok": ok, "logged_in": logged_in, "available": True, "base_url": base_url}
        except Exception as exc:
            return 200, {"ok": False, "logged_in": False, "available": True, "base_url": base_url, "error": str(exc)[:200]}
    if path == "/api/xiaohongshu/qr" and method in {"GET", "POST"}:
        return _invoke_http(client, ("get_login_qr", "get_qr", "login_qrcode", "qr"))
    if path == "/api/xiaohongshu/login-check" and method in {"GET", "POST"}:
        return _invoke_http(client, ("check_login", "login_check", "login_status"))
    if path == "/api/xiaohongshu/config" and method == "GET":
        try:
            return 200, {"config": _normalize_payload(_call_service(svc, ("get_config",)))}
        except RuntimeError:
            raw = store.get_collector_kv("xiaohongshu:config") if store is not None else None
            return 200, {"config": json.loads(raw) if raw else {}}
    if path == "/api/xiaohongshu/config" and method == "PUT":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        try:
            return 200, {"config": _normalize_payload(_call_service(svc, ("update_config", "save_config", "set_config"), payload))}
        except (ValueError, ValidationError) as exc:
            return 400, {"error": str(exc)[:200]}
        except RuntimeError:
            if store is None:
                return 503, {"error": "source_config_store not available"}
            store.set_collector_kv("xiaohongshu:config", json.dumps(payload, ensure_ascii=False), updated_at=_iso_now())
            return 200, {"config": payload}
    if method == "GET" and path == "/api/xiaohongshu/screen-logs":
        if store is None:
            return 503, {"error": "source_config_store not available"}
        ch_id = ((qs.get("channel_id") or [None])[0] or "").strip() or None
        bucket = ((qs.get("bucket") or [None])[0] or "").strip() or None
        logs = store.list_xhs_screen_logs(limit=_parse_limit((qs.get("limit") or [None])[0], 100, 500), channel_id=ch_id, bucket=bucket)
        return 200, {"logs": [x.model_dump(mode="json") for x in logs]}
    return 404, {"error": f"unknown endpoint: {method} {path}"}


def dispatch_platform_route(method: str, path: str, query_string: str, body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]] | None:
    """Dispatch `/api/bilibili/*`, `/api/telegram/*`, and `/api/xiaohongshu/*` routes."""
    qs = parse_qs(query_string)
    if path.startswith("/api/bilibili/"):
        return _handle_bilibili(method, path, qs, body_bytes, rt)
    if path.startswith("/api/telegram/"):
        return _handle_telegram(method, path, qs, body_bytes, rt)
    if path.startswith("/api/xiaohongshu/"):
        return _handle_xiaohongshu(method, path, qs, body_bytes, rt)
    return None
