"""HTTP routes for feeds, channel rules, constitution, email actions, ingest, collect, and V1 import."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from collections.abc import Mapping
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from pydantic import ValidationError

from inforadar.contracts.sources import ChannelRuleRecord, SourceFeedRecord
from inforadar.usecases.collect_native import get_collect_state, ingest_direct_payload, run_v1_config_import, start_native_collect_async
from inforadar.usecases.constitution import read_constitution, write_constitution
from inforadar.usecases.constitution_sync import sync_constitution_to_intents

_VALID_FEED_TIERS = frozenset({"high", "normal", "muted"})
_VALID_RULE_KINDS = frozenset({"tier", "blacklist"})
_VALID_EMAIL_STATUSES = frozenset({"pending", "done", "ignored"})
_SAFE_PASSWORD_ENV_PREFIXES = ("EMAIL_", "MAIL_", "IMAP_", "INFORADAR_MAIL_")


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


def _require_store(rt: Any) -> Any | None:
    return getattr(rt, "source_config_store", None)


def _check_ingest_token(headers: Mapping[str, str] | None) -> tuple[bool, str | None]:
    expected = os.environ.get("INFORADAR_INGEST_TOKEN", "").strip()
    if not expected:
        return True, None
    if not headers:
        return False, "ingest token required"
    lowered = {str(k).lower(): str(v).strip() for k, v in headers.items()}
    candidate = lowered.get("x-ingest-token", "")
    if not candidate:
        auth = lowered.get("authorization", "")
        if auth.lower().startswith("bearer "):
            candidate = auth[7:].strip()
    if not candidate or not hmac.compare_digest(candidate, expected):
        return False, "invalid ingest token"
    return True, None


def _parse_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in {"1", "true", "yes", "on"}
    return bool(val)


def _parse_limit(raw: str | None, default: int, max_val: int) -> int:
    if not raw:
        return default
    try:
        return max(1, min(max_val, int(raw)))
    except ValueError:
        return default


def _derive_safe_feed_key(source: str, name: str, url: str) -> str:
    if name:
        return name
    if url:
        host = (urlsplit(url).hostname or "feed").lower()
        return f"{source}:{host}:{hashlib.sha256(url.encode('utf-8')).hexdigest()[:8]}"
    return ""


def _build_feed_record(payload: dict[str, Any], existing: SourceFeedRecord | None = None) -> SourceFeedRecord:
    source = str(payload.get("source") if "source" in payload else (existing.source if existing else "")).strip()
    if not source:
        raise ValueError("source is required")
    name = str(payload.get("name") if "name" in payload else (existing.name if existing else "")).strip()
    url = str(payload.get("url") if "url" in payload else (existing.url if existing else "")).strip()
    if url:
        parsed_url = urlsplit(url)
        if parsed_url.username is not None or parsed_url.password is not None or "@" in parsed_url.netloc:
            raise ValueError("url must not contain embedded credentials")
    feed_key = str(
        payload.get("feed_key") if "feed_key" in payload else (existing.feed_key if existing else _derive_safe_feed_key(source, name, url))
    ).strip()
    if not feed_key:
        raise ValueError("feed_key (or url/name) is required")
    raw_id = str(payload.get("id") or (existing.id if existing else "")).strip()
    if not raw_id:
        raw_id = hashlib.sha256(f"{source}:{feed_key}".encode("utf-8")).hexdigest()[:16]
    tier = str(payload.get("tier") if "tier" in payload else (existing.tier if existing else "normal")).strip().lower()
    if tier not in _VALID_FEED_TIERS:
        raise ValueError("tier must be high, normal, or muted")
    enabled_raw = payload.get("enabled") if "enabled" in payload else (existing.enabled if existing else True)
    if not isinstance(enabled_raw, bool):
        raise ValueError("enabled must be a boolean")
    cfg_raw = payload.get("config_json") if "config_json" in payload else (existing.config_json if existing else {})
    if not isinstance(cfg_raw, dict):
        raise ValueError("config_json must be an object")
    if "password_env" in cfg_raw and cfg_raw["password_env"] not in (None, ""):
        penv = cfg_raw["password_env"]
        if not isinstance(penv, str) or not penv.strip().startswith(_SAFE_PASSWORD_ENV_PREFIXES):
            raise ValueError("config_json.password_env must start with EMAIL_, MAIL_, IMAP_, or INFORADAR_MAIL_")
    return SourceFeedRecord(id=raw_id, source=source, feed_key=feed_key, name=name, url=url, enabled=enabled_raw, tier=tier, config_json=dict(cfg_raw), updated_at=_iso_now())  # type: ignore[arg-type]


def _handle_feeds(method: str, path: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store = _require_store(rt)
    if store is None:
        return 503, {"error": "source_config_store not available"}
    sub_id = unquote(path[len("/api/sources/feeds") :].strip("/")) if path.startswith("/api/sources/feeds/") else ""
    if method == "GET":
        source = ((qs.get("source") or [None])[0] or "").strip() or None
        enabled_only = _parse_bool((qs.get("enabled_only") or [None])[0], False)
        feeds = store.list_source_feeds(source=source, enabled_only=enabled_only)
        return 200, {"feeds": [f.model_dump(mode="json") for f in feeds]}
    if method == "DELETE":
        feed_id = sub_id or ((qs.get("id") or [""])[0] or "").strip()
        if not feed_id and body_bytes:
            payload, err = _parse_json_object(body_bytes)
            if err or payload is None:
                return 400, {"error": err or "invalid JSON"}
            feed_id = str(payload.get("id") or "").strip()
        if not feed_id:
            return 400, {"error": "feed id is required"}
        deleted = bool(store.delete_source_feed(feed_id))
        return (200, {"deleted": True, "id": feed_id}) if deleted else (404, {"error": f"feed not found: {feed_id}"})
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    if sub_id and "id" not in payload:
        payload["id"] = sub_id
    existing = store.get_source_feed(str(payload.get("id") or "")) if payload.get("id") else None
    try:
        record = _build_feed_record(payload, existing=existing if method == "PUT" else None)
    except (ValueError, ValidationError) as exc:
        return 400, {"error": str(exc)}
    saved = store.upsert_source_feed(record)
    return (201 if method == "POST" else 200), {"feed": saved.model_dump(mode="json")}


def _handle_channel_rules(method: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store = _require_store(rt)
    if store is None:
        return 503, {"error": "source_config_store not available"}
    if method == "GET":
        source = ((qs.get("source") or [None])[0] or "").strip() or None
        rk_raw = ((qs.get("rule_kind") or [None])[0] or "").strip().lower() or None
        if rk_raw is not None and rk_raw not in _VALID_RULE_KINDS:
            return 400, {"error": "rule_kind must be tier or blacklist"}
        query = ((qs.get("query") or [None])[0] or "").strip() or None
        rules = store.list_channel_rules(source=source, rule_kind=rk_raw, query=query)
        return 200, {"rules": [r.model_dump(mode="json") for r in rules]}
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    if method == "DELETE":
        source = str(payload.get("source") or (qs.get("source") or [""])[0] or "").strip()
        channel_id = str(payload.get("channel_id") or (qs.get("channel_id") or [""])[0] or "").strip()
        rule_kind = str(payload.get("rule_kind") or (qs.get("rule_kind") or [""])[0] or "").strip().lower()
        if not source or not channel_id or rule_kind not in _VALID_RULE_KINDS:
            return 400, {"error": "source, channel_id, and rule_kind (tier|blacklist) are required"}
        deleted = bool(store.delete_channel_rule(source, channel_id, rule_kind))
        return (200, {"deleted": True, "source": source, "channel_id": channel_id, "rule_kind": rule_kind}) if deleted else (404, {"error": "channel rule not found"})
    source = str(payload.get("source") or "").strip()
    channel_id = str(payload.get("channel_id") or "").strip()
    rule_kind = str(payload.get("rule_kind") or "").strip().lower()
    tier = str(payload.get("tier") or ("muted" if rule_kind == "blacklist" else "normal")).strip().lower()
    if not source or not channel_id or rule_kind not in _VALID_RULE_KINDS:
        return 400, {"error": "source, channel_id, and rule_kind (tier|blacklist) are required"}
    if tier not in _VALID_FEED_TIERS:
        return 400, {"error": "tier must be high, normal, or muted"}
    try:
        rule = ChannelRuleRecord(
            source=source,
            channel_id=channel_id,
            channel_name=str(payload.get("channel_name") or "").strip(),
            rule_kind=rule_kind,  # type: ignore[arg-type]
            tier=tier,  # type: ignore[arg-type]
            reason=str(payload.get("reason") or "").strip(),
            updated_at=_iso_now(),
        )
    except ValidationError as exc:
        return 400, {"error": str(exc)}
    saved = store.upsert_channel_rule(rule)
    return 201, {"rule": saved.model_dump(mode="json")}


def _handle_email_actions(method: str, path: str, qs: dict[str, list[str]], body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    store = _require_store(rt)
    if store is None:
        return 503, {"error": "source_config_store not available"}
    if method == "GET" and path == "/api/email/actions":
        st_raw = ((qs.get("status") or [None])[0] or "").strip().lower() or None
        if st_raw is not None and st_raw not in _VALID_EMAIL_STATUSES:
            return 400, {"error": "status must be pending, done, or ignored"}
        limit = _parse_limit((qs.get("limit") or [None])[0], 200, 500)
        items = store.list_email_actions(status=st_raw, limit=limit)
        return 200, {"actions": [a.model_dump(mode="json") for a in items]}
    if method == "POST" and path.startswith("/api/email/actions/") and path.endswith("/status"):
        action_id = unquote(path[len("/api/email/actions/") : -len("/status")].strip("/"))
        if not action_id or "/" in action_id:
            return 400, {"error": "expected /api/email/actions/<action_id>/status"}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        new_status = str(payload.get("status") or "").strip().lower()
        if new_status not in _VALID_EMAIL_STATUSES:
            return 400, {"error": "status must be pending, done, or ignored"}
        updated = store.update_email_action_status(action_id, new_status, updated_at=_iso_now())
        if updated is None:
            return 404, {"error": f"email action not found: {action_id}"}
        return 200, {"action": updated.model_dump(mode="json")}
    return 404, {"error": f"unknown endpoint: {method} {path}"}


def _handle_collect(method: str, path: str, body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    collectors = getattr(rt, "native_collectors", None) or {}
    if method == "GET" and path == "/api/collect/status":
        return 200, get_collect_state(list(collectors))
    if method == "POST" and path == "/api/collect/run":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        raw_src = payload.get("source")
        source = str(raw_src).strip() or None if raw_src is not None else None
        limit_raw = payload.get("limit", 500)
        if isinstance(limit_raw, bool) or not isinstance(limit_raw, int) or limit_raw < 1 or limit_raw > 5000:
            return 400, {"error": "limit must be an integer between 1 and 5000"}
        try:
            started, snap = start_native_collect_async(
                collectors,
                radar_store=rt.radar_store,
                ops_store=rt.ops_store,
                clock=rt.clock,
                config=rt.config,
                source=source,
                limit=limit_raw,
                write_lock=getattr(rt, "write_lock", None),
                source_config_store=getattr(rt, "source_config_store", None),
            )
        except KeyError as exc:
            return 404, {"error": str(exc)}
        return (202, {"started": True, **snap}) if started else (200, {"already_running": True, **snap})
    return 404, {"error": f"unknown endpoint: {method} {path}"}


def dispatch_sources_route(
    method: str, path: str, query_string: str, body_bytes: bytes, rt: Any, headers: Mapping[str, str] | None = None,
) -> tuple[int, dict[str, Any]] | None:
    """Dispatch Phase 2 source config, constitution, email, ingest, collect, and health routes."""
    qs = parse_qs(query_string)
    if (path == "/api/sources/feeds" or path.startswith("/api/sources/feeds/")) and method in {"GET", "POST", "PUT", "DELETE"}:
        return _handle_feeds(method, path, qs, body_bytes, rt)
    if path == "/api/channels/rules" and method in {"GET", "POST", "DELETE"}:
        return _handle_channel_rules(method, qs, body_bytes, rt)
    if path == "/api/constitution" and method == "GET":
        return 200, read_constitution(rt.data_root)
    if path == "/api/constitution" and method == "PUT":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        if "content" not in payload or not isinstance(payload["content"], str):
            return 400, {"error": "content must be a string"}
        try:
            res = write_constitution(rt.data_root, payload["content"], now_ms=rt.clock.now_ms())
            if getattr(rt, "radar_store", None) is not None:
                res["intents_synced"] = sync_constitution_to_intents(rt.radar_store, getattr(rt, "derived_store", None), rt.clock, res["content"])
            return 200, res
        except ValueError as exc:
            return 400, {"error": str(exc)}
    if path == "/api/email/actions" or path.startswith("/api/email/actions/"):
        return _handle_email_actions(method, path, qs, body_bytes, rt)
    if method == "POST" and path in {"/api/ingest", "/api/ingest/shortcut"}:
        ok, auth_err = _check_ingest_token(headers)
        if not ok:
            return 401, {"error": auth_err or "unauthorized"}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        try:
            res = ingest_direct_payload(
                payload, radar_store=rt.radar_store, ops_store=rt.ops_store,
                clock=rt.clock, config=rt.config, is_shortcut=(path == "/api/ingest/shortcut"),
            )
        except (ValueError, ValidationError) as exc:
            return 400, {"error": str(exc)}
        return 201, res
    if path in {"/api/collect/run", "/api/collect/status"}:
        return _handle_collect(method, path, body_bytes, rt)
    if method == "POST" and path == "/api/sources/import-v1":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        for pk in ("v1_db_path", "v1_config_dir", "constitution_path"):
            if payload.get(pk) not in (None, ""):
                return 400, {"error": f"{pk} override is not allowed over HTTP"}
        for bk in ("apply", "dry_run"):
            if bk in payload and not isinstance(payload[bk], bool):
                return 400, {"error": f"{bk} must be a boolean"}
        if "apply" in payload and "dry_run" in payload and payload["apply"] == payload["dry_run"]:
            return 400, {"error": "apply and dry_run must not conflict"}
        dry_run = (not payload["apply"]) if "apply" in payload else payload.get("dry_run", True)
        try:
            res = run_v1_config_import(getattr(rt, "v1_config_importer", None), dry_run=dry_run)
        except (RuntimeError, FileNotFoundError) as exc:
            return 503 if "not configured" in str(exc) else 400, {"error": str(exc)}
        return 200, res
    if method == "GET" and path == "/api/wechat-mp/health":
        checker = getattr(rt, "wechat_mp_health_fn", None)
        if callable(checker):
            try:
                res = dict(checker())
                if "ok" not in res and "reachable" in res:
                    res["ok"] = bool(res["reachable"])
                res.setdefault("status", "ok" if res.get("ok") else "unavailable")
                return 200, res
            except Exception as exc:
                return 200, {"ok": False, "status": "unavailable", "error": str(exc)[:200]}
        return 200, {"ok": False, "status": "not_configured", "base_url": os.environ.get("WE_MP_RSS_BASE_URL", ""), "admin_url": os.environ.get("WE_MP_RSS_ADMIN_URL", ""), "error": "wechat_mp health checker not wired"}
    return None
