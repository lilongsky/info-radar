"""HTTP handlers for settings, intents, feedback, sources health, sync action, and push subscriptions."""

from __future__ import annotations

import json
import os
import re
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from inforadar.contracts.coverage import CoverageStatus
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.entrypoints.jobs import AppRuntime, create_watch_intent
from inforadar.usecases.probe import probe_issue_card
from inforadar.entrypoints.jobs_ops import (
    atomic_write_json,
    get_sync_state,
    handle_push_request,
    import_v1_intents,
    read_json_file,
    reset_sync_state,  # noqa: F401
    start_manual_sync,
)
from inforadar.usecases.maintain import summarize_coverage_snapshot

_ALLOWED_MODES = ("mode_a", "mode_b")
_MS_PER_DAY = 86_400_000
_PROBE_MAP_LOCK = threading.Lock()
_PROBE_LOCKS: dict[tuple[str, str], list[Any]] = {}


def handle_card_probe(rt: AppRuntime, issue_id: str, card_id: str) -> tuple[int, dict[str, Any]]:
    """Run deep probe for one card under a ref-counted per-(issue_id, card_id) lock."""
    key = (issue_id, card_id)
    with _PROBE_MAP_LOCK:
        entry = _PROBE_LOCKS.get(key)
        if entry is None:
            entry = [threading.Lock(), 0]
            _PROBE_LOCKS[key] = entry
        entry[1] += 1
    try:
        with entry[0]:
            try:
                probe = probe_issue_card(
                    issue_id, card_id,
                    radar_store=rt.radar_store, derived_store=rt.derived_store,
                    hybrid_search=rt.hybrid_search, synthesizer=rt.synthesizer,
                    web_search=getattr(rt, "web_search", None), clock=rt.clock,
                    data_root=rt.data_root,
                )
            except KeyError as exc:
                return 404, {"error": str(exc)}
        return 200, {"ok": True, "probe": probe}
    finally:
        with _PROBE_MAP_LOCK:
            entry[1] -= 1
            if entry[1] <= 0 and _PROBE_LOCKS.get(key) is entry:
                del _PROBE_LOCKS[key]
_KW_SPLIT_RE = re.compile(r"[,，;；、\s]+")
_SETTINGS_ALLOWLIST = frozenset({
    "cadence_modes", "primary_cadence_mode", "digest_am_hour", "digest_pm_hour",
    "tz_offset_hours", "daily_budget_usd_micro", "max_cards_per_issue",
    "max_alert_cards_per_issue", "dynamic_effort_enabled", "enable_daytime_alerts", "read_only_when_due",
})


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"invalid JSON constant: {token}")


def _parse_json_object(body_bytes: bytes) -> tuple[dict[str, Any] | None, str | None]:
    if not body_bytes:
        return {}, None
    try:
        obj = json.loads(body_bytes.decode("utf-8"), parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, ValueError) as exc:
        return None, f"invalid JSON: {exc}"
    return (obj, None) if isinstance(obj, dict) else (None, "JSON body must be an object")


def _normalize_intent_value(target: str, raw_value: str) -> tuple[str | None, str | None]:
    """Validate/wrap intent.value so SQLite json_valid(value) and matcher contracts hold."""
    if not raw_value:
        kws = [p for p in _KW_SPLIT_RE.split(target) if p] or [target]
        return json.dumps({"keywords": kws}, ensure_ascii=False), None
    if raw_value.startswith("{"):
        try:
            parsed = json.loads(raw_value, parse_constant=_reject_json_constant)
        except ValueError as exc:
            return None, f"invalid rule JSON: {exc}"
        if not isinstance(parsed, dict):
            return None, "rule JSON must be an object"
        if "keywords" in parsed:
            kws_raw = parsed["keywords"]
            if not isinstance(kws_raw, list) or not kws_raw or any(not isinstance(x, str) or not x.strip() for x in kws_raw):
                return None, "keywords must be a non-empty list of non-empty strings"
        return json.dumps(parsed, ensure_ascii=False), None
    kws = [p for p in _KW_SPLIT_RE.split(target) if p] or [raw_value]
    return json.dumps({"keywords": kws, "note": raw_value}, ensure_ascii=False), None


def count_issues(rt: AppRuntime) -> int:
    fn = getattr(rt.radar_store, "count_issues", None)
    return int(fn()) if callable(fn) else len(rt.radar_store.list_issues(limit=200))


def count_vector_shards(rt: AppRuntime) -> int:
    vec_store = getattr(rt, "vector_store", None) or getattr(rt.hybrid_search, "_vectors", None)
    base_dir = getattr(vec_store, "base_dir", None)
    path = Path(base_dir) if base_dir is not None else None
    return sum(1 for _ in path.glob("*.npy")) if (path is not None and path.is_dir()) else 0


def daily_spend_micro(rt: AppRuntime, now_ms: int) -> int:
    spend_fn = getattr(getattr(rt, "ops_store", None), "get_daily_spend_usd_micro", None)
    if not callable(spend_fn):
        return 0
    day_fn = getattr(getattr(rt, "budget", None), "current_day", None)
    day = str(day_fn()) if callable(day_fn) else time.strftime("%Y-%m-%d", time.gmtime(now_ms / 1000.0))
    try:
        return int(spend_fn(day))
    except Exception:
        return 0


def resolve_ask_options(rt: AppRuntime) -> dict[str, Any]:
    client = getattr(rt.reader, "_client", None)
    for fn in (getattr(rt, "ask_options_fn", None), getattr(rt.reader, "get_reasoning_options", None), getattr(client, "fetch_model_reasoning_levels", None)):
        if callable(fn):
            try:
                if isinstance(res := fn(), dict):
                    return res
            except Exception:
                break
    model = str(getattr(client, "model", "") or "")
    return {"model": model, "display_name": model, "reasoning_levels": [], "source": "unavailable"}


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _settings_payload(rt: AppRuntime) -> dict[str, Any]:
    cfg, now_ms = rt.config, rt.clock.now_ms()
    a_max, _ = rt.radar_store.max_watermarks()
    ask_opts = resolve_ask_options(rt)
    raw_budget = getattr(cfg, "daily_budget_usd_micro", None)
    return {
        "cadence_modes": list(cfg.cadence_modes), "primary_cadence_mode": str(cfg.primary_cadence_mode),
        "digest_am_hour": int(cfg.digest_am_hour), "digest_pm_hour": int(cfg.digest_pm_hour),
        "tz_offset_hours": int(cfg.tz_offset_hours),
        "daily_budget_usd_micro": None if raw_budget is None else int(raw_budget),
        "max_cards_per_issue": int(cfg.max_cards_per_issue), "max_alert_cards_per_issue": int(cfg.max_alert_cards_per_issue),
        "dynamic_effort_enabled": bool(cfg.dynamic_effort_enabled),
        "enable_daytime_alerts": bool(getattr(cfg, "enable_daytime_alerts", False)),
        "read_only_when_due": bool(getattr(cfg, "read_only_when_due", True)),
        "runtime_info": {
            "env": rt.env, "model": str(ask_opts.get("model") or ""),
            "reasoning_levels": list(ask_opts.get("reasoning_levels") or ()),
            "daily_spend_usd_micro": daily_spend_micro(rt, now_ms),
            "vector_shards": count_vector_shards(rt), "a_max": int(a_max), "issues": count_issues(rt),
        },
    }


def _validate_settings_update(payload: dict[str, Any], current_cfg: Any) -> tuple[dict[str, Any] | None, str | None]:
    unknown = set(payload) - _SETTINGS_ALLOWLIST
    if unknown:
        return None, f"unsupported setting fields: {', '.join(sorted(unknown))}"
    validated: dict[str, Any] = {}
    if "cadence_modes" in payload:
        modes_raw = payload["cadence_modes"]
        if not isinstance(modes_raw, (list, tuple)) or not modes_raw or any(not isinstance(x, str) or x not in _ALLOWED_MODES for x in modes_raw):
            return None, "cadence_modes must be a non-empty list of 'mode_a' or 'mode_b'"
        validated["cadence_modes"] = tuple(dict.fromkeys(modes_raw))
    if "primary_cadence_mode" in payload:
        pm = payload["primary_cadence_mode"]
        if not isinstance(pm, str) or pm not in _ALLOWED_MODES:
            return None, "primary_cadence_mode must be 'mode_a' or 'mode_b'"
        validated["primary_cadence_mode"] = pm
    eff_modes = validated.get("cadence_modes", tuple(current_cfg.cadence_modes))
    if "primary_cadence_mode" in validated and validated["primary_cadence_mode"] not in eff_modes:
        return None, "primary_cadence_mode must be included in cadence_modes"
    if "cadence_modes" in validated and "primary_cadence_mode" not in validated and current_cfg.primary_cadence_mode not in eff_modes:
        validated["primary_cadence_mode"] = eff_modes[0]
    for key, lo, hi in (("digest_am_hour", 0, 23), ("digest_pm_hour", 0, 23), ("tz_offset_hours", -12, 14), ("max_cards_per_issue", 1, 500), ("max_alert_cards_per_issue", 1, 200)):
        if key in payload:
            val = payload[key]
            if not _is_int(val) or not (lo <= val <= hi):
                return None, f"{key} must be an integer between {lo} and {hi}"
            validated[key] = val
    if "daily_budget_usd_micro" in payload:
        bval = payload["daily_budget_usd_micro"]
        if bval is not None and (not _is_int(bval) or bval < 0):
            return None, "daily_budget_usd_micro must be null or a non-negative integer"
        validated["daily_budget_usd_micro"] = bval
    for bkey in ("dynamic_effort_enabled", "enable_daytime_alerts", "read_only_when_due"):
        if bkey in payload:
            if not isinstance(payload[bkey], bool):
                return None, f"{bkey} must be a boolean"
            validated[bkey] = payload[bkey]
    return validated, None


def _intent_dict(rec: IntentRecord) -> dict[str, Any]:
    return {"i": rec.i, "kind": rec.kind.value, "target": rec.target, "value": rec.value, "at_ms": rec.at_ms, "expires_ms": rec.expires_ms, "supersedes": rec.supersedes}


def _handle_put_settings(rt: AppRuntime, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    validated, verr = _validate_settings_update(payload, rt.config)
    if verr or validated is None:
        return 400, {"error": verr or "validation failed"}
    settings_path = Path(rt.data_root) / "user_settings.json"
    existing = read_json_file(settings_path, {})
    merged = dict(existing) if isinstance(existing, dict) else {}
    merged.update({k: (list(v) if isinstance(v, tuple) else v) for k, v in validated.items()})
    atomic_write_json(settings_path, merged)
    updated_cfg = rt.config.model_copy(update=validated)
    rt.config = updated_cfg
    if rt.budget is not None and callable(getattr(rt.budget, "update_config", None)):
        rt.budget.update_config(updated_cfg)
    return 200, _settings_payload(rt)


def _handle_create_intent(rt: AppRuntime, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    raw_kind = str(payload.get("kind") or "").strip().lower()
    target = str(payload.get("target") or "").strip()
    raw_val = payload.get("value")
    value = "" if raw_val is None else str(raw_val).strip()
    if not target:
        return 400, {"error": "target is required"}
    exp_raw = payload.get("expires_days")
    if exp_raw is not None and (not _is_int(exp_raw) or exp_raw < 1):
        return 400, {"error": "expires_days must be an integer >= 1"}
    if raw_kind == "watch":
        return 201, create_watch_intent(rt, target=target, query=(value or target), expires_days=exp_raw or 7)
    kind = {"preference": IntentKind.RULE, "rule": IntentKind.RULE, "boundary": IntentKind.BOUNDARY}.get(raw_kind)
    if kind is None:
        return 400, {"error": "kind must be preference, rule, boundary, or watch"}
    norm_val, nerr = _normalize_intent_value(target, value)
    if nerr or norm_val is None:
        return 400, {"error": nerr or "invalid value"}
    now_ms = rt.clock.now_ms()
    saved = rt.radar_store.append_intent(IntentRecord(owner="user", target=target, kind=kind, at_ms=now_ms, expires_ms=(now_ms + exp_raw * _MS_PER_DAY) if exp_raw is not None else None, value=norm_val))
    return 201, _intent_dict(saved)


def _handle_delete_intent(rt: AppRuntime, path: str) -> tuple[int, dict[str, Any]]:
    raw_id = unquote(path[len("/api/intents/") :].strip("/"))
    try:
        intent_id = int(raw_id)
    except ValueError:
        return 400, {"error": f"invalid intent id: {raw_id}"}
    if intent_id <= 0:
        return 400, {"error": f"invalid intent id: {raw_id}"}
    now_ms = rt.clock.now_ms()
    target_rec = next((r for r in rt.radar_store.load_active_intents("user", now_ms) if r.i == intent_id), None)
    if target_rec is None:
        return 404, {"error": f"active intent not found: {intent_id}"}
    tombstone = rt.radar_store.append_intent(IntentRecord(owner=target_rec.owner, target=target_rec.target, kind=target_rec.kind, at_ms=max(now_ms, target_rec.at_ms), expires_ms=None, supersedes=intent_id, value=None))
    return 200, {"deleted": True, "i": intent_id, "superseded_by": tombstone.i}


def _handle_feedback(rt: AppRuntime, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    signal = str(payload.get("signal") or "").strip().lower()
    if signal not in {"useful", "not_interested", "mute"}:
        return 400, {"error": "signal must be useful, not_interested, or mute"}
    label = str(payload.get("title") or "").strip() or str(payload.get("tid") or "").strip()
    if not label:
        return 400, {"error": "title or tid is required"}
    note = str(payload.get("note") or "").strip()
    now_ms = rt.clock.now_ms()
    sibling_targets = {label, f"demote:{label}", f"exclude:{label}"}
    for prev in rt.radar_store.load_active_intents("user", now_ms):
        if prev.target in sibling_targets and prev.i is not None and prev.kind in {IntentKind.RULE, IntentKind.BOUNDARY}:
            rt.radar_store.append_intent(IntentRecord(owner=prev.owner, target=prev.target, kind=prev.kind, at_ms=max(now_ms, prev.at_ms), expires_ms=None, supersedes=prev.i, value=None))
    kind, target = {"useful": (IntentKind.RULE, label), "not_interested": (IntentKind.RULE, f"demote:{label}"), "mute": (IntentKind.BOUNDARY, f"exclude:{label}")}[signal]
    val = json.dumps({"keywords": [label], "signal": signal, "note": note or f"card_feedback:{signal}"}, ensure_ascii=False)
    saved = rt.radar_store.append_intent(IntentRecord(owner="user", target=target, kind=kind, at_ms=now_ms, value=val))
    return 201, {"status": "ok", "signal": signal, "intent": _intent_dict(saved)}


def _handle_sources(rt: AppRuntime) -> tuple[int, dict[str, Any]]:
    now_ms = rt.clock.now_ms()
    dist_fn = getattr(rt.radar_store, "list_distinct_sources", None)
    sources = list(dist_fn()) if callable(dist_fn) else sorted({a.source for a in rt.radar_store.list_artifacts(limit=5000)})
    cov_by_src = {c.source: c for c in (summarize_coverage_snapshot(rt.ops_store, rt.clock, sources) if rt.ops_store is not None else ())}
    out = [
        {
            "source": src, "channel": cov.channel if cov else "*",
            "status": cov.status.value if cov else CoverageStatus.PARTIAL.value,
            "collected_count": cov.collected_count if cov else 0, "expected_median": cov.expected_median if cov else 0.0,
            "comment_nonempty_rate": cov.comment_nonempty_rate if cov else None, "subtitle_rate": cov.subtitle_rate if cov else None,
            "note": cov.note if cov else "暂无健康度记录", "recorded_ms": getattr(cov, "recorded_ms", None),
        }
        for src in sources for cov in (cov_by_src.get(src),)
    ]
    overall = CoverageStatus.COMPLETE.value if (out and all(x["status"] == CoverageStatus.COMPLETE.value for x in out)) else CoverageStatus.PARTIAL.value
    a_max, _ = rt.radar_store.max_watermarks()
    return 200, {"sources": out, "coverage": overall, "captured_ms": now_ms, "a_max": int(a_max), "issues": count_issues(rt)}


def _handle_trigger_sync(rt: AppRuntime, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
    payload, err = _parse_json_object(body_bytes)
    if err or payload is None:
        return 400, {"error": err or "invalid JSON"}
    for flag in ("respect_schedule", "force_publish"):
        if flag in payload and not isinstance(payload[flag], bool):
            return 400, {"error": f"{flag} must be a boolean"}
    force_publish = bool(payload.get("force_publish", False))
    respect_schedule = False if force_publish else bool(payload.get("respect_schedule", True))
    return start_manual_sync(rt, respect_schedule=respect_schedule, force_publish=force_publish)


def dispatch_settings_route(method: str, path: str, query_string: str, body_bytes: bytes, rt: AppRuntime) -> tuple[int, dict[str, Any]] | None:
    """Handle settings, intents, feedback, sources, sync, and push endpoints; return None if unmatched."""
    if path == "/api/settings" and method in {"GET", "PUT"}:
        return (200, _settings_payload(rt)) if method == "GET" else _handle_put_settings(rt, body_bytes)
    if path == "/api/intents" and method in {"GET", "POST"}:
        return (200, {"intents": [_intent_dict(r) for r in rt.radar_store.load_active_intents("user", rt.clock.now_ms())]}) if method == "GET" else _handle_create_intent(rt, body_bytes)
    if method == "POST" and path == "/api/intents/import-v1":
        const_path = os.environ.get("INFORADAR_V1_CONSTITUTION") or str(Path.home() / "info-radar" / "data" / "constitution.md")
        return (200, import_v1_intents(rt, const_path, owner="user")) if Path(const_path).is_file() else (404, {"error": "V1 constitution file not found"})
    if method == "DELETE" and path.startswith("/api/intents/"):
        return _handle_delete_intent(rt, path)
    if method == "POST" and path == "/api/feedback":
        return _handle_feedback(rt, body_bytes)
    if method == "GET" and path == "/api/sources":
        return _handle_sources(rt)
    if path == "/api/actions/sync" and method in {"GET", "POST"}:
        return _handle_trigger_sync(rt, body_bytes) if method == "POST" else (200, get_sync_state(rt))
    if path == "/api/push/status" and method == "GET":
        return handle_push_request("GET", query_string, body_bytes, rt)
    return handle_push_request(method, query_string, body_bytes, rt) if (path == "/api/push/subscribe" and method in {"POST", "DELETE"}) else None
