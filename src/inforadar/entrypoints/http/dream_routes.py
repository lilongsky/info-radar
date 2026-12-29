"""HTTP route dispatcher for constrained Dreaming proposals and maintenance status."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from inforadar.usecases.dream import (
    confirm_dream_proposal,
    list_dream_proposals,
    reject_dream_proposal,
    run_dreaming,
)

_MAINTENANCE_FILENAME = "maintenance_status.json"


def _parse_json_object(body_bytes: bytes) -> tuple[dict[str, Any] | None, str | None]:
    if not body_bytes:
        return {}, None
    try:
        obj = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        return None, f"invalid JSON: {exc}"
    return (obj, None) if isinstance(obj, dict) else (None, "JSON body must be an object")


def _serialize_sentinel(item: Any) -> dict[str, Any]:
    if hasattr(item, "model_dump"):
        return item.model_dump(mode="json")
    if isinstance(item, dict):
        return dict(item)
    return {"value": str(item)}


def _maintenance_status_payload(rt: Any) -> dict[str, Any]:
    data_root = Path(rt.data_root)
    status_path = data_root / _MAINTENANCE_FILENAME
    last_report: dict[str, Any] | None = None
    if status_path.is_file():
        try:
            loaded = json.loads(status_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                last_report = loaded
        except (OSError, ValueError):
            last_report = None

    ops_store = getattr(rt, "ops_store", None)
    list_sentinels = getattr(ops_store, "list_sentinel_metrics", None)
    list_alerts = getattr(ops_store, "list_alert_states", None)
    count_quar = getattr(ops_store, "count_quarantined", None)

    sentinels: list[dict[str, Any]] = []
    if callable(list_sentinels):
        try:
            sentinels = [_serialize_sentinel(x) for x in list_sentinels(limit=14)]
        except Exception:
            sentinels = []

    alert_states: list[dict[str, Any]] = []
    if callable(list_alerts):
        try:
            for row in list_alerts():
                if isinstance(row, (tuple, list)) and len(row) >= 3:
                    alert_states.append({"key": str(row[0]), "state": str(row[1]), "updated_ms": int(row[2])})
        except Exception:
            alert_states = []

    quarantined_count = 0
    if callable(count_quar):
        try:
            quarantined_count = int(count_quar())
        except Exception:
            quarantined_count = 0

    return {
        "exists": last_report is not None,
        "last_run": last_report,
        "sentinel_metrics": sentinels,
        "alert_states": alert_states,
        "quarantined_count": quarantined_count,
    }


def dispatch_dream_route(
    method: str,
    path: str,
    query_string: str,
    body_bytes: bytes,
    rt: Any,
) -> tuple[int, dict[str, Any]] | None:
    """Dispatch `/api/dream/*` and `/api/maintenance/status` routes."""
    _ = query_string
    upper = method.upper()
    if upper == "GET" and path == "/api/dream/proposals":
        return 200, list_dream_proposals(Path(rt.data_root), int(rt.clock.now_ms()))

    if upper == "POST" and path == "/api/dream/run":
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        try:
            lookback_days = max(1, min(90, int(payload.get("lookback_days", 14))))
            ttl_days = max(1, min(30, int(payload.get("proposal_ttl_days", 7))))
        except (TypeError, ValueError):
            return 400, {"error": "lookback_days and proposal_ttl_days must be integers"}
        deterministic = bool(payload.get("deterministic", False))
        res = run_dreaming(
            rt.radar_store,
            getattr(rt, "derived_store", None),
            rt.clock,
            getattr(rt, "config", None),
            data_root=Path(rt.data_root),
            lookback_days=lookback_days,
            proposal_ttl_days=ttl_days,
            synthesizer=None if deterministic else getattr(rt, "synthesizer", None),
        )
        return 200, res

    if upper == "POST" and path.startswith("/api/dream/proposals/"):
        rest = path[len("/api/dream/proposals/") :].strip("/").split("/")
        if len(rest) != 2 or not rest[0] or rest[1] not in {"confirm", "reject"}:
            return 400, {"error": "expected /api/dream/proposals/<id>/(confirm|reject)"}
        proposal_id, action = unquote(rest[0]), rest[1]
        if action == "confirm":
            try:
                return 200, confirm_dream_proposal(
                    rt.radar_store, getattr(rt, "derived_store", None), rt.clock, Path(rt.data_root), proposal_id,
                )
            except KeyError as exc:
                return 404, {"error": str(exc)}
            except ValueError as exc:
                return 409, {"error": str(exc)}
        payload, err = _parse_json_object(body_bytes)
        if err or payload is None:
            return 400, {"error": err or "invalid JSON"}
        try:
            return 200, reject_dream_proposal(
                Path(rt.data_root), rt.clock, proposal_id, reason=str(payload.get("reason") or ""),
            )
        except KeyError as exc:
            return 404, {"error": str(exc)}
        except ValueError as exc:
            return 409, {"error": str(exc)}

    if upper == "GET" and path == "/api/maintenance/status":
        return 200, _maintenance_status_payload(rt)

    return None
