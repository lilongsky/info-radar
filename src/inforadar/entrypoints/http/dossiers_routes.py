"""HTTP route dispatcher for read-only isolated V1 topic dossiers."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote

from inforadar.usecases.topic_dossiers import (
    get_topic_dossier,
    import_v1_topic_dossiers,
    list_topic_dossiers,
)


def _clamp_limit(raw: str | None, default: int = 120) -> int:
    if raw is None or not str(raw).strip():
        return default
    try:
        parsed = int(str(raw).strip())
    except ValueError:
        return default
    return max(1, min(600, parsed))


def dispatch_dossiers_route(
    method: str,
    path: str,
    query_string: str,
    body_bytes: bytes,
    rt: Any,
) -> tuple[int, dict[str, Any]] | None:
    """Dispatch `/api/dossiers*` routes, returning `(status, json_body)` or `None`."""
    _ = body_bytes
    upper_method = method.upper()
    if upper_method == "GET" and path == "/api/dossiers":
        qs = parse_qs(query_string)
        query = ((qs.get("q") or [""])[0] or "").strip()
        raw_filter = ((qs.get("filter") or [""])[0] or "").strip().lower()
        filter_kind = raw_filter or ("all" if query else "featured")
        limit = _clamp_limit((qs.get("limit") or [None])[0], default=120)
        return 200, list_topic_dossiers(rt, query=query, filter_kind=filter_kind, limit=limit)

    if upper_method == "POST" and path == "/api/dossiers/import-v1":
        return 200, import_v1_topic_dossiers(Path(rt.data_root))

    if upper_method == "GET" and path.startswith("/api/dossiers/"):
        raw_id = unquote(path[len("/api/dossiers/") :].strip("/"))
        if not raw_id or "/" in raw_id:
            return 400, {"error": "invalid dossier id"}
        detail = get_topic_dossier(rt, raw_id)
        if detail is None:
            return 404, {"error": f"dossier not found: {raw_id}"}
        return 200, detail

    return None
