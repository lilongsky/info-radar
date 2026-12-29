"""Usecase: native collector orchestration, single-flight status, direct ingest, V1 import."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import threading
from collections.abc import Callable, Mapping, Sequence
from types import SimpleNamespace
from typing import Any

from inforadar.contracts.artifact import (
    ArtifactBody, ArtifactEnvelope, ArtifactScope, CommentItem, StorageTier,
)
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SourceCoverage
from inforadar.contracts.sources import V1SourceImportReport
from inforadar.ports.clock import ClockPort
from inforadar.ports.store import OpsStorePort, RadarStorePort
from inforadar.usecases.ingest import ingest_artifacts_direct, ingest_from_source

_COLLECT_LOCK = threading.Lock()
_COLLECT_EMPTY: dict[str, Any] = {
    "running": False, "active_source": None,
    "last_started_ms": None, "last_finished_ms": None,
    "last_result": None, "last_error": None,
}
_COLLECT_STATE: dict[str, Any] = dict(_COLLECT_EMPTY)


def reset_collect_state() -> None:
    """Reset module-level native collect state (intended for unit tests)."""
    with _COLLECT_LOCK:
        _COLLECT_STATE.clear()
        _COLLECT_STATE.update(_COLLECT_EMPTY)


def get_collect_state(available_sources: Sequence[str] = ()) -> dict[str, Any]:
    """Return a snapshot of the current native collector run state."""
    with _COLLECT_LOCK:
        snap = dict(_COLLECT_STATE)
    snap["available_sources"] = list(available_sources)
    return snap


def _try_mark_running(source: str | None, now_ms: int) -> bool:
    with _COLLECT_LOCK:
        if _COLLECT_STATE["running"]:
            return False
        _COLLECT_STATE.update({"running": True, "active_source": source or "all", "last_started_ms": now_ms, "last_error": None})
        return True


def _finish_collect_state(now_ms: int, *, result: dict[str, Any] | None = None, error: str | None = None) -> None:
    with _COLLECT_LOCK:
        _COLLECT_STATE.update({"running": False, "active_source": None, "last_finished_ms": now_ms, "last_result": result, "last_error": error})


_EMAIL_SOURCES = frozenset({"email", "mail", "apple_mail", "imap"})


def _commit_cursor_updates(source_config_store: Any, raw: Any) -> None:
    if source_config_store is not None and isinstance(updates := getattr(raw, "cursor_updates", None), Mapping) and updates:
        if callable(setter := getattr(source_config_store, "set_collector_kv", None)):
            for k, v in updates.items():
                setter(str(k), str(v))
    for cb in getattr(raw, "on_commit", None) or ():
        if callable(cb):
            cb()


def _resolve_truthful_status(raw_status: Any, errs: Sequence[str], ingested: int) -> CoverageStatus:
    if errs:
        return CoverageStatus.PARTIAL if ingested > 0 else CoverageStatus.DEGRADED
    s = str(raw_status or "").strip().lower()
    if s in {"error", "unavailable"}:
        return CoverageStatus.UNAVAILABLE
    if s == "degraded":
        return CoverageStatus.DEGRADED
    if s == "partial":
        return CoverageStatus.PARTIAL
    return CoverageStatus.COMPLETE if ingested > 0 else CoverageStatus.PARTIAL


def _run_one_collector(
    name: str, collector: Any, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, *, limit: int = 500, source_config_store: Any = None,
) -> dict[str, Any]:
    """Execute one collector cleanly, supporting either ArtifactSourcePort or custom collect()."""
    start_ms = clock.now_ms()
    if callable(getattr(collector, "fetch_batch", None)) and callable(getattr(collector, "sweep_revisions", None)):
        rep = ingest_from_source(
            source_port=collector, radar_store=radar_store, ops_store=ops_store,
            clock=clock, config=config, stream=f"native:{name}", source_name=name, max_items=limit,
        )
        _commit_cursor_updates(source_config_store, getattr(collector, "last_result", None))
        return {
            "source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count,
            "revision_count": rep.revision_count, "cursor": rep.cursor,
            "duration_ms": max(0, clock.now_ms() - start_ms), "note": rep.coverage.note,
        }
    collect_fn = getattr(collector, "collect", None)
    if not callable(collect_fn):
        collect_all_fn = getattr(collector, "collect_all", None)
        if callable(collect_all_fn):
            raw = collect_all_fn(limit_per_channel=min(limit, 200))
            if inspect.isawaitable(raw):
                raw = asyncio.run(raw)
            items = tuple(raw or ())
            rep = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=f"native:{name}", source_name=name)
            return {
                "source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count,
                "revision_count": 0, "duration_ms": max(0, clock.now_ms() - start_ms), "note": rep.coverage.note,
            }
    if callable(collect_fn):
        kwargs: dict[str, Any] = {"limit": limit}
        try:
            if "defer_archive" in inspect.signature(collect_fn).parameters:
                kwargs["defer_archive"] = True
        except (TypeError, ValueError):
            pass
        raw = collect_fn(**kwargs)
        if inspect.isawaitable(raw):
            raw = asyncio.run(raw)
        if hasattr(raw, "artifacts") and not isinstance(raw, Mapping):
            items = tuple(getattr(raw, "artifacts") or ())
            errs = tuple(str(e)[:200] for e in (getattr(raw, "errors", None) or ()))
            raw_status = getattr(raw, "status", None)
            ingested = 0
            if items:
                rep = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=f"native:{name}", source_name=name)
                ingested = rep.ingested_count
            _commit_cursor_updates(source_config_store, raw)
            st_enum = _resolve_truthful_status(raw_status, errs, ingested)
            note = "; ".join(errs)[:200] if errs else ("本窗口无新增入库条目" if ingested == 0 else "")
            if not items or st_enum != CoverageStatus.COMPLETE:
                ops_store.record_source_health(SourceCoverage(source=name, channel="*", status=st_enum, collected_count=ingested, note=note), clock.now_ms())
            return {
                "source": name, "status": st_enum.value, "ingested_count": ingested,
                "fetched_count": int(getattr(raw, "fetched_count", len(items)) or 0),
                "errors": list(errs), "duration_ms": max(0, clock.now_ms() - start_ms), "note": note,
            }
        if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
            rep = ingest_artifacts_direct(raw, radar_store, ops_store, clock, config, stream=f"native:{name}", source_name=name)
            return {
                "source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count,
                "revision_count": 0, "duration_ms": max(0, clock.now_ms() - start_ms), "note": rep.coverage.note,
            }
        if isinstance(raw, Mapping):
            items = raw.get("artifacts") or ()
            errs = tuple(str(e)[:200] for e in (raw.get("errors") or ()))
            ingested = int(raw.get("ingested_count", 0))
            if items:
                rep = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=f"native:{name}", source_name=name)
                ingested = rep.ingested_count
            _commit_cursor_updates(source_config_store, SimpleNamespace(cursor_updates=raw.get("cursor_updates")) if "cursor_updates" in raw else None)
            st_enum = _resolve_truthful_status(raw.get("status"), errs, ingested)
            note = str(raw.get("note", "") or ("; ".join(errs)))[:200]
            if not items or st_enum != CoverageStatus.COMPLETE:
                ops_store.record_source_health(SourceCoverage(source=name, channel="*", status=st_enum, collected_count=int(raw.get("collected_count", ingested)), note=note), clock.now_ms())
            return {
                "source": name, "status": st_enum.value, "ingested_count": ingested,
                "duration_ms": max(0, clock.now_ms() - start_ms), "note": note,
            }
    raise TypeError(f"collector '{name}' exposes neither fetch_batch/sweep_revisions nor collect()")


def run_native_collectors(
    collectors: Mapping[str, Any], *, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, source: str | None = None,
    limit: int = 500, on_source_start: Callable[[str], None] | None = None,
    source_config_store: Any = None,
) -> dict[str, Any]:
    """Run one or all native collectors with graceful per-source error isolation."""
    if source:
        if source not in collectors:
            raise KeyError(f"unknown native source: {source}")
        targets = [(source, collectors[source])]
    else:
        targets = list(collectors.items())

    results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    total_ingested = 0
    started_ms = clock.now_ms()

    for name, collector in targets:
        if not getattr(collector, "enabled", True) and not source:
            results[name] = {"source": name, "status": "skipped", "ingested_count": 0, "note": "disabled"}
            continue
        if on_source_start is not None:
            on_source_start(name)
        try:
            res = _run_one_collector(name, collector, radar_store, ops_store, clock, config, limit=limit, source_config_store=source_config_store)
            results[name] = res
            total_ingested += int(res.get("ingested_count", 0))
            if res.get("status") in {CoverageStatus.UNAVAILABLE.value, CoverageStatus.DEGRADED.value}:
                errors.extend(f"{name}: {e}" for e in (res.get("errors") or ()))
        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"[:200]
            errors.append(f"{name}: {err_msg}")
            ops_store.record_source_health(
                SourceCoverage(source=name, channel="*", status=CoverageStatus.UNAVAILABLE, collected_count=0, note=err_msg),
                clock.now_ms(),
            )
            results[name] = {"source": name, "status": CoverageStatus.UNAVAILABLE.value, "ingested_count": 0, "error": err_msg}

    return {
        "started_ms": started_ms, "finished_ms": clock.now_ms(), "requested_source": source,
        "total_ingested": total_ingested, "error_count": len(errors), "errors": errors, "sources": results,
    }


def start_native_collect_async(
    collectors: Mapping[str, Any], *, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, source: str | None = None,
    limit: int = 500, write_lock: Any = None, source_config_store: Any = None,
) -> tuple[bool, dict[str, Any]]:
    """Start a single-flight background native collection run."""
    if source and source not in collectors:
        raise KeyError(f"unknown native source: {source}")
    if not _try_mark_running(source, clock.now_ms()):
        return False, get_collect_state(list(collectors))

    def _worker() -> None:
        def _mark_active(src_name: str) -> None:
            with _COLLECT_LOCK:
                _COLLECT_STATE["active_source"] = src_name

        try:
            if write_lock is not None:
                with write_lock:
                    res = run_native_collectors(collectors, radar_store=radar_store, ops_store=ops_store, clock=clock, config=config, source=source, limit=limit, on_source_start=_mark_active, source_config_store=source_config_store)
            else:
                res = run_native_collectors(collectors, radar_store=radar_store, ops_store=ops_store, clock=clock, config=config, source=source, limit=limit, on_source_start=_mark_active, source_config_store=source_config_store)
            _finish_collect_state(clock.now_ms(), result=res, error=None)
        except Exception as exc:
            _finish_collect_state(clock.now_ms(), error=f"{type(exc).__name__}: {exc}"[:240])

    threading.Thread(target=_worker, daemon=True, name="radar-native-collect").start()
    return True, get_collect_state(list(collectors))


def _coerce_scope(raw_scope: Any, default: ArtifactScope) -> ArtifactScope:
    if raw_scope in (None, ""):
        return default
    val = str(raw_scope).strip().lower()
    if val in {s.value for s in ArtifactScope}:
        return ArtifactScope(val)
    raise ValueError(f"invalid scope '{raw_scope}'; expected public, private, or local")


def _build_direct_envelope(
    item: Mapping[str, Any], *, now_ms: int,
    default_source: str, default_channel: str, default_scope: ArtifactScope,
) -> ArtifactEnvelope:
    source = str(item.get("source") or default_source).strip()
    channel = str(item.get("channel") or default_channel).strip()
    title = str(item.get("title") or "").strip() or None
    text = str(item.get("text") or item.get("content") or item.get("note") or "").strip()
    url = str(item.get("url") or "").strip() or None
    if not text and not title and not url:
        raise ValueError("each ingest item requires at least one of title, text, content, note, or url")
    scope = ArtifactScope.LOCAL if (source.lower() in _EMAIL_SOURCES or default_scope == ArtifactScope.LOCAL) else _coerce_scope(item.get("scope"), default_scope)
    raw_native = str(item.get("native_id") or "").strip() or hashlib.sha256(f"{source}|{channel}|{url or ''}|{title or ''}|{text}".encode("utf-8")).hexdigest()[:24]
    rev = int(item.get("rev", 1))
    if rev <= 0:
        raise ValueError("rev must be > 0")
    posted_ms = int(item["posted_ms"]) if item.get("posted_ms") is not None else now_ms
    tags = tuple(str(t).strip() for t in (item.get("tags") or ()) if str(t).strip()) if isinstance(item.get("tags"), (list, tuple)) else ()
    subs = tuple(str(s) for s in (item.get("subtitles") or ()) if str(s)) if isinstance(item.get("subtitles"), (list, tuple)) else ()
    comments = tuple(
        CommentItem(comment_id=str(c.get("comment_id") or f"c-{i}"), author=str(c.get("author") or ""), text=str(c["text"]), likes=int(c.get("likes", 0) or 0))
        for i, c in enumerate(item.get("hot_comments") or ())
        if isinstance(c, Mapping) and str(c.get("text") or "").strip()
    )
    uid = hashlib.sha256(f"{source}|{channel}|{raw_native}|r{rev}".encode("utf-8")).hexdigest()
    body = ArtifactBody(
        title=title, text=text or (title or url or ""),
        author=(str(item.get("author")).strip() or None) if item.get("author") is not None else None,
        url=url, canonical_url=url,
        quote_text=(str(item.get("quote_text")).strip() or None) if item.get("quote_text") is not None else None,
        subtitles=subs, hot_comments=comments, tags=tags,
    )
    return ArtifactEnvelope(
        uid=uid, source=source, channel=channel, native_id=raw_native, rev=rev,
        posted_ms=posted_ms, received_ms=now_ms, known_ms=now_ms,
        scope=scope, storage=StorageTier.HOT, body=body,
    )


def ingest_direct_payload(
    payload: Mapping[str, Any], *, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, is_shortcut: bool = False,
) -> dict[str, Any]:
    """Validate and ingest direct/shortcut JSON payload into radar_store."""
    now_ms = clock.now_ms()
    default_source = "shortcut" if is_shortcut else "manual_ingest"
    default_channel = "shortcut" if is_shortcut else "direct"
    batch_source = str(payload.get("source") or default_source).strip()
    batch_channel = str(payload.get("channel") or default_channel).strip()
    batch_scope = ArtifactScope.LOCAL if batch_source.lower() in _EMAIL_SOURCES else _coerce_scope(payload.get("scope"), ArtifactScope.PRIVATE)
    raw_items = payload.get("items")
    if raw_items is not None:
        if not isinstance(raw_items, list) or not raw_items:
            raise ValueError("items must be a non-empty list")
        if len(raw_items) > 100:
            raise ValueError("maximum 100 items per direct ingest request")
        item_dicts = raw_items
    else:
        item_dicts = [payload]
    if any(not isinstance(it, Mapping) for it in item_dicts):
        raise ValueError("every ingest item must be a JSON object")
    envelopes = [
        _build_direct_envelope(it, now_ms=now_ms, default_source=batch_source, default_channel=batch_channel, default_scope=batch_scope)
        for it in item_dicts
    ]
    stream = "shortcut_ingest" if is_shortcut else "direct_ingest"
    rep = ingest_artifacts_direct(envelopes, radar_store, ops_store, clock, config, stream=stream, source_name=batch_source)
    return {"stream": rep.stream, "ingested_count": rep.ingested_count, "uids": [e.uid for e in envelopes]}


def run_v1_config_import(
    importer: Any, *, dry_run: bool = True,
    v1_db_path: str | None = None, v1_config_dir: str | None = None, constitution_path: str | None = None,
) -> dict[str, Any]:
    """Invoke injected V1 config importer in dry-run or apply mode."""
    if importer is None:
        raise RuntimeError("V1 config importer is not configured")
    fn = getattr(importer, "import_all", None) if not callable(importer) else importer
    if not callable(fn):
        raise TypeError("importer must be callable or expose import_all()")
    res = fn(dry_run=dry_run, v1_db_path=v1_db_path, v1_config_dir=v1_config_dir, constitution_path=constitution_path)
    if isinstance(res, V1SourceImportReport):
        return res.model_dump(mode="json")
    return dict(res) if isinstance(res, Mapping) else {"result": res}
