"""Usecase: native collector orchestration, single-flight status, direct ingest, V1 import."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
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
from inforadar.usecases.collect_health import record_artifact_source_health
from inforadar.usecases.ingest import ingest_artifacts_direct, ingest_from_source

_COLLECT_LOCK = threading.Lock()
_NULL_LOCK = threading.Lock()
_COLLECT_EMPTY: dict[str, Any] = {
    "running": False, "active_source": None,
    "last_started_ms": None, "last_finished_ms": None,
    "last_result": None, "last_error": None,
}
_COLLECT_STATE: dict[str, Any] = dict(_COLLECT_EMPTY)


def reset_collect_state() -> None:
    """Reset module-level native collect state (intended for unit tests)."""
    with _COLLECT_LOCK:
        _COLLECT_STATE.clear(); _COLLECT_STATE.update(_COLLECT_EMPTY)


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
    if source_config_store is not None and isinstance(updates := getattr(raw, "cursor_updates", None), Mapping) and updates and callable(setter := getattr(source_config_store, "set_collector_kv", None)):
        for k, v in updates.items(): setter(str(k), str(v))
    for cb in getattr(raw, "on_commit", None) or ():
        if callable(cb): cb()


def _resolve_truthful_status(raw_status: Any, errs: Sequence[str], ingested: int) -> CoverageStatus:
    if errs:
        return CoverageStatus.PARTIAL if ingested > 0 else CoverageStatus.DEGRADED
    s = str(raw_status or "").strip().lower()
    if s in {"error", "unavailable"}:
        return CoverageStatus.UNAVAILABLE
    return CoverageStatus.DEGRADED if s == "degraded" else (CoverageStatus.PARTIAL if s == "partial" else CoverageStatus.COMPLETE)


def _is_legacy_source(collector: Any) -> bool:
    return callable(getattr(collector, "fetch_batch", None)) and callable(getattr(collector, "sweep_revisions", None))


def _fetch_native_raw(name: str, collector: Any, limit: int) -> tuple[str, Any, int]:
    """Pure fetch call safe to execute in worker threads (zero DB writes)."""
    t0 = time.monotonic()
    collect_fn = getattr(collector, "collect", None)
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
        return "collect", raw, max(0, int((time.monotonic() - t0) * 1000))
    collect_all_fn = getattr(collector, "collect_all", None)
    if callable(collect_all_fn):
        raw = collect_all_fn(limit_per_channel=min(limit, 200))
        if inspect.isawaitable(raw):
            raw = asyncio.run(raw)
        return "collect_all", raw, max(0, int((time.monotonic() - t0) * 1000))
    raise TypeError(f"collector '{name}' exposes neither fetch_batch/sweep_revisions nor collect()")


def _fetch_native_safe(name: str, collector: Any, limit: int) -> tuple[bool, Any]:
    try:
        return True, _fetch_native_raw(name, collector, limit)
    except Exception as exc:
        return False, exc


def _ingest_native_raw(
    name: str, kind: str, raw: Any, duration_ms: int, radar_store: RadarStorePort,
    ops_store: OpsStorePort, clock: ClockPort, config: RuntimeConfig, source_config_store: Any,
) -> dict[str, Any]:
    """Commit fetched artifacts, cursors, on_commit hooks, and health on the calling thread."""
    stream, now_ms = f"native:{name}", clock.now_ms()
    if kind == "collect_all":
        items = tuple(raw or ())
        rep = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=stream, source_name=name)
        record_artifact_source_health(name, items, rep.coverage.status, rep.coverage.note, ops_store, now_ms, source_config_store=source_config_store)
        return {"source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count, "revision_count": 0, "duration_ms": duration_ms, "note": rep.coverage.note}
    if hasattr(raw, "artifacts") and not isinstance(raw, Mapping):
        items = tuple(getattr(raw, "artifacts") or ())
        errs = tuple(str(e)[:200] for e in (getattr(raw, "errors", None) or ()))
        ingested = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=stream, source_name=name).ingested_count if items else 0
        _commit_cursor_updates(source_config_store, raw)
        st_enum = _resolve_truthful_status(getattr(raw, "status", None), errs, ingested)
        note = "; ".join(errs)[:200] if errs else ("采样正常（本窗口无新增）" if ingested == 0 else "")
        if not items or st_enum != CoverageStatus.COMPLETE:
            ops_store.record_source_health(SourceCoverage(source=name, channel="*", status=st_enum, collected_count=ingested, note=note, recorded_ms=now_ms), now_ms)
        record_artifact_source_health(name, items, st_enum, note, ops_store, now_ms, source_config_store=source_config_store)
        return {"source": name, "status": st_enum.value, "ingested_count": ingested, "fetched_count": int(getattr(raw, "fetched_count", len(items)) or 0), "errors": list(errs), "duration_ms": duration_ms, "note": note}
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        rep = ingest_artifacts_direct(raw, radar_store, ops_store, clock, config, stream=stream, source_name=name)
        record_artifact_source_health(name, raw, rep.coverage.status, rep.coverage.note, ops_store, now_ms, source_config_store=source_config_store)
        return {"source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count, "revision_count": 0, "duration_ms": duration_ms, "note": rep.coverage.note}
    if isinstance(raw, Mapping):
        items = raw.get("artifacts") or ()
        errs = tuple(str(e)[:200] for e in (raw.get("errors") or ()))
        ingested = ingest_artifacts_direct(items, radar_store, ops_store, clock, config, stream=stream, source_name=name).ingested_count if items else int(raw.get("ingested_count", 0))
        _commit_cursor_updates(source_config_store, SimpleNamespace(cursor_updates=raw.get("cursor_updates")) if "cursor_updates" in raw else None)
        st_enum = _resolve_truthful_status(raw.get("status"), errs, ingested)
        note = str(raw.get("note", "") or ("; ".join(errs)))[:200] or ("采样正常（本窗口无新增）" if ingested == 0 and not errs else "")
        if not items or st_enum != CoverageStatus.COMPLETE:
            ops_store.record_source_health(SourceCoverage(source=name, channel="*", status=st_enum, collected_count=int(raw.get("collected_count", ingested)), note=note, recorded_ms=now_ms), now_ms)
        record_artifact_source_health(name, items, st_enum, note, ops_store, now_ms, source_config_store=source_config_store)
        return {"source": name, "status": st_enum.value, "ingested_count": ingested, "duration_ms": duration_ms, "note": note}
    raise TypeError(f"collector '{name}' returned unsupported result type: {type(raw).__name__}")


def _run_legacy_collector(
    name: str, collector: Any, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, limit: int, source_config_store: Any,
) -> dict[str, Any]:
    t0 = time.monotonic()
    rep = ingest_from_source(source_port=collector, radar_store=radar_store, ops_store=ops_store, clock=clock, config=config, stream=f"native:{name}", source_name=name, max_items=limit)
    _commit_cursor_updates(source_config_store, getattr(collector, "last_result", None))
    return {"source": name, "status": rep.coverage.status.value, "ingested_count": rep.ingested_count, "revision_count": rep.revision_count, "cursor": rep.cursor, "duration_ms": max(0, int((time.monotonic() - t0) * 1000)), "note": rep.coverage.note}


def run_native_collectors(
    collectors: Mapping[str, Any], *, radar_store: RadarStorePort, ops_store: OpsStorePort,
    clock: ClockPort, config: RuntimeConfig, source: str | None = None,
    limit: int = 500, on_source_start: Callable[[str], None] | None = None,
    on_source_done: Callable[[str, int, int], None] | None = None,
    source_config_store: Any = None,
) -> dict[str, Any]:
    """Run native collectors concurrently (pure fetch) with serial deterministic ingest."""
    if source:
        if source not in collectors:
            raise KeyError(f"unknown native source: {source}")
        targets = [(source, collectors[source])]
    else:
        targets = list(collectors.items())

    enabled = [(n, c) for n, c in targets if source or getattr(c, "enabled", True)]
    native_targets = [(n, c) for n, c in enabled if not _is_legacy_source(c)]
    fetched: dict[str, tuple[bool, Any]] = {}
    started_ms = clock.now_ms()
    if len(native_targets) > 1:
        with ThreadPoolExecutor(max_workers=min(4, len(native_targets))) as pool:
            futs = {n: pool.submit(_fetch_native_safe, n, c, limit) for n, c in native_targets}
            fetched = {n: fut.result() for n, fut in futs.items()}

    results: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    total_ingested = 0
    total_targets = len(targets)

    for done_idx, (name, collector) in enumerate(targets, 1):
        if not getattr(collector, "enabled", True) and not source:
            results[name] = {"source": name, "status": "skipped", "ingested_count": 0, "note": "disabled"}
        else:
            if on_source_start is not None:
                on_source_start(name)
            try:
                if name in fetched:
                    ok, payload = fetched[name]
                    if not ok:
                        raise payload
                    res = _ingest_native_raw(name, *payload, radar_store, ops_store, clock, config, source_config_store)
                elif _is_legacy_source(collector):
                    res = _run_legacy_collector(name, collector, radar_store, ops_store, clock, config, limit, source_config_store)
                else:
                    res = _ingest_native_raw(name, *_fetch_native_raw(name, collector, limit), radar_store, ops_store, clock, config, source_config_store)
                results[name] = res
                total_ingested += int(res.get("ingested_count", 0))
                if res.get("status") in {CoverageStatus.UNAVAILABLE.value, CoverageStatus.DEGRADED.value}:
                    errors.extend(f"{name}: {e}" for e in (res.get("errors") or ()))
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"[:200]
                errors.append(f"{name}: {err_msg}")
                ops_store.record_source_health(SourceCoverage(source=name, channel="*", status=CoverageStatus.UNAVAILABLE, collected_count=0, note=err_msg), clock.now_ms())
                results[name] = {"source": name, "status": CoverageStatus.UNAVAILABLE.value, "ingested_count": 0, "error": err_msg}
        if on_source_done is not None:
            try:
                on_source_done(name, done_idx, total_targets)
            except Exception:
                pass

    return {"started_ms": started_ms, "finished_ms": clock.now_ms(), "requested_source": source, "total_ingested": total_ingested, "error_count": len(errors), "errors": errors, "sources": results}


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
            with _COLLECT_LOCK: _COLLECT_STATE["active_source"] = src_name
        try:
            with write_lock if write_lock is not None else _NULL_LOCK:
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
