"""Production operational job helpers: constitution import, vector backfill, sync-and-cycle, CLI ask."""

from __future__ import annotations

import fcntl
import inspect
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

from inforadar.entrypoints.sync_progress import clear_sync_progress, read_sync_progress, should_run_cycle_backup, write_sync_progress
from inforadar.usecases.ask import AskAnswer, ask_radar
from inforadar.usecases.constitution import write_constitution
from inforadar.usecases.constitution_sync import merge_v1_preferences_into_constitution, sync_constitution_to_intents
from inforadar.usecases.maintain import archive_cold_artifacts

_SYNC_LOCK = threading.Lock()
_SYNC_EMPTY: dict[str, Any] = {
    "running": False, "last_started_ms": None, "last_finished_ms": None,
    "last_result": None, "last_error": None,
}
_SYNC_STATE: dict[str, Any] = dict(_SYNC_EMPTY)


def local_day_str(now_ms: int, tz_offset_hours: int) -> str:
    """Format YYYY-MM-DD in the configured local timezone offset."""
    t = time.gmtime((now_ms + tz_offset_hours * 3_600_000) / 1000.0)
    return f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"


def atomic_write_json(path: Path, data: Any) -> None:
    """Atomically write JSON with restrictive 0o600 permissions before os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    encoded = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def read_json_file(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else default
    except (OSError, ValueError):
        return default


def reset_sync_state() -> None:
    """Reset module-level sync state (intended for unit tests)."""
    with _SYNC_LOCK:
        _SYNC_STATE.clear()
        _SYNC_STATE.update(_SYNC_EMPTY)


def get_sync_state(rt: Any = None) -> dict[str, Any]:
    with _SYNC_LOCK:
        state = dict(_SYNC_STATE)
    if rt is not None and getattr(rt, "data_root", None) is not None:
        now_ms = rt.clock.now_ms() if getattr(rt, "clock", None) is not None else 0
        progress = read_sync_progress(rt.data_root, now_ms=now_ms)
        state["progress"] = progress
        if not state["running"] and progress and progress.get("active"):
            fd = _try_acquire_flock(_resolve_sync_lock_path(rt))
            if fd is None:
                state["running"] = True
                state["scheduled"] = True
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)
    return state


def _resolve_sync_lock_path(rt: Any) -> Path:
    env_lock = os.environ.get("INFORADAR_RUNTIME_LOCK", "").strip()
    if env_lock:
        return Path(env_lock)
    data_root = Path(rt.data_root)
    candidate = data_root.parent.parent / "runtime.lock"
    return candidate if candidate.exists() else (data_root / ".sync.lock")


def _try_acquire_flock(lock_path: Path) -> int | None:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except BlockingIOError:
        os.close(fd)
        return None
    except OSError:
        os.close(fd)
        raise


def _find_radar_cli() -> str | None:
    found = shutil.which("radar")
    if found:
        return found
    sibling = Path(sys.executable).parent / "radar"
    return str(sibling) if sibling.is_file() and os.access(sibling, os.X_OK) else None


def _run_sync_worker(rt: Any, flock_fd: int, v1_db: str, respect_schedule: bool, force_publish: bool, native_mode: bool = False) -> None:
    try:
        bridge_mod = getattr(rt.bridge_v1_fn, "__module__", "")
        radar_bin = _find_radar_cli() if bridge_mod.startswith("inforadar.bootstrap") else None
        if radar_bin and (Path(rt.data_root) / "radar.sqlite").is_file():
            cmd = [radar_bin, "sync-and-cycle", "--env", str(rt.env), "--data-root", str(rt.data_root)]
            cmd.extend(["--native"] if native_mode else ["--v1-db", v1_db, "--since-days", "2", "--limit", "5000"])
            if force_publish:
                cmd.append("--force-publish")
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800, check=False)
            if proc.returncode != 0:
                raise RuntimeError((proc.stderr or proc.stdout or f"radar exit {proc.returncode}")[:300])
            res: dict[str, Any] = json.loads(proc.stdout) if proc.stdout.strip().startswith("{") else {"raw": proc.stdout[:300]}
        else:
            from inforadar.entrypoints.jobs import run_cycle
            write_lock = getattr(rt, "write_lock", None) or threading.RLock()
            started_ms = rt.clock.now_ms()
            try:
                with write_lock:
                    if native_mode:
                        from inforadar.usecases.collect_native import run_native_collectors
                        res = {"native_collect": run_native_collectors(getattr(rt, "native_collectors", None) or {}, radar_store=rt.radar_store, ops_store=rt.ops_store, clock=rt.clock, config=rt.config, source_config_store=getattr(rt, "source_config_store", None))}
                    else:
                        res = {"bridge": rt.bridge_v1_fn(v1_db, 2, 5000)}
                    local_day = local_day_str(started_ms, int(getattr(rt.config, "tz_offset_hours", 0)))
                    res["cycle"] = run_cycle(rt, day_label=(local_day if force_publish else None), respect_schedule=(respect_schedule and not force_publish), force_publish=force_publish, progress_root=rt.data_root, started_ms=started_ms)
                    if rt.wal_checkpoint_fn is not None:
                        res["wal_checkpoint"] = list(rt.wal_checkpoint_fn())
            finally:
                clear_sync_progress(rt.data_root, now_ms=rt.clock.now_ms())
        with _SYNC_LOCK:
            _SYNC_STATE.update({"running": False, "last_finished_ms": rt.clock.now_ms(), "last_result": res, "last_error": None})
    except Exception as exc:
        with _SYNC_LOCK:
            _SYNC_STATE.update({"running": False, "last_finished_ms": rt.clock.now_ms(), "last_error": str(exc)[:300]})
    finally:
        try:
            fcntl.flock(flock_fd, fcntl.LOCK_UN)
        finally:
            os.close(flock_fd)


def start_manual_sync(rt: Any, *, respect_schedule: bool, force_publish: bool) -> tuple[int, dict[str, Any]]:
    """Start single-flight, flock-guarded manual sync; isolate production sync via subprocess."""
    native_mode = os.environ.get("INFORADAR_NATIVE_COLLECT", "").strip() == "1"
    v1_db = "" if native_mode else (os.environ.get("INFORADAR_V1_DB") or str(Path.home() / "info-radar" / "data" / "radar.db"))
    if not native_mode and not Path(v1_db).is_file():
        return 400, {"error": "v1_db_not_found"}
    with _SYNC_LOCK:
        if _SYNC_STATE["running"]:
            return 200, {"already_running": True, **_SYNC_STATE}
        flock_fd = _try_acquire_flock(_resolve_sync_lock_path(rt))
        if flock_fd is None:
            return 200, {"already_running": True, "reason": "scheduled_sync_in_progress", **_SYNC_STATE}
        _SYNC_STATE.update({"running": True, "last_started_ms": rt.clock.now_ms(), "last_error": None})
        snapshot = {"started": True, **_SYNC_STATE}
    threading.Thread(target=_run_sync_worker, args=(rt, flock_fd, v1_db, respect_schedule, force_publish, native_mode), daemon=True, name="radar-manual-sync").start()
    return 202, snapshot


def handle_push_request(method: str, query_string: str, body_bytes: bytes, rt: Any) -> tuple[int, dict[str, Any]]:
    """Manage Web Push subscriptions (0600 file, https-only, never exposes VAPID private key)."""
    pub_key = (os.environ.get("INFORADAR_VAPID_PUBLIC_KEY") or os.environ.get("VAPID_PUBLIC_KEY") or "").strip()
    priv_present = bool((os.environ.get("INFORADAR_VAPID_PRIVATE_KEY") or os.environ.get("VAPID_PRIVATE_KEY") or "").strip())
    vapid_ready = bool(pub_key and priv_present)
    subs_path = Path(rt.data_root) / "push_subscriptions.json"
    raw = read_json_file(subs_path, [])
    subs = [x for x in raw if isinstance(x, dict) and isinstance(x.get("endpoint"), str)] if isinstance(raw, list) else []
    if method == "GET":
        return 200, {"vapid_configured": vapid_ready, "vapid_public_key": pub_key, "subscription_count": len(subs)}
    try:
        payload = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return 400, {"error": f"invalid JSON: {exc}"}
    if not isinstance(payload, dict):
        return 400, {"error": "JSON body must be an object"}
    if method == "POST":
        endpoint = str(payload.get("endpoint") or "").strip()
        keys = payload.get("keys")
        if not endpoint.startswith("https://"):
            return 400, {"error": "endpoint must start with https://"}
        if not isinstance(keys, dict) or not str(keys.get("p256dh") or "").strip() or not str(keys.get("auth") or "").strip():
            return 400, {"error": "keys.p256dh and keys.auth are required"}
        entry = {"endpoint": endpoint, "keys": {"p256dh": str(keys["p256dh"]).strip(), "auth": str(keys["auth"]).strip()}, "updated_ms": rt.clock.now_ms()}
        subs = [s for s in subs if s.get("endpoint") != endpoint] + [entry]
        atomic_write_json(subs_path, subs)
        return 201, {"subscribed": True, "subscription_count": len(subs), "vapid_configured": vapid_ready}
    endpoint = str(payload.get("endpoint") or (parse_qs(query_string).get("endpoint") or [""])[0]).strip()
    if not endpoint:
        return 400, {"error": "endpoint is required"}
    kept = [s for s in subs if s.get("endpoint") != endpoint]
    atomic_write_json(subs_path, kept)
    return 200, {"unsubscribed": True, "removed": len(subs) - len(kept), "subscription_count": len(kept)}


def import_v1_intents(rt: Any, constitution_path: str | Path, *, owner: str = "user") -> dict[str, Any]:
    """Merge V1 constitution + active preferences, persist locally, and sync custom_* intents."""
    merged_text = merge_v1_preferences_into_constitution(Path(constitution_path))
    if getattr(rt, "data_root", None) is not None:
        write_constitution(rt.data_root, merged_text, now_ms=rt.clock.now_ms())
    return sync_constitution_to_intents(rt.radar_store, getattr(rt, "derived_store", None), rt.clock, merged_text, owner=owner)


def run_index_vectors(rt: Any, *, limit: int = 5000) -> dict[str, Any]:
    """Backfill missing Observation embeddings into daily vector shards via injected callback."""
    fn = getattr(rt, "index_vectors_fn", None)
    if callable(fn):
        return dict(fn(limit))
    indexer = getattr(rt, "vector_indexer", None)
    if indexer is not None and callable(getattr(indexer, "backfill_missing", None)):
        indexed = int(indexer.backfill_missing(limit=limit, compact=True, unload_after=True))
        return {"status": "ok", "indexed": indexed, "limit": limit}
    return {"status": "unavailable", "indexed": 0, "limit": limit}


def run_ask_query(
    rt: Any,
    query: str,
    limit: int = 8,
    effort_mode: str = "auto",
) -> AskAnswer:
    """Execute read-only bounded Ask Radar query with dynamic or explicit effort."""
    params = inspect.signature(ask_radar).parameters
    kwargs: dict[str, Any] = {
        "query": query,
        "radar_store": rt.radar_store,
        "derived_store": rt.derived_store,
        "hybrid_search": rt.hybrid_search,
        "synthesizer": rt.synthesizer,
        "limit": limit,
        "now_ms": rt.clock.now_ms(),
    }
    if "effort_mode" in params:
        kwargs["effort_mode"] = effort_mode
    return ask_radar(**kwargs)


def run_ask_command(rt: Any, *, query: str, limit: int = 8, effort: str = "auto") -> dict[str, Any]:
    """Execute Ask Radar from CLI and return JSON-serializable response payload."""
    ans = run_ask_query(rt, query=query, limit=limit, effort_mode=effort)
    return {
        "query": ans.query, "answer": ans.answer, "degraded": ans.degraded,
        "used_llm": bool(getattr(ans, "used_llm", False)), "effort_used": str(getattr(ans, "effort_used", "")),
        "vector_enabled": bool(getattr(ans, "vector_enabled", False)),
        "local_evidence_protected": bool(getattr(ans, "local_evidence_protected", False)),
        "suggested_watch_query": str(getattr(ans, "suggested_watch_query", "")),
        "hits": [{"kind": h.kind, "ref_id": h.ref_id, "source": h.source, "snippet": h.snippet, "score": h.score, "artifact_a": getattr(h, "artifact_a", None), "issue_id": getattr(h, "issue_id", None), "card_id": getattr(h, "card_id", None), "channel": getattr(h, "channel", ""), "scope": getattr(h, "scope", "public")} for h in ans.hits],
    }


def sync_and_cycle(
    rt: Any, *, v1_db: str, since_days: int = 2, limit: int = 5000, day_label: str | None = None,
    constitution_path: str | None = None, backup: bool = False, deterministic_only: bool = False,
    force_publish: bool = False, started_ms: int | None = None, emit_progress: bool = False,
    run_cycle_fn: Any = None,
) -> dict[str, Any]:
    """Run optional constitution import -> V1 read-only bridge -> cycle -> WAL checkpoint -> optional backup."""
    result: dict[str, Any] = {}
    t0 = int(started_ms if started_ms is not None else rt.clock.now_ms())
    try:
        if emit_progress:
            write_sync_progress(rt.data_root, active=True, stage="collecting", label="采集信源中", detail="同步 V1 数据库", started_ms=t0, now_ms=rt.clock.now_ms())
        if constitution_path:
            result["constitution"] = import_v1_intents(rt, constitution_path)
        result["bridge"] = rt.bridge_v1_fn(v1_db, since_days, limit)
        if run_cycle_fn is None:
            from inforadar.entrypoints.jobs import run_cycle
            run_cycle_fn = run_cycle
        params = inspect.signature(run_cycle_fn).parameters
        kwargs: dict[str, Any] = {"day_label": day_label, "deterministic_only": deterministic_only, "respect_schedule": (day_label is None and not force_publish)}
        if "force_publish" in params:
            kwargs["force_publish"] = force_publish
        if emit_progress and "progress_root" in params:
            kwargs["progress_root"] = rt.data_root
            kwargs["started_ms"] = t0
        result["cycle"] = run_cycle_fn(rt, **kwargs)
        skipped_read = bool(result["cycle"].get("skipped_before_read"))
        if emit_progress:
            write_sync_progress(rt.data_root, active=True, stage="finalizing", label="收尾与备份中", detail="WAL 检查点" if skipped_read else "压缩向量 / WAL 检查点", started_ms=t0, now_ms=rt.clock.now_ms())
        vec_store = getattr(rt, "vector_store", None)
        if not skipped_read and vec_store is not None and callable(getattr(vec_store, "compact_all_deltas", None)):
            result["vectors_compacted"] = int(vec_store.compact_all_deltas())
        if rt.wal_checkpoint_fn is not None:
            result["wal_checkpoint"] = list(rt.wal_checkpoint_fn())
        if backup:
            if not should_run_cycle_backup(rt.data_root, result["cycle"], now_ms=rt.clock.now_ms(), interval_hours=int(getattr(rt.config, "collect_only_backup_interval_hours", 12))):
                result["backup"] = {"status": "skipped_collect_only"}
            else:
                backup_fn = getattr(rt, "backup_fn", None)
                result["backup"] = backup_fn() if callable(backup_fn) else {"status": "unavailable"}
        ping_fn = getattr(rt.delivery, "ping_deadman", None)
        if callable(ping_fn) and not result["cycle"].get("budget_halted", False):
            dm_ok, dm_tag = ping_fn()
            result["deadman"] = {"ok": dm_ok, "receipt": dm_tag}
        return result
    finally:
        if emit_progress:
            clear_sync_progress(rt.data_root, now_ms=rt.clock.now_ms())


def run_dream(rt: Any, *, lookback_days: int = 14, proposal_ttl_days: int = 7, deterministic_only: bool = False) -> dict[str, Any]:
    """Generate bounded dreaming proposals without auto-applying any intent."""
    from inforadar.usecases.dream import run_dreaming
    return run_dreaming(
        rt.radar_store, rt.derived_store, rt.clock, rt.config, data_root=Path(rt.data_root),
        lookback_days=lookback_days, proposal_ttl_days=proposal_ttl_days,
        synthesizer=None if deterministic_only else getattr(rt, "synthesizer", None), owner="user",
    )


def run_maintain(rt: Any, *, with_dream: bool = False) -> dict[str, Any]:
    """Run cold gzip archival, vector compaction, 3-DB WAL truncate checkpoint, and backup pruning."""
    fn = getattr(rt, "maintain_fn", None)
    if callable(fn):
        res = dict(fn())
    else:
        rep = archive_cold_artifacts(rt.radar_store, rt.clock, rt.config, archive_dir=rt.data_root / "archive")
        vec_store = getattr(rt, "vector_store", None)
        compacted = int(vec_store.compact_all_deltas()) if (vec_store is not None and callable(getattr(vec_store, "compact_all_deltas", None))) else 0
        ckpt = list(rt.wal_checkpoint_fn()) if rt.wal_checkpoint_fn is not None else [0, 0, 0]
        res = {"archived_cold": rep.archived_cold, "pruned_stub": rep.pruned_stub, "vectors_compacted": compacted, "wal_checkpoint": ckpt, "pruned_backups": 0}
    if with_dream:
        res["dream"] = run_dream(rt)
    return res
