"""Atomic cross-process sync progress marker (`{data_root}/.sync_progress.json`)."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Mapping

PROGRESS_FILENAME = ".sync_progress.json"


def _resolve_dir(data_root: Path | str | None) -> Path | None:
    if data_root is None or not str(data_root).strip():
        return None
    root = Path(data_root)
    return root if root.is_dir() else None


def _write_payload(data_root: Path | str | None, payload: dict[str, Any]) -> None:
    root = _resolve_dir(data_root)
    if root is None:
        return
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=root, prefix=".sync_progress.", suffix=".tmp", delete=False) as fh:
            tmp_path = fh.name
            os.chmod(tmp_path, 0o600)
            json.dump(payload, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, root / PROGRESS_FILENAME)
    except OSError:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


def write_sync_progress(
    data_root: Path | str | None, *, active: bool, stage: str, label: str,
    detail: str = "", done: int = 0, total: int = 0, started_ms: int = 0, now_ms: int = 0,
) -> None:
    """Atomically write current sync progress with 0o600 permissions if dir exists."""
    updated_ms = int(now_ms) if now_ms > 0 else int(time.time() * 1000)
    _write_payload(data_root, {
        "active": bool(active), "stage": str(stage), "label": str(label), "detail": str(detail),
        "done": int(done), "total": int(total), "started_ms": int(started_ms), "updated_ms": updated_ms,
    })


def clear_sync_progress(data_root: Path | str | None, *, now_ms: int = 0) -> None:
    """Reset sync progress marker to idle state if dir exists."""
    _write_payload(data_root, {
        "active": False, "stage": "idle", "label": "", "detail": "",
        "done": 0, "total": 0, "started_ms": 0, "updated_ms": int(now_ms),
    })


def read_sync_progress(
    data_root: Path | str | None, *, now_ms: int = 0, max_stale_ms: int = 900_000,
) -> dict[str, Any] | None:
    """Read progress marker; return None if missing, invalid, or stale."""
    root = _resolve_dir(data_root)
    if root is None:
        return None
    try:
        data = json.loads((root / PROGRESS_FILENAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    raw_updated = data.get("updated_ms", 0)
    updated_ms = int(raw_updated) if isinstance(raw_updated, (int, float)) and not isinstance(raw_updated, bool) else 0
    if now_ms > 0 and updated_ms > 0 and (now_ms - updated_ms) > max_stale_ms:
        return None
    return data


def should_run_cycle_backup(
    data_root: Path | str,
    cycle_res: Mapping[str, Any],
    *,
    now_ms: int,
    interval_hours: int = 12,
) -> bool:
    """Return True if backup should run (not skipped_before_read, published, no snapshot, or stale)."""
    if not cycle_res.get("skipped_before_read") or bool(cycle_res.get("published_issues")):
        return True
    backups_dir = Path(data_root) / "backups"
    if not backups_dir.is_dir():
        return True
    entries = [p for p in backups_dir.iterdir() if not p.name.startswith(".")]
    if not entries:
        return True
    latest_ms = 0
    for entry in entries:
        ts_ms: int | None = None
        manifest = entry / "manifest.json"
        if manifest.is_file():
            try:
                raw = json.loads(manifest.read_text(encoding="utf-8"))
                val = raw.get("created_ms") if isinstance(raw, dict) else None
                if isinstance(val, int) and not isinstance(val, bool):
                    ts_ms = val
            except (OSError, ValueError):
                ts_ms = None
        if ts_ms is None:
            try:
                ts_ms = int(entry.stat().st_mtime * 1000)
            except OSError:
                continue
        if ts_ms > latest_ms:
            latest_ms = ts_ms
    if latest_ms <= 0:
        return True
    return (int(now_ms) - latest_ms) >= max(1, int(interval_hours)) * 3_600_000
