"""Usecase: full nightly maintenance orchestration with edge-deduplicated alerts."""

from __future__ import annotations

import datetime
import json
import os
import re
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from inforadar.contracts.config import RuntimeConfig
from inforadar.ports.clock import ClockPort
from inforadar.ports.store import DerivedStorePort, ObjectStorePort, OpsStorePort, RadarStorePort
from inforadar.usecases.maintain import (
    archive_cold_artifacts,
    archive_observations_monthly,
    audit_health_and_sentinel,
    compute_sentinel_snapshot,
    gc_unreferenced_media,
)

_MS_PER_DAY = 86_400_000
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MAINTENANCE_STATUS_FILENAME = "maintenance_status.json"


def _write_status_atomic(data_root: Path, payload: dict[str, Any]) -> None:
    target = Path(data_root) / MAINTENANCE_STATUS_FILENAME
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=target.parent, prefix=".maintenance_status.", suffix=".tmp", delete=False,
        ) as fh:
            tmp_path = fh.name
            os.chmod(tmp_path, 0o600)
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def _scan_object_hashes(data_root: Path) -> list[str]:
    objects_dir = Path(data_root) / "objects"
    if not objects_dir.is_dir():
        return []
    found: list[str] = []
    for path in sorted(objects_dir.rglob("*")):
        if not path.is_file() or path.is_symlink():
            continue
        name = path.name.lower()
        if _SHA256_RE.match(name):
            found.append(name)
    return found


def _deduplicate_alert_states(
    ops_store: OpsStorePort,
    undercollection_alerts: tuple[str, ...],
    drift_detected: bool,
    drift_reason: str,
    now_ms: int,
) -> tuple[list[str], list[str], list[dict[str, Any]]]:
    firing: dict[str, str] = {}
    for msg in undercollection_alerts:
        src = msg.split(":", 1)[0].strip() or "unknown"
        if src == "model_sentinel":
            continue
        firing[f"undercollection:{src}"] = msg
    if drift_detected:
        firing["sentinel:drift"] = drift_reason or "model degradation drift detected"

    alerts_fired: list[str] = []
    alerts_resolved: list[str] = []
    for key in sorted(firing):
        cur = ops_store.get_alert_state(key)
        if cur is None or cur[0] != "firing":
            ops_store.set_alert_state(key, "firing", now_ms)
            alerts_fired.append(key)

    existing_states = ops_store.list_alert_states()
    for key, state, _updated in existing_states:
        if state == "firing" and key not in firing:
            ops_store.set_alert_state(key, "resolved", now_ms)
            alerts_resolved.append(key)

    final_states = [
        {"alert_key": k, "state": s, "updated_ms": ts}
        for k, s, ts in ops_store.list_alert_states()
    ]
    return alerts_fired, alerts_resolved, final_states


def run_full_maintenance(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    ops_store: OpsStorePort,
    object_store: ObjectStorePort | None,
    clock: ClockPort,
    config: RuntimeConfig,
    *,
    data_root: Path,
    vector_store: Any = None,
    wal_checkpoint_fn: Callable[[], object] | None = None,
    prune_backups_fn: Callable[[], int] | None = None,
) -> dict[str, Any]:
    """Execute nightly archival, media GC, sentinel audit, alert dedup, spend cleanup, and checkpoint."""
    root = Path(data_root)
    archive_dir = root / "archive"
    now_ms = clock.now_ms()
    utc_now = datetime.datetime.fromtimestamp(now_ms / 1000.0, tz=datetime.timezone.utc)
    day_start = utc_now.replace(hour=0, minute=0, second=0, microsecond=0)
    day_start_ms = int(day_start.timestamp() * 1000)
    window_day = utc_now.strftime("%Y-%m-%d")

    # 1. Archive observations monthly (deduplicated .jsonl.gz, 0o600).
    obs_arch = archive_observations_monthly(derived_store, archive_dir, now_ms)
    obs_archived_flag = bool(obs_arch["observations_archived"] > 0 or (archive_dir / "observations").is_dir())

    # 2. Archive/stub cold artifacts safely.
    cold_rep = archive_cold_artifacts(
        radar_store, clock, config, archive_dir=archive_dir, observations_archived=obs_archived_flag,
    )

    # 3. GC unreferenced media objects (pin-safe for cited & non-stub artifacts).
    candidates = _scan_object_hashes(root)
    media_deleted = (
        gc_unreferenced_media(radar_store, derived_store, object_store, candidates)
        if object_store is not None and candidates
        else 0
    )

    # 4. Sentinel snapshot (current day vs 14d baseline) + silent undercollection audit.
    cur_sent = compute_sentinel_snapshot(derived_store, window_day, since_ms=day_start_ms, until_ms=now_ms + 1)
    base_sent = compute_sentinel_snapshot(
        derived_store, f"{window_day}-base14d",
        since_ms=max(0, day_start_ms - 14 * _MS_PER_DAY), until_ms=day_start_ms,
    )
    list_sources = getattr(radar_store, "list_distinct_sources", None)
    sources = list(list_sources()) if callable(list_sources) else []
    audit_rep = audit_health_and_sentinel(
        ops_store, clock, config, sources,
        current_sentinel=cur_sent, baseline_sentinel=base_sent, wal_checkpoint_fn=None,
    )

    # 5. Edge-deduplicated alert states (firing/resolved).
    latest_sent = ops_store.list_sentinel_metrics(limit=1)
    drift_reason = latest_sent[0].reason if latest_sent else ""
    alerts_fired, alerts_resolved, alert_states = _deduplicate_alert_states(
        ops_store, audit_rep.undercollection_alerts, audit_rep.sentinel_drift_detected, drift_reason, now_ms,
    )

    # 6. Release stale held spends (>24h).
    stale_holds_released = ops_store.release_stale_held_spends(
        older_than_ms=max(0, now_ms - _MS_PER_DAY), settled_ms=now_ms,
    )

    # 7. Compact vectors, WAL truncate checkpoint, and prune backups.
    vectors_compacted = int(vector_store.compact_all_deltas()) if vector_store is not None else 0
    ckpt_raw = wal_checkpoint_fn() if callable(wal_checkpoint_fn) else None
    wal_checkpoint = list(ckpt_raw) if isinstance(ckpt_raw, (list, tuple)) else None
    pruned_backups = int(prune_backups_fn()) if callable(prune_backups_fn) else 0

    status: dict[str, Any] = {
        "last_run_ms": now_ms,
        "window_day": window_day,
        "months_written": obs_arch["months_written"],
        "observations_archived": obs_arch["observations_archived"],
        "archived_cold": cold_rep.archived_cold,
        "pruned_stub": cold_rep.pruned_stub,
        "media_deleted": media_deleted,
        "sentinel_drift_detected": audit_rep.sentinel_drift_detected,
        "sentinel_current": (latest_sent[0] if latest_sent else cur_sent).model_dump(),
        "sentinel_baseline": base_sent.model_dump(),
        "undercollection_alerts": [a for a in audit_rep.undercollection_alerts if not a.startswith("model_sentinel:")],
        "alerts_fired": alerts_fired,
        "alerts_resolved": alerts_resolved,
        "alert_states": alert_states,
        "quarantined_count": ops_store.count_quarantined(),
        "stale_holds_released": stale_holds_released,
        "vectors_compacted": vectors_compacted,
        "wal_checkpoint": wal_checkpoint,
        "pruned_backups": pruned_backups,
    }
    _write_status_atomic(root, status)
    return status
