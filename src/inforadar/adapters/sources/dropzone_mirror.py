"""Strictly read-only legacy dropzone mirror scanner for V2 coexistence."""

from __future__ import annotations

import json
import stat
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from inforadar.contracts.artifact import ArtifactEnvelope
from inforadar.ports.source_config import SourceConfigStorePort

MIRROR_CURSOR_PREFIX = "mirror:dropzone:"
MAX_MIRROR_FILE_BYTES = 16 * 1024 * 1024
HEARTBEAT_SUFFIX = "_heartbeat.json"


def _parse_offset(raw: str | None) -> int | None:
    if raw == "done":
        return None
    try:
        return max(0, int(raw)) if raw else 0
    except (TypeError, ValueError):
        return 0


def _list_mirror_files(mirror_dir: Path, *, known_ms: int, max_age_days: int) -> list[tuple[Path, int]]:
    cutoff_s = (known_ms / 1000.0 - max_age_days * 86400.0) if max_age_days > 0 else 0.0
    found: list[tuple[float, str, Path, int]] = []
    for path in mirror_dir.glob("batch_*.jsonl"):
        if path.name.startswith(".") or path.name.endswith(HEARTBEAT_SUFFIX):
            continue
        try:
            st = path.lstat()
        except OSError:
            continue
        if not stat.S_ISREG(st.st_mode) or (max_age_days > 0 and st.st_mtime < cutoff_s):
            continue
        found.append((st.st_mtime, path.name, path, st.st_size))
    found.sort(key=lambda item: (item[0], item[1]))
    return [(path, size) for _, _, path, size in found]


def _parse_with_fallback_media(
    obj: Mapping[str, Any], parse_record_fn: Callable[..., ArtifactEnvelope],
    media_root: Path, alt_media: Path | None, known_ms: int,
) -> ArtifactEnvelope:
    art = parse_record_fn(obj, media_root=media_root, known_ms=known_ms)
    if alt_media is None or alt_media == media_root or art.body is None:
        return art
    raw_media = obj.get("images") if obj.get("images") is not None else obj.get("media")
    if not (isinstance(raw_media, list) and raw_media):
        return art
    if len(art.body.media) >= len(raw_media) and all(m.object_ref is not None for m in art.body.media):
        return art
    alt_art = parse_record_fn(obj, media_root=alt_media, known_ms=known_ms)
    alt_hits = sum(1 for m in alt_art.body.media if m.object_ref) if alt_art.body else 0
    cur_hits = sum(1 for m in art.body.media if m.object_ref)
    return alt_art if alt_hits > cur_hits else art


def collect_legacy_mirror(
    mirror_dir: Path, *, store: SourceConfigStorePort | None,
    parse_record_fn: Callable[..., ArtifactEnvelope],
    is_blacklisted_fn: Callable[[str, str], bool],
    media_root: Path, remaining: int, known_ms: int, max_age_days: int = 7,
) -> tuple[list[ArtifactEnvelope], dict[str, str], list[str]]:
    """Read `batch_*.jsonl` from mirror_dir strictly read-only (`open('rb')` only)."""
    if remaining <= 0 or not mirror_dir.is_dir():
        return [], {}, []
    cand_alt = mirror_dir.parent / "media"
    alt_media = cand_alt.resolve() if cand_alt.is_dir() else None
    artifacts: list[ArtifactEnvelope] = []
    cursor_updates: dict[str, str] = {}
    errors: list[str] = []

    for path, size in _list_mirror_files(mirror_dir, known_ms=known_ms, max_age_days=max_age_days):
        if len(artifacts) >= remaining:
            break
        ck = f"{MIRROR_CURSOR_PREFIX}{path.name}:{size}"
        start_idx = _parse_offset(store.get_collector_kv(ck) if store is not None else None)
        if start_idx is None:
            continue
        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_MIRROR_FILE_BYTES + 1)
        except OSError as exc:
            errors.append(f"mirror:{path.name}: {type(exc).__name__}")
            continue
        if len(raw) > MAX_MIRROR_FILE_BYTES:
            errors.append(f"mirror:{path.name}: exceeds size limit")
            continue
        rows = [ln for ln in raw.splitlines() if ln.strip()]
        if start_idx >= len(rows):
            cursor_updates[ck] = "done"
            continue
        next_idx, bad_count = start_idx, 0
        for idx in range(start_idx, len(rows)):
            if len(artifacts) >= remaining:
                break
            next_idx = idx + 1
            try:
                obj = json.loads(rows[idx])
                if not isinstance(obj, Mapping):
                    raise ValueError("JSONL row must be an object")
                art = _parse_with_fallback_media(obj, parse_record_fn, media_root, alt_media, known_ms)
                if not is_blacklisted_fn(art.source, art.channel):
                    artifacts.append(art)
            except (ValueError, TypeError, RecursionError):
                bad_count += 1
        if bad_count:
            errors.append(f"mirror:{path.name}: {bad_count} invalid record(s)")
        cursor_updates[ck] = "done" if next_idx >= len(rows) else str(next_idx)
    return artifacts, cursor_updates, errors
