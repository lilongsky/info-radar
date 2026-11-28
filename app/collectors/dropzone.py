from __future__ import annotations

import json
import logging
import re
import stat
import time
import uuid
from itertools import chain
from pathlib import Path

from ..config import Settings
from ..db import Database
from ..pipeline.ingest import MAX_BATCH, MAX_BODY, ingest
from ..pipeline.ocr import OCRUnavailable
from ..schemas import IngestItem, SyncHeartbeat

log = logging.getLogger(__name__)
MEDIA_RETENTION_SECONDS = 24 * 60 * 60
HEARTBEAT_SUFFIX = "_heartbeat.json"
MAX_HEARTBEAT_BYTES = 256 * 1024
# A temporary export can contain the path before the surrounding JSON is complete.
LOCAL_PATH = re.compile(rb'"(?:/|\\/|\\u002[fF])(?:[^"\\\r\n]|\\.){0,4096}"')


def _media_path(ref: str, media: Path) -> Path | None:
    if not ref.startswith("/"):
        return None
    try:
        path = Path(ref).resolve()
    except (OSError, RuntimeError, ValueError):
        return None
    return path if path != media and path.is_relative_to(media) else None


def _pending_media(pending: Path, media: Path) -> set[Path] | None:
    referenced = set()
    snapshot = {}
    for path in chain((pending,), pending.rglob("*")):
        info = path.lstat()
        if stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode):
            snapshot[path] = info.st_ino, info.st_size, info.st_mtime_ns
        if not stat.S_ISREG(info.st_mode) or path.name.endswith(HEARTBEAT_SUFFIX):
            continue
        with path.open("rb") as stream:
            tail = b""
            while chunk := stream.read(128 * 1024):
                block = tail + chunk
                for match in LOCAL_PATH.finditer(block):
                    try:
                        ref = json.loads(match.group())
                    except (UnicodeError, json.JSONDecodeError):
                        continue
                    if local := _media_path(ref, media):
                        referenced.add(local)
                tail = block[-8200:]

    for path, before in snapshot.items():
        info = path.lstat()
        if (info.st_ino, info.st_size, info.st_mtime_ns) != before:
            return None
    return referenced


def _clean_media(root: Path, media: Path, processed_refs: set[Path]) -> None:
    pending = root / "pending"
    if root.is_symlink() or pending.is_symlink() or (root / "media").is_symlink():
        return
    try:
        referenced = _pending_media(pending, media)
    except OSError as error:
        log.warning("Skipping dropzone media cleanup because pending files could not be scanned (%s)",
                    type(error).__name__)
        return
    if referenced is None:
        return
    cutoff = time.time() - MEDIA_RETENTION_SECONDS
    for path in media.rglob("*"):
        try:
            info = path.lstat()
            if (stat.S_ISREG(info.st_mode) and path not in referenced
                    and (path in processed_refs or info.st_mtime < cutoff)):
                path.unlink(missing_ok=True)
        except OSError as error:
            log.warning("Could not remove dropzone media (%s)", type(error).__name__)


def _archive_destination(directory: Path, path: Path) -> Path:
    destination = directory / path.name
    if destination.exists():
        return destination.with_stem(destination.stem + "-" + uuid.uuid4().hex[:8])
    return destination


def collect(settings: Settings, db: Database, *, allow_vision: bool = True) -> dict:
    root = settings.data / "dropzone"
    for directory in ("pending", "processed", "failed", "media"):
        (root / directory).mkdir(parents=True, exist_ok=True)
    media = (root / "media").resolve()
    pending = root / "pending"
    processed_refs: set[Path] = set()
    summary = {"accepted": 0, "processed": 0, "failed": 0}
    for path in sorted(pending.glob("*.jsonl")):
        if path.is_symlink() or not path.is_file():
            continue
        invalid_lines: list[bytes] = []
        try:
            with path.open("rb") as stream:
                data = stream.read(MAX_BODY + 1)
            if len(data) > MAX_BODY:
                raise ValueError("Invalid JSONL file size")
            lines = [line for line in data.splitlines(keepends=True) if line.strip()]
            if not 0 < len(lines) <= MAX_BATCH:
                raise ValueError("Invalid JSONL line count")
            items = []
            for line in lines:
                try:
                    items.append(IngestItem.model_validate(json.loads(line)))
                except (ValueError, RecursionError):
                    invalid_lines.append(line)
            if not items:
                raise ValueError("JSONL has no valid items")
            summary["accepted"] += len(ingest(items, settings, db, allow_vision=allow_vision, strict_media=False))
            disposition = "processed"
        except (OCRUnavailable, OSError):
            summary["deferred"] = summary.get("deferred", 0) + 1
            continue
        except (ValueError, RuntimeError):
            disposition = "failed"
        rejected = None
        try:
            destination = _archive_destination(root / disposition, path)
            if disposition == "processed" and invalid_lines:
                failure = root / "failed" / f"{path.stem}-failed-{uuid.uuid4().hex[:8]}.jsonl"
                with failure.open("xb") as stream:
                    rejected = failure
                    stream.writelines(invalid_lines)
            path.rename(destination)
        except OSError:
            if rejected is not None:
                try:
                    rejected.unlink(missing_ok=True)
                except OSError as error:
                    log.warning("Could not remove partial dropzone failure file (%s)", type(error).__name__)
            # A committed item can be retried safely through ingest's uniqueness constraint.
            summary["deferred"] = summary.get("deferred", 0) + 1
            continue
        summary[disposition] += 1
        if disposition == "processed":
            summary["failed"] += int(rejected is not None)
            processed_refs.update(local for item in items for image in item.images
                                  if (local := _media_path(image.ref, media)) is not None)

    for path in sorted(pending.glob(f"*{HEARTBEAT_SUFFIX}")):
        try:
            if not stat.S_ISREG(path.lstat().st_mode):
                continue
            try:
                with path.open("rb") as stream:
                    data = stream.read(MAX_HEARTBEAT_BYTES + 1)
                if len(data) > MAX_HEARTBEAT_BYTES:
                    raise ValueError("Invalid heartbeat file size")
                heartbeat = SyncHeartbeat.model_validate(json.loads(data))
            except (ValueError, RecursionError):
                disposition = "failed"
            else:
                db.record_sync_heartbeat(heartbeat)
                disposition = "processed"
            path.rename(_archive_destination(root / disposition, path))
        except OSError:
            summary["deferred"] = summary.get("deferred", 0) + 1
            continue
        summary[disposition] += 1
        if disposition == "processed":
            summary["heartbeats"] = summary.get("heartbeats", 0) + 1

    _clean_media(root, media, processed_refs)
    return summary
