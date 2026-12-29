"""Dropzone collector for QQ/WeChat radar_sync JSON/JSONL drop files."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import uuid
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from inforadar.adapters.sources.common import (
    CollectResult, build_artifact_envelope, clean_text, normalize_timestamp_ms, now_ms,
)
from inforadar.adapters.sources.dropzone_mirror import collect_legacy_mirror
from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, MediaAttachment
from inforadar.ports.source_config import SourceConfigStorePort

SOURCE = "dropzone"
HEARTBEAT_SUFFIX = "_heartbeat.json"
MAX_FILE_BYTES = 16 * 1024 * 1024
MAX_HEARTBEAT_BYTES = 256 * 1024
MAX_LINES_PER_FILE = 2000
_FILE_CURSOR_PREFIX = "cursor:dropzone:file:"
_EMAIL_SOURCES = frozenset({"email", "mail", "apple_mail", "imap"})
_PRIVATE_SOURCES = frozenset({"qq_group", "wechat_group"})


def _archive_destination(directory: Path, path: Path) -> Path:
    dest = directory / path.name
    return dest.with_stem(f"{dest.stem}-{uuid.uuid4().hex[:8]}") if dest.exists() else dest


def _safe_media_ref(raw_ref: str, media_root: Path) -> str | None:
    if not raw_ref or not (val := raw_ref.strip()):
        return None
    if val.startswith(("http://", "https://")):
        return val[:4000]
    if not val.startswith("/"):
        return None
    try:
        resolved = Path(val).resolve()
    except (OSError, RuntimeError, ValueError):
        return None
    return str(resolved) if (resolved != media_root and resolved.is_relative_to(media_root)) else None


def _summarize_forwards(raw_forwards: Any) -> str:
    if not isinstance(raw_forwards, list):
        return ""
    lines: list[str] = []
    for record in raw_forwards[:5]:
        if not isinstance(record, Mapping):
            continue
        messages = record.get("messages")
        if not isinstance(messages, list):
            continue
        for msg in messages[:15]:
            if not isinstance(msg, Mapping):
                continue
            sender = clean_text(msg.get("author") or msg.get("sender") or "")
            body = clean_text(msg.get("content") or msg.get("text") or "")
            if body:
                lines.append(f"[转发 {sender}] {body}" if sender else f"[转发] {body}")
    return "\n".join(lines)


def _resolve_scope(source: str) -> ArtifactScope:
    low = source.strip().lower()
    if low in _EMAIL_SOURCES:
        return ArtifactScope.LOCAL
    if low in _PRIVATE_SOURCES:
        return ArtifactScope.PRIVATE
    return ArtifactScope.LOCAL


def _parse_media_list(raw_media: Any, media_root: Path) -> tuple[MediaAttachment, ...]:
    if raw_media is None:
        return ()
    if not isinstance(raw_media, list):
        raise ValueError("Malformed images/media field")
    media: list[MediaAttachment] = []
    for entry in raw_media[:8]:
        if not isinstance(entry, Mapping):
            continue
        ref = _safe_media_ref(str(entry.get("ref") or entry.get("object_ref") or ""), media_root)
        ocr = clean_text(entry.get("ocr_text") or "") or None
        seed = str(entry.get("sha256") or ref or ocr or "")
        if not seed:
            continue
        sha = str(entry.get("sha256") or hashlib.sha256(seed.encode("utf-8")).hexdigest())
        media.append(MediaAttachment(sha256=sha, ocr_text=ocr, object_ref=ref))
    return tuple(media)


def _parse_drop_record(
    record: Mapping[str, Any],
    *,
    media_root: Path,
    known_ms: int,
) -> ArtifactEnvelope:
    source = clean_text(record.get("source"))
    channel = clean_text(record.get("channel_id") or record.get("channel") or record.get("channel_name"))
    native_id = clean_text(record.get("message_id") or record.get("native_id"))
    if not (source and channel and native_id):
        raise ValueError("Missing required source/channel_id/message_id")
    content = clean_text(record.get("content") or record.get("text") or "")
    forward_text = _summarize_forwards(record.get("forwards"))
    full_text = f"{content}\n{forward_text}".strip() if forward_text else content
    author = clean_text(record.get("author") or record.get("sender") or "") or None
    channel_name = clean_text(record.get("channel_name") or "")
    posted_ms = normalize_timestamp_ms(record.get("timestamp") or record.get("posted_ms"), default_ms=known_ms)
    raw_media = record.get("images") if record.get("images") is not None else record.get("media")
    media = _parse_media_list(raw_media, media_root)
    tags: list[str] = [channel_name] if channel_name else []
    raw_tags = record.get("tags")
    if isinstance(raw_tags, list):
        tags.extend(clean_text(t) for t in raw_tags if isinstance(t, str))
    return build_artifact_envelope(
        source=source, channel=channel, native_id=native_id, scope=_resolve_scope(source),
        title=None, text=full_text, author=author,
        url=str(record.get("url")) if isinstance(record.get("url"), str) and record.get("url") else None,
        posted_ms=posted_ms, received_ms=known_ms, known_ms=known_ms, media=media,
        tags=tuple(t for t in tags if t),
        channel_kind="email" if source.lower() in _EMAIL_SOURCES else "group_chat",
    )


def _iter_candidate_files(root: Path, pending: Path) -> list[Path]:
    candidates: list[Path] = []
    for scan_dir in (pending, root):
        if not scan_dir.is_dir():
            continue
        for path in sorted(scan_dir.iterdir()):
            if path.name.startswith(".") or path.suffix.lower() not in {".json", ".jsonl"}:
                continue
            try:
                info = path.lstat()
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                candidates.append(path)
    return candidates


def _file_cursor_key(path: Path) -> str:
    st = path.lstat()
    return f"{_FILE_CURSOR_PREFIX}{path.name}:{st.st_size}:{st.st_mtime_ns}"


class DropzoneCollector:
    """Scans dropzone/ and dropzone/pending/ for QQ/WeChat radar_sync JSON/JSONL files."""

    source_name = SOURCE

    def __init__(self, data_dir: Path, store: SourceConfigStorePort | None = None, env: Mapping[str, str] | None = None) -> None:
        self._root = Path(data_dir) / "dropzone"
        self._store = store
        self._env = env

    def _ensure_dirs(self) -> tuple[Path, Path, Path, Path]:
        pending, processed, failed, media = (
            self._root / "pending",
            self._root / "processed",
            self._root / "failed",
            self._root / "media",
        )
        for d in (pending, processed, failed, media):
            d.mkdir(parents=True, exist_ok=True)
        return pending, processed, failed, media.resolve()

    def _is_blacklisted(self, source: str, channel: str) -> bool:
        return self._store is not None and self._store.is_channel_blacklisted(source, channel)

    def _load_offset(self, key: str) -> int:
        if self._store is None:
            return 0
        raw = self._store.get_collector_kv(key)
        try:
            return max(0, int(raw)) if raw else 0
        except (TypeError, ValueError):
            return 0

    def _handle_heartbeat(
        self, path: Path, processed: Path, failed: Path,
        cursor_updates: dict[str, str], on_commit: list[Callable[[], None]], *, defer_archive: bool,
    ) -> bool:
        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_HEARTBEAT_BYTES + 1)
            if len(raw) > MAX_HEARTBEAT_BYTES:
                raise ValueError("Heartbeat exceeds size limit")
            payload = json.loads(raw)
            if not isinstance(payload, Mapping):
                raise ValueError("Heartbeat must be a JSON object")
            src = clean_text(payload.get("source") or "radar_sync")
            cursor_updates[f"heartbeat:dropzone:{src}"] = json.dumps(dict(payload), ensure_ascii=False)
            if defer_archive:
                on_commit.append(lambda p=path, d=processed: p.rename(_archive_destination(d, p)) if p.exists() else None)
            else:
                path.rename(_archive_destination(processed, path))
            return True
        except (ValueError, OSError, RecursionError):
            try:
                path.rename(_archive_destination(failed, path))
            except OSError:
                pass
            return False

    def _process_file(
        self, path: Path, *, processed: Path, failed: Path, media_root: Path,
        remaining: int, known_ms: int, cursor_updates: dict[str, str],
        on_commit: list[Callable[[], None]], defer_archive: bool,
    ) -> tuple[list[ArtifactEnvelope], int, int, int, list[str]]:
        """Process one drop file respecting remaining limit; returns (artifacts, processed_f, failed_f, skipped_bl, errs)."""
        with path.open("rb") as stream:
            raw = stream.read(MAX_FILE_BYTES + 1)
        if len(raw) > MAX_FILE_BYTES:
            raise ValueError("Drop file exceeds size limit")
        cursor_key = _file_cursor_key(path)
        start_idx = self._load_offset(cursor_key)
        invalid_lines: list[bytes] = []
        items: list[ArtifactEnvelope] = []
        skipped_bl = 0
        if path.suffix.lower() == ".jsonl":
            rows_raw: list[bytes] = [ln for ln in raw.splitlines(keepends=True) if ln.strip()]
            if not 0 < len(rows_raw) <= MAX_LINES_PER_FILE:
                raise ValueError("Invalid JSONL line count")
            total, next_idx = len(rows_raw), start_idx
            for idx in range(start_idx, total):
                if len(items) >= remaining:
                    break
                ln, next_idx = rows_raw[idx], idx + 1
                try:
                    obj = json.loads(ln)
                    if not isinstance(obj, Mapping):
                        raise ValueError("JSONL row must be an object")
                    art = _parse_drop_record(obj, media_root=media_root, known_ms=known_ms)
                    if self._is_blacklisted(art.source, art.channel):
                        skipped_bl += 1
                    else:
                        items.append(art)
                except (ValueError, TypeError, RecursionError):
                    invalid_lines.append(ln)
            deferred = next_idx < total
        else:
            loaded = json.loads(raw)
            rows = loaded if isinstance(loaded, list) else [loaded]
            total, next_idx = len(rows), start_idx
            for idx in range(start_idx, total):
                if len(items) >= remaining:
                    break
                next_idx, obj = idx + 1, rows[idx]
                if not isinstance(obj, Mapping):
                    invalid_lines.append((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))
                    continue
                try:
                    art = _parse_drop_record(obj, media_root=media_root, known_ms=known_ms)
                    if self._is_blacklisted(art.source, art.channel):
                        skipped_bl += 1
                    else:
                        items.append(art)
                except (ValueError, TypeError, RecursionError):
                    invalid_lines.append((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))
            deferred = next_idx < total

        errs: list[str] = []
        failed_f = 0
        if invalid_lines:
            rej = failed / f"{path.stem}-failed-{uuid.uuid4().hex[:8]}.jsonl"
            with rej.open("xb") as out:
                out.writelines(invalid_lines)
            failed_f = 1
            errs.append(f"{path.name}: {len(invalid_lines)} invalid record(s) quarantined")
        if deferred:
            # Leave file in pending/ and advance deferred cursor so zero records are lost.
            cursor_updates[cursor_key] = str(next_idx)
            return items, 0, failed_f, skipped_bl, errs
        if not items and skipped_bl == 0 and start_idx == 0:
            raise ValueError("No valid records found")
        if defer_archive:
            on_commit.append(lambda p=path, d=processed: p.rename(_archive_destination(d, p)) if p.exists() else None)
        else:
            path.rename(_archive_destination(processed, path))
        return items, 1, failed_f, skipped_bl, errs

    def collect(self, *, limit: int = 2000, defer_archive: bool = False) -> CollectResult:
        """Process dropzone files, emit ArtifactEnvelopes, and archive only completed/committed files."""
        pending, processed, failed, media_root = self._ensure_dirs()
        known_ms = now_ms()
        artifacts: list[ArtifactEnvelope] = []
        errors: list[str] = []
        cursor_updates: dict[str, str] = {}
        on_commit: list[Callable[[], None]] = []
        processed_files = failed_files = heartbeats = skipped_bl = 0
        for path in _iter_candidate_files(self._root, pending):
            if path.name.endswith(HEARTBEAT_SUFFIX):
                if self._handle_heartbeat(path, processed, failed, cursor_updates, on_commit, defer_archive=defer_archive):
                    heartbeats += 1
                    processed_files += 1
                else:
                    failed_files += 1
                    errors.append(f"{path.name}: invalid heartbeat")
                continue
            remaining = limit - len(artifacts)
            if remaining <= 0:
                break
            try:
                batch, pf, ff, sb, f_errs = self._process_file(
                    path, processed=processed, failed=failed, media_root=media_root,
                    remaining=remaining, known_ms=known_ms, cursor_updates=cursor_updates,
                    on_commit=on_commit, defer_archive=defer_archive,
                )
                artifacts.extend(batch)
                processed_files += pf
                failed_files += ff
                skipped_bl += sb
                errors.extend(f_errs)
            except (ValueError, TypeError, RecursionError) as exc:
                try:
                    path.rename(_archive_destination(failed, path))
                except OSError as move_err:
                    errors.append(f"{path.name}: archive failed ({type(move_err).__name__})")
                failed_files += 1
                errors.append(f"{path.name}: {exc}")
            except OSError as exc:
                errors.append(f"{path.name}: {type(exc).__name__}")
        mirror_raw = ((self._env if self._env is not None else os.environ).get("INFORADAR_LEGACY_DROPZONE_MIRROR") or "").strip()
        remaining = limit - len(artifacts)
        if mirror_raw and remaining > 0 and (mirror_dir := Path(mirror_raw).expanduser()).is_dir():
            m_arts, m_cursors, m_errs = collect_legacy_mirror(
                mirror_dir, store=self._store, parse_record_fn=_parse_drop_record,
                is_blacklisted_fn=self._is_blacklisted, media_root=media_root,
                remaining=remaining, known_ms=known_ms,
            )
            artifacts.extend(m_arts)
            cursor_updates.update(m_cursors)
            errors.extend(m_errs)
        return CollectResult(
            source=SOURCE, artifacts=tuple(artifacts[:limit]), fetched_count=len(artifacts),
            errors=tuple(errors), cursor_updates=cursor_updates, on_commit=on_commit,
            meta={"processed_files": processed_files, "failed_files": failed_files, "heartbeats": heartbeats, "skipped_blacklisted": skipped_bl},
        )
