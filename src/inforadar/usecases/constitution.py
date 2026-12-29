"""Usecase: safe atomic read/write of constitution.md with 0600 permissions and backups."""

from __future__ import annotations

import os
import re
import threading
import time
from pathlib import Path
from typing import Any

CONSTITUTION_FILENAME = "constitution.md"
BACKUP_DIRNAME = "constitution_backups"
MAX_CONSTITUTION_BYTES = 262_144  # 256 KiB hard cap
MAX_BACKUP_KEEP = 10

_UNSAFE_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_CONSTITUTION_LOCK = threading.Lock()


def sanitize_constitution_text(raw: str) -> str:
    """Normalize line endings and strip unsafe ASCII control characters."""
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n")
    return _UNSAFE_CTRL_RE.sub("", normalized)


def _atomic_write_text_0600(path: Path, text: str) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = text.encode("utf-8")
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return len(encoded)


def _prune_backups(backup_dir: Path, keep: int = MAX_BACKUP_KEEP) -> None:
    if not backup_dir.is_dir():
        return
    files = sorted(
        (p for p in backup_dir.iterdir() if p.is_file() and p.name.startswith("constitution-")),
        key=lambda p: p.name,
        reverse=True,
    )
    for old in files[keep:]:
        try:
            old.unlink()
        except OSError:
            pass


def read_constitution(data_root: Path | str) -> dict[str, Any]:
    """Read constitution.md from data_root without creating or modifying files."""
    target = Path(data_root) / CONSTITUTION_FILENAME
    if not target.is_file():
        return {
            "content": "",
            "bytes": 0,
            "exists": False,
            "updated_ms": None,
            "max_bytes": MAX_CONSTITUTION_BYTES,
        }
    raw = target.read_bytes()
    text = sanitize_constitution_text(raw.decode("utf-8", errors="replace"))
    st = target.stat()
    return {
        "content": text,
        "bytes": len(raw),
        "exists": True,
        "updated_ms": int(st.st_mtime * 1000),
        "max_bytes": MAX_CONSTITUTION_BYTES,
    }


def write_constitution(
    data_root: Path | str,
    content: str,
    *,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Validate, sanitize, back up previous revision if changed, and atomically write 0600."""
    if not isinstance(content, str):
        raise ValueError("content must be a string")
    clean = sanitize_constitution_text(content)
    encoded_len = len(clean.encode("utf-8"))
    if encoded_len > MAX_CONSTITUTION_BYTES:
        raise ValueError(f"constitution exceeds max size of {MAX_CONSTITUTION_BYTES} bytes")

    root = Path(data_root)
    target = root / CONSTITUTION_FILENAME
    ts_ms = int(now_ms if now_ms is not None else time.time() * 1000)

    with _CONSTITUTION_LOCK:
        existing_text = ""
        existed = target.is_file()
        if existed:
            existing_text = target.read_bytes().decode("utf-8", errors="replace")
        changed = (not existed) or (existing_text != clean)
        backup_rel: str | None = None
        if existed and changed:
            backup_name = f"constitution-{ts_ms}.md"
            backup_path = root / BACKUP_DIRNAME / backup_name
            _atomic_write_text_0600(backup_path, existing_text)
            _prune_backups(root / BACKUP_DIRNAME)
            backup_rel = f"{BACKUP_DIRNAME}/{backup_name}"
        written_bytes = _atomic_write_text_0600(target, clean)

    return {
        "content": clean,
        "bytes": written_bytes,
        "exists": True,
        "updated_ms": ts_ms,
        "changed": changed,
        "backup_path": backup_rel,
        "max_bytes": MAX_CONSTITUTION_BYTES,
    }
