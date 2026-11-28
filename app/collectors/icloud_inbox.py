from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import plistlib
import stat
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from ..config import Settings
from ..db import Database
from ..pipeline.ocr import OCR
from ..schemas import IngestItem
from ..security import MAX_IMAGE_BYTES

log = logging.getLogger(__name__)

IMAGE_SUFFIXES = {".png", ".jpeg", ".jpg", ".webp"}
SUPPORTED_SUFFIXES = IMAGE_SUFFIXES | {".webloc", ".url", ".txt"}
MAX_TEXT_BYTES = 120_000
MAX_FILES = 500
MAX_STAGE_BYTES = 100_000_000
# macOS APFS/FileProvider dataless (cloud-evicted) file flag (sys/stat.h SF_DATALESS)
SF_DATALESS = 0x40000000
DEFAULT_TIMEOUT_SEC = 10


def _is_dataless(info: os.stat_result) -> bool:
    return bool(getattr(info, "st_flags", 0) & SF_DATALESS)


def scan_directory(root: Path, out_dir: Path, known_ids: set[str], max_files: int = MAX_FILES) -> dict:
    try:
        root_info = os.lstat(root)
    except FileNotFoundError:
        return {"status": "missing", "entries": [], "skipped_dataless": 0}
    except PermissionError:
        return {"status": "permission_denied", "entries": [], "skipped_dataless": 0}
    if not stat.S_ISDIR(root_info.st_mode):
        return {"status": "missing", "entries": [], "skipped_dataless": 0}

    try:
        with os.scandir(root) as iterator:
            raw_entries = sorted(iterator, key=lambda entry: entry.name)
    except PermissionError:
        return {"status": "permission_denied", "entries": [], "skipped_dataless": 0}
    except FileNotFoundError:
        return {"status": "missing", "entries": [], "skipped_dataless": 0}

    staged: list[dict] = []
    skipped_dataless = 0
    staged_bytes = 0
    for idx, entry in enumerate(raw_entries):
        if len(staged) >= max_files:
            break
        name = entry.name
        if name.startswith("."):
            continue
        file = Path(entry.path)
        kind = file.suffix.lower()
        if kind not in SUPPORTED_SUFFIXES:
            continue
        try:
            if entry.is_symlink():
                continue
            info = entry.stat(follow_symlinks=False)
        except OSError:
            continue
        if not stat.S_ISREG(info.st_mode):
            continue
        if _is_dataless(info):
            skipped_dataless += 1
            continue
        limit = MAX_IMAGE_BYTES if kind in IMAGE_SUFFIXES else MAX_TEXT_BYTES
        if info.st_size <= 0 or info.st_size > limit:
            continue
        if staged_bytes + info.st_size > MAX_STAGE_BYTES:
            continue
        try:
            fd = os.open(entry.path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            with os.fdopen(fd, "rb") as reader:
                data = reader.read(limit + 1)
        except OSError:
            continue
        if not data or len(data) > limit:
            continue
        identity = hashlib.sha256(data).hexdigest()
        if identity in known_ids:
            continue
        dest = out_dir / f"{idx:04d}_{identity[:16]}{kind}"
        dest.write_bytes(data)
        known_ids.add(identity)
        staged_bytes += len(data)
        staged.append({
            "staged": dest.name,
            "stem": file.stem,
            "kind": kind,
            "sha256": identity,
            "mtime": info.st_mtime,
        })
    return {"status": "ok", "entries": staged, "skipped_dataless": skipped_dataless}


def _run_scan_subprocess(root: Path, out_dir: Path, known_ids: set[str], timeout: float) -> dict:
    result = subprocess.run(
        [sys.executable, "-m", "app.collectors.icloud_inbox", "--scan", str(root), "--out", str(out_dir)],
        input=json.dumps(sorted(known_ids)),
        text=True,
        capture_output=True,
        timeout=timeout,
        cwd=Path(__file__).resolve().parents[2],
    )
    if result.returncode != 0:
        raise RuntimeError(f"iCloud scan worker exited with code {result.returncode}")
    return json.loads(result.stdout)


def collect(settings: Settings, db: Database, scanner=None, *, allow_vision: bool = True) -> int:
    path = settings.get("ICLOUD_INBOX_DIR").strip()
    if not path:
        return 0
    root = settings.path("ICLOUD_INBOX_DIR", path)
    timeout = max(1, settings.integer("ICLOUD_IO_TIMEOUT_SEC", DEFAULT_TIMEOUT_SEC))
    known = {
        row["message_id"]
        for row in db.rows("SELECT message_id FROM raw_items WHERE source='manual' AND channel_id='icloud'")
    }
    scan = scanner or _run_scan_subprocess
    with tempfile.TemporaryDirectory(prefix="inforadar_icloud_") as stage:
        stage_dir = Path(stage)
        try:
            report = scan(root, stage_dir, known, timeout)
        except subprocess.TimeoutExpired:
            log.warning("iCloud inbox scan timed out after %ss", timeout)
            db.mark_source(
                "manual", "icloud", "iCloud 收件箱", None,
                error="iCloud 目录读取超时（需授予后台进程访问权限或等待同步）",
            )
            return 0
        except (OSError, RuntimeError, ValueError) as error:
            log.warning("iCloud inbox scan failed (%s)", type(error).__name__)
            db.mark_source("manual", "icloud", "iCloud 收件箱", None, error="iCloud 目录读取失败")
            return 0

        status = report.get("status")
        if status == "missing":
            db.mark_source("manual", "icloud", "iCloud 收件箱", None, error="iCloud 目录不存在或不可用")
            return 0
        if status == "permission_denied":
            log.warning("iCloud inbox permission denied")
            db.mark_source("manual", "icloud", "iCloud 收件箱", None, error="iCloud 目录无读取权限")
            return 0

        ocr = OCR(settings, db)
        items = []
        failed = 0
        for meta in report.get("entries", []):
            kind = meta["kind"]
            title, url, recognized = meta["stem"], None, ""
            try:
                data = (stage_dir / meta["staged"]).read_bytes()
                if kind == ".webloc":
                    parsed = plistlib.loads(data)
                    if not isinstance(parsed, dict):
                        raise ValueError("Invalid webloc plist")
                    raw_url = parsed.get("URL")
                    url = raw_url.strip() if isinstance(raw_url, str) and raw_url.strip() else None
                elif kind == ".url":
                    for line in data.decode("utf-8-sig").splitlines():
                        key, sep, value = line.partition("=")
                        if sep and key.strip().lower() == "url":
                            url = value.strip() or None
                            break
                elif kind == ".txt":
                    title = data.decode("utf-8-sig").strip()
                    if title.startswith(("http://", "https://")) and "\n" not in title:
                        url = title
                else:
                    recognized = ocr.run(data, allow_vision=allow_vision)
                if kind in {".webloc", ".url"} and not url:
                    raise ValueError("Shortcut has no URL")
                item = IngestItem(
                    source="manual",
                    channel_id="icloud",
                    channel_name="iCloud 收件箱",
                    message_id=meta["sha256"],
                    timestamp=datetime.fromtimestamp(meta["mtime"], timezone.utc),
                    content=title[:120_000],
                    url=url,
                    batch_meta={"is_manual_highlight": True},
                )
            except (OSError, ValueError, RuntimeError, plistlib.InvalidFileException) as error:
                failed += 1
                log.warning("Skipping unreadable iCloud item (%s)", type(error).__name__)
                continue
            items.append((item, recognized))
        accepted = len(db.ingest(items))
        db.mark_source("manual", "icloud", "iCloud 收件箱", None,
                       error=f"{failed} 个文件读取或识别失败" if failed else None)
        return accepted


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Bounded iCloud inbox directory scanner")
    parser.add_argument("--scan", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    raw = sys.stdin.read().strip()
    known = set(json.loads(raw)) if raw else set()
    report = scan_directory(Path(args.scan), Path(args.out), known)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    _cli()
