#!/usr/bin/env python3
"""Online SQLite backup with integrity verification, SHA-256 manifest, and optional encryption hook."""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import hashlib
import json
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

DB_NAMES = ("radar.sqlite", "derived.sqlite", "ops.sqlite")
_SAFE_SNAPSHOT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _validate_snapshot_id(snap_id: str, backup_root: Path) -> Path:
    if not _SAFE_SNAPSHOT_ID_RE.match(snap_id) or ".." in snap_id:
        raise BackupError(f"invalid snapshot_id: {snap_id!r}")
    snap_dir = (backup_root / snap_id).resolve()
    if snap_dir.parent != backup_root:
        raise BackupError(f"snapshot_id escapes backup_root: {snap_id!r}")
    return snap_dir


class BackupError(RuntimeError):
    """Raised when online backup or integrity verification fails."""


@dataclasses.dataclass(frozen=True)
class BackupManifest:
    snapshot_id: str
    snapshot_dir: str
    created_utc: str
    files: Dict[str, str]
    db_checks: Dict[str, Dict[str, Any]]
    encrypted_artifact: Optional[str] = None


def sha256_file(path: Path) -> str:
    """Compute hex SHA-256 digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_sqlite_integrity(db_path: Path) -> Dict[str, Any]:
    """Run PRAGMA integrity_check and PRAGMA foreign_key_check on a snapshot DB."""
    if not db_path.is_file():
        raise BackupError(f"backed-up database missing: {db_path}")
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    try:
        conn.execute("PRAGMA foreign_keys=ON;")
        integrity_rows = conn.execute("PRAGMA integrity_check;").fetchall()
        integrity_ok = len(integrity_rows) == 1 and integrity_rows[0][0] == "ok"
        fk_rows = conn.execute("PRAGMA foreign_key_check;").fetchall()
        if not integrity_ok:
            raise BackupError(f"integrity_check failed on {db_path.name}: {integrity_rows}")
        if fk_rows:
            raise BackupError(f"foreign_key_check failed on {db_path.name}: {len(fk_rows)} violations")
        return {"integrity": "ok", "fk_violations": 0}
    finally:
        conn.close()


def online_backup_db(src_db: Path, dst_db: Path) -> Dict[str, Any]:
    """Create an atomic online SQLite snapshot via .backup() and verify integrity."""
    if not src_db.is_file():
        raise BackupError(f"source database missing: {src_db}")
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    if dst_db.exists():
        dst_db.unlink()

    src_conn = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=5.0)
    dst_conn = sqlite3.connect(str(dst_db), timeout=5.0)
    try:
        src_conn.execute("PRAGMA busy_timeout=5000;")
        src_conn.backup(dst_conn)
        dst_conn.commit()
        dst_conn.execute("PRAGMA journal_mode=DELETE;")
        dst_conn.commit()
    finally:
        dst_conn.close()
        src_conn.close()

    return verify_sqlite_integrity(dst_db)


def run_backup(
    data_root: Path,
    backup_root: Path,
    *,
    snapshot_id: Optional[str] = None,
    include_derived: bool = True,
    include_ops: bool = True,
    encrypt_fn: Optional[Callable[[Path], Path]] = None,
) -> BackupManifest:
    """Back up databases from data_root into backup_root/<snapshot_id>/."""
    data_root = Path(data_root).resolve()
    backup_root = Path(backup_root).resolve()
    radar_src = data_root / "radar.sqlite"
    if not radar_src.is_file():
        raise BackupError(f"radar.sqlite not found in data_root: {radar_src}")

    now = datetime.datetime.now(datetime.timezone.utc)
    snap_id = snapshot_id or now.strftime("%Y%m%dT%H%M%SZ")
    backup_root.mkdir(parents=True, exist_ok=True)
    snap_dir = _validate_snapshot_id(snap_id, backup_root)
    if snap_dir.exists():
        raise BackupError(f"snapshot directory already exists: {snap_dir}")

    stage_dir = Path(tempfile.mkdtemp(prefix=f".{snap_id}.staging.", dir=str(backup_root)))
    try:
        targets = ["radar.sqlite"]
        if include_derived and (data_root / "derived.sqlite").is_file():
            targets.append("derived.sqlite")
        if include_ops and (data_root / "ops.sqlite").is_file():
            targets.append("ops.sqlite")

        db_checks: Dict[str, Dict[str, Any]] = {}
        files: Dict[str, str] = {}
        for db_name in targets:
            dst = stage_dir / db_name
            db_checks[db_name] = online_backup_db(data_root / db_name, dst)
            files[db_name] = sha256_file(dst)

        instance_src = data_root / ".instance_id"
        if instance_src.is_file() and not instance_src.is_symlink():
            instance_dst = stage_dir / ".instance_id"
            instance_dst.write_text(instance_src.read_text(encoding="utf-8"), encoding="utf-8")
            files[".instance_id"] = sha256_file(instance_dst)

        archive_src = data_root / "archive"
        if archive_src.is_dir() and not archive_src.is_symlink():
            for item in sorted(archive_src.rglob("*")):
                if not item.is_file() or item.is_symlink():
                    continue
                rel = item.relative_to(data_root).as_posix()
                dst = stage_dir / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(item, dst)
                files[rel] = sha256_file(dst)

        encrypted_artifact: Optional[str] = None
        if encrypt_fn is not None:
            enc_path = Path(encrypt_fn(stage_dir))
            if not enc_path.is_file():
                raise BackupError(f"encryption hook did not produce file: {enc_path}")
            encrypted_artifact = enc_path.name
            files[enc_path.name] = sha256_file(enc_path)

        manifest = BackupManifest(
            snapshot_id=snap_id,
            snapshot_dir=str(snap_dir),
            created_utc=now.isoformat(),
            files=files,
            db_checks=db_checks,
            encrypted_artifact=encrypted_artifact,
        )
        (stage_dir / "manifest.json").write_text(
            json.dumps(dataclasses.asdict(manifest), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        sha_lines = [f"{digest}  {name}" for name, digest in sorted(files.items())]
        (stage_dir / "manifest.sha256").write_text("\n".join(sha_lines) + "\n", encoding="utf-8")
        os.rename(str(stage_dir), str(snap_dir))
        return manifest
    except Exception:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise


def prune_old_backups(backup_root: Path, keep: int = 7) -> int:
    """Delete validated snapshot dirs (containing manifest.json) beyond the newest `keep`."""
    root = Path(backup_root)
    if not root.is_dir():
        return 0
    keep_n = max(1, int(keep))
    snapshots: list[tuple[str, Path]] = []
    for entry in root.iterdir():
        if not entry.is_dir() or entry.is_symlink():
            continue
        manifest_path = entry / "manifest.json"
        if not manifest_path.is_file():
            continue
        sort_key = entry.name
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("created_utc"), str):
                sort_key = f"{data['created_utc']}|{entry.name}"
        except (OSError, ValueError, json.JSONDecodeError):
            pass
        snapshots.append((sort_key, entry))
    snapshots.sort(key=lambda item: item[0], reverse=True)
    deleted = 0
    for _key, path in snapshots[keep_n:]:
        shutil.rmtree(path)
        deleted += 1
    return deleted


def sync_snapshot_to_nas(snap_dir: Path, nas_dir: Path | str | None) -> Dict[str, Any]:
    """Atomically copy a verified snapshot directory to NAS if mounted and writable."""
    if nas_dir is None or not str(nas_dir).strip():
        return {"status": "skipped_unconfigured"}
    nas_path = Path(nas_dir)
    if not nas_path.is_dir() or not os.access(nas_path, os.W_OK):
        return {"status": "skipped_unmounted", "nas_dir": str(nas_path)}
    src = Path(snap_dir)
    if not src.is_dir():
        return {"status": "skipped_missing_snapshot", "snapshot_dir": str(src)}
    target = nas_path / src.name
    if target.exists():
        return {"status": "already_synced", "target": str(target)}
    stage = nas_path / f".{src.name}.staging.{os.getpid()}"
    try:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        shutil.copytree(src, stage)
        os.rename(str(stage), str(target))
        return {"status": "synced", "target": str(target)}
    except OSError as exc:
        shutil.rmtree(stage, ignore_errors=True)
        return {"status": "skipped_error", "error": str(exc)[:200]}


def _shell_encrypt_hook(cmd_template: str) -> Callable[[Path], Path]:
    def _hook(snap_dir: Path) -> Path:
        out_path = snap_dir / f"{snap_dir.name}.tar.enc"
        cmd = [
            part.replace("{snapshot_dir}", str(snap_dir)).replace("{output}", str(out_path))
            for part in shlex.split(cmd_template)
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise BackupError(f"encrypt hook failed ({proc.returncode}): {proc.stderr.strip()}")
        return out_path

    return _hook


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="InfoRadar2 online SQLite backup")
    parser.add_argument("--data-root", required=True, type=Path)
    parser.add_argument("--backup-root", required=True, type=Path)
    parser.add_argument("--snapshot-id", default=None)
    parser.add_argument("--encrypt-cmd", default=None, help="Optional shell template using {snapshot_dir} {output}")
    args = parser.parse_args(argv)
    try:
        hook = _shell_encrypt_hook(args.encrypt_cmd) if args.encrypt_cmd else None
        manifest = run_backup(
            args.data_root,
            args.backup_root,
            snapshot_id=args.snapshot_id,
            encrypt_fn=hook,
        )
        print(json.dumps(dataclasses.asdict(manifest), ensure_ascii=False))
        return 0
    except BackupError as exc:
        sys.stderr.write(f"[backup FAIL] {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
