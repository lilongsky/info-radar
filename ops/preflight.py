#!/usr/bin/env python3
"""Fail-closed internal-disk preflight gate for InfoRadar2.

MUST run strictly on /usr/bin/python3 (Python 3.9.6+, stdlib ONLY, zero
third-party imports) so an unmounted external drive fails cleanly and logs to
the internal SSD.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import fcntl
import json
import os
import plistlib
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from typing import Any, Callable, Dict, Optional, Sequence

DEFAULT_SUPPORT_DIR = os.path.expanduser("~/Library/Application Support/InfoRadar2")
DEFAULT_BINDING_PATH = os.path.join(DEFAULT_SUPPORT_DIR, "volume-binding.json")
DEFAULT_LOCK_PATH = os.path.join(DEFAULT_SUPPORT_DIR, "runtime.lock")
DEFAULT_LOG_DIR = os.path.join(DEFAULT_SUPPORT_DIR, "emergency-logs")
DISKUTIL_BIN = "/usr/sbin/diskutil"
_SECRET_RE = re.compile(r"(sk-[A-Za-z0-9_-]{8,}|Bearer\s+\S+|token=\S+)", re.IGNORECASE)


class PreflightError(RuntimeError):
    """Raised when any fail-closed storage or lock verification fails."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


@dataclasses.dataclass(frozen=True)
class BindingConfig:
    expected_mountpoint: str
    volume_uuid: str
    data_root: str
    instance_id: str
    radar_db: str
    lock_file: str
    log_dir: str


def sanitize_message(text: str) -> str:
    """Redact potential credential-like substrings before writing logs."""
    return _SECRET_RE.sub("[REDACTED]", text).replace("\r", " ").replace("\n", " ")[:500]


def write_emergency_log(
    log_dir: str, stage: str, message: str, extra: Optional[Dict[str, str]] = None
) -> Optional[str]:
    """Write a sanitized emergency log line to the internal SSD."""
    try:
        os.makedirs(log_dir, exist_ok=True)
        now = datetime.datetime.now(datetime.timezone.utc)
        log_path = os.path.join(log_dir, f"preflight-{now.strftime('%Y-%m-%d')}.log")
        payload: Dict[str, Any] = {
            "ts_utc": now.isoformat(), "stage": stage, "pid": os.getpid(),
            "message": sanitize_message(message),
        }
        if extra:
            payload["details"] = {k: sanitize_message(str(v)) for k, v in extra.items()}
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
        return log_path
    except OSError:
        return None


def load_binding_config(
    binding_path: Optional[str],
    overrides: Optional[Dict[str, Optional[str]]] = None,
) -> BindingConfig:
    """Load volume-binding.json and apply explicit CLI overrides."""
    raw: Dict[str, Any] = {}
    if binding_path and os.path.exists(binding_path):
        if os.path.islink(binding_path):
            raise PreflightError("binding", f"binding file must not be a symlink: {binding_path}")
        with open(binding_path, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    elif binding_path and not overrides:
        raise PreflightError("binding", f"binding file not found: {binding_path}")

    ov = overrides or {}
    mountpoint = ov.get("expected_mountpoint") or raw.get("expected_mountpoint")
    vol_uuid = ov.get("volume_uuid") or raw.get("volume_uuid")
    data_root = ov.get("data_root") or raw.get("data_root")
    instance_id = ov.get("instance_id") or raw.get("instance_id")
    if not mountpoint or not vol_uuid or not data_root or not instance_id:
        raise PreflightError("binding", "binding requires expected_mountpoint, volume_uuid, data_root, instance_id")
    return BindingConfig(
        expected_mountpoint=str(mountpoint),
        volume_uuid=str(vol_uuid).strip().upper(),
        data_root=str(data_root),
        instance_id=str(instance_id).strip(),
        radar_db=str(ov.get("radar_db") or raw.get("radar_db") or os.path.join(str(data_root), "radar.sqlite")),
        lock_file=os.path.expanduser(str(ov.get("lock_file") or raw.get("lock_file") or DEFAULT_LOCK_PATH)),
        log_dir=os.path.expanduser(str(ov.get("log_dir") or raw.get("log_dir") or DEFAULT_LOG_DIR)),
    )


def acquire_runtime_lock(lock_path: str) -> int:
    """Acquire non-blocking exclusive flock on runtime.lock and return fd."""
    os.makedirs(os.path.dirname(os.path.abspath(lock_path)), exist_ok=True)
    if os.path.islink(lock_path):
        raise PreflightError("lock", f"runtime.lock must not be a symlink: {lock_path}")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        raise PreflightError("lock", f"unable to acquire exclusive runtime.lock: {exc}") from exc
    os.ftruncate(fd, 0)
    os.lseek(fd, 0, os.SEEK_SET)
    os.write(fd, f"{os.getpid()}\n".encode("ascii"))
    return fd


def release_runtime_lock(fd: Optional[int]) -> None:
    """Release exclusive flock and close file descriptor."""
    if fd is None:
        return
    for fn in (lambda: fcntl.flock(fd, fcntl.LOCK_UN), lambda: os.close(fd)):
        try:
            fn()
        except OSError:
            pass


def verify_mountpoint(
    expected_mountpoint: str,
    data_root: str,
    ismount_fn: Callable[[str], bool] = os.path.ismount,
) -> str:
    """Verify mountpoint is a real directory mount (not a symlink or spoofed path)."""
    if not os.path.isabs(expected_mountpoint):
        raise PreflightError("mountpoint", f"expected_mountpoint must be absolute: {expected_mountpoint}")
    if os.path.islink(expected_mountpoint):
        raise PreflightError("mountpoint", f"mountpoint is a symlink (spoof blocked): {expected_mountpoint}")

    norm_mount = os.path.normpath(expected_mountpoint)
    real_mount = os.path.realpath(norm_mount)
    if real_mount != norm_mount:
        raise PreflightError("mountpoint", f"mountpoint realpath mismatch: {norm_mount} != {real_mount}")
    if not os.path.isdir(real_mount):
        raise PreflightError("mountpoint", f"mountpoint directory missing: {real_mount}")
    if not ismount_fn(real_mount):
        raise PreflightError("mountpoint", f"path is not an active mountpoint: {real_mount}")

    if os.path.islink(data_root):
        raise PreflightError("mountpoint", f"data_root must not be a symlink: {data_root}")
    real_root = os.path.realpath(data_root)
    prefix = real_mount if real_mount.endswith(os.sep) else real_mount + os.sep
    if real_root != real_mount and not real_root.startswith(prefix):
        raise PreflightError("mountpoint", f"data_root escapes mountpoint: {real_root}")
    return real_mount


def query_diskutil_plist(
    mountpoint: str,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> Dict[str, Any]:
    """Run `diskutil info -plist` on the mountpoint and return parsed plist dict."""
    try:
        proc = runner([DISKUTIL_BIN, "info", "-plist", mountpoint], capture_output=True, check=False, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise PreflightError("volume_uuid", f"diskutil invocation failed: {exc}") from exc
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip() if proc.stderr else ""
        raise PreflightError("volume_uuid", f"diskutil exited {proc.returncode}: {err}")
    try:
        data = plistlib.loads(proc.stdout)
    except Exception as exc:
        raise PreflightError("volume_uuid", f"failed to parse diskutil plist: {exc}") from exc
    if not isinstance(data, dict):
        raise PreflightError("volume_uuid", "diskutil plist did not return a dict")
    return data


def verify_volume_and_instance(
    cfg: BindingConfig,
    real_mount: str,
    diskutil_fn: Optional[Callable[[str], Dict[str, Any]]] = None,
) -> None:
    """Verify diskutil VolumeUUID and data_root/.instance_id match binding."""
    info = diskutil_fn(real_mount) if diskutil_fn else query_diskutil_plist(real_mount)
    actual_uuid = str(info.get("VolumeUUID", "")).strip().upper()
    if not actual_uuid or actual_uuid != cfg.volume_uuid:
        raise PreflightError(
            "volume_uuid",
            f"VolumeUUID mismatch: expected={cfg.volume_uuid} actual={actual_uuid or 'MISSING'}",
        )
    plist_mount = info.get("MountPoint")
    if plist_mount and os.path.realpath(str(plist_mount)) != real_mount:
        raise PreflightError("volume_uuid", f"diskutil MountPoint mismatch: {real_mount} != {plist_mount}")

    instance_file = os.path.join(cfg.data_root, ".instance_id")
    if os.path.islink(instance_file) or not os.path.isfile(instance_file):
        raise PreflightError("instance_id", f"missing or invalid .instance_id: {instance_file}")
    with open(instance_file, "r", encoding="utf-8") as fh:
        actual_instance = fh.read().strip()
    if actual_instance != cfg.instance_id:
        raise PreflightError(
            "instance_id",
            f"instance_id mismatch: expected={cfg.instance_id} actual={actual_instance or 'EMPTY'}",
        )


def _close_quiet(fd: Optional[int]) -> None:
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            pass


def verify_tcc_rw_probe(data_root: str) -> None:
    """Create, write, fsync, read, and unlink a probe file to verify TCC RW permission."""
    if not os.path.isdir(data_root):
        raise PreflightError("tcc_probe", f"data_root directory missing: {data_root}")
    token = f"inforadar2-probe-{os.getpid()}-{time.time_ns()}-{uuid.uuid4().hex}"
    probe_path = os.path.join(data_root, f".preflight_probe_{os.getpid()}_{uuid.uuid4().hex[:8]}.tmp")
    fd: Optional[int] = None
    try:
        fd = os.open(probe_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        os.write(fd, token.encode("utf-8"))
        os.fsync(fd)
        os.close(fd)
        fd = None
        with open(probe_path, "r", encoding="utf-8") as fh:
            if fh.read() != token:
                raise PreflightError("tcc_probe", "probe readback mismatch")
    except PreflightError:
        raise
    except OSError as exc:
        raise PreflightError("tcc_probe", f"removable volume RW probe failed (TCC/IO): {exc}") from exc
    finally:
        _close_quiet(fd)
        if os.path.exists(probe_path):
            try:
                os.unlink(probe_path)
            except OSError:
                pass


def verify_sqlite_rw(radar_db: str, data_root: str) -> None:
    """Open radar.sqlite strictly with mode=rw (fail-closed if missing)."""
    if os.path.islink(radar_db):
        raise PreflightError("sqlite_rw", f"radar_db must not be a symlink: {radar_db}")
    real_db = os.path.realpath(radar_db)
    if not real_db.startswith(os.path.realpath(data_root) + os.sep):
        raise PreflightError("sqlite_rw", f"radar_db outside data_root: {real_db}")
    if not os.path.isfile(real_db):
        raise PreflightError("sqlite_rw", f"radar.sqlite missing (fail-closed): {real_db}")
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = sqlite3.connect(f"file:{real_db}?mode=rw", uri=True, timeout=5.0)
        conn.execute("PRAGMA busy_timeout=5000;")
        row = conn.execute("SELECT 1;").fetchone()
        if not row or row[0] != 1:
            raise PreflightError("sqlite_rw", "unexpected SELECT 1 result from radar.sqlite")
    except sqlite3.Error as exc:
        raise PreflightError("sqlite_rw", f"sqlite mode=rw open failed: {exc}") from exc
    finally:
        if conn is not None:
            conn.close()


def run_preflight(
    cfg: BindingConfig,
    *,
    skip_db_check: bool = False,
    skip_lock: bool = False,
    ismount_fn: Callable[[str], bool] = os.path.ismount,
    diskutil_fn: Optional[Callable[[str], Dict[str, Any]]] = None,
    hold_lock: bool = False,
) -> Optional[int]:
    """Run all 5 preflight checks. Returns open lock fd if hold_lock=True."""
    if skip_lock and hold_lock:
        raise PreflightError("lock", "--skip-lock cannot be combined with hold_lock/--exec")
    lock_fd: Optional[int] = None
    try:
        lock_fd = None if skip_lock else acquire_runtime_lock(cfg.lock_file)
        real_mount = verify_mountpoint(cfg.expected_mountpoint, cfg.data_root, ismount_fn=ismount_fn)
        verify_volume_and_instance(cfg, real_mount, diskutil_fn=diskutil_fn)
        verify_tcc_rw_probe(cfg.data_root)
        if not skip_db_check:
            verify_sqlite_rw(cfg.radar_db, cfg.data_root)
        if hold_lock:
            return lock_fd
        release_runtime_lock(lock_fd)
        return None
    except PreflightError as exc:
        release_runtime_lock(lock_fd)
        write_emergency_log(cfg.log_dir, exc.stage, str(exc), {"mountpoint": cfg.expected_mountpoint, "data_root": cfg.data_root})
        raise
    except Exception as exc:
        release_runtime_lock(lock_fd)
        write_emergency_log(cfg.log_dir, "unexpected", str(exc))
        raise PreflightError("unexpected", str(exc)) from exc

def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="InfoRadar2 fail-closed external volume preflight")
    parser.add_argument("--binding", default=DEFAULT_BINDING_PATH, help="Path to volume-binding.json")
    for flag in ("expected-mountpoint", "volume-uuid", "data-root", "instance-id", "radar-db", "lock-file", "log-dir"):
        parser.add_argument(f"--{flag}", default=None)
    parser.add_argument("--skip-db-check", action="store_true", help="Skip mode=rw check (init only)")
    parser.add_argument("--skip-lock", action="store_true", help="Skip flock acquisition (config check only; no --exec)")
    parser.add_argument("--exec", nargs=argparse.REMAINDER, dest="exec_cmd", help="Command to run under lock")
    args = parser.parse_args(argv)
    if args.skip_lock and args.exec_cmd:
        sys.stderr.write("[preflight FAIL:lock] --skip-lock cannot be combined with --exec\n")
        return 2
    overrides = {k: getattr(args, k) for k in ("expected_mountpoint", "volume_uuid", "data_root", "instance_id", "radar_db", "lock_file", "log_dir")}
    has_overrides = any(v is not None for v in overrides.values())
    try:
        cfg = load_binding_config(None if (has_overrides and not os.path.exists(args.binding)) else args.binding, overrides=overrides)
    except PreflightError as exc:
        write_emergency_log(args.log_dir or DEFAULT_LOG_DIR, exc.stage, str(exc))
        sys.stderr.write(f"[preflight FAIL:{exc.stage}] {sanitize_message(str(exc))}\n")
        return 2
    lock_fd: Optional[int] = None
    try:
        lock_fd = run_preflight(cfg, skip_db_check=args.skip_db_check, skip_lock=args.skip_lock, hold_lock=bool(args.exec_cmd))
        if args.exec_cmd:
            cmd = list(args.exec_cmd[1:] if args.exec_cmd[0] == "--" else args.exec_cmd)
            if not cmd:
                raise PreflightError("exec", "--exec provided with empty command")
            return int(subprocess.run(cmd, check=False).returncode)
        print(json.dumps({"status": "ok", "mountpoint": cfg.expected_mountpoint, "data_root": cfg.data_root}))
        return 0
    except PreflightError as exc:
        sys.stderr.write(f"[preflight FAIL:{exc.stage}] {sanitize_message(str(exc))}\n")
        return 1
    finally:
        release_runtime_lock(lock_fd)


if __name__ == "__main__":
    raise SystemExit(main())
