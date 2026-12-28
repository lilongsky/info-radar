"""Contract tests for fail-closed DB opening and internal-disk preflight checks."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from inforadar.adapters.sqlite import init_databases, open_sqlite
from ops import preflight


def _make_binding(tmp_path: Path, *, create_db: bool = True) -> tuple[preflight.BindingConfig, Path]:
    base = tmp_path.resolve()
    mount = base / "mount_vol"
    data_root = mount / "InfoRadar2Data" / "shadow"
    data_root.mkdir(parents=True, exist_ok=True)
    if create_db:
        init_databases(data_root, instance_id="inst-shadow-01")
    else:
        (data_root / ".instance_id").write_text("inst-shadow-01\n", encoding="utf-8")

    cfg = preflight.BindingConfig(
        expected_mountpoint=str(mount),
        volume_uuid="00000000-0000-4000-8000-000000000001",
        data_root=str(data_root),
        instance_id="inst-shadow-01",
        radar_db=str(data_root / "radar.sqlite"),
        lock_file=str(base / "support" / "runtime.lock"),
        log_dir=str(base / "support" / "emergency-logs"),
    )
    return cfg, mount


def test_open_sqlite_fail_closed_when_missing(tmp_path: Path) -> None:
    missing_db = tmp_path / "unmounted" / "radar.sqlite"
    with pytest.raises(FileNotFoundError, match="mode=rw fail-closed"):
        open_sqlite(missing_db)
    assert not missing_db.exists()
    assert not (tmp_path / "unmounted").exists()

    target = tmp_path / "real.sqlite"
    open_sqlite(target, allow_create=True).close()
    sym = tmp_path / "sym.sqlite"
    sym.symlink_to(target)
    with pytest.raises(OSError, match="symlink"):
        open_sqlite(sym)


def test_preflight_valid_and_negative_cases(tmp_path: Path) -> None:
    cfg, mount = _make_binding(tmp_path, create_db=True)
    fake_plist = lambda mp: {"VolumeUUID": cfg.volume_uuid, "MountPoint": mp}

    # Valid case passes
    preflight.run_preflight(cfg, ismount_fn=lambda p: p == str(mount), diskutil_fn=fake_plist)

    # 1) Unmounted path fails and writes sanitized emergency log
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.run_preflight(cfg, ismount_fn=lambda _p: False, diskutil_fn=fake_plist)
    assert exc_info.value.stage == "mountpoint"

    # 2) Symlink spoof on mountpoint fails
    real_dir = tmp_path.resolve() / "real_target"
    real_dir.mkdir()
    spoof_mount = tmp_path.resolve() / "spoof_mount"
    spoof_mount.symlink_to(real_dir)
    spoof_cfg = preflight.BindingConfig(**{**cfg.__dict__, "expected_mountpoint": str(spoof_mount)})
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.run_preflight(spoof_cfg, ismount_fn=lambda _p: True, diskutil_fn=fake_plist)
    assert exc_info.value.stage == "mountpoint"

    # 3) Wrong VolumeUUID fails
    wrong_uuid_plist = lambda mp: {"VolumeUUID": "00000000-0000-0000-0000-000000000000", "MountPoint": mp}
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.run_preflight(cfg, ismount_fn=lambda _p: True, diskutil_fn=wrong_uuid_plist)
    assert exc_info.value.stage == "volume_uuid"

    # 4) Wrong .instance_id fails
    (Path(cfg.data_root) / ".instance_id").write_text("wrong-instance\n", encoding="utf-8")
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.run_preflight(cfg, ismount_fn=lambda _p: True, diskutil_fn=fake_plist)
    assert exc_info.value.stage == "instance_id"
    (Path(cfg.data_root) / ".instance_id").write_text("inst-shadow-01\n", encoding="utf-8")

    # 5) Concurrent flock blocks second instance
    fd = preflight.acquire_runtime_lock(cfg.lock_file)
    try:
        with pytest.raises(preflight.PreflightError) as exc_info:
            preflight.run_preflight(cfg, ismount_fn=lambda _p: True, diskutil_fn=fake_plist)
        assert exc_info.value.stage == "lock"
    finally:
        preflight.release_runtime_lock(fd)


def test_preflight_missing_db_fail_closed_and_system_python_cli(tmp_path: Path) -> None:
    cfg, mount = _make_binding(tmp_path, create_db=False)
    fake_plist = lambda mp: {"VolumeUUID": cfg.volume_uuid, "MountPoint": mp}
    with pytest.raises(preflight.PreflightError) as exc_info:
        preflight.run_preflight(cfg, ismount_fn=lambda _p: True, diskutil_fn=fake_plist)
    assert exc_info.value.stage == "sqlite_rw"
    assert not Path(cfg.radar_db).exists()

    # Check emergency log exists and redacts secrets
    log_files = list(Path(cfg.log_dir).glob("preflight-*.log"))
    assert len(log_files) == 1
    assert preflight.sanitize_message("Bearer abc123 sk-secretkey999") == "[REDACTED] [REDACTED]"

    # Subprocess check strictly via /usr/bin/python3 (Python 3.9.6 stdlib-only)
    preflight_script = Path(__file__).resolve().parents[2] / "ops" / "preflight.py"
    binding_file = tmp_path / "binding.json"
    binding_file.write_text(
        json.dumps(
            {
                "expected_mountpoint": str(tmp_path / "nonexistent_mount"),
                "volume_uuid": "WRONG-UUID",
                "data_root": str(tmp_path / "nonexistent_mount" / "data"),
                "instance_id": "x",
                "lock_file": str(tmp_path / "cli.lock"),
                "log_dir": str(tmp_path / "cli_logs"),
            }
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        ["/usr/bin/python3", str(preflight_script), "--binding", str(binding_file)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1
    assert "preflight FAIL:mountpoint" in proc.stderr
