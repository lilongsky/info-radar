#!/usr/bin/env python3
"""Idempotent fail-closed host setup for InfoRadar2 production launchd jobs.

Runs strictly on stdlib-only Python 3.9+. Never embeds secrets in plist XML or
shell scripts, and never touches V1 com.inforadar.* LaunchAgents.
"""

from __future__ import annotations

import argparse
import json
import os
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Dict, Optional, Sequence
from xml.sax.saxutils import escape as xml_escape

DISKUTIL_BIN = "/usr/sbin/diskutil"
PLUTIL_BIN = "/usr/bin/plutil"
LAUNCHCTL_BIN = "/bin/launchctl"
MANAGED_PLISTS = ("com.inforadar2.main.plist", "com.inforadar2.server.plist", "com.inforadar2.maintain.plist")
_PLACEHOLDER_RE = re.compile(r"__[A-Z0-9_]+__")


class SetupError(RuntimeError):
    """Raised when host setup validation fails."""


def _atomic_write_text(path: Path, content: str, mode: int) -> None:
    if path.is_symlink():
        raise SetupError(f"refusing to overwrite symlink: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}"
    try:
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.chmod(str(tmp), mode)
        os.replace(str(tmp), str(path))
    except OSError as exc:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise SetupError(f"failed writing {path}: {exc}") from exc


def _infer_mountpoint(data_root: Path) -> Path:
    parts = data_root.parts
    if len(parts) >= 3 and parts[0] == "/" and parts[1] == "Volumes":
        return Path("/") / parts[1] / parts[2]
    current = data_root
    while not os.path.ismount(str(current)) and current != current.parent:
        current = current.parent
    return current


def _read_volume_uuid(mountpoint: Path) -> str:
    if not mountpoint.is_absolute() or mountpoint.is_symlink():
        raise SetupError(f"mountpoint must be absolute and non-symlink: {mountpoint}")
    if not mountpoint.is_dir() or not os.path.ismount(str(mountpoint)):
        raise SetupError(f"mountpoint is not an active volume mount: {mountpoint}")
    proc = subprocess.run([DISKUTIL_BIN, "info", "-plist", str(mountpoint)], capture_output=True, check=False, timeout=10)
    if proc.returncode != 0:
        raise SetupError(f"diskutil info failed ({proc.returncode}): {proc.stderr.decode('utf-8', 'replace').strip()}")
    vol_uuid = str(plistlib.loads(proc.stdout).get("VolumeUUID", "")).strip().upper()
    if not vol_uuid:
        raise SetupError(f"diskutil did not return VolumeUUID for {mountpoint}")
    return vol_uuid


def _read_instance_id(data_root: Path, repo_root: Path) -> str:
    instance_file = data_root / ".instance_id"
    if instance_file.is_symlink() or not instance_file.is_file():
        raise SetupError(
            f"missing {instance_file}. Run initialization first:\n"
            f"  {repo_root / '.venv/bin/radar'} init --env main --data-root {data_root}"
        )
    instance_id = instance_file.read_text(encoding="utf-8").strip()
    if not instance_id:
        raise SetupError(f"empty .instance_id file: {instance_file}")
    return instance_id


def _build_run_with_env_script(magpie_settings: Path, env_local: Path, log_dir: Path) -> str:
    q_settings = shlex.quote(str(magpie_settings))
    q_env_local = shlex.quote(str(env_local))
    q_log_dir = shlex.quote(str(log_dir))
    return (
        "#!/bin/sh\nset -eu\n"
        'if [ "$#" -eq 0 ]; then echo "usage: run_with_env.sh <command> [args...]" >&2; exit 2; fi\n'
        f"MAGPIE_SETTINGS={q_settings}\nENV_LOCAL={q_env_local}\nLOG_DIR={q_log_dir}\n"
        'if [ -d "$LOG_DIR" ]; then\n'
        '    for __f in "$LOG_DIR"/launchd-*.log; do\n'
        '        [ -f "$__f" ] || continue\n'
        '        __sz="$(wc -c < "$__f" 2>/dev/null || echo 0)"\n'
        '        if [ "$__sz" -gt 10485760 ]; then\n'
        '            for __i in 4 3 2 1; do\n'
        '                if [ -f "$__f.$__i" ]; then mv -f "$__f.$__i" "$__f.$((__i + 1))"; fi\n'
        '            done\n'
        '            cp -p "$__f" "$__f.1" && : > "$__f"\n'
        '        fi\n'
        '    done\n'
        '    unset __f __sz __i\n'
        'fi\n'
        'if [ -z "${MAGPIE_API_KEY:-}" ] && [ -f "$MAGPIE_SETTINGS" ]; then\n'
        "    __magpie_key=\"$(/usr/bin/python3 - \"$MAGPIE_SETTINGS\" <<'PY' 2>/dev/null || true\n"
        "import json, sys\n"
        "try:\n"
        "    with open(sys.argv[1], 'r', encoding='utf-8') as fh:\n"
        "        val = str(json.load(fh).get('lanKey') or '').strip()\n"
        "    if val:\n"
        "        sys.stdout.write(val)\n"
        "except Exception:\n"
        "    pass\n"
        "PY\n)\"\n"
        '    if [ -n "$__magpie_key" ]; then export MAGPIE_API_KEY="$__magpie_key"; fi\n'
        "    unset __magpie_key\nfi\n"
        'if [ -f "$ENV_LOCAL" ]; then set -a; . "$ENV_LOCAL"; set +a; fi\n'
        'exec "$@"\n'
    )


def _render_plist(template_path: Path, tokens: Dict[str, str]) -> str:
    if not template_path.is_file():
        raise SetupError(f"plist template missing: {template_path}")
    text = template_path.read_text(encoding="utf-8")
    for key, val in tokens.items():
        text = text.replace(key, xml_escape(val))
    leftover = sorted(set(_PLACEHOLDER_RE.findall(text)))
    if leftover:
        raise SetupError(f"unresolved placeholders in {template_path.name}: {leftover}")
    return text


def _resolve_uv_bin() -> Path:
    preferred = Path("/opt/homebrew/bin/uv")
    if preferred.is_file() and os.access(preferred, os.X_OK):
        return preferred
    found = shutil.which("uv")
    if found:
        return Path(found)
    raise SetupError("uv executable not found (checked /opt/homebrew/bin/uv and PATH)")


def _run_checked(cmd: Sequence[str], label: str, timeout: int = 30) -> subprocess.CompletedProcess:
    proc = subprocess.run(list(cmd), capture_output=True, text=True, check=False, timeout=timeout)
    if proc.returncode != 0:
        raise SetupError(f"{label} failed: {(proc.stderr or proc.stdout).strip()}")
    return proc


def _install_launchd(rendered_dir: Path, launch_agents_dir: Path) -> Dict[str, str]:
    launch_agents_dir.mkdir(parents=True, exist_ok=True)
    uid = os.getuid()
    results: Dict[str, str] = {}
    for name in MANAGED_PLISTS:
        if not name.startswith("com.inforadar2."):
            raise SetupError(f"refusing to manage non-V2 LaunchAgent: {name}")
        src = rendered_dir / name
        _run_checked([PLUTIL_BIN, "-lint", str(src)], f"plutil -lint {name}")
        dst = launch_agents_dir / name
        label = name[:-len(".plist")]
        _atomic_write_text(dst, src.read_text(encoding="utf-8"), 0o644)
        subprocess.run([LAUNCHCTL_BIN, "bootout", f"gui/{uid}/{label}"], capture_output=True, text=True, check=False)
        _run_checked([LAUNCHCTL_BIN, "bootstrap", f"gui/{uid}", str(dst)], f"launchctl bootstrap {name}")
        results[name] = "bootstrapped"
    return results


def setup_production(args: argparse.Namespace) -> Dict[str, object]:
    home = Path.home()
    repo_root = Path(args.repo_root).expanduser().resolve()
    support_dir = Path(args.support_dir).expanduser().resolve()
    data_root = Path(args.data_root).expanduser().resolve()
    mountpoint = Path(args.mountpoint).expanduser().resolve() if args.mountpoint else _infer_mountpoint(data_root)
    v1_db = Path(args.v1_db).expanduser().resolve()
    magpie_settings = Path(args.magpie_settings).expanduser().resolve()
    launch_agents_dir = Path(args.launch_agents_dir).expanduser().resolve()

    preflight_src = repo_root / "ops" / "preflight.py"
    if not preflight_src.is_file():
        raise SetupError(f"preflight.py missing: {preflight_src}")

    vol_uuid = _read_volume_uuid(mountpoint)
    instance_id = _read_instance_id(data_root, repo_root)

    log_dir = support_dir / "emergency-logs"
    rendered_dir = support_dir / "launchd"
    log_dir.mkdir(parents=True, exist_ok=True)
    rendered_dir.mkdir(parents=True, exist_ok=True)

    preflight_dst = support_dir / "preflight.py"
    _atomic_write_text(preflight_dst, preflight_src.read_text(encoding="utf-8"), 0o755)

    base = {
        "expected_mountpoint": str(mountpoint), "volume_uuid": vol_uuid,
        "data_root": str(data_root), "instance_id": instance_id,
        "radar_db": str(data_root / "radar.sqlite"), "log_dir": str(log_dir),
    }
    main_binding = support_dir / "volume-binding.main.json"
    server_binding = support_dir / "volume-binding.server.json"
    _atomic_write_text(main_binding, json.dumps({**base, "lock_file": str(support_dir / "runtime.lock")}, indent=2) + "\n", 0o644)
    _atomic_write_text(server_binding, json.dumps({**base, "lock_file": str(support_dir / "server.lock")}, indent=2) + "\n", 0o644)

    env_wrapper = support_dir / "run_with_env.sh"
    _atomic_write_text(env_wrapper, _build_run_with_env_script(magpie_settings, support_dir / "env.local", log_dir), 0o700)

    uv_bin = _resolve_uv_bin()
    tokens = {
        "__HOME__": str(home), "__REPO_ROOT__": str(repo_root),
        "__DATA_ROOT__": str(data_root), "__V1_DB__": str(v1_db),
        "__SUPPORT_DIR__": str(support_dir), "__UV_BIN__": str(uv_bin),
    }
    rendered_paths = []
    for name in MANAGED_PLISTS:
        out_path = rendered_dir / name
        _atomic_write_text(out_path, _render_plist(repo_root / "ops" / "launchd" / name, tokens), 0o644)
        _run_checked([PLUTIL_BIN, "-lint", str(out_path)], f"plutil -lint {name}")
        rendered_paths.append(str(out_path))

    verified = False
    if args.verify or not args.skip_verify:
        for bp in (main_binding, server_binding):
            _run_checked(["/usr/bin/python3", str(preflight_dst), "--binding", str(bp), "--skip-lock"], f"preflight {bp.name}")
        verified = True

    installed = _install_launchd(rendered_dir, launch_agents_dir) if args.install_launchd else {}
    return {
        "status": "ok", "support_dir": str(support_dir), "mountpoint": str(mountpoint),
        "volume_uuid": vol_uuid, "instance_id": instance_id,
        "bindings": [str(main_binding), str(server_binding)],
        "rendered_plists": rendered_paths, "preflight_verified": verified, "launchd_installed": installed,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    home = Path.home()
    parser = argparse.ArgumentParser(description="Set up InfoRadar2 production support dir and launchd plists")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--support-dir", default=str(home / "Library/Application Support/InfoRadar2"))
    parser.add_argument("--data-root", default=str(home / "Library/Application Support/InfoRadar2/data/main"))
    parser.add_argument("--mountpoint", default=None)
    parser.add_argument("--v1-db", default=str(home / "info-radar/data/radar.db"))
    parser.add_argument("--magpie-settings", default=str(home / ".config/magpie/settings.json"))
    parser.add_argument("--launch-agents-dir", default=str(home / "Library/LaunchAgents"))
    parser.add_argument("--verify", action="store_true", help="Run preflight verification on both bindings")
    parser.add_argument("--skip-verify", action="store_true", help="Skip preflight verification after writing")
    parser.add_argument("--install-launchd", action="store_true", help="Copy and bootstrap ONLY com.inforadar2.* plists")
    args = parser.parse_args(argv)
    try:
        print(json.dumps(setup_production(args), ensure_ascii=False, indent=2))
        return 0
    except SetupError as exc:
        sys.stderr.write(f"[setup FAIL] {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
