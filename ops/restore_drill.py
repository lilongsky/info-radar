#!/usr/bin/env python3
"""Isolated temporary-directory restore drill verifying backup integrity and full issue readability."""

from __future__ import annotations

import argparse
import dataclasses
import json
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from ops.backup import BackupError, run_backup, sha256_file, verify_sqlite_integrity

REQUIRED_RADAR_TABLES = {"artifact", "intent", "topic", "issue", "citation", "checkpoint", "outbox"}


class RestoreDrillError(RuntimeError):
    """Raised when backup verification or restore-drill readability fails."""


@dataclasses.dataclass(frozen=True)
class RestoreDrillResult:
    snapshot_id: str
    restored_dir: str
    checksums_verified: int
    integrity_ok: bool
    fk_ok: bool
    issues_verified: int
    citations_verified: int
    artifacts_count: int
    issue_ids: List[str]


def verify_manifest_checksums(snap_dir: Path) -> Dict[str, str]:
    """Verify every file listed in manifest.json against its recorded SHA-256."""
    manifest_path = snap_dir / "manifest.json"
    if not manifest_path.is_file():
        raise RestoreDrillError(f"manifest.json missing in snapshot: {snap_dir}")
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    files = data.get("files")
    if not isinstance(files, dict) or not files:
        raise RestoreDrillError("manifest.json contains no file checksums")
    snap_root = snap_dir.resolve()
    for rel_name, expected_sha in files.items():
        if not isinstance(rel_name, str) or not rel_name or rel_name.startswith("/"):
            raise RestoreDrillError(f"invalid snapshot path in manifest: {rel_name!r}")
        target = (snap_root / rel_name).resolve()
        try:
            target.relative_to(snap_root)
        except ValueError as exc:
            raise RestoreDrillError(f"snapshot path escapes root: {rel_name!r}") from exc
        if not target.is_file():
            raise RestoreDrillError(f"snapshot file missing: {target}")
        actual_sha = sha256_file(target)
        if actual_sha != expected_sha:
            raise RestoreDrillError(f"SHA-256 mismatch for {rel_name}: expected={expected_sha} actual={actual_sha}")
    return files


def verify_restored_radar_db(radar_db: Path, *, restore_root: Optional[Path] = None) -> Dict[str, Any]:
    """Verify schema, integrity, issues JSON validity, and citation->artifact pin integrity."""
    verify_sqlite_integrity(radar_db)
    conn = sqlite3.connect(f"file:{radar_db}?mode=rw", uri=True, timeout=5.0)
    try:
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA recursive_triggers=ON;")
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()
        }
        missing = sorted(REQUIRED_RADAR_TABLES - tables)
        if missing:
            raise RestoreDrillError(f"restored radar.sqlite missing required tables: {missing}")

        issues = conn.execute(
            "SELECT id, slot, kind, at_ms, recipe, coverage, cards, digest FROM issue ORDER BY at_ms DESC;"
        ).fetchall()
        issue_ids: List[str] = []
        for row in issues:
            issue_id, _slot, _kind, _at_ms, recipe, coverage, cards, _digest = row
            try:
                json.loads(recipe)
                json.loads(coverage)
                parsed_cards = json.loads(cards)
                if not isinstance(parsed_cards, list):
                    raise ValueError("cards must be JSON array")
            except Exception as exc:
                raise RestoreDrillError(f"corrupt JSON in restored issue {issue_id}: {exc}") from exc
            issue_ids.append(str(issue_id))

        citations = conn.execute(
            """
            SELECT c.issue_id, c.card_id, c.sid, c.tid, c.a, a.storage
            FROM citation c
            JOIN artifact a ON a.a = c.a
            JOIN topic t ON t.tid = c.tid
            JOIN issue i ON i.id = c.issue_id;
            """
        ).fetchall()
        total_citations = int(conn.execute("SELECT COUNT(*) FROM citation;").fetchone()[0])
        if len(citations) != total_citations:
            raise RestoreDrillError(f"dangling citation references: {len(citations)} != {total_citations}")
        for issue_id, _card_id, _sid, _tid, a, storage in citations:
            if storage == "stub":
                raise RestoreDrillError(f"restored citation in {issue_id} points to stub artifact {a}")

        if restore_root is not None and (restore_root / "archive").is_dir():
            root_resolved = restore_root.resolve()
            cold_rows = conn.execute(
                "SELECT a, archive_ref FROM artifact WHERE storage = 'cold';"
            ).fetchall()
            for art_a, ref in cold_rows:
                if not ref or not isinstance(ref, str) or ref.startswith("/"):
                    raise RestoreDrillError(f"cold artifact {art_a} has invalid archive_ref: {ref!r}")
                arc_path = (root_resolved / ref).resolve()
                try:
                    arc_path.relative_to(root_resolved)
                except ValueError as exc:
                    raise RestoreDrillError(f"cold artifact {art_a} archive_ref escapes root: {ref!r}") from exc
                if not arc_path.is_file():
                    raise RestoreDrillError(f"cold artifact {art_a} archive file missing from snapshot: {ref}")

        artifacts_count = int(conn.execute("SELECT COUNT(*) FROM artifact;").fetchone()[0])
        return {
            "issues_verified": len(issue_ids),
            "citations_verified": total_citations,
            "artifacts_count": artifacts_count,
            "issue_ids": issue_ids,
        }
    finally:
        conn.close()


def run_restore_drill(
    snapshot_dir: Path,
    *,
    decrypt_fn: Optional[Callable[[Path, Path], None]] = None,
    keep_temp: bool = False,
) -> RestoreDrillResult:
    """Restore snapshot_dir into an isolated temporary directory and verify readability."""
    snap_dir = Path(snapshot_dir).resolve()
    files = verify_manifest_checksums(snap_dir)
    manifest = json.loads((snap_dir / "manifest.json").read_text(encoding="utf-8"))
    snap_id = str(manifest.get("snapshot_id", snap_dir.name))

    tmp_dir = Path(tempfile.mkdtemp(prefix="inforadar2_restore_drill_"))
    try:
        if decrypt_fn is not None:
            decrypt_fn(snap_dir, tmp_dir)
        else:
            for name in files:
                if name.endswith(".sqlite") or name == ".instance_id" or name.startswith("archive/"):
                    dst = tmp_dir / name
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(snap_dir / name, dst)

        for db_name in ("derived.sqlite", "ops.sqlite"):
            candidate = tmp_dir / db_name
            if candidate.is_file():
                verify_sqlite_integrity(candidate)

        radar_info = verify_restored_radar_db(tmp_dir / "radar.sqlite", restore_root=tmp_dir)
        return RestoreDrillResult(
            snapshot_id=snap_id,
            restored_dir=str(tmp_dir),
            checksums_verified=len(files),
            integrity_ok=True,
            fk_ok=True,
            issues_verified=radar_info["issues_verified"],
            citations_verified=radar_info["citations_verified"],
            artifacts_count=radar_info["artifacts_count"],
            issue_ids=radar_info["issue_ids"],
        )
    except BackupError as exc:
        raise RestoreDrillError(str(exc)) from exc
    finally:
        if not keep_temp and tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)


def run_live_backup_and_restore_drill(data_root: Path, *, keep_temp: bool = False) -> RestoreDrillResult:
    """Take a fresh online backup into a temp staging area and execute a full restore drill."""
    with tempfile.TemporaryDirectory(prefix="inforadar2_drill_stage_") as stage_dir:
        manifest = run_backup(data_root, Path(stage_dir))
        return run_restore_drill(Path(manifest.snapshot_dir), keep_temp=keep_temp)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="InfoRadar2 isolated backup & restore drill")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--snapshot-dir", type=Path, help="Existing backup snapshot directory")
    group.add_argument("--data-root", type=Path, help="Live data root to snapshot and restore-drill")
    parser.add_argument("--keep-temp", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.snapshot_dir is not None:
            result = run_restore_drill(args.snapshot_dir, keep_temp=args.keep_temp)
        else:
            result = run_live_backup_and_restore_drill(args.data_root, keep_temp=args.keep_temp)
        print(json.dumps(dataclasses.asdict(result), ensure_ascii=False))
        return 0
    except (RestoreDrillError, BackupError) as exc:
        sys.stderr.write(f"[restore-drill FAIL] {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
