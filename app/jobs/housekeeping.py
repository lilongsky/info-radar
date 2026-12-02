from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from sqlite3 import SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, Connection
from stat import S_ISREG

from ..config import Settings
from ..db import Database
from ..pipeline.sanitize import json_value

log = logging.getLogger(__name__)
_MEDIA_URL = re.compile(r"/api/media/([A-Za-z0-9_-]+)")


def _prune_raw_items(conn: Connection, cutoff: str, *, dry_run: bool) -> set[str]:
    # The indexed comparison handles UTC timestamps. The date check also guards older timestamps with offsets.
    eligible = """
        SELECT r.memory_id FROM raw_items r
        WHERE r.status='active' AND r.highlighted=0 AND r.timestamp < :cutoff
          AND julianday(r.timestamp) < julianday(:cutoff)
          AND EXISTS (SELECT 1 FROM reviewed_items ri WHERE ri.item_id=r.memory_id AND ri.disposition='filtered')
          AND NOT EXISTS (SELECT 1 FROM event_items ei WHERE ei.item_id=r.memory_id)
        """
    query = eligible if dry_run else f"""
        UPDATE raw_items SET status='pruned', content='', ocr_text='', media_json='[]', extra_json='{{}}'
        WHERE memory_id IN ({eligible}) RETURNING memory_id
        """
    item_ids = {row["memory_id"] for row in conn.execute(query, {"cutoff": cutoff})}
    if not dry_run:
        # Text changes already queue a revision through the trigger. Queue already-empty items too.
        conn.executemany("""
            INSERT INTO vector_updates(kind,memory_id,revision) VALUES ('items',?,1)
            ON CONFLICT(kind,memory_id) DO NOTHING
            """, ((item_id,) for item_id in item_ids))
    return item_ids


def _resolve_cache_paths(paths: set[str], root: Path) -> dict[str, Path]:
    resolved = {}
    for local_path in paths:
        try:
            path = Path(local_path).resolve()
        except (OSError, RuntimeError, ValueError):
            continue
        if path != root and path.is_relative_to(root):
            resolved[local_path] = path
    return resolved


def _thumbnail_paths(cache: Path) -> Iterator[tuple[str, Path]]:
    thumbs = cache / "thumbs"
    try:
        if thumbs.is_symlink():
            return
        thumbs_root = thumbs.resolve(strict=True)
        if thumbs_root != thumbs:
            return
        for path in thumbs_root.iterdir():
            if match := re.fullmatch(
                r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})_w\d+\.(?:jpeg|jpg|png|webp)",
                path.name, re.I,
            ):
                yield match[1].lower(), path
    except (FileNotFoundError, NotADirectoryError):
        return


def _retained_inodes(paths: set[str | Path]) -> set[tuple[int, int]]:
    inodes = set()
    for path in paths:
        try:
            info = os.stat(path)
        except (OSError, ValueError):
            continue
        if S_ISREG(info.st_mode):
            inodes.add((info.st_dev, info.st_ino))
    return inodes


def _prune_media_files(paths: set[Path], protected: set[tuple[int, int]], *,
                       dry_run: bool) -> tuple[int, int, set[Path]]:
    deleted = freed = 0
    failed = set()
    previewed = set()
    for path in paths:
        try:
            info = path.lstat()
            inode = (info.st_dev, info.st_ino)
            if not S_ISREG(info.st_mode) or inode in protected:
                continue
            if path.resolve(strict=True) != path:
                continue
            if dry_run:
                # A single directory entry can be recorded under multiple case spellings.
                if info.st_nlink == 1:
                    if inode in previewed:
                        continue
                    previewed.add(inode)
            else:
                path.unlink()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except (OSError, RuntimeError) as error:
            log.warning("Unable to inspect or remove cached media file %s (%s)", path.name, type(error).__name__)
            failed.add(path)
            continue
        deleted += 1
        freed += info.st_size
    return deleted, freed, failed


def _report_media_ids(content: str) -> Iterator[str]:
    pending: list[object] = [json_value(content, {})]
    while pending:
        node = pending.pop()
        if isinstance(node, dict):
            if isinstance(media_id := node.get("media_id"), str):
                yield media_id.strip()
            pending.extend(node.values())
        elif isinstance(node, list):
            pending.extend(node)
        elif isinstance(node, str):
            yield from _MEDIA_URL.findall(node)
            # Report hydration also accepts serialized arrays and objects inside the snapshot.
            if node.lstrip().startswith(("[", "{")):
                try:
                    pending.append(json.loads(node))
                except (ValueError, RecursionError):
                    continue


def _referenced_media_ids(conn: Connection, tables: set[str], pruning_items: set[str]) -> set[str]:
    referenced = set()
    raw_columns = {row["name"] for row in conn.execute("PRAGMA table_info(raw_items)")}
    if "media_json" in raw_columns:
        for row in conn.execute("""
            SELECT memory_id,media_json FROM raw_items WHERE status IS NOT 'pruned' AND media_json!='[]'
            """):
            if row["memory_id"] not in pruning_items:
                referenced.update(ref["media_id"] for ref in json_value(row["media_json"], [])
                                  if isinstance(ref, dict) and isinstance(ref.get("media_id"), str))
    if "reports" in tables:
        for row in conn.execute("SELECT content FROM reports"):
            referenced.update(_report_media_ids(row["content"]))
    return referenced


def _prune_media_assets(conn: Connection | None, cache: Path, cutoff: str, referenced: set[str], *,
                        dry_run: bool) -> tuple[int, int, int]:
    orphaned: dict[str, str | None] = {}
    retained_ids = referenced.copy()
    retained_paths: set[str | Path] = set()
    assets = conn.execute("""
        SELECT media_id,local_path,(created_at < :cutoff AND julianday(created_at) < julianday(:cutoff)) AS cold
        FROM media_assets
        """, {"cutoff": cutoff}) if conn is not None else ()
    for row in assets:
        if row["cold"] and row["media_id"] not in referenced:
            orphaned[row["media_id"]] = row["local_path"]
        else:
            retained_ids.add(row["media_id"])
            if row["local_path"]:
                retained_paths.add(row["local_path"])

    files_by_id: dict[str, set[Path]] = {media_id: set() for media_id in orphaned}
    files: set[Path] = set()
    if not cache.is_symlink():
        root = cache.parent.resolve() / cache.name
        paths = _resolve_cache_paths({path for path in orphaned.values() if path}, root)
        for media_id, local_path in orphaned.items():
            if local_path in paths:
                files_by_id[media_id].add(paths[local_path])
        for media_id, path in _thumbnail_paths(root):
            if media_id in files_by_id:
                files_by_id[media_id].add(path)
            elif media_id in retained_ids:
                retained_paths.add(path)
            else:
                files.add(path)

    files.update(path for paths in files_by_id.values() for path in paths)
    protected = _retained_inodes(retained_paths) if files else set()
    deleted_files, freed, failed = _prune_media_files(files, protected, dry_run=dry_run)
    orphan_ids = [media_id for media_id, paths in files_by_id.items() if paths.isdisjoint(failed)]
    if conn is not None and not dry_run:
        conn.executemany("DELETE FROM media_assets WHERE media_id=?", ((media_id,) for media_id in orphan_ids))
    return len(orphan_ids), deleted_files, freed


def _prune_storage(db: Database, cache: Path, cutoff: str, *, dry_run: bool) -> dict[str, int]:
    raw_count = 0
    if not dry_run:
        db.initialize()
    if db.path.exists():
        with db.connect() as conn:
            if dry_run:
                conn.execute("PRAGMA query_only=ON")
                if db.path.with_name(db.path.name + "-wal").exists():
                    # Leave pending WAL frames in place when the preview connection closes.
                    conn.setconfig(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
            conn.execute("BEGIN" if dry_run else "BEGIN IMMEDIATE")
            tables = {row["name"] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            item_ids = set()
            if {"raw_items", "reviewed_items", "event_items"} <= tables:
                item_ids = _prune_raw_items(conn, cutoff, dry_run=dry_run)
                raw_count = len(item_ids)
            if not dry_run:
                # Commit the tombstones before unlinking any files. Re-read references under a write lock.
                conn.commit()
                conn.execute("BEGIN IMMEDIATE")
            referenced = _referenced_media_ids(conn, tables, item_ids if dry_run else set())
            media_conn = conn if "media_assets" in tables else None
            asset_count, file_count, freed_bytes = _prune_media_assets(media_conn, cache, cutoff, referenced,
                                                                      dry_run=dry_run)
    else:
        asset_count, file_count, freed_bytes = _prune_media_assets(None, cache, cutoff, set(), dry_run=dry_run)

    return {
        "deleted_raw_items": raw_count,
        "deleted_media_assets": asset_count,
        "deleted_media_files": file_count,
        "freed_bytes": freed_bytes,
    }


def _prune_history(history: Path, keep: int, *, dry_run: bool) -> int:
    if history.is_symlink():
        return 0
    snapshots = sorted((path for path in history.glob("*.md") if not path.is_symlink() and path.is_file()),
                       key=lambda path: path.name, reverse=True)
    pruned = 0
    for path in snapshots[keep:]:
        if not dry_run:
            try:
                path.unlink()
            except FileNotFoundError:
                continue
        pruned += 1
    return pruned


def run(settings: Settings, *, dry_run: bool = False, vacuum: bool = False, moment: datetime | None = None) -> dict:
    data = settings.data
    data.mkdir(parents=True, exist_ok=True)
    with (data / ".housekeeping.lock").open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"busy": True}

        hot_days = max(14, settings.integer("HOUSEKEEPING_HOT_DAYS", 14))
        cold_days = max(hot_days, settings.integer("HOUSEKEEPING_COLD_DAYS", 30))
        keep = max(5, settings.integer("HOUSEKEEPING_CONSTITUTION_KEEP", 50))
        now_utc = moment.astimezone(timezone.utc) if moment is not None else datetime.now(timezone.utc)
        try:
            cutoff = now_utc - timedelta(days=cold_days)
        except OverflowError:
            cutoff = datetime.min.replace(tzinfo=timezone.utc)
        cold_cutoff = cutoff.isoformat(timespec="seconds")

        db = Database(data / "radar.db")
        summary = _prune_storage(db, data / "media_cache", cold_cutoff, dry_run=dry_run)
        history_count = _prune_history(data / "constitution_history", keep, dry_run=dry_run)
        if not dry_run:
            with db.connect() as conn:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                conn.execute("PRAGMA optimize").fetchall()
                if vacuum:
                    conn.execute("VACUUM")

        return {
            "dry_run": dry_run,
            "hot_days": hot_days,
            "cold_days": cold_days,
            **summary,
            "pruned_constitution_history": history_count,
            "vacuumed": bool(vacuum and not dry_run),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Prune cold radar data and rotate constitution history")
    parser.add_argument("--dry-run", action="store_true", help="Report the cleanup without applying it")
    parser.add_argument("--vacuum", action="store_true", help="Rebuild the SQLite database after cleanup")
    args = parser.parse_args()
    print(json.dumps(run(Settings.load(), dry_run=args.dry_run, vacuum=args.vacuum), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
