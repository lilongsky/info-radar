"""Append-only SQLite migration runner and database bootstrap."""

from __future__ import annotations

import sqlite3
import time
import uuid
from pathlib import Path

from inforadar.adapters.sqlite.connection import open_sqlite, transaction

DB_FILENAMES = {
    "radar": "radar.sqlite",
    "derived": "derived.sqlite",
    "ops": "ops.sqlite",
}


def default_migrations_dir() -> Path:
    """Return the repository `migrations/` directory."""
    return Path(__file__).resolve().parents[4] / "migrations"


def _split_sql_statements(script: str) -> list[str]:
    """Split a SQL migration script into executable statements without implicit COMMIT."""
    statements: list[str] = []
    buf: list[str] = []
    for line in script.splitlines():
        if line.lstrip().startswith("--") and not "".join(buf).strip():
            continue
        buf.append(line)
        candidate = "\n".join(buf)
        if sqlite3.complete_statement(candidate):
            stmt = candidate.strip()
            if stmt:
                statements.append(stmt)
            buf = []
    trailing = "\n".join(buf).strip()
    if trailing:
        statements.append(trailing)
    return statements


def apply_migrations(
    conn: sqlite3.Connection,
    db_migrations_dir: Path,
    *,
    now_ms: int | None = None,
) -> list[str]:
    """Apply all unapplied `.sql` migrations atomically in lexical order."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version TEXT PRIMARY KEY,
            applied_ms INTEGER NOT NULL
        ) STRICT;
        """
    )
    applied = {
        str(row["version"])
        for row in conn.execute("SELECT version FROM schema_migrations;").fetchall()
    }
    sql_files = sorted(p for p in Path(db_migrations_dir).glob("*.sql") if p.is_file())
    newly_applied: list[str] = []
    ts_ms = int(now_ms if now_ms is not None else time.time() * 1000)

    for sql_file in sql_files:
        version = sql_file.name
        if version in applied:
            continue
        statements = _split_sql_statements(sql_file.read_text(encoding="utf-8"))
        with transaction(conn):
            for stmt in statements:
                conn.execute(stmt)
            conn.execute(
                "INSERT INTO schema_migrations(version, applied_ms) VALUES (?, ?);",
                (version, ts_ms),
            )
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA recursive_triggers=ON;")
        newly_applied.append(version)
    return newly_applied


def apply_ops_migrations(
    conn: sqlite3.Connection,
    migrations_dir: Path | None = None,
    *,
    now_ms: int | None = None,
) -> list[str]:
    """Apply pending migrations for `ops.sqlite` (including `0002_native_sources.sql`)."""
    mig_root = Path(migrations_dir) if migrations_dir is not None else default_migrations_dir()
    return apply_migrations(conn, mig_root / "ops", now_ms=now_ms)


def init_databases(
    data_root: Path,
    migrations_dir: Path | None = None,
    *,
    instance_id: str | None = None,
    derived_dir: Path | None = None,
) -> dict[str, list[str]]:
    """Explicit `radar init` bootstrapper: creates DBs via `allow_create=True`."""
    root = Path(data_root)
    root.mkdir(parents=True, exist_ok=True)
    for sub in ("objects/sha256", "archive", "vectors", "reports"):
        (root / sub).mkdir(parents=True, exist_ok=True)

    d_root = Path(derived_dir) if derived_dir is not None else root
    d_root.mkdir(parents=True, exist_ok=True)

    instance_path = root / ".instance_id"
    if not instance_path.exists():
        instance_path.write_text((instance_id or uuid.uuid4().hex) + "\n", encoding="utf-8")

    mig_root = Path(migrations_dir) if migrations_dir is not None else default_migrations_dir()
    results: dict[str, list[str]] = {}
    for db_key, filename in DB_FILENAMES.items():
        target_dir = d_root if db_key == "derived" else root
        conn = open_sqlite(target_dir / filename, allow_create=True)
        try:
            results[db_key] = apply_migrations(conn, mig_root / db_key)
        finally:
            conn.close()
    return results


def rebuild_derived_database(
    data_root: Path,
    migrations_dir: Path | None = None,
    *,
    derived_dir: Path | None = None,
) -> list[str]:
    """Delete and recreate `derived.sqlite` schema cleanly without touching `radar.sqlite`."""
    root = Path(data_root)
    radar_path = root / "radar.sqlite"
    if not radar_path.is_file():
        raise FileNotFoundError(f"cannot rebuild derived without radar.sqlite: {radar_path}")

    d_root = Path(derived_dir) if derived_dir is not None else root
    d_root.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        candidate = d_root / f"derived.sqlite{suffix}"
        if candidate.exists():
            candidate.unlink()

    mig_root = Path(migrations_dir) if migrations_dir is not None else default_migrations_dir()
    conn = open_sqlite(d_root / "derived.sqlite", allow_create=True)
    try:
        return apply_migrations(conn, mig_root / "derived")
    finally:
        conn.close()
