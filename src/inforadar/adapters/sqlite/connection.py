"""Sole SQLite connection factory enforcing fail-closed mode=rw and safety PRAGMAs."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_FALLBACK_GUARD = threading.Lock()
_FALLBACK_LOCKS: dict[int, threading.RLock] = {}


class _LockedConnection(sqlite3.Connection):
    """SQLite connection carrying its own re-entrant transaction lock."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.tx_lock = threading.RLock()
        self.sp_depth = 0


def _conn_lock(conn: sqlite3.Connection) -> Any:
    lock = getattr(conn, "tx_lock", None)
    if lock is not None and hasattr(lock, "acquire"):
        return lock
    cid = id(conn)
    with _FALLBACK_GUARD:
        existing = _FALLBACK_LOCKS.get(cid)
        if existing is None:
            existing = threading.RLock()
            _FALLBACK_LOCKS[cid] = existing
        return existing


def open_sqlite(
    db_path: Path,
    *,
    allow_create: bool = False,
    read_only: bool = False,
    timeout_sec: float = 5.0,
    cache_kib: int = 16000,
    mmap_bytes: int = 67108864,
    temp_store: str = "MEMORY",
) -> sqlite3.Connection:
    """Open a SQLite connection with mandatory safety PRAGMAs.

    Fail-closed by default: `allow_create=False` requires the database file to
    already exist and opens it with `?mode=rw`, preventing silent empty DB
    creation when an external volume is unmounted. `allow_create=True` is
    reserved exclusively for `init_databases()` / schema bootstrap.
    """
    if read_only and allow_create:
        raise ValueError("read_only and allow_create are mutually exclusive")

    path = Path(db_path)
    if path.is_symlink():
        raise OSError(f"refusing to open symlinked database path: {path}")

    resolved = path.resolve()
    eff_mmap = 0 if str(resolved).startswith("/Volumes/") else max(0, int(mmap_bytes))
    if read_only:
        if not resolved.is_file():
            raise FileNotFoundError(f"database missing (mode=ro fail-closed): {resolved}")
        conn = sqlite3.connect(
            f"file:{resolved}?mode=ro",
            uri=True,
            timeout=timeout_sec,
            isolation_level=None,
            check_same_thread=False,
            factory=_LockedConnection,
        )
        conn.row_factory = sqlite3.Row
        ts_val = "FILE" if str(temp_store).upper() == "FILE" else "MEMORY"
        conn.execute("PRAGMA query_only=ON;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute(f"PRAGMA cache_size=-{max(500, int(cache_kib))};")
        conn.execute(f"PRAGMA mmap_size={eff_mmap};")
        conn.execute(f"PRAGMA temp_store={ts_val};")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    if not allow_create:
        if not resolved.is_file():
            raise FileNotFoundError(f"database missing (mode=rw fail-closed): {resolved}")
        uri = f"file:{resolved}?mode=rw"
    else:
        resolved.parent.mkdir(parents=True, exist_ok=True)
        uri = f"file:{resolved}?mode=rwc"

    conn = sqlite3.connect(
        uri,
        uri=True,
        timeout=timeout_sec,
        isolation_level=None,
        check_same_thread=False,
        factory=_LockedConnection,
    )
    conn.row_factory = sqlite3.Row
    ts_val = "FILE" if str(temp_store).upper() == "FILE" else "MEMORY"
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=FULL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA recursive_triggers=ON;")
    conn.execute(f"PRAGMA cache_size=-{max(500, int(cache_kib))};")
    conn.execute(f"PRAGMA mmap_size={eff_mmap};")
    conn.execute("PRAGMA journal_size_limit=33554432;")
    conn.execute(f"PRAGMA temp_store={ts_val};")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Execute an atomic SQLite write transaction guarded by a per-connection RLock."""
    with _conn_lock(conn):
        if conn.in_transaction:
            depth = int(getattr(conn, "sp_depth", 0)) + 1
            if isinstance(conn, _LockedConnection):
                conn.sp_depth = depth
            sp_name = f"sp_nested_{depth}"
            conn.execute(f"SAVEPOINT {sp_name};")
            try:
                yield conn
            except BaseException:
                conn.execute(f"ROLLBACK TO SAVEPOINT {sp_name};")
                conn.execute(f"RELEASE SAVEPOINT {sp_name};")
                raise
            else:
                conn.execute(f"RELEASE SAVEPOINT {sp_name};")
            finally:
                if isinstance(conn, _LockedConnection):
                    conn.sp_depth = max(0, depth - 1)
            return

        conn.execute("BEGIN IMMEDIATE;")
        try:
            yield conn
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        if conn.in_transaction:
            try:
                conn.execute("COMMIT;")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise


def wal_truncate_checkpoint(conn: sqlite3.Connection) -> tuple[int, int, int]:
    """Run PRAGMA optimize followed by a TRUNCATE WAL checkpoint without full VACUUM."""
    with _conn_lock(conn):
        conn.execute("PRAGMA optimize;")
        row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchone()
        if row is None:
            return (0, 0, 0)
        return (int(row[0]), int(row[1]), int(row[2]))
