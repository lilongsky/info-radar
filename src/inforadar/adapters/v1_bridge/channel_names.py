"""Strictly read-only V1 channel name loader from legacy `radar.db`."""

from __future__ import annotations

import sqlite3
from pathlib import Path


def clean_channel_id(raw: str | None) -> str:
    """Trim whitespace and strip stray wrapping single/double quotes from legacy channel IDs."""
    return str(raw or "").strip().strip("'\"")


def load_v1_channel_names(v1_db_path: Path | str) -> dict[str, str]:
    """Read distinct `(source, channel_id) -> channel_name` strictly read-only from V1 DB."""
    db_path = Path(v1_db_path)
    if not db_path.is_file():
        return {}
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    try:
        conn.execute("PRAGMA query_only=ON;")
        rows = conn.execute(
            """
            SELECT DISTINCT source, channel_id, channel_name
            FROM raw_items
            WHERE channel_name IS NOT NULL AND TRIM(channel_name) != '';
            """
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()

    names: dict[str, str] = {}
    for source, channel_id, channel_name in rows:
        src = str(source or "").strip()
        cid = clean_channel_id(channel_id)
        cname = str(channel_name or "").strip()
        if not src or not cid or not cname:
            continue
        names.setdefault(f"{src}:{cid}", cname)
    return names
