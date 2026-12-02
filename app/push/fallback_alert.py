from __future__ import annotations

from datetime import datetime, timedelta, timezone

from ..config import Settings
from ..db import Database, now, parse_utc
from .webpush import notify


def overdue_sources(db: Database) -> list[dict]:
    moment = datetime.now(timezone.utc)
    with db.connect() as conn:
        conn.create_function("casefold", 1, str.casefold, deterministic=True)
        rows = [dict(row) for row in conn.execute("""
            SELECT w.* FROM channel_watermarks w
            WHERE NOT EXISTS (
                SELECT 1 FROM channel_blacklist b
                WHERE b.source = w.source
                    AND (b.channel_id = w.channel_id
                         OR (w.source = 'xiaohongshu' AND casefold(b.channel_id) = casefold(w.channel_id)))
            )
            ORDER BY w.source, w.channel_id
            """)]
    for row in rows:
        hours = row["expected_interval_hours"]
        last = parse_utc(row["last_success"])
        row["overdue"] = bool(hours and last and moment - last > timedelta(hours=hours))
    return rows


def warn_if_overdue(settings: Settings, db: Database) -> int:
    pending = [item for item in overdue_sources(db) if item["overdue"] and not item["alert_at"]]
    if not pending:
        return 0
    count = len(pending)
    title = "信息雷达采集超时"
    body = "、".join(row["channel_name"] for row in pending[:3])
    if count > 1:
        title += f"（{count} 个源）"
    if count > 3:
        body += f" 等 {count} 个"
    if not notify(settings, db, title, body):
        return 0

    stamp = now()
    with db.connect() as connection:
        connection.executemany("UPDATE channel_watermarks SET alert_at=? WHERE source=? AND channel_id=?",
                               [(stamp, row["source"], row["channel_id"]) for row in pending])
    return count
