"""SQLite helpers for bilibili_follow, xhs_screen_log, collector_kv, and email_action."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from inforadar.adapters.sqlite.connection import _conn_lock, transaction
from inforadar.contracts.sources import (
    BilibiliFollowRecord,
    BilibiliTier,
    CollectorKvRecord,
    EmailActionItem,
    EmailActionStatus,
    XhsScreenLogRecord,
)


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _parse_groups(raw: Any) -> tuple[str, ...]:
    try:
        parsed = json.loads(str(raw)) if raw else []
    except (json.JSONDecodeError, TypeError):
        return ()
    return tuple(str(x) for x in parsed) if isinstance(parsed, list) else ()


def _to_bili(r: sqlite3.Row) -> BilibiliFollowRecord:
    t = str(r["tier"])
    tier: BilibiliTier = "core" if t == "core" else "muted" if t == "muted" else "normal"
    return BilibiliFollowRecord(
        mid=int(r["mid"]), uname=str(r["uname"]), sign=str(r["sign"]),
        group_names=_parse_groups(r["group_names"]), special=bool(r["special"]), tier=tier,
        synced_to_alt=bool(r["synced_to_alt"]),
        last_polled_at=str(r["last_polled_at"]) if r["last_polled_at"] is not None else None,
        last_featured_at=str(r["last_featured_at"]) if r["last_featured_at"] is not None else None,
        imported_at=str(r["imported_at"]), updated_at=str(r["updated_at"]),
    )


def _to_xhs(r: sqlite3.Row) -> XhsScreenLogRecord:
    return XhsScreenLogRecord(
        id=int(r["id"]), run_at=str(r["run_at"]), run_kind=str(r["run_kind"]),
        channel_id=str(r["channel_id"]), channel_name=str(r["channel_name"]),
        lane=str(r["lane"]), feed_id=str(r["feed_id"]), title=str(r["title"]),
        author=str(r["author"]), cover_text=str(r["cover_text"]), bucket=str(r["bucket"]),
        quality=float(r["quality"]) if r["quality"] is not None else None,
        relevance=float(r["relevance"]) if r["relevance"] is not None else None,
        score=float(r["score"]) if r["score"] is not None else None,
        content_kind=str(r["content_kind"]), topic=str(r["topic"]),
        reason=str(r["reason"]), clicked=bool(r["clicked"]),
    )


def _to_email(r: sqlite3.Row) -> EmailActionItem:
    s = str(r["status"])
    st: EmailActionStatus = "done" if s == "done" else "ignored" if s == "ignored" else "pending"
    return EmailActionItem(
        action_id=str(r["action_id"]), message_id=str(r["message_id"]),
        account_id=str(r["account_id"]), subject=str(r["subject"]), sender=str(r["sender"]),
        received_at=str(r["received_at"]), kind=str(r["kind"]),
        deadline=str(r["deadline"]) if r["deadline"] is not None else None,
        amount=str(r["amount"]) if r["amount"] is not None else None, status=st,
        source_snippet=str(r["source_snippet"]),
        created_at=str(r["created_at"]), updated_at=str(r["updated_at"]),
    )


class SourceConfigExtraMixin:
    """Mixin supplying bilibili_follow, xhs_screen_log, collector_kv, and email_action."""

    _conn: sqlite3.Connection

    def upsert_bilibili_follow(self, follow: BilibiliFollowRecord) -> BilibiliFollowRecord:
        now = utc_now_iso()
        groups_json = json.dumps(list(follow.group_names), ensure_ascii=False)
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO bilibili_follow(
                    mid, uname, sign, group_names, special, tier, synced_to_alt,
                    last_polled_at, last_featured_at, imported_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(mid) DO UPDATE SET
                    uname = excluded.uname, sign = excluded.sign,
                    group_names = excluded.group_names, special = excluded.special,
                    tier = excluded.tier, synced_to_alt = excluded.synced_to_alt,
                    last_polled_at = COALESCE(excluded.last_polled_at, bilibili_follow.last_polled_at),
                    last_featured_at = COALESCE(excluded.last_featured_at, bilibili_follow.last_featured_at),
                    updated_at = excluded.updated_at;
                """,
                (
                    follow.mid, follow.uname, follow.sign, groups_json,
                    int(follow.special), follow.tier, int(follow.synced_to_alt),
                    follow.last_polled_at, follow.last_featured_at,
                    follow.imported_at or now, follow.updated_at or now,
                ),
            )
            row = self._conn.execute("SELECT * FROM bilibili_follow WHERE mid = ?;", (follow.mid,)).fetchone()
        return _to_bili(row)

    def list_bilibili_follows(
        self, *, tier: BilibiliTier | None = None, query: str | None = None, limit: int = 500,
    ) -> Sequence[BilibiliFollowRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if tier is not None:
            clauses.append("tier = ?")
            params.append(tier)
        if query:
            q = f"%{query.strip().lower()}%"
            clauses.append("(LOWER(uname) LIKE ? OR LOWER(sign) LIKE ? OR LOWER(group_names) LIKE ?)")
            params.extend([q, q, q])
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 5000)))
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM bilibili_follow {where} ORDER BY special DESC, uname ASC, mid ASC LIMIT ?;",
                params,
            ).fetchall()
        return tuple(_to_bili(r) for r in rows)

    def delete_bilibili_follow(self, mid: int) -> bool:
        with transaction(self._conn):
            return self._conn.execute("DELETE FROM bilibili_follow WHERE mid = ?;", (mid,)).rowcount > 0

    def append_xhs_screen_log(self, log: XhsScreenLogRecord) -> int:
        with transaction(self._conn):
            cur = self._conn.execute(
                """
                INSERT INTO xhs_screen_log(
                    run_at, run_kind, channel_id, channel_name, lane, feed_id,
                    title, author, cover_text, bucket, quality, relevance, score,
                    content_kind, topic, reason, clicked
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    log.run_at or utc_now_iso(), log.run_kind, log.channel_id, log.channel_name,
                    log.lane, log.feed_id, log.title, log.author, log.cover_text, log.bucket,
                    log.quality, log.relevance, log.score, log.content_kind, log.topic,
                    log.reason, int(log.clicked),
                ),
            )
            return int(cur.lastrowid or 0)

    def has_xhs_screen_log(self, run_at: str, channel_id: str, feed_id: str) -> bool:
        with _conn_lock(self._conn):
            row = self._conn.execute(
                "SELECT 1 FROM xhs_screen_log WHERE run_at=? AND channel_id=? AND feed_id=? LIMIT 1;",
                (run_at, channel_id, feed_id),
            ).fetchone()
        return row is not None

    def list_xhs_screen_logs(
        self, *, limit: int = 100, channel_id: str | None = None, bucket: str | None = None,
    ) -> Sequence[XhsScreenLogRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if channel_id is not None:
            clauses.append("channel_id = ?")
            params.append(channel_id)
        if bucket is not None:
            clauses.append("bucket = ?")
            params.append(bucket)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 20000)))
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM xhs_screen_log {where} ORDER BY run_at DESC, id DESC LIMIT ?;",
                params,
            ).fetchall()
        return tuple(_to_xhs(r) for r in rows)

    def get_collector_kv(self, key: str) -> str | None:
        with _conn_lock(self._conn):
            row = self._conn.execute("SELECT value FROM collector_kv WHERE key = ?;", (key,)).fetchone()
        return str(row["value"]) if row is not None else None

    def set_collector_kv(self, key: str, value: str, *, updated_at: str | None = None) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO collector_kv(key, value, updated_at) VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value, updated_at = excluded.updated_at;
                """,
                (key, value, updated_at or utc_now_iso()),
            )

    def list_collector_kv(self, *, prefix: str | None = None) -> Sequence[CollectorKvRecord]:
        with _conn_lock(self._conn):
            if prefix:
                rows = self._conn.execute(
                    "SELECT * FROM collector_kv WHERE key LIKE ? ORDER BY key ASC;", (f"{prefix}%",),
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM collector_kv ORDER BY key ASC;").fetchall()
        return tuple(
            CollectorKvRecord(key=str(r["key"]), value=str(r["value"]), updated_at=str(r["updated_at"]))
            for r in rows
        )

    def delete_collector_kv(self, key: str) -> bool:
        with transaction(self._conn):
            return self._conn.execute("DELETE FROM collector_kv WHERE key = ?;", (key,)).rowcount > 0

    def upsert_email_action(self, item: EmailActionItem) -> EmailActionItem:
        now = utc_now_iso()
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO email_action(
                    action_id, message_id, account_id, subject, sender, received_at,
                    kind, deadline, amount, status, source_snippet, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(action_id) DO UPDATE SET
                    message_id = excluded.message_id, account_id = excluded.account_id,
                    subject = excluded.subject, sender = excluded.sender,
                    received_at = excluded.received_at, kind = excluded.kind,
                    deadline = excluded.deadline, amount = excluded.amount,
                    source_snippet = excluded.source_snippet, updated_at = excluded.updated_at;
                """,
                (
                    item.action_id, item.message_id, item.account_id, item.subject,
                    item.sender, item.received_at, item.kind, item.deadline, item.amount,
                    item.status, item.source_snippet, item.created_at or now, item.updated_at or now,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM email_action WHERE action_id = ?;", (item.action_id,),
            ).fetchone()
        return _to_email(row)

    def list_email_actions(
        self, *, status: EmailActionStatus | None = None, limit: int = 200,
    ) -> Sequence[EmailActionItem]:
        lim = max(1, min(int(limit), 2000))
        with _conn_lock(self._conn):
            if status is not None:
                rows = self._conn.execute(
                    "SELECT * FROM email_action WHERE status = ? ORDER BY received_at DESC, action_id ASC LIMIT ?;",
                    (status, lim),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM email_action ORDER BY received_at DESC, action_id ASC LIMIT ?;",
                    (lim,),
                ).fetchall()
        return tuple(_to_email(r) for r in rows)

    def update_email_action_status(
        self, action_id: str, status: EmailActionStatus, *, updated_at: str | None = None,
    ) -> EmailActionItem | None:
        with transaction(self._conn):
            cur = self._conn.execute(
                "UPDATE email_action SET status = ?, updated_at = ? WHERE action_id = ?;",
                (status, updated_at or utc_now_iso(), action_id),
            )
            if cur.rowcount == 0:
                return None
            row = self._conn.execute(
                "SELECT * FROM email_action WHERE action_id = ?;", (action_id,),
            ).fetchone()
        return _to_email(row)
