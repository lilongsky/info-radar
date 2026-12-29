"""SQLite implementation of SourceConfigStorePort backed by `ops.sqlite`."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from typing import Any

from inforadar.adapters.sqlite.connection import _conn_lock, transaction
from inforadar.adapters.sqlite.source_config_extra import SourceConfigExtraMixin, utc_now_iso
from inforadar.contracts.sources import (
    ChannelRuleKind,
    ChannelRuleRecord,
    FeedTier,
    PlatformAccountRecord,
    PlatformName,
    SourceFeedRecord,
    TelegramChannelRecord,
    TelegramMediaMode,
)


def _json_dict(raw: Any) -> dict[str, Any]:
    try:
        parsed = json.loads(str(raw)) if raw else {}
    except (json.JSONDecodeError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _tier(raw: Any) -> FeedTier:
    s = str(raw)
    return "high" if s == "high" else "muted" if s == "muted" else "normal"


def _to_feed(r: sqlite3.Row) -> SourceFeedRecord:
    return SourceFeedRecord(
        id=str(r["id"]), source=str(r["source"]), feed_key=str(r["feed_key"]),
        name=str(r["name"]), url=str(r["url"]), enabled=bool(r["enabled"]),
        tier=_tier(r["tier"]), config_json=_json_dict(r["config_json"]),
        updated_at=str(r["updated_at"]),
    )


def _to_rule(r: sqlite3.Row) -> ChannelRuleRecord:
    kind: ChannelRuleKind = "blacklist" if str(r["rule_kind"]) == "blacklist" else "tier"
    return ChannelRuleRecord(
        source=str(r["source"]), channel_id=str(r["channel_id"]),
        channel_name=str(r["channel_name"]), rule_kind=kind, tier=_tier(r["tier"]),
        reason=str(r["reason"]), updated_at=str(r["updated_at"]),
    )


def _to_account(r: sqlite3.Row) -> PlatformAccountRecord:
    p = str(r["platform"])
    plat: PlatformName = "bilibili" if p == "bilibili" else "xiaohongshu" if p == "xiaohongshu" else "telegram"
    return PlatformAccountRecord(
        account_id=str(r["account_id"]), platform=plat, label=str(r["label"]),
        session_name=str(r["session_name"]), external_user_id=str(r["external_user_id"]),
        display_name=str(r["display_name"]), username=str(r["username"]),
        enabled=bool(r["enabled"]), meta_json=_json_dict(r["meta_json"]),
        created_at=str(r["created_at"]), updated_at=str(r["updated_at"]),
    )


def _to_tg_channel(r: sqlite3.Row) -> TelegramChannelRecord:
    m = str(r["media_mode"])
    mode: TelegramMediaMode = "off" if m == "off" else "always" if m == "always" else "on_demand"
    return TelegramChannelRecord(
        account_id=str(r["account_id"]), channel_id=str(r["channel_id"]),
        title=str(r["title"]), username=str(r["username"]), kind=str(r["kind"]),
        enabled=bool(r["enabled"]),
        expected_interval_hours=float(r["expected_interval_hours"])
        if r["expected_interval_hours"] is not None else None,
        sync_media=bool(r["sync_media"]), media_mode=mode, updated_at=str(r["updated_at"]),
    )


class SqliteSourceConfigStore(SourceConfigExtraMixin):
    """SourceConfigStorePort backed by `ops.sqlite` (migration `0002_native_sources.sql`)."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def upsert_source_feed(self, feed: SourceFeedRecord) -> SourceFeedRecord:
        ts = feed.updated_at or utc_now_iso()
        cfg = json.dumps(feed.config_json, ensure_ascii=False, separators=(",", ":"))
        with transaction(self._conn):
            exists = self._conn.execute("SELECT 1 FROM source_feed WHERE id = ?;", (feed.id,)).fetchone()
            if exists is not None:
                self._conn.execute(
                    """
                    UPDATE source_feed SET source=?, feed_key=?, name=?, url=?,
                        enabled=?, tier=?, config_json=?, updated_at=? WHERE id=?;
                    """,
                    (feed.source, feed.feed_key, feed.name, feed.url, int(feed.enabled), feed.tier, cfg, ts, feed.id),
                )
                row = self._conn.execute("SELECT * FROM source_feed WHERE id = ?;", (feed.id,)).fetchone()
            else:
                self._conn.execute(
                    """
                    INSERT INTO source_feed(id, source, feed_key, name, url, enabled, tier, config_json, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(source, feed_key) DO UPDATE SET
                        name=excluded.name, url=excluded.url, enabled=excluded.enabled,
                        tier=excluded.tier, config_json=excluded.config_json, updated_at=excluded.updated_at;
                    """,
                    (feed.id, feed.source, feed.feed_key, feed.name, feed.url, int(feed.enabled), feed.tier, cfg, ts),
                )
                row = self._conn.execute(
                    "SELECT * FROM source_feed WHERE source=? AND feed_key=?;", (feed.source, feed.feed_key),
                ).fetchone()
        return _to_feed(row)

    def list_source_feeds(
        self, *, source: str | None = None, enabled_only: bool = False,
    ) -> Sequence[SourceFeedRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if source is not None:
            clauses.append("source = ?")
            params.append(source)
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM source_feed {where} ORDER BY source ASC, feed_key ASC;", params,
            ).fetchall()
        return tuple(_to_feed(r) for r in rows)

    def get_source_feed(self, feed_id: str) -> SourceFeedRecord | None:
        with _conn_lock(self._conn):
            row = self._conn.execute("SELECT * FROM source_feed WHERE id = ?;", (feed_id,)).fetchone()
        return _to_feed(row) if row is not None else None

    def delete_source_feed(self, feed_id: str) -> bool:
        with transaction(self._conn):
            return self._conn.execute("DELETE FROM source_feed WHERE id = ?;", (feed_id,)).rowcount > 0

    def upsert_channel_rule(self, rule: ChannelRuleRecord) -> ChannelRuleRecord:
        ts = rule.updated_at or utc_now_iso()
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO channel_rule(source, channel_id, channel_name, rule_kind, tier, reason, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source, channel_id, rule_kind) DO UPDATE SET
                    channel_name=excluded.channel_name, tier=excluded.tier,
                    reason=excluded.reason, updated_at=excluded.updated_at;
                """,
                (rule.source, rule.channel_id, rule.channel_name, rule.rule_kind, rule.tier, rule.reason, ts),
            )
            row = self._conn.execute(
                "SELECT * FROM channel_rule WHERE source=? AND channel_id=? AND rule_kind=?;",
                (rule.source, rule.channel_id, rule.rule_kind),
            ).fetchone()
        return _to_rule(row)

    def list_channel_rules(
        self, *, source: str | None = None, rule_kind: ChannelRuleKind | None = None, query: str | None = None,
    ) -> Sequence[ChannelRuleRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if source is not None:
            clauses.append("source = ?")
            params.append(source)
        if rule_kind is not None:
            clauses.append("rule_kind = ?")
            params.append(rule_kind)
        if query:
            q = f"%{query.strip().lower()}%"
            clauses.append("(LOWER(channel_id) LIKE ? OR LOWER(channel_name) LIKE ? OR LOWER(reason) LIKE ?)")
            params.extend([q, q, q])
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM channel_rule {where} ORDER BY rule_kind ASC, source ASC, channel_id ASC;", params,
            ).fetchall()
        return tuple(_to_rule(r) for r in rows)

    def delete_channel_rule(self, source: str, channel_id: str, rule_kind: ChannelRuleKind) -> bool:
        with transaction(self._conn):
            cur = self._conn.execute(
                "DELETE FROM channel_rule WHERE source=? AND channel_id=? AND rule_kind=?;",
                (source, channel_id, rule_kind),
            )
        return cur.rowcount > 0

    def is_channel_blacklisted(self, source: str, channel_id: str) -> bool:
        with _conn_lock(self._conn):
            row = self._conn.execute(
                "SELECT 1 FROM channel_rule WHERE source=? AND channel_id=? AND rule_kind='blacklist' LIMIT 1;",
                (source, channel_id),
            ).fetchone()
        return row is not None

    def upsert_platform_account(self, account: PlatformAccountRecord) -> PlatformAccountRecord:
        now = utc_now_iso()
        meta = json.dumps(account.meta_json, ensure_ascii=False, separators=(",", ":"))
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO platform_account(
                    account_id, platform, label, session_name, external_user_id,
                    display_name, username, enabled, meta_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    platform=excluded.platform, label=excluded.label,
                    session_name=excluded.session_name, external_user_id=excluded.external_user_id,
                    display_name=excluded.display_name, username=excluded.username,
                    enabled=excluded.enabled, meta_json=excluded.meta_json, updated_at=excluded.updated_at;
                """,
                (
                    account.account_id, account.platform, account.label, account.session_name,
                    account.external_user_id, account.display_name, account.username,
                    int(account.enabled), meta, account.created_at or now, account.updated_at or now,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM platform_account WHERE account_id = ?;", (account.account_id,),
            ).fetchone()
        return _to_account(row)

    def list_platform_accounts(
        self, *, platform: PlatformName | None = None, enabled_only: bool = False,
    ) -> Sequence[PlatformAccountRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if platform is not None:
            clauses.append("platform = ?")
            params.append(platform)
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM platform_account {where} ORDER BY platform ASC, account_id ASC;", params,
            ).fetchall()
        return tuple(_to_account(r) for r in rows)

    def get_platform_account(self, account_id: str) -> PlatformAccountRecord | None:
        with _conn_lock(self._conn):
            row = self._conn.execute("SELECT * FROM platform_account WHERE account_id = ?;", (account_id,)).fetchone()
        return _to_account(row) if row is not None else None

    def delete_platform_account(self, account_id: str) -> bool:
        with transaction(self._conn):
            return self._conn.execute(
                "DELETE FROM platform_account WHERE account_id = ?;", (account_id,),
            ).rowcount > 0

    def upsert_telegram_channel(self, channel: TelegramChannelRecord) -> TelegramChannelRecord:
        ts = channel.updated_at or utc_now_iso()
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO telegram_channel(
                    account_id, channel_id, title, username, kind, enabled,
                    expected_interval_hours, sync_media, media_mode, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id, channel_id) DO UPDATE SET
                    title=excluded.title, username=excluded.username, kind=excluded.kind,
                    enabled=excluded.enabled, expected_interval_hours=excluded.expected_interval_hours,
                    sync_media=excluded.sync_media, media_mode=excluded.media_mode,
                    updated_at=excluded.updated_at;
                """,
                (
                    channel.account_id, channel.channel_id, channel.title, channel.username,
                    channel.kind, int(channel.enabled), channel.expected_interval_hours,
                    int(channel.sync_media), channel.media_mode, ts,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM telegram_channel WHERE account_id=? AND channel_id=?;",
                (channel.account_id, channel.channel_id),
            ).fetchone()
        return _to_tg_channel(row)

    def list_telegram_channels(
        self, *, account_id: str | None = None, enabled_only: bool = False,
    ) -> Sequence[TelegramChannelRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("account_id = ?")
            params.append(account_id)
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with _conn_lock(self._conn):
            rows = self._conn.execute(
                f"SELECT * FROM telegram_channel {where} ORDER BY account_id ASC, title ASC, channel_id ASC;",
                params,
            ).fetchall()
        return tuple(_to_tg_channel(r) for r in rows)

    def delete_telegram_channel(self, account_id: str, channel_id: str) -> bool:
        with transaction(self._conn):
            cur = self._conn.execute(
                "DELETE FROM telegram_channel WHERE account_id=? AND channel_id=?;",
                (account_id, channel_id),
            )
        return cur.rowcount > 0
