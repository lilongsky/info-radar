"""Unit tests for ops migration 0002, SqliteSourceConfigStore, and read-only V1 config import."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from inforadar.adapters.sqlite import (
    SqliteSourceConfigStore,
    apply_migrations,
    apply_ops_migrations,
    init_databases,
    open_sqlite,
)
from inforadar.adapters.v1_bridge.config_import import import_v1_source_config
from inforadar.contracts.sources import (
    BilibiliFollowRecord,
    ChannelRuleRecord,
    EmailActionItem,
    PlatformAccountRecord,
    SourceFeedRecord,
    TelegramChannelRecord,
    XhsScreenLogRecord,
)
from inforadar.ports.source_config import SourceConfigStorePort


def _make_store(tmp_path: Path) -> tuple[SqliteSourceConfigStore, sqlite3.Connection]:
    init_databases(tmp_path)
    conn = open_sqlite(tmp_path / "ops.sqlite")
    return SqliteSourceConfigStore(conn), conn


def _create_synthetic_v1(root: Path) -> tuple[Path, Path, Path]:
    data_dir = root / "v1_data"
    cfg_dir = root / "v1_config"
    data_dir.mkdir(parents=True)
    cfg_dir.mkdir(parents=True)
    db_path = data_dir / "radar.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE telegram_accounts (
            account_id TEXT PRIMARY KEY, label TEXT, session_name TEXT,
            telegram_user_id TEXT, display_name TEXT, username TEXT,
            enabled INTEGER, created_at TEXT, updated_at TEXT
        );
        CREATE TABLE telegram_channels (
            account_id TEXT, channel_id TEXT, title TEXT, username TEXT,
            kind TEXT, enabled INTEGER, expected_interval_hours REAL,
            sync_media INTEGER, updated_at TEXT, media_mode TEXT,
            PRIMARY KEY (account_id, channel_id)
        );
        CREATE TABLE bilibili_follows (
            mid INTEGER PRIMARY KEY, uname TEXT, sign TEXT, group_names TEXT,
            special INTEGER, tier TEXT, synced_to_alt INTEGER,
            last_polled_at TEXT, last_featured_at TEXT, imported_at TEXT, updated_at TEXT
        );
        CREATE TABLE channel_tiers (
            source TEXT, channel_id TEXT, channel_name TEXT, tier TEXT, updated_at TEXT,
            PRIMARY KEY (source, channel_id)
        );
        CREATE TABLE channel_blacklist (
            source TEXT, channel_id TEXT, channel_name TEXT, reason TEXT, created_at TEXT,
            PRIMARY KEY (source, channel_id)
        );
        CREATE TABLE xhs_screen_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, run_at TEXT, run_kind TEXT,
            channel_id TEXT, channel_name TEXT, lane TEXT, feed_id TEXT,
            title TEXT, author TEXT, cover_text TEXT, bucket TEXT,
            quality REAL, relevance REAL, score REAL, content_kind TEXT,
            topic TEXT, reason TEXT, clicked INTEGER
        );
        CREATE TABLE job_state (name TEXT PRIMARY KEY, value TEXT);

        INSERT INTO telegram_accounts VALUES (
            'acct_main', 'Main', 'tg_main', '10001', 'Demo User', 'demo_user',
            1, '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z'
        );
        INSERT INTO telegram_channels VALUES (
            'acct_main', '-1009990001', 'Tech News Demo', 'tech_demo',
            'channel', 1, 6.0, 1, '2026-01-02T00:00:00Z', 'on_demand'
        );
        INSERT INTO telegram_channels VALUES (
            'missing_acct', '-1009990002', 'Orphan Channel', '',
            'channel', 0, 12.0, 0, '2026-01-02T00:00:00Z', 'off'
        );
        INSERT INTO bilibili_follows VALUES (
            42001, 'DemoUploader', 'Hardware reviews', '["Tech","Lab"]',
            1, 'core', 0, '2026-01-02T01:00:00Z', NULL,
            '2026-01-01T00:00:00Z', '2026-01-02T01:00:00Z'
        );
        INSERT INTO channel_tiers VALUES (
            'telegram', '-1009990001', 'Tech News Demo', 'high', '2026-01-02T00:00:00Z'
        );
        INSERT INTO channel_blacklist VALUES (
            'rss', 'spam_feed', 'Spam Feed', 'low signal', '2026-01-02T00:00:00Z'
        );
        INSERT INTO xhs_screen_logs(
            run_at, run_kind, channel_id, channel_name, lane, feed_id,
            title, author, cover_text, bucket, quality, relevance, score,
            content_kind, topic, reason, clicked
        ) VALUES (
            '2026-01-02T02:00:00Z', 'scheduled', 'ch_demo', 'Demo', 'regular', 'note_123',
            'Sample Review', 'AuthorA', 'Cover', 'keep', 0.9, 0.8, 0.85,
            'review', 'audio', 'detailed test', 1
        );
        INSERT INTO job_state VALUES ('rss:cursor', '2026-01-02T00:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    (cfg_dir / "channels.yaml").write_text(
        "\n".join(
            [
                "rss_sources:",
                "  - id: demo_blog",
                "    name: Demo Blog",
                "    source: rss",
                "    url: https://example.com/feed.xml",
                "    expected_interval_hours: 12",
                "bilibili_popular: true",
                "xiaoheihe_news: false",
            ]
        ),
        encoding="utf-8",
    )
    (cfg_dir / "email_accounts.yaml").write_text(
        "\n".join(
            [
                "accounts:",
                "  - id: inbox_demo",
                "    host: imap.example.com",
                "    port: 993",
                "    username: demo@example.com",
                "    password_env: DEMO_IMAP_PASSWORD",
                "    folders: [INBOX]",
                "    readonly: true",
                "    expected_interval_hours: 6",
                "apple_mail:",
                "  enabled: true",
                "  include_junk: false",
                "  initial_lookback_hours: 24",
                "  expected_interval_hours: 6",
                "filters:",
                "  skip_subject_keywords: [newsletter]",
            ]
        ),
        encoding="utf-8",
    )
    constitution = data_dir / "constitution.md"
    constitution.write_text("# Demo Constitution\n- Keep signal high.\n", encoding="utf-8")
    return db_path, cfg_dir, constitution


def test_migrations_idempotent_and_protocol_satisfied(tmp_path: Path) -> None:
    store, conn = _make_store(tmp_path)
    try:
        assert isinstance(store, SourceConfigStorePort)
        assert apply_ops_migrations(conn) == []
        tables = {
            str(r["name"])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()
        }
        expected = {
            "source_feed",
            "channel_rule",
            "platform_account",
            "telegram_channel",
            "bilibili_follow",
            "xhs_screen_log",
            "collector_kv",
            "email_action",
        }
        assert expected.issubset(tables)

        # #18: failed migration rolls back atomically (no partial table, no marker row)
        bad_dir = tmp_path / "bad_mig"
        bad_dir.mkdir()
        (bad_dir / "9999_bad.sql").write_text(
            "CREATE TABLE IF NOT EXISTS should_rollback (id INTEGER PRIMARY KEY) STRICT;\n"
            "INVALID SQL SYNTAX HERE;\n",
            encoding="utf-8",
        )
        with pytest.raises(sqlite3.OperationalError):
            apply_migrations(conn, bad_dir)
        after_tables = {
            str(r["name"])
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()
        }
        assert "should_rollback" not in after_tables
        assert conn.execute(
            "SELECT 1 FROM schema_migrations WHERE version='9999_bad.sql';"
        ).fetchone() is None
    finally:
        conn.close()


def test_all_eight_tables_crud_and_constraints(tmp_path: Path) -> None:
    store, conn = _make_store(tmp_path)
    try:
        # 1. source_feed (upsert by source+feed_key conflict & update by id)
        f1 = store.upsert_source_feed(
            SourceFeedRecord(
                id="rss:a", source="rss", feed_key="a", name="A1",
                url="https://example.com/a1.xml", config_json={"interval": 6},
            )
        )
        assert f1.id == "rss:a"
        f2 = store.upsert_source_feed(
            SourceFeedRecord(
                id="rss:a_alt", source="rss", feed_key="a", name="A2",
                url="https://example.com/a2.xml", tier="high",
            )
        )
        assert f2.id == "rss:a"
        assert f2.name == "A2"
        assert store.get_source_feed("rss:a") is not None
        assert len(store.list_source_feeds(source="rss", enabled_only=True)) == 1
        assert store.delete_source_feed("rss:a") is True

        # 2. channel_rule
        store.upsert_channel_rule(
            ChannelRuleRecord(source="rss", channel_id="c1", channel_name="C1", rule_kind="tier", tier="high")
        )
        store.upsert_channel_rule(
            ChannelRuleRecord(source="rss", channel_id="c2", channel_name="Spam", rule_kind="blacklist", tier="muted", reason="ads")
        )
        assert store.is_channel_blacklisted("rss", "c2") is True
        assert store.is_channel_blacklisted("rss", "c1") is False
        assert len(store.list_channel_rules(query="spam")) == 1
        assert store.delete_channel_rule("rss", "c2", "blacklist") is True

        # 3 & 4. platform_account + telegram_channel FK cascade
        store.upsert_platform_account(
            PlatformAccountRecord(account_id="tg1", platform="telegram", label="Main", session_name="tg_1")
        )
        store.upsert_telegram_channel(
            TelegramChannelRecord(account_id="tg1", channel_id="-1001", title="Demo", enabled=True, media_mode="off")
        )
        assert len(store.list_telegram_channels(account_id="tg1", enabled_only=True)) == 1
        assert store.delete_platform_account("tg1") is True
        assert store.list_telegram_channels(account_id="tg1") == ()

        # 5. bilibili_follow (COALESCE preserves last_polled_at)
        store.upsert_bilibili_follow(
            BilibiliFollowRecord(mid=123, uname="UpA", group_names=("Tech",), special=True, tier="core", last_polled_at="2026-01-01T00:00:00Z")
        )
        bf = store.upsert_bilibili_follow(
            BilibiliFollowRecord(mid=123, uname="UpA2", group_names=("Tech", "News"), tier="core", last_polled_at=None)
        )
        assert bf.last_polled_at == "2026-01-01T00:00:00Z"
        assert len(store.list_bilibili_follows(tier="core", query="news")) == 1
        assert store.delete_bilibili_follow(123) is True

        # 6. xhs_screen_log
        log_id = store.append_xhs_screen_log(
            XhsScreenLogRecord(channel_id="ch1", feed_id="fd1", title="T", bucket="keep", score=0.7)
        )
        assert log_id > 0
        assert len(store.list_xhs_screen_logs(channel_id="ch1", bucket="keep")) == 1

        # 7. collector_kv
        store.set_collector_kv("tg:ch1", "100")
        store.set_collector_kv("rss:f1", "abc")
        assert store.get_collector_kv("tg:ch1") == "100"
        assert [x.key for x in store.list_collector_kv(prefix="tg:")] == ["tg:ch1"]
        assert store.delete_collector_kv("tg:ch1") is True

        # 8. email_action (upsert preserves status, explicit status update changes it)
        store.upsert_email_action(
            EmailActionItem(action_id="ea1", message_id="m1", subject="Bill due", kind="bill", amount="$12", status="done")
        )
        updated = store.upsert_email_action(
            EmailActionItem(action_id="ea1", message_id="m1", subject="Bill due v2", kind="bill", amount="$12", status="pending")
        )
        assert updated.status == "done"
        assert updated.subject == "Bill due v2"
        st_res = store.update_email_action_status("ea1", "ignored")
        assert st_res is not None and st_res.status == "ignored"
        assert len(store.list_email_actions(status="ignored")) == 1
    finally:
        conn.close()


def test_import_v1_config_readonly_and_idempotent(tmp_path: Path) -> None:
    store, conn = _make_store(tmp_path / "v2")
    v1_db, v1_cfg, v1_const = _create_synthetic_v1(tmp_path / "v1")
    const_dst = tmp_path / "v2" / "constitution.md"
    orig_hash = hashlib.sha256(v1_db.read_bytes()).hexdigest()
    os.chmod(v1_db, 0o444)
    try:
        dry = import_v1_source_config(
            store, v1_db, v1_config_dir=v1_cfg, constitution_src=v1_const, constitution_dst=const_dst, dry_run=True,
        )
        assert dry.dry_run is True
        assert dry.counts["telegram_accounts"] == 1
        assert dry.counts["telegram_channels"] == 1
        assert dry.skipped["telegram_channels"] == 1
        assert dry.counts["bilibili_follows"] == 1
        assert dry.counts["channel_rules"] == 2
        assert dry.counts["xhs_screen_logs"] == 1
        assert dry.counts["source_feeds"] == 5
        assert dry.constitution_copied is False
        assert not const_dst.exists()
        assert store.list_source_feeds() == ()
        assert store.list_platform_accounts() == ()

        applied = import_v1_source_config(
            store, v1_db, v1_config_dir=v1_cfg, constitution_src=v1_const, constitution_dst=const_dst, dry_run=False,
        )
        assert applied.constitution_copied is True
        assert const_dst.is_file()
        assert stat.S_IMODE(const_dst.stat().st_mode) == 0o600
        assert len(store.list_platform_accounts(platform="telegram")) == 1
        assert len(store.list_telegram_channels()) == 1
        assert len(store.list_bilibili_follows()) == 1
        assert store.is_channel_blacklisted("rss", "spam_feed") is True
        imap_feed = store.get_source_feed("email:inbox_demo")
        assert imap_feed is not None and imap_feed.config_json["kind"] == "imap"
        assert imap_feed.config_json["mailbox"] == "INBOX"
        assert imap_feed.config_json["readonly"] is True
        assert "password" not in imap_feed.config_json
        apple_feed = store.get_source_feed("email:apple_mail")
        assert apple_feed is not None and apple_feed.config_json["kind"] == "apple_mail"
        assert store.has_xhs_screen_log("2026-01-02T02:00:00Z", "ch_demo", "note_123") is True
        assert store.has_xhs_screen_log("2026-01-02T02:00:00Z", "ch_demo", "missing") is False
        assert json.loads(store.get_collector_kv("email_filters") or "{}") == {"skip_subject_keywords": ["newsletter"]}
        assert any("orphan" in w for w in applied.warnings)

        # Idempotent second run (no duplicate xhs_screen_log, no spurious constitution backup)
        second = import_v1_source_config(
            store, v1_db, v1_config_dir=v1_cfg, constitution_src=v1_const, constitution_dst=const_dst, dry_run=False,
        )
        assert second.counts.get("xhs_screen_logs", 0) == 0
        assert second.skipped["xhs_screen_logs"] == 1
        assert len(store.list_xhs_screen_logs()) == 1
        assert len(store.list_source_feeds()) == 5
        assert not (const_dst.parent / "constitution_backups").exists()

        # #27: differing constitution creates 0600 backup before atomic replacement
        v1_const.write_text("# Updated Constitution\n- Keep signal ultra-high.\n", encoding="utf-8")
        third = import_v1_source_config(
            store, v1_db, v1_config_dir=v1_cfg, constitution_src=v1_const, constitution_dst=const_dst, dry_run=False,
        )
        assert third.constitution_copied is True
        bdir = const_dst.parent / "constitution_backups"
        backups = list(bdir.glob("constitution-*.md"))
        assert len(backups) == 1
        assert stat.S_IMODE(backups[0].stat().st_mode) == 0o600
        assert "Keep signal high." in backups[0].read_text(encoding="utf-8")
        assert "ultra-high" in const_dst.read_text(encoding="utf-8")
        assert hashlib.sha256(v1_db.read_bytes()).hexdigest() == orig_hash

        with pytest.raises(FileNotFoundError):
            import_v1_source_config(store, tmp_path / "does_not_exist.db")
    finally:
        os.chmod(v1_db, 0o644)
        conn.close()
