-- InfoRadar2 V2 Native Source Configuration, Platform Auth & Email Actions (ops.sqlite)
-- Append-only migration: never modify 0001_initial.sql; use ON CONFLICT DO UPDATE for upserts.

CREATE TABLE IF NOT EXISTS source_feed (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    feed_key TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    tier TEXT NOT NULL DEFAULT 'normal' CHECK(tier IN ('high', 'normal', 'muted')),
    config_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(config_json)),
    updated_at TEXT NOT NULL,
    UNIQUE(source, feed_key)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_source_feed_source ON source_feed(source, enabled);


CREATE TABLE IF NOT EXISTS channel_rule (
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    rule_kind TEXT NOT NULL CHECK(rule_kind IN ('tier', 'blacklist')),
    tier TEXT NOT NULL DEFAULT 'normal' CHECK(tier IN ('high', 'normal', 'muted')),
    reason TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source, channel_id, rule_kind)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_channel_rule_lookup ON channel_rule(rule_kind, source);


CREATE TABLE IF NOT EXISTS platform_account (
    account_id TEXT PRIMARY KEY,
    platform TEXT NOT NULL CHECK(platform IN ('telegram', 'bilibili', 'xiaohongshu')),
    label TEXT NOT NULL DEFAULT '',
    session_name TEXT NOT NULL DEFAULT '',
    external_user_id TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    meta_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(meta_json)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_platform_account_platform ON platform_account(platform, enabled);


CREATE TABLE IF NOT EXISTS telegram_channel (
    account_id TEXT NOT NULL REFERENCES platform_account(account_id) ON DELETE CASCADE,
    channel_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'channel',
    enabled INTEGER NOT NULL DEFAULT 0 CHECK(enabled IN (0, 1)),
    expected_interval_hours REAL DEFAULT 12.0 CHECK(expected_interval_hours IS NULL OR expected_interval_hours >= 0.0),
    sync_media INTEGER NOT NULL DEFAULT 1 CHECK(sync_media IN (0, 1)),
    media_mode TEXT NOT NULL DEFAULT 'on_demand' CHECK(media_mode IN ('off', 'on_demand', 'always')),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (account_id, channel_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_telegram_channel_enabled ON telegram_channel(enabled, account_id);


CREATE TABLE IF NOT EXISTS bilibili_follow (
    mid INTEGER PRIMARY KEY CHECK(mid > 0),
    uname TEXT NOT NULL,
    sign TEXT NOT NULL DEFAULT '',
    group_names TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(group_names)),
    special INTEGER NOT NULL DEFAULT 0 CHECK(special IN (0, 1)),
    tier TEXT NOT NULL DEFAULT 'normal' CHECK(tier IN ('core', 'normal', 'muted')),
    synced_to_alt INTEGER NOT NULL DEFAULT 0 CHECK(synced_to_alt IN (0, 1)),
    last_polled_at TEXT,
    last_featured_at TEXT,
    imported_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_bilibili_follow_tier ON bilibili_follow(tier, special DESC);


CREATE TABLE IF NOT EXISTS xhs_screen_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_at TEXT NOT NULL,
    run_kind TEXT NOT NULL DEFAULT 'scheduled',
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    lane TEXT NOT NULL DEFAULT 'regular',
    feed_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL DEFAULT '',
    cover_text TEXT NOT NULL DEFAULT '',
    bucket TEXT NOT NULL,
    quality REAL,
    relevance REAL,
    score REAL,
    content_kind TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    clicked INTEGER NOT NULL DEFAULT 0 CHECK(clicked IN (0, 1))
) STRICT;

CREATE INDEX IF NOT EXISTS idx_xhs_screen_log_time ON xhs_screen_log(run_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_xhs_screen_log_channel ON xhs_screen_log(channel_id, bucket);
CREATE INDEX IF NOT EXISTS idx_xhs_screen_log_dedup ON xhs_screen_log(run_at, channel_id, feed_id);


CREATE TABLE IF NOT EXISTS collector_kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;


CREATE TABLE IF NOT EXISTS email_action (
    action_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL DEFAULT '',
    account_id TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'notice',
    deadline TEXT,
    amount TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'done', 'ignored')),
    source_snippet TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_email_action_status ON email_action(status, received_at DESC);
