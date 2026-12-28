-- InfoRadar2 V2 High-Frequency Operational & Budget Database (ops.sqlite)
-- Isolated from radar.sqlite WAL so spend holds & health heartbeats never thrash the main ledger.

CREATE TABLE spend (
    id TEXT PRIMARY KEY,
    day TEXT NOT NULL,
    env TEXT NOT NULL,
    model TEXT NOT NULL,
    held_usd_micro INTEGER NOT NULL CHECK(held_usd_micro >= 0),
    paid_usd_micro INTEGER CHECK(paid_usd_micro IS NULL OR paid_usd_micro >= 0),
    status TEXT NOT NULL CHECK(status IN ('held', 'settled', 'failed', 'released', 'uncertain')),
    created_ms INTEGER NOT NULL,
    settled_ms INTEGER
) STRICT;

CREATE INDEX idx_spend_day_env ON spend(day, env, status);


CREATE TABLE source_health (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT '*',
    status TEXT NOT NULL CHECK(status IN ('complete', 'partial', 'degraded', 'unavailable')),
    collected_count INTEGER NOT NULL CHECK(collected_count >= 0),
    expected_median REAL NOT NULL DEFAULT 0.0,
    comment_nonempty_rate REAL,
    subtitle_rate REAL,
    ocr_nonempty_rate REAL,
    note TEXT NOT NULL DEFAULT '',
    recorded_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_source_health_lookup ON source_health(source, recorded_ms DESC);


CREATE TABLE sentinel_metrics (
    id INTEGER PRIMARY KEY,
    window_day TEXT NOT NULL,
    source_type TEXT NOT NULL,
    voices_per_1k_segments REAL NOT NULL,
    rebuttal_ratio REAL NOT NULL,
    multi_speaker_retention REAL NOT NULL,
    unknown_ratio REAL NOT NULL,
    drift_detected INTEGER NOT NULL DEFAULT 0 CHECK(drift_detected IN (0, 1)),
    reason TEXT NOT NULL DEFAULT ''
) STRICT;

CREATE INDEX idx_sentinel_lookup ON sentinel_metrics(source_type, window_day DESC);


CREATE TABLE quarantine (
    key TEXT PRIMARY KEY,
    strikes INTEGER NOT NULL DEFAULT 0 CHECK(strikes >= 0),
    last_error TEXT,
    quarantined_ms INTEGER
) STRICT;


CREATE TABLE alert_state (
    alert_key TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
) STRICT;


CREATE TABLE erase_audit (
    id INTEGER PRIMARY KEY,
    artifact_a INTEGER NOT NULL,
    artifact_uid TEXT NOT NULL,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    confirmation_token TEXT NOT NULL,
    media_scrubbed_json TEXT NOT NULL CHECK(json_valid(media_scrubbed_json)),
    erased_ms INTEGER NOT NULL
) STRICT;
