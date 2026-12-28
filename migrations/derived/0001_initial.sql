-- InfoRadar2 V2 Rebuildable Derived Cache & FTS5 Index (derived.sqlite)
-- Safe to delete and rebuild deterministically from radar.sqlite + media/vectors.

CREATE TABLE segment (
    segment_id TEXT PRIMARY KEY,
    artifact_a INTEGER NOT NULL,
    artifact_uid TEXT NOT NULL,
    source TEXT NOT NULL,
    channel TEXT NOT NULL,
    scope TEXT NOT NULL CHECK(scope IN ('public', 'private', 'local')),
    posted_ms INTEGER,
    text TEXT NOT NULL,
    speaker_roles TEXT NOT NULL CHECK(json_valid(speaker_roles)),
    span_start INTEGER NOT NULL CHECK(span_start >= 0),
    span_end INTEGER NOT NULL CHECK(span_end >= span_start),
    digest TEXT NOT NULL
) STRICT;

CREATE INDEX idx_segment_artifact ON segment(artifact_a);
CREATE INDEX idx_segment_digest ON segment(digest);
CREATE INDEX idx_segment_posted ON segment(posted_ms DESC);


CREATE TABLE observation (
    obs_id TEXT PRIMARY KEY,
    segment_id TEXT NOT NULL REFERENCES segment(segment_id) ON DELETE CASCADE,
    segment_digest TEXT NOT NULL,
    cache_key TEXT NOT NULL,
    reader_model TEXT NOT NULL,
    prompt_ver TEXT NOT NULL,
    glossary_ver TEXT NOT NULL,
    payload TEXT NOT NULL CHECK(json_valid(payload)),
    has_alert INTEGER NOT NULL DEFAULT 0 CHECK(has_alert IN (0, 1)),
    has_rumor INTEGER NOT NULL DEFAULT 0 CHECK(has_rumor IN (0, 1)),
    created_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_observation_segment ON observation(segment_id);
CREATE INDEX idx_observation_cache_key ON observation(cache_key);
CREATE INDEX idx_observation_created ON observation(created_ms DESC);


CREATE TABLE observation_match (
    match_id TEXT PRIMARY KEY,
    segment_id TEXT NOT NULL REFERENCES segment(segment_id) ON DELETE CASCADE,
    obs_id TEXT NOT NULL REFERENCES observation(obs_id) ON DELETE CASCADE,
    intent_i INTEGER,
    target TEXT NOT NULL,
    kind TEXT NOT NULL,
    matched INTEGER NOT NULL CHECK(matched IN (0, 1)),
    score REAL NOT NULL,
    payload TEXT NOT NULL CHECK(json_valid(payload)),
    created_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_obs_match_target ON observation_match(target, created_ms DESC);
CREATE INDEX idx_obs_match_obs ON observation_match(obs_id);


CREATE TABLE topic_member (
    tid TEXT NOT NULL,
    segment_id TEXT NOT NULL REFERENCES segment(segment_id) ON DELETE CASCADE,
    obs_id TEXT NOT NULL REFERENCES observation(obs_id) ON DELETE CASCADE,
    assigned_ms INTEGER NOT NULL,
    PRIMARY KEY(tid, segment_id)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_topic_member_assigned ON topic_member(tid, assigned_ms DESC);


CREATE VIRTUAL TABLE fts_doc USING fts5(
    doc_id UNINDEXED,
    artifact_a UNINDEXED,
    created_ms UNINDEXED,
    tokens,
    tokenize='unicode61'
);


CREATE TABLE reply_edge (
    src_native_id TEXT NOT NULL,
    dst_native_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    PRIMARY KEY(src_native_id, dst_native_id, kind)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_reply_edge_dst ON reply_edge(dst_native_id);


CREATE TABLE media_index (
    sha256 TEXT NOT NULL,
    artifact_a INTEGER NOT NULL,
    phash TEXT,
    PRIMARY KEY(sha256, artifact_a)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_media_artifact ON media_index(artifact_a);
CREATE INDEX idx_media_phash ON media_index(phash);


CREATE TABLE vector_manifest (
    shard_id TEXT PRIMARY KEY,
    embed_model_ver TEXT NOT NULL,
    day TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    dtype TEXT NOT NULL CHECK(dtype IN ('float32', 'float16')),
    dims INTEGER NOT NULL CHECK(dims > 0),
    row_count INTEGER NOT NULL CHECK(row_count >= 0),
    is_compacted INTEGER NOT NULL DEFAULT 0 CHECK(is_compacted IN (0, 1)),
    row_ids_json TEXT NOT NULL CHECK(json_valid(row_ids_json) AND json_type(row_ids_json) = 'array'),
    updated_ms INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_vector_manifest_model_day ON vector_manifest(embed_model_ver, day);
