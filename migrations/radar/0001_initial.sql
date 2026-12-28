-- InfoRadar2 V2 Ledger Schema (radar.sqlite)
-- Requires SQLite >= 3.37 (STRICT, WITHOUT ROWID) and connection PRAGMAs:
--   journal_mode=WAL; synchronous=FULL; foreign_keys=ON; recursive_triggers=ON;

CREATE TABLE artifact (
    a INTEGER PRIMARY KEY,
    uid TEXT NOT NULL UNIQUE,           -- hash(source, channel, native_id, canonical_digest)
    source TEXT NOT NULL,
    channel TEXT NOT NULL,
    native_id TEXT NOT NULL,
    rev INTEGER NOT NULL CHECK(rev > 0),

    posted_ms INTEGER,                  -- original publication timestamp
    received_ms INTEGER NOT NULL,       -- collector first-seen timestamp
    known_ms INTEGER NOT NULL,          -- V2 ingestion timestamp

    scope TEXT NOT NULL CHECK(scope IN ('public', 'private', 'local')),
    storage TEXT NOT NULL CHECK(storage IN ('hot', 'cold', 'stub')),

    fmt INTEGER NOT NULL,
    body TEXT,                          -- strict structured JSON when storage='hot'
    archive_ref TEXT,                   -- local cold archive locator when storage='cold'

    UNIQUE(source, channel, native_id, rev),
    CHECK(
        (storage = 'hot'  AND body IS NOT NULL AND json_valid(body) AND archive_ref IS NULL) OR
        (storage = 'cold' AND body IS NULL AND archive_ref IS NOT NULL) OR
        (storage = 'stub' AND body IS NULL AND archive_ref IS NULL)
    )
) STRICT;

CREATE INDEX idx_artifact_known ON artifact(known_ms, a);
CREATE INDEX idx_artifact_origin ON artifact(source, channel, posted_ms);
CREATE INDEX idx_artifact_gc ON artifact(storage, known_ms);

CREATE TRIGGER artifact_no_delete
BEFORE DELETE ON artifact
BEGIN
    SELECT RAISE(ABORT, 'artifact rows cannot be deleted; use storage transition or radar erase');
END;


CREATE TABLE intent (
    i INTEGER PRIMARY KEY,
    owner TEXT NOT NULL,
    target TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('rule', 'watch', 'vote', 'note', 'save', 'boundary')),
    at_ms INTEGER NOT NULL,
    expires_ms INTEGER,
    supersedes INTEGER REFERENCES intent(i),
    fmt INTEGER NOT NULL,
    value TEXT CHECK(value IS NULL OR json_valid(value)),

    CHECK(expires_ms IS NULL OR expires_ms > at_ms),
    CHECK(kind <> 'watch' OR value IS NULL OR expires_ms IS NOT NULL)
) STRICT;

CREATE INDEX idx_intent_latest ON intent(owner, kind, target, i DESC);

CREATE TRIGGER intent_no_edit BEFORE UPDATE ON intent BEGIN
    SELECT RAISE(ABORT, 'intent is append-only');
END;
CREATE TRIGGER intent_no_delete BEFORE DELETE ON intent BEGIN
    SELECT RAISE(ABORT, 'intent is append-only');
END;


CREATE TABLE topic (
    tid TEXT PRIMARY KEY,
    subject TEXT NOT NULL,
    episode TEXT NOT NULL,
    opened_ms INTEGER NOT NULL,
    continues TEXT REFERENCES topic(tid),
    supersedes TEXT REFERENCES topic(tid),
    CHECK(continues IS NULL OR continues <> tid),
    CHECK(supersedes IS NULL OR supersedes <> tid)
) STRICT;

CREATE INDEX idx_topic_subject ON topic(subject, opened_ms DESC);


CREATE TABLE issue (
    id TEXT PRIMARY KEY,
    slot TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('digest', 'alert', 'answer', 'proposal')),
    at_ms INTEGER NOT NULL,
    a_max INTEGER NOT NULL,
    i_max INTEGER NOT NULL,
    fmt INTEGER NOT NULL,
    recipe TEXT NOT NULL CHECK(json_valid(recipe)),
    coverage TEXT NOT NULL CHECK(json_valid(coverage)),
    cards TEXT NOT NULL CHECK(json_valid(cards) AND json_type(cards) = 'array'),
    digest TEXT NOT NULL
) STRICT;

CREATE INDEX idx_issue_time ON issue(at_ms DESC);

CREATE TRIGGER issue_no_edit BEFORE UPDATE ON issue BEGIN
    SELECT RAISE(ABORT, 'published issue is immutable; publish a correction card');
END;
CREATE TRIGGER issue_no_delete BEFORE DELETE ON issue BEGIN
    SELECT RAISE(ABORT, 'published issue cannot be deleted');
END;


CREATE TABLE citation (
    issue_id TEXT NOT NULL REFERENCES issue(id),
    card_id TEXT NOT NULL,
    sid TEXT NOT NULL,
    tid TEXT NOT NULL REFERENCES topic(tid),
    a INTEGER NOT NULL REFERENCES artifact(a),
    span TEXT NOT NULL,
    PRIMARY KEY(issue_id, card_id, sid, a, span)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_citation_artifact ON citation(a);
CREATE INDEX idx_citation_topic ON citation(tid, issue_id);

CREATE TRIGGER citation_no_edit BEFORE UPDATE ON citation BEGIN
    SELECT RAISE(ABORT, 'citation is immutable');
END;
CREATE TRIGGER citation_no_delete BEFORE DELETE ON citation BEGIN
    SELECT RAISE(ABORT, 'citation is immutable');
END;

CREATE TRIGGER pin_insert
BEFORE INSERT ON citation
WHEN (SELECT storage FROM artifact WHERE a = NEW.a) = 'stub'
BEGIN
    SELECT RAISE(ABORT, 'cannot cite stubbed artifact');
END;

CREATE TRIGGER pin_keep
BEFORE UPDATE OF storage ON artifact
WHEN NEW.storage = 'stub' AND EXISTS(SELECT 1 FROM citation WHERE a = OLD.a)
BEGIN
    SELECT RAISE(ABORT, 'pinned evidence cannot be pruned to stub');
END;


CREATE TABLE checkpoint (
    stream TEXT PRIMARY KEY,
    cursor TEXT NOT NULL,
    ok_ms INTEGER NOT NULL
) STRICT;


CREATE TABLE outbox (
    issue_id TEXT NOT NULL REFERENCES issue(id),
    dest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'sending', 'sent', 'uncertain')),
    receipt TEXT,
    PRIMARY KEY(issue_id, dest)
) STRICT, WITHOUT ROWID;
