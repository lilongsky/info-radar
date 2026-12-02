from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
import uuid
from collections.abc import Callable, Iterable, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path

from .pipeline.sanitize import (clean_lines, json_value, merge_image_entries, merge_ocr_text, redact,
                                strip_media_player_noise, strip_source_prefix)
from .schemas import (CHANNEL_TIER_SOURCES, OFFLINE_SYNC_CHANNEL_ID, OFFLINE_SYNC_LABELS, WECHAT_MP_ACTIVE_FEED_ID,
                      CollectedItem, IngestItem, SyncHeartbeat, is_offline_channel_watermark)

_CANONICAL_EVENT_SOURCES = """
    WITH RECURSIVE event_ids(source_id, event_id) AS (
        SELECT value, value FROM json_each(?)
        UNION
        SELECT ids.source_id, e.merged_into
        FROM event_ids ids JOIN events e ON e.memory_id = ids.event_id
        WHERE e.status = 'merged' AND e.merged_into IS NOT NULL
    ), canonical_sources AS (
        SELECT ids.source_id, ids.event_id
        FROM event_ids ids JOIN events e ON e.memory_id = ids.event_id
        WHERE e.status = 'active'
    )
"""

_RAW_FTS = (
    """CREATE VIRTUAL TABLE IF NOT EXISTS raw_items_fts USING fts5(
        content, channel_name, ocr_text, author, content='raw_items', content_rowid='rowid', tokenize='trigram'
    )""",
    """CREATE TRIGGER IF NOT EXISTS raw_items_insert AFTER INSERT ON raw_items BEGIN
        INSERT INTO raw_items_fts(rowid, content, channel_name, ocr_text, author)
        VALUES (new.rowid, new.content, new.channel_name, new.ocr_text, new.author);
    END""",
    """CREATE TRIGGER IF NOT EXISTS raw_items_delete AFTER DELETE ON raw_items BEGIN
        INSERT INTO raw_items_fts(raw_items_fts, rowid, content, channel_name, ocr_text, author)
        VALUES ('delete', old.rowid, old.content, old.channel_name, old.ocr_text, old.author);
    END""",
    """CREATE TRIGGER IF NOT EXISTS raw_items_update AFTER UPDATE OF content, channel_name, ocr_text, author ON raw_items BEGIN
        INSERT INTO raw_items_fts(raw_items_fts, rowid, content, channel_name, ocr_text, author)
        VALUES ('delete', old.rowid, old.content, old.channel_name, old.ocr_text, old.author);
        INSERT INTO raw_items_fts(rowid, content, channel_name, ocr_text, author)
        VALUES (new.rowid, new.content, new.channel_name, new.ocr_text, new.author);
    END""",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_items (
    rowid INTEGER PRIMARY KEY, memory_id TEXT UNIQUE NOT NULL,
    source TEXT NOT NULL, channel_id TEXT NOT NULL, channel_name TEXT NOT NULL,
    message_id TEXT NOT NULL, author TEXT NOT NULL, timestamp TEXT NOT NULL,
    content TEXT NOT NULL, url TEXT, ocr_text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active', received_at TEXT NOT NULL,
    highlighted INTEGER NOT NULL DEFAULT 0,
    media_json TEXT NOT NULL DEFAULT '[]', extra_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE(source, channel_id, message_id)
);
CREATE INDEX IF NOT EXISTS raw_items_timestamp ON raw_items(timestamp);
CREATE TABLE IF NOT EXISTS ocr_cache (
    sha256 TEXT PRIMARY KEY, phash TEXT NOT NULL, ocr_text TEXT NOT NULL,
    avg_confidence REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    memory_id TEXT PRIMARY KEY, title TEXT NOT NULL, summary TEXT NOT NULL,
    score REAL NOT NULL, sources TEXT NOT NULL, created_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active', key_points TEXT NOT NULL DEFAULT '[]',
    merged_into TEXT REFERENCES events(memory_id) ON DELETE SET NULL,
    meta_json TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS event_items (
    event_id TEXT REFERENCES events(memory_id) ON DELETE CASCADE,
    item_id TEXT REFERENCES raw_items(memory_id) ON DELETE CASCADE,
    PRIMARY KEY (event_id, item_id)
);
CREATE INDEX IF NOT EXISTS event_items_by_item ON event_items(item_id);
CREATE TABLE IF NOT EXISTS reviewed_items (
    item_id TEXT PRIMARY KEY REFERENCES raw_items(memory_id) ON DELETE CASCADE,
    reviewed_at TEXT NOT NULL,
    disposition TEXT NOT NULL DEFAULT 'reviewed'
);
CREATE INDEX IF NOT EXISTS reviewed_items_reviewed_at ON reviewed_items(reviewed_at);
CREATE TABLE IF NOT EXISTS media_assets (
    media_id TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    source TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'inline',
    caption TEXT NOT NULL DEFAULT '',
    local_path TEXT,
    mime_type TEXT,
    width INTEGER,
    height INTEGER,
    ocr_text TEXT NOT NULL DEFAULT '',
    vision_text TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS feedbacks (
    memory_id TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES events(memory_id),
    actor TEXT NOT NULL, vote INTEGER NOT NULL CHECK(vote IN (-1,1)),
    note TEXT NOT NULL, created_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
    UNIQUE(event_id, actor)
);
CREATE TABLE IF NOT EXISTS entities (
    memory_id TEXT PRIMARY KEY, name TEXT NOT NULL, summary TEXT NOT NULL,
    updated_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active'
);
CREATE TABLE IF NOT EXISTS event_entities (
    event_id TEXT NOT NULL REFERENCES events(memory_id) ON DELETE CASCADE,
    entity_id TEXT NOT NULL REFERENCES entities(memory_id) ON DELETE CASCADE,
    created_at TEXT NOT NULL,
    PRIMARY KEY (event_id, entity_id)
);
CREATE INDEX IF NOT EXISTS event_entities_by_entity ON event_entities(entity_id, created_at DESC);
CREATE TABLE IF NOT EXISTS channel_watermarks (
    source TEXT NOT NULL, channel_id TEXT NOT NULL, channel_name TEXT NOT NULL,
    last_success TEXT, expected_interval_hours REAL, cursor TEXT, error TEXT,
    alert_at TEXT, PRIMARY KEY (source, channel_id)
);
CREATE TABLE IF NOT EXISTS push_subscriptions (
    endpoint TEXT PRIMARY KEY, subscription TEXT NOT NULL, created_at TEXT NOT NULL,
    actor TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reports (
    memory_id TEXT PRIMARY KEY, day TEXT NOT NULL, edition TEXT NOT NULL,
    created_at TEXT NOT NULL, content TEXT NOT NULL, UNIQUE(day, edition)
);
CREATE TABLE IF NOT EXISTS report_events (
    report_id TEXT NOT NULL, event_id TEXT NOT NULL, delivered_at TEXT NOT NULL,
    PRIMARY KEY (report_id, event_id)
);
CREATE INDEX IF NOT EXISTS report_events_by_event ON report_events(event_id);
CREATE TABLE IF NOT EXISTS memory_notes (
    memory_id TEXT PRIMARY KEY, type TEXT NOT NULL, title TEXT NOT NULL,
    description TEXT NOT NULL, relative_path TEXT NOT NULL, updated_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
);
CREATE TABLE IF NOT EXISTS job_state (
    name TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS vector_updates (
    kind TEXT NOT NULL, memory_id TEXT NOT NULL, revision INTEGER NOT NULL,
    PRIMARY KEY (kind, memory_id)
);
CREATE TABLE IF NOT EXISTS channel_blacklist (
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (source, channel_id)
);
CREATE TABLE IF NOT EXISTS channel_tiers (
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    tier TEXT NOT NULL DEFAULT 'normal' CHECK(tier IN ('high', 'normal')),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source, channel_id)
);
CREATE TABLE IF NOT EXISTS source_profiles (
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    tags_json TEXT NOT NULL DEFAULT '[]',
    spectrum_json TEXT NOT NULL DEFAULT '{}',
    confidence REAL NOT NULL DEFAULT 0.0,
    source_kind TEXT NOT NULL DEFAULT 'auto',
    notes TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source, channel_id)
);
"""

_VECTOR_TRIGGERS = (
    """CREATE TRIGGER IF NOT EXISTS raw_items_vector_update
    AFTER UPDATE OF content, channel_name, ocr_text, extra_json ON raw_items
    WHEN old.content IS NOT new.content OR old.ocr_text IS NOT new.ocr_text OR old.channel_name IS NOT new.channel_name
        OR (new.source='manual' AND
            json_extract(CASE WHEN json_valid(old.extra_json) THEN old.extra_json END,'$.url_parse.status') IS NOT
            json_extract(CASE WHEN json_valid(new.extra_json) THEN new.extra_json END,'$.url_parse.status'))
    BEGIN
        INSERT INTO vector_updates VALUES ('items',new.memory_id,1)
        ON CONFLICT(kind,memory_id) DO UPDATE SET revision=revision+1;
    END""",
    """CREATE TRIGGER IF NOT EXISTS events_vector_update AFTER UPDATE OF title, summary ON events
    WHEN old.title IS NOT new.title OR old.summary IS NOT new.summary BEGIN
        INSERT INTO vector_updates VALUES ('events',new.memory_id,1)
        ON CONFLICT(kind,memory_id) DO UPDATE SET revision=revision+1;
    END""",
)


_CJK_RUN = re.compile(r"([\u4e00-\u9fff]+)")
_SEARCH_TOKEN = re.compile(r"[\w+-]{3,}")


def _fts_terms(cleaned: str) -> list[str]:
    terms: list[str] = []
    seen: set[str] = set()
    for token in _SEARCH_TOKEN.findall(_CJK_RUN.sub(r" \1 ", cleaned)):
        pieces = [token]
        if len(token) > 4 and "\u4e00" <= token[0] <= "\u9fff":
            pieces = [token[idx : idx + 3] for idx in range(0, len(token) - 2, 2)]
            if token[-3:] not in pieces:
                pieces.append(token[-3:])
        for piece in pieces:
            key = piece.casefold()
            if key not in seen:
                seen.add(key)
                terms.append(piece)
                if len(terms) >= 12:
                    return terms
    return terms


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_utc(stamp: str | None) -> datetime | None:
    if not stamp:
        return None
    try:
        parsed = datetime.fromisoformat(stamp)
        if parsed.utcoffset() is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return None


def stable_id(*fields: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "info-radar:" + json.dumps(fields, ensure_ascii=False)))


def _blacklist_key(source: str, channel_id: str) -> tuple[str, str]:
    return source, channel_id.casefold() if source == "xiaohongshu" else channel_id


class _BlacklistedChannels(set[tuple[str, str]]):
    """Apply source-specific case rules to membership checks by ingest callers."""

    @classmethod
    def read(cls, db: sqlite3.Connection) -> _BlacklistedChannels:
        return cls(_blacklist_key(row["source"], row["channel_id"])
                   for row in db.execute("SELECT source, channel_id FROM channel_blacklist"))

    def __contains__(self, key: object) -> bool:
        if isinstance(key, tuple) and len(key) == 2 and isinstance(key[1], str):
            key = _blacklist_key(*key)
        return super().__contains__(key)


def _item_source(item: dict) -> dict:
    keys = ("source", "channel_id", "channel_name", "author", "timestamp", "url")
    return {**{key: item.get(key) for key in keys}, "item_id": item["memory_id"]}


def deep_merge_meta(existing: object, patch: object) -> dict:
    base = dict(existing) if isinstance(existing, dict) else {}
    if not isinstance(patch, dict):
        return base
    for key, value in patch.items():
        previous = base.get(key)
        if isinstance(previous, dict) and isinstance(value, dict):
            base[key] = deep_merge_meta(previous, value)
        else:
            base[key] = value
    return base


def event_sources(saved: object, items: list[dict]) -> list[dict]:
    def source_key(source: dict, keys: tuple[str, ...]) -> tuple[str | None, ...]:
        fields = (source.get(key) for key in keys)
        return tuple(value if isinstance(value, str) else None for value in fields)

    legacy_fields = ("source", "channel_name", "timestamp", "url")
    remaining = {item["memory_id"]: _item_source(item) for item in items}
    legacy: dict[tuple[str | None, ...], list[dict]] = {}
    for row in remaining.values():
        legacy.setdefault(source_key(row, legacy_fields), []).append(row)
    sources = []
    seen: set[str | tuple[str | None, ...]] = set()
    for source in json_value(saved, []):
        if not isinstance(source, dict):
            continue
        if not isinstance(item_id := source.get("item_id"), str) or not item_id:
            saved_cid = source.get("channel_id")
            item_id = None
            for row in legacy.get(source_key(source, legacy_fields), ()):
                raw_cid = row["channel_id"]
                if saved_cid and raw_cid and saved_cid != raw_cid:
                    continue
                item_id = row["item_id"]
                break
            source = {key: value for key, value in source.items() if key != "item_id"}
        key = item_id or source_key(source, (*legacy_fields, "channel_id", "author"))
        if key in seen:
            continue
        seen.add(key)
        sources.append({**source, **remaining.pop(item_id, {})})
    return sources + list(remaining.values())


def source_channels(sources: Iterable[dict], *, use_channel_names: bool = True) -> dict[str, set[str]]:
    channels: dict[str, set[str]] = {}
    identified_names: set[tuple[str, str]] = set()
    legacy_names: set[tuple[str, str]] = set()
    for entry in sources:
        if not isinstance(entry, dict) or not isinstance(source := entry.get("source"), str) or not source:
            continue
        identifiers = channels.setdefault(source, set())
        channel = entry.get("channel_id")
        name = entry.get("channel_name") if use_channel_names else None
        name = " ".join(unicodedata.normalize("NFKC", name).casefold().split()) if isinstance(name, str) else ""
        if name:
            if not isinstance(channel, str) or not channel:
                legacy_names.add((source, name))
                continue
            identified_names.add((source, name))
        identifiers.add(channel if isinstance(channel, str) else "")
    # A name-only snapshot adds a channel only when no ID identifies that name on this source.
    for source, name in legacy_names - identified_names:
        channels[source].add(name)
    return channels


def event_corroboration(sources: Iterable[dict], base_score: float) -> tuple[float, dict]:
    channels = source_channels(sources)
    distinct_channels = sum(map(len, channels.values()))
    bonus = round(min(0.06, 0.02 * max(0, distinct_channels - 1)), 4)
    return min(0.98, round(base_score + bonus, 4)), {
        "base_score": base_score,
        "corroboration_bonus": bonus,
        "distinct_channels": distinct_channels,
        "distinct_sources": len(channels),
    }


def _refresh_event_corroboration(meta: dict, sources: list[dict], score: float, base_score: object) -> float:
    consolidation = meta.get("consolidation")
    if not isinstance(consolidation, dict):
        return score
    if type(base_score) not in (int, float) or not 0 <= base_score <= 1:
        base_score = score
    if not 0 <= base_score <= 1:
        return score
    score, patch = event_corroboration(sources, base_score)
    meta["consolidation"] = {**consolidation, **patch}
    return score


class Database:
    def __init__(self, path: Path):
        self.path = path
        self._transaction: ContextVar[sqlite3.Connection | None] = ContextVar("database_transaction", default=None)

    @contextmanager
    def connect(self):
        if (active := self._transaction.get()) is not None:
            yield active
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            with db:
                yield db
        finally:
            db.close()

    @contextmanager
    def transaction(self):
        """Commit related writes from Database methods together on the calling thread."""
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            token = self._transaction.set(db)
            try:
                yield
            finally:
                self._transaction.reset(token)

    def initialize(self) -> None:
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
            # Serialize the column check and adds across the web and job processes.
            db.execute("BEGIN IMMEDIATE")
            for table, columns in {
                "raw_items": {
                    "media_json": "TEXT NOT NULL DEFAULT '[]'",
                    "extra_json": "TEXT NOT NULL DEFAULT '{}'",
                },
                "events": {
                    "key_points": "TEXT NOT NULL DEFAULT '[]'",
                    "merged_into": "TEXT REFERENCES events(memory_id) ON DELETE SET NULL",
                    "meta_json": "TEXT NOT NULL DEFAULT '{}'",
                },
            }.items():
                existing = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
                for column, definition in columns.items():
                    if column not in existing:
                        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
            fts_columns = {row["name"] for row in db.execute("PRAGMA table_info(raw_items_fts)")}
            if fts_columns and "author" not in fts_columns:
                for trigger in ("raw_items_insert", "raw_items_delete", "raw_items_update"):
                    db.execute(f"DROP TRIGGER IF EXISTS {trigger}")
                db.execute("DROP TABLE raw_items_fts")
            for statement in _RAW_FTS:
                db.execute(statement)
            if "author" not in fts_columns:
                db.execute("INSERT INTO raw_items_fts(raw_items_fts) VALUES ('rebuild')")
            for statement in _VECTOR_TRIGGERS:
                db.execute(statement)
            db.execute("CREATE INDEX IF NOT EXISTS events_merged_into ON events(merged_into)")
            db.execute("""
                UPDATE channel_watermarks SET expected_interval_hours=NULL, alert_at=NULL
                WHERE expected_interval_hours IS NOT NULL AND channel_id != ?
                  AND (source IN ('qq_group', 'wechat_group') OR (source='wechat_mp' AND channel_id != ?))
                """, (OFFLINE_SYNC_CHANNEL_ID, WECHAT_MP_ACTIVE_FEED_ID))
            self._backfill_report_events(db)

    @staticmethod
    def _backfill_report_events(db: sqlite3.Connection) -> None:
        # Digest writes each report and all of its event links in one transaction.
        for report in db.execute("""
            SELECT memory_id,created_at,content FROM reports r
            WHERE NOT EXISTS (SELECT 1 FROM report_events re WHERE re.report_id=r.memory_id)
            """):
            content = json_value(report["content"], {})
            events = json_value(content.get("events"), [])
            db.executemany("INSERT OR IGNORE INTO report_events VALUES (?,?,?)", (
                (report["memory_id"], event["memory_id"], report["created_at"])
                for event in events if isinstance(event, dict) and isinstance(event.get("memory_id"), str)
            ))

    def rows(self, sql: str, args: tuple = ()) -> list[dict]:
        with self.connect() as db:
            return [dict(row) for row in db.execute(sql, args)]

    def execute(self, sql: str, args: tuple = ()) -> None:
        with self.connect() as db:
            db.execute(sql, args)

    def ingest(self, items: list[tuple[IngestItem, str]]) -> list[str]:
        if not items:
            return []
        accepted = []
        stamp = now()
        with self.transaction(), self.connect() as db:
            blocked = _BlacklistedChannels.read(db)
            for item, ocr in items:
                if (item.source, item.channel_id) in blocked:
                    continue
                memory_id = stable_id("item", item.source, item.channel_id, item.message_id)
                media_json, extra_json = "[]", "{}"
                if isinstance(item, CollectedItem):
                    media_json = json.dumps(item.media, ensure_ascii=False)
                    extra_json = json.dumps(item.extra, ensure_ascii=False)
                    ocr = "\n".join(text for text in (ocr, item.ocr_text) if text)
                values = (memory_id, item.source, item.channel_id, item.channel_name,
                          item.message_id, item.author,
                          item.timestamp.astimezone(timezone.utc).isoformat(timespec="seconds"),
                          item.content, item.url, ocr, stamp, int(item.batch_meta.is_manual_highlight),
                          media_json, extra_json)
                result = db.execute("""
                    INSERT INTO raw_items(memory_id,source,channel_id,channel_name,message_id,
                        author,timestamp,content,url,ocr_text,received_at,highlighted,media_json,extra_json)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(source,channel_id,message_id) DO NOTHING
                    """, values)
                if result.rowcount:
                    accepted.append(memory_id)
                passive = is_offline_channel_watermark(item.source, item.channel_id)
                hours = None if passive else item.batch_meta.expected_interval_hours
                db.execute("""
                    INSERT INTO channel_watermarks(source,channel_id,channel_name,last_success,
                        expected_interval_hours) VALUES (?,?,?,?,?)
                    ON CONFLICT(source,channel_id) DO UPDATE SET channel_name=excluded.channel_name,
                        last_success=excluded.last_success, error=NULL, alert_at=NULL,
                        expected_interval_hours=CASE WHEN ? THEN NULL ELSE coalesce(
                            excluded.expected_interval_hours,channel_watermarks.expected_interval_hours) END
                    """, (item.source, item.channel_id, item.channel_name, stamp, hours, passive))
        return accepted

    def record_sync_heartbeat(self, heartbeat: SyncHeartbeat) -> None:
        scanned_at = heartbeat.scanned_at.astimezone(timezone.utc)
        with self.connect() as db:
            # Serialize the read of last_success and the upsert with other heartbeat writers.
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            for source, status in heartbeat.sources.items():
                if not status.enabled:
                    continue
                existing = db.execute(
                    "SELECT last_success FROM channel_watermarks WHERE source=? AND channel_id=?",
                    (source, OFFLINE_SYNC_CHANNEL_ID),
                ).fetchone()
                last_success = parse_utc(existing["last_success"]) if existing else None
                if last_success is not None and last_success > scanned_at:
                    continue
                error = None
                if not status.ok:
                    error = redact((status.error or "").strip())[:500] or "MacBook 离线同步失败"
                db.execute("""
                    INSERT INTO channel_watermarks(source,channel_id,channel_name,last_success,
                        expected_interval_hours,error) VALUES (?,?,?,?,?,?)
                    ON CONFLICT(source,channel_id) DO UPDATE SET channel_name=excluded.channel_name,
                        last_success=coalesce(excluded.last_success,channel_watermarks.last_success),
                        expected_interval_hours=excluded.expected_interval_hours, error=excluded.error,
                        alert_at=CASE WHEN excluded.error IS NULL THEN NULL ELSE channel_watermarks.alert_at END
                    """, (source, OFFLINE_SYNC_CHANNEL_ID, OFFLINE_SYNC_LABELS[source],
                          scanned_at.isoformat() if status.ok else None, heartbeat.expected_interval_hours, error))

    def upsert_item_enrichment(self, source: str, channel_id: str, message_id: str, *,
                               content: str | None = None, author: str | None = None,
                               url: str | None = None,
                               ocr_text: str | None = None, media_json: str | None = None,
                               extra_json: str | None = None, merge_images: bool = False) -> None:
        populated = {key: value for key, value in {"url": url, "author": author, "ocr_text": ocr_text}.items()
                     if value and value.strip()}
        if content is not None:
            populated["content"] = content
        media = json_value(media_json, [])
        extra = json_value(extra_json, {})
        if media:
            populated["media_json"] = media_json
        if extra:
            populated["extra_json"] = extra_json
        if not populated:
            return
        identity = (source, channel_id, message_id)
        with self.connect() as db:
            if merge_images:
                if not db.in_transaction:
                    db.execute("BEGIN IMMEDIATE")
                stored = db.execute("""
                    SELECT ocr_text,media_json,extra_json FROM raw_items
                    WHERE source=? AND channel_id=? AND message_id=? AND status IS NOT 'pruned'
                    """, identity).fetchone()
                if stored is None:
                    return
                if ocr_text:
                    populated["ocr_text"] = merge_ocr_text(stored["ocr_text"], ocr_text)
                if media:
                    media = merge_image_entries(json_value(stored["media_json"], []), media)
                    populated["media_json"] = json.dumps(media, ensure_ascii=False)
                if extra:
                    previous = json_value(stored["extra_json"], {})
                    if notes := json_value(extra.get("image_notes"), []):
                        extra["image_notes"] = merge_image_entries(json_value(previous.get("image_notes"), []), notes)
                    populated["extra_json"] = json.dumps({**previous, **extra}, ensure_ascii=False)
            assignments = ",".join(f"{column}=?" for column in populated)
            changed = " OR ".join(f"{column} IS NOT ?" for column in populated)
            db.execute(f"""
                UPDATE raw_items SET {assignments}
                WHERE source=? AND channel_id=? AND message_id=? AND status IS NOT 'pruned' AND ({changed})
                """, (*populated.values(), *identity, *populated.values()))

    def register_media(self, url: str, source: str, role: str = "inline", caption: str = "") -> str:
        media_id = stable_id("media", url)
        self.execute("""
            INSERT INTO media_assets(media_id,url,source,role,caption,created_at) VALUES (?,?,?,?,?,?)
            ON CONFLICT(media_id) DO UPDATE SET
                role=CASE WHEN excluded.role='cover' THEN excluded.role ELSE media_assets.role END,
                caption=coalesce(nullif(excluded.caption,''),media_assets.caption),
                created_at=excluded.created_at
            """, (media_id, url, source, role, caption, now()))
        return media_id

    def update_media_cache(self, media_id: str, local_path: str, mime_type: str,
                           width: int | None, height: int | None, ocr_text: str | None = None,
                           vision_text: str | None = None) -> None:
        self.execute("""
            UPDATE media_assets SET local_path=?,mime_type=?,width=?,height=?,
                ocr_text=coalesce(?,ocr_text),vision_text=coalesce(?,vision_text) WHERE media_id=?
            """, (local_path, mime_type, width, height, ocr_text, vision_text, media_id))

    def get_media(self, media_id: str) -> dict | None:
        rows = self.rows("SELECT * FROM media_assets WHERE media_id=?", (media_id,))
        return rows[0] if rows else None

    def mark_source(self, source: str, channel_id: str, name: str, hours: float | None,
                    cursor: str | None = None, error: str | None = None) -> None:
        self.execute("""
            INSERT INTO channel_watermarks(source,channel_id,channel_name,last_success,
                expected_interval_hours,cursor,error) VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(source,channel_id) DO UPDATE SET channel_name=excluded.channel_name,
                last_success=coalesce(excluded.last_success,channel_watermarks.last_success),
                expected_interval_hours=coalesce(excluded.expected_interval_hours,
                    channel_watermarks.expected_interval_hours),
                cursor=coalesce(excluded.cursor,channel_watermarks.cursor), error=excluded.error,
                alert_at=CASE WHEN excluded.error IS NULL THEN NULL ELSE channel_watermarks.alert_at END
            """, (source, channel_id, name, None if error else now(), hours, cursor, error))

    def cursor(self, source: str, channel_id: str) -> str | None:
        rows = self.rows("SELECT cursor FROM channel_watermarks WHERE source=? AND channel_id=?",
                         (source, channel_id))
        return rows[0]["cursor"] if rows else None

    def list_channel_tiers(self, source: str | None = None) -> list[dict]:
        if source is not None:
            return self.rows("SELECT * FROM channel_tiers WHERE source=? ORDER BY channel_name, channel_id", (source,))
        return self.rows("SELECT * FROM channel_tiers ORDER BY source, channel_name, channel_id")

    def channel_tier_map(self, sources: Iterable[str] | None = None) -> dict[tuple[str, str], str]:
        selected = None if sources is None else set(sources)
        return {(row["source"], row["channel_id"]): row["tier"] for row in self.list_channel_tiers()
                if selected is None or row["source"] in selected}

    def set_channel_tier(self, source: str, channel_id: str, tier: str, channel_name: str = "") -> dict:
        if source not in CHANNEL_TIER_SOURCES or tier not in ("high", "normal"):
            raise ValueError("无效的群聊来源或价值等级。")
        channel_id = channel_id.strip()
        if not channel_id or channel_id == OFFLINE_SYNC_CHANNEL_ID:
            raise ValueError("需要有效的群聊 ID。")
        return self.rows("""
            INSERT INTO channel_tiers(source, channel_id, channel_name, tier, updated_at)
            VALUES (?1, ?2, coalesce(nullif(?3,''),
                (SELECT nullif(channel_name,'') FROM channel_tiers WHERE source=?1 AND channel_id=?2),
                (SELECT nullif(channel_name,'') FROM channel_watermarks WHERE source=?1 AND channel_id=?2), ?2), ?4, ?5)
            ON CONFLICT(source,channel_id) DO UPDATE SET
                channel_name=excluded.channel_name, tier=excluded.tier, updated_at=excluded.updated_at
            RETURNING *
            """, (source, channel_id, channel_name.strip(), tier, now()))[0]

    def recent_channel_activity(self, since: str, until: str) -> list[dict]:
        return self.rows("""
            WITH recent_items AS (
                SELECT r.source, r.channel_id, r.channel_name, r.timestamp AS last_active_at,
                    count(*) OVER (PARTITION BY r.source, r.channel_id) AS recent_7d_count,
                    row_number() OVER (PARTITION BY r.source, r.channel_id
                        ORDER BY r.timestamp DESC, r.memory_id) AS recency
                FROM raw_items r WHERE r.status='active' AND r.timestamp BETWEEN ?1 AND ?2
                    AND r.source IN (SELECT value FROM json_each(?3)) AND r.channel_id != ?4
                    AND NOT EXISTS (SELECT 1 FROM channel_blacklist b
                                    WHERE b.source=r.source AND b.channel_id=r.channel_id)
            ), topic_counts AS (
                SELECT r.source, r.channel_id, count(DISTINCT e.memory_id) AS recent_7d_topic_count
                FROM events e JOIN event_items ei ON ei.event_id=e.memory_id
                JOIN raw_items r ON r.memory_id=ei.item_id
                WHERE e.status='active' AND e.created_at BETWEEN ?1 AND ?2 AND r.status='active'
                    AND r.source IN (SELECT value FROM json_each(?3))
                GROUP BY r.source, r.channel_id
            )
            SELECT a.source, a.channel_id, a.channel_name, a.last_active_at, a.recent_7d_count,
                coalesce(t.recent_7d_topic_count,0) AS recent_7d_topic_count
            FROM recent_items a LEFT JOIN topic_counts t USING (source, channel_id)
            WHERE a.recency=1
            ORDER BY a.source, recent_7d_topic_count DESC, a.recent_7d_count DESC, a.channel_name, a.channel_id
            """, (since, until, json.dumps(CHANNEL_TIER_SOURCES), OFFLINE_SYNC_CHANNEL_ID))

    def blacklisted_channels(self) -> set[tuple[str, str]]:
        with self.connect() as db:
            return _BlacklistedChannels.read(db)

    def list_blacklisted_channels(self) -> list[dict]:
        return self.rows(
            "SELECT source, channel_id, channel_name, reason, created_at "
            "FROM channel_blacklist ORDER BY created_at DESC, source, channel_name"
        )

    @staticmethod
    def _matching_blacklist_ids(db: sqlite3.Connection, source: str, channel_id: str) -> list[str]:
        if source != "xiaohongshu":
            return [channel_id]
        key = channel_id.casefold()
        return [row["channel_id"] for row in db.execute("""
            SELECT channel_id FROM channel_blacklist WHERE source=? ORDER BY created_at DESC, channel_id
            """, (source,)) if row["channel_id"].casefold() == key]

    def blacklist_channel(self, source: str, channel_id: str, channel_name: str = "", reason: str = "") -> dict:
        cleaned_id = channel_id.strip()
        if cleaned_id == OFFLINE_SYNC_CHANNEL_ID:
            raise ValueError("系统同步心跳通道不支持拉黑")
        if not cleaned_id:
            raise ValueError("channel_id is required")
        cleaned_name = channel_name.strip()
        cleaned_reason = reason.strip()
        stamp = now()
        with self.transaction(), self.connect() as db:
            matches = self._matching_blacklist_ids(db, source, cleaned_id)
            if matches:
                cleaned_id = matches[0]
            if not cleaned_name:
                existing = db.execute(
                    "SELECT channel_name FROM channel_watermarks WHERE source=? AND channel_id=?",
                    (source, cleaned_id),
                ).fetchone()
                cleaned_name = (existing["channel_name"] if existing else "") or cleaned_id
            db.execute("""
                INSERT INTO channel_blacklist(source, channel_id, channel_name, reason, created_at)
                VALUES (?,?,?,?,?)
                ON CONFLICT(source, channel_id) DO UPDATE SET
                    channel_name=CASE WHEN excluded.channel_name<>'' THEN excluded.channel_name
                                      ELSE channel_blacklist.channel_name END,
                    reason=excluded.reason,
                    created_at=excluded.created_at
                """, (source, cleaned_id, cleaned_name, cleaned_reason, stamp))
            row = db.execute(
                "SELECT source, channel_id, channel_name, reason, created_at "
                "FROM channel_blacklist WHERE source=? AND channel_id=?",
                (source, cleaned_id),
            ).fetchone()
            return dict(row)

    def unblacklist_channel(self, source: str, channel_id: str) -> bool:
        cleaned_id = channel_id.strip()
        if not cleaned_id:
            return False
        with self.transaction(), self.connect() as db:
            matches = self._matching_blacklist_ids(db, source, cleaned_id)
            result = db.executemany(
                "DELETE FROM channel_blacklist WHERE source=? AND channel_id=?",
                ((source, match) for match in matches),
            )
            return bool(result.rowcount)

    def search(self, text: str, limit: int = 20) -> list[dict]:
        cleaned = text.replace("\x00", "").strip()
        if not cleaned:
            return []
        words = _fts_terms(cleaned)
        if words:
            query = " OR ".join('"' + word.replace('"', '""') + '"' for word in words)
            return self.rows("""
                SELECT raw_items.* FROM raw_items_fts
                JOIN raw_items ON raw_items.rowid=raw_items_fts.rowid
                WHERE raw_items_fts MATCH ? AND raw_items.status='active'
                ORDER BY bm25(raw_items_fts), raw_items.timestamp DESC LIMIT ?
                """, (query, limit))
        return self.rows("""
            SELECT * FROM raw_items WHERE status='active'
                AND instr(lower(content || ' ' || ocr_text || ' ' || channel_name || ' ' || author),lower(?)) > 0
            ORDER BY timestamp DESC LIMIT ?
            """, (cleaned, limit))

    def mark_reviewed(self, item_ids: Iterable[str], disposition: str = "reviewed") -> None:
        item_ids = tuple(dict.fromkeys(item_id for item_id in item_ids if item_id))
        if not item_ids:
            return
        stamp = now()
        with self.connect() as db:
            db.executemany("""
                INSERT INTO reviewed_items(item_id,reviewed_at,disposition) VALUES (?,?,?)
                ON CONFLICT(item_id) DO UPDATE SET reviewed_at=excluded.reviewed_at,
                    disposition=excluded.disposition
                """, ((item_id, stamp, disposition) for item_id in item_ids))

    @staticmethod
    def _insert_event_items(db: sqlite3.Connection, event_id: str, item_ids: Iterable[str]) -> None:
        db.executemany("""
            INSERT INTO event_items(event_id,item_id) VALUES (?,?)
            ON CONFLICT(event_id,item_id) DO NOTHING
            """, ((event_id, item_id) for item_id in item_ids))

    @staticmethod
    def _active_event_sources(db: sqlite3.Connection, event_id: str, preferred: str | list[dict],
                              *, retain_snapshots: bool = False) -> list[dict]:
        rows = [dict(row) for row in db.execute("""
            SELECT r.memory_id,r.source,r.channel_id,r.channel_name,r.author,r.timestamp,r.url
            FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
            WHERE ei.event_id=? AND r.status='active'
            ORDER BY r.timestamp DESC,r.memory_id
            """, (event_id,))]
        sources = event_sources(preferred, rows)
        if not retain_snapshots:
            active_ids = {row["memory_id"] for row in rows}
            sources = [source for source in sources if source.get("item_id") in active_ids]
        return sources

    def link_event_items(self, event_id: str, item_ids: Iterable[str]) -> None:
        item_ids = tuple(dict.fromkeys(item_id for item_id in item_ids if item_id))
        if not item_ids:
            return
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            event = db.execute("SELECT sources,score,meta_json FROM events WHERE memory_id=? AND status='active'",
                               (event_id,)).fetchone()
            if event is None:
                return
            self._insert_event_items(db, event_id, item_ids)
            sources = self._active_event_sources(db, event_id, event["sources"], retain_snapshots=True)
            meta = json_value(event["meta_json"], {})
            base_score = json_value(meta.get("consolidation"), {}).get("base_score")
            score = _refresh_event_corroboration(meta, sources, event["score"], base_score)
            db.execute("UPDATE events SET sources=?,score=?,meta_json=? WHERE memory_id=?",
                       (json.dumps(sources, ensure_ascii=False), score, json.dumps(meta, ensure_ascii=False), event_id))

    def _update_event(self, db: sqlite3.Connection, event: sqlite3.Row, title: str, summary: str,
                      score: float, items: list[dict], key_points: Sequence[str], meta: dict | None) -> None:
        event_id = event["memory_id"]
        self._insert_event_items(db, event_id, dict.fromkeys(item["memory_id"] for item in items))
        previous_meta = json_value(event["meta_json"], {})
        merged_meta = deep_merge_meta(previous_meta, meta)
        preferred = [_item_source(item) for item in items]
        retain_snapshots = isinstance(previous_meta.get("consolidation"), dict)
        if retain_snapshots:
            preferred = json_value(event["sources"], []) + preferred
        sources = self._active_event_sources(db, event_id, preferred, retain_snapshots=retain_snapshots)
        base_score = json_value((meta or {}).get("consolidation"), {}).get("base_score")
        score = _refresh_event_corroboration(merged_meta, sources, score, base_score)
        db.execute("""
            UPDATE events SET title=?,summary=?,score=?,sources=?,key_points=?,meta_json=? WHERE memory_id=?
            """, (title, summary, score, json.dumps(sources, ensure_ascii=False),
                  json.dumps(list(key_points), ensure_ascii=False),
                  json.dumps(merged_meta, ensure_ascii=False), event_id))

    def update_event(self, event_id: str, title: str, summary: str, score: float, items: list[dict], *,
                     key_points: Sequence[str] = (), meta: dict | None = None) -> None:
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            event = db.execute("SELECT * FROM events WHERE memory_id=? AND status='active'", (event_id,)).fetchone()
            if event is not None:
                self._update_event(db, event, title, summary, score, items, key_points, meta)

    def add_event(self, title: str, summary: str, score: float, items: list[dict],
                  key_points: Sequence[str] = (), *, event_key: str | None = None,
                  meta: dict | None = None) -> str:
        item_ids = sorted({item["memory_id"] for item in items})
        memory_id = (stable_id("event", *item_ids) if event_key is None
                     else stable_id("event_variant", event_key, *item_ids))
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM events WHERE memory_id=?", (memory_id,)).fetchone()
            if existing is not None:
                if existing["status"] == "active":
                    self._update_event(db, existing, title, summary, score, items, key_points, meta)
                return existing["merged_into"] or memory_id

            sources = event_sources([], items)
            db.execute("""
                INSERT INTO events(memory_id,title,summary,score,sources,created_at,key_points,meta_json)
                VALUES (?,?,?,?,?,?,?,?)
                """, (memory_id, title, summary, score, json.dumps(sources, ensure_ascii=False), now(),
                      json.dumps(list(key_points), ensure_ascii=False),
                      json.dumps(deep_merge_meta({}, meta), ensure_ascii=False)))
            self._insert_event_items(db, memory_id, item_ids)
        return memory_id

    def merge_events(self, canonical_id: str, absorbed_ids: Sequence[str], *, title: str, summary: str,
                     score: float, key_points: Sequence[str] = (), meta_patch: dict | None = None) -> bool:
        candidates = [eid for eid in dict.fromkeys(absorbed_ids) if eid and eid != canonical_id]
        if not candidates:
            return False
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            canonical = db.execute(
                "SELECT sources,meta_json FROM events WHERE memory_id=? AND status='active'",
                (canonical_id,),
            ).fetchone()
            if canonical is None:
                return False
            marks = ",".join("?" for _ in candidates)
            absorbed_rows = {row["memory_id"]: row for row in db.execute(
                f"SELECT memory_id,sources,meta_json FROM events WHERE memory_id IN ({marks}) AND status='active'",
                tuple(candidates),
            )}
            if len(absorbed_rows) != len(candidates):
                return False

            db.execute(
                f"""INSERT INTO event_items(event_id,item_id)
                    SELECT ?,item_id FROM event_items WHERE event_id IN ({marks})
                    ON CONFLICT(event_id,item_id) DO NOTHING""",
                (canonical_id, *candidates),
            )
            db.execute(f"DELETE FROM event_items WHERE event_id IN ({marks})", tuple(candidates))

            for fb in db.execute(
                f"""SELECT memory_id,actor,vote,note,created_at FROM feedbacks
                    WHERE event_id IN ({marks}) AND status='active'
                    ORDER BY created_at DESC,memory_id""",
                tuple(candidates),
            ).fetchall():
                existing = db.execute("SELECT status FROM feedbacks WHERE event_id=? AND actor=?",
                                      (canonical_id, fb["actor"])).fetchone()
                if existing is None:
                    db.execute("UPDATE feedbacks SET event_id=? WHERE memory_id=?", (canonical_id, fb["memory_id"]))
                elif existing["status"] != "active":
                    db.execute("""
                        UPDATE feedbacks SET vote=?,note=?,created_at=?,status='active' WHERE event_id=? AND actor=?
                        """, (fb["vote"], fb["note"], fb["created_at"], canonical_id, fb["actor"]))
            db.execute(f"UPDATE feedbacks SET status='superseded' WHERE status='active' AND event_id IN ({marks})",
                       tuple(candidates))

            db.execute(
                f"""INSERT INTO event_entities(event_id,entity_id,created_at)
                    SELECT ?,entity_id,min(created_at) FROM event_entities WHERE event_id IN ({marks}) GROUP BY entity_id
                    ON CONFLICT(event_id,entity_id) DO NOTHING""",
                (canonical_id, *candidates),
            )
            db.execute(f"DELETE FROM event_entities WHERE event_id IN ({marks})", tuple(candidates))

            preferred = list(json_value(canonical["sources"], []))
            absorbed_meta = []
            for absorbed_id in candidates:
                row = absorbed_rows[absorbed_id]
                preferred.extend(json_value(row["sources"], []))
                extra_meta = json_value(row["meta_json"], {})
                extra_meta.pop("consolidation", None)
                absorbed_meta.append(extra_meta)
            merged_meta: dict = {}
            for meta in (*absorbed_meta, json_value(canonical["meta_json"], {}), meta_patch):
                if isinstance(meta, dict) and "story_link" in meta:
                    # The topic ID, slug, and story context describe the same link.
                    merged_meta.pop("story_link", None)
                merged_meta = deep_merge_meta(merged_meta, meta)

            sources = self._active_event_sources(db, canonical_id, preferred, retain_snapshots=True)
            db.execute(
                "UPDATE events SET title=?,summary=?,score=?,sources=?,key_points=?,meta_json=? WHERE memory_id=?",
                (title, summary, score, json.dumps(sources, ensure_ascii=False),
                 json.dumps(list(key_points), ensure_ascii=False),
                 json.dumps(merged_meta, ensure_ascii=False), canonical_id),
            )
            db.execute(
                f"UPDATE events SET status='merged', merged_into=? WHERE memory_id IN ({marks})",
                (canonical_id, *candidates),
            )
            db.execute(f"UPDATE events SET merged_into=? WHERE status='merged' AND merged_into IN ({marks})",
                       (canonical_id, *candidates))
        return True

    def event_items(self, event_ids: list[str], *, full: bool = False) -> dict[str, list[dict]]:
        if not event_ids:
            return {}
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            return self._event_items(db, event_ids, full=full)

    @staticmethod
    def _event_items(db: sqlite3.Connection, event_ids: list[str], *, full: bool) -> dict[str, list[dict]]:
        content = "r.content" if full else "substr(r.content,1,6000)"
        rows = [dict(row) for row in db.execute(f"""
            SELECT ei.event_id,r.memory_id,r.source,r.channel_id,r.channel_name,r.message_id,
                r.author,r.timestamp,{content} AS content,r.url,r.ocr_text,r.highlighted,r.media_json,r.extra_json
            FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
            WHERE ei.event_id IN (SELECT value FROM json_each(?)) AND r.status='active'
            ORDER BY r.timestamp DESC,r.memory_id
            """, (json.dumps(event_ids),))]
        media_ids = set()
        for row in rows:
            row["media"] = [ref for ref in json_value(row.pop("media_json"), [])
                            if isinstance(ref, dict) and isinstance(ref.get("media_id"), str)]
            media_ids.update(ref["media_id"] for ref in row["media"])
        assets = {}
        ids = sorted(media_ids)
        for start in range(0, len(ids), 500):
            batch = tuple(ids[start:start + 500])
            marks = ",".join("?" for _ in batch)
            for asset in db.execute(f"""
                SELECT media_id,role,caption,ocr_text,vision_text,width,height FROM media_assets
                WHERE media_id IN ({marks})
                """, batch):
                assets[asset["media_id"]] = {**asset, "proxy_url": f"/api/media/{asset['media_id']}"}
        grouped: dict[str, list[dict]] = {}
        for row in rows:
            event_id = row.pop("event_id")
            images = []
            for ref in row.pop("media"):
                if asset := assets.get(ref["media_id"]):
                    images.append({**asset, "role": ref.get("role") or asset["role"],
                                   "caption": ref.get("caption") or asset["caption"]})
            row.update(images=images, extra=json_value(row.pop("extra_json"), {}),
                       content=clean_lines(strip_media_player_noise(strip_source_prefix(row["content"]))))
            grouped.setdefault(event_id, []).append(row)
        return grouped

    def get_event_detail(self, event_id: str, actor: str) -> dict | None:
        from .pipeline.consolidate import extract_consolidation_blocks

        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            row = db.execute("""
                SELECT e.*,f.vote,f.note FROM events e
                LEFT JOIN feedbacks f ON f.event_id=e.memory_id AND f.actor=? AND f.status='active'
                WHERE e.memory_id=? AND e.status='active'
                """, (actor, event_id)).fetchone()
            if row is None:
                return None
            event = dict(row)
            items = self._event_items(db, [event_id], full=True).get(event_id, [])
            sources = event_sources(event["sources"], items)
            profiles = self._event_source_profiles(db, sources)
        meta = json_value(event.get("meta_json"), {})
        blocks = extract_consolidation_blocks(meta)
        event.update(sources=sources, key_points=json_value(event["key_points"], []), meta=meta, items=items,
                     perspectives=blocks["perspectives"], verification=blocks["verification"],
                     comparison=blocks["comparison"], story_link=json_value(meta.get("story_link"), {}) or None,
                     source_profiles=profiles)
        return event

    @staticmethod
    def _event_source_profiles(db: sqlite3.Connection, sources: list[dict]) -> list[dict]:
        from .memory.source_profiles import default_ecosystem_profile

        channels: dict[tuple[str, str], str] = {}
        for entry in sources:
            source, channel_id = entry.get("source"), entry.get("channel_id")
            if not (isinstance(source, str) and source and isinstance(channel_id, str) and channel_id):
                continue
            name = entry.get("channel_name")
            key = source, channel_id
            channels[key] = channels.get(key) or (name if isinstance(name, str) else "")
        if not channels:
            return []

        rows = db.execute("""
            SELECT source,channel_id,channel_name,tags_json,spectrum_json,source_kind,notes
            FROM source_profiles WHERE (source,channel_id) IN (
                SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?)
            )
            """, (json.dumps(list(channels)),))
        saved = {(row["source"], row["channel_id"]): row for row in rows}
        profiles = []
        for (source, channel_id), name in channels.items():
            row = saved.get((source, channel_id))
            if row is None:
                profiles.append({**default_ecosystem_profile(source, channel_id, name), "source_kind": "auto", "notes": ""})
            else:
                profiles.append({"source": source, "channel_id": channel_id, "channel_name": row["channel_name"] or name,
                                 "role": json_value(row["spectrum_json"], {}).get("role", ""),
                                 "tags": json_value(row["tags_json"], []), "source_kind": row["source_kind"],
                                 "notes": row["notes"]})
        return profiles

    def resolve_event_ids(self, source_ids: Iterable[str]) -> dict[str, str]:
        """Map cited IDs to their active events, following any merge chain."""
        rows = self.rows(_CANONICAL_EVENT_SOURCES + "SELECT * FROM canonical_sources", (json.dumps(list(source_ids)),))
        return {row["source_id"]: row["event_id"] for row in rows}

    def get_topic_events(self, topic_id: str, *, slug: str | None = None, source_ids: Sequence[str] = (),
                         limit: int = 30) -> list[dict]:
        rows = self.rows(_CANONICAL_EVENT_SOURCES + """,
            active_events AS (
                SELECT memory_id,title,summary,score,created_at,sources,
                    CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END AS meta
                FROM events WHERE status='active'
            )
            SELECT * FROM active_events
            WHERE coalesce(json_extract(meta, '$.email.category'), '') != 'A' AND (
                json_extract(meta, '$.story_link.topic_id') = ?
                OR (coalesce(json_extract(meta, '$.story_link.topic_id'), '') = ''
                    AND json_extract(meta, '$.story_link.topic_slug') = ?)
                OR memory_id IN (SELECT event_id FROM canonical_sources)
            ) ORDER BY created_at DESC, memory_id LIMIT ?
            """, (json.dumps(list(source_ids)), topic_id, slug or None, limit))
        for row in rows:
            meta = json_value(row.pop("meta"), {})
            row.update(sources=json_value(row["sources"], []), story_link=json_value(meta.get("story_link"), {}) or None)
        return rows
