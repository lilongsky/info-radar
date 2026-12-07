from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from .pipeline.sanitize import (clean_lines, json_value, merge_image_entries, merge_ocr_text, redact,
                                source_display_label, strip_media_player_noise, strip_source_prefix)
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
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)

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
CREATE TABLE IF NOT EXISTS undercurrent_scans (
    item_id TEXT PRIMARY KEY REFERENCES raw_items(memory_id) ON DELETE CASCADE,
    scanned_at TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    segment_id TEXT,
    disposition TEXT NOT NULL CHECK(disposition IN ('scanned','prefiltered','skipped_budget','blacklisted','failed')),
    prefilter_rule TEXT
);
CREATE INDEX IF NOT EXISTS undercurrent_scans_at ON undercurrent_scans(scanned_at);
CREATE TABLE IF NOT EXISTS undercurrent_findings (
    memory_id TEXT PRIMARY KEY,
    segment_id TEXT NOT NULL,
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    channel_name TEXT NOT NULL DEFAULT '',
    label TEXT NOT NULL CHECK(label IN ('POLICY_INDUSTRY','LOCAL_BREAKING','RUMOR_INTEL','GROUP_CONFLICT')),
    confidence REAL NOT NULL,
    rank_score REAL NOT NULL,
    key_claim TEXT NOT NULL,
    summary TEXT NOT NULL,
    features_json TEXT NOT NULL DEFAULT '{}',
    cluster_key TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    model TEXT NOT NULL,
    created_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','suppressed')),
    suppress_reason TEXT
);
CREATE INDEX IF NOT EXISTS undercurrent_findings_created ON undercurrent_findings(created_at DESC);
CREATE TABLE IF NOT EXISTS undercurrent_finding_items (
    finding_id TEXT NOT NULL REFERENCES undercurrent_findings(memory_id) ON DELETE CASCADE,
    item_id TEXT NOT NULL REFERENCES raw_items(memory_id) ON DELETE CASCADE,
    PRIMARY KEY (finding_id, item_id)
);
CREATE INDEX IF NOT EXISTS undercurrent_finding_items_by_item ON undercurrent_finding_items(item_id);
CREATE TABLE IF NOT EXISTS undercurrent_deliveries (
    report_id TEXT NOT NULL,
    finding_id TEXT NOT NULL REFERENCES undercurrent_findings(memory_id) ON DELETE CASCADE,
    delivered_at TEXT NOT NULL,
    PRIMARY KEY (report_id, finding_id)
);
CREATE INDEX IF NOT EXISTS undercurrent_deliveries_by_finding ON undercurrent_deliveries(finding_id);
CREATE TABLE IF NOT EXISTS undercurrent_group_stats (
    source TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    day TEXT NOT NULL,
    segments INTEGER NOT NULL DEFAULT 0,
    prefiltered INTEGER NOT NULL DEFAULT 0,
    scanned INTEGER NOT NULL DEFAULT 0,
    positives INTEGER NOT NULL DEFAULT 0,
    judged INTEGER NOT NULL DEFAULT 0,
    judged_true INTEGER NOT NULL DEFAULT 0,
    user_up INTEGER NOT NULL DEFAULT 0,
    user_down INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (source, channel_id, day)
);
CREATE TABLE IF NOT EXISTS undercurrent_judgments (
    subject_id TEXT NOT NULL,
    judge_model TEXT NOT NULL,
    rubric_version TEXT NOT NULL,
    verdict TEXT NOT NULL CHECK(verdict IN ('TRUE_SIGNAL','BORDERLINE','FALSE_POSITIVE','NEGATIVE_OK','MISSED')),
    reason_code TEXT,
    is_anchor INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    PRIMARY KEY (subject_id, judge_model, rubric_version)
);
CREATE TABLE IF NOT EXISTS undercurrent_audit_metrics (
    run_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    scope TEXT NOT NULL,
    value REAL NOT NULL,
    n INTEGER NOT NULL,
    ci_low REAL,
    ci_high REAL,
    prompt_version TEXT NOT NULL,
    judge_model TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, metric, scope)
);
CREATE TABLE IF NOT EXISTS undercurrent_feedbacks (
    memory_id TEXT PRIMARY KEY,
    finding_id TEXT NOT NULL REFERENCES undercurrent_findings(memory_id) ON DELETE CASCADE,
    actor TEXT NOT NULL,
    vote INTEGER NOT NULL CHECK(vote IN (-1,1)),
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','suppressed')),
    UNIQUE(finding_id, actor)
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


_TG_PEER_NUMBER = re.compile(r"-?[0-9]{1,19}")
_PROBE_TRACKING_PARAMS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "spm_id_from", "from", "source", "share_source", "share_medium",
    "scene", "subscene", "chksm", "mpshare", "clicktime", "enterid",
}
_TG_VIEW_PARAMS = {"single", "embed", "comment", "thread"}
_TG_RESERVED_PATHS = frozenset({
    "s", "c", "addstickers", "joinchat", "share", "proxy", "socks",
    "iv", "bg", "addtheme", "addemoji", "setlanguage", "nft", "giftcode", "boost",
})


def _norm_tg_channel_id(value: str) -> str:
    cleaned = unicodedata.normalize("NFKC", value).strip()
    if not cleaned:
        return ""
    if _TG_PEER_NUMBER.fullmatch(cleaned):
        return cleaned
    lower = cleaned.casefold()
    if lower.startswith(("t.me/", "telegram.me/", "www.t.me/", "www.telegram.me/", "https://", "http://")):
        try:
            link = urlsplit(cleaned if "://" in cleaned else f"https://{cleaned}")
        except ValueError:
            link = None
        if link is not None:
            host = (link.hostname or "").casefold().removeprefix("www.")
            if host in {"t.me", "telegram.me"}:
                parts = [p for p in link.path.strip("/").split("/") if p]
                if parts:
                    head = parts[0].casefold()
                    if head == "c" and len(parts) >= 2 and parts[1].isascii() and parts[1].isdigit():
                        bare_id = int(parts[1])
                        if 0 < bare_id < 2**63 - 10**12:
                            return str(-(10**12 + bare_id))
                    if head == "s" and len(parts) >= 2:
                        parts = parts[1:]
                        head = parts[0].casefold()
                    if head not in {"c", "joinchat"} and (
                        len(parts) == 1 or all(p.isascii() and p.isdigit() for p in parts[1:])
                    ):
                        cleaned = parts[0]
    return cleaned.removeprefix("@").casefold()


def _blacklist_key(source: str, channel_id: str) -> tuple[str, str]:
    cleaned = channel_id.strip()
    if source == "tg_group":
        return source, _norm_tg_channel_id(cleaned)
    return source, cleaned.casefold() if source == "xiaohongshu" else cleaned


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


def _norm_channel_name(value: object) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split()) if isinstance(value, str) else ""


UNBLOCKED_RAW_SQL = """NOT EXISTS (
    SELECT 1 FROM channel_blacklist b
    WHERE b.source=r.source
      AND (
          (norm_blacklist_id(r.source, r.channel_id) != ''
           AND norm_blacklist_id(b.source, b.channel_id) = norm_blacklist_id(r.source, r.channel_id))
          OR (norm_blacklist_id(r.source, r.channel_id) = ''
              AND norm_channel_name(b.channel_name) != ''
              AND norm_channel_name(b.channel_name) = norm_channel_name(r.channel_name))
      )
)"""

UNBLOCKED_RAW_OR_SAVED_SQL = f"""((
    {UNBLOCKED_RAW_SQL}
    OR (
        norm_blacklist_id(r.source, r.channel_id) = ''
        AND (
            EXISTS (
                SELECT 1 FROM event_items ei
                JOIN events ev ON ev.memory_id=ei.event_id AND ev.status='active'
                JOIN json_each(CASE
                    WHEN json_valid(ev.meta_json)
                     AND json_type(ev.meta_json, '$.consolidation.perspectives') = 'array'
                    THEN json_extract(ev.meta_json, '$.consolidation.perspectives')
                    ELSE '[]'
                END) p
                JOIN json_each(CASE
                    WHEN p.type='object'
                     AND json_valid(p.value)
                     AND json_type(p.value, '$.item_ids') = 'array'
                    THEN json_extract(p.value, '$.item_ids')
                    ELSE '[]'
                END) pi
                WHERE ei.item_id=r.memory_id
                  AND p.type='object'
                  AND pi.value=r.memory_id
                  AND json_extract(p.value, '$.source') = r.source
                  AND norm_blacklist_id(
                      coalesce(json_extract(p.value, '$.source'), ''),
                      coalesce(json_extract(p.value, '$.channel_id'), '')
                  ) != ''
            )
            OR EXISTS (
                SELECT 1 FROM event_items ei
                JOIN events ev ON ev.memory_id=ei.event_id AND ev.status='active'
                JOIN json_each(CASE
                    WHEN json_valid(ev.sources)
                     AND json_type(ev.sources) = 'array'
                    THEN ev.sources
                    ELSE '[]'
                END) s
                WHERE ei.item_id=r.memory_id
                  AND s.type='object'
                  AND json_extract(s.value, '$.item_id') = r.memory_id
                  AND json_extract(s.value, '$.source') = r.source
                  AND norm_blacklist_id(
                      coalesce(json_extract(s.value, '$.source'), ''),
                      coalesce(json_extract(s.value, '$.channel_id'), '')
                  ) != ''
            )
        )
    )
) AND NOT (
    norm_blacklist_id(r.source, r.channel_id) = ''
    AND (
        EXISTS (
            SELECT 1 FROM event_items ei
            JOIN events ev ON ev.memory_id=ei.event_id AND ev.status='active'
            JOIN json_each(CASE
                WHEN json_valid(ev.meta_json)
                 AND json_type(ev.meta_json, '$.consolidation.perspectives') = 'array'
                THEN json_extract(ev.meta_json, '$.consolidation.perspectives')
                ELSE '[]'
            END) p
            JOIN json_each(CASE
                WHEN p.type='object'
                 AND json_valid(p.value)
                 AND json_type(p.value, '$.item_ids') = 'array'
                THEN json_extract(p.value, '$.item_ids')
                ELSE '[]'
            END) pi
            JOIN channel_blacklist cb ON cb.source=json_extract(p.value, '$.source')
            WHERE ei.item_id=r.memory_id
              AND p.type='object'
              AND pi.value=r.memory_id
              AND (
                  (norm_blacklist_id(cb.source, coalesce(json_extract(p.value, '$.channel_id'), '')) != ''
                   AND norm_blacklist_id(cb.source, cb.channel_id) = norm_blacklist_id(cb.source, json_extract(p.value, '$.channel_id')))
                  OR (norm_blacklist_id(cb.source, coalesce(json_extract(p.value, '$.channel_id'), '')) = ''
                      AND norm_channel_name(cb.channel_name) != ''
                      AND norm_channel_name(cb.channel_name) = norm_channel_name(coalesce(json_extract(p.value, '$.channel_name'), '')))
              )
              AND NOT EXISTS (
                  SELECT 1 FROM event_items ei2
                  JOIN events ev2 ON ev2.memory_id=ei2.event_id AND ev2.status='active'
                  JOIN json_each(CASE
                      WHEN json_valid(ev2.sources)
                       AND json_type(ev2.sources) = 'array'
                      THEN ev2.sources
                      ELSE '[]'
                  END) s2
                  WHERE ei2.item_id=r.memory_id
                    AND s2.type='object'
                    AND json_extract(s2.value, '$.item_id') = r.memory_id
                    AND json_extract(s2.value, '$.source') = r.source
                    AND norm_blacklist_id(
                        coalesce(json_extract(s2.value, '$.source'), ''),
                        coalesce(json_extract(s2.value, '$.channel_id'), '')
                    ) != ''
              )
        )
        OR EXISTS (
            SELECT 1 FROM event_items ei
            JOIN events ev ON ev.memory_id=ei.event_id AND ev.status='active'
            JOIN json_each(CASE
                WHEN json_valid(ev.sources)
                 AND json_type(ev.sources) = 'array'
                THEN ev.sources
                ELSE '[]'
            END) s
            JOIN channel_blacklist cb ON cb.source=json_extract(s.value, '$.source')
            WHERE ei.item_id=r.memory_id
              AND s.type='object'
              AND (
                  json_extract(s.value, '$.item_id') = r.memory_id
                  OR (
                      coalesce(json_extract(s.value, '$.item_id'), '') = ''
                      AND json_extract(s.value, '$.source') = r.source
                      AND (
                          (
                              coalesce(json_extract(s.value, '$.url'), '') != ''
                              AND json_extract(s.value, '$.url') = r.url
                              AND (
                                  coalesce(json_extract(s.value, '$.timestamp'), '') = ''
                                  OR coalesce(r.timestamp, '') = ''
                                  OR json_extract(s.value, '$.timestamp') = r.timestamp
                              )
                          )
                          OR (
                              coalesce(json_extract(s.value, '$.url'), '') = ''
                              AND coalesce(r.url, '') = ''
                              AND coalesce(json_extract(s.value, '$.timestamp'), '') != ''
                              AND json_extract(s.value, '$.timestamp') = r.timestamp
                          )
                      )
                  )
              )
              AND (
                  (norm_blacklist_id(cb.source, coalesce(json_extract(s.value, '$.channel_id'), '')) != ''
                   AND norm_blacklist_id(cb.source, cb.channel_id) = norm_blacklist_id(cb.source, json_extract(s.value, '$.channel_id')))
                  OR (norm_blacklist_id(cb.source, coalesce(json_extract(s.value, '$.channel_id'), '')) = ''
                      AND norm_channel_name(cb.channel_name) != ''
                      AND norm_channel_name(cb.channel_name) = norm_channel_name(coalesce(json_extract(s.value, '$.channel_name'), '')))
              )
        )
    )
))"""


def collect_attribution_item_ids(
    items: Iterable[Mapping[str, object]] = (),
    sources: Iterable[Mapping[str, object]] = (),
    perspectives: Iterable[Mapping[str, object]] = (),
) -> list[str]:
    """Return deduplicated raw item IDs referenced across live items, sources, and perspectives."""
    ids: set[str] = set()
    for item in items:
        if isinstance(item, Mapping) and isinstance(mid := item.get("memory_id"), str) and mid:
            ids.add(mid)
    for src in sources:
        if isinstance(src, Mapping) and isinstance(iid := src.get("item_id") or src.get("memory_id"), str) and iid:
            ids.add(iid)
    for persp in perspectives:
        if isinstance(persp, Mapping):
            for iid in json_value(persp.get("item_ids"), []):
                if isinstance(iid, str) and iid:
                    ids.add(iid)
    return sorted(ids)


def blocked_channel_matcher(entries: Iterable[Mapping[str, object]]) -> Callable[[Mapping[str, object]], bool]:
    """Return a matcher blocking channels by normalized ID or legacy display name."""
    rows = list(entries)
    ids = {
        _blacklist_key(src, cid.strip())
        for entry in rows
        if isinstance(src := entry.get("source"), str) and isinstance(cid := entry.get("channel_id"), str) and cid.strip()
    }
    names = {
        (src, name)
        for entry in rows
        if isinstance(src := entry.get("source"), str) and (name := _norm_channel_name(entry.get("channel_name")))
    }

    def blocked(entry: Mapping[str, object]) -> bool:
        source = entry.get("source")
        if not isinstance(source, str):
            return False
        channel_id = entry.get("channel_id")
        if isinstance(channel_id, str) and channel_id.strip():
            return _blacklist_key(source, channel_id.strip()) in ids
        return (source, _norm_channel_name(entry.get("channel_name"))) in names

    return blocked


def filter_blocked_attribution(
    sources: Iterable[dict],
    items: Iterable[dict],
    perspectives: Iterable[dict],
    blocked: Callable[[Mapping[str, object]], bool],
    *,
    extra_blocked_item_ids: Iterable[str] = (),
    chat_channels: Iterable[dict] = (),
    saved_sources: Iterable[dict] = (),
) -> tuple[list[dict], list[dict], list[dict], list[dict], list[dict]]:
    """Filter blocked channels, linked items, and renamed-channel legacy snapshots."""
    raw_sources = [entry for entry in sources if isinstance(entry, dict)]
    raw_items = [entry for entry in items if isinstance(entry, dict)]
    raw_perspectives = [entry for entry in perspectives if isinstance(entry, dict)]
    raw_chat_channels = [entry for entry in chat_channels if isinstance(entry, dict)]
    raw_saved_sources = [entry for entry in saved_sources if isinstance(entry, dict)]
    blocked_item_ids = {
        iid for iid in extra_blocked_item_ids if isinstance(iid, str) and iid
    }
    blocked_url_ts: set[tuple[str, str, str]] = set()
    blocked_urls: set[tuple[str, str]] = set()
    blocked_urls_no_ts: set[tuple[str, str]] = set()
    active_url_ts: set[tuple[str, str, str]] = set()
    active_urls: set[tuple[str, str]] = set()
    direct_blocked_names: set[tuple[str, str]] = set()
    active_names: set[tuple[str, str]] = set()

    live_cids_by_item: dict[str, tuple[str, str]] = {}
    for entry in raw_perspectives:
        src = str(entry.get("source") or "").strip()
        cid = entry.get("channel_id")
        if src and isinstance(cid, str) and cid.strip():
            for iid in json_value(entry.get("item_ids"), []):
                if isinstance(iid, str) and iid:
                    live_cids_by_item[iid] = (src, cid.strip())
    for entry in raw_saved_sources:
        if isinstance(iid := entry.get("item_id") or entry.get("memory_id"), str) and iid:
            src = str(entry.get("source") or "").strip()
            cid = entry.get("channel_id")
            if src and isinstance(cid, str) and cid.strip():
                live_cids_by_item[iid] = (src, cid.strip())
    for entry in (*raw_items, *raw_sources):
        if isinstance(iid := entry.get("item_id") or entry.get("memory_id"), str) and iid:
            src = str(entry.get("source") or "").strip()
            cid = entry.get("channel_id")
            if src and isinstance(cid, str) and cid.strip():
                live_cids_by_item[iid] = (src, cid.strip())

    def _has_cid(entry: Mapping[str, object]) -> bool:
        return isinstance(cid := entry.get("channel_id"), str) and bool(cid.strip())

    def _entry_for_block_check(entry: Mapping[str, object]) -> Mapping[str, object]:
        if not _has_cid(entry) and isinstance(iid := entry.get("item_id") or entry.get("memory_id"), str) and iid in live_cids_by_item:
            live_src, live_cid = live_cids_by_item[iid]
            return {"source": live_src, "channel_id": live_cid, "channel_name": entry.get("channel_name")}
        return entry

    def _perspective_item_ids(entry: Mapping[str, object]) -> list[str]:
        return [iid for iid in json_value(entry.get("item_ids"), []) if isinstance(iid, str) and iid]

    def _perspective_direct_blocked(entry: Mapping[str, object], p_item_ids: list[str]) -> bool:
        if _has_cid(entry):
            return blocked(entry)
        if p_item_ids and all(iid in live_cids_by_item for iid in p_item_ids):
            return any(
                blocked({"source": live_cids_by_item[iid][0], "channel_id": live_cids_by_item[iid][1], "channel_name": entry.get("channel_name")})
                for iid in p_item_ids
            )
        return blocked(entry)

    for entry in (*raw_sources, *raw_items):
        if blocked(_entry_for_block_check(entry)) and isinstance(item_id := entry.get("item_id") or entry.get("memory_id"), str) and item_id:
            blocked_item_ids.add(item_id)
    for entry in raw_saved_sources:
        if not (isinstance(item_id := entry.get("item_id") or entry.get("memory_id"), str) and item_id):
            continue
        if item_id in live_cids_by_item:
            live_src, live_cid = live_cids_by_item[item_id]
            if blocked({"source": live_src, "channel_id": live_cid}):
                blocked_item_ids.add(item_id)
        elif blocked(entry):
            blocked_item_ids.add(item_id)
    for entry in raw_perspectives:
        p_item_ids = _perspective_item_ids(entry)
        if _perspective_direct_blocked(entry, p_item_ids):
            for iid in p_item_ids:
                if iid in live_cids_by_item:
                    live_src, live_cid = live_cids_by_item[iid]
                    if blocked({"source": live_src, "channel_id": live_cid}):
                        blocked_item_ids.add(iid)
                else:
                    blocked_item_ids.add(iid)

    for item in raw_items:
        src = str(item.get("source") or "").strip()
        url = str(item.get("url") or "").strip()
        ts = str(item.get("timestamp") or "").strip()
        item_id = item.get("memory_id")
        is_item_blocked = blocked(_entry_for_block_check(item)) or item_id in blocked_item_ids
        if is_item_blocked:
            if url:
                blocked_urls.add((src, url))
                if not ts:
                    blocked_urls_no_ts.add((src, url))
            if ts:
                blocked_url_ts.add((src, ts, url))
                if url:
                    blocked_url_ts.add((src, ts, ""))
            if src and (name := _norm_channel_name(item.get("channel_name"))):
                direct_blocked_names.add((src, name))
        elif _has_cid(item) or (isinstance(item_id, str) and item_id in live_cids_by_item):
            if url:
                active_urls.add((src, url))
            if ts:
                active_url_ts.add((src, ts, url))
                if url:
                    active_url_ts.add((src, ts, ""))
            if src and (name := _norm_channel_name(item.get("channel_name"))):
                active_names.add((src, name))

    for entry in raw_sources:
        item_id = entry.get("item_id") or entry.get("memory_id")
        is_src_blocked = blocked(_entry_for_block_check(entry)) or (isinstance(item_id, str) and item_id in blocked_item_ids)
        src = str(entry.get("source") or "").strip()
        url = str(entry.get("url") or "").strip()
        ts = str(entry.get("timestamp") or "").strip()
        name = _norm_channel_name(entry.get("channel_name"))
        if is_src_blocked:
            if url:
                blocked_urls.add((src, url))
                if not ts:
                    blocked_urls_no_ts.add((src, url))
            if ts:
                blocked_url_ts.add((src, ts, url))
                if url:
                    blocked_url_ts.add((src, ts, ""))
            if src and name:
                direct_blocked_names.add((src, name))
        elif _has_cid(entry) or (isinstance(item_id, str) and item_id in live_cids_by_item):
            if url:
                active_urls.add((src, url))
            if ts:
                active_url_ts.add((src, ts, url))
                if url:
                    active_url_ts.add((src, ts, ""))
            if src and name:
                active_names.add((src, name))

    for entry in (*raw_perspectives, *raw_chat_channels):
        src = str(entry.get("source") or "").strip()
        name = _norm_channel_name(entry.get("channel_name"))
        p_item_ids = _perspective_item_ids(entry)
        is_entry_blocked = _perspective_direct_blocked(entry, p_item_ids) or any(
            iid in blocked_item_ids for iid in p_item_ids
        )
        if src and name:
            if is_entry_blocked:
                direct_blocked_names.add((src, name))
            elif _has_cid(entry):
                active_names.add((src, name))

    def is_legacy_blocked(entry: Mapping[str, object]) -> bool:
        if _has_cid(entry):
            return False
        src = str(entry.get("source") or "").strip()
        url = str(entry.get("url") or "").strip()
        ts = str(entry.get("timestamp") or "").strip()
        if ts and url:
            return (
                ((src, ts, url) in blocked_url_ts and (src, ts, url) not in active_url_ts)
                or ((src, url) in blocked_urls_no_ts and (src, url) not in active_urls)
            )
        if url:
            return (src, url) in blocked_urls and (src, url) not in active_urls
        if ts:
            return (src, ts, "") in blocked_url_ts and (src, ts, "") not in active_url_ts
        return False

    blocked_entries: list[dict] = []

    def _record_former_names(entry: Mapping[str, object]) -> None:
        src = str(entry.get("source") or "").strip()
        raw_cid = entry.get("channel_id")
        cid = raw_cid.strip() if isinstance(raw_cid, str) else ""
        for fn in json_value(entry.get("former_names"), []):
            if isinstance(fn, str) and (norm_fn := _norm_channel_name(fn)) and src:
                direct_blocked_names.add((src, norm_fn))
                blocked_entries.append({"source": src, "channel_id": cid, "channel_name": fn})

    for entry in raw_saved_sources:
        item_id = entry.get("item_id") or entry.get("memory_id")
        has_live_cid = isinstance(item_id, str) and item_id in live_cids_by_item
        direct_blocked = (
            blocked({"source": live_cids_by_item[item_id][0], "channel_id": live_cids_by_item[item_id][1]})
            if has_live_cid else blocked(_entry_for_block_check(entry))
        )
        is_saved_blocked = (
            direct_blocked
            or (isinstance(item_id, str) and item_id in blocked_item_ids)
            or (not has_live_cid and is_legacy_blocked(entry))
        )
        if is_saved_blocked:
            blocked_entries.append(entry)
            _record_former_names(entry)
            src = str(entry.get("source") or "").strip()
            name = _norm_channel_name(entry.get("channel_name"))
            url = str(entry.get("url") or "").strip()
            ts = str(entry.get("timestamp") or "").strip()
            if url:
                blocked_urls.add((src, url))
                if not ts:
                    blocked_urls_no_ts.add((src, url))
            if ts:
                blocked_url_ts.add((src, ts, url))
                if url:
                    blocked_url_ts.add((src, ts, ""))
            if src and name:
                direct_blocked_names.add((src, name))

    blocked_name_aliases = direct_blocked_names - active_names
    for entry in raw_perspectives:
        if _has_cid(entry):
            continue
        src = str(entry.get("source") or "").strip()
        name = _norm_channel_name(entry.get("channel_name"))
        if src and name and (src, name) in blocked_name_aliases:
            for iid in _perspective_item_ids(entry):
                if iid not in live_cids_by_item:
                    blocked_item_ids.add(iid)
    legacy_blocked_names: set[tuple[str, str]] = set(blocked_name_aliases)
    eligible_items: list[dict] = []
    for item in raw_items:
        src = str(item.get("source") or "").strip()
        name = _norm_channel_name(item.get("channel_name"))
        item_id = item.get("memory_id")
        has_live_cid = isinstance(item_id, str) and item_id in live_cids_by_item
        is_item_blocked = blocked(_entry_for_block_check(item)) or item_id in blocked_item_ids
        if not is_item_blocked and not _has_cid(item) and not has_live_cid and (
            (src and name and (src, name) in blocked_name_aliases) or is_legacy_blocked(item)
        ):
            is_item_blocked = True
        if is_item_blocked:
            blocked_entries.append(item)
            _record_former_names(item)
            if isinstance(mid := item.get("memory_id"), str) and mid:
                blocked_item_ids.add(mid)
            if src and name:
                legacy_blocked_names.add((src, name))
        else:
            eligible_items.append(item)

    eligible_sources: list[dict] = []
    for entry in raw_sources:
        item_id = entry.get("item_id") or entry.get("memory_id")
        has_live_cid = isinstance(item_id, str) and item_id in live_cids_by_item
        is_src_blocked = blocked(_entry_for_block_check(entry)) or (isinstance(item_id, str) and item_id in blocked_item_ids)
        src = str(entry.get("source") or "").strip()
        name = _norm_channel_name(entry.get("channel_name"))
        if not is_src_blocked and not _has_cid(entry) and not has_live_cid and (
            (src and name and (src, name) in blocked_name_aliases) or is_legacy_blocked(entry)
        ):
            is_src_blocked = True
        if is_src_blocked:
            blocked_entries.append(entry)
            _record_former_names(entry)
            if src and name:
                legacy_blocked_names.add((src, name))
        else:
            eligible_sources.append(entry)
            if (_has_cid(entry) or has_live_cid) and src and name:
                active_names.add((src, name))
    legacy_blocked_names -= active_names

    def _entry_is_blocked(entry: Mapping[str, object]) -> bool:
        p_item_ids = _perspective_item_ids(entry)
        if _perspective_direct_blocked(entry, p_item_ids):
            return True
        if any(iid in blocked_item_ids for iid in p_item_ids):
            return True
        if not _has_cid(entry):
            if p_item_ids and all(iid in live_cids_by_item for iid in p_item_ids):
                return False
            src = str(entry.get("source") or "").strip()
            if src and (src, _norm_channel_name(entry.get("channel_name"))) in legacy_blocked_names:
                return True
        return False

    eligible_perspectives: list[dict] = []
    for entry in raw_perspectives:
        if _entry_is_blocked(entry):
            blocked_entries.append(entry)
            _record_former_names(entry)
        else:
            eligible_perspectives.append(entry)

    eligible_chat_channels: list[dict] = []
    for entry in raw_chat_channels:
        if _entry_is_blocked(entry):
            blocked_entries.append(entry)
            _record_former_names(entry)
        else:
            eligible_chat_channels.append(entry)

    return eligible_sources, eligible_items, eligible_perspectives, eligible_chat_channels, blocked_entries


_BILI_BVID_PATH_RE = re.compile(r"^/video/(BV[0-9A-Za-z]{10})(?:/|$)")


def _bilibili_bvid(url: object) -> str:
    if not isinstance(url, str) or not (raw := url.strip()):
        return ""
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return ""
    host = (parsed.hostname or "").casefold().rstrip(".")
    if not (host == "bilibili.com" or host.endswith(".bilibili.com")):
        return ""
    match = _BILI_BVID_PATH_RE.match(parsed.path)
    return match.group(1) if match else ""


def _tg_url_channel_id(url: object) -> str:
    if not isinstance(url, str) or not (raw := url.strip()):
        return ""
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return ""
    if parsed.scheme.casefold() not in ("http", "https"):
        return ""
    host = (parsed.hostname or "").casefold().rstrip(".").removeprefix("www.")
    if host not in {"t.me", "telegram.me"}:
        return ""
    parts = [p for p in parsed.path.strip("/").split("/") if p]
    if not parts:
        return ""
    if parts[0].casefold() == "s" and len(parts) >= 2:
        parts = parts[1:]
    head = parts[0].casefold()
    if head == "c" and len(parts) >= 2 and parts[1].isascii() and parts[1].isdigit():
        return _norm_tg_channel_id(f"https://t.me/c/{parts[1]}")
    if head.startswith("+") or head in _TG_RESERVED_PATHS:
        return ""
    if len(parts) == 1 or all(p.isascii() and p.isdigit() for p in parts[1:]):
        return _norm_tg_channel_id(parts[0])
    return ""


def canonical_probe_url(url: object) -> str:
    if not isinstance(url, str) or not (raw := url.strip()):
        return ""
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return ""
    scheme = parsed.scheme.casefold()
    if scheme not in ("http", "https") or not parsed.hostname:
        return raw
    netloc = parsed.netloc.casefold()
    host = (parsed.hostname or "").casefold().rstrip(".").removeprefix("www.")
    path = parsed.path.rstrip("/")
    is_tg = host in {"t.me", "telegram.me"}
    if is_tg:
        scheme = "https"
        netloc = "t.me"
        parts = [p for p in path.split("/") if p]
        if parts and parts[0].casefold() == "s" and len(parts) >= 2:
            parts = parts[1:]
        if parts:
            parts[0] = parts[0].casefold()
            path = "/" + "/".join(parts)
        else:
            path = ""
    query_items = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.casefold() not in _PROBE_TRACKING_PARAMS
        and not k.casefold().startswith("utm_")
        and not (is_tg and k.casefold() in _TG_VIEW_PARAMS)
    ]
    return urlunsplit((scheme, netloc, path, urlencode(sorted(query_items)), ""))


_SAFE_ASCII_PATH_TAIL = re.compile(r"^[A-Za-z0-9._-]+$")


def _url_filter_sql(urls: Sequence[str]) -> tuple[str, list[str]]:
    clauses: list[str] = []
    params: list[str] = []
    for raw_url in urls:
        if bvid := _bilibili_bvid(raw_url):
            clauses.append("instr(lower(r.url), ?) > 0")
            params.append(bvid.lower())
            continue
        nu = canonical_probe_url(raw_url) or raw_url
        try:
            parsed = urlsplit(nu)
        except ValueError:
            return "1=1", []
        host = (parsed.hostname or "").lower().rstrip(".").removeprefix("www.")
        if not host or not host.isascii():
            return "1=1", []
        parts = [p for p in parsed.path.split("/") if p]
        tail_clause = ""
        if parts and _SAFE_ASCII_PATH_TAIL.fullmatch(parts[-1]):
            tail_clause = " AND instr(lower(r.url), ?) > 0"
            tail_param = f"/{parts[-1].lower()}"
        else:
            tail_param = ""
        if host in {"t.me", "telegram.me"}:
            clauses.append(
                f"((instr(lower(r.url), 't.me/') > 0 OR instr(lower(r.url), 'telegram.me/') > 0){tail_clause})"
            )
            if tail_param:
                params.append(tail_param)
        else:
            clauses.append(f"(instr(lower(r.url), ?) > 0{tail_clause})")
            params.append(host)
            if tail_param:
                params.append(tail_param)
    return "(" + " OR ".join(clauses) + ")" if clauses else "0", params


def blocked_raw_probe_urls_for_conn(conn: sqlite3.Connection, urls: Iterable[str]) -> tuple[set[str], set[str]]:
    """Return blocked canonical/raw probe URLs and blocked Bilibili BVIDs without full-table UDF scans."""
    candidates = list(dict.fromkeys(u.strip() for u in urls if isinstance(u, str) and u.strip()))
    if not candidates:
        return set(), set()
    bl_rows = [
        {"source": row["source"], "channel_id": row["channel_id"], "channel_name": row["channel_name"]}
        for row in conn.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
    ]
    if not bl_rows:
        return set(), set()
    blocked = blocked_channel_matcher(bl_rows)
    direct_blocked: set[str] = set()
    remaining: list[str] = []
    for u in candidates:
        if (tg_cid := _tg_url_channel_id(u)) and blocked({"source": "tg_group", "channel_id": tg_cid}):
            direct_blocked.add(u)
            if nu := canonical_probe_url(u):
                direct_blocked.add(nu)
        else:
            remaining.append(u)
    if not remaining:
        return direct_blocked, set()

    suspect_pairs = [
        (row["source"], row["channel_id"])
        for row in conn.execute("SELECT DISTINCT source, channel_id FROM raw_items")
        if (
            (row["channel_id"].strip() and blocked({"source": row["source"], "channel_id": row["channel_id"]}))
            or not row["channel_id"].strip()
        )
    ]
    if not suspect_pairs:
        return direct_blocked, set()

    rem_norms = {nu: u for u in remaining if (nu := canonical_probe_url(u))}
    rem_bvids = {b: u for u in remaining if (b := _bilibili_bvid(u))}
    hit_norms: set[str] = set()
    hit_bvids: set[str] = set()
    hit_candidates: list[str] = []
    for batch_start in range(0, len(remaining), 40):
        batch = remaining[batch_start:batch_start + 40]
        url_sql, url_params = _url_filter_sql(batch)
        for src, cid in suspect_pairs:
            sql = (
                "SELECT r.memory_id, r.source, r.channel_id, r.url "
                "FROM raw_items r "
                f"WHERE r.source = ? AND r.channel_id = ? AND r.status = 'active' AND r.url != '' AND {url_sql}"
            )
            for row in conn.execute(sql, (src, cid, *url_params)):
                r_url = row["url"]
                nu = canonical_probe_url(r_url)
                bvid = _bilibili_bvid(r_url) if row["source"] == "bilibili" else ""
                match_norm = nu if (nu and nu in rem_norms) else ""
                match_bvid = bvid if (bvid and bvid in rem_bvids) else ""
                if not match_norm and not match_bvid:
                    continue
                if not cid.strip():
                    is_blocked_blank = conn.execute(
                        f"SELECT 1 FROM raw_items r WHERE r.memory_id = ? AND NOT ({UNBLOCKED_RAW_OR_SAVED_SQL})",
                        (row["memory_id"],),
                    ).fetchone() is not None
                    if not is_blocked_blank:
                        continue
                if match_norm:
                    hit_norms.add(match_norm)
                    hit_candidates.append(rem_norms[match_norm])
                if match_bvid:
                    hit_bvids.add(match_bvid)
                    hit_candidates.append(rem_bvids[match_bvid])

    if not hit_norms and not hit_bvids:
        return direct_blocked, set()

    allowed_norms: set[str] = set()
    allowed_bvids: set[str] = set()
    unique_hit_candidates = list(dict.fromkeys(hit_candidates))
    for batch_start in range(0, len(unique_hit_candidates), 40):
        batch = unique_hit_candidates[batch_start:batch_start + 40]
        hit_sql, hit_params = _url_filter_sql(batch)
        sql = (
            "SELECT r.memory_id, r.source, r.url "
            "FROM raw_items r "
            f"WHERE r.status = 'active' AND r.url != '' AND {hit_sql}"
        )
        for row in conn.execute(sql, hit_params):
            r_url = row["url"]
            nu = canonical_probe_url(r_url)
            bvid = _bilibili_bvid(r_url) if row["source"] == "bilibili" else ""
            if not ((nu and nu in hit_norms) or (bvid and bvid in hit_bvids)):
                continue
            is_allowed = conn.execute(
                f"SELECT 1 FROM raw_items r WHERE r.memory_id = ? AND {UNBLOCKED_RAW_OR_SAVED_SQL}",
                (row["memory_id"],),
            ).fetchone() is not None
            if is_allowed:
                if nu and nu in hit_norms:
                    allowed_norms.add(nu)
                if bvid and bvid in hit_bvids:
                    allowed_bvids.add(bvid)

    return direct_blocked | (hit_norms - allowed_norms), (hit_bvids - allowed_bvids)


def filter_blocked_probe(
    probe: Mapping[str, object],
    blocked: Callable[[Mapping[str, object]], bool],
    *,
    extra_blocked_urls: Iterable[str] = (),
) -> dict:
    """Strip blocked chat evidence from a stored probe payload without mutating non-chat results."""
    raw_highlights = json_value(probe.get("chat_highlights"), [])
    if not isinstance(raw_highlights, list):
        return dict(probe)
    kept_highlights: list[dict] = []
    dropped_highlights: list[dict] = []
    dropped_highlight_urls: set[str] = set()
    kept_highlight_urls: set[str] = set()
    for item in raw_highlights:
        if not isinstance(item, dict):
            continue
        contributors = [c for c in json_value(item.get("contributors"), []) if isinstance(c, dict)]
        url_str = item.get("url").strip() if isinstance(item.get("url"), str) else ""
        norm_url = canonical_probe_url(url_str)
        if blocked(item) or any(blocked(c) for c in contributors):
            dropped_highlights.append(item)
            if url_str:
                dropped_highlight_urls.add(url_str)
            if norm_url:
                dropped_highlight_urls.add(norm_url)
        else:
            kept_highlights.append(item)
            if url_str:
                kept_highlight_urls.add(url_str)
            if norm_url:
                kept_highlight_urls.add(norm_url)

    raw_findings = json_value(probe.get("findings"), [])
    raw_finding_sources = probe.get("finding_sources")
    has_finding_sources = isinstance(raw_findings, list) and isinstance(raw_finding_sources, list) and len(raw_finding_sources) == len(raw_findings)
    blocked_finding_idx: set[int] = set()
    blocked_bili_urls: set[str] = set()
    if has_finding_sources:
        for idx, fs in enumerate(raw_finding_sources):
            if not isinstance(fs, dict):
                continue
            fs_contributors = [c for c in json_value(fs.get("contributors"), []) if isinstance(c, dict)]
            if blocked(fs) or any(blocked(c) for c in fs_contributors):
                blocked_finding_idx.add(idx)
                if str(fs.get("source") or "").strip().casefold() == "bilibili":
                    if isinstance(u := fs.get("url"), str) and u.strip():
                        blocked_bili_urls.add(u.strip())
                        if nu := canonical_probe_url(u):
                            blocked_bili_urls.add(nu)

    raw_archive_sources = json_value(probe.get("archive_sources"), [])
    kept_archive_sources: list[dict] = []
    dropped_archive_urls: set[str] = set()
    kept_archive_urls: set[str] = set()
    dropped_archive = False
    has_archive_sources = isinstance(probe.get("archive_sources"), list)
    if has_archive_sources and isinstance(raw_archive_sources, list):
        for entry in raw_archive_sources:
            if not isinstance(entry, dict):
                continue
            url_str = entry.get("url").strip() if isinstance(entry.get("url"), str) else ""
            norm_url = canonical_probe_url(url_str)
            if blocked(entry):
                dropped_archive = True
                if url_str:
                    dropped_archive_urls.add(url_str)
                if norm_url:
                    dropped_archive_urls.add(norm_url)
                continue
            if url_str:
                kept_archive_urls.add(url_str)
            if norm_url:
                kept_archive_urls.add(norm_url)
            kept_archive_sources.append(entry)

    raw_web_sources = json_value(probe.get("web_sources"), [])
    kept_web_sources: list[dict] = []
    dropped_bilibili_urls: set[str] = set(blocked_bili_urls)
    dropped_non_bili_web_urls: set[str] = set()
    seed_extra_urls: set[str] = set()
    for raw_u in extra_blocked_urls:
        if isinstance(raw_u, str) and (clean_u := raw_u.strip()):
            seed_extra_urls.add(clean_u)
            if norm_u := canonical_probe_url(clean_u):
                seed_extra_urls.add(norm_u)
    for container in (raw_web_sources, raw_findings):
        if isinstance(container, list):
            for entry in container:
                if (
                    isinstance(entry, dict)
                    and isinstance(raw_u := entry.get("url"), str)
                    and (clean_u := raw_u.strip())
                    and (tg_cid := _tg_url_channel_id(clean_u))
                    and blocked({"source": "tg_group", "channel_id": tg_cid})
                ):
                    seed_extra_urls.add(clean_u)
                    if norm_u := canonical_probe_url(clean_u):
                        seed_extra_urls.add(norm_u)
    blocked_web_urls: set[str] = blocked_bili_urls | dropped_archive_urls | (dropped_highlight_urls - kept_highlight_urls) | seed_extra_urls
    blocked_bvids: set[str] = {bvid for u in blocked_web_urls if (bvid := _bilibili_bvid(u))}
    kept_bilibili_count = 0
    kept_non_bili_web_count = 0
    dropped_bilibili = False
    dropped_non_bili_web = False
    if isinstance(raw_web_sources, list):
        bili_blocked_idx: set[int] = set()
        for idx, entry in enumerate(raw_web_sources):
            if not isinstance(entry, dict):
                continue
            provider = str(entry.get("provider") or "").strip().casefold()
            cid = entry.get("channel_id")
            url_str = entry.get("url").strip() if isinstance(entry.get("url"), str) else ""
            norm_url = canonical_probe_url(url_str)
            bvid = _bilibili_bvid(url_str)
            if (provider == "bilibili" or bvid) and (
                (isinstance(cid, str) and cid.strip() and blocked({"source": "bilibili", "channel_id": cid.strip()}))
                or (url_str and (url_str in blocked_web_urls or norm_url in blocked_web_urls))
                or (bvid and bvid in blocked_bvids)
            ):
                bili_blocked_idx.add(idx)
                if url_str:
                    blocked_web_urls.add(url_str)
                    if provider == "bilibili":
                        dropped_bilibili_urls.add(url_str)
                if norm_url:
                    blocked_web_urls.add(norm_url)
                    if provider == "bilibili":
                        dropped_bilibili_urls.add(norm_url)
                if bvid:
                    blocked_bvids.add(bvid)
        for idx, entry in enumerate(raw_web_sources):
            if not isinstance(entry, dict):
                continue
            provider = str(entry.get("provider") or "").strip().casefold()
            url_str = entry.get("url").strip() if isinstance(entry.get("url"), str) else ""
            norm_url = canonical_probe_url(url_str)
            bvid = _bilibili_bvid(url_str)
            if (
                idx in bili_blocked_idx
                or (url_str and (url_str in blocked_web_urls or norm_url in blocked_web_urls))
                or (bvid and bvid in blocked_bvids)
            ):
                if provider == "bilibili":
                    dropped_bilibili = True
                    if url_str:
                        dropped_bilibili_urls.add(url_str)
                    if norm_url:
                        dropped_bilibili_urls.add(norm_url)
                else:
                    dropped_non_bili_web = True
                    if url_str:
                        dropped_non_bili_web_urls.add(url_str)
                    if norm_url:
                        dropped_non_bili_web_urls.add(norm_url)
                if bvid:
                    blocked_bvids.add(bvid)
                continue
            if provider == "bilibili":
                kept_bilibili_count += 1
            else:
                kept_non_bili_web_count += 1
            kept_web_sources.append(entry)

    if (
        not dropped_highlights
        and not blocked_finding_idx
        and not dropped_bilibili
        and not dropped_non_bili_web
        and not dropped_archive
        and not seed_extra_urls
    ):
        return dict(probe)

    updated = dict(probe)
    updated["chat_highlights"] = kept_highlights
    if dropped_bilibili or dropped_non_bili_web:
        updated["web_sources"] = kept_web_sources
    if dropped_archive:
        updated["archive_sources"] = kept_archive_sources
    raw_counts = json_value(probe.get("counts"), {})
    counts = dict(raw_counts) if isinstance(raw_counts, dict) else {}
    if dropped_highlights:
        counts["local_chat"] = len(kept_highlights)
    if dropped_bilibili:
        counts["bilibili"] = kept_bilibili_count
    if dropped_non_bili_web:
        counts["web"] = kept_non_bili_web_count
    if dropped_archive:
        counts["local_archive"] = len(kept_archive_sources)
    updated["counts"] = counts

    dropped_labels: set[str] = set()
    kept_labels: set[str] = set()
    dropped_urls: set[str] = dropped_bilibili_urls | dropped_archive_urls | dropped_non_bili_web_urls | seed_extra_urls
    kept_urls: set[str] = set(kept_archive_urls)
    dropped_snippets: list[str] = []
    kept_snippets: list[str] = []
    for item in dropped_highlights:
        for key in ("source", "channel_name"):
            if norm := _norm_channel_name(item.get(key)):
                dropped_labels.add(norm)
        if isinstance(url := item.get("url"), str) and url.strip():
            dropped_urls.add(url.strip())
            if nu := canonical_probe_url(url):
                dropped_urls.add(nu)
        if isinstance(snip := item.get("snippet"), str) and snip.strip():
            dropped_snippets.append(snip)
    for item in kept_highlights:
        for key in ("source", "channel_name"):
            if norm := _norm_channel_name(item.get(key)):
                kept_labels.add(norm)
        if isinstance(url := item.get("url"), str) and url.strip():
            kept_urls.add(url.strip())
            if nu := canonical_probe_url(url):
                kept_urls.add(nu)
        if isinstance(snip := item.get("snippet"), str) and snip.strip():
            kept_snippets.append(snip)
    for entry in kept_web_sources:
        if isinstance(url := entry.get("url"), str) and url.strip():
            kept_urls.add(url.strip())
            if nu := canonical_probe_url(url):
                kept_urls.add(nu)
    blocked_finding_labels = dropped_labels - kept_labels
    blocked_finding_urls = dropped_urls - kept_urls
    kept_bvids = {bvid for u in kept_urls if (bvid := _bilibili_bvid(u))}
    blocked_finding_bvids = (blocked_bvids | {bvid for u in blocked_finding_urls if (bvid := _bilibili_bvid(u))}) - kept_bvids

    if isinstance(raw_findings, list):
        kept_findings = []
        kept_sources = [] if has_finding_sources else None
        for idx, finding in enumerate(raw_findings):
            if not isinstance(finding, dict):
                continue
            if idx in blocked_finding_idx:
                continue
            f_url = str(finding.get("url") or "").strip()
            f_norm = canonical_probe_url(f_url)
            f_bvid = _bilibili_bvid(f_url)
            if (
                (f_url and (f_url in blocked_finding_urls or f_norm in blocked_finding_urls))
                or (f_bvid and f_bvid in blocked_finding_bvids)
            ):
                continue
            if dropped_bilibili and finding.get("kind") in ("bilibili", "bilibili_search") and not kept_bilibili_count:
                continue
            if dropped_archive and finding.get("kind") == "local_archive" and not kept_archive_sources:
                continue
            if finding.get("kind") == "local_chat" and dropped_highlights:
                if not kept_highlights:
                    continue
                f_src = _norm_channel_name(finding.get("source"))
                f_claim = str(finding.get("claim") or "").strip()
                if f_src and f_src in blocked_finding_labels:
                    continue
                if f_claim and any(f_claim in s for s in dropped_snippets) and not any(f_claim in s for s in kept_snippets):
                    continue
            kept_findings.append(finding)
            if kept_sources is not None:
                kept_sources.append(raw_finding_sources[idx])
        updated["findings"] = kept_findings
        if kept_sources is not None:
            updated["finding_sources"] = kept_sources

    if (
        not dropped_highlights
        and not blocked_finding_idx
        and not dropped_bilibili
        and not dropped_non_bili_web
        and not dropped_archive
        and (not isinstance(raw_findings, list) or len(updated.get("findings", [])) == len(raw_findings))
    ):
        return dict(probe)

    local_chat = counts.get("local_chat", 0) or 0
    local_archive = counts.get("local_archive", 0) or 0
    bilibili = counts.get("bilibili", 0) or 0
    web = counts.get("web", 0) or 0
    if any(isinstance(v, int) and v > 0 for v in (local_chat, local_archive, bilibili, web)):
        updated["summary"] = (
            f"本次补查找到群聊线索 {local_chat} 条、本地存档 {local_archive} 条、"
            f"B 站视频 {bilibili} 条、网页 {web} 条。"
        )
    else:
        updated["summary"] = "本次补查未找到可补充的证据。"
    return updated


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


def _merge_former_names(saved_names: object, *extra_names: object, current_name: object = "") -> list[str]:
    current_norm = _norm_channel_name(current_name)
    seen: set[str] = set()
    names: list[str] = []
    for name in (*(saved_names if isinstance(saved_names, list) else ()), *extra_names):
        if isinstance(name, str) and (cleaned := name.strip()):
            norm = _norm_channel_name(cleaned)
            if norm and norm != current_norm and norm not in seen:
                seen.add(norm)
                names.append(cleaned)
    return names


def event_sources(saved: object, items: list[dict]) -> list[dict]:
    def source_key(source: dict, keys: tuple[str, ...]) -> tuple[str | None, ...]:
        fields = (source.get(key) for key in keys)
        return tuple(value if isinstance(value, str) else None for value in fields)

    legacy_fields = ("source", "channel_name", "timestamp", "url")
    saved_entries = [entry for entry in json_value(saved, []) if isinstance(entry, dict)]
    remaining = {item["memory_id"]: _item_source(item) for item in items}
    live_names_by_cid: dict[tuple[str, str], str] = {}
    for row in remaining.values():
        src = str(row.get("source") or "").strip()
        cid = row.get("channel_id")
        if src and isinstance(cid, str) and cid.strip():
            live_names_by_cid[(src, cid.strip())] = _norm_channel_name(row.get("channel_name"))

    extra_former_by_cid: dict[tuple[str, str], list[str]] = {}
    for entry in saved_entries:
        src = str(entry.get("source") or "").strip()
        raw_cid = entry.get("channel_id")
        cid = raw_cid.strip() if isinstance(raw_cid, str) else ""
        if src and cid and (src, cid) in live_names_by_cid:
            for prev in _merge_former_names(
                entry.get("former_names"),
                entry.get("channel_name"),
                current_name=live_names_by_cid[(src, cid)],
            ):
                bucket = extra_former_by_cid.setdefault((src, cid), [])
                if _norm_channel_name(prev) not in {_norm_channel_name(x) for x in bucket}:
                    bucket.append(prev)

    legacy: dict[tuple[str | None, ...], list[dict]] = {}
    for row in remaining.values():
        legacy.setdefault(source_key(row, legacy_fields), []).append(row)
    sources = []
    seen: set[str | tuple[str | None, ...]] = set()
    for source in saved_entries:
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
        live = remaining.pop(item_id, None) if isinstance(item_id, str) else None
        merged = {**source, **live} if live else dict(source)
        if live:
            src = str(merged.get("source") or "").strip()
            raw_cid = merged.get("channel_id")
            cid = raw_cid.strip() if isinstance(raw_cid, str) else ""
            former = _merge_former_names(
                source.get("former_names"),
                source.get("channel_name"),
                *extra_former_by_cid.get((src, cid), ()),
                current_name=live.get("channel_name"),
            )
            if former:
                merged["former_names"] = former
            else:
                merged.pop("former_names", None)
        sources.append(merged)
    for row in remaining.values():
        src = str(row.get("source") or "").strip()
        raw_cid = row.get("channel_id")
        cid = raw_cid.strip() if isinstance(raw_cid, str) else ""
        if src and cid and (former := extra_former_by_cid.get((src, cid))):
            cleaned = _merge_former_names(former, current_name=row.get("channel_name"))
            if cleaned:
                row = {**row, "former_names": cleaned}
        sources.append(row)
    return sources


def source_channels(sources: Iterable[dict], *, use_channel_names: bool = True) -> dict[str, set[str]]:
    entries = [
        entry for entry in sources
        if isinstance(entry, dict) and isinstance(entry.get("source"), str) and entry["source"]
    ]
    identified_items: dict[tuple[str, str], str] = {}
    for entry in entries:
        channel = entry.get("channel_id")
        if not (isinstance(channel, str) and channel.strip()):
            continue
        source = entry["source"]
        _, norm_cid = _blacklist_key(source, channel)
        if isinstance(iid := entry.get("item_id") or entry.get("memory_id"), str) and iid:
            identified_items[(source, iid)] = norm_cid
        for pid in json_value(entry.get("item_ids"), []):
            if isinstance(pid, str) and pid:
                identified_items[(source, pid)] = norm_cid

    channels: dict[str, set[str]] = {}
    identified_names: set[tuple[str, str]] = set()
    legacy_names: set[tuple[str, str]] = set()
    for entry in entries:
        source = entry["source"]
        identifiers = channels.setdefault(source, set())
        channel = entry.get("channel_id")
        name = entry.get("channel_name") if use_channel_names else None
        name = " ".join(unicodedata.normalize("NFKC", name).casefold().split()) if isinstance(name, str) else ""
        if isinstance(channel, str) and channel.strip():
            _, norm_cid = _blacklist_key(source, channel)
            if name:
                identified_names.add((source, name))
            identifiers.add(norm_cid)
            continue
        matched_cids = {
            identified_items[(source, pid)]
            for pid in (
                *([entry.get("item_id") or entry.get("memory_id")] if isinstance(entry.get("item_id") or entry.get("memory_id"), str) else ()),
                *(pid for pid in json_value(entry.get("item_ids"), []) if isinstance(pid, str)),
            )
            if pid and (source, pid) in identified_items
        }
        if matched_cids:
            identifiers.update(matched_cids)
            if name:
                identified_names.add((source, name))
            continue
        if name:
            legacy_names.add((source, name))
            continue
        identifiers.add("")
    # A name-only snapshot adds a channel only when no ID identifies that name on this source.
    for source, name in legacy_names - identified_names:
        channels[source].add(name)
    return channels


def event_corroboration(sources: Iterable[dict], base_score: float) -> tuple[float, dict]:
    channels = source_channels(sources)
    distinct_channels = sum(map(len, channels.values()))
    distinct_sources = len(channels)
    if distinct_sources >= 2:
        bonus = round(min(0.06, 0.03 * (distinct_sources - 1)), 4)
    elif distinct_channels >= 2 and set(channels) != {"tg_group"}:
        bonus = 0.01
    else:
        bonus = 0.0
    return min(0.98, round(base_score + bonus, 4)), {
        "base_score": base_score,
        "corroboration_bonus": bonus,
        "distinct_channels": distinct_channels,
        "distinct_sources": distinct_sources,
    }


def _refresh_event_corroboration(
    meta: dict,
    sources: list[dict],
    score: float,
    base_score: object,
    *,
    blocked_channels: Callable[[Mapping[str, object]], bool] | None = None,
    items: Iterable[dict] = (),
    saved_sources: Iterable[dict] = (),
) -> float:
    consolidation = meta.get("consolidation")
    if not isinstance(consolidation, dict):
        return score
    if type(base_score) not in (int, float) or not 0 <= base_score <= 1:
        base_score = score
    if not 0 <= base_score <= 1:
        return score
    raw_perspectives = [
        entry for entry in json_value(consolidation.get("perspectives"), [])
        if isinstance(entry, dict)
    ]
    raw_chat_channels = [
        entry for entry in json_value(meta.get("chat_channels"), [])
        if isinstance(entry, dict)
    ]
    if blocked_channels is not None:
        eligible_sources, _, eligible_perspectives, eligible_chats, _ = filter_blocked_attribution(
            sources, items, raw_perspectives, blocked_channels,
            chat_channels=raw_chat_channels, saved_sources=saved_sources,
        )
    else:
        eligible_sources = sources
        eligible_perspectives = raw_perspectives
        eligible_chats = raw_chat_channels
    attributed_perspectives = [
        entry for entry in eligible_perspectives
        if isinstance(entry.get("source"), str) and entry.get("source")
    ]
    attributed_chats = [
        entry for entry in eligible_chats
        if isinstance(entry.get("source"), str) and entry.get("source")
    ]
    score, patch = event_corroboration([*eligible_sources, *attributed_perspectives, *attributed_chats], base_score)
    meta["consolidation"] = {**consolidation, **patch}
    return score


def _norm_tier_id(source: object, cid: object) -> str:
    if not isinstance(cid, str):
        return ""
    cleaned = cid.strip()
    if source == "tg_group":
        return _norm_tg_channel_id(cleaned)
    return cleaned


def has_attributable_survival(
    sources: Iterable[dict],
    items: Iterable[dict],
    perspectives: Iterable[dict] = (),
    chat_channels: Iterable[dict] = (),
) -> bool:
    """Return True when at least one surviving item or attributed channel entry remains."""
    if any(True for _ in items):
        return True
    return any(
        isinstance(entry, Mapping) and isinstance(src := entry.get("source"), str) and bool(src.strip())
        for entry in (*sources, *perspectives, *chat_channels)
    )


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
        db.create_function(
            "norm_blacklist_id",
            2,
            lambda src, cid: _blacklist_key(src, cid)[1] if isinstance(src, str) and isinstance(cid, str) else "",
            deterministic=True,
        )
        db.create_function("norm_channel_name", 1, _norm_channel_name, deterministic=True)
        db.create_function("norm_tier_id", 2, _norm_tier_id, deterministic=True)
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
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            for item, ocr in items:
                if blocked({"source": item.source, "channel_id": item.channel_id, "channel_name": item.channel_name}):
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
        unblocked_table_sql = UNBLOCKED_RAW_SQL.replace("r.", "raw_items.")
        identity = (source, channel_id, message_id)
        with self.connect() as db:
            if merge_images:
                if not db.in_transaction:
                    db.execute("BEGIN IMMEDIATE")
                stored = db.execute(f"""
                    SELECT ocr_text,media_json,extra_json FROM raw_items
                    WHERE source=? AND channel_id=? AND message_id=? AND status IS NOT 'pruned' AND {unblocked_table_sql}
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
                WHERE source=? AND channel_id=? AND message_id=? AND status IS NOT 'pruned' AND {unblocked_table_sql} AND ({changed})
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
        tiers: dict[tuple[str, str], str] = {}
        for row in self.list_channel_tiers():
            src = row["source"]
            if selected is not None and src not in selected:
                continue
            key = (src, _norm_tier_id(src, row["channel_id"]))
            if row["tier"] == "high" or key not in tiers:
                tiers[key] = row["tier"]
        return tiers

    def set_channel_tier(self, source: str, channel_id: str, tier: str, channel_name: str = "") -> dict:
        if source not in CHANNEL_TIER_SOURCES or tier not in ("high", "normal"):
            raise ValueError("无效的群聊来源或价值等级。")
        channel_id = channel_id.strip()
        if not channel_id or channel_id == OFFLINE_SYNC_CHANNEL_ID:
            raise ValueError("需要有效的群聊 ID。")
        with self.connect() as db:
            existing_name = ""
            if not channel_name.strip():
                if source == "tg_group":
                    row = db.execute(
                        "SELECT channel_name FROM channel_tiers WHERE source=? AND norm_tier_id(source, channel_id)=norm_tier_id(source, ?) AND channel_name != '' LIMIT 1",
                        (source, channel_id),
                    ).fetchone()
                else:
                    row = db.execute(
                        "SELECT channel_name FROM channel_tiers WHERE source=? AND channel_id=? AND channel_name != '' LIMIT 1",
                        (source, channel_id),
                    ).fetchone()
                if row is not None:
                    existing_name = row["channel_name"]
            if source == "tg_group":
                db.execute(
                    "DELETE FROM channel_tiers WHERE source=? AND norm_tier_id(source, channel_id)=norm_tier_id(source, ?) AND channel_id != ?",
                    (source, channel_id, channel_id),
                )
            return dict(db.execute("""
                INSERT INTO channel_tiers(source, channel_id, channel_name, tier, updated_at)
                VALUES (?1, ?2, coalesce(nullif(?3,''), nullif(?6,''),
                    (SELECT nullif(channel_name,'') FROM channel_tiers WHERE source=?1 AND channel_id=?2),
                    (SELECT nullif(channel_name,'') FROM channel_watermarks WHERE source=?1 AND channel_id=?2), ?2), ?4, ?5)
                ON CONFLICT(source,channel_id) DO UPDATE SET
                    channel_name=excluded.channel_name, tier=excluded.tier, updated_at=excluded.updated_at
                RETURNING *
                """, (source, channel_id, channel_name.strip(), tier, now(), existing_name)).fetchone())

    def recent_channel_activity(self, since: str, until: str) -> list[dict]:
        return self.rows(f"""
            WITH recent_items AS (
                SELECT r.source, r.channel_id, r.channel_name, r.timestamp AS last_active_at,
                    count(*) OVER (PARTITION BY r.source, r.channel_id) AS recent_7d_count,
                    row_number() OVER (PARTITION BY r.source, r.channel_id
                        ORDER BY r.timestamp DESC, r.memory_id) AS recency
                FROM raw_items r WHERE r.status='active' AND r.timestamp BETWEEN ?1 AND ?2
                    AND r.source IN (SELECT value FROM json_each(?3)) AND r.channel_id != ?4
                    AND {UNBLOCKED_RAW_SQL}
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
        if source not in ("xiaohongshu", "tg_group"):
            return [channel_id]
        key = _blacklist_key(source, channel_id)
        return [row["channel_id"] for row in db.execute("""
            SELECT channel_id FROM channel_blacklist WHERE source=? ORDER BY created_at DESC, channel_id
            """, (source,)) if _blacklist_key(source, row["channel_id"]) == key]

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
                if len(matches) > 1:
                    db.executemany(
                        "DELETE FROM channel_blacklist WHERE source=? AND channel_id=?",
                        ((source, dup) for dup in matches[1:]),
                    )
            if not cleaned_name:
                existing = db.execute(
                    "SELECT channel_name FROM channel_watermarks WHERE source=? AND norm_blacklist_id(source, channel_id)=norm_blacklist_id(?, ?) AND channel_name != '' LIMIT 1",
                    (source, source, cleaned_id),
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
    def _active_event_items(db: sqlite3.Connection, event_id: str) -> list[dict]:
        return [dict(row) for row in db.execute("""
            SELECT r.memory_id,r.source,r.channel_id,r.channel_name,r.author,r.timestamp,r.url
            FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
            WHERE ei.event_id=? AND r.status='active'
            ORDER BY r.timestamp DESC,r.memory_id
            """, (event_id,))]

    @staticmethod
    def _active_event_sources(db: sqlite3.Connection, event_id: str, preferred: str | list[dict],
                              *, retain_snapshots: bool = False,
                              rows: Sequence[dict] | None = None) -> list[dict]:
        active_rows = list(Database._active_event_items(db, event_id) if rows is None else rows)
        sources = event_sources(preferred, active_rows)
        if not retain_snapshots:
            active_ids = {row["memory_id"] for row in active_rows}
            sources = [source for source in sources if source.get("item_id") in active_ids]
        return sources

    @staticmethod
    def _preserve_saved_channel_ids(sources: list[dict], saved_sources: Iterable[dict]) -> list[dict]:
        saved_cids: dict[tuple[str, str], str] = {}
        saved_by_url_ts: dict[tuple[str, str, str], set[str]] = {}
        saved_by_url: dict[tuple[str, str], set[str]] = {}
        saved_by_ts: dict[tuple[str, str], set[str]] = {}
        saved_by_name_ts: dict[tuple[str, str, str], set[str]] = {}
        for entry in saved_sources:
            if not isinstance(entry, dict):
                continue
            src = entry.get("source")
            cid = entry.get("channel_id")
            if not (isinstance(src, str) and src and isinstance(cid, str) and cid.strip()):
                continue
            clean_cid = cid.strip()
            iid = entry.get("item_id") or entry.get("memory_id")
            if isinstance(iid, str) and iid:
                saved_cids[(src, iid)] = clean_cid
                continue
            url = str(entry.get("url") or "").strip()
            ts = str(entry.get("timestamp") or "").strip()
            if url and ts:
                saved_by_url_ts.setdefault((src, url, ts), set()).add(clean_cid)
            if url:
                saved_by_url.setdefault((src, url), set()).add(clean_cid)
            elif ts:
                saved_by_ts.setdefault((src, ts), set()).add(clean_cid)
                if norm_name := _norm_channel_name(entry.get("channel_name")):
                    saved_by_name_ts.setdefault((src, norm_name, ts), set()).add(clean_cid)
        if not (saved_cids or saved_by_url_ts or saved_by_url or saved_by_ts or saved_by_name_ts):
            return sources
        blank_url_ts: dict[tuple[str, str, str], int] = {}
        blank_url: dict[tuple[str, str], int] = {}
        blank_ts: dict[tuple[str, str], int] = {}
        blank_name_ts: dict[tuple[str, str, str], int] = {}
        for entry in sources:
            src = entry.get("source")
            if not (isinstance(src, str) and src):
                continue
            url = str(entry.get("url") or "").strip()
            ts = str(entry.get("timestamp") or "").strip()
            if url and ts:
                blank_url_ts[(src, url, ts)] = blank_url_ts.get((src, url, ts), 0) + 1
            if url:
                blank_url[(src, url)] = blank_url.get((src, url), 0) + 1
            elif ts:
                blank_ts[(src, ts)] = blank_ts.get((src, ts), 0) + 1
                if norm_name := _norm_channel_name(entry.get("channel_name")):
                    blank_name_ts[(src, norm_name, ts)] = blank_name_ts.get((src, norm_name, ts), 0) + 1
        preserved: list[dict] = []
        for entry in sources:
            cid = entry.get("channel_id")
            if isinstance(cid, str) and cid.strip():
                preserved.append(entry)
                continue
            src = entry.get("source")
            iid = entry.get("item_id")
            recovered = ""
            if isinstance(src, str) and src:
                if isinstance(iid, str) and (src, iid) in saved_cids:
                    recovered = saved_cids[(src, iid)]
                else:
                    url = str(entry.get("url") or "").strip()
                    ts = str(entry.get("timestamp") or "").strip()
                    if url and ts and blank_url_ts.get((src, url, ts), 0) == 1 and len(matches := saved_by_url_ts.get((src, url, ts), set())) == 1:
                        recovered = next(iter(matches))
                    elif url and blank_url.get((src, url), 0) == 1 and len(matches := saved_by_url.get((src, url), set())) == 1:
                        recovered = next(iter(matches))
                    elif not url and ts and blank_ts.get((src, ts), 0) == 1 and len(matches := saved_by_ts.get((src, ts), set())) == 1:
                        recovered = next(iter(matches))
                    elif not url and ts and (norm_name := _norm_channel_name(entry.get("channel_name"))) and blank_name_ts.get((src, norm_name, ts), 0) == 1 and len(matches := saved_by_name_ts.get((src, norm_name, ts), set())) == 1:
                        recovered = next(iter(matches))
            preserved.append({**entry, "channel_id": recovered} if recovered else entry)
        return preserved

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
            saved_sources = json_value(event["sources"], [])
            active_rows = self._active_event_items(db, event_id)
            sources = self._preserve_saved_channel_ids(
                self._active_event_sources(
                    db, event_id, event["sources"], retain_snapshots=True, rows=active_rows,
                ),
                saved_sources,
            )
            meta = json_value(event["meta_json"], {})
            base_score = json_value(meta.get("consolidation"), {}).get("base_score")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            score = _refresh_event_corroboration(
                meta, sources, event["score"], base_score, blocked_channels=blocked,
                items=active_rows, saved_sources=saved_sources,
            )
            db.execute("UPDATE events SET sources=?,score=?,meta_json=? WHERE memory_id=?",
                       (json.dumps(sources, ensure_ascii=False), score, json.dumps(meta, ensure_ascii=False), event_id))

    def _update_event(self, db: sqlite3.Connection, event: sqlite3.Row, title: str, summary: str,
                      score: float, items: list[dict], key_points: Sequence[str], meta: dict | None) -> None:
        event_id = event["memory_id"]
        self._insert_event_items(db, event_id, dict.fromkeys(item["memory_id"] for item in items))
        previous_meta = json_value(event["meta_json"], {})
        merged_meta = deep_merge_meta(previous_meta, meta)
        saved_sources = json_value(event["sources"], [])
        preferred = [_item_source(item) for item in items]
        retain_snapshots = isinstance(previous_meta.get("consolidation"), dict)
        if retain_snapshots:
            preferred = saved_sources + preferred
        active_rows = self._active_event_items(db, event_id)
        sources = self._preserve_saved_channel_ids(
            self._active_event_sources(
                db, event_id, preferred, retain_snapshots=retain_snapshots, rows=active_rows,
            ),
            saved_sources,
        )
        base_score = json_value((meta or {}).get("consolidation"), {}).get("base_score")
        blocked = blocked_channel_matcher(
            {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
            for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
        )
        score = _refresh_event_corroboration(
            merged_meta, sources, score, base_score, blocked_channels=blocked,
            items=active_rows, saved_sources=json_value(event["sources"], []),
        )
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
            merged_chats: dict[tuple[str, str, str], dict] = {}
            saw_chat_channels = False
            for meta in (*absorbed_meta, json_value(canonical["meta_json"], {}), meta_patch):
                if isinstance(meta, dict) and "story_link" in meta:
                    # The topic ID, slug, and story context describe the same link.
                    merged_meta.pop("story_link", None)
                if isinstance(meta, dict) and isinstance(raw_chats := meta.get("chat_channels"), list):
                    saw_chat_channels = True
                    for ch in raw_chats:
                        if not isinstance(ch, dict):
                            continue
                        src = str(ch.get("source") or "").strip()
                        cid = str(ch.get("channel_id") or "").strip()
                        cname = str(ch.get("channel_name") or "").strip()
                        if not src or (not cid and not cname):
                            continue
                        ckey = (src, _blacklist_key(src, cid)[1] if cid else "", "" if cid else _norm_channel_name(cname))
                        if ckey not in merged_chats:
                            merged_chats[ckey] = {**ch, "source": src, "channel_id": cid, "channel_name": cname}
                        else:
                            if not merged_chats[ckey].get("channel_name") and cname:
                                merged_chats[ckey]["channel_name"] = cname
                            if ch.get("tier") == "high":
                                merged_chats[ckey]["tier"] = "high"
                merged_meta = deep_merge_meta(merged_meta, meta)
            if saw_chat_channels:
                merged_meta["chat_channels"] = list(merged_chats.values())

            sources = self._preserve_saved_channel_ids(
                self._active_event_sources(db, canonical_id, preferred, retain_snapshots=True),
                preferred,
            )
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
        from .pipeline.consolidate import extract_consolidation_blocks, prune_blocked_consolidation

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
            saved_sources = json_value(event["sources"], [])
            sources = event_sources(saved_sources, items)
            meta = json_value(event.get("meta_json"), {})
            raw_perspectives = extract_consolidation_blocks(meta)["perspectives"]
            raw_chat_channels = [entry for entry in json_value(meta.get("chat_channels"), []) if isinstance(entry, dict)]
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            eligible_sources, eligible_items, eligible_perspectives, eligible_chat_channels, blocked_entries = filter_blocked_attribution(
                sources, items, raw_perspectives, blocked, chat_channels=raw_chat_channels, saved_sources=saved_sources,
            )
            if (sources or items or raw_perspectives or raw_chat_channels) and not has_attributable_survival(
                eligible_sources, eligible_items, eligible_perspectives, eligible_chat_channels,
            ):
                return None
            eligible_sources = self._preserve_saved_channel_ids(eligible_sources, saved_sources)
            meta_updated = False
            if isinstance(meta.get("story_link"), dict):
                sanitized_link = self._sanitize_story_link(db, meta["story_link"], blocked)
                if sanitized_link != meta["story_link"]:
                    meta = {**meta, "story_link": sanitized_link}
                    meta_updated = True
            if raw_chat_channels and len(eligible_chat_channels) != len(raw_chat_channels):
                meta = {**meta, "chat_channels": eligible_chat_channels}
                meta_updated = True
            if blocked_entries:
                item_ids = collect_attribution_item_ids(items, sources, raw_perspectives)
                deduped_item_ids = {
                    r["item_id"]
                    for r in db.execute(
                        "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
                        (json.dumps(item_ids),),
                    )
                } if item_ids else set()
                consolidation_copy = dict(json_value(meta.get("consolidation"), {}))
                if raw_perspectives:
                    consolidation_copy["perspectives"] = eligible_perspectives
                if consolidation_copy:
                    meta = prune_blocked_consolidation(
                        {**meta, "consolidation": consolidation_copy},
                        blocked_entries,
                        [*eligible_sources, *eligible_items, *eligible_perspectives, *eligible_chat_channels],
                        deduped_item_ids=deduped_item_ids,
                    )
                meta_updated = True
            if isinstance(meta.get("probe"), dict):
                extra_blocked = self._blocked_raw_probe_urls(db, meta["probe"])
                filtered_probe = filter_blocked_probe(meta["probe"], blocked, extra_blocked_urls=extra_blocked)
                if filtered_probe != meta["probe"]:
                    meta = {**meta, "probe": filtered_probe}
                    meta_updated = True
            consolidation = json_value(meta.get("consolidation"), {})
            base_score = consolidation.get("base_score") if isinstance(consolidation, dict) else None
            if type(base_score) in (int, float) and 0 <= base_score <= 1:
                attributed_perspectives = [
                    p for p in eligible_perspectives if isinstance(p.get("source"), str) and p.get("source")
                ]
                attributed_chats = [
                    c for c in eligible_chat_channels if isinstance(c.get("source"), str) and c.get("source")
                ]
                recomputed, patch = event_corroboration(
                    [*eligible_sources, *attributed_perspectives, *attributed_chats], float(base_score),
                )
                updated_consolidation = {**consolidation, **patch}
                if event["score"] != recomputed or updated_consolidation != consolidation:
                    meta_updated = True
                meta = {**meta, "consolidation": updated_consolidation}
                event["score"] = recomputed
            if meta_updated:
                event["meta_json"] = json.dumps(meta, ensure_ascii=False)
            profiles = self._event_source_profiles(db, eligible_sources)
        blocks = extract_consolidation_blocks(meta)
        event.update(
            sources=eligible_sources, key_points=json_value(event["key_points"], []), meta=meta, items=eligible_items,
            perspectives=blocks["perspectives"], verification=blocks["verification"],
            comparison=blocks["comparison"], story_link=json_value(meta.get("story_link"), {}) or None,
            source_profiles=profiles,
        )
        return event

    @staticmethod
    def _blocked_raw_probe_urls(db: sqlite3.Connection, probe: Mapping[str, object]) -> set[str]:
        candidates: list[str] = []
        for entry in json_value(probe.get("web_sources"), []):
            if isinstance(entry, dict) and isinstance(u := entry.get("url"), str) and u.strip():
                candidates.append(u.strip())
        for finding in json_value(probe.get("findings"), []):
            if isinstance(finding, dict) and isinstance(u := finding.get("url"), str) and u.strip():
                candidates.append(u.strip())
        if not candidates:
            return set()
        blocked_out, target_bvids = blocked_raw_probe_urls_for_conn(db, candidates)
        if target_bvids:
            for u in candidates:
                if _bilibili_bvid(u) in target_bvids:
                    blocked_out.add(u)
        return blocked_out

    def blocked_raw_probe_urls(self, probe: Mapping[str, object]) -> set[str]:
        with self.connect() as db:
            return self._blocked_raw_probe_urls(db, probe)

    def event_ids_with_blocked_attribution(self, event_ids: Iterable[str]) -> set[str]:
        from .pipeline.consolidate import extract_consolidation_blocks

        ids = [eid for eid in dict.fromkeys(event_ids) if isinstance(eid, str) and eid]
        if not ids:
            return set()
        with self.connect() as db:
            if db.execute("SELECT 1 FROM channel_blacklist LIMIT 1").fetchone() is None:
                return set()
            if not db.in_transaction:
                db.execute("BEGIN")
            events_rows = [
                dict(row) for row in db.execute(
                    "SELECT memory_id, sources, meta_json FROM events WHERE memory_id IN (SELECT value FROM json_each(?)) AND status='active'",
                    (json.dumps(ids),),
                )
            ]
            if not events_rows:
                return set()
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            items_map = self._event_items(db, [row["memory_id"] for row in events_rows], full=False)
            tainted: set[str] = set()
            for row in events_rows:
                eid = row["memory_id"]
                ev_items = items_map.get(eid, [])
                saved_sources = json_value(row["sources"], [])
                meta = json_value(row["meta_json"], {})
                persps = extract_consolidation_blocks(meta)["perspectives"]
                chats = [e for e in json_value(meta.get("chat_channels"), []) if isinstance(e, dict)]
                _, _, _, _, blk = filter_blocked_attribution(
                    event_sources(saved_sources, ev_items), ev_items, persps, blocked,
                    chat_channels=chats, saved_sources=saved_sources,
                )
                if blk:
                    tainted.add(eid)
            return tainted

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

    def _surviving_event_ids(
        self,
        db: sqlite3.Connection,
        event_ids: Sequence[str],
        blocked: Callable[[Mapping[str, object]], bool],
        *,
        exclude_email_a: bool = False,
    ) -> dict[str, tuple[str, bool]]:
        """Map input IDs to (canonical_active_id, is_eligible_under_blacklist)."""
        from .pipeline.consolidate import extract_consolidation_blocks

        cleaned = [eid for eid in dict.fromkeys(event_ids) if isinstance(eid, str) and eid]
        if not cleaned:
            return {}
        resolved_rows = db.execute(
            _CANONICAL_EVENT_SOURCES + "SELECT * FROM canonical_sources",
            (json.dumps(cleaned),),
        ).fetchall()
        resolved = {row["source_id"]: row["event_id"] for row in resolved_rows}
        target_ids = sorted(set(resolved.values()))
        if not target_ids:
            return {}
        email_guard = (
            " AND coalesce(json_extract(CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.email.category'), '') != 'A'"
            if exclude_email_a else ""
        )
        event_rows = {
            row["memory_id"]: dict(row)
            for row in db.execute(
                f"SELECT memory_id, sources, meta_json FROM events WHERE status='active' AND memory_id IN (SELECT value FROM json_each(?)){email_guard}",
                (json.dumps(target_ids),),
            )
        }
        items_by_event = self._event_items(db, list(event_rows), full=False)
        eligible_targets: set[str] = set()
        for eid, row in event_rows.items():
            saved_sources = json_value(row["sources"], [])
            items = items_by_event.get(eid, [])
            sources = event_sources(saved_sources, items)
            meta = json_value(row["meta_json"], {})
            raw_persp = extract_consolidation_blocks(meta)["perspectives"]
            raw_chats = [e for e in json_value(meta.get("chat_channels"), []) if isinstance(e, dict)]
            elig_src, elig_items, elig_persp, elig_chats, _ = filter_blocked_attribution(
                sources, items, raw_persp, blocked, chat_channels=raw_chats, saved_sources=saved_sources,
            )
            if not (sources or items or raw_persp or raw_chats) or has_attributable_survival(
                elig_src, elig_items, elig_persp, elig_chats,
            ):
                eligible_targets.add(eid)
        return {sid: (cid, cid in eligible_targets) for sid, cid in resolved.items()}

    def _sanitize_story_link(
        self,
        db: sqlite3.Connection,
        story_link: object,
        blocked: Callable[[Mapping[str, object]], bool],
    ) -> object:
        if not isinstance(story_link, dict) or not story_link:
            return story_link
        raw_rids = story_link.get("related_event_ids")
        if not isinstance(raw_rids, list) or not raw_rids:
            return story_link
        clean_rids = [rid for rid in raw_rids if isinstance(rid, str) and rid]
        if not clean_rids:
            return {**story_link, "related_event_ids": [], "prev_context": "", "shift": ""}
        dedup_rids = list(dict.fromkeys(clean_rids))
        known_ids = {
            row["memory_id"]
            for row in db.execute(
                "SELECT memory_id FROM events WHERE memory_id IN (SELECT value FROM json_each(?))",
                (json.dumps(clean_rids),),
            )
        }
        state = self._surviving_event_ids(db, clean_rids, blocked)
        live_rids = list(dict.fromkeys(
            entry[0]
            if (entry := state.get(rid)) is not None and entry[1]
            else rid
            for rid in clean_rids
            if (rid not in known_ids and not _UUID_RE.match(rid))
            or ((entry := state.get(rid)) is not None and entry[1])
        ))
        if live_rids != dedup_rids or live_rids != raw_rids:
            updated = {**story_link, "related_event_ids": live_rids}
            if live_rids != dedup_rids:
                updated["prev_context"] = ""
                updated["shift"] = ""
            return updated
        return story_link

    def sanitize_story_link(self, story_link: object) -> object:
        if not isinstance(story_link, dict) or not story_link.get("related_event_ids"):
            return story_link
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            return self._sanitize_story_link(db, story_link, blocked)

    def filter_eligible_event_ids(self, event_ids: Sequence[str]) -> list[str]:
        if not event_ids:
            return []
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            state = self._surviving_event_ids(db, event_ids, blocked, exclude_email_a=True)
            return list(dict.fromkeys(
                canonical
                for eid in event_ids
                if (entry := state.get(eid)) is not None and entry[1]
                for canonical in (entry[0],)
            ))

    def get_topic_events(self, topic_id: str, *, slug: str | None = None, source_ids: Sequence[str] = (),
                         limit: int = 30) -> list[dict]:
        from .pipeline.consolidate import extract_consolidation_blocks

        if limit <= 0:
            return []
        source_json = json.dumps(list(source_ids))
        page_size = max(limit, 100)
        cursor_ts = ""
        cursor_id = ""
        results: list[dict] = []
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            while len(results) < limit:
                page = [
                    dict(row)
                    for row in db.execute(_CANONICAL_EVENT_SOURCES + """,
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
                        ) AND (? = '' OR created_at < ? OR (created_at = ? AND memory_id > ?))
                        ORDER BY created_at DESC, memory_id LIMIT ?
                        """, (source_json, topic_id, slug or None, cursor_ts, cursor_ts, cursor_ts, cursor_id, page_size))
                ]
                if not page:
                    break
                items_by_event = self._event_items(db, [row["memory_id"] for row in page], full=False)
                for row in page:
                    saved_sources = json_value(row["sources"], [])
                    items = items_by_event.get(row["memory_id"], [])
                    sources = event_sources(saved_sources, items)
                    meta = json_value(row.pop("meta"), {})
                    raw_persp = extract_consolidation_blocks(meta)["perspectives"]
                    raw_chats = [e for e in json_value(meta.get("chat_channels"), []) if isinstance(e, dict)]
                    elig_src, elig_items, elig_persp, elig_chats, _ = filter_blocked_attribution(
                        sources, items, raw_persp, blocked, chat_channels=raw_chats, saved_sources=saved_sources,
                    )
                    if (sources or items or raw_persp or raw_chats) and not has_attributable_survival(
                        elig_src, elig_items, elig_persp, elig_chats,
                    ):
                        continue
                    consolidation = json_value(meta.get("consolidation"), {})
                    base_score = consolidation.get("base_score") if isinstance(consolidation, dict) else None
                    if type(base_score) in (int, float) and 0 <= base_score <= 1:
                        attr_persp = [e for e in elig_persp if isinstance(e.get("source"), str) and e.get("source")]
                        attr_chats = [e for e in elig_chats if isinstance(e.get("source"), str) and e.get("source")]
                        score, _ = event_corroboration([*elig_src, *attr_persp, *attr_chats], float(base_score))
                        row["score"] = score
                    story_link = self._sanitize_story_link(db, json_value(meta.get("story_link"), {}) or None, blocked)
                    row.update(sources=elig_src, story_link=story_link)
                    results.append(row)
                    if len(results) >= limit:
                        break
                if len(page) < page_size:
                    break
                cursor_ts = page[-1]["created_at"]
                cursor_id = page[-1]["memory_id"]
        return results

    def get_undercurrent_guidance(self) -> str:
        row = self.rows("SELECT value FROM job_state WHERE name='undercurrent.user_rules'")
        return str(row[0]["value"]) if row else ""

    def save_undercurrent_guidance(self, text: str) -> str:
        cleaned = (text or "").strip()[:2000]
        with self.transaction(), self.connect() as db:
            db.execute(
                "INSERT INTO job_state(name, value) VALUES ('undercurrent.user_rules', ?) "
                "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
                (cleaned,),
            )
        return cleaned

    def save_undercurrent_feedback(self, finding_id: str, actor: str, vote: int, note: str = "") -> dict | None:
        stamp = now()
        day = stamp[:10]
        trimmed_note = (note or "").strip()[:500]
        with self.transaction(), self.connect() as db:
            finding = db.execute(
                "SELECT memory_id, source, channel_id, created_at FROM undercurrent_findings WHERE memory_id=? AND status='active'",
                (finding_id,),
            ).fetchone()
            if finding is None:
                return None
            prev = db.execute(
                "SELECT vote FROM undercurrent_feedbacks WHERE finding_id=? AND actor=? AND status='active'",
                (finding_id, actor),
            ).fetchone()
            prev_vote = int(prev["vote"]) if prev else 0
            fb_id = stable_id("ucfb", finding_id, actor)
            db.execute("""
                INSERT INTO undercurrent_feedbacks(memory_id, finding_id, actor, vote, note, created_at, status)
                VALUES (?, ?, ?, ?, ?, ?, 'active')
                ON CONFLICT(finding_id, actor) DO UPDATE SET
                    vote=excluded.vote, note=excluded.note, created_at=excluded.created_at, status='active'
            """, (fb_id, finding_id, actor, vote, trimmed_note, stamp))

            if prev_vote != vote:
                delta_up = (1 if vote == 1 else 0) - (1 if prev_vote == 1 else 0)
                delta_down = (1 if vote == -1 else 0) - (1 if prev_vote == -1 else 0)
                stat_day = (finding["created_at"] or day)[:10]
                db.execute("""
                    INSERT INTO undercurrent_group_stats(source, channel_id, day, user_up, user_down)
                    VALUES (?, ?, ?, MAX(0, ?), MAX(0, ?))
                    ON CONFLICT(source, channel_id, day) DO UPDATE SET
                        user_up=MAX(0, undercurrent_group_stats.user_up + ?),
                        user_down=MAX(0, undercurrent_group_stats.user_down + ?)
                """, (finding["source"], finding["channel_id"], stat_day, delta_up, delta_down, delta_up, delta_down))
            return {"memory_id": fb_id, "finding_id": finding_id, "vote": vote, "note": trimmed_note}

    def list_undercurrent_feedback_examples(self, *, limit: int = 24) -> list[dict]:
        capped = max(1, min(int(limit), 100))
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            rows = [
                dict(row)
                for row in db.execute("""
                    SELECT uf.finding_id, uf.vote, uf.note, uf.created_at,
                           f.label, f.source, f.channel_id, f.channel_name, f.key_claim
                    FROM undercurrent_feedbacks uf
                    JOIN undercurrent_findings f ON f.memory_id = uf.finding_id
                    WHERE uf.status='active' AND f.status='active'
                      AND EXISTS (
                          SELECT 1 FROM undercurrent_finding_items fi
                          JOIN raw_items r ON r.memory_id = fi.item_id
                          WHERE fi.finding_id = f.memory_id AND r.status='active'
                      )
                    ORDER BY uf.created_at DESC
                    LIMIT ?
                """, (min(capped * 3, 300),))
            ]
        results = []
        for row in rows:
            if blocked({
                "source": row["source"], "channel_id": row["channel_id"], "channel_name": row["channel_name"],
            }):
                continue
            results.append(row)
            if len(results) >= capped:
                break
        return results

    def record_undercurrent_deliveries(self, report_id: str, finding_ids: Sequence[str], *,
                                       delivered_at: str | None = None) -> None:
        ids = [fid for fid in finding_ids if fid]
        if not ids:
            return
        stamp = delivered_at or now()
        with self.transaction(), self.connect() as db:
            db.execute("DELETE FROM undercurrent_deliveries WHERE report_id=?", (report_id,))
            db.executemany(
                "INSERT OR REPLACE INTO undercurrent_deliveries(report_id, finding_id, delivered_at) VALUES (?,?,?)",
                ((report_id, fid, stamp) for fid in ids),
            )

    def list_undercurrent_findings(self, actor: str, *, limit: int = 40,
                                   include_suppressed: bool = False) -> list[dict]:
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            status_sql = "" if include_suppressed else "AND uf.status='active'"
            rows = [dict(row) for row in db.execute(f"""
                SELECT uf.*, fb.vote, coalesce(fb.note, '') AS note,
                       (SELECT MAX(d.report_id) FROM undercurrent_deliveries d WHERE d.finding_id=uf.memory_id) AS report_id,
                       (SELECT COUNT(*) FROM undercurrent_finding_items fi
                        JOIN raw_items r ON r.memory_id=fi.item_id
                        WHERE fi.finding_id=uf.memory_id AND r.status='active') AS active_item_count
                FROM undercurrent_findings uf
                LEFT JOIN undercurrent_feedbacks fb ON fb.finding_id=uf.memory_id AND fb.actor=? AND fb.status='active'
                WHERE EXISTS (
                    SELECT 1 FROM undercurrent_finding_items fi
                    JOIN raw_items r ON r.memory_id=fi.item_id
                    WHERE fi.finding_id=uf.memory_id AND r.status='active'
                ) {status_sql}
                ORDER BY uf.created_at DESC, uf.rank_score DESC
                LIMIT ?
            """, (actor, max(1, min(int(limit) * 2, 200))))]

            results = []
            for row in rows:
                if not row["report_id"] and blocked({
                    "source": row["source"], "channel_id": row["channel_id"], "channel_name": row["channel_name"],
                }):
                    continue
                row["features"] = json_value(row.pop("features_json", "{}"), {})
                row["source_label"] = source_display_label(row["source"])
                results.append(row)
                if len(results) >= limit:
                    break
            return results

    def get_undercurrent_finding_detail(self, finding_id: str, actor: str) -> dict | None:
        with self.connect() as db:
            if not db.in_transaction:
                db.execute("BEGIN")
            row = db.execute("""
                SELECT uf.*, fb.vote, coalesce(fb.note, '') AS note,
                       (SELECT MAX(d.report_id) FROM undercurrent_deliveries d WHERE d.finding_id=uf.memory_id) AS report_id
                FROM undercurrent_findings uf
                LEFT JOIN undercurrent_feedbacks fb ON fb.finding_id=uf.memory_id AND fb.actor=? AND fb.status='active'
                WHERE uf.memory_id=? AND uf.status='active'
            """, (actor, finding_id)).fetchone()
            if row is None:
                return None
            finding = dict(row)
            blocked = blocked_channel_matcher(
                {"source": r["source"], "channel_id": r["channel_id"], "channel_name": r["channel_name"]}
                for r in db.execute("SELECT source, channel_id, channel_name FROM channel_blacklist")
            )
            if not finding["report_id"] and blocked({
                "source": finding["source"], "channel_id": finding["channel_id"], "channel_name": finding["channel_name"],
            }):
                return None
            raw_rows = [dict(r) for r in db.execute("""
                SELECT r.memory_id,r.source,r.channel_id,r.channel_name,r.message_id,
                       r.author,r.timestamp,r.content,r.url,r.ocr_text,r.highlighted,r.media_json,r.extra_json
                FROM undercurrent_finding_items fi
                JOIN raw_items r ON r.memory_id=fi.item_id
                WHERE fi.finding_id=? AND r.status='active'
                ORDER BY r.timestamp DESC, r.memory_id
            """, (finding_id,))]
            if not raw_rows:
                return None
            media_ids = sorted({
                ref["media_id"]
                for item in raw_rows
                for ref in json_value(item.get("media_json"), [])
                if isinstance(ref, dict) and isinstance(ref.get("media_id"), str)
            })
            assets = {}
            for start in range(0, len(media_ids), 500):
                batch = tuple(media_ids[start:start + 500])
                marks = ",".join("?" for _ in batch)
                for asset in db.execute(f"""
                    SELECT media_id,role,caption,ocr_text,vision_text,width,height FROM media_assets
                    WHERE media_id IN ({marks})
                """, batch):
                    assets[asset["media_id"]] = {**asset, "proxy_url": f"/api/media/{asset['media_id']}"}
            items = []
            for item in raw_rows:
                images = []
                for ref in json_value(item.pop("media_json"), []):
                    if isinstance(ref, dict) and (asset := assets.get(ref.get("media_id"))):
                        images.append({**asset, "role": ref.get("role") or asset["role"],
                                       "caption": ref.get("caption") or asset["caption"]})
                item.update(
                    images=images,
                    extra=json_value(item.pop("extra_json"), {}),
                    source_label=source_display_label(item["source"]),
                    content=clean_lines(strip_media_player_noise(strip_source_prefix(item["content"]))),
                )
                items.append(item)
            finding["features"] = json_value(finding.pop("features_json", "{}"), {})
            finding["source_label"] = source_display_label(finding["source"])
            finding["items"] = items
            return finding
