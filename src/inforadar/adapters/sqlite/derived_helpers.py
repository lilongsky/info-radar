"""Helpers, row mappers, chunking, and SQL constants for SqliteDerivedStore."""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Iterator, Sequence
from typing import TypeVar

from inforadar.contracts.artifact import ArtifactScope, Segment
from inforadar.contracts.intent import IntentMatch
from inforadar.contracts.observation import Observation

_T = TypeVar("_T")
_FTS_TOKEN_RE = re.compile(r"[0-9A-Za-z_\u3400-\u4dbf\u4e00-\u9fff]+")
SQL_IN_CHUNK_SIZE = 500

SQL_UPSERT_SEGMENT = """
INSERT INTO segment(
    segment_id, artifact_a, artifact_uid, source, channel,
    scope, posted_ms, text, speaker_roles, span_start, span_end, digest
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(segment_id) DO UPDATE SET
    artifact_a = excluded.artifact_a,
    artifact_uid = excluded.artifact_uid,
    source = excluded.source,
    channel = excluded.channel,
    scope = excluded.scope,
    posted_ms = excluded.posted_ms,
    text = excluded.text,
    speaker_roles = excluded.speaker_roles,
    span_start = excluded.span_start,
    span_end = excluded.span_end,
    digest = excluded.digest;
"""

SQL_UPSERT_OBSERVATION = """
INSERT INTO observation(
    obs_id, segment_id, segment_digest, cache_key,
    reader_model, prompt_ver, glossary_ver,
    payload, has_alert, has_rumor, created_ms
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(obs_id) DO UPDATE SET
    payload = excluded.payload,
    has_alert = excluded.has_alert,
    has_rumor = excluded.has_rumor,
    created_ms = excluded.created_ms;
"""

SQL_UPSERT_MATCH = """
INSERT INTO observation_match(
    match_id, segment_id, obs_id, intent_i, target, kind,
    matched, score, payload, created_ms
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(match_id) DO UPDATE SET
    matched = excluded.matched,
    score = excluded.score,
    payload = excluded.payload,
    created_ms = excluded.created_ms;
"""

SQL_UPSERT_TOPIC_MEMBER = """
INSERT INTO topic_member(tid, segment_id, obs_id, assigned_ms)
VALUES (?, ?, ?, ?)
ON CONFLICT(tid, segment_id) DO UPDATE SET
    obs_id = excluded.obs_id,
    assigned_ms = excluded.assigned_ms;
"""

SQL_INSERT_FTS = "INSERT INTO fts_doc(doc_id, artifact_a, created_ms, tokens) VALUES (?, ?, ?, ?);"


def chunked(items: Sequence[_T], size: int = SQL_IN_CHUNK_SIZE) -> Iterator[Sequence[_T]]:
    """Yield slices of at most `size` items to stay under SQLite's 999-param limit."""
    step = max(1, int(size))
    for i in range(0, len(items), step):
        yield items[i : i + step]


def row_to_segment(row: sqlite3.Row) -> Segment:
    roles = tuple(str(x) for x in json.loads(row["speaker_roles"]))
    return Segment(
        segment_id=str(row["segment_id"]),
        artifact_a=int(row["artifact_a"]),
        artifact_uid=str(row["artifact_uid"]),
        source=str(row["source"]),
        channel=str(row["channel"]),
        scope=ArtifactScope(str(row["scope"])),
        posted_ms=int(row["posted_ms"]) if row["posted_ms"] is not None else None,
        text=str(row["text"]),
        speaker_roles=roles,
        span_start=int(row["span_start"]),
        span_end=int(row["span_end"]),
        digest=str(row["digest"]),
    )


def format_fts_query(tokenized_query: str) -> str:
    terms = list(dict.fromkeys(_FTS_TOKEN_RE.findall(tokenized_query)))
    if not terms:
        return ""
    return " OR ".join(f'"{t}"' for t in terms)


def observation_to_params(obs: Observation) -> tuple[object, ...]:
    has_alert = 1 if (obs.alert is not None and obs.alert.triggered) else 0
    has_rumor = 1 if (obs.rumor is not None and obs.rumor.is_rumor) else 0
    return (
        obs.obs_id,
        obs.segment_id,
        obs.segment_digest,
        obs.cache_key,
        obs.reader_model,
        obs.prompt_ver,
        obs.glossary_ver,
        obs.model_dump_json(),
        has_alert,
        has_rumor,
        obs.created_ms,
    )


def match_to_params(match: IntentMatch) -> tuple[object, ...]:
    return (
        match.match_id,
        match.segment_id,
        match.obs_id,
        match.intent_i,
        match.target,
        match.kind.value,
        1 if match.matched else 0,
        match.score,
        match.model_dump_json(),
        match.created_ms,
    )


def query_matches_for_target(
    conn: sqlite3.Connection,
    target: str,
    limit: int = 20,
) -> Sequence[IntentMatch]:
    """Return latest matched IntentMatch records for a given intent/watch target."""
    rows = conn.execute(
        """
        SELECT payload FROM observation_match
        WHERE target = ? AND matched = 1
        ORDER BY created_ms DESC, match_id DESC
        LIMIT ?;
        """,
        (target, max(1, int(limit))),
    ).fetchall()
    return tuple(IntentMatch.model_validate_json(r["payload"]) for r in rows)
