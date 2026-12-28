"""Rebuildable SQLite implementation of DerivedStorePort."""

from __future__ import annotations

import json
import sqlite3
from collections import deque
from collections.abc import Iterator, Sequence

from inforadar.adapters.sqlite.connection import transaction
from inforadar.adapters.sqlite.derived_helpers import (
    SQL_IN_CHUNK_SIZE,
    SQL_INSERT_FTS,
    SQL_UPSERT_MATCH,
    SQL_UPSERT_OBSERVATION,
    SQL_UPSERT_SEGMENT,
    SQL_UPSERT_TOPIC_MEMBER,
    chunked,
    format_fts_query,
    match_to_params,
    observation_to_params,
    row_to_segment,
)
from inforadar.contracts.artifact import Segment
from inforadar.contracts.intent import IntentMatch
from inforadar.contracts.observation import Observation


class SqliteDerivedStore:
    """DerivedStorePort backed by rebuildable `derived.sqlite`."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def save_segments(self, segments: Sequence[Segment]) -> None:
        if not segments:
            return
        rows = []
        for seg in segments:
            if seg.artifact_a is None:
                raise ValueError(f"segment {seg.segment_id} missing artifact_a")
            rows.append(
                (
                    seg.segment_id,
                    seg.artifact_a,
                    seg.artifact_uid,
                    seg.source,
                    seg.channel,
                    seg.scope.value,
                    seg.posted_ms,
                    seg.text,
                    json.dumps(list(seg.speaker_roles), ensure_ascii=False),
                    seg.span_start,
                    seg.span_end,
                    seg.digest,
                )
            )
        with transaction(self._conn):
            self._conn.executemany(SQL_UPSERT_SEGMENT, rows)

    def get_segments_for_artifact(self, artifact_a: int) -> Sequence[Segment]:
        rows = self._conn.execute(
            "SELECT * FROM segment WHERE artifact_a = ? ORDER BY span_start ASC;",
            (artifact_a,),
        ).fetchall()
        return tuple(row_to_segment(r) for r in rows)

    def has_any_observation(self, segment_id: str) -> bool:
        row = self._conn.execute(
            "SELECT EXISTS(SELECT 1 FROM observation WHERE segment_id = ?);",
            (segment_id,),
        ).fetchone()
        return bool(row[0]) if row is not None else False

    def list_existing_observation_segment_ids(self, segment_ids: Sequence[str]) -> set[str]:
        if not segment_ids:
            return set()
        found: set[str] = set()
        for batch in chunked(tuple(dict.fromkeys(segment_ids)), SQL_IN_CHUNK_SIZE):
            ph = ",".join("?" for _ in batch)
            rows = self._conn.execute(
                f"SELECT DISTINCT segment_id FROM observation WHERE segment_id IN ({ph});",
                tuple(batch),
            ).fetchall()
            found.update(str(r["segment_id"]) for r in rows)
        return found

    def save_observation(self, obs: Observation) -> None:
        self.save_observations((obs,))

    def save_observations(self, observations: Sequence[Observation]) -> None:
        if not observations:
            return
        rows = [observation_to_params(obs) for obs in observations]
        with transaction(self._conn):
            self._conn.executemany(SQL_UPSERT_OBSERVATION, rows)

    def get_observation_by_cache_key(self, cache_key: str) -> Observation | None:
        row = self._conn.execute(
            "SELECT payload FROM observation WHERE cache_key = ? LIMIT 1;",
            (cache_key,),
        ).fetchone()
        return Observation.model_validate_json(row["payload"]) if row is not None else None

    def list_observations_for_segments(self, segment_ids: Sequence[str]) -> Sequence[Observation]:
        if not segment_ids:
            return ()
        collected: list[Observation] = []
        for batch in chunked(tuple(dict.fromkeys(segment_ids)), SQL_IN_CHUNK_SIZE):
            ph = ",".join("?" for _ in batch)
            rows = self._conn.execute(
                f"SELECT payload FROM observation WHERE segment_id IN ({ph}) ORDER BY created_ms ASC, obs_id ASC;",
                tuple(batch),
            ).fetchall()
            collected.extend(Observation.model_validate_json(r["payload"]) for r in rows)
        collected.sort(key=lambda o: (o.created_ms, o.obs_id))
        return tuple(collected)

    def list_recent_observations(self, since_ms: int, limit: int = 2000) -> Sequence[Observation]:
        rows = self._conn.execute(
            "SELECT payload FROM observation WHERE created_ms >= ? ORDER BY created_ms DESC LIMIT ?;",
            (since_ms, limit),
        ).fetchall()
        return tuple(Observation.model_validate_json(r["payload"]) for r in rows)

    def list_recent_observations_page(
        self,
        since_ms: int,
        before_ms: int | None = None,
        before_obs_id: str = "",
        limit: int = 500,
    ) -> Sequence[Observation]:
        if before_ms is not None and before_obs_id:
            rows = self._conn.execute(
                """
                SELECT payload FROM observation
                WHERE created_ms >= ? AND (created_ms < ? OR (created_ms = ? AND obs_id < ?))
                ORDER BY created_ms DESC, obs_id DESC LIMIT ?;
                """,
                (since_ms, before_ms, before_ms, before_obs_id, limit),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT payload FROM observation WHERE created_ms >= ? ORDER BY created_ms DESC, obs_id DESC LIMIT ?;",
                (since_ms, limit),
            ).fetchall()
        return tuple(Observation.model_validate_json(r["payload"]) for r in rows)

    def get_segment_artifact_map(self, segment_ids: Sequence[str]) -> dict[str, int]:
        if not segment_ids:
            return {}
        out: dict[str, int] = {}
        for batch in chunked(tuple(dict.fromkeys(segment_ids)), SQL_IN_CHUNK_SIZE):
            ph = ",".join("?" for _ in batch)
            rows = self._conn.execute(
                f"SELECT segment_id, artifact_a FROM segment WHERE segment_id IN ({ph});",
                tuple(batch),
            ).fetchall()
            for r in rows:
                out[str(r["segment_id"])] = int(r["artifact_a"])
        return out

    def list_topic_observations_only(self, tids: Sequence[str]) -> dict[str, tuple[Observation, ...]]:
        if not tids:
            return {}
        grouped: dict[str, list[Observation]] = {}
        for batch in chunked(tuple(dict.fromkeys(tids)), SQL_IN_CHUNK_SIZE):
            ph = ",".join("?" for _ in batch)
            rows = self._conn.execute(
                f"""
                SELECT tm.tid, o.payload AS obs_payload
                FROM topic_member tm
                JOIN observation o ON o.obs_id = tm.obs_id
                WHERE tm.tid IN ({ph})
                ORDER BY o.created_ms ASC, o.obs_id ASC;
                """,
                tuple(batch),
            ).fetchall()
            for r in rows:
                grouped.setdefault(str(r["tid"]), []).append(Observation.model_validate_json(r["obs_payload"]))
        return {tid: tuple(obs_list) for tid, obs_list in grouped.items()}

    def iter_matching_recent_observations(
        self, q_lower: str, tokens: Sequence[str], limit: int = 1500,
    ) -> Iterator[Observation]:
        tok_low = [t.lower() for t in tokens if len(t) >= 2]
        if not q_lower and not tok_low:
            return
        cur = self._conn.execute("SELECT payload FROM observation ORDER BY created_ms DESC LIMIT ?;", (limit,))
        try:
            for row in cur:
                raw = row["payload"]
                if not isinstance(raw, str) or not raw:
                    continue
                low = raw.lower()
                if (q_lower and q_lower in low) or any(t in low for t in tok_low):
                    yield Observation.model_validate_json(raw)
        finally:
            cur.close()

    def save_intent_matches(self, matches: Sequence[IntentMatch]) -> None:
        if not matches:
            return
        rows = [match_to_params(m) for m in matches]
        with transaction(self._conn):
            self._conn.executemany(SQL_UPSERT_MATCH, rows)

    def list_matches_for_observations(self, obs_ids: Sequence[str]) -> Sequence[IntentMatch]:
        if not obs_ids:
            return ()
        collected: list[IntentMatch] = []
        for batch in chunked(tuple(dict.fromkeys(obs_ids)), SQL_IN_CHUNK_SIZE):
            ph = ",".join("?" for _ in batch)
            rows = self._conn.execute(
                f"SELECT payload FROM observation_match WHERE obs_id IN ({ph}) ORDER BY created_ms ASC, match_id ASC;",
                tuple(batch),
            ).fetchall()
            collected.extend(IntentMatch.model_validate_json(r["payload"]) for r in rows)
        collected.sort(key=lambda m: (m.created_ms, m.match_id))
        return tuple(collected)

    def link_topic_member(self, tid: str, segment_id: str, obs_id: str, assigned_ms: int) -> None:
        self.link_topic_members(((tid, segment_id, obs_id, assigned_ms),))

    def link_topic_members(self, links: Sequence[tuple[str, str, str, int]]) -> None:
        if not links:
            return
        with transaction(self._conn):
            self._conn.executemany(SQL_UPSERT_TOPIC_MEMBER, list(links))

    def replace_topic_members(self, links: Sequence[tuple[str, str, str, int]]) -> None:
        """Atomically remove stale topic memberships for these segments and insert latest."""
        if not links:
            return
        seg_ids = tuple(dict.fromkeys(seg_id for _tid, seg_id, _obs_id, _ts in links))
        with transaction(self._conn):
            for batch in chunked(seg_ids, SQL_IN_CHUNK_SIZE):
                ph = ",".join("?" for _ in batch)
                self._conn.execute(
                    f"DELETE FROM topic_member WHERE segment_id IN ({ph});",
                    tuple(batch),
                )
            self._conn.executemany(SQL_UPSERT_TOPIC_MEMBER, list(links))

    def get_topic_observations(self, tid: str) -> Sequence[tuple[Segment, Observation]]:
        rows = self._conn.execute(
            """
            SELECT s.*, o.payload AS obs_payload
            FROM topic_member tm
            JOIN segment s ON s.segment_id = tm.segment_id
            JOIN observation o ON o.obs_id = tm.obs_id
            WHERE tm.tid = ?
            ORDER BY COALESCE(s.posted_ms, 0) ASC, s.span_start ASC;
            """,
            (tid,),
        ).fetchall()
        return tuple((row_to_segment(r), Observation.model_validate_json(r["obs_payload"])) for r in rows)

    def index_fts(self, doc_id: str, artifact_a: int, tokenized_text: str, created_ms: int) -> None:
        self.index_fts_batch(((doc_id, artifact_a, tokenized_text, created_ms),))

    def index_fts_batch(self, entries: Sequence[tuple[str, int, str, int]]) -> None:
        if not entries:
            return
        doc_ids = tuple(dict.fromkeys(e[0] for e in entries))
        insert_rows = [(doc_id, artifact_a, created_ms, tok) for doc_id, artifact_a, tok, created_ms in entries]
        with transaction(self._conn):
            for batch in chunked(doc_ids, SQL_IN_CHUNK_SIZE):
                ph = ",".join("?" for _ in batch)
                self._conn.execute(f"DELETE FROM fts_doc WHERE doc_id IN ({ph});", tuple(batch))
            self._conn.executemany(SQL_INSERT_FTS, insert_rows)

    def search_fts(self, tokenized_query: str, limit: int = 50) -> Sequence[tuple[str, int, float]]:
        fts_expr = format_fts_query(tokenized_query)
        if not fts_expr:
            return ()
        rows = self._conn.execute(
            """
            SELECT doc_id, artifact_a, -bm25(fts_doc) AS score
            FROM fts_doc
            WHERE fts_doc MATCH ?
            ORDER BY bm25(fts_doc) ASC
            LIMIT ?;
            """,
            (fts_expr, limit),
        ).fetchall()
        return tuple((str(r["doc_id"]), int(r["artifact_a"]), float(r["score"])) for r in rows)

    def save_reply_edge(self, src_native_id: str, dst_native_id: str, kind: str) -> None:
        with transaction(self._conn):
            self._conn.execute(
                "INSERT INTO reply_edge(src_native_id, dst_native_id, kind) VALUES (?, ?, ?) ON CONFLICT DO NOTHING;",
                (src_native_id, dst_native_id, kind),
            )

    def get_reply_neighbors(self, native_id: str, depth: int = 2) -> Sequence[str]:
        if depth <= 0:
            return ()
        seen = {native_id}
        ordered: list[str] = []
        queue: deque[tuple[str, int]] = deque([(native_id, 0)])
        while queue:
            cur, dist = queue.popleft()
            if dist >= depth:
                continue
            rows = self._conn.execute(
                """
                SELECT dst_native_id AS peer FROM reply_edge WHERE src_native_id = ?
                UNION
                SELECT src_native_id AS peer FROM reply_edge WHERE dst_native_id = ?;
                """,
                (cur, cur),
            ).fetchall()
            for r in rows:
                peer = str(r["peer"])
                if peer not in seen:
                    seen.add(peer)
                    ordered.append(peer)
                    queue.append((peer, dist + 1))
        return tuple(ordered)

    def save_media_index(self, sha256: str, phash: str | None, artifact_a: int) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO media_index(sha256, artifact_a, phash) VALUES (?, ?, ?)
                ON CONFLICT(sha256, artifact_a) DO UPDATE SET phash = COALESCE(excluded.phash, media_index.phash);
                """,
                (sha256, artifact_a, phash),
            )

    def find_artifacts_by_media(self, sha256: str | None = None, phash: str | None = None) -> Sequence[int]:
        if sha256 is not None and phash is not None:
            rows = self._conn.execute(
                "SELECT DISTINCT artifact_a FROM media_index WHERE sha256 = ? OR phash = ? ORDER BY artifact_a;",
                (sha256, phash),
            ).fetchall()
        elif sha256 is not None:
            rows = self._conn.execute(
                "SELECT DISTINCT artifact_a FROM media_index WHERE sha256 = ? ORDER BY artifact_a;",
                (sha256,),
            ).fetchall()
        elif phash is not None:
            rows = self._conn.execute(
                "SELECT DISTINCT artifact_a FROM media_index WHERE phash = ? ORDER BY artifact_a;",
                (phash,),
            ).fetchall()
        else:
            return ()
        return tuple(int(r["artifact_a"]) for r in rows)
