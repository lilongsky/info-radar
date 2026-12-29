"""Authoritative SQLite implementation of RadarStorePort."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence

from inforadar.adapters.sqlite.connection import transaction
from inforadar.adapters.sqlite.radar_helpers import (
    CARDS_ADAPTER,
    row_to_artifact,
    row_to_intent,
    row_to_issue,
    row_to_issue_summary,
    row_to_topic,
)
from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.evidence import EvidenceCitation
from inforadar.contracts.intent import IntentRecord
from inforadar.contracts.issue import Card, Issue, IssueSummary
from inforadar.contracts.topic import Topic


class SqliteRadarStore:
    """RadarStorePort backed by `radar.sqlite`."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def ingest_batch_with_checkpoint(
        self,
        artifacts: Sequence[ArtifactEnvelope],
        stream: str,
        cursor: str,
        ok_ms: int,
    ) -> Sequence[ArtifactEnvelope]:
        persisted: list[ArtifactEnvelope] = []
        with transaction(self._conn):
            for env in artifacts:
                body_json = env.body.model_dump_json() if env.body is not None else None
                row = self._conn.execute(
                    """
                    INSERT INTO artifact(
                        uid, source, channel, native_id, rev, posted_ms,
                        received_ms, known_ms, scope, storage, fmt, body, archive_ref
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT DO NOTHING RETURNING a;
                    """,
                    (
                        env.uid, env.source, env.channel, env.native_id, env.rev,
                        env.posted_ms, env.received_ms, env.known_ms, env.scope.value,
                        env.storage.value, env.fmt, body_json, env.archive_ref,
                    ),
                ).fetchone()
                if row is not None:
                    persisted.append(env.model_copy(update={"a": int(row["a"])}))
                else:
                    existing = self._conn.execute(
                        "SELECT * FROM artifact WHERE uid = ? OR (source = ? AND channel = ? AND native_id = ? AND rev = ?) LIMIT 1;",
                        (env.uid, env.source, env.channel, env.native_id, env.rev),
                    ).fetchone()
                    if existing is not None:
                        persisted.append(row_to_artifact(existing))
            self._conn.execute(
                """
                INSERT INTO checkpoint(stream, cursor, ok_ms) VALUES (?, ?, ?)
                ON CONFLICT(stream) DO UPDATE SET cursor = excluded.cursor, ok_ms = excluded.ok_ms;
                """,
                (stream, cursor, ok_ms),
            )
        return tuple(persisted)

    def get_checkpoint(self, stream: str) -> tuple[str, int] | None:
        row = self._conn.execute("SELECT cursor, ok_ms FROM checkpoint WHERE stream = ?;", (stream,)).fetchone()
        return (str(row["cursor"]), int(row["ok_ms"])) if row is not None else None

    def get_artifact(self, a: int) -> ArtifactEnvelope | None:
        row = self._conn.execute("SELECT * FROM artifact WHERE a = ?;", (a,)).fetchone()
        return row_to_artifact(row) if row is not None else None

    def get_artifact_by_uid(self, uid: str) -> ArtifactEnvelope | None:
        row = self._conn.execute("SELECT * FROM artifact WHERE uid = ?;", (uid,)).fetchone()
        return row_to_artifact(row) if row is not None else None

    def get_latest_artifact(self, source: str, channel: str, native_id: str) -> ArtifactEnvelope | None:
        row = self._conn.execute(
            "SELECT * FROM artifact WHERE source = ? AND channel = ? AND native_id = ? ORDER BY rev DESC LIMIT 1;",
            (source, channel, native_id),
        ).fetchone()
        return row_to_artifact(row) if row is not None else None

    def list_artifacts(
        self, since_known_ms: int = 0, limit: int = 500, scope: ArtifactScope | None = None
    ) -> Sequence[ArtifactEnvelope]:
        return self.list_artifacts_page(since_known_ms=since_known_ms, after_a=0, limit=limit, scope=scope)

    def list_artifacts_page(
        self,
        since_known_ms: int = 0,
        after_a: int = 0,
        limit: int = 1000,
        scope: ArtifactScope | None = None,
        max_known_ms: int | None = None,
    ) -> Sequence[ArtifactEnvelope]:
        clauses: list[str] = []
        params: list[object] = []
        if after_a > 0:
            clauses.append("(known_ms > ? OR (known_ms = ? AND a > ?))")
            params.extend((since_known_ms, since_known_ms, after_a))
        else:
            clauses.append("known_ms >= ?")
            params.append(since_known_ms)
        if max_known_ms is not None:
            clauses.append("known_ms <= ?")
            params.append(max_known_ms)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope.value)
        params.append(limit)
        sql = f"SELECT * FROM artifact WHERE {' AND '.join(clauses)} ORDER BY known_ms ASC, a ASC LIMIT ?;"
        rows = self._conn.execute(sql, tuple(params)).fetchall()
        return tuple(row_to_artifact(r) for r in rows)

    def list_hot_artifact_headers_page(
        self,
        since_known_ms: int = 0,
        after_a: int = 0,
        max_known_ms: int | None = None,
        limit: int = 1000,
    ) -> Sequence[tuple[int, int, str]]:
        clauses = ["storage = 'hot'"]
        params: list[object] = []
        if after_a > 0:
            clauses.append("(known_ms > ? OR (known_ms = ? AND a > ?))")
            params.extend((since_known_ms, since_known_ms, after_a))
        else:
            clauses.append("known_ms >= ?")
            params.append(since_known_ms)
        if max_known_ms is not None:
            clauses.append("known_ms <= ?")
            params.append(max_known_ms)
        params.append(limit)
        sql = f"SELECT a, known_ms, scope FROM artifact WHERE {' AND '.join(clauses)} ORDER BY known_ms ASC, a ASC LIMIT ?;"
        rows = self._conn.execute(sql, tuple(params)).fetchall()
        return tuple((int(r["a"]), int(r["known_ms"]), str(r["scope"])) for r in rows)

    def list_distinct_sources(self) -> Sequence[str]:
        rows = self._conn.execute("SELECT DISTINCT source FROM artifact ORDER BY source;").fetchall()
        return tuple(str(r["source"]) for r in rows)

    def list_recent_artifacts(self, since_known_ms: int = 0, limit: int = 1000) -> Sequence[ArtifactEnvelope]:
        rows = self._conn.execute(
            "SELECT * FROM artifact WHERE known_ms >= ? ORDER BY known_ms DESC, a DESC LIMIT ?;",
            (int(since_known_ms), max(1, int(limit))),
        ).fetchall()
        return tuple(row_to_artifact(r) for r in rows)

    def summarize_channel_watermarks(self, since_ms: int, limit: int = 300) -> Sequence[dict[str, object]]:
        rows = self._conn.execute(
            """
            SELECT source, channel, COUNT(*) AS total_count,
                   SUM(CASE WHEN COALESCE(posted_ms, received_ms, known_ms) >= ? THEN 1 ELSE 0 END) AS recent_count,
                   MAX(COALESCE(posted_ms, received_ms, known_ms)) AS last_ms,
                   MAX(CASE WHEN json_extract(body, '$.tags[0]') IS NOT NULL THEN json_extract(body, '$.tags[0]') END) AS sample_tag
            FROM artifact GROUP BY source, channel
            ORDER BY recent_count DESC, last_ms DESC, total_count DESC LIMIT ?;
            """,
            (int(since_ms), max(1, int(limit))),
        ).fetchall()
        return tuple(
            {"source": str(r["source"]), "channel": str(r["channel"]), "total_count": int(r["total_count"]), "recent_count": int(r["recent_count"] or 0), "last_ms": int(r["last_ms"] or 0), "sample_tag": str(r["sample_tag"] or "")}
            for r in rows
        )

    def transition_artifact_storage(
        self, a: int, new_storage: StorageTier, archive_ref: str | None = None
    ) -> None:
        if new_storage == StorageTier.HOT:
            raise ValueError("cannot transition storage back to 'hot' without full body")
        if new_storage == StorageTier.COLD and not archive_ref:
            raise ValueError("cold storage requires archive_ref")
        with transaction(self._conn):
            cur = self._conn.execute("UPDATE artifact SET storage = 'cold', body = NULL, archive_ref = ? WHERE a = ?;", (archive_ref, a)) if new_storage == StorageTier.COLD else self._conn.execute("UPDATE artifact SET storage = 'stub', body = NULL, archive_ref = NULL WHERE a = ?;", (a,))
            if cur.rowcount == 0:
                raise KeyError(f"artifact not found: a={a}")

    def is_artifact_cited(self, a: int) -> bool:
        row = self._conn.execute("SELECT EXISTS(SELECT 1 FROM citation WHERE a = ?);", (a,)).fetchone()
        return bool(row[0]) if row is not None else False

    def append_intent(self, record: IntentRecord) -> IntentRecord:
        with transaction(self._conn):
            row = self._conn.execute(
                "INSERT INTO intent(owner, target, kind, at_ms, expires_ms, supersedes, fmt, value) VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING *;",
                (record.owner, record.target, record.kind.value, record.at_ms, record.expires_ms, record.supersedes, record.fmt, record.value),
            ).fetchone()
        return row_to_intent(row)

    def load_active_intents(self, owner: str, now_ms: int) -> Sequence[IntentRecord]:
        rows = self._conn.execute(
            """
            WITH latest AS (
                SELECT i, owner, target, kind, at_ms, expires_ms, supersedes, fmt, value,
                       ROW_NUMBER() OVER (PARTITION BY owner, kind, target ORDER BY i DESC) AS rn
                FROM intent WHERE owner = ?
            )
            SELECT i, owner, target, kind, at_ms, expires_ms, supersedes, fmt, value
            FROM latest
            WHERE rn = 1 AND value IS NOT NULL AND (expires_ms IS NULL OR expires_ms > ?)
              AND NOT EXISTS (
                  SELECT 1 FROM intent s WHERE s.owner = latest.owner AND s.supersedes = latest.i
              )
            ORDER BY i ASC;
            """,
            (owner, now_ms),
        ).fetchall()
        return tuple(row_to_intent(r) for r in rows)

    def list_topics(self, limit: int = 500) -> Sequence[Topic]:
        rows = self._conn.execute("SELECT * FROM topic ORDER BY opened_ms DESC LIMIT ?;", (limit,)).fetchall()
        return tuple(row_to_topic(r) for r in rows)

    def upsert_topics(self, topics: Sequence[Topic]) -> None:
        if not topics:
            return
        with transaction(self._conn):
            self._upsert_topics_in_tx(topics)

    def _upsert_topics_in_tx(self, topics: Sequence[Topic]) -> None:
        if not topics:
            return
        self._conn.executemany(
            """
            INSERT INTO topic(tid, subject, episode, opened_ms, continues, supersedes)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(tid) DO UPDATE SET
                subject = excluded.subject, episode = excluded.episode,
                opened_ms = excluded.opened_ms, continues = excluded.continues,
                supersedes = excluded.supersedes;
            """,
            [(t.tid, t.subject, t.episode, t.opened_ms, t.continues, t.supersedes) for t in topics],
        )

    def publish_issue_bundle(
        self, topics: Sequence[Topic], issue: Issue,
        citations: Sequence[EvidenceCitation], outbox_dests: Sequence[str],
    ) -> Issue:
        card_lookup = {(cit.sid, cit.tid, cit.a, cit.span): card.card_id for card in issue.cards for stmt in card.statements for cit in stmt.citations}
        fallback_card = issue.cards[0].card_id if issue.cards else "card-0"
        cards_json = json.dumps([c.model_dump(mode="json") for c in issue.cards], ensure_ascii=False)
        with transaction(self._conn):
            self._upsert_topics_in_tx(topics)
            self._conn.execute(
                "INSERT INTO issue(id, slot, kind, at_ms, a_max, i_max, fmt, recipe, coverage, cards, digest) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);",
                (issue.id, issue.slot, issue.kind.value, issue.at_ms, issue.a_max, issue.i_max, issue.fmt, issue.recipe.model_dump_json(), issue.coverage.model_dump_json(), cards_json, issue.digest),
            )
            if citations:
                self._conn.executemany(
                    "INSERT INTO citation(issue_id, card_id, sid, tid, a, span) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING;",
                    [(issue.id, card_lookup.get((cit.sid, cit.tid, cit.a, cit.span), fallback_card), cit.sid, cit.tid, cit.a, cit.span) for cit in citations],
                )
            dedup_dests = list(dict.fromkeys(outbox_dests))
            if dedup_dests:
                self._conn.executemany(
                    "INSERT INTO outbox(issue_id, dest, status, receipt) VALUES (?, ?, 'pending', NULL) ON CONFLICT DO NOTHING;",
                    [(issue.id, dest) for dest in dedup_dests],
                )
        return issue

    def get_issue(self, issue_id: str) -> Issue | None:
        row = self._conn.execute("SELECT * FROM issue WHERE id = ?;", (issue_id,)).fetchone()
        return row_to_issue(row) if row is not None else None

    def count_issues(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) FROM issue;").fetchone()
        return int(row[0]) if row is not None else 0

    def list_issue_summaries(self, limit: int = 100, mode: str | None = None) -> Sequence[IssueSummary]:
        params: list[object] = []
        where = ""
        if mode:
            where = "WHERE json_extract(recipe, '$.mode') = ?"
            params.append(mode)
        params.append(limit)
        sql = (
            "SELECT id, slot, kind, at_ms, digest, json_extract(recipe, '$.mode') AS mode, "
            f"json_array_length(cards) AS card_count FROM issue {where} ORDER BY at_ms DESC LIMIT ?;"
        )
        rows = self._conn.execute(sql, tuple(params)).fetchall()
        return tuple(row_to_issue_summary(r) for r in rows)

    def iter_matching_issue_cards(
        self, q_lower: str, tokens: Sequence[str], issue_limit: int = 40,
    ) -> Iterator[tuple[str, str, Card]]:
        tok_low = [t.lower() for t in tokens if len(t) >= 2]
        if not q_lower and not tok_low:
            return
        cur = self._conn.execute("SELECT id, slot, cards FROM issue ORDER BY at_ms DESC LIMIT ?;", (issue_limit,))
        try:
            for row in cur:
                raw_cards = row["cards"]
                if not isinstance(raw_cards, str) or not raw_cards:
                    continue
                low = raw_cards.lower()
                if q_lower not in low and not any(t in low for t in tok_low):
                    continue
                issue_id, slot = str(row["id"]), str(row["slot"])
                for card in CARDS_ADAPTER.validate_json(raw_cards):
                    parts = [card.title, card.summary, *(st.text for st in card.statements), *card.unknowns]
                    blob = "\n".join(parts).lower()
                    if (q_lower and q_lower in blob) or any(t in blob for t in tok_low):
                        yield (issue_id, slot, card)
        finally:
            cur.close()

    def list_issues(self, limit: int = 50) -> Sequence[Issue]:
        rows = self._conn.execute("SELECT * FROM issue ORDER BY at_ms DESC LIMIT ?;", (limit,)).fetchall()
        return tuple(row_to_issue(r) for r in rows)

    def list_citations(self, issue_id: str, card_id: str | None = None) -> Sequence[EvidenceCitation]:
        issue = self.get_issue(issue_id)
        rich = {(c.card_id, ct.sid, ct.tid, ct.a, ct.span): ct for c in (issue.cards if issue else ()) for st in c.statements for ct in st.citations}
        sql = "SELECT c.*, a.source, a.channel FROM citation c JOIN artifact a ON a.a = c.a WHERE c.issue_id = ?"
        params: tuple[object, ...] = (issue_id,)
        if card_id is not None:
            sql += " AND c.card_id = ?"
            params = (issue_id, card_id)
        rows = self._conn.execute(sql + ";", params).fetchall()
        return tuple(
            rich.get((str(r["card_id"]), str(r["sid"]), str(r["tid"]), int(r["a"]), str(r["span"])))
            or EvidenceCitation(sid=str(r["sid"]), tid=str(r["tid"]), a=int(r["a"]), span=str(r["span"]), quote="", source=str(r["source"]), channel=str(r["channel"]))
            for r in rows
        )

    def list_outbox_pending(self, limit: int = 100) -> Sequence[tuple[str, str, str]]:
        rows = self._conn.execute("SELECT issue_id, dest, status FROM outbox WHERE status = 'pending' LIMIT ?;", (limit,)).fetchall()
        return tuple((str(r["issue_id"]), str(r["dest"]), str(r["status"])) for r in rows)

    def update_outbox_status(self, issue_id: str, dest: str, status: str, receipt: str | None = None) -> None:
        with transaction(self._conn):
            self._conn.execute("UPDATE outbox SET status = ?, receipt = ? WHERE issue_id = ? AND dest = ?;", (status, receipt, issue_id, dest))

    def max_watermarks(self) -> tuple[int, int]:
        row = self._conn.execute("SELECT COALESCE((SELECT MAX(a) FROM artifact), 0), COALESCE((SELECT MAX(i) FROM intent), 0);").fetchone()
        return (int(row[0]), int(row[1])) if row is not None else (0, 0)
