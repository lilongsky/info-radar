from __future__ import annotations

import fcntl
import re
from contextlib import contextmanager

import httpx

from .config import Settings
from .db import Database
from .memory.markdown_store import MarkdownStore
from .pipeline.embed import Embedder

COLLECTIONS = ("items", "events", "entities", "feedbacks")
_PENDING_ITEM = """r.source='manual' AND
    json_extract(CASE WHEN json_valid(r.extra_json) THEN r.extra_json END,'$.url_parse.status') IS 'pending'"""


@contextmanager
def _index_lock(db: Database, kind: str, *, blocking: bool = False):
    with (db.path.parent / f".vector-{kind}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


class VectorStore:
    def __init__(self, settings: Settings, embedder=None):
        self.settings = settings
        self.embedder = embedder or Embedder(settings)
        self.enabled = settings.flag("MEMORY_VECTOR_ENABLED", True)
        prefix = settings.get("QDRANT_COLLECTION_PREFIX", "info_radar_")
        if not re.fullmatch(r"info_radar_[a-zA-Z0-9_]*", prefix):
            raise ValueError("Qdrant collection prefix is outside the radar namespace")
        self.names = {kind: prefix + kind for kind in COLLECTIONS}
        self.base = settings.get("QDRANT_URL", "http://127.0.0.1:6333").rstrip("/")

    def _request(self, method: str, path: str, body: dict | None = None) -> dict:
        key = self.settings.get("QDRANT_API_KEY")
        with self.settings.http(self.base) as client:
            response = client.request(method, self.base + path, json=body,
                                      headers={"api-key": key} if key else None)
            response.raise_for_status()
            return response.json()

    def ensure(self) -> None:
        if not self.enabled:
            return
        size = self.settings.integer("EMBEDDING_DIM", 1024)
        existing = {row["name"] for row in self._request("GET", "/collections")["result"]["collections"]}
        for collection in self.names.values():
            if collection not in existing:
                try:
                    self._request("PUT", f"/collections/{collection}",
                                  {"vectors": {"size": size, "distance": "Cosine"},
                                   "on_disk_payload": True})
                except httpx.HTTPStatusError as error:
                    if error.response.status_code != 409:
                        raise
            details = self._request("GET", f"/collections/{collection}")["result"]["config"]
            if details["params"]["vectors"]["size"] != size:
                raise ValueError(f"Unexpected vector size in {collection}")

    def upsert(self, kind: str, rows: list[dict]) -> None:
        if not self.enabled or not rows:
            return
        vectors = self.embedder.embed([row["text"][:8000] for row in rows])
        points = [{"id": row["memory_id"], "vector": vector, "payload": row}
                  for row, vector in zip(rows, vectors, strict=True)]
        self._request("PUT", f"/collections/{self.names[kind]}/points?wait=true", {"points": points})

    def search(self, text: str, limit: int) -> list[dict]:
        if not self.enabled or not text.strip():
            return []
        vector = self.embedder.embed([text])[0]
        matches = []
        for collection in self.names.values():
            result = self._request("POST", f"/collections/{collection}/points/search",
                                   {"vector": vector, "limit": limit, "with_payload": True})
            matches.extend(result["result"])
        return sorted(matches, key=lambda row: row["score"], reverse=True)[:limit]

    def max_similarity(self, kind: str, text: str, limit: int = 5) -> float | None:
        if not self.enabled or not text.strip() or kind not in self.names:
            return None
        vector = self.embedder.embed([text[:4000]])[0]
        result = self._request(
            "POST",
            f"/collections/{self.names[kind]}/points/search",
            {"vector": vector, "limit": limit, "with_payload": False},
        )
        return max((float(row["score"]) for row in (result.get("result") or [])), default=0.0)

    def index_new_items(self, db: Database, limit: int | None = None) -> int:
        return self._index_rows(db, "items", "raw_items", "r.channel_name title,r.content||char(10)||r.ocr_text text",
                                "vector_item_rowid", limit, pending=_PENDING_ITEM)

    def index_new_events(self, db: Database, limit: int | None = None) -> int:
        return self._index_rows(db, "events", "events", "r.title,r.summary text", "vector_event_rowid", limit)

    def _index_rows(self, db: Database, kind: str, table: str, document: str, mark_name: str,
                    limit: int | None, *, pending: str = "0") -> int:
        if not self.enabled:
            return 0
        if limit is None:
            try:
                limit = max(0, self.settings.integer("VECTOR_INDEX_MAX_PER_RUN", 1200))
            except ValueError:
                limit = 1200
        if limit <= 0:
            return 0
        # API and launchd jobs share the cursor and the same Qdrant point IDs.
        with _index_lock(db, kind) as acquired:
            if not acquired:
                return 0
            queued = db.rows(f"""
                SELECT q.memory_id,q.revision,r.status,{document}
                FROM vector_updates q LEFT JOIN {table} r ON r.memory_id=q.memory_id
                WHERE q.kind=? AND (r.status IS NOT 'active' OR NOT ({pending})) ORDER BY q.rowid LIMIT ?
                """, (kind, limit))
            count = self._index_since_cursor(db, kind, limit - len(queued), f"""
                SELECT r.rowid,r.memory_id,{document},q.memory_id IS NOT NULL queued
                FROM {table} r LEFT JOIN vector_updates q ON q.kind=? AND q.memory_id=r.memory_id
                WHERE r.status='active' AND r.rowid>? AND NOT ({pending}) ORDER BY r.rowid LIMIT ?
                """, mark_name)
            return count + self._index_updates(db, kind, queued)

    def _index_since_cursor(self, db: Database, kind: str, limit: int, query: str, mark_name: str) -> int:
        mark = db.rows("SELECT value FROM job_state WHERE name=?", (mark_name,))
        cursor = int(mark[0]["value"]) if mark else 0
        rows = db.rows(query, (kind, cursor, limit))
        count = 0
        for start in range(0, len(rows), 16):
            batch = rows[start:start+16]
            entries = [{key: row[key] for key in ("memory_id", "title", "text")}
                       for row in batch if not row["queued"] and row["text"].strip()]
            self.upsert(kind, entries)
            db.execute("""
                INSERT INTO job_state VALUES (?,?)
                ON CONFLICT(name) DO UPDATE SET value=max(CAST(value AS INTEGER),CAST(excluded.value AS INTEGER))
                """, (mark_name, str(batch[-1]["rowid"])))
            count += len(entries)
        return count

    def _index_updates(self, db: Database, kind: str, rows: list[dict]) -> int:
        count = 0
        for start in range(0, len(rows), 16):
            batch = rows[start:start + 16]
            entries = [{key: row[key] for key in ("memory_id", "title", "text")} for row in batch
                       if row["status"] == "active" and row["text"].strip()]
            self.upsert(kind, entries)
            active = {row["memory_id"] for row in entries}
            if removed := [row["memory_id"] for row in batch if row["memory_id"] not in active]:
                self._request("POST", f"/collections/{self.names[kind]}/points/delete?wait=true", {"points": removed})
            with db.connect() as conn:
                # An edit during embedding leaves its newer revision in the queue.
                conn.executemany("DELETE FROM vector_updates WHERE kind=? AND memory_id=? AND revision=?",
                                 ((kind, row["memory_id"], row["revision"]) for row in batch))
            count += len(entries) + len(removed)
        return count

    @staticmethod
    def _memory_points(db: Database, notes: MarkdownStore) -> dict:
        sources = {
            "entities": """SELECT memory_id,name title,
                CASE WHEN status='active' THEN summary ELSE '' END text FROM entities""",
            "feedbacks": """SELECT f.memory_id,e.title,
                CASE WHEN f.status='active' THEN
                    (CASE f.vote WHEN 1 THEN '多关注' ELSE '降低频率' END) || char(10) || f.note
                ELSE '' END text FROM feedbacks f JOIN events e ON e.memory_id=f.event_id""",
        }
        groups = {kind: {row["memory_id"]: row for row in db.rows(sql)} for kind, sql in sources.items()}
        groups["events"] = {}
        for note in notes.all():
            kind = note.type if note.type in {"entities", "feedbacks"} else "events"
            row = {"memory_id": note.memory_id, "title": note.title, "text": note.text}
            if note.status == "active" and note.text.strip():
                groups[kind][note.memory_id] = row
            elif note.memory_id not in groups[kind]:
                # A note can overlay a native event with the same ID. Retain the underlying event.
                native = []
                if kind == "events":
                    native = db.rows("SELECT memory_id,title,summary text FROM events "
                                     "WHERE memory_id=? AND status='active'", (note.memory_id,))
                groups[kind][note.memory_id] = native[0] if native else {**row, "text": ""}
        return groups

    def index_changed_memory(self, db: Database, notes: MarkdownStore) -> int:
        if not self.enabled:
            return 0
        changed = 0
        for kind, documents in self._memory_points(db, notes).items():
            ids = list(documents)
            url = f"/collections/{self.names[kind]}/points"
            for start in range(0, len(ids), 64):
                batch = ids[start:start + 64]
                result = self._request("POST", url, {"ids": batch, "with_payload": True, "with_vector": False})
                stored = {point["id"]: point.get("payload") for point in result["result"]}
                updates = [documents[key] for key in batch
                           if documents[key]["text"].strip() and stored.get(key) != documents[key]]
                for offset in range(0, len(updates), 16):
                    self.upsert(kind, updates[offset:offset + 16])
                removed = [key for key in batch if key in stored and not documents[key]["text"].strip()]
                if removed:
                    self._request("POST", url + "/delete?wait=true", {"points": removed})
                changed += len(updates) + len(removed)
        return changed

    @classmethod
    def truth_documents(cls, db: Database, notes: MarkdownStore):
        """Yield the documents for each collection, including Markdown overrides."""
        sources = {
            "items": "SELECT memory_id,channel_name title,content||char(10)||ocr_text text FROM raw_items r",
            "events": "SELECT memory_id,title,summary text FROM events",
        }
        memory = cls._memory_points(db, notes)
        for kind, query in sources.items():
            with db.connect() as conn:
                where = " WHERE status='active'" + (f" AND NOT ({_PENDING_ITEM})" if kind == "items" else "")
                documents = {row["memory_id"]: dict(row) for row in conn.execute(query + where)}
            documents.update(memory.pop(kind, {}))
            yield kind, documents
        yield from memory.items()

    def rebuild_from_truth(self, db: Database, notes: MarkdownStore) -> int:
        if not self.enabled:
            return 0
        self.ensure()
        count = 0
        with _index_lock(db, "items", blocking=True), _index_lock(db, "events", blocking=True):
            for kind, documents in self.truth_documents(db, notes):
                active = [row for row in documents.values() if row["text"].strip()]
                for start in range(0, len(active), 16):
                    self.upsert(kind, active[start:start + 16])
                removed = [key for key, row in documents.items() if not row["text"].strip()]
                for start in range(0, len(removed), 64):
                    self._request("POST", f"/collections/{self.names[kind]}/points/delete?wait=true",
                                  {"points": removed[start:start + 64]})
                count += len(active)
        return count
