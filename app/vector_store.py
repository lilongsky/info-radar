from __future__ import annotations

import re

import httpx

from .config import Settings
from .db import Database
from .memory.markdown_store import MarkdownStore
from .pipeline.embed import Embedder

COLLECTIONS = ("items", "events", "entities", "feedbacks")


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
        return self._index_since_cursor(db, "items", limit, """
            SELECT rowid,memory_id,channel_name title,content||char(10)||ocr_text text
            FROM raw_items WHERE status='active' AND rowid>? ORDER BY rowid LIMIT ?
            """, "vector_item_rowid")

    def index_new_events(self, db: Database, limit: int | None = None) -> int:
        return self._index_since_cursor(db, "events", limit, """
            SELECT rowid,memory_id,title,summary text
            FROM events WHERE status='active' AND rowid>? ORDER BY rowid LIMIT ?
            """, "vector_event_rowid")

    def _index_since_cursor(self, db: Database, kind: str, limit: int | None, query: str, mark_name: str) -> int:
        if not self.enabled:
            return 0
        if limit is None:
            try:
                limit = max(0, self.settings.integer("VECTOR_INDEX_MAX_PER_RUN", 1200))
            except ValueError:
                limit = 1200
        mark = db.rows("SELECT value FROM job_state WHERE name=?", (mark_name,))
        cursor = int(mark[0]["value"]) if mark else 0
        rows = db.rows(query, (cursor, limit))
        count = 0
        for start in range(0, len(rows), 16):
            batch = rows[start:start+16]
            entries = [{key: row[key] for key in ("memory_id", "title", "text")}
                       for row in batch if row["text"].strip()]
            self.upsert(kind, entries)
            db.execute("""
                INSERT INTO job_state VALUES (?,?)
                ON CONFLICT(name) DO UPDATE SET value=max(CAST(value AS INTEGER),CAST(excluded.value AS INTEGER))
                """, (mark_name, str(batch[-1]["rowid"])))
            count += len(entries)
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
            "items": "SELECT memory_id,channel_name title,content||char(10)||ocr_text text FROM raw_items",
            "events": "SELECT memory_id,title,summary text FROM events",
        }
        memory = cls._memory_points(db, notes)
        for kind, query in sources.items():
            with db.connect() as conn:
                documents = {row["memory_id"]: dict(row) for row in conn.execute(query + " WHERE status='active'")}
            documents.update(memory.pop(kind, {}))
            yield kind, documents
        yield from memory.items()

    def rebuild_from_truth(self, db: Database, notes: MarkdownStore) -> int:
        if not self.enabled:
            return 0
        self.ensure()
        count = 0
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
