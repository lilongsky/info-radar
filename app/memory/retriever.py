from __future__ import annotations

import logging
import re
from dataclasses import dataclass, replace

import httpx

from ..config import Settings
from ..db import Database
from ..pipeline.sanitize import llm_text
from ..vector_store import VectorStore
from .markdown_store import MarkdownStore

log = logging.getLogger(__name__)
_TERM_RE = re.compile(r"[a-z0-9_+-]{2,}|[\u4e00-\u9fff]{2,}")


def _index_terms(text: str) -> set[str]:
    lowered = text.casefold()
    terms = set(lowered.split())
    for seg in _TERM_RE.findall(lowered):
        terms.add(seg)
        if len(seg) > 2 and "\u4e00" <= seg[0] <= "\u9fff":
            terms.update(seg[idx : idx + 2] for idx in range(len(seg) - 1))
    return terms


@dataclass(frozen=True)
class MemoryQuery:
    text: str
    budget: int = 1600
    limit: int = 12
    preferences_only: bool = False


@dataclass(frozen=True)
class MemoryHit:
    memory_id: str
    title: str
    text: str
    sources: tuple[str, ...]
    note_type: str | None = None


class MarkdownIndexRetriever:
    name = "markdown_index"

    def __init__(self, store: MarkdownStore):
        self.store = store

    def retrieve(self, query: MemoryQuery) -> list[MemoryHit]:
        keys = _index_terms(query.text)
        ranked = []
        for note in self.store.indexed():
            if query.preferences_only and note.type != "preferences":
                continue
            desc_text = f"{note.title} {note.description}".casefold()
            score = sum(key in desc_text for key in keys)
            if score or (not keys and note.type == "preferences"):
                ranked.append((score, note.updated_at, note))
        return [MemoryHit(note.memory_id, note.title, note.text, (self.name,), note.type)
                for _, _, note in sorted(ranked, key=lambda row: row[:2], reverse=True)[:query.limit]]


class SqliteFts5Retriever:
    name = "sqlite_fts5"

    def __init__(self, db: Database):
        self.db = db

    def retrieve(self, query: MemoryQuery) -> list[MemoryHit]:
        return [MemoryHit(row["memory_id"], row["channel_name"], llm_text(row), (self.name,))
                for row in self.db.search(query.text, query.limit)]


class QdrantVectorRetriever:
    name = "qdrant_vector"

    def __init__(self, store: VectorStore):
        self.store = store

    def retrieve(self, query: MemoryQuery) -> list[MemoryHit]:
        try:
            rows = self.store.search(query.text, query.limit)
        except (httpx.HTTPError, OSError, ValueError, KeyError):
            log.warning("Vector recall unavailable")
            return []
        hits = []
        for row in rows:
            if not isinstance(row, dict) or row.get("id") is None:
                continue
            payload = row.get("payload")
            if not isinstance(payload, dict):
                continue
            text = payload.get("text")
            if not isinstance(text, str) or not text.strip():
                continue
            title = payload.get("title")
            hits.append(MemoryHit(str(row["id"]), str(title) if title is not None else "", text, (self.name,)))
        return hits


class HybridMemoryRetriever:
    def __init__(self, backends):
        self.backends = backends

    def retrieve(self, query: MemoryQuery) -> list[MemoryHit]:
        combined: dict[str, tuple[float, MemoryHit]] = {}
        for backend in self.backends:
            if query.preferences_only and not isinstance(backend, MarkdownIndexRetriever):
                continue
            for rank, hit in enumerate(backend.retrieve(query), 1):
                score, prior = combined.get(hit.memory_id, (0.0, hit))
                sources = tuple(dict.fromkeys(prior.sources + hit.sources))
                picked = prior if prior.text else hit
                combined[hit.memory_id] = score + 1 / (60 + rank), replace(picked, sources=sources)
        results = []
        remaining = query.budget
        for _, hit in sorted(combined.values(), key=lambda item: item[0], reverse=True)[:query.limit]:
            remaining -= len(hit.title) + 4
            if remaining <= 0:
                break
            text = hit.text[:remaining]
            results.append(replace(hit, text=text))
            remaining -= len(text)
        return results


class MemoryRetriever(HybridMemoryRetriever):
    def __init__(self, settings: Settings, db: Database, notes: MarkdownStore, vectors=None):
        configured = settings.csv("MEMORY_RETRIEVAL_BACKENDS", "markdown_index,sqlite_fts5,qdrant_vector")
        if "hybrid" in configured:
            configured = ("markdown_index", "sqlite_fts5", "qdrant_vector")
        backends = []
        if "markdown_index" in configured:
            backends.append(MarkdownIndexRetriever(notes))
        if "sqlite_fts5" in configured:
            backends.append(SqliteFts5Retriever(db))
        if "qdrant_vector" in configured and settings.flag("MEMORY_VECTOR_ENABLED", True):
            backends.append(QdrantVectorRetriever(vectors or VectorStore(settings)))
        super().__init__(backends)
