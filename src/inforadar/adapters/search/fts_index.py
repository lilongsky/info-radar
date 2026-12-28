"""FTS5 index adapter wrapping DerivedStorePort with an injected tokenizer."""

from __future__ import annotations

from collections.abc import Callable, Sequence

from inforadar.ports.store import DerivedStorePort


class FtsIndexAdapter:
    """Indexes and queries FTS5 documents without importing domain directly."""

    def __init__(
        self,
        derived_store: DerivedStorePort,
        tokenize_fn: Callable[[str], str],
    ) -> None:
        self._store = derived_store
        self._tokenize = tokenize_fn

    def index_document(
        self,
        doc_id: str,
        artifact_a: int,
        text: str,
        created_ms: int,
    ) -> None:
        """Tokenize text deterministically and write it to the FTS5 index."""
        tokenized = self._tokenize(text)
        if not tokenized.strip():
            return
        self._store.index_fts(
            doc_id=doc_id,
            artifact_a=artifact_a,
            tokenized_text=tokenized,
            created_ms=created_ms,
        )

    def search(
        self,
        query: str,
        limit: int = 50,
    ) -> Sequence[tuple[str, int, float]]:
        """Tokenize query and execute FTS5 lexical search."""
        tokenized = self._tokenize(query).strip()
        if not tokenized:
            return ()
        return self._store.search_fts(tokenized_query=tokenized, limit=limit)
