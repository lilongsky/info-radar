"""Local embedding and hybrid search ports."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol


class EmbedderPort(Protocol):
    """Local embedding model port (gracefully reports unavailability)."""

    def model_version(self) -> str: ...

    def is_available(self) -> bool: ...

    def embed(self, texts: Sequence[str]) -> Sequence[tuple[float, ...]]: ...


class HybridSearchPort(Protocol):
    """3-way union hybrid search re-verified against RadarStorePort."""

    def search(
        self,
        query: str,
        limit: int = 20,
        now_ms: int | None = None,
    ) -> Sequence[tuple[int, float]]: ...
