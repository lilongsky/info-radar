"""Local zero-container search adapters (FTS5, NumPy vector shards, Ollama, Hybrid)."""

from inforadar.adapters.search.fts_index import FtsIndexAdapter
from inforadar.adapters.search.hybrid import HybridSearchAdapter
from inforadar.adapters.search.ollama_embed import (
    EmbedderUnavailableError,
    OllamaEmbedder,
)
from inforadar.adapters.search.vector_store import DailyVectorStore, VectorMeta

__all__ = [
    "DailyVectorStore",
    "EmbedderUnavailableError",
    "FtsIndexAdapter",
    "HybridSearchAdapter",
    "OllamaEmbedder",
    "VectorMeta",
]
