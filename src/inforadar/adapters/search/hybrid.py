"""3-way union hybrid search re-verified against authoritative RadarStorePort."""

from __future__ import annotations

from collections.abc import Sequence

from inforadar.adapters.search.fts_index import FtsIndexAdapter
from inforadar.adapters.search.ollama_embed import EmbedderUnavailableError
from inforadar.adapters.search.vector_store import DailyVectorStore
from inforadar.contracts.artifact import ArtifactScope, StorageTier
from inforadar.ports.search import EmbedderPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort


class HybridSearchAdapter:
    """Combines FTS5 + reply/media provenance graph + vector shards with store verification."""

    def __init__(
        self,
        radar_store: RadarStorePort,
        derived_store: DerivedStorePort,
        fts_index: FtsIndexAdapter,
        *,
        vector_store: DailyVectorStore | None = None,
        embedder: EmbedderPort | None = None,
        allowed_scopes: frozenset[ArtifactScope] | None = None,
        max_age_ms: int | None = None,
        include_historical_vectors: bool = False,
    ) -> None:
        self._radar = radar_store
        self._derived = derived_store
        self._fts = fts_index
        self._vectors = vector_store
        self._embedder = embedder
        self._allowed_scopes = allowed_scopes
        self._max_age_ms = max_age_ms
        self._include_historical = include_historical_vectors

    def _expand_graph(self, seed_artifacts: Sequence[int]) -> list[tuple[int, float]]:
        expanded: dict[int, float] = {}
        for a in seed_artifacts:
            art = self._radar.get_artifact(a)
            if art is None:
                continue
            neighbors = self._derived.get_reply_neighbors(art.native_id, depth=2)
            for nid in neighbors:
                nbr = self._radar.get_latest_artifact(art.source, art.channel, nid)
                if nbr is not None and nbr.a is not None and nbr.a != a:
                    expanded[nbr.a] = max(expanded.get(nbr.a, 0.0), 0.7)
            if art.body is not None:
                for media in art.body.media:
                    same_media = self._derived.find_artifacts_by_media(
                        sha256=media.sha256, phash=media.phash
                    )
                    for ma in same_media:
                        if ma != a:
                            expanded[ma] = max(expanded.get(ma, 0.0), 0.6)
        return sorted(expanded.items(), key=lambda x: x[1], reverse=True)

    def _vector_candidates(
        self,
        query: str,
        limit: int,
        now_ms: int | None,
    ) -> list[tuple[int, float]]:
        if self._vectors is None or self._embedder is None:
            return []
        if not self._embedder.is_available():
            return []
        try:
            vecs = self._embedder.embed([query])
        except (EmbedderUnavailableError, RuntimeError, OSError):
            return []
        if not vecs:
            return []
        hits = self._vectors.search(
            vecs[0],
            limit=limit,
            now_ms=now_ms,
            include_historical=self._include_historical,
        )
        return [(a, score) for a, _obs_id, score in hits if score > 0.0]

    def _verify_candidate(self, a: int, now_ms: int | None) -> int | None:
        art = self._radar.get_artifact(a)
        if art is None:
            return None
        latest = self._radar.get_latest_artifact(art.source, art.channel, art.native_id)
        target = latest if latest is not None else art
        if target.a is None or target.storage == StorageTier.STUB:
            return None
        if self._allowed_scopes is not None and target.scope not in self._allowed_scopes:
            return None
        if self._max_age_ms is not None and now_ms is not None:
            ts = target.posted_ms if target.posted_ms is not None else target.received_ms
            if now_ms - ts > self._max_age_ms:
                return None
        return target.a

    def search(
        self,
        query: str,
        limit: int = 20,
        now_ms: int | None = None,
    ) -> Sequence[tuple[int, float]]:
        """Execute 3-way union search and re-verify revision, scope, and expiry."""
        pool_limit = max(limit * 3, 30)
        fused: dict[int, float] = {}

        # 1. Lexical FTS5
        fts_hits = self._fts.search(query, limit=pool_limit)
        fts_artifacts: list[int] = []
        for rank, (_doc_id, artifact_a, _bm25) in enumerate(fts_hits):
            fused[artifact_a] = fused.get(artifact_a, 0.0) + 1.0 / (60.0 + rank)
            if artifact_a not in fts_artifacts:
                fts_artifacts.append(artifact_a)

        # 2. Vector shards (clean fallback if unavailable)
        vec_hits = self._vector_candidates(query, limit=pool_limit, now_ms=now_ms)
        for rank, (artifact_a, score) in enumerate(vec_hits):
            bonus = max(0.0, score) * 0.25
            fused[artifact_a] = fused.get(artifact_a, 0.0) + 1.0 / (60.0 + rank) + bonus

        # 3. Reply and media provenance graph from top seeds
        seeds = fts_artifacts[:10] + [a for a, _s in vec_hits[:10] if a not in fts_artifacts]
        for rank, (nbr_a, weight) in enumerate(self._expand_graph(seeds)):
            fused[nbr_a] = fused.get(nbr_a, 0.0) + (weight / (60.0 + rank))

        verified: dict[int, float] = {}
        for raw_a, score in sorted(fused.items(), key=lambda item: item[1], reverse=True):
            canon_a = self._verify_candidate(raw_a, now_ms=now_ms)
            if canon_a is None:
                continue
            verified[canon_a] = max(verified.get(canon_a, 0.0), score)

        ranked = sorted(verified.items(), key=lambda item: item[1], reverse=True)
        return tuple(ranked[: max(1, int(limit))])
