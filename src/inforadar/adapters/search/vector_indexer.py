"""Idempotent day-scoped bge-m3 vector indexer backed by DailyVectorStore."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

from inforadar.adapters.search.ollama_embed import EmbedderUnavailableError
from inforadar.adapters.search.vector_store import DailyVectorStore, VectorMeta
from inforadar.contracts.observation import Observation
from inforadar.ports.search import EmbedderPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort

_MAX_DOC_CHARS = 1200


def _build_observation_text(obs: Observation) -> str:
    """Build canonical searchable text from an observation's facts and voices."""
    parts: list[str] = []
    seen: set[str] = set()
    for raw in (
        *(x for f in obs.facts for x in (f.subject, f.claim, f.quote)),
        *(x for v in obs.voices for x in (v.position, v.rationale, v.quote)),
    ):
        txt = (raw or "").strip()
        if txt and txt not in seen:
            seen.add(txt)
            parts.append(txt)
    return "\n".join(parts)[:_MAX_DOC_CHARS]


class ObservationVectorIndexer:
    """Indexes Observations into daily vector shards without retaining all-history state."""

    def __init__(
        self,
        radar_store: RadarStorePort,
        derived_store: DerivedStorePort,
        vector_store: DailyVectorStore,
        embedder: EmbedderPort,
    ) -> None:
        self._radar = radar_store
        self._derived = derived_store
        self._vectors = vector_store
        self._embedder = embedder

    def _load_existing_for_days(self, days: set[str]) -> set[str]:
        found: set[str] = set()
        base = self._vectors.base_dir
        if not base.is_dir():
            return found
        for day in days:
            paths = [base / f"{day}.meta.json", *base.glob(f"{day}.delta-*.meta.json")]
            for meta_path in paths:
                if not meta_path.is_file():
                    continue
                try:
                    raw = json.loads(meta_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    continue
                if isinstance(raw, list):
                    found.update(str(it["obs_id"]) for it in raw if isinstance(it, Mapping) and "obs_id" in it)
        return found

    def _resolve_segment_map(self, needed_seg_ids: set[str], supplied: Mapping[str, int] | None) -> dict[str, int]:
        resolved: dict[str, int] = {str(k): int(v) for k, v in (supplied or {}).items() if k and v is not None}
        missing = {sid for sid in needed_seg_ids if sid and sid not in resolved}
        if not missing:
            return resolved
        bulk_map_fn = getattr(self._derived, "get_segment_artifact_map", None)
        if callable(bulk_map_fn):
            fetched = bulk_map_fn(sorted(missing))
            for sid, art_a in fetched.items():
                if art_a is not None:
                    resolved[str(sid)] = int(art_a)
                    missing.discard(str(sid))
            return resolved
        list_page = getattr(self._radar, "list_artifacts_page", None)
        if callable(list_page):
            since_known, after_a = 0, 0
            while missing and (page := list_page(since_known_ms=since_known, after_a=after_a, limit=1000)):
                for art in page:
                    if art.a is None:
                        continue
                    for seg in self._derived.get_segments_for_artifact(art.a):
                        resolved[seg.segment_id] = art.a
                        missing.discard(seg.segment_id)
                if len(page) < 1000 or page[-1].a is None:
                    break
                since_known, after_a = page[-1].known_ms, page[-1].a
        else:
            for art in self._radar.list_artifacts(since_known_ms=0, limit=5000):
                if art.a is None:
                    continue
                for seg in self._derived.get_segments_for_artifact(art.a):
                    resolved[seg.segment_id] = art.a
                    missing.discard(seg.segment_id)
        return resolved

    def _maybe_unload(self, unload_after: bool, attempted_embed: bool) -> None:
        if not (unload_after and attempted_embed):
            return
        unload_fn = getattr(self._embedder, "unload", None)
        if callable(unload_fn):
            try:
                unload_fn()
            except Exception:
                pass

    def index_observations(
        self,
        observations: Sequence[Observation],
        *,
        batch_size: int = 16,
        seg_to_a: Mapping[str, int] | None = None,
        unload_after: bool = False,
    ) -> int:
        """Embed and append missing observations as daily delta shards (day-scoped dedup)."""
        if not observations:
            return 0

        target_days = {DailyVectorStore.day_for_ms(o.created_ms) for o in observations}
        existing = self._load_existing_for_days(target_days)
        candidates: list[tuple[Observation, str]] = []
        seen_batch: set[str] = set()
        for obs in observations:
            if obs.obs_id in existing or obs.obs_id in seen_batch:
                continue
            text = _build_observation_text(obs)
            if text:
                seen_batch.add(obs.obs_id)
                candidates.append((obs, text))
        if not candidates:
            return 0

        resolved = self._resolve_segment_map({o.segment_id for o, _ in candidates}, seg_to_a)
        ready = [(o, t, resolved[o.segment_id]) for o, t in candidates if o.segment_id in resolved]
        if not ready:
            return 0

        try:
            if not self._embedder.is_available():
                return 0
        except (EmbedderUnavailableError, OSError, RuntimeError):
            return 0

        total_indexed = 0
        step = max(1, int(batch_size))
        try:
            for start in range(0, len(ready), step):
                chunk = ready[start : start + step]
                try:
                    vectors = self._embedder.embed([t for _, t, _ in chunk])
                except (EmbedderUnavailableError, OSError, RuntimeError, ValueError):
                    return total_indexed
                if len(vectors) != len(chunk):
                    return total_indexed
                by_day: dict[str, tuple[list[Sequence[float]], list[VectorMeta]]] = {}
                for (obs, _text, art_a), vec in zip(chunk, vectors):
                    vecs, metas = by_day.setdefault(DailyVectorStore.day_for_ms(obs.created_ms), ([], []))
                    vecs.append(vec)
                    metas.append(VectorMeta(artifact_a=art_a, obs_id=obs.obs_id, created_ms=obs.created_ms))
                for day, (vecs, metas) in by_day.items():
                    self._vectors.append_delta(day, vecs, metas)
                    existing.update(m.obs_id for m in metas)
                    total_indexed += len(metas)
            return total_indexed
        finally:
            self._maybe_unload(unload_after, total_indexed > 0)

    def backfill_missing(
        self,
        limit: int = 5000,
        *,
        compact: bool = True,
        chunk_size: int = 200,
        batch_size: int = 16,
        unload_after: bool = False,
    ) -> int:
        """Stream observations in bounded chunks until `limit` new vectors added or exhausted."""
        max_add = max(1, int(limit))
        step = max(1, min(int(chunk_size), 200))
        added = 0
        list_page = getattr(self._radar, "list_artifacts_page", None)
        try:
            if callable(list_page):
                since_known, after_a = 0, 0
                while added < max_add:
                    arts = list_page(since_known_ms=since_known, after_a=after_a, limit=step)
                    if not arts:
                        break
                    seg_map: dict[str, int] = {}
                    for art in arts:
                        if art.a is None:
                            continue
                        for seg in self._derived.get_segments_for_artifact(art.a):
                            seg_map[seg.segment_id] = art.a
                    if seg_map:
                        obs_chunk = self._derived.list_observations_for_segments(list(seg_map))
                        added += self.index_observations(
                            obs_chunk[: max_add - added] if len(obs_chunk) > (max_add - added) else obs_chunk,
                            batch_size=batch_size, seg_to_a=seg_map, unload_after=False,
                        )
                    if len(arts) < step or arts[-1].a is None:
                        break
                    since_known, after_a = arts[-1].known_ms, arts[-1].a
            else:
                obs_list = self._derived.list_recent_observations(since_ms=0, limit=max_add)
                for start in range(0, len(obs_list), step):
                    if added >= max_add:
                        break
                    added += self.index_observations(
                        obs_list[start : start + step], batch_size=batch_size, unload_after=False
                    )
            if compact and added > 0:
                self._vectors.compact_all_deltas()
            return added
        finally:
            self._maybe_unload(unload_after, added > 0)
