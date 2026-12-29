"""Usecase: preference-blind segmentation, AIMD sliding-window read, FTS5/graph/vector indexing."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass

from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import Observation
from inforadar.domain.admission import compute_read_cache_key, needs_blind_read, segment_artifact
from inforadar.domain.effort import choose_read_effort, has_debate_cues
from inforadar.domain.tokenizer import tokenize_for_fts
from inforadar.ports.budget import BudgetPort
from inforadar.ports.clock import ClockPort
from inforadar.ports.reader import BlindReaderPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort

ESTIMATED_BATCH_USD_MICRO = 250
_TRANSIENT_MARKERS = ("429", "502", "503", "504", "timeout", "transient", "transport", "empty")


@dataclass(frozen=True)
class ReadReport:
    """Summary of segmenting, blind reading, and derived indexing."""

    artifacts_scanned: int
    segments_created: int
    skipped_cached: int
    local_skipped_cloud: int
    observations_saved: int
    budget_halted: bool = False
    failed_batches: int = 0


def _is_transient_error(exc: Exception) -> bool:
    detail = f"{type(exc).__name__} {exc}".lower()
    return any(marker in detail for marker in _TRANSIENT_MARKERS)


class _AimdController:
    """Pure-Python AIMD concurrency window (zero httpx dependency)."""

    def __init__(self, max_workers: int) -> None:
        self.max_workers = max(1, int(max_workers))
        self.target = self.max_workers if self.max_workers <= 4 else min(self.max_workers, max(2, (self.max_workers + 1) // 2))
        self._success_streak = 0

    def on_success(self) -> None:
        self._success_streak += 1
        if self._success_streak >= max(3, self.target):
            self.target = min(self.max_workers, self.target + 1)
            self._success_streak = 0

    def on_transient_error(self) -> None:
        self.target = max(1, self.target // 2)
        self._success_streak = 0


def _save_observations_batch(derived_store: DerivedStorePort, observations: Sequence[Observation]) -> None:
    if not observations:
        return
    batch_fn = getattr(derived_store, "save_observations", None)
    if callable(batch_fn):
        batch_fn(observations)
    else:
        for obs in observations:
            derived_store.save_observation(obs)


def _index_artifact_derived(
    artifact: ArtifactEnvelope, segments: Sequence[Segment], derived_store: DerivedStorePort, clock: ClockPort,
) -> None:
    if artifact.a is None or artifact.body is None:
        return
    now_ms = clock.now_ms()
    fts_entries = [(seg.segment_id, artifact.a, tok, now_ms) for seg in segments if (tok := tokenize_for_fts(seg.text))]
    if fts_entries:
        batch_fts = getattr(derived_store, "index_fts_batch", None)
        if callable(batch_fts):
            batch_fts(fts_entries)
        else:
            for seg_id, art_a, tokenized, ts in fts_entries:
                derived_store.index_fts(seg_id, art_a, tokenized, ts)
    if artifact.body.reply_to_native_id:
        derived_store.save_reply_edge(artifact.native_id, artifact.body.reply_to_native_id, "reply_to")
    if artifact.body.canonical_url:
        derived_store.save_reply_edge(artifact.native_id, artifact.body.canonical_url, "canonical_url")
    for media in artifact.body.media:
        derived_store.save_media_index(media.sha256, media.phash, artifact.a)


def _deterministic_local_observation(
    seg: Segment, now_ms: int, prompt_ver: str = "local-v1", glossary_ver: str = "local-v1",
) -> Observation:
    model = "local-only-no-cloud"
    return Observation(
        obs_id=f"obs-local-{seg.segment_id}", segment_id=seg.segment_id, segment_digest=seg.digest,
        cache_key=compute_read_cache_key(seg.digest, model, prompt_ver, glossary_ver),
        reader_model=model, prompt_ver=prompt_ver, glossary_ver=glossary_ver,
        facts=(), voices=(), unknowns=("local_scope_cloud_blocked",), created_ms=now_ms,
    )


def _find_existing_obs_ids(derived_store: DerivedStorePort, segment_ids: Sequence[str]) -> set[str]:
    if not segment_ids:
        return set()
    batch_fn = getattr(derived_store, "list_existing_observation_segment_ids", None)
    if callable(batch_fn):
        return set(batch_fn(segment_ids))
    return {sid for sid in segment_ids if derived_store.has_any_observation(sid)}


def _call_reader_safe(
    reader: BlindReaderPort, batch: list[Segment], glossary: Mapping[str, str], dynamic_effort: bool,
) -> tuple[Sequence[Observation] | None, Exception | None]:
    try:
        read_with_eff = getattr(reader, "read_with_effort", None)
        if dynamic_effort and callable(read_with_eff):
            texts = [s.text for s in batch]
            roles = {r for s in batch for r in s.speaker_roles}
            eff = choose_read_effort(sum(len(t) for t in texts), max((len(t) for t in texts), default=0), len(roles), has_debate_cues(texts))
            return (read_with_eff(batch, glossary, eff), None)
        return (reader.read(batch, glossary), None)
    except Exception as exc:
        return (None, exc)


def _collect_unread_segments(
    radar_store: RadarStorePort, derived_store: DerivedStorePort, clock: ClockPort, config: RuntimeConfig,
    *, since_known_ms: int, limit: int, manual_reread: bool, budget: BudgetPort | None,
) -> tuple[int, int, int, list[Segment], list[Segment]]:
    """Paginate via list_artifacts_page so >limit cached artifacts never starve new items (P1-06)."""
    max_seg_chars = int(getattr(config, "max_segment_chars", 800))
    page_fn = getattr(radar_store, "list_artifacts_page", None)
    page_size = max(1, min(1000, limit))
    cursor_ms, cursor_a = since_known_ms, 0
    scanned = segs_created = skipped_cached = 0
    cloud_q: list[Segment] = []
    local_q: list[Segment] = []

    while True:
        if callable(page_fn):
            page = list(page_fn(since_known_ms=cursor_ms, after_a=cursor_a, limit=page_size))
        else:
            page = list(radar_store.list_artifacts(since_known_ms=since_known_ms, limit=limit))
        if not page:
            break
        scanned += len(page)
        page_segs: list[Segment] = []
        for art in page:
            if art.a is None or art.storage != StorageTier.HOT or art.body is None:
                continue
            existing = derived_store.get_segments_for_artifact(art.a)
            segs = list(existing) if existing else list(segment_artifact(art, max_segment_chars=max_seg_chars))
            if not existing and segs:
                derived_store.save_segments(segs)
                segs_created += len(segs)
                _index_artifact_derived(art, segs, derived_store, clock)
            page_segs.extend(segs)

        existing_obs = _find_existing_obs_ids(derived_store, [s.segment_id for s in page_segs])
        for seg in page_segs:
            if not needs_blind_read(seg.segment_id in existing_obs, force_reread=manual_reread):
                skipped_cached += 1
                continue
            if budget is not None and budget.is_quarantined(seg.segment_id):
                continue
            (local_q if seg.scope == ArtifactScope.LOCAL else cloud_q).append(seg)

        if not callable(page_fn) or len(page) < page_size or (len(cloud_q) + len(local_q)) >= limit:
            break
        last = page[-1]
        if last.a is None or (last.known_ms == cursor_ms and last.a <= cursor_a):
            break
        cursor_ms, cursor_a = last.known_ms, last.a

    return scanned, segs_created, skipped_cached, cloud_q, local_q


def _pack_read_batches(segments: Sequence[Segment], max_segments: int, max_chars: int) -> list[list[Segment]]:
    cap_n, cap_c = max(1, int(max_segments)), max(1, int(max_chars))
    batches: list[list[Segment]] = []
    cur: list[Segment] = []
    cur_chars = 0
    for seg in segments:
        seg_len = len(seg.text)
        if cur and (len(cur) >= cap_n or cur_chars + seg_len > cap_c):
            batches.append(cur)
            cur, cur_chars = [], 0
        if not cur and seg_len > cap_c:
            batches.append([seg])
            continue
        cur.append(seg)
        cur_chars += seg_len
    if cur:
        batches.append(cur)
    return batches


def run_blind_read(
    radar_store: RadarStorePort, derived_store: DerivedStorePort, reader: BlindReaderPort,
    clock: ClockPort, config: RuntimeConfig, glossary: Mapping[str, str] | None = None,
    since_known_ms: int = 0, limit: int = 5000, manual_reread: bool = False,
    budget: BudgetPort | None = None, local_reader: BlindReaderPort | None = None,
    vector_sink: Callable[[Sequence[Observation]], None] | None = None,
    on_progress: Callable[[int, int, int], None] | None = None,
) -> ReadReport:
    """Segment hot artifacts, skip cached segments, and run BlindRead with AIMD sliding concurrency."""
    active_glossary = dict(glossary or {})
    scanned, segs_created, skipped_cached, cloud_queue, local_queue = _collect_unread_segments(
        radar_store, derived_store, clock, config,
        since_known_ms=since_known_ms, limit=limit, manual_reread=manual_reread, budget=budget,
    )
    local_skipped_cloud = 0
    saved_obs_count = 0
    saved_obs_ids: set[str] = set()
    saved_seg_ids: list[str] = []
    if local_queue:
        if local_reader is not None:
            local_obs = list(local_reader.read(local_queue, active_glossary))
        else:
            now_ms = clock.now_ms()
            local_obs = [_deterministic_local_observation(s, now_ms) for s in local_queue]
            local_skipped_cloud = len(local_queue)
        _save_observations_batch(derived_store, local_obs)
        saved_obs_count += len(local_obs)
        if vector_sink is not None:
            for obs in local_obs:
                saved_obs_ids.add(obs.obs_id)
                saved_seg_ids.append(obs.segment_id)

    budget_halted = False
    failed_batches = 0
    batches_done = 0
    max_workers = max(1, int(config.cloud_gateway_concurrency))
    dynamic_effort = bool(getattr(config, "dynamic_effort_enabled", True))
    aimd = _AimdController(max_workers)
    batches = _pack_read_batches(cloud_queue, max(1, int(config.batch_segments)), max(400, int(getattr(config, "batch_max_chars", 3200))))
    reader_owns_budget = bool(getattr(reader, "owns_budget", False))
    active_holds: set[str] = set()

    def _emit_progress() -> None:
        if on_progress is not None:
            try:
                on_progress(batches_done, len(batches), saved_obs_count)
            except Exception:
                pass

    def _reserve_batch(idx: int, batch: list[Segment]) -> str | None:
        assert all(s.scope != ArtifactScope.LOCAL for s in batch), "LOCAL segment cannot leave host"
        spend_id = f"read-{clock.now_ms()}-{idx}"
        if budget is not None:
            if not budget.check_budget(ESTIMATED_BATCH_USD_MICRO, for_backfill=False).allowed:
                return None
            if not reader_owns_budget:
                if not budget.reserve(spend_id, "blind_reader", ESTIMATED_BATCH_USD_MICRO):
                    return None
                active_holds.add(spend_id)
        return spend_id

    def _handle_outcome(
        spend_id: str, batch: list[Segment], obs_batch: Sequence[Observation] | None, err: Exception | None,
    ) -> None:
        nonlocal failed_batches, budget_halted, saved_obs_count
        if err is not None or obs_batch is None:
            failed_batches += 1
            is_budget_err = err is not None and type(err).__name__ == "MagpieBudgetError"
            is_transient = err is not None and _is_transient_error(err)
            if budget is not None and not reader_owns_budget:
                if spend_id in active_holds:
                    budget.settle(spend_id, 0)
                    active_holds.discard(spend_id)
                if not is_budget_err and not is_transient:
                    for seg in batch:
                        budget.record_failure(seg.segment_id, str(err)[:200])
            if is_budget_err:
                budget_halted = True
            elif is_transient:
                aimd.on_transient_error()
            return
        aimd.on_success()
        if budget is not None and not reader_owns_budget and spend_id in active_holds:
            budget.settle(spend_id, min(ESTIMATED_BATCH_USD_MICRO, 350 * len(batch)))
            active_holds.discard(spend_id)
        _save_observations_batch(derived_store, obs_batch)
        saved_obs_count += len(obs_batch)
        if vector_sink is not None:
            for obs in obs_batch:
                saved_obs_ids.add(obs.obs_id)
                saved_seg_ids.append(obs.segment_id)

    try:
        if batches and max_workers == 1:
            for idx, batch in enumerate(batches):
                spend_id = _reserve_batch(idx, batch)
                if spend_id is None:
                    budget_halted = True
                    break
                obs_batch, err = _call_reader_safe(reader, batch, active_glossary, dynamic_effort)
                _handle_outcome(spend_id, batch, obs_batch, err)
                batches_done += 1
                _emit_progress()
                if budget_halted:
                    break
        elif batches:
            next_idx = 0
            in_flight: dict[Future[tuple[Sequence[Observation] | None, Exception | None]], tuple[str, list[Segment]]] = {}
            with ThreadPoolExecutor(max_workers=min(max_workers, len(batches))) as pool:
                while in_flight or (not budget_halted and next_idx < len(batches)):
                    while not budget_halted and next_idx < len(batches) and len(in_flight) < aimd.target:
                        spend_id = _reserve_batch(next_idx, batches[next_idx])
                        if spend_id is None:
                            budget_halted = True
                            break
                        batch = batches[next_idx]
                        next_idx += 1
                        in_flight[pool.submit(_call_reader_safe, reader, batch, active_glossary, dynamic_effort)] = (spend_id, batch)
                    if not in_flight:
                        break
                    done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                    for fut in done:
                        spend_id, batch = in_flight.pop(fut)
                        obs_batch, err = fut.result()
                        _handle_outcome(spend_id, batch, obs_batch, err)
                        batches_done += 1
                        _emit_progress()
    finally:
        if budget is not None and active_holds:
            for stranded_id in list(active_holds):
                budget.settle(stranded_id, 0)
            active_holds.clear()

    if vector_sink is not None and saved_obs_ids:
        uniq_segs = list(dict.fromkeys(saved_seg_ids))
        for idx in range(0, len(uniq_segs), 200):
            chunk_obs = [o for o in derived_store.list_observations_for_segments(uniq_segs[idx : idx + 200]) if o.obs_id in saved_obs_ids]
            if chunk_obs:
                vector_sink(chunk_obs)

    return ReadReport(
        artifacts_scanned=scanned, segments_created=segs_created, skipped_cached=skipped_cached,
        local_skipped_cloud=local_skipped_cloud, observations_saved=saved_obs_count,
        budget_halted=budget_halted, failed_batches=failed_batches,
    )
