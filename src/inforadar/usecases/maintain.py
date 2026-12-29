"""Usecase: cold archival, pin-safe media GC, derived rebuild, WAL checkpoint, sentinels."""

from __future__ import annotations

import datetime
import gzip
import json
import os
import tempfile
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SentinelSnapshot, SourceCoverage
from inforadar.contracts.observation import Observation
from inforadar.domain.admission import segment_artifact
from inforadar.domain.budget import detect_model_degradation, detect_silent_undercollection
from inforadar.domain.tokenizer import tokenize_for_fts
from inforadar.ports.clock import ClockPort
from inforadar.ports.store import DerivedStorePort, ObjectStorePort, OpsStorePort, RadarStorePort
from inforadar.usecases.collect_health import SOURCE_HEALTH_ALIASES

_MS_PER_DAY = 86_400_000


@dataclass(frozen=True)
class MaintenanceReport:
    """Summary of archival, media GC, derived rebuild, and sentinel checks."""

    archived_cold: int = 0
    pruned_stub: int = 0
    media_deleted: int = 0
    derived_segments_rebuilt: int = 0
    undercollection_alerts: tuple[str, ...] = ()
    sentinel_drift_detected: bool = False


def _iter_artifact_pages(
    radar_store: RadarStorePort, page_size: int = 1000, max_known_ms: int | None = None,
) -> Iterator[Sequence[ArtifactEnvelope]]:
    """Iterate artifacts via keyset pagination to bound memory usage."""
    page_fn = getattr(radar_store, "list_artifacts_page", None)
    if not callable(page_fn):
        yield radar_store.list_artifacts(since_known_ms=0, limit=10000)
        return
    cursor_ms, cursor_a = 0, 0
    while True:
        try:
            page = list(page_fn(since_known_ms=cursor_ms, after_a=cursor_a, limit=page_size, max_known_ms=max_known_ms))
        except TypeError:
            page = list(page_fn(since_known_ms=cursor_ms, after_a=cursor_a, limit=page_size))
        if not page:
            break
        yield page
        if len(page) < page_size:
            break
        last = page[-1]
        if last.a is None or (last.known_ms == cursor_ms and last.a <= cursor_a):
            break
        cursor_ms, cursor_a = last.known_ms, last.a


def archive_cold_artifacts(
    radar_store: RadarStorePort, clock: ClockPort, config: RuntimeConfig,
    archive_writer: Callable[[int, str], str] | None = None,
    archive_dir: Path | None = None, observations_archived: bool = False,
) -> MaintenanceReport:
    """Archive >120d hot artifacts safely without ever stubbing cited or private-by-default items."""
    now_ms = clock.now_ms()
    cutoff_ms = now_ms - (config.cold_days * _MS_PER_DAY)

    archived_cold = 0
    pruned_stub = 0
    for page in _iter_artifact_pages(radar_store, max_known_ms=cutoff_ms):
        for art in page:
            if art.a is None or art.storage != StorageTier.HOT or art.known_ms > cutoff_ms:
                continue
            is_cited = radar_store.is_artifact_cited(art.a)

            # Cited artifacts or private artifacts (by default) MUST NEVER be stubbed.
            must_preserve_cold = (
                is_cited
                or art.scope == ArtifactScope.LOCAL
                or (
                    art.scope == ArtifactScope.PRIVATE
                    and (config.private_raw_policy == "cold_archive" or not observations_archived)
                )
            )

            if must_preserve_cold:
                payload = art.body.model_dump_json() if art.body is not None else "{}"
                if archive_writer is not None:
                    ref = archive_writer(art.a, payload)
                elif archive_dir is not None:
                    archive_dir.mkdir(parents=True, exist_ok=True)
                    target = archive_dir / f"artifact_{art.a}.json.gz"
                    target.write_bytes(gzip.compress(payload.encode("utf-8"), compresslevel=6))
                    ref = f"archive/artifact_{art.a}.json.gz"
                else:
                    ref = f"archive/artifact_{art.a}.json.gz"
                radar_store.transition_artifact_storage(art.a, StorageTier.COLD, archive_ref=ref)
                archived_cold += 1
            else:
                # Uncited public artifact beyond cold_days (or explicitly opted-in private after obs backup).
                radar_store.transition_artifact_storage(art.a, StorageTier.STUB, archive_ref=None)
                pruned_stub += 1

    return MaintenanceReport(archived_cold=archived_cold, pruned_stub=pruned_stub)


def gc_unreferenced_media(
    radar_store: RadarStorePort, derived_store: DerivedStorePort,
    object_store: ObjectStorePort, candidate_hashes: Sequence[str],
) -> int:
    """Delete unreferenced media objects while protecting any cited artifact's media."""

    def _is_referenced(sha256: str) -> bool:
        for art_a in derived_store.find_artifacts_by_media(sha256=sha256):
            if radar_store.is_artifact_cited(art_a):
                return True
            art = radar_store.get_artifact(art_a)
            if art is not None and art.storage != StorageTier.STUB:
                return True
        return False

    deleted = 0
    for sha in dict.fromkeys(candidate_hashes):
        if object_store.delete_unreferenced(sha, _is_referenced):
            deleted += 1
    return deleted


def rebuild_derived_from_ledger(
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    clock: ClockPort,
) -> int:
    """Rebuild segments, FTS5 tokens, reply edges, and media index from radar.sqlite."""
    now_ms = clock.now_ms()
    rebuilt_segments = 0
    for page in _iter_artifact_pages(radar_store):
        for art in page:
            if art.a is None or art.storage != StorageTier.HOT or art.body is None:
                continue
            segs = segment_artifact(art)
            if segs:
                derived_store.save_segments(segs)
                rebuilt_segments += len(segs)
                for seg in segs:
                    tok = tokenize_for_fts(seg.text)
                    if tok:
                        derived_store.index_fts(seg.segment_id, art.a, tok, now_ms)
            if art.body.reply_to_native_id:
                derived_store.save_reply_edge(art.native_id, art.body.reply_to_native_id, "reply_to")
            if art.body.canonical_url:
                derived_store.save_reply_edge(art.native_id, art.body.canonical_url, "canonical_url")
            for media in art.body.media:
                derived_store.save_media_index(media.sha256, media.phash, art.a)
    return rebuilt_segments


def audit_health_and_sentinel(
    ops_store: OpsStorePort, clock: ClockPort, config: RuntimeConfig,
    sources: Sequence[str], current_sentinel: SentinelSnapshot | None = None,
    baseline_sentinel: SentinelSnapshot | None = None,
    wal_checkpoint_fn: Callable[[], None] | None = None,
) -> MaintenanceReport:
    """Run silent-undercollection audit, model degradation sentinel, and WAL truncate checkpoint."""
    now_ms = clock.now_ms()
    since_ms = max(0, now_ms - (28 * _MS_PER_DAY))
    alerts: list[str] = []

    for src in sources:
        windows = ops_store.list_source_health(src, since_ms)
        triggered, msgs = detect_silent_undercollection(windows, config)
        if triggered:
            alerts.extend(msgs)

    drift_detected = False
    if current_sentinel is not None and baseline_sentinel is not None:
        checked = detect_model_degradation(current_sentinel, baseline_sentinel, config)
        ops_store.record_sentinel_metric(checked)
        drift_detected = checked.drift_detected
        if drift_detected:
            alerts.append(f"model_sentinel:{checked.reason}")

    if wal_checkpoint_fn is not None:
        wal_checkpoint_fn()

    return MaintenanceReport(
        undercollection_alerts=tuple(alerts),
        sentinel_drift_detected=drift_detected,
    )


def summarize_coverage_snapshot(
    ops_store: OpsStorePort, clock: ClockPort, sources: Sequence[str],
    extra_sources: Sequence[SourceCoverage] = (),
) -> tuple[SourceCoverage, ...]:
    """Assemble latest SourceCoverage snapshot per source for Coverage receipt bar."""
    since_ms = max(0, clock.now_ms() - _MS_PER_DAY)
    bridge_hist = ops_store.list_source_health("v1_bridge", since_ms)
    bridge_ok = bool(bridge_hist and bridge_hist[-1].status == CoverageStatus.COMPLETE)
    out: dict[str, SourceCoverage] = {}
    for src in sources:
        hist = ops_store.list_source_health(src, since_ms)
        if hist:
            out[src] = hist[-1]
        elif (alias_hit := next((h[-1] for a in SOURCE_HEALTH_ALIASES.get(src, ()) if (h := ops_store.list_source_health(a, since_ms))), None)) is not None:
            out[src] = alias_hit.model_copy(update={"source": src})
        elif bridge_ok:
            out[src] = SourceCoverage(source=src, channel="*", status=CoverageStatus.COMPLETE, collected_count=0, note="近 24 小时正常（本窗口暂无新条目）")
        else:
            out[src] = SourceCoverage(source=src, channel="*", status=CoverageStatus.PARTIAL, collected_count=0, note="本周期未记录采样健康度")
    for extra in extra_sources:
        out[extra.source] = extra
    return tuple(out.values())


def _iter_observations_window(
    derived_store: DerivedStorePort, since_ms: int, until_ms: int | None = None, page_size: int = 500,
) -> Iterator[Observation]:
    """Yield observations created at >= since_ms (and < until_ms if provided)."""
    page_fn = getattr(derived_store, "list_recent_observations_page", None)
    if not callable(page_fn):
        for obs in derived_store.list_recent_observations(since_ms=since_ms, limit=5000):
            if obs.created_ms >= since_ms and (until_ms is None or obs.created_ms < until_ms):
                yield obs
        return
    before_ms: int | None = None
    before_id = ""
    while True:
        page = list(page_fn(since_ms=since_ms, before_ms=before_ms, before_obs_id=before_id, limit=page_size))
        if not page:
            break
        for obs in page:
            if obs.created_ms >= since_ms and (until_ms is None or obs.created_ms < until_ms):
                yield obs
        if len(page) < page_size:
            break
        last = page[-1]
        if before_ms == last.created_ms and before_id == last.obs_id:
            break
        before_ms, before_id = last.created_ms, last.obs_id


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=f".{target.name}.", suffix=".tmp", delete=False) as fh:
            tmp_path = fh.name
            os.chmod(tmp_path, 0o600)
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def archive_observations_monthly(
    derived_store: DerivedStorePort, archive_dir: Path, now_ms: int, *, lookback_days: int = 180,
) -> dict[str, int]:
    """Deduplicate and atomically merge observations into UTC YYYY-MM .jsonl.gz files (0o600)."""
    since_ms = max(0, int(now_ms) - max(1, int(lookback_days)) * _MS_PER_DAY)
    grouped: dict[str, dict[str, str]] = {}
    for obs in _iter_observations_window(derived_store, since_ms):
        dt = datetime.datetime.fromtimestamp(obs.created_ms / 1000.0, tz=datetime.timezone.utc)
        month_key = f"{dt.year:04d}-{dt.month:02d}"
        grouped.setdefault(month_key, {})[obs.obs_id] = obs.model_dump_json()

    obs_dir = Path(archive_dir) / "observations"
    months_written = 0
    newly_archived = 0
    for month_key in sorted(grouped):
        target = obs_dir / f"{month_key}.jsonl.gz"
        existing: dict[str, str] = {}
        if target.is_file():
            for line in gzip.decompress(target.read_bytes()).decode("utf-8").splitlines():
                if not line.strip():
                    continue
                try:
                    oid = str(json.loads(line).get("obs_id") or "")
                except ValueError:
                    continue
                if oid:
                    existing[oid] = line
        added = 0
        for oid, payload in grouped[month_key].items():
            if oid not in existing:
                existing[oid] = payload
                added += 1
        if added > 0:
            body = ("\n".join(existing[k] for k in sorted(existing)) + "\n").encode("utf-8")
            _atomic_write_bytes(target, gzip.compress(body, compresslevel=6))
            months_written += 1
            newly_archived += added
    return {"months_written": months_written, "observations_archived": newly_archived}


def compute_sentinel_snapshot(
    derived_store: DerivedStorePort, window_day: str, *, since_ms: int, until_ms: int, source_type: str = "all",
) -> SentinelSnapshot:
    """Compute structural output metrics for model degradation sentinel auditing."""
    obs_list = list(_iter_observations_window(derived_store, since_ms, until_ms))
    if not obs_list:
        return SentinelSnapshot(
            window_day=window_day, source_type=source_type,
            voices_per_1k_segments=0.0, rebuttal_ratio=0.0,
            multi_speaker_retention=0.0, unknown_ratio=0.0,
        )
    seg_count = max(1, len({o.segment_id for o in obs_list}))
    total_obs = float(len(obs_list))
    total_voices = sum(len(o.voices) for o in obs_list)
    rebuttals = sum(1 for o in obs_list if any(v.dispute.strip() for v in o.voices))
    multi_spk = sum(1 for o in obs_list if len({v.speaker_id or v.speaker_role.value for v in o.voices}) >= 2)
    unknowns = sum(1 for o in obs_list if any(u != "local_scope_cloud_blocked" for u in o.unknowns))
    return SentinelSnapshot(
        window_day=window_day, source_type=source_type,
        voices_per_1k_segments=(total_voices / float(seg_count)) * 1000.0,
        rebuttal_ratio=min(1.0, rebuttals / total_obs),
        multi_speaker_retention=min(1.0, multi_spk / total_obs),
        unknown_ratio=min(1.0, unknowns / total_obs),
    )
