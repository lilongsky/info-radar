"""Usecase: batched artifact ingestion, revision sweeps, and source health recording."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.artifact import ArtifactEnvelope
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SourceCoverage
from inforadar.ports.clock import ClockPort
from inforadar.ports.source import ArtifactSourcePort
from inforadar.ports.store import OpsStorePort, RadarStorePort


@dataclass(frozen=True)
class IngestReport:
    """Result summary of an ingestion or V1 bridge batch."""

    stream: str
    ingested_count: int
    revision_count: int
    cursor: str | None
    coverage: SourceCoverage


class _CoverageCounter:
    """Streaming O(1) memory counter replacing retained ArtifactEnvelope lists."""

    __slots__ = ("count", "with_comments", "with_subtitles", "with_ocr")

    def __init__(self) -> None:
        self.count = 0
        self.with_comments = 0
        self.with_subtitles = 0
        self.with_ocr = 0

    def add_one(self, art: ArtifactEnvelope) -> None:
        self.count += 1
        if art.body is None:
            return
        if art.body.hot_comments:
            self.with_comments += 1
        if art.body.subtitles:
            self.with_subtitles += 1
        if art.body.ocr_texts or any(m.ocr_text for m in art.body.media):
            self.with_ocr += 1

    def add_batch(self, artifacts: Sequence[ArtifactEnvelope]) -> None:
        for art in artifacts:
            self.add_one(art)

    def to_coverage(self, source_name: str, expected_median: float = 0.0) -> SourceCoverage:
        denom = float(self.count) if self.count > 0 else 1.0
        status = CoverageStatus.COMPLETE if self.count > 0 else CoverageStatus.PARTIAL
        return SourceCoverage(
            source=source_name,
            channel="*",
            status=status,
            collected_count=self.count,
            expected_median=expected_median,
            comment_nonempty_rate=(self.with_comments / denom) if self.count > 0 else None,
            subtitle_rate=(self.with_subtitles / denom) if self.count > 0 else None,
            ocr_nonempty_rate=(self.with_ocr / denom) if self.count > 0 else None,
            note="" if self.count > 0 else "本窗口无新增入库条目",
        )


def ingest_from_source(
    source_port: ArtifactSourcePort,
    radar_store: RadarStorePort,
    ops_store: OpsStorePort,
    clock: ClockPort,
    config: RuntimeConfig,
    stream: str,
    source_name: str = "default",
    max_items: int = 1000,
    sweep_revisions_since_ms: int | None = None,
) -> IngestReport:
    """Fetch artifacts in bounded batches and commit artifact + checkpoint atomically."""
    batch_size = min(config.ingest_batch_size, max(1, max_items))
    ckpt = radar_store.get_checkpoint(stream)
    cursor = ckpt[0] if ckpt else None

    total_ingested = 0
    counter = _CoverageCounter()
    per_source: dict[str, _CoverageCounter] = {}
    start_ms = clock.now_ms()

    def _record_counters(batch_arts: Sequence[ArtifactEnvelope]) -> None:
        for art in batch_arts:
            counter.add_one(art)
            src_key = art.source or source_name
            per_source.setdefault(src_key, _CoverageCounter()).add_one(art)

    while total_ingested < max_items:
        remaining = min(batch_size, max_items - total_ingested)
        batch, next_cursor = source_port.fetch_batch(cursor=cursor, limit=remaining)
        raw_count = int(getattr(source_port, "last_raw_row_count", len(batch)))
        if not batch:
            if next_cursor is not None and next_cursor != cursor:
                radar_store.ingest_batch_with_checkpoint(
                    artifacts=(), stream=stream, cursor=next_cursor, ok_ms=clock.now_ms(),
                )
                cursor = next_cursor
                if raw_count < remaining:
                    break
                continue
            break
        ok_ms = clock.now_ms()
        cursor_to_save = next_cursor if next_cursor is not None else (cursor or "")
        stored = radar_store.ingest_batch_with_checkpoint(
            artifacts=batch, stream=stream, cursor=cursor_to_save, ok_ms=ok_ms,
        )
        _record_counters(stored)
        total_ingested += len(stored)
        cursor = cursor_to_save
        if next_cursor is None or raw_count < remaining:
            break
        if (ok_ms - start_ms) >= (config.ingest_flush_seconds * 1000) and total_ingested >= batch_size:
            break

    rev_count = 0
    if sweep_revisions_since_ms is not None:
        revs = source_port.sweep_revisions(since_ms=sweep_revisions_since_ms, limit=batch_size)
        if revs:
            ok_ms = clock.now_ms()
            stored_revs = radar_store.ingest_batch_with_checkpoint(
                artifacts=revs, stream=f"{stream}:revisions", cursor=str(ok_ms), ok_ms=ok_ms,
            )
            rev_count = len(stored_revs)
            _record_counters(stored_revs)

    now_ms = clock.now_ms()
    for src_key, src_counter in per_source.items():
        ops_store.record_source_health(src_counter.to_coverage(src_key), now_ms)
    coverage = counter.to_coverage(source_name)
    if source_name not in per_source:
        ops_store.record_source_health(coverage, now_ms)
    return IngestReport(
        stream=stream, ingested_count=total_ingested, revision_count=rev_count,
        cursor=cursor, coverage=coverage,
    )


def ingest_artifacts_direct(
    artifacts: Sequence[ArtifactEnvelope],
    radar_store: RadarStorePort,
    ops_store: OpsStorePort,
    clock: ClockPort,
    config: RuntimeConfig,
    stream: str = "direct",
    source_name: str = "direct",
) -> IngestReport:
    """Ingest an in-memory artifact sequence (used by offline replay/tests) in batches."""
    batch_size = config.ingest_batch_size
    total = 0
    counter = _CoverageCounter()
    for idx in range(0, len(artifacts), batch_size):
        chunk = artifacts[idx : idx + batch_size]
        stored = radar_store.ingest_batch_with_checkpoint(
            artifacts=chunk, stream=stream, cursor=str(idx + len(chunk)), ok_ms=clock.now_ms(),
        )
        counter.add_batch(stored)
        total += len(stored)

    coverage = counter.to_coverage(source_name)
    ops_store.record_source_health(coverage, clock.now_ms())
    return IngestReport(
        stream=stream, ingested_count=total, revision_count=0,
        cursor=str(total), coverage=coverage,
    )
