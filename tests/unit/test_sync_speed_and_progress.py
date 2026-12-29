"""Unit tests for packed read batching, concurrent native collection, env tuning, and sync progress."""

from __future__ import annotations

import stat
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.bootstrap import build_runtime
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import Observation
from inforadar.entrypoints.sync_progress import (
    PROGRESS_FILENAME,
    clear_sync_progress,
    read_sync_progress,
    write_sync_progress,
)
from inforadar.usecases.collect_native import run_native_collectors
from inforadar.usecases.read import _pack_read_batches, run_blind_read


class _FixedClock:
    def __init__(self, ts_ms: int = 1_767_000_000_000) -> None:
        self.ts_ms = ts_ms

    def now_ms(self) -> int:
        return self.ts_ms


def _seg(sid: str, length: int) -> Segment:
    text = "x" * length
    return Segment(
        segment_id=sid, artifact_a=1, artifact_uid="u1", source="coolapk", channel="c1",
        scope=ArtifactScope.PUBLIC, posted_ms=1000, text=text, speaker_roles=("author",),
        span_start=0, span_end=length, digest=f"dig-{sid}",
    )


def _art(uid: str, text: str = "hello", source: str = "rss") -> ArtifactEnvelope:
    return ArtifactEnvelope(
        uid=uid, source=source, channel="feed", native_id=uid, rev=1,
        posted_ms=1_767_000_000_000, received_ms=1_767_000_000_000, known_ms=1_767_000_000_000,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title=text[:20], text=text),
    )


def test_pack_read_batches_respects_count_chars_and_oversized() -> None:
    assert _pack_read_batches([], 12, 3200) == []

    short = [_seg(f"s{i}", 10) for i in range(15)]
    packed_short = _pack_read_batches(short, 12, 3200)
    assert [len(b) for b in packed_short] == [12, 3]

    long_segs = [_seg(f"l{i}", 1500) for i in range(3)]
    packed_long = _pack_read_batches(long_segs, 12, 3200)
    assert [len(b) for b in packed_long] == [2, 1]

    mixed = [_seg("a", 100), _seg("huge", 5000), _seg("b", 100)]
    packed_mixed = _pack_read_batches(mixed, 12, 3200)
    assert [[s.segment_id for s in b] for b in packed_mixed] == [["a"], ["huge"], ["b"]]

    lead_huge = [_seg("huge0", 4000), _seg("tail", 50)]
    assert [[s.segment_id for s in b] for b in _pack_read_batches(lead_huge, 12, 3200)] == [["huge0"], ["tail"]]

    exact = [_seg("e1", 1600), _seg("e2", 1600), _seg("e3", 1)]
    assert [[s.segment_id for s in b] for b in _pack_read_batches(exact, 12, 3200)] == [["e1", "e2"], ["e3"]]


@pytest.mark.parametrize("concurrency", [1, 4])
def test_run_blind_read_packing_and_on_progress(tmp_path: Path, concurrency: int) -> None:
    init_databases(tmp_path)
    r_conn, d_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite")
    try:
        radar, derived = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn)
        envs = [_art(f"u-{i}", text="a" * 300, source="coolapk") for i in range(6)]
        radar.ingest_batch_with_checkpoint(envs, "test", "c1", 1000)

        seen_batch_sizes: list[int] = []
        progress_events: list[tuple[int, int, int]] = []
        lock = threading.Lock()

        class _MockReader:
            def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
                with lock:
                    seen_batch_sizes.append(len(segments))
                return tuple(
                    Observation(
                        obs_id=f"obs-{s.segment_id}", segment_id=s.segment_id, segment_digest=s.digest,
                        cache_key=f"ck-{s.segment_id}", reader_model="mock", prompt_ver="v1",
                        glossary_ver="g1", facts=(), voices=(), created_ms=1_767_000_000_000,
                    )
                    for s in segments
                )

        def _on_progress(done: int, total: int, saved: int) -> None:
            progress_events.append((done, total, saved))
            if done == 1:
                raise RuntimeError("progress callback error must be swallowed")

        cfg = RuntimeConfig(
            env="shadow", batch_segments=12, batch_max_chars=650,
            cloud_gateway_concurrency=concurrency,
        )
        rep = run_blind_read(radar, derived, _MockReader(), _FixedClock(), cfg, on_progress=_on_progress)
        assert rep.observations_saved == 6 and rep.failed_batches == 0
        # Each artifact is 300 chars -> max 2 per batch under batch_max_chars=650
        assert sorted(seen_batch_sizes) == [2, 2, 2]
        assert [d for d, _, _ in progress_events] == [1, 2, 3]
        assert all(t == 3 for _, t, _ in progress_events)
        assert progress_events[-1] == (3, 3, 6)
    finally:
        r_conn.close()
        d_conn.close()


def test_runtime_config_defaults_and_bootstrap_env_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    defaults = RuntimeConfig()
    assert defaults.batch_segments == 12
    assert defaults.batch_max_chars == 3200
    assert defaults.cloud_gateway_concurrency == 6

    data_root = tmp_path / "boot"
    init_databases(data_root)
    monkeypatch.setenv("INFORADAR_BATCH_SEGMENTS", "20")
    monkeypatch.setenv("INFORADAR_BATCH_MAX_CHARS", "6400")
    monkeypatch.setenv("INFORADAR_CLOUD_CONCURRENCY", "9")
    rt = build_runtime(env="shadow", data_root=data_root, offline=True)
    try:
        assert rt.config.batch_segments == 20
        assert rt.config.batch_max_chars == 6400
        assert rt.config.cloud_gateway_concurrency == 9
    finally:
        if rt.close_fn is not None:
            rt.close_fn()

    monkeypatch.setenv("INFORADAR_BATCH_SEGMENTS", "999")
    monkeypatch.setenv("INFORADAR_BATCH_MAX_CHARS", "10")
    monkeypatch.setenv("INFORADAR_CLOUD_CONCURRENCY", "0")
    rt_clamped = build_runtime(env="shadow", data_root=data_root, offline=True)
    try:
        assert rt_clamped.config.batch_segments == 32
        assert rt_clamped.config.batch_max_chars == 400
        assert rt_clamped.config.cloud_gateway_concurrency == 1
    finally:
        if rt_clamped.close_fn is not None:
            rt_clamped.close_fn()

    monkeypatch.setenv("INFORADAR_BATCH_SEGMENTS", "not-an-int")
    monkeypatch.setenv("INFORADAR_BATCH_MAX_CHARS", "bad")
    monkeypatch.setenv("INFORADAR_CLOUD_CONCURRENCY", "bad")
    rt_bad = build_runtime(env="shadow", data_root=data_root, offline=True)
    try:
        assert rt_bad.config.batch_segments == 12
        assert rt_bad.config.batch_max_chars == 3200
        assert rt_bad.config.cloud_gateway_concurrency == 6
    finally:
        if rt_bad.close_fn is not None:
            rt_bad.close_fn()


def test_run_native_collectors_concurrent_fetch_serial_ingest_and_isolation(tmp_path: Path) -> None:
    init_databases(tmp_path)
    r_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    try:
        main_tid = threading.get_ident()
        real_radar = SqliteRadarStore(r_conn)
        real_ops = SqliteOpsStore(o_conn)
        ingest_threads: list[int] = []
        ingest_order: list[str] = []
        health_threads: list[int] = []
        commit_threads: list[int] = []
        kv_threads: list[int] = []
        done_events: list[tuple[str, int, int]] = []
        seen_defer: list[bool] = []
        barrier = threading.Barrier(2, timeout=2.0)

        class _TrackedRadar:
            def ingest_batch_with_checkpoint(self, *args: Any, **kwargs: Any) -> Any:
                ingest_threads.append(threading.get_ident())
                ingest_order.append(str(kwargs.get("stream") or ""))
                return real_radar.ingest_batch_with_checkpoint(*args, **kwargs)

        class _TrackedOps:
            def record_source_health(self, *args: Any, **kwargs: Any) -> Any:
                health_threads.append(threading.get_ident())
                return real_ops.record_source_health(*args, **kwargs)

        class _TrackedKv:
            def set_collector_kv(self, k: str, v: str) -> None:
                kv_threads.append(threading.get_ident())

        @dataclass
        class _Res:
            source: str
            artifacts: tuple[ArtifactEnvelope, ...] = ()
            fetched_count: int = 1
            errors: tuple[str, ...] = ()
            cursor_updates: dict[str, str] = field(default_factory=dict)
            on_commit: list[Any] = field(default_factory=list)

        class _SlowCollector:
            def __init__(self, name: str, wait_barrier: bool = True) -> None:
                self.name = name
                self.wait_barrier = wait_barrier

            def collect(self, *, limit: int = 100, defer_archive: bool = False) -> _Res:
                seen_defer.append(defer_archive)
                if self.wait_barrier:
                    barrier.wait()
                time.sleep(0.05)
                return _Res(
                    source=self.name,
                    artifacts=(_art(f"{self.name}-1", source=self.name),),
                    cursor_updates={f"{self.name}:cur": "1"},
                    on_commit=[lambda: commit_threads.append(threading.get_ident())],
                )

        class _BrokenCollector:
            def collect(self, *, limit: int = 100) -> _Res:
                raise RuntimeError("boom")

        class _DisabledCollector:
            enabled = False

            def collect(self, *, limit: int = 100) -> _Res:
                raise AssertionError("disabled collector must not run")

        class _AsyncCollector:
            async def collect_all(self, *, limit_per_channel: int = 100) -> list[ArtifactEnvelope]:
                return [_art("tg-1", source="telegram")]

        collectors = {
            "src_a": _SlowCollector("src_a", wait_barrier=True),
            "broken": _BrokenCollector(),
            "disabled": _DisabledCollector(),
            "src_b": _SlowCollector("src_b", wait_barrier=True),
            "telegram": _AsyncCollector(),
        }

        def _on_done(name: str, done: int, total: int) -> None:
            assert threading.get_ident() == main_tid
            done_events.append((name, done, total))
            if name == "src_a":
                raise RuntimeError("callback boom")

        res = run_native_collectors(
            collectors, radar_store=_TrackedRadar(), ops_store=_TrackedOps(),  # type: ignore[arg-type]
            clock=_FixedClock(), config=RuntimeConfig(env="shadow"),
            source_config_store=_TrackedKv(), on_source_done=_on_done,
        )
        assert res["total_ingested"] == 3
        assert res["sources"]["src_a"]["ingested_count"] == 1
        assert res["sources"]["src_b"]["ingested_count"] == 1
        assert res["sources"]["telegram"]["ingested_count"] == 1
        assert res["sources"]["broken"]["status"] == "unavailable"
        assert res["sources"]["disabled"]["status"] == "skipped"
        assert seen_defer == [True, True]
        assert ingest_order == ["native:src_a", "native:src_b", "native:telegram"]
        assert all(tid == main_tid for tid in ingest_threads + health_threads + commit_threads + kv_threads)
        assert done_events == [("src_a", 1, 5), ("broken", 2, 5), ("disabled", 3, 5), ("src_b", 4, 5), ("telegram", 5, 5)]
    finally:
        r_conn.close()
        o_conn.close()


def test_sync_progress_atomic_write_read_clear_and_staleness(tmp_path: Path) -> None:
    missing = tmp_path / "does-not-exist"
    write_sync_progress(None, active=True, stage="read", label="x")
    write_sync_progress(missing, active=True, stage="read", label="x")
    clear_sync_progress(missing, now_ms=10)
    assert read_sync_progress(None) is None
    assert read_sync_progress(missing) is None
    assert not missing.exists()

    data_root = tmp_path / "live"
    data_root.mkdir()
    write_sync_progress(
        data_root, active=True, stage="read", label="盲读中", detail="2/5 批",
        done=2, total=5, started_ms=1000, now_ms=5000,
    )
    marker = data_root / PROGRESS_FILENAME
    assert marker.is_file()
    assert stat.S_IMODE(marker.stat().st_mode) == 0o600
    assert list(data_root.glob(".sync_progress.*.tmp")) == []

    loaded = read_sync_progress(data_root, now_ms=6000, max_stale_ms=5000)
    assert loaded == {
        "active": True, "stage": "read", "label": "盲读中", "detail": "2/5 批",
        "done": 2, "total": 5, "started_ms": 1000, "updated_ms": 5000,
    }
    assert read_sync_progress(data_root, now_ms=10_001, max_stale_ms=5000) is None

    clear_sync_progress(data_root, now_ms=20_000)
    cleared = read_sync_progress(data_root, now_ms=20_000)
    assert cleared == {
        "active": False, "stage": "idle", "label": "", "detail": "",
        "done": 0, "total": 0, "started_ms": 0, "updated_ms": 20_000,
    }

    clear_sync_progress(data_root)
    assert read_sync_progress(data_root, now_ms=999_999_999) == {
        "active": False, "stage": "idle", "label": "", "detail": "",
        "done": 0, "total": 0, "started_ms": 0, "updated_ms": 0,
    }

    marker.write_text("{corrupt json", encoding="utf-8")
    assert read_sync_progress(data_root) is None
    marker.write_text("[1, 2, 3]", encoding="utf-8")
    assert read_sync_progress(data_root) is None
