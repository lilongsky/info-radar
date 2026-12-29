"""Unit tests for daytime collect-only mode, alert gating, backup throttling, and settings toggles."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.issue import IssueKind
from inforadar.contracts.observation import AlertSignal, Fact, Observation
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.jobs import AppRuntime, run_cycle
from inforadar.entrypoints.jobs_ops import sync_and_cycle
from inforadar.entrypoints.sync_progress import should_run_cycle_backup
from inforadar.usecases.ask import ask_radar


def _ts_ms(year: int, month: int, day: int, hour: int, minute: int = 0, tz_offset_hours: int = 8) -> int:
    epoch = time.mktime((year, month, day, hour, minute, 0, 0, 0, 0)) - time.timezone
    return int((epoch - tz_offset_hours * 3600) * 1000)


class _Clock:
    def __init__(self, now_ms: int) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now

    def set_ms(self, now_ms: int) -> None:
        self._now = now_ms


class _CountingReader:
    def __init__(self, clock: _Clock, *, alert_severity: str | None = None) -> None:
        self._clock = clock
        self._alert_severity = alert_severity
        self.calls = 0

    def read(self, segments: Sequence[Any], glossary: Mapping[str, str]) -> Sequence[Observation]:
        self.calls += 1
        now = self._clock.now_ms()
        out: list[Observation] = []
        for s in segments:
            alert = (
                AlertSignal(triggered=True, category="security", severity=self._alert_severity, reason=s.text[:40], subject="sec")
                if self._alert_severity
                else None
            )
            out.append(
                Observation(
                    obs_id=f"obs-{s.segment_id}",
                    segment_id=s.segment_id,
                    segment_digest=s.digest,
                    cache_key=f"ck-{s.segment_id}",
                    reader_model="stub-reader",
                    prompt_ver="v1",
                    glossary_ver="v1",
                    facts=(Fact(claim=s.text[:80], subject="芯片发布", value="1"),),
                    alert=alert,
                    created_ms=now,
                )
            )
        return tuple(out)

    def discover(self, observations: Sequence[Observation], existing_topics: Sequence[Any]) -> Sequence[Any]:
        return ()


class _RecordingVecIndexer:
    def __init__(self) -> None:
        self.calls = 0

    def index_observations(self, observations: Sequence[Observation]) -> None:
        self.calls += len(observations)


class _NoopDelivery:
    is_shadow_sink = True

    def __init__(self) -> None:
        self.deadman_pings = 0

    def send_issue(self, issue: Any, dest: str) -> tuple[bool, str]:
        return True, "ok"

    def ping_deadman(self) -> tuple[bool, str]:
        self.deadman_pings += 1
        return True, "pong"


def _make_runtime(
    tmp_path: Path,
    now_ms: int,
    *,
    config: RuntimeConfig,
    reader: Any,
    vec_indexer: Any = None,
    delivery: Any = None,
    backup_fn: Any = None,
    wal_checkpoint_fn: Any = None,
    vector_store: Any = None,
) -> tuple[Any, Any, Any, AppRuntime]:
    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite")
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    web_root = tmp_path / "web"
    web_root.mkdir(parents=True, exist_ok=True)
    rt = AppRuntime(
        env="shadow",
        data_root=tmp_path,
        web_root=web_root,
        config=config,
        radar_store=SqliteRadarStore(r_conn),
        derived_store=SqliteDerivedStore(d_conn),
        ops_store=SqliteOpsStore(o_conn),
        object_store=None,
        clock=_Clock(now_ms),
        reader=reader,
        synthesizer=None,
        delivery=delivery or _NoopDelivery(),
        hybrid_search=None,
        budget=None,
        init_fn=lambda: {},
        bridge_v1_fn=lambda *_a: {"bridged": 1},
        rebuild_derived_fn=lambda: 0,
        restore_drill_fn=lambda *_a: {},
        erase_fn=lambda *_a: {},
        hindsight_fn=lambda *_a: {},
        wal_checkpoint_fn=wal_checkpoint_fn or (lambda: (0, 0, 0)),
        write_lock=threading.RLock(),
        vector_indexer=vec_indexer,
        vector_store=vector_store,
        backup_fn=backup_fn,
    )
    return r_conn, d_conn, o_conn, rt


def _ingest_hot_item(rt: AppRuntime, uid: str, text: str, ts_ms: int) -> Any:
    env = ArtifactEnvelope(
        uid=uid, source="rss", channel="tech", native_id=uid, rev=1,
        posted_ms=ts_ms, received_ms=ts_ms, known_ms=ts_ms,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title=text[:30], text=text),
    )
    return rt.radar_store.ingest_batch_with_checkpoint([env], "rss", "tech", ts_ms)[0]


def test_daytime_collect_only_and_evening_publish_and_re_skip(tmp_path: Path) -> None:
    day_14 = _ts_ms(2026, 12, 30, 14, 0, tz_offset_hours=8)
    eve_2205 = _ts_ms(2026, 12, 30, 22, 5, tz_offset_hours=8)
    eve_2235 = _ts_ms(2026, 12, 30, 22, 35, tz_offset_hours=8)
    clock = _Clock(day_14)
    reader = _CountingReader(clock, alert_severity="critical")
    vec = _RecordingVecIndexer()
    cfg = RuntimeConfig(env="shadow", cadence_modes=("mode_a",), tz_offset_hours=8, digest_pm_hour=22)
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, day_14, config=cfg, reader=reader, vec_indexer=vec)
    rt.clock = clock
    try:
        art = _ingest_hot_item(rt, "u-day-1", "量子芯片发布 CVE-2026-9999 严重漏洞", day_14)
        res_day = run_cycle(rt, respect_schedule=True)
        assert res_day["skipped_before_read"] is True
        assert res_day["skipped_redundant_cycle"] is True
        assert res_day["observations_saved"] == 0
        assert res_day["published_issues"] == []
        assert reader.calls == 0
        assert vec.calls == 0
        assert rt.derived_store.get_segments_for_artifact(art.a) == ()
        assert rt.derived_store.list_recent_observations(since_ms=0, limit=10) == ()
        ans = ask_radar("量子芯片", rt.radar_store, rt.derived_store, None, None, now_ms=day_14)
        assert len(ans.hits) == 0

        # Evening 22:05 -> full read & publish mode_a-pm, NO alert since enable_daytime_alerts=False
        clock.set_ms(eve_2205)
        res_eve = run_cycle(rt, respect_schedule=True)
        assert res_eve.get("skipped_before_read") is not True
        assert "2026-12-30-mode_a-pm" in res_eve["published_issues"]
        assert all("-alert" not in pid for pid in res_eve["published_issues"])
        assert reader.calls == 1
        assert vec.calls >= 1
        issued = rt.radar_store.list_issues(limit=10)
        assert all(iss.kind != IssueKind.ALERT for iss in issued)

        # Same evening 22:35 with another new artifact -> skipped BEFORE read
        _ingest_hot_item(rt, "u-eve-2", "深夜第二条更新", eve_2235)
        clock.set_ms(eve_2235)
        res_late = run_cycle(rt, respect_schedule=True)
        assert res_late["skipped_before_read"] is True
        assert reader.calls == 1
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_manual_overrides_and_alerts_enabled_daytime(tmp_path: Path) -> None:
    day_14 = _ts_ms(2026, 12, 30, 14, 0, tz_offset_hours=8)
    clock = _Clock(day_14)
    # 1) force_publish=True bypasses daytime collect-only gate
    reader1 = _CountingReader(clock)
    cfg = RuntimeConfig(env="shadow", cadence_modes=("mode_a",), tz_offset_hours=8, digest_pm_hour=22)
    r1, d1, o1, rt1 = _make_runtime(tmp_path / "m1", day_14, config=cfg, reader=reader1)
    rt1.clock = clock
    try:
        _ingest_hot_item(rt1, "u-fp-1", "手动强制出刊测试条目", day_14)
        res_fp = run_cycle(rt1, respect_schedule=True, force_publish=True)
        assert not res_fp.get("skipped_before_read")
        assert reader1.calls == 1
        assert any("manual-1400" in pid for pid in res_fp["published_issues"])
    finally:
        r1.close()
        d1.close()
        o1.close()

    # 2) respect_schedule=False bypasses daytime gate
    reader2 = _CountingReader(clock)
    r2, d2, o2, rt2 = _make_runtime(tmp_path / "m2", day_14, config=cfg, reader=reader2)
    rt2.clock = clock
    try:
        _ingest_hot_item(rt2, "u-rs-1", "无调度限制测试条目", day_14)
        res_rs = run_cycle(rt2, respect_schedule=False)
        assert not res_rs.get("skipped_before_read")
        assert reader2.calls == 1
        assert res_rs["published_issues"]
    finally:
        r2.close()
        d2.close()
        o2.close()

    # 3) enable_daytime_alerts=True reads & emits IssueKind.ALERT in daytime
    reader3 = _CountingReader(clock, alert_severity="critical")
    cfg_alert = RuntimeConfig(env="shadow", cadence_modes=("mode_a",), tz_offset_hours=8, digest_pm_hour=22, enable_daytime_alerts=True)
    r3, d3, o3, rt3 = _make_runtime(tmp_path / "m3", day_14, config=cfg_alert, reader=reader3)
    rt3.clock = clock
    try:
        _ingest_hot_item(rt3, "u-al-1", "严重 CVE-2026-8888 漏洞通报", day_14)
        res_al = run_cycle(rt3, respect_schedule=True)
        assert not res_al.get("skipped_before_read")
        assert reader3.calls == 1
        assert any("-mode_a-alert" in pid for pid in res_al["published_issues"])
    finally:
        r3.close()
        d3.close()
        o3.close()


def test_backup_throttle_and_compact_skip_on_collect_only(tmp_path: Path) -> None:
    day_14 = _ts_ms(2026, 12, 30, 14, 0, tz_offset_hours=8)
    backups_dir = tmp_path / "backups"
    snap_fresh = backups_dir / "snap-1"
    snap_fresh.mkdir(parents=True)
    (snap_fresh / "manifest.json").write_text(json.dumps({"created_ms": day_14 - 3 * 3_600_000}), encoding="utf-8")

    # Helper checks
    assert should_run_cycle_backup(tmp_path, {"skipped_before_read": True, "published_issues": []}, now_ms=day_14, interval_hours=12) is False
    assert should_run_cycle_backup(tmp_path, {"skipped_before_read": True, "published_issues": ["iss-1"]}, now_ms=day_14, interval_hours=12) is True
    assert should_run_cycle_backup(tmp_path, {"skipped_before_read": False, "published_issues": []}, now_ms=day_14, interval_hours=12) is True
    assert should_run_cycle_backup(tmp_path, {"skipped_before_read": True, "published_issues": []}, now_ms=day_14 + 10 * 3_600_000, interval_hours=12) is True

    class _VecSpy:
        def __init__(self) -> None:
            self.compacts = 0

        def compact_all_deltas(self) -> int:
            self.compacts += 1
            return 1

    vec_spy = _VecSpy()
    delivery = _NoopDelivery()
    backup_calls = 0
    wal_calls = 0

    def _backup() -> dict[str, Any]:
        nonlocal backup_calls
        backup_calls += 1
        return {"status": "ok"}

    def _wal() -> tuple[int, int, int]:
        nonlocal wal_calls
        wal_calls += 1
        return (0, 0, 0)

    cfg = RuntimeConfig(env="shadow", cadence_modes=("mode_a",), tz_offset_hours=8, digest_pm_hour=22, collect_only_backup_interval_hours=12)
    r_conn, d_conn, o_conn, rt = _make_runtime(
        tmp_path, day_14, config=cfg, reader=_CountingReader(_Clock(day_14)),
        vec_indexer=None, delivery=delivery, backup_fn=_backup, wal_checkpoint_fn=_wal, vector_store=vec_spy,
    )
    try:
        res_skip = sync_and_cycle(rt, v1_db="unused", backup=True)
        assert res_skip["cycle"]["skipped_before_read"] is True
        assert res_skip["backup"] == {"status": "skipped_collect_only"}
        assert backup_calls == 0
        assert "vectors_compacted" not in res_skip and vec_spy.compacts == 0
        assert wal_calls == 1
        assert delivery.deadman_pings == 1

        # Stale snapshot (>=12h) triggers backup
        (snap_fresh / "manifest.json").write_text(json.dumps({"created_ms": day_14 - 13 * 3_600_000}), encoding="utf-8")
        res_stale = sync_and_cycle(rt, v1_db="unused", backup=True)
        assert res_stale["backup"] == {"status": "ok"}
        assert backup_calls == 1
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_settings_api_daytime_toggles_roundtrip_and_validation(tmp_path: Path) -> None:
    day_14 = _ts_ms(2026, 12, 30, 14, 0, tz_offset_hours=8)
    cfg = RuntimeConfig(env="shadow", tz_offset_hours=8)
    r_conn, d_conn, o_conn, rt = _make_runtime(tmp_path, day_14, config=cfg, reader=_CountingReader(_Clock(day_14)))
    try:
        st, got = handle_api_request("GET", "/api/settings", "", b"", rt)
        assert st == 200
        assert got["enable_daytime_alerts"] is False
        assert got["read_only_when_due"] is True

        for bad in ({"enable_daytime_alerts": "yes"}, {"read_only_when_due": 1}):
            st_bad, _ = handle_api_request("PUT", "/api/settings", "", json.dumps(bad).encode("utf-8"), rt)
            assert st_bad == 400

        body = json.dumps({"enable_daytime_alerts": True, "read_only_when_due": False}).encode("utf-8")
        st_put, updated = handle_api_request("PUT", "/api/settings", "", body, rt)
        assert st_put == 200
        assert updated["enable_daytime_alerts"] is True
        assert updated["read_only_when_due"] is False

        st2, got2 = handle_api_request("GET", "/api/settings", "", b"", rt)
        assert st2 == 200
        assert got2["enable_daytime_alerts"] is True
        assert got2["read_only_when_due"] is False
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()
