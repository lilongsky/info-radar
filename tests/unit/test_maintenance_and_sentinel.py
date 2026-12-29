"""Unit tests for full nightly maintenance, sentinels, OpsStore helpers, WAL backup (Py3.9), and launchd plist."""

from __future__ import annotations

import datetime
import gzip
import json
import stat
import subprocess
import sys
from pathlib import Path

from inforadar.adapters.sqlite import (
    SqliteDerivedStore,
    SqliteOpsStore,
    SqliteRadarStore,
    init_databases,
    open_sqlite,
)
from inforadar.adapters.vision import ContentAddressedObjectStore
from inforadar.bootstrap import build_runtime
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, MediaAttachment, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SentinelSnapshot, SourceCoverage
from inforadar.contracts.observation import EvidenceKind, Observation, Provenance, SpeakerRole, Voice
from inforadar.usecases.maintain import archive_observations_monthly, compute_sentinel_snapshot
from inforadar.usecases.maintain_ops import MAINTENANCE_STATUS_FILENAME, run_full_maintenance
from ops.backup import run_backup, sync_snapshot_to_nas
from ops.setup_production import MANAGED_PLISTS, _render_plist

_DAY_MS = 86_400_000


class _FixedClock:
    def __init__(self, ts_ms: int) -> None:
        self.ts_ms = ts_ms

    def now_ms(self) -> int:
        return self.ts_ms


def _utc_ms(y: int, m: int, d: int, h: int = 12) -> int:
    return int(datetime.datetime(y, m, d, h, tzinfo=datetime.timezone.utc).timestamp() * 1000)


def _obs(
    oid: str, seg_id: str, created_ms: int, *, voices: tuple[Voice, ...] = (), unknowns: tuple[str, ...] = (),
) -> Observation:
    return Observation(
        obs_id=oid, segment_id=seg_id, segment_digest=f"d-{oid}", cache_key=f"c-{oid}",
        reader_model="cloud-v1", prompt_ver="v1", glossary_ver="g1",
        facts=(), voices=voices, unknowns=unknowns, created_ms=created_ms,
    )


def _seed_obs(derived: SqliteDerivedStore, obs_list: list[Observation]) -> None:
    segs = [
        Segment(
            segment_id=o.segment_id, artifact_a=1, artifact_uid="u1", source="rss", channel="c",
            scope=ArtifactScope.PUBLIC, posted_ms=o.created_ms, text="seed",
            speaker_roles=("author",), span_start=0, span_end=4, digest=o.segment_digest,
        )
        for o in obs_list
    ]
    derived.save_segments(segs)
    derived.save_observations(obs_list)


def _voice(spk: str, dispute: str = "") -> Voice:
    return Voice(
        speaker_id=spk, speaker_role=SpeakerRole.GROUP_MEMBER, position="pos", rationale="rat",
        dispute=dispute, evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND,
    )


def test_ops_store_maintenance_methods(tmp_path: Path) -> None:
    init_databases(tmp_path)
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    try:
        ops = SqliteOpsStore(o_conn)
        ops.record_sentinel_metric(SentinelSnapshot(
            window_day="2026-12-28", source_type="all",
            voices_per_1k_segments=100.0, rebuttal_ratio=0.2,
            multi_speaker_retention=0.5, unknown_ratio=0.1,
        ))
        ops.record_sentinel_metric(SentinelSnapshot(
            window_day="2026-12-29", source_type="video",
            voices_per_1k_segments=90.0, rebuttal_ratio=0.1,
            multi_speaker_retention=0.4, unknown_ratio=0.2, drift_detected=True, reason="drift",
        ))
        assert [s.window_day for s in ops.list_sentinel_metrics()] == ["2026-12-29", "2026-12-28"]
        assert [s.window_day for s in ops.list_sentinel_metrics(source_type="video")] == ["2026-12-29"]

        ops.set_alert_state("undercollection:rss", "firing", 1000)
        ops.set_alert_state("sentinel:drift", "resolved", 2000)
        assert ops.list_alert_states() == (
            ("sentinel:drift", "resolved", 2000),
            ("undercollection:rss", "firing", 1000),
        )

        # Spend release: only stale held rows updated.
        ops.hold_spend("stale", "2026-12-28", "main", "m", 500, created_ms=100)
        ops.hold_spend("fresh", "2026-12-29", "main", "m", 500, created_ms=10_000)
        ops.hold_spend("done", "2026-12-28", "main", "m", 500, created_ms=100)
        ops.settle_spend("done", 250, settled_ms=200)
        assert ops.release_stale_held_spends(older_than_ms=5000, settled_ms=12_000) == 1
        assert ops.get_daily_spend_usd_micro("2026-12-28") == 250
        assert ops.get_daily_spend_usd_micro("2026-12-29") == 500

        # Quarantine counts & clearing (including LIKE wildcard safety).
        ops.record_quarantine_strike("disc:1", "err", 100, max_strikes=1)
        ops.record_quarantine_strike("disc:2", "err", 900, max_strikes=1)
        ops.record_quarantine_strike("disc_other:3", "err", 100, max_strikes=1)
        ops.record_quarantine_strike("batch:1", "err", 100, max_strikes=3)  # strike 1 only
        assert ops.count_quarantined() == 3
        assert ops.clear_stale_quarantine(prefix="disc:", older_than_ms=500) == 1
        assert ops.count_quarantined() == 2
        assert ops.clear_stale_quarantine(prefix="disc_") == 1
        assert ops.count_quarantined() == 1
        assert ops.clear_stale_quarantine() == 1
        assert ops.count_quarantined() == 0
    finally:
        o_conn.close()


def test_archive_observations_monthly_dedup_and_0600(tmp_path: Path) -> None:
    init_databases(tmp_path)
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    try:
        derived = SqliteDerivedStore(d_conn)
        nov_ms = _utc_ms(2026, 11, 15)
        dec_ms = _utc_ms(2026, 12, 20)
        obs_nov = _obs("o-nov", "s1", nov_ms)
        obs_dec1 = _obs("o-dec1", "s2", dec_ms)
        obs_dec2 = _obs("o-dec2", "s3", dec_ms + 1000)
        _seed_obs(derived, [obs_nov, obs_dec1])

        arch = tmp_path / "archive"
        r1 = archive_observations_monthly(derived, arch, _utc_ms(2026, 12, 30))
        assert r1 == {"months_written": 2, "observations_archived": 2}
        dec_file = arch / "observations" / "2026-12.jsonl.gz"
        assert dec_file.is_file() and stat.S_IMODE(dec_file.stat().st_mode) == 0o600

        # Idempotent second run.
        r2 = archive_observations_monthly(derived, arch, _utc_ms(2026, 12, 30))
        assert r2 == {"months_written": 0, "observations_archived": 0}

        # Incremental merge adds only new obs_id without losing existing line.
        _seed_obs(derived, [obs_dec2])
        r3 = archive_observations_monthly(derived, arch, _utc_ms(2026, 12, 30))
        assert r3 == {"months_written": 1, "observations_archived": 1}
        lines = gzip.decompress(dec_file.read_bytes()).decode("utf-8").splitlines()
        assert sorted(json.loads(line)["obs_id"] for line in lines) == ["o-dec1", "o-dec2"]
    finally:
        d_conn.close()


def test_compute_sentinel_snapshot_metrics(tmp_path: Path) -> None:
    init_databases(tmp_path)
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    try:
        derived = SqliteDerivedStore(d_conn)
        day_start = _utc_ms(2026, 12, 29, 0)
        empty = compute_sentinel_snapshot(derived, "2026-12-29", since_ms=day_start, until_ms=day_start + _DAY_MS)
        assert empty.voices_per_1k_segments == 0.0 and empty.unknown_ratio == 0.0

        o1 = _obs("o1", "s1", day_start + 1000, voices=(_voice("u1"), _voice("u2", dispute="diff")), unknowns=("gap",))
        o2 = _obs("o2", "s2", day_start + 2000, voices=(_voice("u1"),), unknowns=("local_scope_cloud_blocked",))
        _seed_obs(derived, [o1, o2])
        snap = compute_sentinel_snapshot(derived, "2026-12-29", since_ms=day_start, until_ms=day_start + _DAY_MS)
        assert snap.voices_per_1k_segments == 1500.0
        assert snap.rebuttal_ratio == 0.5
        assert snap.multi_speaker_retention == 0.5
        assert snap.unknown_ratio == 0.5  # excludes local_scope_cloud_blocked
    finally:
        d_conn.close()


def test_run_full_maintenance_gc_sentinel_alert_dedup_and_status(tmp_path: Path) -> None:
    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite")
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    try:
        radar, derived, ops = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn), SqliteOpsStore(o_conn)
        obj_store = ContentAddressedObjectStore(tmp_path / "objects")
        now_ms = _utc_ms(2026, 12, 30, 3)
        old_ms = now_ms - (150 * _DAY_MS)
        day_start = _utc_ms(2026, 12, 30, 0)

        keep_sha = obj_store.put_bytes(b"referenced-media")
        drop_sha = obj_store.put_bytes(b"orphan-media")
        radar.ingest_batch_with_checkpoint([
            ArtifactEnvelope(
                uid="u-keep", source="rss", channel="c", native_id="n1", rev=1,
                posted_ms=old_ms, received_ms=old_ms, known_ms=old_ms,
                scope=ArtifactScope.PRIVATE, storage=StorageTier.HOT,
                body=ArtifactBody(text="private old", media=(MediaAttachment(sha256=keep_sha, mime_type="image/png"),)),
            ),
            ArtifactEnvelope(
                uid="u-pub", source="rss", channel="c", native_id="n2", rev=1,
                posted_ms=old_ms, received_ms=old_ms, known_ms=old_ms,
                scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
                body=ArtifactBody(text="public old"),
            ),
        ], "s", "cur", old_ms)
        derived.save_media_index(keep_sha, None, 1)

        # Baseline (14d before today) has strong voices; today drops sharply -> drift!
        base_obs = [
            _obs(f"ob-{i}", f"sb-{i}", day_start - (2 + i) * _DAY_MS, voices=(_voice("a"), _voice("b", dispute="x")), unknowns=("u",))
            for i in range(4)
        ]
        today_obs = _obs("ot", "st", day_start + 1000, voices=(), unknowns=())
        _seed_obs(derived, [*base_obs, today_obs])
        # Undercollection: 2 consecutive windows <30% median.
        ops.record_source_health(SourceCoverage(source="rss", status=CoverageStatus.PARTIAL, collected_count=1, expected_median=100.0), now_ms - 1000)
        ops.record_source_health(SourceCoverage(source="rss", status=CoverageStatus.PARTIAL, collected_count=1, expected_median=100.0), now_ms - 500)
        ops.hold_spend("stale-hold", "2026-12-28", "main", "m", 100, created_ms=now_ms - 2 * _DAY_MS)

        class _FakeVec:
            def compact_all_deltas(self) -> int:
                return 2

        cfg = RuntimeConfig(env="shadow", cold_days=120)
        res1 = run_full_maintenance(
            radar, derived, ops, obj_store, _FixedClock(now_ms), cfg,
            data_root=tmp_path, vector_store=_FakeVec(),
            wal_checkpoint_fn=lambda: (0, 0, 0), prune_backups_fn=lambda: 1,
        )
        assert res1["observations_archived"] == 5
        assert res1["archived_cold"] == 1 and res1["pruned_stub"] == 1
        assert res1["media_deleted"] == 1
        assert obj_store.exists(keep_sha) and not obj_store.exists(drop_sha)
        assert res1["sentinel_drift_detected"] is True
        assert sorted(res1["alerts_fired"]) == ["sentinel:drift", "undercollection:rss"]
        assert res1["alerts_resolved"] == []
        assert res1["stale_holds_released"] == 1
        assert res1["vectors_compacted"] == 2
        assert res1["wal_checkpoint"] == [0, 0, 0]
        assert res1["pruned_backups"] == 1

        status_path = tmp_path / MAINTENANCE_STATUS_FILENAME
        assert status_path.is_file() and stat.S_IMODE(status_path.stat().st_mode) == 0o600

        # Second run with same firing conditions -> zero duplicate firing alerts.
        res2 = run_full_maintenance(
            radar, derived, ops, obj_store, _FixedClock(now_ms), cfg, data_root=tmp_path,
        )
        assert res2["alerts_fired"] == [] and res2["alerts_resolved"] == []

        # Third run after healthy windows & matching today obs -> alerts resolve!
        ops.record_source_health(SourceCoverage(source="rss", status=CoverageStatus.COMPLETE, collected_count=90, expected_median=100.0), now_ms + 10)
        ops.record_source_health(SourceCoverage(source="rss", status=CoverageStatus.COMPLETE, collected_count=95, expected_median=100.0), now_ms + 20)
        _seed_obs(derived, [
            _obs("ot2", "st2", day_start + 2000, voices=(_voice("a"), _voice("b", dispute="x")), unknowns=("u",)),
        ])
        # Replace today's snapshot cleanly with healthy metrics using a new day without drift.
        next_day = now_ms + _DAY_MS
        next_start = day_start + _DAY_MS
        _seed_obs(derived, [
            _obs("on1", "sn1", next_start + 1000, voices=(_voice("a"), _voice("b", dispute="x")), unknowns=("u",)),
        ])
        res3 = run_full_maintenance(
            radar, derived, ops, obj_store, _FixedClock(next_day), cfg, data_root=tmp_path,
        )
        assert "undercollection:rss" in res3["alerts_resolved"]
        assert "sentinel:drift" in res3["alerts_resolved"]
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_backup_wal_delete_mode_verified_on_system_python39_and_nas_sync(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    # Write a row while in WAL mode so -wal exists on source.
    r_conn = open_sqlite(data_root / "radar.sqlite")
    r_conn.execute("PRAGMA journal_mode=WAL;")
    Radar = SqliteRadarStore(r_conn)
    Radar.ingest_batch_with_checkpoint([
        ArtifactEnvelope(
            uid="u-wal", source="rss", channel="c", native_id="n1", rev=1,
            posted_ms=1000, received_ms=1000, known_ms=1000,
            scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
            body=ArtifactBody(text="wal test"),
        ),
    ], "s", "c1", 1000)

    try:
        backup_root = tmp_path / "backups"
        manifest = run_backup(data_root, backup_root, snapshot_id="snap_py39")
        snap_dir = Path(manifest.snapshot_dir)

        # Verify with system /usr/bin/python3 (Python 3.9) if available.
        py39 = Path("/usr/bin/python3")
        if py39.is_file():
            repo_root = Path(__file__).resolve().parents[2]
            code = (
                f"import sys; sys.path.insert(0, {str(repo_root)!r}); "
                f"from pathlib import Path; from ops.backup import verify_sqlite_integrity; "
                f"print(verify_sqlite_integrity(Path({str(snap_dir / 'radar.sqlite')!r})))"
            )
            proc = subprocess.run([str(py39), "-c", code], capture_output=True, text=True, check=False)
            assert proc.returncode == 0, f"Py3.9 verify failed: {proc.stderr}"
            assert "'integrity': 'ok'" in proc.stdout

        # NAS sync: unconfigured, unmounted, synced, already_synced.
        assert sync_snapshot_to_nas(snap_dir, None)["status"] == "skipped_unconfigured"
        assert sync_snapshot_to_nas(snap_dir, tmp_path / "unmounted-nas")["status"] == "skipped_unmounted"
        nas = tmp_path / "nas"
        nas.mkdir()
        assert sync_snapshot_to_nas(snap_dir, nas)["status"] == "synced"
        assert (nas / "snap_py39" / "manifest.json").is_file()
        assert sync_snapshot_to_nas(snap_dir, nas)["status"] == "already_synced"
    finally:
        r_conn.close()


def test_maintain_plist_managed_and_valid_and_bootstrap_wired(tmp_path: Path) -> None:
    assert "com.inforadar2.maintain.plist" in MANAGED_PLISTS
    repo_root = Path(__file__).resolve().parents[2]
    rendered = _render_plist(
        repo_root / "ops" / "launchd" / "com.inforadar2.maintain.plist",
        {
            "__HOME__": "/Users/test", "__REPO_ROOT__": "/Users/test/rt",
            "__DATA_ROOT__": "/Users/test/data", "__V1_DB__": "/Users/test/v1.db",
            "__SUPPORT_DIR__": "/Users/test/sup", "__UV_BIN__": "/opt/homebrew/bin/uv",
        },
    )
    plist_out = tmp_path / "com.inforadar2.maintain.plist"
    plist_out.write_text(rendered, encoding="utf-8")
    assert subprocess.run(["/usr/bin/plutil", "-lint", str(plist_out)], check=False).returncode == 0
    assert "<string>--with-dream</string>" in rendered
    assert "<integer>3</integer>" in rendered and "<integer>30</integer>" in rendered
    assert "<false/>" in rendered

    data_root = tmp_path / "boot"
    init_databases(data_root)
    rt = build_runtime(env="shadow", data_root=data_root, offline=True)
    try:
        assert rt.maintain_fn is not None
        out = rt.maintain_fn()
        assert (data_root / MAINTENANCE_STATUS_FILENAME).is_file()
        assert "observations_archived" in out and "quarantined_count" in out
    finally:
        if rt.close_fn is not None:
            rt.close_fn()
