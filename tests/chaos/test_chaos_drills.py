"""Chaos drills: fail-closed mount, symlink/UUID spoof, Disk I/O, 100% budget, 70h late, rebuild, restore."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from inforadar.adapters.notify import ShadowSink
from inforadar.adapters.sqlite import (
    SqliteDerivedStore,
    SqliteOpsStore,
    SqliteRadarStore,
    init_databases,
    open_sqlite,
    rebuild_derived_database,
)
from inforadar.bootstrap import OpsBudgetAdapter, build_runtime
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.topic import Topic
from inforadar.entrypoints.jobs import MutableReplayClock, run_cycle, run_rebuild_derived
from inforadar.usecases.compose import compose_issues_for_modes
from inforadar.usecases.ingest import ingest_artifacts_direct
from inforadar.usecases.plan import BudgetExceededError, estimate_plan, require_plan_within_budget
from inforadar.usecases.publish import publish_issue_atomic
from ops.backup import run_backup
from ops.preflight import BindingConfig, PreflightError, verify_mountpoint, verify_volume_and_instance
from ops.restore_drill import run_restore_drill


def test_chaos_unmounted_drive_fail_closed(tmp_path: Path) -> None:
    missing_mount = tmp_path / "unmounted_portable"
    with pytest.raises(PreflightError) as exc_info:
        verify_mountpoint(str(missing_mount), str(missing_mount / "InfoRadar2Data"), ismount_fn=lambda _: False)
    assert exc_info.value.stage == "mountpoint"

    missing_db = missing_mount / "InfoRadar2Data" / "radar.sqlite"
    with pytest.raises(FileNotFoundError):
        open_sqlite(missing_db, allow_create=False)
    assert not missing_db.exists()


def test_chaos_spoofed_symlink_and_uuid(tmp_path: Path) -> None:
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    data_dir = real_dir / "InfoRadar2Data"
    data_dir.mkdir()
    (data_dir / ".instance_id").write_text("inst-1\n", encoding="utf-8")
    spoof_link = tmp_path / "portable_spoof"
    spoof_link.symlink_to(real_dir)

    with pytest.raises(PreflightError) as link_exc:
        verify_mountpoint(str(spoof_link), str(spoof_link / "data"), ismount_fn=lambda _: True)
    assert link_exc.value.stage == "mountpoint"

    cfg = BindingConfig(
        expected_mountpoint=str(real_dir),
        volume_uuid="00000000-0000-4000-8000-000000000001",
        data_root=str(data_dir),
        instance_id="inst-1",
        radar_db=str(data_dir / "radar.sqlite"),
        lock_file=str(tmp_path / "runtime.lock"),
        log_dir=str(tmp_path / "logs"),
    )
    with pytest.raises(PreflightError) as uuid_exc:
        verify_volume_and_instance(
            cfg,
            str(real_dir.resolve()),
            diskutil_fn=lambda _: {"VolumeUUID": "DEADBEEF-0000-0000-0000-000000000000"},
        )
    assert uuid_exc.value.stage == "volume_uuid"


def test_chaos_disk_io_error_halts_without_advancing_checkpoint_or_deleting_wal(tmp_path: Path) -> None:
    data_root = tmp_path / "disk_io"
    init_databases(data_root)
    conn = open_sqlite(data_root / "radar.sqlite", allow_create=False)
    ops_conn = open_sqlite(data_root / "ops.sqlite", allow_create=False)
    try:
        radar_store = SqliteRadarStore(conn)
        ops_store = SqliteOpsStore(ops_conn)
        clock = MutableReplayClock(1765742400000)
        cfg = RuntimeConfig(env="shadow")

        art1 = ArtifactEnvelope(
            uid="uid-ok-1", source="coolapk", channel="tech", native_id="n1",
            rev=1, posted_ms=1765740000000, received_ms=1765741000000, known_ms=1765742000000,
            scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
            body=ArtifactBody(title="ok", text="healthy batch"),
        )
        ingest_artifacts_direct([art1], radar_store, ops_store, clock, cfg, stream="s1")
        wal_path = data_root / "radar.sqlite-wal"
        assert wal_path.exists()
        assert radar_store.get_checkpoint("s1") == ("1", 1765742400000)

        class FailingRadarStore:
            def ingest_batch_with_checkpoint(self, *args: Any, **kwargs: Any) -> Any:
                raise sqlite3.OperationalError("disk I/O error")

        art2 = art1.model_copy(update={"uid": "uid-fail-2", "native_id": "n2"})
        with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
            ingest_artifacts_direct([art2], FailingRadarStore(), ops_store, clock, cfg, stream="s1")  # type: ignore[arg-type]

        # Checkpoint MUST NOT advance and WAL MUST NOT be deleted.
        assert radar_store.get_checkpoint("s1") == ("1", 1765742400000)
        assert wal_path.exists()
    finally:
        conn.close()
        ops_conn.close()


def test_chaos_100pct_budget_circuit_breaker_degrades_cleanly(tmp_path: Path) -> None:
    data_root = tmp_path / "budget_cb"
    init_databases(data_root)
    rt = build_runtime(env="shadow", data_root=data_root, open_existing_dbs=True, offline=True, replay_clock=True)
    try:
        rt.clock.set_ms(1765742400000)
        art = ArtifactEnvelope(
            uid="uid-budget-1", source="coolapk", channel="tech", native_id="b1",
            rev=1, posted_ms=1765740000000, received_ms=1765741000000, known_ms=1765742000000,
            scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
            body=ArtifactBody(title="budget test", text="XDock-T4 固件更新测试"),
        )
        ingest_artifacts_direct([art], rt.radar_store, rt.ops_store, rt.clock, rt.config, stream="b")

        assert isinstance(rt.budget, OpsBudgetAdapter)
        rt.config = rt.config.model_copy(update={"daily_budget_usd_micro": 1_500_000})
        rt.budget.update_config(rt.config)
        day = rt.budget.current_day()
        rt.ops_store.hold_spend("exhaust", day, "shadow", "test", rt.config.daily_budget_usd_micro, rt.clock.now_ms())
        rt.ops_store.settle_spend("exhaust", rt.config.daily_budget_usd_micro, rt.clock.now_ms())

        plan = estimate_plan(rt.radar_store, rt.derived_store, rt.ops_store, rt.clock, rt.config)
        assert not plan.within_budget
        with pytest.raises(BudgetExceededError):
            require_plan_within_budget(plan)

        # run_cycle degrades cleanly to deterministic light + receipt without raising or silent failure.
        rep = run_cycle(rt, day_label="2026-12-14", deterministic_only=False)
        assert rep["degraded_to_deterministic"] is True
        assert rep["published_issues"]
        issue = rt.radar_store.get_issue(rep["published_issues"][0])
        assert issue is not None
        assert issue.recipe.degradation in {"deterministic_light", "one_line_receipt"}
    finally:
        if rt.close_fn:
            rt.close_fn()


def test_chaos_70h_late_arrival_derived_rebuild_and_restore_drill(tmp_path: Path) -> None:
    data_root = tmp_path / "full_drill"
    init_databases(data_root)
    rt = build_runtime(env="shadow", data_root=data_root, open_existing_dbs=True, offline=True, replay_clock=True)
    try:
        rt.clock.set_ms(1765742400000)
        art1 = ArtifactEnvelope(
            uid="uid-drill-1", source="coolapk", channel="hw", native_id="d1",
            rev=1, posted_ms=1765740000000, received_ms=1765741000000, known_ms=1765742000000,
            scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
            body=ArtifactBody(title="NAS 散热测试", text="NAS 满载 82C 触发降频"),
        )
        stored = rt.radar_store.ingest_batch_with_checkpoint([art1], "drill", "1", rt.clock.now_ms())
        a1 = stored[0].a
        assert a1 is not None

        topic = Topic(tid="top-nas-heat", subject="NAS散热", episode="initial", opened_ms=rt.clock.now_ms())
        cit = EvidenceCitation(sid="s1", tid=topic.tid, a=a1, span="0:12", quote="NAS 满载 82C")
        card = Card(
            card_id="c1", tid=topic.tid, tier=CardTier.BRIEF, title="NAS 散热",
            summary="NAS 满载 82C 触发降频",
            statements=(Statement(sid="s1", text="NAS 满载 82C 触发降频", citations=(cit,)),),
            char_count=15,
        )
        cov = CoverageSnapshot(captured_ms=rt.clock.now_ms(), overall_status=CoverageStatus.COMPLETE)
        issue = Issue(
            id="2026-12-14-mode_a-pm", slot="2026-12-14-mode_a-pm", kind=IssueKind.DIGEST,
            at_ms=rt.clock.now_ms(), a_max=a1, i_max=0, fmt=1,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A, degradation="deterministic_light"),
            coverage=cov, cards=(card,), digest="NAS 散热简报",
        )
        publish_issue_atomic(rt.radar_store, [topic], issue)

        # 70h late offline group arrival overturning earlier claim -> correction card
        late_ms = 1765742400000 + (70 * 3_600_000)
        rt.clock.set_ms(late_ms)
        art_late = ArtifactEnvelope(
            uid="uid-drill-late-70h", source="qq_offline", channel="nas_diy", native_id="d_late",
            rev=1, posted_ms=1765742400000, received_ms=late_ms, known_ms=late_ms,
            scope=ArtifactScope.PRIVATE, storage=StorageTier.HOT,
            body=ArtifactBody(title="70h离线群聊实测", text="NAS散热 实测拆掉防尘网后满载仅 64C，此前 82C 系防尘网堵塞个例"),
        )
        late_stored = rt.radar_store.ingest_batch_with_checkpoint([art_late], "drill", "2", late_ms)
        a_late = late_stored[0].a
        assert a_late is not None
        from inforadar.contracts.observation import EvidenceKind, Observation, Provenance, SpeakerRole, Voice
        from inforadar.domain.admission import segment_artifact

        late_segs = segment_artifact(late_stored[0])
        rt.derived_store.save_segments(late_segs)
        late_obs = Observation(
            obs_id="obs-late-70h",
            segment_id=late_segs[0].segment_id,
            segment_digest=late_segs[0].digest,
            cache_key="ck-late-70h",
            reader_model="test",
            prompt_ver="p1",
            glossary_ver="g1",
            voices=(Voice(
                speaker_id="qq-late",
                speaker_role=SpeakerRole.GROUP_MEMBER,
                position="overturn",
                rationale="70小时迟到群聊实测拆掉防尘网仅 64C，推翻普遍降频结论",
                dispute="NAS散热",
                evidence_kind=EvidenceKind.MEASUREMENT,
                provenance=Provenance.FIRSTHAND,
                quote="实测拆掉防尘网后满载仅 64C",
            ),),
            created_ms=late_ms,
        )
        rt.derived_store.save_observation(late_obs)
        rt.derived_store.link_topic_member(topic.tid, late_segs[0].segment_id, late_obs.obs_id, late_ms)

        late_bundles = compose_issues_for_modes(
            [topic], rt.radar_store, rt.derived_store, rt.clock, rt.config, cov, "2026-12-17", deterministic_only=True
        )
        assert any(c.tier == CardTier.CORRECTION for _, iss in late_bundles for c in iss.cards)

        # Delete & rebuild derived.sqlite -> historical issue & citations remain untouched and readable
        rebuild_count = run_rebuild_derived(rt)
        assert rebuild_count >= 1
        preserved = rt.radar_store.get_issue("2026-12-14-mode_a-pm")
        assert preserved is not None and preserved.cards[0].summary == "NAS 满载 82C 触发降频"
        assert len(rt.radar_store.list_citations("2026-12-14-mode_a-pm")) == 1

        # Isolated restore-drill from online backup
        manifest = run_backup(data_root, tmp_path / "backups")
        drill_res = run_restore_drill(Path(manifest.snapshot_dir))
        assert drill_res.integrity_ok and drill_res.fk_ok
        assert drill_res.issues_verified == 1
        assert drill_res.citations_verified == 1
    finally:
        if rt.close_fn:
            rt.close_fn()
