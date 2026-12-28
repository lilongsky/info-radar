"""Contract tests for online SQLite backup, SHA-256 manifest, and isolated restore drill."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from inforadar.adapters.sqlite import SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.topic import Topic
from ops.backup import run_backup
from ops.restore_drill import RestoreDrillError, run_live_backup_and_restore_drill, run_restore_drill


def _seed_data_root(data_root: Path) -> None:
    init_databases(data_root, instance_id="inst-backup-test")
    radar_conn = open_sqlite(data_root / "radar.sqlite")
    ops_conn = open_sqlite(data_root / "ops.sqlite")
    try:
        radar = SqliteRadarStore(radar_conn)
        ops = SqliteOpsStore(ops_conn)
        art = radar.ingest_batch_with_checkpoint(
            [
                ArtifactEnvelope(
                    uid="u-bkp-1",
                    source="bilibili",
                    channel="hw",
                    native_id="bv1",
                    rev=1,
                    posted_ms=1000,
                    received_ms=1010,
                    known_ms=1020,
                    scope=ArtifactScope.PUBLIC,
                    storage=StorageTier.HOT,
                    body=ArtifactBody(text="Backup restore verification payload"),
                )
            ],
            "v1",
            "c1",
            1020,
        )[0]
        assert art.a is not None
        cit = EvidenceCitation(sid="s1", tid="t1", a=art.a, span="0:6", quote="Backup")
        issue = Issue(
            id="2026-12-16-am",
            slot="2026-12-16-am",
            kind=IssueKind.DIGEST,
            at_ms=2000,
            a_max=art.a,
            i_max=0,
            recipe=IssueRecipe(mode=CadenceMode.MODE_B),
            coverage=CoverageSnapshot(
                captured_ms=2000,
                overall_status=CoverageStatus.COMPLETE,
                sources=(SourceCoverage(source="bilibili", status=CoverageStatus.COMPLETE, collected_count=1),),
                receipt_line="ok",
            ),
            cards=(
                Card(
                    card_id="c1",
                    tid="t1",
                    tier=CardTier.FLASH,
                    title="Backup test",
                    summary="Backup verified",
                    statements=(Statement(sid="s1", text="Backed up", citations=(cit,)),),
                ),
            ),
            digest="bkp-digest",
        )
        radar.publish_issue_bundle([Topic(tid="t1", subject="Backup", episode="e1", opened_ms=1000)], issue, [cit], ["local"])
        ops.hold_spend("sp-bkp", "2026-12-16", "shadow", "sonnet", 1000, 1500)
        ops.settle_spend("sp-bkp", 800, 1600)
    finally:
        ops_conn.close()
        radar_conn.close()


def test_online_backup_and_isolated_restore_drill(tmp_path: Path) -> None:
    data_root = tmp_path / "live_data"
    backup_root = tmp_path / "nas_backups"
    _seed_data_root(data_root)

    manifest = run_backup(data_root, backup_root, snapshot_id="snap-001")
    snap_dir = Path(manifest.snapshot_dir)
    assert (snap_dir / "manifest.json").is_file()
    assert (snap_dir / "manifest.sha256").is_file()
    assert manifest.db_checks["radar.sqlite"]["integrity"] == "ok"
    assert manifest.db_checks["radar.sqlite"]["fk_violations"] == 0

    drill = run_restore_drill(snap_dir)
    assert drill.integrity_ok is True
    assert drill.fk_ok is True
    assert drill.issues_verified == 1
    assert drill.citations_verified == 1
    assert drill.artifacts_count == 1
    assert drill.issue_ids == ["2026-12-16-am"]
    assert not Path(drill.restored_dir).exists()

    # Live one-shot drill also succeeds
    live_drill = run_live_backup_and_restore_drill(data_root)
    assert live_drill.issues_verified == 1

    # Tampering with snapshot trips SHA-256 verification fail-closed
    tampered = tmp_path / "tampered_snap"
    shutil.copytree(snap_dir, tampered)
    with (tampered / "radar.sqlite").open("r+b") as fh:
        fh.seek(0)
        fh.write(b"CORRUPT")
    with pytest.raises(RestoreDrillError, match="SHA-256 mismatch"):
        run_restore_drill(tampered)
