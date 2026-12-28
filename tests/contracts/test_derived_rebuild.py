"""Contract test: deleting derived.sqlite leaves historical issues readable & rebuildable."""

from __future__ import annotations

from pathlib import Path

from inforadar.adapters.sqlite import (
    SqliteDerivedStore,
    SqliteRadarStore,
    init_databases,
    open_sqlite,
    rebuild_derived_database,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import (
    EvidenceKind,
    Fact,
    Observation,
    Provenance,
    SpeakerRole,
    Voice,
)
from inforadar.contracts.topic import Topic


def test_delete_derived_preserves_issues_and_rebuilds_schema(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    radar_conn = open_sqlite(data_root / "radar.sqlite")
    derived_conn = open_sqlite(data_root / "derived.sqlite")
    try:
        radar = SqliteRadarStore(radar_conn)
        derived = SqliteDerivedStore(derived_conn)

        art = radar.ingest_batch_with_checkpoint(
            [
                ArtifactEnvelope(
                    uid="u-hist",
                    source="qq_group",
                    channel="hw-chat",
                    native_id="msg-1",
                    rev=1,
                    posted_ms=1000,
                    received_ms=1050,
                    known_ms=1100,
                    scope=ArtifactScope.PRIVATE,
                    storage=StorageTier.HOT,
                    body=ArtifactBody(text="Mac mini M4Pro memory benchmark 69x"),
                )
            ],
            "qq",
            "c1",
            1100,
        )[0]
        assert art.a is not None

        seg = Segment(
            segment_id="seg-1",
            artifact_a=art.a,
            artifact_uid=art.uid,
            source=art.source,
            channel=art.channel,
            scope=art.scope,
            posted_ms=art.posted_ms,
            text="Mac mini M4Pro memory benchmark 69x",
            speaker_roles=("group_member",),
            span_start=0,
            span_end=34,
            digest="d-1",
        )
        derived.save_segments([seg])
        obs = Observation(
            obs_id="obs-1",
            segment_id="seg-1",
            segment_digest="d-1",
            cache_key="ck-1",
            reader_model="sonnet",
            prompt_ver="v1",
            glossary_ver="g1",
            facts=(Fact(claim="69x speedup", span="0:34", quote="Mac mini M4Pro memory benchmark 69x"),),
            voices=(
                Voice(
                    speaker_role=SpeakerRole.GROUP_MEMBER,
                    position="fast",
                    rationale="measured 69x",
                    evidence_kind=EvidenceKind.BENCHMARK,
                    provenance=Provenance.FIRSTHAND,
                ),
            ),
            created_ms=1200,
        )
        derived.save_observation(obs)
        assert derived.has_any_observation("seg-1") is True
        derived.index_fts("seg-1", art.a, "mac mini m4pro m4 pro 69x", 1200)
        assert len(derived.search_fts("m4pro")) == 1
        derived.save_reply_edge("msg-2", "msg-1", "reply")
        assert derived.get_reply_neighbors("msg-1", depth=1) == ("msg-2",)

        cit = EvidenceCitation(
            sid="s1", tid="t1", a=art.a, span="0:34",
            quote="Mac mini M4Pro memory benchmark 69x", source="qq_group", channel="hw-chat",
        )
        issue = Issue(
            id="2026-12-16-pm",
            slot="2026-12-16-pm",
            kind=IssueKind.DIGEST,
            at_ms=2000,
            a_max=art.a,
            i_max=0,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A),
            coverage=CoverageSnapshot(
                captured_ms=2000,
                overall_status=CoverageStatus.COMPLETE,
                sources=(SourceCoverage(source="qq_group", status=CoverageStatus.COMPLETE, collected_count=1),),
                receipt_line="all ok",
            ),
            cards=(
                Card(
                    card_id="card-1",
                    tid="t1",
                    tier=CardTier.INTEGRATED,
                    title="M4Pro Benchmark",
                    summary="Verbatim historical summary",
                    statements=(Statement(sid="s1", text="Verified 69x.", citations=(cit,)),),
                ),
            ),
            digest="hist-digest",
        )
        radar.publish_issue_bundle([Topic(tid="t1", subject="M4Pro", episode="e1", opened_ms=1000)], issue, [cit], ["local"])
    finally:
        derived_conn.close()
        radar_conn.close()

    # Delete derived.sqlite completely
    for suffix in ("", "-wal", "-shm"):
        p = data_root / f"derived.sqlite{suffix}"
        if p.exists():
            p.unlink()
    assert not (data_root / "derived.sqlite").exists()

    # Historical issues & citations in radar.sqlite remain 100% readable word-for-word
    radar_conn2 = open_sqlite(data_root / "radar.sqlite")
    try:
        radar2 = SqliteRadarStore(radar_conn2)
        restored_issue = radar2.get_issue("2026-12-16-pm")
        assert restored_issue is not None
        assert restored_issue.cards[0].summary == "Verbatim historical summary"
        cits = radar2.list_citations("2026-12-16-pm", "card-1")
        assert len(cits) == 1 and cits[0].quote == "Mac mini M4Pro memory benchmark 69x"
    finally:
        radar_conn2.close()

    # Rebuild derived.sqlite cleanly
    applied = rebuild_derived_database(data_root)
    assert "0001_initial.sql" in applied
    rebuilt_conn = open_sqlite(data_root / "derived.sqlite")
    try:
        rebuilt = SqliteDerivedStore(rebuilt_conn)
        assert rebuilt.has_any_observation("seg-1") is False
    finally:
        rebuilt_conn.close()
