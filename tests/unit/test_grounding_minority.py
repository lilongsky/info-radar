"""Unit tests for deterministic grounding verifier and minority voice fallback."""

from __future__ import annotations

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import Counterclaim, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.domain.grounding import inject_missing_counterclaims, verify_card_grounding


def _sample_artifact(a: int = 2015, text: str = "前置内容。iperf3 -P 4 跑满 2.35Gbps 第 19 分钟 eth0 link down 重协商") -> ArtifactEnvelope:
    return ArtifactEnvelope(
        a=a,
        uid=f"uid-{a}",
        source="qq_group",
        channel="router",
        native_id=f"n-{a}",
        rev=1,
        posted_ms=1000,
        received_ms=2000,
        known_ms=3000,
        scope=ArtifactScope.PRIVATE,
        storage=StorageTier.HOT,
        body=ArtifactBody(text=text, channel_kind="group"),
    )


def _sample_counterclaim() -> Counterclaim:
    return Counterclaim(
        id="cc-1",
        dispute="2.5G稳定性",
        position="criticize",
        rationale="iperf3 持续打流第 19 分钟触发 EEE 断流",
        evidence_kind="repro",
        supporter_count=1,
        majority_count=14,
        citations=(
            EvidenceCitation(
                sid="s2",
                tid="t1",
                a=2015,
                span="5:46",
                quote="iperf3 -P 4 跑满 2.35Gbps 第 19 分钟 eth0 link down 重协商",
                speaker_role="group_member",
                provenance="firsthand",
            ),
        ),
    )


def test_grounding_passes_with_verified_minority_and_headcount() -> None:
    art = _sample_artifact()
    cc = _sample_counterclaim()
    card = Card(
        card_id="card-ok",
        tid="t1",
        tier=CardTier.INTEGRATED,
        title="软路由固件 v2.4",
        summary="14 位群友反馈待机省电，1 位复现高负载断流（14 人 vs 1 人）。",
        statements=(
            Statement(
                sid="s2",
                text="少数反例（14 人 vs 1 人）通过 iperf3 -P 4 复现第 19 分钟断流。",
                represents_counterclaim_id="cc-1",
                citations=cc.citations,
            ),
        ),
        required_counterclaims=(cc,),
        headcount_contrast="14 人 vs 1 人",
        char_count=32,
    )
    res = verify_card_grounding(card, artifacts_by_a={2015: art})
    assert res.passed is True, res.errors


def test_grounding_rejects_hollow_filler_flash_tier_and_coverage_lie() -> None:
    art = _sample_artifact()
    cc = _sample_counterclaim()
    bad_card = Card(
        card_id="card-bad",
        tid="t1",
        tier=CardTier.FLASH,
        title="软路由固件 v2.4",
        summary="B站无人讨论此事，当然也有不同看法。",
        statements=(
            Statement(
                sid="s-hollow",
                text="当然也有不同看法。",
                represents_counterclaim_id="cc-1",
                citations=(),
            ),
        ),
        required_counterclaims=(cc,),
        headcount_contrast="",
        char_count=20,
    )
    cov = CoverageSnapshot(
        captured_ms=5000,
        overall_status=CoverageStatus.DEGRADED,
        sources=(SourceCoverage(source="bilibili", status=CoverageStatus.DEGRADED, collected_count=0),),
    )
    res = verify_card_grounding(bad_card, coverage=cov, artifacts_by_a={2015: art})
    assert res.passed is False
    assert res.missing_headcount is True
    assert "cc-1" in res.missing_counterclaim_ids
    assert any("flash" in e for e in res.errors)
    assert any("coverage dishonesty" in e for e in res.errors)


def test_inject_missing_counterclaims_deterministic_fallback() -> None:
    art = _sample_artifact()
    cc = _sample_counterclaim()
    incomplete_card = Card(
        card_id="card-incomplete",
        tid="t1",
        tier=CardTier.FLASH,
        title="软路由固件 v2.4",
        summary="多数群友表示升级 v2.4 后待机功耗更低。",
        statements=(),
        required_counterclaims=(cc,),
        headcount_contrast="",
        char_count=22,
    )
    repaired = inject_missing_counterclaims(incomplete_card)
    assert repaired.tier == CardTier.INTEGRATED
    assert "14 人 vs 1 人" in repaired.headcount_contrast
    assert "14 人 vs 1 人" in repaired.summary
    res = verify_card_grounding(repaired, artifacts_by_a={2015: art})
    assert res.passed is True, res.errors
