"""Unit tests for provenance dedup, denominator split, delta, and synthesis."""

from __future__ import annotations

from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.domain.delta import build_correction_card, compute_cross_day_delta, should_trigger_correction
from inforadar.domain.provenance import (
    ProvenanceRecord,
    are_facts_comparable,
    deduplicate_reproductions,
    group_facts_by_denominator,
    group_voices_by_speaker_role,
    has_role_misattribution,
)
from inforadar.domain.synthesis import (
    build_dispute_matrix,
    check_median_length_drift,
    compress_card_deterministic,
    extract_required_counterclaims,
    needs_compression,
    select_card_tier,
    validate_single_pass_compression,
)


def test_repost_dedup_vs_independent_repro() -> None:
    records = [
        ProvenanceRecord(
            artifact_a=3001,
            channel="qq_g1",
            media_sha256="deadbeef001122",
            phash="a1b2c3d4",
            canonical_url="https://example.invalid/bench/1",
            provenance=Provenance.FIRSTHAND,
        ),
        ProvenanceRecord(
            artifact_a=3002,
            channel="qq_g2",
            media_sha256="deadbeef001122",
            phash="a1b2c3d4",
            canonical_url="https://example.invalid/bench/1",
            provenance=Provenance.REPOST,
        ),
        ProvenanceRecord(
            artifact_a=3003,
            channel="wechat_g1",
            media_sha256="deadbeef001122",
            phash="a1b2c3d4",
            canonical_url="https://example.invalid/bench/1",
            provenance=Provenance.REPOST,
        ),
        ProvenanceRecord(
            artifact_a=3004,
            channel="coolapk",
            media_sha256="998877665544",
            phash="ffeeddcc",
            canonical_url="https://example.invalid/bench/2",
            provenance=Provenance.FIRSTHAND,
        ),
    ]
    report = deduplicate_reproductions(records)
    assert report.independent_repro_count == 2
    assert report.repost_count == 2


def test_denominator_and_setting_split_and_speaker_roles() -> None:
    f_69 = Fact(claim="decode speedup", subject="M4Pro", value="69x", unit="x", setting="batch=1 N=128")
    f_351 = Fact(
        claim="cluster throughput",
        subject="M4Pro",
        value="351万x",
        unit="万x",
        setting="concurrency=10000",
    )
    f_short = Fact(claim="video cost", subject="VLM", value="-70%", unit="%", setting="30s_clip_1fps")
    f_long = Fact(claim="video cost", subject="VLM", value="+210%", unit="%", setting="20min_30fps_frame")
    assert are_facts_comparable(f_69, f_351) is False
    assert are_facts_comparable(f_short, f_long) is False
    buckets = group_facts_by_denominator([f_69, f_351, f_short, f_long])
    assert len(buckets) == 4

    v_author = Voice(
        speaker_id="up1",
        speaker_role=SpeakerRole.AUTHOR,
        position="silent",
        rationale="主观听感安静",
        evidence_kind=EvidenceKind.ANECDOTE,
        provenance=Provenance.FIRSTHAND,
    )
    v_comment = Voice(
        speaker_id="c1",
        speaker_role=SpeakerRole.HOT_COMMENT,
        position="46dBA",
        rationale="分贝仪 30cm 实测",
        evidence_kind=EvidenceKind.MEASUREMENT,
        provenance=Provenance.FIRSTHAND,
    )
    grouped = group_voices_by_speaker_role([v_author, v_comment])
    assert len(grouped[SpeakerRole.AUTHOR]) == 1
    assert len(grouped[SpeakerRole.HOT_COMMENT]) == 1
    assert has_role_misattribution(SpeakerRole.AUTHOR, ["hot_comment"]) is True
    assert has_role_misattribution(SpeakerRole.HOT_COMMENT, ["hot_comment"]) is False


def test_cross_day_delta_and_correction_trigger() -> None:
    old_fact = Fact(
        claim="充电器全程保持 65W",
        subject="65W GaN",
        value="65W",
        unit="W",
        setting="25C 满载 30m",
        provenance=Provenance.OFFICIAL,
    )
    new_obs = Observation(
        obs_id="obs-late",
        segment_id="seg-late",
        segment_digest="d-late",
        cache_key="ck-late",
        reader_model="m1",
        prompt_ver="p1",
        glossary_ver="g1",
        facts=(
            Fact(
                claim="第 18 分钟降频至 45W",
                subject="65W GaN",
                value="45W",
                unit="W",
                setting="25C 满载 30m",
                provenance=Provenance.FIRSTHAND,
            ),
        ),
        created_ms=2000,
    )
    triggered, reasons = should_trigger_correction([old_fact], [new_obs])
    assert triggered is True
    assert len(reasons) == 1
    delta = compute_cross_day_delta([old_fact], [new_obs], ["official"], ["qq_group"])
    assert delta.is_cross_day_completion is True
    assert delta.new_communities == ("qq_group",)

    stmt = Statement(
        sid="s1",
        text="迟到实测显示第 18 分钟降至 45W",
        citations=(EvidenceCitation(sid="s1", tid="t1", a=50, span="0:18", quote="18分钟降至45W"),),
    )
    card = build_correction_card("c-corr", "t1", "更正", "全程 65W", stmt, original_posted_ms=1000)
    assert card.tier == CardTier.CORRECTION


def test_bidirectional_counterclaims_tier_and_compression() -> None:
    # Direction 1: majority praises, substantiated minority criticizes
    # Direction 2: majority criticizes, substantiated minority defends
    obs = []
    for idx in range(3):
        obs.append(
            Observation(
                obs_id=f"o-maj-{idx}",
                segment_id=f"s-maj-{idx}",
                segment_digest=f"d-{idx}",
                cache_key=f"ck-{idx}",
                reader_model="m1",
                prompt_ver="p1",
                glossary_ver="g1",
                voices=(
                    Voice(
                        speaker_id=f"u-{idx}",
                        speaker_role=SpeakerRole.GROUP_MEMBER,
                        position="criticize",
                        rationale=f"太贵了 {idx}",
                        dispute="性价比",
                        evidence_kind=EvidenceKind.OPINION,
                        provenance=Provenance.FIRSTHAND,
                        quote=f"主观觉得贵了点 {idx}",
                    ),
                ),
                created_ms=1000 + idx,
            )
        )
    obs.append(
        Observation(
            obs_id="o-min",
            segment_id="s-min",
            segment_digest="d-min",
            cache_key="ck-min",
            reader_model="m1",
            prompt_ver="p1",
            glossary_ver="g1",
            voices=(
                Voice(
                    speaker_id="bench-1",
                    speaker_role=SpeakerRole.GROUP_MEMBER,
                    position="defend",
                    rationale="满载效率 93.4% 且纹波 18mV",
                    dispute="性价比",
                    evidence_kind=EvidenceKind.BENCHMARK,
                    provenance=Provenance.FIRSTHAND,
                    span="10:42",
                    quote="实测 93.4% 转换效率，纹波仅 18mV",
                ),
            ),
            created_ms=2000,
        )
    )
    disputes = build_dispute_matrix(obs, segment_to_artifact={"s-min": 901})
    ccs = extract_required_counterclaims(disputes)
    assert len(ccs) == 1
    assert ccs[0].position == "defend"
    assert ccs[0].majority_count == 3
    assert ccs[0].supporter_count == 1

    tier = select_card_tier(disputes, ccs, obs)
    assert tier in {CardTier.INTEGRATED, CardTier.PANORAMA}
    assert tier != CardTier.FLASH

    # Intra-video author vs hot_comment qualifies for PANORAMA
    intra_obs = [
        Observation(
            obs_id="iv-1",
            segment_id="s-iv-1",
            segment_digest="d1",
            cache_key="k1",
            reader_model="m",
            prompt_ver="p",
            glossary_ver="g",
            voices=(
                Voice(
                    speaker_id="up",
                    speaker_role=SpeakerRole.AUTHOR,
                    position="quiet",
                    rationale="视频测试仅 32dBA",
                    dispute="noise",
                    evidence_kind=EvidenceKind.MEASUREMENT,
                    provenance=Provenance.FIRSTHAND,
                    quote="32dBA",
                ),
                Voice(
                    speaker_id="hc",
                    speaker_role=SpeakerRole.HOT_COMMENT,
                    position="loud",
                    rationale="30cm 实测 46dBA",
                    dispute="noise",
                    evidence_kind=EvidenceKind.MEASUREMENT,
                    provenance=Provenance.FIRSTHAND,
                    quote="46dBA",
                ),
            ),
            created_ms=1000,
        )
    ]
    assert select_card_tier((), ccs, intra_obs) == CardTier.PANORAMA

    # Soft length compression & 28d median drift
    long_summary = "值得一提的是，" + "核心实测 45W（3 人 vs 1 人）" * 4
    card = Card(
        card_id="c1",
        tid="t1",
        tier=CardTier.INTEGRATED,
        title="test",
        summary=long_summary,
        statements=(
            Statement(
                sid="s-cc",
                text="实测 93.4%（3 人 vs 1 人）",
                represents_counterclaim_id=ccs[0].id,
                citations=ccs[0].citations,
            ),
        ),
        required_counterclaims=ccs,
        headcount_contrast="3 人 vs 1 人",
        char_count=len(long_summary),
    )
    assert needs_compression(len(long_summary), target_chars=40) is True
    compressed = compress_card_deterministic(card, target_chars=40)
    ok, errs = validate_single_pass_compression(card, compressed, pass_count=1, target_chars=40)
    assert ok, errs
    ok_two, _ = validate_single_pass_compression(card, compressed, pass_count=2, target_chars=40)
    assert ok_two is False
    drifted, msg = check_median_length_drift(260.0, 200.0)
    assert drifted is True and "28天" in msg
