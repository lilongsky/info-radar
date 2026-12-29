"""Unit tests for grounded citation snapping/hydration, clean compression, caps, and hindsight funnel."""

from __future__ import annotations

from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any

from evals.hindsight.funnel import compute_v2_funnel, trace_hot_topics_t0
from inforadar.adapters.magpie.llm_tasks import llm_compress_card, llm_synthesize_card
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter, _truncate_clean_sentence
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.domain.grounding import verify_card_grounding
from inforadar.domain.synthesis import build_dispute_matrix
from inforadar.usecases.compose import _build_deterministic_card, _synthesize_and_gate_card
from inforadar.usecases.compose_citations import build_seg_meta_by_id, hydrate_card_citations
from inforadar.usecases.compose_sweep import TopicBundle


def _cov() -> CoverageSnapshot:
    return CoverageSnapshot(
        captured_ms=1000,
        overall_status=CoverageStatus.PARTIAL,
        sources=(
            SourceCoverage(source="rss", channel="*", status=CoverageStatus.COMPLETE, collected_count=10),
            SourceCoverage(source="xiaohongshu", channel="*", status=CoverageStatus.PARTIAL, collected_count=0, note="不全"),
        ),
        receipt_line="小红书本期数据采集不全",
    )


def _make_bundle() -> TopicBundle:
    full_text = "苹果 M5 实测单核提升 22%，多核提升 18%。部分玩家反馈高负载下功耗上升 5W。"
    art = ArtifactEnvelope(
        a=42, uid="u-42", source="rss", channel="chip", native_id="n-42", rev=1,
        posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC,
        storage=StorageTier.HOT, body=ArtifactBody(title="M5 实测", text=full_text),
    )
    seg = Segment(
        segment_id="seg-42", artifact_a=42, artifact_uid="u-42", source="rss", channel="chip",
        scope=ArtifactScope.PUBLIC, posted_ms=1000, text=full_text, speaker_roles=("author",),
        span_start=0, span_end=len(full_text), digest="dg-42",
    )
    obs = Observation(
        obs_id="obs-42", segment_id="seg-42", segment_digest="dg-42", cache_key="ck-42",
        reader_model="magpie-flash", prompt_ver="v1", glossary_ver="v1",
        facts=(Fact(claim="单核提升 22%，多核提升 18%", subject="M5", value="22", unit="%", provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, span="0:21", quote="苹果 M5 实测单核提升 22%，多核提升 18%"),),
        voices=(Voice(speaker_id="sp-1", speaker_role=SpeakerRole.AUTHOR, position="功耗上升 5W", rationale="高负载实测", dispute="功耗", evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND, span="22:39", quote="部分玩家反馈高负载下功耗上升 5W"),),
        unknowns=("未写明内存规格", "待测续航", "未知散热方案", "缺温度曲线", "缺对比机型", "多余未知项1", "多余未知项2"),
        created_ms=1000,
    )
    topic = Topic(tid="t-m5", subject="M5 实测", episode="init", opened_ms=1000, identity=TopicIdentity(subject="M5 实测", event="性能", phase="init", central_question="M5 如何？"))
    return TopicBundle(
        topic=topic, observations=(obs,), segments=(seg,),
        artifacts_by_a={42: art}, canonical_texts_by_a={42: full_text},
        communities=("rss/chip",), disputes=(), required_counterclaims=(),
    )


class _StubClient:
    def __init__(self, response: dict[str, Any]) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def resolve_effort(self, stage_default: str | None = None) -> str:
        return stage_default or "low"

    def complete_json(self, system_prompt: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"system_prompt": system_prompt, "payload": payload, "kwargs": kwargs})
        return self.response


def test_llm_synthesize_snaps_citations_filters_coverage_and_caps_bloat() -> None:
    bundle = _make_bundle()
    seg_meta = build_seg_meta_by_id(bundle)
    resp = {
        "title": "M5 性能与功耗实测",
        "summary": "苹果 M5 单核提升 22%，高负载功耗上升 5W。",
        "statements": [
            # Paraphrased quote with wrong span -> snaps to verbatim candidate in artifact 42
            {"sid": "s1", "text": "单核提升 22%", "citations": [{"a": 42, "span": "999:1005", "quote": "改写过的单核提升引号"}]},
            # Empty citations -> auto-matched to bundle candidate
            *[{"sid": f"s-{i}", "text": f"高负载下功耗上升 5W 观察 {i}", "citations": []} for i in range(2, 12)],
        ],
        "unknowns": ["LLM未知1", "LLM未知2", "LLM未知3"],
        "coverage_note": "",
    }
    client = _StubClient(resp)
    card = llm_synthesize_card(
        client, bundle.topic, bundle.observations, (), (), _cov(),
        CardTier.INTEGRATED, 280, valid_artifact_as={42},
        seg_meta_by_id=seg_meta, canonical_texts_by_a=bundle.canonical_texts_by_a,
    )
    assert card is not None
    # Observation metadata injected & unrelated global source filtered out
    obs_sent = client.calls[0]["payload"]["observations"][0]
    assert obs_sent["a"] == 42 and obs_sent["source"] == "rss" and obs_sent["channel"] == "chip"
    cov_sources = client.calls[0]["payload"]["coverage"]["sources"]
    assert [s["source"] for s in cov_sources] == ["rss"]

    # Non-CC statements capped at 8, every statement carries >=1 verified verbatim citation
    assert len(card.statements) == 8
    full_text = bundle.canonical_texts_by_a[42]
    for st in card.statements:
        assert len(st.citations) >= 1
        c = st.citations[0]
        assert c.a == 42
        a, b = map(int, c.span.split(":"))
        assert 0 <= a < b <= len(full_text)
        assert c.quote == full_text[a:b]

    # Unknowns capped at 5 (LLM preferred)
    assert len(card.unknowns) == 5
    assert card.unknowns[:3] == ("LLM未知1", "LLM未知2", "LLM未知3")


def test_llm_compress_params_and_clean_sentence_truncation() -> None:
    card = Card(
        card_id="card-1", tid="t-1", tier=CardTier.INTEGRATED, title="标题",
        summary="第一句给出了核心数字 22%。第二句补充了功耗变化 5W！第三句是很长的后续说明内容会被优雅截断而不是在词中间砍断。",
        char_count=56,
    )
    client = _StubClient({"summary": "第一句核心数字 22%，功耗上升 5W。"})
    out = llm_compress_card(client, card, 25)
    assert out is not None and out.summary == "第一句核心数字 22%，功耗上升 5W。"
    assert client.calls[0]["kwargs"]["max_tokens"] == 4096
    assert client.calls[0]["kwargs"]["reasoning_effort"] == "none"

    truncated = _truncate_clean_sentence(card.summary, 20)
    assert truncated == "第一句给出了核心数字 22%。"
    assert _truncate_clean_sentence("短句。", 50) == "短句。"
    # Comma fallback adds period cleanly
    comma_text = "前段内容足够长达到一半以上，后段内容非常非常长超过了限制窗口范围"
    assert _truncate_clean_sentence(comma_text, 20).endswith("。")
    # Offline adapter compress uses clean sentence truncation
    comp_off = MagpieReaderAdapter(offline=True).compress(card, 20)
    assert comp_off.summary == "第一句给出了核心数字 22%。"


def test_grounding_requires_citation_and_hydration_repairs_empty_card() -> None:
    bundle = _make_bundle()
    bare = Card(card_id="card-m5", tid="t-m5", tier=CardTier.INTEGRATED, title="M5 实测", summary="单核提升 22%。", statements=(), char_count=10)
    gate_bare = verify_card_grounding(bare, _cov(), bundle.artifacts_by_a, bundle.canonical_texts_by_a)
    assert not gate_bare.passed
    assert "card has zero grounded citations" in gate_bare.errors

    # Backward compatibility when artifacts_by_a is None or empty
    assert verify_card_grounding(bare, None, None, None).passed is True
    assert verify_card_grounding(bare, None, {}, {}).passed is True

    # Hydrate preserves clean LLM title/summary while attaching grounded citations
    repaired = hydrate_card_citations(
        bare, bundle, _cov(), bundle.observations[0].facts, bundle.observations[0].voices,
        build_deterministic_fn=lambda: _build_deterministic_card(bundle, CardTier.INTEGRATED, _cov(), False),
    )
    assert repaired.title == "M5 实测" and repaired.summary == "单核提升 22%。"
    assert sum(len(s.citations) for s in repaired.statements) >= 1
    assert verify_card_grounding(repaired, _cov(), bundle.artifacts_by_a, bundle.canonical_texts_by_a).passed

    # Deterministic card also caps unknowns to 5 (+ local marker when local)
    det_local = _build_deterministic_card(bundle, CardTier.INTEGRATED, _cov(), False, is_local=True)
    assert len(det_local.unknowns) == 6 and "local_scope_cloud_blocked" in det_local.unknowns


def test_hindsight_funnel_uses_recent_artifacts_and_batch_topic_map() -> None:
    bundle = _make_bundle()
    art = bundle.artifacts_by_a[42]
    seg = bundle.segments[0]
    obs = bundle.observations[0]
    topic = bundle.topic
    issue = Issue(
        id="iss-1", slot="2026-12-29-mode_a-pm", kind=IssueKind.DIGEST, at_ms=2000, a_max=42, i_max=0, fmt=1,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A, degradation="full", window_start_ms=0, window_end_ms=2000),
        coverage=_cov(),
        cards=(Card(card_id="c-1", tid=topic.tid, tier=CardTier.INTEGRATED, title=topic.subject, summary="ok", statements=(Statement(sid="s1", text="ok", citations=(EvidenceCitation(sid="s1", tid=topic.tid, a=42, span="0:5", quote="苹果 M5"),)),)),),
        digest="• ok",
    )
    calls: dict[str, int] = {"recent": 0, "batch": 0}

    class _Radar:
        def list_recent_artifacts(self, since_known_ms: int = 0, limit: int = 1000):
            calls["recent"] += 1
            return (art,)

        def list_artifacts(self, since_known_ms: int = 0, limit: int = 1000):
            raise AssertionError("should prefer list_recent_artifacts")

        def list_topics(self, limit: int = 10000):
            assert limit >= 10000
            return (topic,)

        def list_issues(self, limit: int = 200):
            assert limit >= 200
            return (issue,)

        def list_citations(self, issue_id: str):
            return issue.cards[0].statements[0].citations

    class _Derived:
        def list_topic_observations_only(self, tids):
            calls["batch"] += 1
            return {topic.tid: (obs,)}

        def get_topic_observations(self, tid: str):
            raise AssertionError("should prefer list_topic_observations_only")

        def get_segments_for_artifact(self, a: int):
            return (seg,) if a == 42 else ()

        def list_observations_for_segments(self, sids):
            return (obs,) if "seg-42" in sids else ()

        def has_any_observation(self, sid: str):
            return sid == "seg-42"

    summary = compute_v2_funnel(_Radar(), _Derived(), since_ms=0, limit=100)
    assert calls["recent"] == 1 and calls["batch"] == 1
    assert summary.stage_counts["published"] == 1

    trace = trace_hot_topics_t0((), _Radar(), _Derived(), since_ms=0, limit=100)
    assert calls["batch"] == 2
    assert any(row["topic"] == "M5 实测" and row["v2_published"] is True for row in trace)


def test_empty_dispute_collision_and_summary_punctuation_polish() -> None:
    # 1) Unrelated unkeyed voices (dispute="") must NOT collide into a bogus counterclaim
    obs_cuba = Observation(
        obs_id="o-cuba", segment_id="s-1", segment_digest="d1", cache_key="k1",
        reader_model="m", prompt_ver="v1", glossary_ver="v1",
        voices=(Voice(speaker_id="tg1", speaker_role=SpeakerRole.GROUP_MEMBER, position="古巴副外长强调不会屈服并誓克服危机", rationale="官方回应", dispute="", evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND, quote="不会屈服"),),
        created_ms=1000,
    )
    obs_shanghai = Observation(
        obs_id="o-sh", segment_id="s-2", segment_digest="d2", cache_key="k2",
        reader_model="m", prompt_ver="v1", glossary_ver="v1",
        voices=(Voice(speaker_id="wx1", speaker_role=SpeakerRole.GROUP_MEMBER, position="对上海公主年龄之小及客户年龄感到惊讶", rationale="他询问后得知客户比其爷爷还大", dispute="", evidence_kind=EvidenceKind.ANECDOTE, provenance=Provenance.FIRSTHAND, quote="客户比他爷爷都大"),),
        created_ms=1000,
    )
    disputes = build_dispute_matrix([obs_cuba, obs_shanghai], tid="t-cuba")
    assert all(not d.counterclaims for d in disputes)

    # Related unkeyed voices sharing >=2 tokens STILL pair as competing positions
    obs_a = Observation(
        obs_id="o-a", segment_id="s-a", segment_digest="da", cache_key="ka",
        reader_model="m", prompt_ver="v1", glossary_ver="v1",
        voices=(Voice(speaker_id="u1", speaker_role=SpeakerRole.AUTHOR, position="散热方案高负载降频明显", rationale="降频20%", dispute="", evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND, quote="降频20%"),),
        created_ms=1000,
    )
    obs_b = Observation(
        obs_id="o-b", segment_id="s-b", segment_digest="db", cache_key="kb",
        reader_model="m", prompt_ver="v1", glossary_ver="v1",
        voices=(Voice(speaker_id="u2", speaker_role=SpeakerRole.HOT_COMMENT, position="散热方案高负载没有降频", rationale="稳频满载", dispute="", evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND, quote="稳频满载"),),
        created_ms=1000,
    )
    disputes_rel = build_dispute_matrix([obs_a, obs_b], tid="t-cool")
    assert any(len(d.counterclaims) == 1 for d in disputes_rel)

    # 2) Deterministic summary avoids `。。` double period and ends cleanly with `。`
    base_b = _make_bundle()
    obs_end = base_b.observations[0].model_copy(update={
        "facts": (Fact(claim="第一条结论已经自带句号。", subject="M5", provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, quote="苹果 M5 实测单核提升 22%"),),
    })
    from inforadar.contracts.evidence import Counterclaim
    cc = Counterclaim(
        id="cc-1", dispute="测试", position="反方观点", rationale="反方依据",
        evidence_kind="measurement", supporter_count=1, majority_count=2,
        citations=(EvidenceCitation(sid="s-cc", tid=base_b.topic.tid, a=42, span="0:10", quote="苹果 M5 实测单核"),),
    )
    b_cc = TopicBundle(
        topic=base_b.topic, observations=(obs_end,), segments=base_b.segments,
        artifacts_by_a=base_b.artifacts_by_a, canonical_texts_by_a=base_b.canonical_texts_by_a,
        communities=base_b.communities, disputes=(), required_counterclaims=(cc,),
    )
    det_card = _build_deterministic_card(b_cc, CardTier.INTEGRATED, _cov(), False)
    assert "。。" not in det_card.summary
    assert det_card.summary.endswith("。")

    # 3) LLM summary missing trailing period gets clean `。`
    client = _StubClient({"title": "补句号", "summary": "已在 iOS 27.3.1 修复该漏洞", "statements": []})
    llm_card = llm_synthesize_card(
        client, base_b.topic, base_b.observations, (), (), _cov(),
        CardTier.INTEGRATED, 280, valid_artifact_as={42},
        seg_meta_by_id=build_seg_meta_by_id(base_b), canonical_texts_by_a=base_b.canonical_texts_by_a,
    )
    assert llm_card is not None and llm_card.summary.endswith("。")


def test_grounding_numbers_from_claim_and_canonical_plus_no_semicolon_period_and_bad_a_keep() -> None:
    from inforadar.contracts.config import RuntimeConfig
    base_b = _make_bundle()
    full_text = base_b.canonical_texts_by_a[42] + " CVE-2026-4321 已在 iOS 18.7.13 修复。"
    art = base_b.artifacts_by_a[42]
    obs = base_b.observations[0].model_copy(update={
        "facts": (
            Fact(claim="第一条结论自带句号。", subject="M5", value="22", provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, quote="苹果 M5 实测单核提升 22%"),
            Fact(claim="漏洞 CVE-2026-4321 已确认影响旧版本。", subject="M5", provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, quote=""),
        ),
    })
    b = TopicBundle(
        topic=base_b.topic, observations=(obs,), segments=base_b.segments,
        artifacts_by_a={42: art}, canonical_texts_by_a={42: full_text},
        communities=base_b.communities, disputes=(), required_counterclaims=(),
    )
    # Numbers present in fact.claim / canonical_texts_by_a pass grounding; hallucinated 9999 fails
    ok_card = Card(
        card_id="c-ok", tid=b.topic.tid, tier=CardTier.INTEGRATED, title="CVE修复",
        summary="修复 CVE-2026-4321 并更新 iOS 18.7.13。",
        statements=(Statement(sid="s1", text="CVE-2026-4321 已在 iOS 18.7.13 修复。", citations=(EvidenceCitation(sid="s1", tid=b.topic.tid, a=42, span="0:10", quote=full_text[:10]),)),),
        char_count=30,
    )
    assert verify_card_grounding(ok_card, _cov(), b.artifacts_by_a, b.canonical_texts_by_a, obs.facts, obs.voices).passed
    bad_card = ok_card.model_copy(update={"statements": (Statement(sid="s1", text="编造了 99999 美元损失。", citations=ok_card.statements[0].citations),)})
    assert not verify_card_grounding(bad_card, _cov(), b.artifacts_by_a, b.canonical_texts_by_a, obs.facts, obs.voices).passed

    # Zero `。；` in deterministic card and no false `昨日发布` prefix
    det_same_day = _build_deterministic_card(b, CardTier.INTEGRATED, _cov(), is_cross_day=False)
    assert "。；" not in det_same_day.summary and "昨日发布" not in det_same_day.summary
    det_cross = _build_deterministic_card(b, CardTier.INTEGRATED, _cov(), is_cross_day=True)
    assert det_cross.summary.startswith("跨日追踪 · 各社区最新进展：")

    # Dropping one bogus artifact_a (had_bad_a=True) keeps grounded LLM card when valid citation remains
    class _MixedCiteSynth:
        def synthesize(self, *args: Any, **kwargs: Any) -> Card:
            return Card(
                card_id="c-llm-keep", tid=b.topic.tid, tier=CardTier.PANORAMA, title="LLM保留标题",
                summary="保留高质量 LLM 摘要。",
                statements=(
                    Statement(
                        sid="s1", text="单核提升 22%。",
                        citations=(
                            EvidenceCitation(sid="s1", tid=b.topic.tid, a=9999, span="0:5", quote="幻觉引用"),
                            EvidenceCitation(sid="s1", tid=b.topic.tid, a=42, span="0:10", quote=full_text[:10]),
                        ),
                    ),
                ),
                char_count=13,
            )

        def compress(self, card: Card, target_chars: int) -> Card:
            return card

    out_card = _synthesize_and_gate_card(b, CardTier.INTEGRATED, _cov(), RuntimeConfig(env="shadow"), _MixedCiteSynth(), False, False)
    assert out_card.card_id == "c-llm-keep" and out_card.title == "LLM保留标题"
    assert [c.a for c in out_card.statements[0].citations] == [42]
