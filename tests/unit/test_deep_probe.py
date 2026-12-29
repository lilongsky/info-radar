"""Unit tests for Deep Probe (深挖): PublicWebSearchAdapter and probe_issue_card."""

from __future__ import annotations

import json
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest

from inforadar.adapters.search.web_probe import PublicWebSearchAdapter
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import Counterclaim, DisputeEntry, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import Fact, Observation
from inforadar.usecases.probe import _probe_key, load_issue_probes, probe_issue_card


class _FixedClock:
    def __init__(self, now: int) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


class _FakeRadarStore:
    def __init__(self, issues: dict[str, Issue], artifacts: dict[int, ArtifactEnvelope]) -> None:
        self._issues = issues
        self._artifacts = artifacts

    def get_issue(self, issue_id: str) -> Issue | None:
        return self._issues.get(issue_id)

    def get_artifact(self, a: int) -> ArtifactEnvelope | None:
        return self._artifacts.get(a)


class _FakeDerivedStore:
    def __init__(
        self,
        topic_obs: dict[str, list[tuple[Segment, Observation]]],
        segs_by_art: dict[int, list[Segment]],
        fts_hits: list[tuple[str, int, float]] = (),  # type: ignore[assignment]
    ) -> None:
        self._topic_obs = topic_obs
        self._segs_by_art = segs_by_art
        self._fts_hits = list(fts_hits)

    def get_topic_observations(self, tid: str) -> list[tuple[Segment, Observation]]:
        return self._topic_obs.get(tid, [])

    def get_segments_for_artifact(self, artifact_a: int) -> list[Segment]:
        return self._segs_by_art.get(artifact_a, [])

    def search_fts(self, tokenized_query: str, limit: int = 50) -> list[tuple[str, int, float]]:
        return self._fts_hits[:limit]


class _FakeHybridSearch:
    def __init__(self, hits: list[tuple[int, float]]) -> None:
        self._hits = hits
        self.calls: list[str] = []

    def search(self, query: str, limit: int = 20, now_ms: int | None = None) -> list[tuple[int, float]]:
        self.calls.append(query)
        return self._hits[:limit]


class _FakeWebSearch:
    def __init__(self, results: tuple[dict[str, str], ...] = (), *, fail: bool = False) -> None:
        self._results = results
        self._fail = fail
        self.calls: list[tuple[list[str], int]] = []

    def search(self, queries: list[str], *, limit: int = 6) -> tuple[dict[str, str], ...]:
        self.calls.append((list(queries), limit))
        if self._fail:
            raise RuntimeError("boom")
        return self._results[:limit]


class _FakeSynth:
    def __init__(self, reply: str = "核实结论：已通过公开来源交叉确认。", *, used_llm: bool = True, fail: bool = False) -> None:
        self._reply = reply
        self._used_llm = used_llm
        self._fail = fail
        self.last_ask_used_llm = False
        self.last_ask_effort = ""
        self.calls: list[dict[str, Any]] = []

    def answer_question_with_effort(
        self,
        question: str,
        evidence_cards: list[Card],
        evidence_observations: list[Observation],
        *,
        effort: str = "low",
        evidence_snippets: list[dict[str, Any]] = (),  # type: ignore[assignment]
    ) -> str:
        self.calls.append({
            "question": question,
            "cards": evidence_cards,
            "obs": evidence_observations,
            "effort": effort,
            "snippets": list(evidence_snippets),
        })
        if self._fail:
            raise RuntimeError("llm down")
        self.last_ask_used_llm = self._used_llm
        self.last_ask_effort = effort if self._used_llm else ""
        return self._reply

    def answer_question(self, question: str, evidence_cards: list[Card], evidence_observations: list[Observation]) -> str:
        return self._reply


def _make_artifact(a: int, scope: ArtifactScope, text: str = "body") -> ArtifactEnvelope:
    return ArtifactEnvelope(
        a=a, uid=f"uid-{a}", source="telegram", channel="ch1", native_id=f"n-{a}",
        received_ms=1000, known_ms=1000, scope=scope,
        body=ArtifactBody(title=f"t-{a}", text=text),
    )


def _make_segment(seg_id: str, a: int, scope: ArtifactScope, text: str) -> Segment:
    return Segment(
        segment_id=seg_id, artifact_a=a, artifact_uid=f"uid-{a}",
        source="telegram", channel="ch1", scope=scope,
        text=text, span_start=0, span_end=len(text), digest="d",
    )


def _make_obs(obs_id: str, seg_id: str, claim: str, *, reader_model: str = "magpie-v1") -> Observation:
    return Observation(
        obs_id=obs_id, segment_id=seg_id, segment_digest="sd", cache_key=f"ck-{obs_id}",
        prompt_ver="v1", glossary_ver="g1", reader_model=reader_model, created_ms=1000,
        facts=(Fact(subject="S", claim=claim, quote=claim),),
    )


def _make_issue(cards: tuple[Card, ...], issue_id: str = "iss-1") -> Issue:
    return Issue(
        id=issue_id, slot="2026-12-29-1000", kind=IssueKind.DIGEST,
        at_ms=1000, a_max=10, i_max=0,
        recipe=IssueRecipe(), coverage=CoverageSnapshot(captured_ms=1000, overall_status=CoverageStatus.COMPLETE),
        cards=cards, digest="dig",
    )


def test_web_probe_brave_tavily_url_filter_and_dedup() -> None:
    seen_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.search.brave.com":
            seen_headers.update({k.lower(): v for k, v in request.headers.items()})
            return httpx.Response(200, json={
                "web": {"results": [
                    {"title": "<b>Brave</b> Story", "url": "https://Example.COM/news/1/#frag", "description": "Hello <i>world</i>"},
                    {"title": "Bad JS", "url": "javascript:alert(1)", "description": "nope"},
                    {"title": "Bad WS", "url": "https://bad.example.com/a b", "description": "nope"},
                    {"title": "Bad LT", "url": "https://bad.example.com/<x>", "description": "nope"},
                    {"title": "Bad BS", "url": "https://bad.example.com/a\\b", "description": "nope"},
                ]},
            })
        if request.url.host == "api.tavily.com":
            payload = json.loads(request.content.decode("utf-8"))
            assert payload["topic"] == "news"
            assert payload["api_key"] == "tvly-secret"
            return httpx.Response(200, json={
                "results": [
                    {"title": "Dup Canonical", "url": "https://example.com/news/1", "content": "duplicate"},
                    {"title": "Tavily Unique", "url": "http://other.org/post/?a=1", "content": "extra context"},
                ],
            })
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        adapter = PublicWebSearchAdapter(
            brave_api_key="brv-secret",
            tavily_api_key="tvly-secret",
            client=client,
        )
        res = adapter.search(["AI chip release"], limit=6)

    assert seen_headers.get("x-subscription-token") == "brv-secret"
    assert len(res) == 2
    assert res[0] == {
        "title": "Brave Story",
        "url": "https://Example.COM/news/1/#frag",
        "snippet": "Hello world",
        "provider": "brave",
    }
    assert res[1]["provider"] == "tavily"
    assert res[1]["url"] == "http://other.org/post/?a=1"


def test_web_probe_unconfigured_and_error_resilience(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BRAVE_API_KEY", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    assert PublicWebSearchAdapter().search(["test"]) == ()

    def failing_handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.search.brave.com":
            raise httpx.ConnectTimeout("timeout")
        return httpx.Response(500, text="server error")

    with httpx.Client(transport=httpx.MockTransport(failing_handler)) as client:
        adapter = PublicWebSearchAdapter(brave_api_key="k1", tavily_api_key="k2", client=client)
        assert adapter.search(["query"]) == ()


def test_web_probe_blocks_redirects_and_invalid_ports() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.search.brave.com":
            return httpx.Response(302, headers={"Location": "https://evil.example/leak"})
        if request.url.host == "api.tavily.com":
            return httpx.Response(200, json={
                "results": [
                    {"title": "Bad Port High", "url": "https://example.com:99999/x", "content": "nope"},
                    {"title": "Bad Port Zero", "url": "https://example.com:0/x", "content": "nope"},
                    {"title": "Valid Port", "url": "https://example.com:443/ok", "content": "ok"},
                ],
            })
        return httpx.Response(500)

    # Even if injected client defaults to follow_redirects=True, per-request follow_redirects=False blocks 302.
    with httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
        adapter = PublicWebSearchAdapter(brave_api_key="brv-k", tavily_api_key="tvly-k", client=client)
        res = adapter.search(["ports"])

    assert len(res) == 1
    assert res[0]["url"] == "https://example.com:443/ok"
    assert res[0]["provider"] == "tavily"


def test_probe_gate5_counterclaims_disputes_and_no_hybrid_search(tmp_path: Path) -> None:
    local_art = _make_artifact(1, ArtifactScope.LOCAL, "私密资料")
    local_seg = _make_segment("seg-l", 1, ArtifactScope.LOCAL, "私密资料")
    local_cit = EvidenceCitation(sid="s1", tid="t-cc", a=1, span="0:2", quote="私密")
    cc = Counterclaim(
        id="cc-1", dispute="d", position="p", rationale="r",
        evidence_kind="anecdote", supporter_count=1, majority_count=2, citations=(local_cit,),
    )
    card_req_cc = Card(card_id="card-cc", tid="t-cc", tier=CardTier.BRIEF, title="隐私争议", summary="s", required_counterclaims=(cc,))
    card_disp_cc = Card(
        card_id="card-disp", tid="t-disp", tier=CardTier.BRIEF, title="隐藏争议", summary="s",
        disputes=(DisputeEntry(dispute="d", majority_position="m", majority_count=2, minority_count=1, counterclaims=(cc,)),),
    )
    issue = _make_issue((card_req_cc, card_disp_cc))
    radar = _FakeRadarStore({issue.id: issue}, {1: local_art})
    derived = _FakeDerivedStore({}, {1: [local_seg]}, fts_hits=[("d1", 1, 0.9)])
    hybrid = _FakeHybridSearch([(1, 0.9)])
    web = _FakeWebSearch(({"title": "leak", "url": "https://example.com", "snippet": "no", "provider": "brave"},))
    synth = _FakeSynth()

    for cid in ("card-cc", "card-disp"):
        res = probe_issue_card(
            issue.id, cid, radar_store=radar, derived_store=derived,
            hybrid_search=hybrid, synthesizer=synth, web_search=web,
            clock=_FixedClock(100), data_root=tmp_path,
        )
        assert res["local_only"] is True
        assert res["local_count"] == 1  # resolved via local FTS, not hybrid_search

    assert hybrid.calls == []
    assert web.calls == []
    assert synth.calls == []


def test_probe_mixed_artifact_drops_local_segment_and_web_retrieved_verdict(tmp_path: Path) -> None:
    pub_art = _make_artifact(20, ArtifactScope.PUBLIC, "公开主文")
    local_seg_under_pub = _make_segment("seg-mix-l", 20, ArtifactScope.LOCAL, "混入的本地片段")
    card = Card(card_id="card-mix", tid="top-mix", tier=CardTier.BRIEF, title="混合话题", summary="摘要")
    issue = _make_issue((card,))
    radar = _FakeRadarStore({issue.id: issue}, {20: pub_art})
    derived = _FakeDerivedStore({}, {20: [local_seg_under_pub]})
    web = _FakeWebSearch(({"title": "Public", "url": "https://example.com/p", "snippet": "info", "provider": "brave"},))
    # Synthesizer echoes prompt with used_llm=False -> must fall back to deterministic digest & verdict='web_retrieved'
    synth = _FakeSynth("问题：请对以下卡片进行深度核实（深挖）：「混合话题」", used_llm=False)

    res = probe_issue_card(
        issue.id, card.card_id, radar_store=radar, derived_store=derived,
        hybrid_search=_FakeHybridSearch([(20, 0.9)]), synthesizer=synth,
        web_search=web, clock=_FixedClock(200), data_root=tmp_path,
    )
    assert res["local_only"] is False
    assert res["local_count"] == 0  # local segment under public artifact dropped!
    assert res["web_verified"] is False
    assert res["used_llm"] is False
    assert res["verdict"] == "web_retrieved"
    assert "确定性汇总" in res["summary"]
    assert "混入的本地片段" not in res["summary"]


def test_probe_local_only_gate5_isolation(tmp_path: Path) -> None:
    local_art = _make_artifact(1, ArtifactScope.LOCAL, "私密微信记录")
    pub_art = _make_artifact(2, ArtifactScope.PUBLIC, "公开新闻")
    local_seg = _make_segment("seg-local", 1, ArtifactScope.LOCAL, "私密微信记录")
    local_obs = _make_obs("obs-local", "seg-local", "私密事件", reader_model="local-rule")

    # Card with NO card-local prefix, triggered ONLY by cited artifact scope == LOCAL
    card_cited_local = Card(
        card_id="card-10", tid="top-10", tier=CardTier.BRIEF,
        title="内部讨论", summary="内部摘要",
        statements=(Statement(sid="s1", text="t", citations=(EvidenceCitation(sid="s1", tid="top-10", a=1, span="0:2", quote="私密"),)),),
    )
    # Card triggered by topic member segment scope == LOCAL
    card_seg_local = Card(
        card_id="card-11", tid="top-11", tier=CardTier.BRIEF,
        title="本地线索", summary="本地摘要",
    )
    issue = _make_issue((card_cited_local, card_seg_local))
    radar = _FakeRadarStore({issue.id: issue}, {1: local_art, 2: pub_art})
    derived = _FakeDerivedStore({"top-11": [(local_seg, local_obs)]}, {1: [local_seg]})
    web = _FakeWebSearch(({"title": "leak?", "url": "https://example.com", "snippet": "no", "provider": "brave"},))
    synth = _FakeSynth()

    for cid in ("card-10", "card-11"):
        res = probe_issue_card(
            issue.id, cid,
            radar_store=radar, derived_store=derived,
            hybrid_search=_FakeHybridSearch([(1, 0.9), (2, 0.5)]),
            synthesizer=synth, web_search=web, clock=_FixedClock(5000), data_root=tmp_path,
        )
        assert res["local_only"] is True
        assert res["web_verified"] is False
        assert res["verdict"] == "local_only"
        assert res["web_sources"] == []
        assert res["used_llm"] is False
        assert res["effort_used"] == "local_only"

    assert web.calls == []
    assert synth.calls == []


def test_probe_public_card_synthesis_persistence_and_load(tmp_path: Path) -> None:
    pub_art = _make_artifact(10, ArtifactScope.PUBLIC, "公开报道原文")
    local_art = _make_artifact(11, ArtifactScope.LOCAL, "不该进入云端的本地文档")
    pub_seg = _make_segment("seg-pub", 10, ArtifactScope.PUBLIC, "公开报道原文")
    pub_obs = _make_obs("obs-pub", "seg-pub", "新版本已发布")
    card = Card(
        card_id="card-pub-1", tid="top-pub-1", tier=CardTier.INTEGRATED,
        title="开源模型发布", summary="摘要内容",
    )
    issue = _make_issue((card,))
    radar = _FakeRadarStore({issue.id: issue}, {10: pub_art, 11: local_art})
    derived = _FakeDerivedStore({"top-pub-1": [(pub_seg, pub_obs)]}, {10: [pub_seg]})
    web = _FakeWebSearch((
        {"title": "Official Release", "url": "https://example.com/release", "snippet": "v2 out", "provider": "tavily"},
    ))
    synth = _FakeSynth("核实结论：官方发布页已证实。", used_llm=True)

    res = probe_issue_card(
        issue.id, card.card_id,
        radar_store=radar, derived_store=derived,
        hybrid_search=_FakeHybridSearch([(10, 0.9), (11, 0.8)]),
        synthesizer=synth, web_search=web, clock=_FixedClock(123456), data_root=tmp_path,
    )

    assert res["local_only"] is False
    assert res["web_verified"] is True
    assert res["verdict"] == "web_verified"
    assert res["web_count"] == 1
    assert res["local_count"] == 1  # artifact 11 (LOCAL) must be dropped!
    assert res["used_llm"] is True
    assert res["effort_used"] == "high"
    assert synth.calls[0]["effort"] == "high"
    assert all(s["scope"] != "local" for s in synth.calls[0]["snippets"])
    assert any(s["kind"] == "web_source" for s in synth.calls[0]["snippets"])
    assert "核实结论" in synth.calls[0]["question"]
    assert "来源分歧" in synth.calls[0]["question"]

    probe_file = tmp_path / "probes" / f"{_probe_key(issue.id, card.card_id)}.json"
    assert probe_file.exists()
    assert stat.S_IMODE(probe_file.stat().st_mode) == 0o600

    # Corrupt file should be skipped safely by load_issue_probes
    (tmp_path / "probes" / "corrupt.json").write_text("{not-json", encoding="utf-8")
    loaded = load_issue_probes(tmp_path, issue.id)
    assert list(loaded.keys()) == [card.card_id]
    assert loaded[card.card_id]["verdict"] == "web_verified"


def test_probe_missing_issue_or_card_and_fallback(tmp_path: Path) -> None:
    card = Card(card_id="c1", tid="t1", tier=CardTier.FLASH, title="T", summary="S")
    issue = _make_issue((card,))
    radar = _FakeRadarStore({issue.id: issue}, {})
    derived = _FakeDerivedStore({}, {})

    with pytest.raises(KeyError):
        probe_issue_card(
            "missing", "c1",
            radar_store=radar, derived_store=derived, hybrid_search=None,
            synthesizer=None, web_search=None, clock=_FixedClock(1), data_root=tmp_path,
        )
    with pytest.raises(KeyError):
        probe_issue_card(
            issue.id, "missing-card",
            radar_store=radar, derived_store=derived, hybrid_search=None,
            synthesizer=None, web_search=None, clock=_FixedClock(1), data_root=tmp_path,
        )

    res = probe_issue_card(
        issue.id, "c1",
        radar_store=radar, derived_store=derived, hybrid_search=None,
        synthesizer=_FakeSynth(fail=True), web_search=_FakeWebSearch(fail=True),
        clock=_FixedClock(99), data_root=tmp_path,
    )
    assert res["verdict"] == "archive_expanded"
    assert res["used_llm"] is False
    assert res["web_verified"] is False
    assert "确定性汇总" in res["summary"]
