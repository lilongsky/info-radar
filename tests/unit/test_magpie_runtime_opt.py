"""Unit tests for Magpie runtime optimization, Phase 2 Codex fixes, AIMD, and 2-pass Discover."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest

from inforadar.adapters.magpie.client import (
    DEFAULT_MAGPIE_MODEL,
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
)
from inforadar.adapters.magpie.concurrency import MagpieTransientError, parse_retry_after
from inforadar.adapters.magpie.llm_discover import _resolve_merges_cycle_safe, llm_discover_topics
from inforadar.adapters.magpie.llm_tasks import llm_compress_card, llm_synthesize_card
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter, _parse_cloud_observation
from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import BudgetDecision, RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, QuarantineState
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import AlertSignal, Fact, Observation, Provenance, RumorSignal, SpeakerRole
from inforadar.contracts.topic import Topic
from inforadar.usecases.discover import discover_topics
from inforadar.usecases.read import _AimdController, run_blind_read


class _FakeClock:
    def now_ms(self) -> int:
        return 1_798_300_000_000


class _FakeBudget:
    def __init__(self, *, daily_limit: int = 10_000_000, max_strikes: int = 3) -> None:
        self.daily_limit, self.max_strikes = daily_limit, max_strikes
        self.holds: dict[str, int] = {}
        self.settled: dict[str, int] = {}
        self.strikes: dict[str, int] = {}

    def current_day(self) -> str:
        return "2026-12-28"

    def check_budget(self, estimated_usd_micro: int, for_backfill: bool = False) -> BudgetDecision:
        spent = sum(self.settled.get(k, v) for k, v in self.holds.items())
        allowed = spent + estimated_usd_micro <= self.daily_limit
        return BudgetDecision(allowed=allowed, allow_backfill=allowed, spent_usd_micro=spent, daily_limit_usd_micro=self.daily_limit, usage_pct=100.0 * spent / max(1, self.daily_limit), reason="" if allowed else "limit")

    def reserve(self, spend_id: str, model: str, held_usd_micro: int) -> bool:
        self.holds[spend_id] = held_usd_micro
        return True

    def settle(self, spend_id: str, paid_usd_micro: int) -> None:
        self.settled[spend_id] = paid_usd_micro

    def record_failure(self, key: str, error: str) -> QuarantineState:
        cnt = self.strikes.get(key, 0) + 1
        self.strikes[key] = cnt
        return QuarantineState(key=key, strikes=cnt, last_error=error, is_quarantined=cnt >= self.max_strikes)

    def is_quarantined(self, key: str) -> bool:
        return self.strikes.get(key, 0) >= self.max_strikes


def _seg(sid: str, text: str = "测试内容", scope: ArtifactScope = ArtifactScope.PUBLIC, span_start: int = 0) -> Segment:
    return Segment(segment_id=sid, artifact_a=1, artifact_uid="u1", source="coolapk", channel="c1", scope=scope, posted_ms=1000, text=text, speaker_roles=("author",), span_start=span_start, span_end=span_start + len(text), digest=f"dig-{sid}")


def _obs(oid: str, subject: str, claim: str = "实测数据", *, model: str = "m", created_ms: int = 1_798_300_000_000, alert: AlertSignal | None = None, rumor: RumorSignal | None = None) -> Observation:
    return Observation(obs_id=oid, segment_id=f"seg-{oid}", segment_digest=f"dig-{oid}", cache_key=f"ck-{oid}", reader_model=model, prompt_ver="v1", glossary_ver="g1", facts=(Fact(claim=claim, subject=subject, provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, span="0:4", quote=claim),), voices=(), alert=alert, rumor=rumor, created_ms=created_ms)


def test_default_model_priority_and_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MAGPIE_MODEL", raising=False)
    monkeypatch.delenv("LLM_MODEL_ANALYZE", raising=False)
    assert MagpieClient().model == DEFAULT_MAGPIE_MODEL == "group/inforadar2-deepseek-v41-flash"
    monkeypatch.setenv("LLM_MODEL_ANALYZE", "fallback-env-model")
    assert MagpieClient().model == "fallback-env-model"
    monkeypatch.setenv("MAGPIE_MODEL", "primary-env-model")
    assert MagpieClient().model == "primary-env-model"
    assert MagpieClient(model="explicit-model").model == "explicit-model"


def test_connection_pool_reuse_and_close_leaves_injected_open() -> None:
    owned = MagpieClient(base_url="https://magpie.example/v1", api_key="k")
    c1 = owned._http_client("https://magpie.example/v1/chat/completions")
    c2 = owned._http_client("https://magpie.example/v1/chat/completions")
    assert c1 is c2
    assert c1._transport._pool._max_connections == 32
    assert c1._transport._pool._max_keepalive_connections == 16
    owned.close()
    assert c1.is_closed and owned._owned_client is None

    injected = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={})))
    wrapper = MagpieClient(base_url="https://magpie.example/v1", api_key="k", client=injected)
    assert wrapper._http_client("https://magpie.example/v1/chat/completions") is injected
    wrapper.close()
    assert not injected.is_closed
    injected.close()


def test_transient_retry_billable_empty_200_and_no_outage_quarantine() -> None:
    assert parse_retry_after("999") == 30.0
    assert parse_retry_after("2.5") == 2.5
    assert parse_retry_after("-5") == 0.0
    assert parse_retry_after("not-a-date") is None

    sleeps: list[float] = []
    attempts = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "45"}, json={})
        if attempts["n"] == 2:
            # Billable HTTP 200 with empty content (P1-14: MUST stay settled at usage cost, NOT 0!)
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": "   "}}], "usage": {"cost_usd_micro": 55}})
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": '{"ok": true}'}}], "usage": {"cost_usd_micro": 120}})

    budget = _FakeBudget()
    client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=budget, client=httpx.Client(transport=httpx.MockTransport(handler)), max_retries=2, sleep_fn=sleeps.append)
    assert client.complete_json("sys", {"a": 1}, quarantine_key="q1") == {"ok": True}
    assert attempts["n"] == 3 and sleeps[0] == 30.0
    assert sorted(budget.settled.values()) == [0, 55, 120]
    assert budget.strikes == {}

    # P1-15: 503 outage must NOT quarantine input.
    fail_budget = _FakeBudget()
    fail_client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=fail_budget, client=httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(503, json={}))), max_retries=2, sleep_fn=lambda s: None)
    with pytest.raises(MagpieTransientError) as exc_info:
        fail_client.complete_json("sys", {"x": 1}, quarantine_key="q503")
    assert exc_info.value.status_code == 503
    assert all(v == 0 for v in fail_budget.settled.values())
    assert fail_budget.strikes == {}

    # P1-14: ConnectError releases hold to 0; post-dispatch ReadTimeout leaves hold unsettled!
    t_calls = {"n": 0}

    def timeout_handler(req: httpx.Request) -> httpx.Response:
        t_calls["n"] += 1
        if t_calls["n"] == 1:
            raise httpx.ConnectError("pre-dispatch reset")
        if t_calls["n"] == 2:
            raise httpx.ReadTimeout("post-dispatch slow")
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": '{"done": 1}'}}], "usage": {"cost_usd_micro": 80}})

    t_budget = _FakeBudget()
    t_client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=t_budget, client=httpx.Client(transport=httpx.MockTransport(timeout_handler)), max_retries=2, sleep_fn=lambda s: None)
    assert t_client.complete_json("sys", {}) == {"done": 1}
    assert t_calls["n"] == 3 and len(t_budget.holds) == 3
    assert sorted(t_budget.settled.values()) == [0, 80]  # ReadTimeout hold kept unsettled!
    assert t_budget.strikes == {}


@pytest.mark.parametrize("status_code", [400, 401, 403])
def test_non_retryable_errors_never_retry(status_code: int) -> None:
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(status_code, json={"error": "bad"})

    budget = _FakeBudget()
    client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=budget, client=httpx.Client(transport=httpx.MockTransport(handler)), max_retries=2, sleep_fn=lambda s: None)
    with pytest.raises(httpx.HTTPStatusError):
        client.complete_json("sys", {}, quarantine_key="q4xx")
    assert calls["n"] == 1 and list(budget.settled.values()) == [0]

    with pytest.raises(LocalScopeCloudLeakError):
        client.complete_json("sys", {}, scopes=[ArtifactScope.LOCAL])
    tight = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=_FakeBudget(daily_limit=1), client=httpx.Client(transport=httpx.MockTransport(handler)), max_retries=2, sleep_fn=lambda s: None)
    with pytest.raises(MagpieBudgetError):
        tight.complete_json("sys", {})
    q_budget = _FakeBudget(max_strikes=1)
    q_budget.record_failure("qk", "boom")
    q_client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=q_budget, client=httpx.Client(transport=httpx.MockTransport(handler)), max_retries=2, sleep_fn=lambda s: None)
    with pytest.raises(MagpieQuarantinedError):
        q_client.complete_json("sys", {}, quarantine_key="qk")
    assert calls["n"] == 1


def test_explicit_effort_per_stage_and_cache_key_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MAGPIE_REASONING_EFFORT", raising=False)
    sent: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        sent.append(body)
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"observations": [{"segment_id": "s1", "facts": [{"claim": "x", "subject": "y", "span": "1:3", "quote": "bc"}], "voices": []}]})}}]})

    client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", client=httpx.Client(transport=httpx.MockTransport(handler)))
    adapter1 = MagpieReaderAdapter(client=client, clock=_FakeClock(), blind_read_prompt="prompt-A")
    obs1 = adapter1.read([_seg("s1", "abcdef", span_start=100)], {})
    assert sent[-1]["reasoning_effort"] == "none"  # explicit "none" sent on wire!
    assert obs1[0].prompt_ver == "blind_read_v1"
    assert obs1[0].facts[0].span == "101:103"  # P1-03 translated to artifact-relative!

    adapter2 = MagpieReaderAdapter(client=client, clock=_FakeClock(), blind_read_prompt="prompt-B")
    obs2 = adapter2.read([_seg("s1", "abcdef", span_start=100)], {})
    assert obs1[0].cache_key != obs2[0].cache_key  # P2-06 prompt affects cache_key!

    # Explicit env override honored everywhere.
    monkeypatch.setenv("MAGPIE_REASONING_EFFORT", "medium")
    pinned = MagpieClient(base_url="https://magpie.example/v1", api_key="k", client=httpx.Client(transport=httpx.MockTransport(handler)))
    MagpieReaderAdapter(client=pinned, clock=_FakeClock()).read([_seg("s1", "abcdef")], {})
    assert sent[-1]["reasoning_effort"] == "medium"


def test_strict_schema_bool_quote_and_local_leak_guards() -> None:
    seg = _seg("s1", "hello world", span_start=20)
    with pytest.raises(ValueError):
        _parse_cloud_observation(seg, {"segment_id": "s1"}, model="m", prompt_ver="v1", g_ver="g1", cache_key="ck", now_ms=1)
    obs = _parse_cloud_observation(
        seg,
        {"segment_id": "s1", "facts": [{"claim": "paraphrased claim", "subject": "sub", "span": "0:5"}], "voices": [], "alert": {"triggered": "false"}, "rumor": {"is_rumor": "0", "single_source": "false"}},
        model="m", prompt_ver="v1", g_ver="g1", cache_key="ck", now_ms=1,
    )
    assert obs.facts[0].quote == ""  # Never fabricated from claim!
    assert obs.facts[0].span == "20:25"
    assert obs.alert is None and obs.rumor is None  # "false" / "0" never truthy!

    # P0-01: local-deterministic obs blocked in discover, synthesize, compress.
    local_obs = _obs("o-loc", "secret", model="local-deterministic")

    class _FailIfCalled(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")
            self.called = False

        def is_configured(self) -> bool:
            return True

        def complete_json(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            self.called = True
            return {}

    guard_client = _FailIfCalled()
    assert llm_discover_topics(guard_client, [local_obs], [], 1) == ((), {})
    cov = CoverageSnapshot(captured_ms=1, overall_status=CoverageStatus.COMPLETE)
    assert llm_synthesize_card(guard_client, Topic(tid="t1", subject="s", episode="e", opened_ms=1), [local_obs], [], [], cov, CardTier.BRIEF, 100) is None
    assert llm_compress_card(guard_client, Card(card_id="card-local-1", tid="t1", tier=CardTier.BRIEF, title="t", summary="x" * 200, char_count=200), 50) is None
    assert not guard_client.called


def test_online_reader_propagates_errors_and_single_budget_owner(tmp_path: Path) -> None:
    client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", client=httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(502, json={}))))
    adapter = MagpieReaderAdapter(client=client, clock=_FakeClock())
    with pytest.raises(MagpieTransientError):
        adapter.read([_seg("s1", "线上内容")], {})
    offline_obs = MagpieReaderAdapter(client=client, clock=_FakeClock(), offline=True).read([_seg("s1", "离线内容")], {})
    assert len(offline_obs) == 1 and offline_obs[0].reader_model == "deterministic-fallback"

    # P1-13: owns_budget prevents double-reserve in run_blind_read.
    init_databases(tmp_path)
    r_conn, d_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite")
    try:
        radar, derived = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn)
        radar.ingest_batch_with_checkpoint([ArtifactEnvelope(uid="u-1", source="coolapk", channel="feed", native_id="n-1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="单预算测试"))], "test", "c1", 1000)
        budget = _FakeBudget()

        def ok_handler(req: httpx.Request) -> httpx.Response:
            body = json.loads(req.content)
            segs = json.loads(body["messages"][1]["content"])["segments"]
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"observations": [{"segment_id": s["segment_id"], "facts": [], "voices": []} for s in segs]})}}], "usage": {"cost_usd_micro": 42}})

        bc = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=budget, client=httpx.Client(transport=httpx.MockTransport(ok_handler)))
        ba = MagpieReaderAdapter(client=bc, clock=_FakeClock())
        assert ba.owns_budget is True
        rep = run_blind_read(radar, derived, ba, _FakeClock(), RuntimeConfig(env="shadow", batch_segments=2, cloud_gateway_concurrency=2), budget=budget)
        assert rep.observations_saved == 1
        assert len(budget.holds) == 1 and list(budget.settled.values()) == [42]
    finally:
        r_conn.close()
        d_conn.close()


def test_aimd_controller_and_sliding_pool(tmp_path: Path) -> None:
    aimd = _AimdController(max_workers=8)
    assert aimd.target == 4
    aimd.on_transient_error()
    assert aimd.target == 2
    aimd.on_transient_error()
    assert aimd.target == 1
    for _ in range(3):
        aimd.on_success()
    assert aimd.target == 2

    init_databases(tmp_path)
    r_conn, d_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "derived.sqlite")
    try:
        radar, derived = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn)
        envs = [ArtifactEnvelope(uid=f"u-{i}", source="coolapk", channel="feed", native_id=f"n-{i}", rev=1, posted_ms=1000 + i, received_ms=1000 + i, known_ms=1000 + i, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text=f"滑动并发条目 {i}")) for i in range(6)]
        radar.ingest_batch_with_checkpoint(envs, "test", "c1", 1000)

        lock, saved_order = threading.Lock(), []
        orig_save_batch = derived.save_observations

        def _track_save_batch(obs_list: Sequence[Observation]) -> None:
            with lock:
                saved_order.extend(o.segment_id for o in obs_list)
            orig_save_batch(obs_list)

        derived.save_observations = _track_save_batch  # type: ignore[method-assign]

        class _MixedReader:
            def read(self, segments: Sequence[Segment], glossary: Mapping[str, str]) -> Sequence[Observation]:
                txt = segments[0].text
                if "条目 0" in txt:
                    time.sleep(0.12)
                if "条目 2" in txt:
                    raise MagpieTransientError("HTTP 429 rate limit", status_code=429)
                return tuple(Observation(obs_id=f"obs-{s.segment_id}", segment_id=s.segment_id, segment_digest=s.digest, cache_key=f"ck-{s.segment_id}", reader_model="mock", prompt_ver="v1", glossary_ver="g1", facts=(), voices=(), created_ms=1_798_300_000_000) for s in segments)

        budget = _FakeBudget()
        rep = run_blind_read(radar, derived, _MixedReader(), _FakeClock(), RuntimeConfig(env="shadow", batch_segments=1, cloud_gateway_concurrency=4), budget=budget)
        assert rep.observations_saved == 5 and rep.failed_batches == 1
        assert budget.strikes == {}  # P1-15: 429 transient error never quarantines!
        assert len(saved_order) == 5 and saved_order[-1] == derived.get_segments_for_artifact(1)[0].segment_id
    finally:
        r_conn.close()
        d_conn.close()


def test_two_pass_discover_phase2_fixes_and_synthesis_citation_filter() -> None:
    topics = {f"t-{k}": Topic(tid=f"t-{k}", subject=k.upper(), episode="init", opened_ms=1) for k in ("a", "b", "c", "d")}
    # Reject cycles, chains (b->a then c->b), unknown targets, and existing topics.
    merges = _resolve_merges_cycle_safe(
        [{"from_tid": "t-b", "into_tid": "t-a"}, {"from_tid": "t-a", "into_tid": "t-b"}, {"from_tid": "t-c", "into_tid": "t-b"}, {"from_tid": "t-d", "into_tid": "t-unknown"}, {"from_tid": "t-existing", "into_tid": "t-a"}],
        topics, {"t-existing"},
    )
    assert merges == {"t-b": "t-a"}

    seen_catalogs: list[list[str]] = []
    seen_qkeys: list[str] = []

    class _DiscoverMock(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")
            self.lock, self.consolidation_calls, self.shard_calls = threading.Lock(), 0, 0

        def is_configured(self) -> bool:
            return True

        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            expected_effort = "high" if "proposed_topics" in payload else "none"
            assert kwargs.get("reasoning_effort") == expected_effort
            if "proposed_topics" in payload:
                with self.lock:
                    self.consolidation_calls += 1
                p = payload["proposed_topics"]
                return {"merges": [{"from_tid": p[1]["tid"], "into_tid": p[0]["tid"]}]}
            with self.lock:
                self.shard_calls += 1
                seen_catalogs.append([t["tid"] for t in payload["existing_topics"]])
                seen_qkeys.append(str(kwargs.get("quarantine_key")))
            return {"assignments": [{"obs_id": o["obs_id"], "create_new": True, "identity": {"subject": o["facts"][0]["subject"], "event": o["facts"][0]["claim"], "version": "", "phase": "initial", "central_question": "q?"}} for o in payload["observations"]]}

    existing = [Topic(tid=f"t-old-{i}", subject=f"old-{i}", episode="init", opened_ms=1000 - i) for i in range(120)]
    obs_list = [_obs(f"o{i}", f"议题{i}", "同事件") for i in range(15)] + [_obs("odup1", "议题 0", "同事件"), _obs("odiff", "议题 0", "另一件事")]
    mock = _DiscoverMock()
    new_topics, assignments = llm_discover_topics(mock, obs_list, existing, 1_798_300_000_000, batch_size=5, max_workers=4, consolidate_threshold=12)
    assert mock.shard_calls == 4 and mock.consolidation_calls == 1
    assert seen_catalogs[0][0] == "t-old-0" and len(seen_catalogs[0]) == 100  # P2-04 newest 100!
    assert all(k.startswith("discover:") and len(k) == len("discover:") + 12 for k in seen_qkeys)  # P1-15 content hash!
    assert assignments["odup1"] == assignments["o0"]
    assert assignments["odiff"] != assignments["o0"]  # P1-07 distinct event stays separate!
    assert len(new_topics) == 15  # 16 distinct (15 + odiff) minus 1 consolidated merge

    # P1-01 & P1-12: synthesis filters invalid artifact `a` and prioritizes alert + newest obs.
    synth_payloads: list[Mapping[str, Any]] = []

    class _SynthMock(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")

        def is_configured(self) -> bool:
            return True

        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            synth_payloads.append(payload)
            return {"title": "T", "summary": "摘要", "tier": "brief", "statements": [{"sid": "s1", "text": "正文", "citations": [{"a": 999, "quote": "假引用"}, {"a": 2, "quote": "真引用"}]}]}

    obs_many = [_obs(f"n-{i}", "T", created_ms=100 + i) for i in range(20)]
    obs_many[0] = _obs("alert-0", "T", created_ms=1, alert=AlertSignal(triggered=True, category="bug", severity="high", reason="严重故障", subject="T"))
    cov = CoverageSnapshot(captured_ms=1, overall_status=CoverageStatus.COMPLETE)
    card = llm_synthesize_card(_SynthMock(), Topic(tid="t1", subject="T", episode="init", opened_ms=1), obs_many, [], [], cov, CardTier.BRIEF, 120, valid_artifact_as={2})
    assert card is not None and [c.a for c in card.statements[0].citations] == [2]
    sent_ids = [o["obs_id"] for o in synth_payloads[0]["observations"]]
    assert len(sent_ids) == 16 and "alert-0" in sent_ids and "n-19" in sent_ids and "n-1" not in sent_ids
    assert synth_payloads[0]["observations"][0]["alert"]["reason"] == "严重故障"


def test_discover_usecase_filters_local_obs_and_sorts_asc() -> None:
    seen: list[str] = []
    linked: list[tuple[str, str, str, int]] = []

    class _FakeDiscoverer:
        last_assignments: dict[str, str] = {}

        def discover(self, observations: Sequence[Observation], existing_topics: Sequence[Topic]) -> Sequence[Topic]:
            seen.extend(o.obs_id for o in observations)
            return ()

    class _FakeRadar:
        def list_topics(self, limit: int = 5000) -> list[Topic]:
            return []

        def upsert_topics(self, topics: Sequence[Topic]) -> None:
            return None

    class _FakeDerived:
        def link_topic_members(self, links: Sequence[tuple[str, str, str, int]]) -> None:
            linked.extend(links)

    o_new = _obs("new", "S", created_ms=200)
    o_old = _obs("old", "S", created_ms=100)
    o_loc = _obs("loc", "S", model="local-deterministic", created_ms=150)
    discover_topics(_FakeRadar(), _FakeDerived(), _FakeClock(), RuntimeConfig(env="shadow"), observations=[o_new, o_loc, o_old], discoverer=_FakeDiscoverer())  # type: ignore[arg-type]
    assert seen == ["old", "new"]  # local filtered out AND sorted ASC!
    assert [row[2] for row in linked] == ["old", "loc", "new"]
