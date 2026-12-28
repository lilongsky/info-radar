"""Unit tests for Magpie client, reader adapter, recorder, notify, and source registry."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from inforadar.adapters.magpie import (
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
    MagpieReaderAdapter,
    MagpieRecorder,
    MagpieTruncationError,
    RecorderMissError,
    build_outbound_ssl_context,
    compute_request_key,
)
from inforadar.adapters.notify import OutboxDispatcher, ShadowSink
from inforadar.adapters.sources import DuplicateSourceOwnerError, SourceRegistry
from inforadar.contracts.artifact import ArtifactScope, Segment
from inforadar.contracts.config import BudgetDecision
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, QuarantineState
from inforadar.contracts.evidence import Counterclaim, EvidenceCitation
from inforadar.contracts.intent import IntentKind, IntentRecord, WatchSpec
from inforadar.contracts.issue import CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.topic import Topic


class _FakeClock:
    def __init__(self, now: int = 1_765_800_000_000) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


class _FakeBudget:
    def __init__(self, *, daily_limit: int = 100_000, max_strikes: int = 3) -> None:
        self.daily_limit = daily_limit
        self.max_strikes = max_strikes
        self.holds: dict[str, int] = {}
        self.settled: dict[str, int] = {}
        self.strikes: dict[str, int] = {}

    def current_day(self) -> str:
        return "2026-12-16"

    def check_budget(self, estimated_usd_micro: int, for_backfill: bool = False) -> BudgetDecision:
        spent = sum(self.settled.get(k, v) for k, v in self.holds.items())
        allowed = spent + estimated_usd_micro <= self.daily_limit
        return BudgetDecision(
            allowed=allowed, allow_backfill=not for_backfill or allowed,
            spent_usd_micro=spent, daily_limit_usd_micro=self.daily_limit,
            usage_pct=100.0 * spent / max(1, self.daily_limit),
            reason="" if allowed else "daily budget exceeded",
        )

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


def _seg(sid: str, text: str, scope: ArtifactScope = ArtifactScope.PUBLIC) -> Segment:
    return Segment(
        segment_id=sid, artifact_a=1, artifact_uid="u1", source="coolapk",
        channel="c1", scope=scope, posted_ms=1000, text=text,
        speaker_roles=("author",), span_start=0, span_end=len(text), digest=f"dig-{sid}",
    )


def test_magpie_client_privacy_budget_tls_truncation_and_quarantine(tmp_path: Path) -> None:
    calls: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        calls.append(body)
        user_payload = json.loads(body["messages"][1]["content"])
        segs = user_payload["segments"]
        # Simulate truncation when batch > 1, succeed when split to size 1
        if len(segs) > 1:
            return httpx.Response(200, json={
                "choices": [{"finish_reason": "length", "message": {"content": "{}"}}],
                "usage": {"prompt_tokens": 50, "completion_tokens": 20},
            })
        s = segs[0]
        if s["segment_id"] == "bad-seg":
            return httpx.Response(200, json={
                "choices": [{"finish_reason": "stop", "message": {"content": "not-valid-json"}}],
            })
        return httpx.Response(200, json={
            "choices": [{
                "finish_reason": "stop",
                "message": {"content": json.dumps({"observations": [{
                    "segment_id": s["segment_id"],
                    "facts": [{"claim": s["text"], "subject": "M4", "provenance": "firsthand", "speaker_role": "author"}],
                    "voices": [],
                    "unknowns": [],
                }]})},
            }],
            "usage": {"prompt_tokens": 100, "completion_tokens": 40},
        })

    budget = _FakeBudget(daily_limit=1_000_000)
    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = MagpieClient(
        base_url="https://magpie.example/v1", api_key="test-key",
        budget=budget, clock=_FakeClock(), client=http_client,
    )

    # 1. Local scope MUST NEVER enter cloud call
    with pytest.raises(LocalScopeCloudLeakError):
        client.complete_segment_batch("sys", [_seg("s-loc", "secret", ArtifactScope.LOCAL)], {})
    assert len(calls) == 0

    # 2. Truncation splits batch and retries, preserving max_tokens=16384 & reasoning_effort=low
    obs_rows = client.complete_segment_batch("sys", [_seg("s1", "M4 降价"), _seg("s2", "M4Pro 实测")], {})
    assert len(obs_rows) == 2
    assert calls[0]["max_tokens"] == 16384
    assert calls[0]["reasoning_effort"] == "low"
    assert calls[0]["response_format"] == {"type": "json_object"}
    assert len(budget.settled) == 3  # 1 truncated + 2 split calls settled

    # 3. 3-strike quarantine on bad input (never marked as low value)
    for _ in range(3):
        with pytest.raises(ValueError):
            client.complete_segment_batch("sys", [_seg("bad-seg", "broken")], {})
    with pytest.raises(MagpieQuarantinedError):
        client.complete_segment_batch("sys", [_seg("bad-seg", "broken")], {})

    # 4. Budget exhaustion check
    tight_budget = _FakeBudget(daily_limit=10)
    tight_client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", budget=tight_budget, client=http_client)
    with pytest.raises(MagpieBudgetError):
        tight_client.complete_segment_batch("sys", [_seg("s1", "hello")], {})

    # 5. TLS host matching returns None when CA file absent
    assert build_outbound_ssl_context("https://other.example/x", ca_file=tmp_path / "missing.pem", ca_hosts=["api.bilibili.com"]) is None


def test_reader_adapter_local_partition_recorder_and_synthesis(tmp_path: Path) -> None:
    cloud_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        segs = json.loads(body["messages"][1]["content"])["segments"]
        cloud_calls.extend(s["segment_id"] for s in segs)
        return httpx.Response(200, json={
            "choices": [{
                "finish_reason": "stop",
                "message": {"content": json.dumps({"observations": [
                    {"segment_id": s["segment_id"], "facts": [{"claim": "云端提取", "subject": "Mac mini"}]}
                    for s in segs
                ]})},
            }],
        })

    client = MagpieClient(
        base_url="https://magpie.example/v1", api_key="k",
        clock=_FakeClock(), client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    adapter = MagpieReaderAdapter(client=client, clock=_FakeClock())
    obs = adapter.read([_seg("pub1", "Mac mini 降价 500 元"), _seg("loc1", "本地未写芯片的二手小主机", ArtifactScope.LOCAL)], {"M4": "Apple M4"})
    assert len(obs) == 2
    assert cloud_calls == ["pub1"]  # loc1 never sent to cloud!
    assert obs[1].reader_model == "local-deterministic"
    assert obs[1].unknowns

    # Recorder record -> replay
    rec_file = tmp_path / "magpie_fixture.json"
    rec = MagpieRecorder(rec_file, mode="record")
    payload = {"segment_ids": ["pub1"], "glossary": {}}
    rec.get_or_record(stage="blind_read", model=client.model, payload=payload, live_fn=lambda: {"observations": [{"segment_id": "pub1", "facts": [{"claim": "recorded", "subject": "M4"}]}]})
    replay_rec = MagpieRecorder(rec_file, mode="replay")
    replay_adapter = MagpieReaderAdapter(client=client, recorder=replay_rec, clock=_FakeClock())
    replayed = replay_adapter.read([_seg("pub1", "x")], {})
    assert replayed[0].facts[0].claim == "recorded"
    with pytest.raises(RecorderMissError):
        replay_rec.get_or_record(stage="blind_read", model="m", payload={"missing": 1})

    # Match + Discover + Synthesize
    watch = WatchSpec(target="mini-pc", query="Mac mini", required_terms=("Mac mini",), required_specs=("RAM",), expires_ms=2_000_000_000_000, created_ms=100)
    matches = adapter.match(obs[1], [IntentRecord(i=1, target="mac", kind=IntentKind.RULE, at_ms=1, value="小主机")], [watch])
    assert any(m.kind == IntentKind.WATCH and not m.matched and "RAM" in m.unknown_specs for m in matches)

    topics = adapter.discover(obs, ())
    assert topics and topics[0].identity is not None
    cc = Counterclaim(id="cc1", dispute="散热", position="满载降频", rationale="实测72度", evidence_kind="measurement", supporter_count=1, majority_count=14, citations=(EvidenceCitation(sid="s-cc-1", tid=topics[0].tid, a=1, span="0:5", quote="实测72度"),))
    cov = CoverageSnapshot(captured_ms=100, overall_status=CoverageStatus.PARTIAL, receipt_line="B站本期数据采集不全")
    card = adapter.synthesize(topics[0], obs, (), (cc,), cov, CardTier.INTEGRATED, 280)
    assert card.headcount_contrast == "14 人 vs 1 人"
    assert "B站本期数据采集不全" in card.summary


def test_notify_shadow_sink_outbox_and_source_registry(tmp_path: Path) -> None:
    class _OutboxRadar:
        def __init__(self, issue: Issue) -> None:
            self.issue = issue
            self.statuses = {("iss-1", "tg"): "pending"}
            self.receipts: dict[tuple[str, str], str | None] = {}

        def list_outbox_pending(self, limit: int = 100):
            return [(i, d, s) for (i, d), s in self.statuses.items() if s == "pending"]

        def get_issue(self, issue_id: str) -> Issue | None:
            return self.issue if issue_id == self.issue.id else None

        def update_outbox_status(self, issue_id: str, dest: str, status: str, receipt: str | None = None) -> None:
            self.statuses[(issue_id, dest)] = status
            self.receipts[(issue_id, dest)] = receipt

    issue = Issue(
        id="iss-1", slot="2026-12-16-pm", kind=IssueKind.DIGEST, at_ms=1000, a_max=1, i_max=0,
        recipe=IssueRecipe(), coverage=CoverageSnapshot(captured_ms=1000, overall_status=CoverageStatus.COMPLETE),
        cards=(), digest="ok",
    )
    radar = _OutboxRadar(issue)
    sink = ShadowSink(tmp_path / "shadow_delivery.jsonl")
    dispatcher = OutboxDispatcher(radar, sink, env="shadow")

    s1 = dispatcher.dispatch_pending()
    assert s1.sent == 1 and radar.statuses[("iss-1", "tg")] == "sent"
    s2 = dispatcher.dispatch_pending()
    assert s2.attempted == 0  # idempotent: sent rows are not re-sent
    assert len(sink.read_entries()) == 1

    # Shadow refuses non-ShadowSink
    class _ExtSink:
        def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]:
            return True, "ext"

    with pytest.raises(RuntimeError):
        OutboxDispatcher(radar, _ExtSink(), env="shadow").dispatch_pending()

    # SourceRegistry single-owner enforcement
    reg = SourceRegistry()
    reg.register("v1", object())  # type: ignore[arg-type]
    with pytest.raises(DuplicateSourceOwnerError):
        reg.register("v1", object())  # type: ignore[arg-type]
