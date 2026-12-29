"""Unit tests for incremental unassigned-only topic discovery and shard sizing."""

from __future__ import annotations

import threading
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from inforadar.adapters.magpie.client import MagpieClient
from inforadar.adapters.magpie.llm_discover import llm_discover_topics
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.observation import Fact, Observation, Provenance, SpeakerRole
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.usecases.discover import discover_topics


class _FixedClock:
    def __init__(self, ts_ms: int = 1_798_300_000_000) -> None:
        self.ts_ms = ts_ms

    def now_ms(self) -> int:
        return self.ts_ms


def _obs(oid: str, subject: str, claim: str = "实测数据", *, created_ms: int = 1_798_299_000_000) -> Observation:
    return Observation(
        obs_id=oid, segment_id=f"seg-{oid}", segment_digest=f"dig-{oid}", cache_key=f"ck-{oid}",
        reader_model="cloud-model", prompt_ver="v1", glossary_ver="g1",
        facts=(Fact(claim=claim, subject=subject, provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, span="0:4", quote=claim),),
        voices=(), created_ms=created_ms,
    )


def _topic(tid: str, subject: str, event: str = "evt", opened_ms: int = 1_798_290_000_000) -> Topic:
    return Topic(
        tid=tid, subject=subject, episode="initial", opened_ms=opened_ms,
        identity=TopicIdentity(subject=subject, event=event, phase="initial", central_question=f"{subject}?"),
    )


@pytest.mark.parametrize("use_batch_api", [True, False])
def test_discover_skips_already_assigned_obs_and_retains_open_tid(use_batch_api: bool) -> None:
    assigned_obs = _obs("o-assigned", "不同标题", "不同内容")
    new_obs = _obs("o-new", "新议题", "新事件")
    open_topic = _topic("t-open-1", "原始主线", "旧事件")
    seen_by_llm: list[str] = []
    links: list[tuple[str, str, str, int]] = []

    class _FakeRadar:
        def list_topics(self, limit: int = 5000) -> list[Topic]:
            return [open_topic]

        def upsert_topics(self, topics: Sequence[Topic]) -> None:
            return None

    class _FakeDerived:
        def get_topic_observations(self, tid: str) -> list[tuple[str, Observation]]:
            return [(assigned_obs.segment_id, assigned_obs)] if tid == open_topic.tid else []

        def replace_topic_members(self, rows: Sequence[tuple[str, str, str, int]]) -> None:
            links.extend(rows)

    if use_batch_api:
        setattr(_FakeDerived, "list_topic_observations_only", lambda self, tids: {open_topic.tid: (assigned_obs,)})

    class _FakeDiscoverer:
        last_assignments: dict[str, str] = {}

        def discover(self, observations: Sequence[Observation], existing_topics: Sequence[Topic]) -> Sequence[Topic]:
            seen_by_llm.extend(o.obs_id for o in observations)
            return ()

    discover_topics(
        _FakeRadar(), _FakeDerived(), _FixedClock(), RuntimeConfig(env="shadow"),  # type: ignore[arg-type]
        observations=[assigned_obs, new_obs], discoverer=_FakeDiscoverer(),  # type: ignore[arg-type]
    )
    assert seen_by_llm == ["o-new"]
    by_obs = {obs_id: tid for tid, _, obs_id, _ in links}
    assert by_obs["o-assigned"] == "t-open-1"
    assert "o-new" in by_obs


def test_discover_caps_backlog_to_newest_400_unassigned() -> None:
    obs_list = [_obs(f"o-{i:04d}", f"议题{i}", "事件", created_ms=1_798_290_000_000 + i) for i in range(450)]
    seen_by_llm: list[str] = []
    links: list[tuple[str, str, str, int]] = []

    class _FakeRadar:
        def list_topics(self, limit: int = 5000) -> list[Topic]:
            return []

        def upsert_topics(self, topics: Sequence[Topic]) -> None:
            return None

    class _FakeDerived:
        def get_topic_observations(self, tid: str) -> list[tuple[str, Observation]]:
            return []

        def replace_topic_members(self, rows: Sequence[tuple[str, str, str, int]]) -> None:
            links.extend(rows)

    class _FakeDiscoverer:
        last_assignments: dict[str, str] = {}

        def discover(self, observations: Sequence[Observation], existing_topics: Sequence[Topic]) -> Sequence[Topic]:
            seen_by_llm.extend(o.obs_id for o in observations)
            return ()

    discover_topics(
        _FakeRadar(), _FakeDerived(), _FixedClock(), RuntimeConfig(env="shadow"),  # type: ignore[arg-type]
        observations=obs_list, discoverer=_FakeDiscoverer(),  # type: ignore[arg-type]
    )
    assert len(seen_by_llm) == 400
    assert seen_by_llm[0] == "o-0050"
    assert seen_by_llm[-1] == "o-0449"
    # All 450 observations remain linked (oldest handled deterministically)
    assert len(links) == 450


def test_llm_discover_default_batch_15_max_tokens_16384_and_effort_none() -> None:
    shard_calls: list[tuple[int, int, str]] = []
    cons_calls: list[str] = []
    lock = threading.Lock()

    class _MockMagpie(MagpieClient):
        def __init__(self) -> None:
            super().__init__(base_url="https://mock.local", api_key="k")

        def is_configured(self) -> bool:
            return True

        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            if "proposed_topics" in payload:
                with lock:
                    cons_calls.append(str(kwargs.get("reasoning_effort")))
                return {"merges": []}
            with lock:
                shard_calls.append((len(payload["observations"]), int(kwargs.get("max_tokens", 0)), str(kwargs.get("reasoning_effort"))))
            return {
                "assignments": [
                    {
                        "obs_id": o["obs_id"],
                        "create_new": True,
                        "identity": {"subject": o["facts"][0]["subject"], "event": o["facts"][0]["claim"], "version": "", "phase": "initial", "central_question": "q?"},
                    }
                    for o in payload["observations"]
                ]
            }

    obs_31 = [_obs(f"s-{i}", f"独立主题{i}", f"事件{i}") for i in range(31)]
    llm_discover_topics(_MockMagpie(), obs_31, [], 1_798_300_000_000)
    assert sorted(n for n, _, _ in shard_calls) == [1, 15, 15]
    assert all(tok == 16384 and eff == "none" for _, tok, eff in shard_calls)
    assert cons_calls and all(eff == "high" for eff in cons_calls)
