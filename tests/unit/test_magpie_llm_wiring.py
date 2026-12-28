"""Unit tests for Magpie real-LLM prompt wiring and bounded concurrent BlindRead."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from inforadar.adapters.magpie.client import MagpieClient
from inforadar.adapters.magpie.prompts import load_prompt
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter, _parse_cloud_observation
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.issue import CardTier
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.usecases.read import run_blind_read
from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteRadarStore, init_databases, open_sqlite


class _FakeClock:
    def now_ms(self) -> int:
        return 1_798_300_000_000


class _MockMagpieClient(MagpieClient):
    def __init__(self, responses: list[dict[str, Any]]) -> None:
        super().__init__(base_url="https://mock.local", api_key="k", model="mock-llm")
        self._responses = list(responses)
        self.calls: list[tuple[str, Mapping[str, Any]]] = []

    def is_configured(self) -> bool:
        return True

    def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
        self.calls.append((system_prompt, payload))
        return self._responses.pop(0) if self._responses else {}


def test_prompts_loaded_and_llm_discover_synthesize_compress() -> None:
    assert "blind_read_v1" in load_prompt("blind_read_v1")
    client = _MockMagpieClient([
        {
            "assignments": [
                {
                    "obs_id": "obs-1",
                    "tid": "",
                    "create_new": True,
                    "identity": {
                        "subject": "GPT-6.3 降智争议",
                        "event": "多群反映命中率下降",
                        "version": "6.3",
                        "phase": "initial",
                        "central_question": "6.3 是否存在分渠道降智？",
                    },
                    "central_question_delta": "新增微信群反馈",
                }
            ]
        },
        {
            "title": "GPT-6.3 降智争议",
            "summary": "多群反馈网页版与 Codex 存在差异，但尚待多源复测确认。" * 5,
            "tier": "integrated",
            "statements": [{"sid": "s-1", "text": "群友反馈命中率下降。"}],
            "community_perspectives": ["wechat_group", "qq_group"],
            "unknowns": ["样本量未披露"],
        },
        {"summary": "多群反馈网页版与 Codex 存在差异，尚待复测确认。"},
    ])
    adapter = MagpieReaderAdapter(client=client, clock=_FakeClock())
    assert "blind_read_v1" in adapter._blind_read_prompt

    obs = Observation(
        obs_id="obs-1",
        segment_id="seg-1",
        segment_digest="dig-1",
        cache_key="ck-1",
        reader_model="mock-llm",
        prompt_ver="blind_read_v1",
        glossary_ver="g1",
        facts=(
            Fact(
                claim="群友反映 GPT-6.3 今日降智",
                subject="GPT-6.3",
                provenance=Provenance.FIRSTHAND,
                speaker_role=SpeakerRole.GROUP_MEMBER,
                span="0:10",
                quote="群友反映",
            ),
        ),
        voices=(
            Voice(
                speaker_id="wechat_group:g1",
                speaker_role=SpeakerRole.GROUP_MEMBER,
                position="怀疑分渠道降智",
                rationale="网页与 Codex 表现不同",
                evidence_kind=EvidenceKind.ANECDOTE,
                provenance=Provenance.FIRSTHAND,
                span="0:10",
                quote="怀疑分渠道降智",
            ),
        ),
        created_ms=1_798_300_000_000,
    )
    topics = adapter.discover([obs], [])
    assert len(topics) == 1
    assert topics[0].subject == "GPT-6.3 降智争议"
    assert adapter.last_assignments == {"obs-1": topics[0].tid}

    cov = CoverageSnapshot(captured_ms=1_798_300_000_000, overall_status=CoverageStatus.COMPLETE, receipt_line="全源正常")
    card = adapter.synthesize(topics[0], [obs], [], [], cov, CardTier.INTEGRATED, 80)
    assert card.title == "GPT-6.3 降智争议"
    assert len(card.statements) == 1

    comp = adapter.compress(card, 40)
    assert len(comp.summary) < len(card.summary)
    assert "discover_topic_v1" in client.calls[0][0]
    assert "synthesize_card_v1" in client.calls[1][0]
    assert "compress_card_v1" in client.calls[2][0]


class _SlowParallelReader:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.active = 0
        self.max_active = 0

    def read(self, segments: Sequence[Any], glossary: Mapping[str, str]) -> Sequence[Observation]:
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            time.sleep(0.05)
            return tuple(
                Observation(
                    obs_id=f"obs-{s.segment_id}",
                    segment_id=s.segment_id,
                    segment_digest=s.digest,
                    cache_key=f"ck-{s.segment_id}",
                    reader_model="mock-par",
                    prompt_ver="v1",
                    glossary_ver="g1",
                    facts=(),
                    voices=(),
                    created_ms=1_798_300_000_000,
                )
                for s in segments
            )
        finally:
            with self._lock:
                self.active -= 1


def test_run_blind_read_parallel_bounded(tmp_path: Path) -> None:
    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite")
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    try:
        radar = SqliteRadarStore(r_conn)
        derived = SqliteDerivedStore(d_conn)
        envs = [
            ArtifactEnvelope(
                uid=f"uid-{i}",
                source="coolapk",
                channel="feed",
                native_id=f"n-{i}",
                rev=1,
                posted_ms=1_798_300_000_000 + i,
                received_ms=1_798_300_000_000 + i,
                known_ms=1_798_300_000_000 + i,
                scope=ArtifactScope.PUBLIC,
                storage=StorageTier.HOT,
                body=ArtifactBody(text=f"测试内容条目 {i}，用于验证有界并发读取。"),
            )
            for i in range(8)
        ]
        radar.ingest_batch_with_checkpoint(envs, "test", "c1", 1_798_300_000_000)
        reader = _SlowParallelReader()
        cfg = RuntimeConfig(env="shadow", batch_segments=2, cloud_gateway_concurrency=4)
        rep = run_blind_read(radar, derived, reader, _FakeClock(), cfg, limit=50)
        assert rep.observations_saved == 8
        assert reader.max_active >= 2
    finally:
        r_conn.close()
        d_conn.close()


def test_parse_cloud_observation_alias_fallbacks() -> None:
    from inforadar.contracts.artifact import Segment
    seg = Segment(
        segment_id="seg-alias-1", artifact_a=1, artifact_uid="u-1", source="wechat_group",
        channel="g1", scope=ArtifactScope.PRIVATE, posted_ms=1_798_300_000_000,
        text="群友反映 GPT-6.3 降智，实测 top_p 异常。", speaker_roles=("group_member",),
        span_start=0, span_end=20, digest="d-1",
    )
    obs = _parse_cloud_observation(
        seg,
        {
            "facts": [{"statement": "GPT-6.3 出现疑似降智", "entity": "GPT-6.3"}],
            "voices": [{"opinion": "怀疑分渠道降智", "evidence": "top_p 异常"}],
            "unknowns": [],
            "alert": {"triggered": False},
            "rumor": {"is_rumor": True, "reason": "单群实测待核实"},
        },
        model="group/deepseek-v41-flash", prompt_ver="blind_read_v1", g_ver="g1",
        cache_key="ck", now_ms=1_798_300_000_000,
    )
    assert len(obs.facts) == 1 and obs.facts[0].claim == "GPT-6.3 出现疑似降智"
    assert obs.facts[0].subject == "GPT-6.3"
    assert len(obs.voices) == 1 and obs.voices[0].position == "怀疑分渠道降智"
    assert obs.rumor is not None and obs.rumor.claim == "单群实测待核实"
