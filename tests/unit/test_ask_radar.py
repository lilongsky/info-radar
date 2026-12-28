"""Unit tests for Ask Radar real-LLM engine, dynamic effort, P0-01 privacy, vector indexer, recorder lock, and HTTP API."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import httpx
import pytest

from inforadar.adapters.magpie.client import LocalScopeCloudLeakError, MagpieClient
from inforadar.adapters.magpie.llm_ask import llm_answer_question
from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter
from inforadar.adapters.magpie.recorder import MagpieRecorder
from inforadar.adapters.search.ollama_embed import EmbedderUnavailableError
from inforadar.adapters.search.vector_indexer import ObservationVectorIndexer
from inforadar.adapters.search.vector_store import DailyVectorStore
from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, Segment, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import DisputeEntry, EvidenceCitation, Statement
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.observation import EvidenceKind, Fact, Observation, Provenance, SpeakerRole, Voice
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.http.server import create_http_server
from inforadar.entrypoints.jobs import AppRuntime
from inforadar.usecases.ask import ask_radar


class _FakeClock:
    def __init__(self, now: int = 1_798_300_000_000) -> None:
        self._now = now

    def now_ms(self) -> int:
        return self._now


class _FakeEmbedder:
    def __init__(self, *, available: bool = True, fail_embed: bool = False) -> None:
        self.available = available
        self.fail_embed = fail_embed
        self.calls: list[list[str]] = []

    def model_version(self) -> str:
        return "bge-m3-v1"

    def is_available(self) -> bool:
        return self.available

    def embed(self, texts: Sequence[str]) -> Sequence[tuple[float, ...]]:
        self.calls.append(list(texts))
        if self.fail_embed:
            raise EmbedderUnavailableError("ollama down")
        return tuple((1.0, float(len(t) % 7 + 1), 0.5) for t in texts)


def _make_obs(
    obs_id: str,
    seg_id: str,
    claim: str,
    *,
    subject: str = "CP33",
    model: str = "group/deepseek-v41-flash",
    unknowns: tuple[str, ...] = (),
    dispute: str = "",
    created_ms: int = 1_798_300_000_000,
) -> Observation:
    return Observation(
        obs_id=obs_id, segment_id=seg_id, segment_digest=f"d-{seg_id}", cache_key=f"ck-{obs_id}",
        reader_model=model, prompt_ver="blind_read_v1", glossary_ver="g1",
        facts=(Fact(claim=claim, subject=subject, provenance=Provenance.FIRSTHAND, speaker_role=SpeakerRole.AUTHOR, span="0:8", quote=claim[:8]),),
        voices=(Voice(speaker_id="s1", speaker_role=SpeakerRole.AUTHOR, position=claim[:20], rationale="实测记录", dispute=dispute, evidence_kind=EvidenceKind.MEASUREMENT, provenance=Provenance.FIRSTHAND, span="0:8", quote=claim[:8]),),
        unknowns=unknowns, created_ms=created_ms,
    )


def _make_card(card_id: str, title: str, summary: str, *, unknowns: tuple[str, ...] = (), has_dispute: bool = False) -> Card:
    disputes = (DisputeEntry(dispute="散热降频", majority_position="正常", majority_count=5, minority_position="降频", minority_count=2),) if has_dispute else ()
    return Card(
        card_id=card_id, tid=f"t-{card_id}", tier=CardTier.INTEGRATED, title=title, summary=summary,
        statements=(Statement(sid="s1", text=summary[:30], citations=(EvidenceCitation(sid="s1", tid=f"t-{card_id}", a=1, span="0:5", quote=summary[:5]),)),),
        disputes=disputes, unknowns=unknowns, char_count=len(summary),
    )


def _make_issue(issue_id: str, cards: tuple[Card, ...], *, slot: str = "2026-12-28-pm", at_ms: int = 1_798_300_000_000) -> Issue:
    return Issue(
        id=issue_id, slot=slot, kind=IssueKind.DIGEST, at_ms=at_ms, a_max=10, i_max=1,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A),
        coverage=CoverageSnapshot(captured_ms=at_ms, overall_status=CoverageStatus.COMPLETE, receipt_line="全源正常"),
        cards=cards, digest="ok",
    )


def _make_client_capturing(calls: list[dict[str, Any]], response_obj: dict[str, Any] | None = None, *, status: int = 200) -> MagpieClient:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        calls.append(body)
        if status != 200:
            return httpx.Response(status, json={"error": "boom"})
        obj = response_obj or {
            "answer": "根据 [a:1] 与 [issue:iss-1]，CP33 实测降价 200 元。",
            "unknowns": ["保修条款未写明"],
            "cited_refs": ["[a:1]", "[issue:iss-1]"],
        }
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(obj, ensure_ascii=False)}}]})

    return MagpieClient(
        base_url="https://magpie.example/v1", api_key="test-key", clock=_FakeClock(),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )


def _build_stores(tmp_path: Path):
    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite")
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    return r_conn, d_conn, o_conn, SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn), SqliteOpsStore(o_conn)


def test_llm_ask_privacy_refusal_and_formatting() -> None:
    calls: list[dict[str, Any]] = []
    client = _make_client_capturing(calls)

    # Hard P0-01 refusals
    local_obs = _make_obs("o-loc", "s-loc", "私密薪资", model="local-deterministic")
    blocked_obs = _make_obs("o-blk", "s-blk", "受限笔记", unknowns=("local_scope_cloud_blocked",))
    local_card = _make_card("card-local-1", "本地卡", "私密摘要")
    pub_obs = _make_obs("o-pub", "s-pub", "CP33 降价 200 元")
    assert llm_answer_question(client, "CP33", (), (local_obs,)) is None
    assert llm_answer_question(client, "CP33", (), (blocked_obs,)) is None
    assert llm_answer_question(client, "CP33", (local_card,), ()) is None
    assert llm_answer_question(client, "CP33", (), (pub_obs,), evidence_snippets=[{"scope": "local", "snippet": "secret"}]) is None
    assert calls == []

    # Real call formats unknowns and preserves refs
    ans = llm_answer_question(client, "CP33 价格", (), (pub_obs,), effort="high", evidence_snippets=[{"artifact_a": 1, "scope": "public", "source": "coolapk", "snippet": "CP33 降价 200"}])
    assert ans is not None and "[a:1]" in ans and "**未决与缺口**" in ans and "保修条款未写明" in ans
    assert calls[0]["reasoning_effort"] == "high"
    assert "ask_radar_v1" in calls[0]["messages"][0]["content"]

    # Recoverable HTTP error -> None
    err_client = _make_client_capturing([], status=500)
    assert llm_answer_question(err_client, "CP33", (), (pub_obs,)) is None

    # LocalScopeCloudLeakError must NOT be swallowed
    class _LeakClient(MagpieClient):
        def complete_json(self, system_prompt: str, payload: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
            raise LocalScopeCloudLeakError("leak")

    with pytest.raises(LocalScopeCloudLeakError):
        llm_answer_question(_LeakClient(base_url="https://x", api_key="k"), "CP33", (), (pub_obs,))


def test_ask_radar_dynamic_effort_and_mixed_scope_privacy(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, radar, derived, _ops = _build_stores(tmp_path)
    try:
        envs = [
            ArtifactEnvelope(uid="u-pub", source="coolapk", channel="feed", native_id="n1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="CP33 公开评测降价 200 元")),
            ArtifactEnvelope(uid="u-loc", source="wechat_dm", channel="dm1", native_id="n2", rev=1, posted_ms=1001, received_ms=1001, known_ms=1001, scope=ArtifactScope.LOCAL, storage=StorageTier.HOT, body=ArtifactBody(text="CP33 本地私密密码SECRET_TOKEN_XYZ")),
        ]
        saved = radar.ingest_batch_with_checkpoint(envs, "test", "c1", 1001)
        pub_a, loc_a = int(saved[0].a), int(saved[1].a)
        seg_pub = Segment(segment_id="seg-pub", artifact_a=pub_a, artifact_uid="u-pub", source="coolapk", channel="feed", scope=ArtifactScope.PUBLIC, posted_ms=1000, text="CP33 公开评测降价 200 元", speaker_roles=("author",), span_start=0, span_end=15, digest="dp")
        seg_loc = Segment(segment_id="seg-loc", artifact_a=loc_a, artifact_uid="u-loc", source="wechat_dm", channel="dm1", scope=ArtifactScope.LOCAL, posted_ms=1001, text="CP33 本地私密密码SECRET_TOKEN_XYZ", speaker_roles=("author",), span_start=0, span_end=24, digest="dl")
        derived.save_segments([seg_pub, seg_loc])
        derived.save_observations([
            _make_obs("o-pub", "seg-pub", "CP33 公开评测降价 200 元"),
            _make_obs("o-loc", "seg-loc", "CP33 本地私密密码SECRET_TOKEN_XYZ", model="local-deterministic"),
        ])

        calls: list[dict[str, Any]] = []
        client = _make_client_capturing(calls)
        adapter = MagpieReaderAdapter(client=client, clock=_FakeClock())

        # Mixed scope: auto + analytical keyword -> high, local secret NEVER enters cloud payload
        ans = ask_radar("CP33 对比分析", radar, derived, hybrid_search=None, synthesizer=adapter, limit=10, effort_mode="auto")
        assert ans.used_llm is True
        assert ans.effort_used == "high"
        assert ans.local_evidence_protected is True
        assert "本地私密已保护" in ans.answer
        assert "SECRET_TOKEN_XYZ" not in calls[0]["messages"][1]["content"]

        # Simple query + fast mode -> low
        ans_fast = ask_radar("CP33", radar, derived, hybrid_search=None, synthesizer=adapter, effort_mode="fast")
        assert ans_fast.effort_used == "low"

        # Explicit Magpie level passthrough -> max / medium / none
        ans_max = ask_radar("CP33", radar, derived, hybrid_search=None, synthesizer=adapter, effort_mode="max")
        assert ans_max.effort_used == "max"
        assert calls[-1]["reasoning_effort"] == "max"

        # Local-only query -> never calls cloud
        before = len(calls)
        ans_loc = ask_radar("SECRET_TOKEN_XYZ", radar, derived, hybrid_search=None, synthesizer=adapter, effort_mode="auto")
        assert len(calls) == before
        assert ans_loc.used_llm is False
        assert ans_loc.local_evidence_protected is True
        assert "本地私密已保护" in ans_loc.answer
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_reader_adapter_blind_read_dynamic_effort() -> None:
    calls: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        calls.append(body)
        segs = json.loads(body["messages"][1]["content"])["segments"]
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps({"observations": [{"segment_id": s["segment_id"], "facts": [{"claim": "ok"}]} for s in segs]})}}]})

    client = MagpieClient(base_url="https://magpie.example/v1", api_key="k", clock=_FakeClock(), client=httpx.Client(transport=httpx.MockTransport(handler)))
    adapter = MagpieReaderAdapter(client=client, clock=_FakeClock())

    short_seg = Segment(segment_id="s-short", artifact_a=1, artifact_uid="u1", source="x", channel="c", scope=ArtifactScope.PUBLIC, posted_ms=1, text="短消息", speaker_roles=("author",), span_start=0, span_end=3, digest="d1")
    multi_seg = Segment(segment_id="s-multi", artifact_a=2, artifact_uid="u2", source="x", channel="c", scope=ArtifactScope.PUBLIC, posted_ms=1, text="讨论消息" * 650, speaker_roles=("author", "hot_comment"), span_start=0, span_end=2600, digest="d2")
    adapter.read([short_seg], {})
    adapter.read([multi_seg], {})
    assert calls[0]["reasoning_effort"] == "none"
    assert calls[1]["reasoning_effort"] == "low"


def test_vector_indexer_dedup_compact_and_ollama_down(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, radar, derived, _ops = _build_stores(tmp_path)
    try:
        saved = radar.ingest_batch_with_checkpoint(
            [ArtifactEnvelope(uid="uv1", source="coolapk", channel="c1", native_id="nv1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="向量测试条目"))],
            "t", "c1", 1000,
        )
        art_a = int(saved[0].a)
        seg = Segment(segment_id="sv1", artifact_a=art_a, artifact_uid="uv1", source="coolapk", channel="c1", scope=ArtifactScope.PUBLIC, posted_ms=1000, text="向量测试条目", speaker_roles=("author",), span_start=0, span_end=6, digest="dv1")
        derived.save_segments([seg])
        obs = _make_obs("ov1", "sv1", "向量测试条目")
        derived.save_observations([obs])

        vstore = DailyVectorStore(tmp_path / "vectors", "bge-m3-v1")
        down = _FakeEmbedder(available=False)
        assert ObservationVectorIndexer(radar, derived, vstore, down).backfill_missing() == 0

        fail = _FakeEmbedder(available=True, fail_embed=True)
        assert ObservationVectorIndexer(radar, derived, vstore, fail).backfill_missing() == 0

        ok = _FakeEmbedder(available=True)
        indexer = ObservationVectorIndexer(radar, derived, vstore, ok)
        assert indexer.backfill_missing(limit=100, compact=True) == 1
        assert list(vstore.base_dir.glob("*.delta-*.npy")) == []
        assert len(list(vstore.base_dir.glob("*.npy"))) == 1

        # Fresh instance skips already-indexed obs_id from .meta.json (idempotent)
        ok2 = _FakeEmbedder(available=True)
        assert ObservationVectorIndexer(radar, derived, vstore, ok2).backfill_missing(limit=100) == 0
        assert ok2.calls == []
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_vector_store_streaming_readinto_compaction_and_batch_size_16(tmp_path: Path) -> None:
    import numpy as np

    from inforadar.adapters.search.vector_store import VectorMeta

    # 1. Streaming readinto() sees external compaction immediately (zero stale _hot_cache) & top-K heap works.
    writer = DailyVectorStore(tmp_path / "vstream", "bge-m3-v1", hot_window_days=30, precision="float16", chunk_rows=64)
    reader = DailyVectorStore(tmp_path / "vstream", "bge-m3-v1", hot_window_days=30, precision="float16", chunk_rows=64)
    day = "2026-12-28"
    rng = np.random.default_rng(42)
    base_vecs = rng.standard_normal((150, 32)).astype(np.float32)
    base_vecs[12] = np.array([10.0, 5.0] + [0.0] * 30, dtype=np.float32)
    base_metas = [VectorMeta(artifact_a=i + 1, obs_id=f"ob-{i}", created_ms=1_798_300_000_000) for i in range(150)]
    writer.append_delta(day, base_vecs, base_metas)
    writer.compact_day(day)
    hits1 = reader.search([1.0] + [0.0] * 31, limit=3, now_ms=1_798_300_000_000)
    assert hits1[0][0] == 13 and len(hits1) == 3

    # External writer appends & compacts a new top hit -> reader sees it immediately with zero invalidation!
    new_vecs = np.zeros((20, 32), dtype=np.float32)
    new_vecs[5] = np.array([100.0] + [0.0] * 31, dtype=np.float32)
    new_metas = [VectorMeta(artifact_a=500 + i, obs_id=f"on-{i}", created_ms=1_798_300_000_000) for i in range(20)]
    writer.append_delta(day, new_vecs, new_metas)
    assert writer.compact_day(day) is True
    hits2 = reader.search([1.0] + [0.0] * 31, limit=2, now_ms=1_798_300_000_000)
    assert hits2[0][0] == 505 and len(hits2) == 2

    # 2. ObservationVectorIndexer default batch_size == 16, day-scoped dedup, bulk segment map, unload_after.
    r_conn, d_conn, o_conn, radar, derived, _ops = _build_stores(tmp_path)
    try:
        envs = [
            ArtifactEnvelope(uid=f"ub-{i}", source="coolapk", channel="c1", native_id=f"nb-{i}", rev=1, posted_ms=1000 + i, received_ms=1000 + i, known_ms=1000 + i, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text=f"批量嵌入条目 {i}"))
            for i in range(35)
        ]
        saved = radar.ingest_batch_with_checkpoint(envs, "t", "c1", 2000)
        segs = [
            Segment(segment_id=f"sb-{i}", artifact_a=int(s.a), artifact_uid=f"ub-{i}", source="coolapk", channel="c1", scope=ArtifactScope.PUBLIC, posted_ms=1000 + i, text=f"批量嵌入条目 {i}", speaker_roles=("author",), span_start=0, span_end=8, digest=f"db-{i}")
            for i, s in enumerate(saved)
        ]
        derived.save_segments(segs)
        obs_list = [_make_obs(f"ob-{i}", f"sb-{i}", f"批量嵌入条目 {i}") for i in range(35)]
        derived.save_observations(obs_list)

        class _TrackingEmbedder(_FakeEmbedder):
            def __init__(self) -> None:
                super().__init__(available=True)
                self.unload_calls = 0
                self.avail_calls = 0

            def is_available(self) -> bool:
                self.avail_calls += 1
                return True

            def unload(self) -> bool:
                self.unload_calls += 1
                return True

        emb = _TrackingEmbedder()
        idx = ObservationVectorIndexer(radar, derived, DailyVectorStore(tmp_path / "vidx", "bge-m3-v1"), emb)
        added = idx.backfill_missing(limit=100, compact=True, unload_after=True)
        assert added == 35
        assert [len(c) for c in emb.calls] == [16, 16, 3]
        assert emb.unload_calls == 1

        # Calling index_observations with already-indexed obs skips is_available() & unload() completely!
        emb2 = _TrackingEmbedder()
        assert ObservationVectorIndexer(radar, derived, DailyVectorStore(tmp_path / "vidx", "bge-m3-v1"), emb2).index_observations(obs_list, unload_after=True) == 0
        assert emb2.avail_calls == 0 and emb2.unload_calls == 0

        # Direct bulk segment-map hook avoids scanning radar.list_artifacts().
        class _BulkDerived:
            def __init__(self) -> None:
                self.bulk_called = False

            def get_segment_artifact_map(self, sids: Sequence[str]) -> dict[str, int]:
                self.bulk_called = True
                return {s: 99 for s in sids}

        class _NoScanRadar:
            def list_artifacts(self, **_kw):
                raise AssertionError("must not fall back to full artifact scan")

        bulk_d = _BulkDerived()
        emb3 = _TrackingEmbedder()
        added3 = ObservationVectorIndexer(_NoScanRadar(), bulk_d, DailyVectorStore(tmp_path / "vbulk", "bge-m3-v1"), emb3).index_observations([_make_obs("ob-bulk-1", "s-bulk-1", "批量直查")], unload_after=True)
        assert added3 == 1 and bulk_d.bulk_called and emb3.unload_calls == 1
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_ollama_embedder_gpu_lock_and_413_split(tmp_path: Path) -> None:
    import fcntl
    import os

    from inforadar.adapters.search.ollama_embed import OllamaEmbedder

    lock_path = tmp_path / "heavy_gpu.lock"
    calls: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/api/tags"):
            return httpx.Response(200, json={"models": []})
        body = json.loads(request.content)
        calls.append(body)
        items = body["input"]
        if len(items) > 2:
            return httpx.Response(413, json={"error": "payload too large"})
        return httpx.Response(200, json={"embeddings": [[1.0, float(i)] for i in range(len(items))]})

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    embedder = OllamaEmbedder(
        "http://127.0.0.1:11434",
        client=http_client,
        lock_file=lock_path,
        gpu_wait_seconds=0.15,
    )

    # (a) External LOCK_EX holder -> EmbedderUnavailableError("GPU lock busy") & indexer returns 0.
    fd = os.open(str(lock_path), os.O_CREAT | os.O_WRONLY, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(EmbedderUnavailableError, match="GPU lock busy"):
            embedder.embed(["hello"])

        r_conn, d_conn, o_conn, radar, derived, _ops = _build_stores(tmp_path)
        try:
            saved = radar.ingest_batch_with_checkpoint(
                [ArtifactEnvelope(uid="ul1", source="coolapk", channel="c1", native_id="nl1", rev=1, posted_ms=1000, received_ms=1000, known_ms=1000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="GPU锁测试"))],
                "t", "c1", 1000,
            )
            derived.save_segments([Segment(segment_id="sl1", artifact_a=int(saved[0].a), artifact_uid="ul1", source="coolapk", channel="c1", scope=ArtifactScope.PUBLIC, posted_ms=1000, text="GPU锁测试", speaker_roles=("author",), span_start=0, span_end=5, digest="dl1")])
            derived.save_observations([_make_obs("ol1", "sl1", "GPU锁测试")])
            vstore = DailyVectorStore(tmp_path / "vlock", "bge-m3-v1")
            assert ObservationVectorIndexer(radar, derived, vstore, embedder).backfill_missing(limit=10) == 0
        finally:
            r_conn.close()
            d_conn.close()
            o_conn.close()
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)

    # (b) After lock released, HTTP 413 splits batch recursively and succeeds with truncate=True.
    vecs = embedder.embed(["a", "b", "c", "d"])
    assert len(vecs) == 4
    assert all(c.get("truncate") is True and c.get("keep_alive") == "60s" for c in calls)
    assert [len(c["input"]) for c in calls] == [4, 2, 2]


def test_ollama_embedder_unload_fallback_and_ps_poll() -> None:
    from inforadar.adapters.search.ollama_embed import OllamaEmbedder

    state = {"ps_polls": 0, "paths": []}

    def handler(request: httpx.Request) -> httpx.Response:
        state["paths"].append(request.url.path)
        if request.url.path.endswith("/api/embed"):
            body = json.loads(request.content)
            if body.get("keep_alive") == 0:
                return httpx.Response(400, json={"error": "empty input"})
            return httpx.Response(200, json={"embeddings": [[1.0, 0.0]]})
        if request.url.path.endswith("/api/generate"):
            assert json.loads(request.content)["keep_alive"] == 0
            return httpx.Response(200, json={"done": True})
        if request.url.path.endswith("/api/ps"):
            state["ps_polls"] += 1
            models = [{"name": "bge-m3:latest"}] if state["ps_polls"] < 2 else []
            return httpx.Response(200, json={"models": models})
        return httpx.Response(404)

    emb = OllamaEmbedder("http://127.0.0.1:11434", client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert emb.unload(poll_seconds=1.0) is True
    assert "/api/generate" in state["paths"] and state["ps_polls"] >= 2


def test_routes_light_summaries_and_ask_prefilter(tmp_path: Path) -> None:
    from inforadar.contracts.issue import IssueSummary

    card = _make_card("c-pf", "PreFilter Card", "row prefilter summary")
    obs = _make_obs("o-pf", "s-pf", "fresh row observation", subject="PreFilter")

    class _LightRadar:
        def max_watermarks(self):
            return (10, 2)

        def count_issues(self) -> int:
            return 7

        def list_issue_summaries(self, limit: int = 100, mode: str | None = None):
            s = IssueSummary(id="iss-sum", slot="2026-12-28-pm", kind=IssueKind.DIGEST, mode=CadenceMode.MODE_A, at_ms=100, card_count=3, digest="ok")
            return [s] if not mode or mode == "mode_a" else []

        def list_issues(self, **_kw):
            raise AssertionError("summary routes must not call full list_issues")

        def iter_matching_issue_cards(self, q_lower: str, tokens: Sequence[str], issue_limit: int = 40):
            return iter([("iss-sum", "2026-12-28-pm", card)])

        def load_active_intents(self, _owner: str, _now_ms: int):
            return ()

    class _LightDerived:
        def search_fts(self, _q: str, limit: int = 50):
            return ()

        def iter_matching_recent_observations(self, q_lower: str, tokens: Sequence[str], limit: int = 1500):
            return iter([obs])

        def list_recent_observations(self, **_kw):
            raise AssertionError("ask must use iter_matching_recent_observations when available")

    rt = AppRuntime(
        env="shadow", data_root=tmp_path, web_root=tmp_path, config=RuntimeConfig(env="shadow"),
        radar_store=_LightRadar(), derived_store=_LightDerived(), ops_store=None, object_store=None,
        clock=_FakeClock(), reader=None, synthesizer=None, delivery=None, hybrid_search=None, budget=None,
        init_fn=lambda: {}, bridge_v1_fn=lambda *a: {}, rebuild_derived_fn=lambda: 0,
        restore_drill_fn=lambda *a: {}, erase_fn=lambda *a: {}, hindsight_fn=lambda *a: {},
    )
    assert handle_api_request("GET", "/api/health", "", b"", rt)[1]["counts"]["issues"] == 7
    assert handle_api_request("GET", "/api/status", "", b"", rt)[1]["latest_issue"]["id"] == "iss-sum"
    assert handle_api_request("GET", "/api/issues", "mode=mode_a", b"", rt)[1]["issues"][0]["card_count"] == 3
    assert handle_api_request("GET", "/api/issues", "mode=mode_b", b"", rt)[1]["issues"] == []

    ans = ask_radar("PreFilter", rt.radar_store, rt.derived_store, limit=10)
    assert any(h.card_id == "c-pf" for h in ans.hits) and any(h.ref_id == "obs:o-pf" for h in ans.hits)

    srv = create_http_server(rt, host="127.0.0.1", port=0)
    try:
        assert srv.daemon_threads is True and srv.RequestHandlerClass.timeout == 15.0
    finally:
        srv.server_close()


def test_dual_audit_fixes_citations_scope_gpu_unload_compact_413_and_cold(tmp_path: Path) -> None:
    import fcntl
    import gzip
    import os
    import socket

    from inforadar.adapters.search.ollama_embed import OllamaEmbedder
    from inforadar.adapters.search.vector_store import VectorMeta

    # 1. llm_ask strips fabricated [a:999] / [issue:fake] refs absent from retrieved evidence.
    calls: list[dict[str, Any]] = []
    client = _make_client_capturing(calls, response_obj={
        "answer": "依据 [a:1] 与伪造 [a:999] 以及 [issue:fake-1] 得出结论。",
        "unknowns": [],
        "cited_refs": ["[a:1]", "[a:999]", "[issue:iss-1]", "[issue:fake-1]"],
    })
    pub_obs = _make_obs("o-p1", "s-p1", "公开内容")
    out = llm_answer_question(client, "问题", (), (pub_obs,), evidence_snippets=[{"artifact_a": 1, "issue_id": "iss-1", "scope": "public", "snippet": "公开内容"}])
    assert out is not None and "[a:1]" in out and "[issue:iss-1]" in out
    assert "[a:999]" not in out and "fake-1" not in out

    # 2. OllamaEmbedder.unload() returns False immediately when another holder owns GPU flock.
    lock_path = tmp_path / "gpu_busy.lock"
    emb = OllamaEmbedder("http://127.0.0.1:11434", client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"models": []}))), lock_file=lock_path)
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o666)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert emb.unload(poll_seconds=0.2) is False
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)

    # 3. compact_day rejects metadata/row count mismatch.
    vs = DailyVectorStore(tmp_path / "vmismatch", "bge-m3-v1", precision="float16")
    delta_path = vs.append_delta("2026-12-28", [[1.0, 0.0], [0.0, 1.0]], [VectorMeta(1, "o1", 100), VectorMeta(2, "o2", 101)])
    assert delta_path is not None
    delta_meta = delta_path.with_name(delta_path.name.replace(".npy", ".meta.json"))
    delta_meta.write_text('[{"a":1,"obs_id":"o1","created_ms":100}]', encoding="utf-8")
    with pytest.raises(ValueError, match="mismatch"):
        vs.compact_day("2026-12-28")

    # 4. Routes load COLD .json.gz archive + unquote() path + contiguous segment join + ask checks artifact.scope.
    arch = tmp_path / "archive" / "cold_1.json.gz"
    arch.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(arch, "wt", encoding="utf-8") as fh:
        json.dump({"title": "冷归档标题", "text": "冷归档正文"}, fh, ensure_ascii=False)

    r_conn, d_conn, o_conn, radar, derived, ops = _build_stores(tmp_path)
    try:
        saved = radar.ingest_batch_with_checkpoint([
            ArtifactEnvelope(uid="uc1", source="coolapk", channel="c1", native_id="nc1", rev=1, posted_ms=1, received_ms=1, known_ms=1, scope=ArtifactScope.PUBLIC, storage=StorageTier.COLD, archive_ref="archive/cold_1.json.gz"),
            ArtifactEnvelope(uid="ul-scope", source="dm", channel="d1", native_id="nl1", rev=1, posted_ms=2, received_ms=2, known_ms=2, scope=ArtifactScope.LOCAL, storage=StorageTier.HOT, body=ArtifactBody(text="LOCAL_REAL_SECRET")),
        ], "t", "c1", 2)
        cold_a, loc_a = int(saved[0].a), int(saved[1].a)
        derived.save_segments([Segment(segment_id="sl-scope", artifact_a=loc_a, artifact_uid="ul-scope", source="dm", channel="d1", scope=ArtifactScope.LOCAL, posted_ms=2, text="LOCAL_REAL_SECRET", speaker_roles=("author",), span_start=0, span_end=17, digest="dl-s")])
        # Misleading obs with cloud reader_model pointing to a REAL local artifact -> ask.py MUST protect it!
        derived.save_observations([_make_obs("ol-scope", "sl-scope", "LOCAL_REAL_SECRET", model="group/cloud-model")])

        rt = AppRuntime(
            env="shadow", data_root=tmp_path, web_root=tmp_path, config=RuntimeConfig(env="shadow"),
            radar_store=radar, derived_store=derived, ops_store=ops, object_store=None,
            clock=_FakeClock(), reader=None, synthesizer=None, delivery=None, hybrid_search=None, budget=None,
            init_fn=lambda: {}, bridge_v1_fn=lambda *a: {}, rebuild_derived_fn=lambda: 0,
            restore_drill_fn=lambda *a: {}, erase_fn=lambda *a: {}, hindsight_fn=lambda *a: {},
        )
        st, cold_data = handle_api_request("GET", f"/api/artifacts/{cold_a}", "", b"", rt)
        assert st == 200 and "冷归档正文" in cold_data["text"]

        ask_calls: list[dict[str, Any]] = []
        ask_adapter = MagpieReaderAdapter(client=_make_client_capturing(ask_calls), clock=_FakeClock())
        ans = ask_radar("LOCAL_REAL_SECRET", radar, derived, synthesizer=ask_adapter, limit=5)
        assert ans.local_evidence_protected is True and ans.used_llm is False and ask_calls == []

        # 5. server.py rejects Content-Length > 1 MiB with HTTP 413.
        srv = create_http_server(rt, host="127.0.0.1", port=0)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
                sock.sendall(b"POST /api/ask HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2000000\r\n\r\n")
                resp_bytes = sock.recv(4096)
            assert b"413" in resp_bytes.splitlines()[0]
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2.0)
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_magpie_recorder_concurrent_lock(tmp_path: Path) -> None:
    rec = MagpieRecorder(tmp_path / "rec.json", mode="record")
    barrier = threading.Barrier(4)
    errors: list[Exception] = []

    def worker(idx: int) -> None:
        try:
            def live() -> dict[str, Any]:
                # Proves live_fn() executes OUTSIDE recorder lock (barrier would deadlock otherwise).
                barrier.wait(timeout=3.0)
                return {"idx": idx}

            res = rec.get_or_record(stage="s", model="m", payload={"i": idx}, live_fn=live)
            assert res == {"idx": idx}
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    reloaded = MagpieRecorder(tmp_path / "rec.json", mode="replay")
    for i in range(4):
        assert reloaded.get_or_record(stage="s", model="m", payload={"i": i}) == {"idx": i}


def test_http_routes_ask_options_artifact_status_and_500_guard(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, radar, derived, ops = _build_stores(tmp_path)
    try:
        saved = radar.ingest_batch_with_checkpoint(
            [ArtifactEnvelope(uid="ua1", source="bilibili", channel="ch1", native_id="na1", rev=1, posted_ms=2000, received_ms=2000, known_ms=2000, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="GPT 降智实测报告"))],
            "t", "c1", 2000,
        )
        art_a = int(saved[0].a)
        seg = Segment(segment_id="sa1", artifact_a=art_a, artifact_uid="ua1", source="bilibili", channel="ch1", scope=ArtifactScope.PUBLIC, posted_ms=2000, text="GPT 降智实测报告", speaker_roles=("author",), span_start=0, span_end=9, digest="da1")
        derived.save_segments([seg])
        derived.save_observations([_make_obs("oa1", "sa1", "GPT 降智实测报告", subject="GPT")])
        radar.publish_issue_bundle((), _make_issue("iss-1", (_make_card("c1", "GPT 降智争议", "多群反馈差异", has_dispute=True),)), (), ("local_web",))
        radar.append_intent(IntentRecord(owner="user", target="w1", kind=IntentKind.WATCH, at_ms=1000, expires_ms=9_999_999_999_999, value=json.dumps({"query": "GPT"})))
        ops.hold_spend("sp-1", "2026-12-28", "shadow", "m", 1234, 1000)

        vstore = DailyVectorStore(tmp_path / "vectors", "bge-m3-v1")
        vstore.append_delta("2026-12-28", [[1.0, 0.0]], [])  # empty metas no-op
        rt = AppRuntime(
            env="shadow", data_root=tmp_path, web_root=tmp_path, config=RuntimeConfig(env="shadow", daily_budget_usd_micro=500_000),
            radar_store=radar, derived_store=derived, ops_store=ops, object_store=None, clock=_FakeClock(1_798_300_000_000),
            reader=None, synthesizer=None, delivery=None, hybrid_search=None, budget=None,
            init_fn=lambda: {}, bridge_v1_fn=lambda *a: {}, rebuild_derived_fn=lambda: 0,
            restore_drill_fn=lambda *a: {}, erase_fn=lambda *a: {}, hindsight_fn=lambda *a: {},
        )
        rt.ask_options_fn = lambda: {"model": "group/test", "display_name": "Test Flash", "reasoning_levels": ["none", "low", "medium", "high", "max"], "source": "magpie"}

        st, opts = handle_api_request("GET", "/api/ask/options", "", b"", rt)
        assert st == 200 and opts["reasoning_levels"] == ["none", "low", "medium", "high", "max"]

        st, status_data = handle_api_request("GET", "/api/status", "", b"", rt)
        assert st == 200 and status_data["counts"]["active_watches"] == 1 and status_data["counts"]["issues"] == 1
        assert status_data["latest_issue"]["id"] == "iss-1"
        assert status_data["daily_budget_usd_micro"] == 500_000

        st, art_data = handle_api_request("GET", f"/api/artifacts/{art_a}", "", b"", rt)
        assert st == 200 and art_data["a"] == art_a and len(art_data["segments"]) == 1 and len(art_data["observations"]) == 1
        assert handle_api_request("GET", "/api/artifacts/abc", "", b"", rt)[0] == 400
        assert handle_api_request("GET", "/api/artifacts/0", "", b"", rt)[0] == 400
        assert handle_api_request("GET", "/api/artifacts/99999", "", b"", rt)[0] == 404

        st, ask_data = handle_api_request("POST", "/api/ask", "", json.dumps({"query": "GPT", "limit": 6, "reasoning_effort": "medium", "effort_mode": "fast"}).encode(), rt)
        assert st == 200 and ask_data["effort_used"] == "medium" and ask_data["suggested_watch_query"] == "GPT"
        assert ask_data["hits"] and ask_data["hits"][0]["issue_id"] == "iss-1"

        # server.py 500 JSON guard
        def _boom(*_a, **_kw):
            raise RuntimeError("kaboom")

        rt.radar_store = type("_BadStore", (), {"max_watermarks": _boom})()
        server = create_http_server(rt, host="127.0.0.1", port=0)
        port = server.server_address[1]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with pytest.raises(HTTPError) as exc_info:
                urlopen(Request(f"http://127.0.0.1:{port}/api/health"), timeout=3.0)
            assert exc_info.value.code == 500
            err_body = json.loads(exc_info.value.read().decode("utf-8"))
            assert "kaboom" in err_body["error"]
        finally:
            server.shutdown()
            server.server_close()
            t.join(timeout=2.0)
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()
