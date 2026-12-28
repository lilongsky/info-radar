"""Unit tests for search (FTS5, vector shards, Ollama, hybrid) and vision adapters."""

from __future__ import annotations

import json
import struct
import zlib
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

import httpx
import numpy as np
import pytest

from inforadar.adapters.search import (
    DailyVectorStore,
    EmbedderUnavailableError,
    FtsIndexAdapter,
    HybridSearchAdapter,
    OllamaEmbedder,
    VectorMeta,
)
from inforadar.adapters.vision import (
    AppleVisionOCR,
    ContentAddressedObjectStore,
    compute_dhash,
    compute_phash,
    hamming_distance,
)
from inforadar.contracts.artifact import (
    ArtifactBody,
    ArtifactEnvelope,
    ArtifactScope,
    MediaAttachment,
    StorageTier,
)


class _MemDerived:
    def __init__(self) -> None:
        self.fts_docs: dict[str, tuple[int, str]] = {}
        self.edges: dict[str, list[str]] = {}
        self.media: dict[str, list[int]] = {}

    def index_fts(self, doc_id: str, artifact_a: int, tokenized_text: str, created_ms: int) -> None:
        self.fts_docs[doc_id] = (artifact_a, tokenized_text)

    def search_fts(self, tokenized_query: str, limit: int = 50) -> Sequence[tuple[str, int, float]]:
        q_tokens = set(tokenized_query.split())
        hits = []
        for doc_id, (a, txt) in self.fts_docs.items():
            overlap = len(q_tokens & set(txt.split()))
            if overlap:
                hits.append((doc_id, a, float(overlap)))
        return sorted(hits, key=lambda x: x[2], reverse=True)[:limit]

    def get_reply_neighbors(self, native_id: str, depth: int = 2) -> Sequence[str]:
        return tuple(self.edges.get(native_id, ()))

    def find_artifacts_by_media(self, sha256: str | None = None, phash: str | None = None) -> Sequence[int]:
        return tuple(self.media.get(sha256 or "", ()))


class _MemRadar:
    def __init__(self, artifacts: Sequence[ArtifactEnvelope]) -> None:
        self.by_a = {a.a: a for a in artifacts if a.a is not None}

    def get_artifact(self, a: int) -> ArtifactEnvelope | None:
        return self.by_a.get(a)

    def get_latest_artifact(self, source: str, channel: str, native_id: str) -> ArtifactEnvelope | None:
        matches = [r for r in self.by_a.values() if r.source == source and r.channel == channel and r.native_id == native_id]
        return max(matches, key=lambda r: r.rev) if matches else None


def _make_art(
    a: int,
    native_id: str,
    *,
    rev: int = 1,
    scope: ArtifactScope = ArtifactScope.PUBLIC,
    storage: StorageTier = StorageTier.HOT,
    posted_ms: int = 1_765_800_000_000,
    media_sha: str | None = None,
) -> ArtifactEnvelope:
    media = (MediaAttachment(sha256=media_sha),) if media_sha else ()
    body = ArtifactBody(text=f"body-{native_id}", media=media) if storage == StorageTier.HOT else None
    return ArtifactEnvelope(
        a=a, uid=f"u-{a}", source="coolapk", channel="c1", native_id=native_id,
        rev=rev, posted_ms=posted_ms, received_ms=posted_ms, known_ms=posted_ms,
        scope=scope, storage=storage, body=body,
        archive_ref="arch/1" if storage == StorageTier.COLD else None,
    )


def test_fts_and_vector_shards_compaction_and_mmap(tmp_path: Path) -> None:
    derived = _MemDerived()
    fts = FtsIndexAdapter(derived, lambda s: " ".join(s.lower().split()))
    fts.index_document("d1", 1, "M4Pro 内存 降价", 1000)
    hits = fts.search("M4Pro 降价", limit=5)
    assert hits and hits[0][1] == 1

    now_ms = int(datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
    old_ms = int(datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
    vstore = DailyVectorStore(tmp_path / "vectors", "bge-m3-v1", hot_window_days=30, precision="float16")
    today = vstore.day_for_ms(now_ms)
    old_day = vstore.day_for_ms(old_ms)

    vstore.append_delta(today, [[1.0, 0.0, 0.0]], [VectorMeta(1, "obs1", now_ms)])
    vstore.append_delta(today, [[0.0, 1.0, 0.0]], [VectorMeta(2, "obs2", now_ms)])
    vstore.append_delta(old_day, [[0.95, 0.05, 0.0]], [VectorMeta(3, "obs3", old_ms)])

    assert vstore.compact_all_deltas() == 2
    assert not list((tmp_path / "vectors" / "bge-m3-v1").glob("*.delta-*.npy"))

    hot_res = vstore.search([1.0, 0.0, 0.0], limit=5, now_ms=now_ms, include_historical=False)
    assert [r[0] for r in hot_res] == [1, 2]
    all_res = vstore.search([1.0, 0.0, 0.0], limit=5, now_ms=now_ms, include_historical=True)
    assert {r[0] for r in all_res} == {1, 2, 3}


def test_ollama_embedder_and_hybrid_reverification(tmp_path: Path) -> None:
    def ok_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/api/tags"):
            return httpx.Response(200, json={"models": [{"name": "bge-m3"}]})
        body = json.loads(request.content)
        vecs = [[1.0, 0.0] for _ in body["input"]]
        return httpx.Response(200, json={"embeddings": vecs})

    ok_client = httpx.Client(transport=httpx.MockTransport(ok_handler))
    emb_ok = OllamaEmbedder("http://127.0.0.1:11434/api/embed", client=ok_client)
    assert emb_ok.is_available() is True
    assert emb_ok.embed(["hello"]) == ((1.0, 0.0),)

    def down_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    down_client = httpx.Client(transport=httpx.MockTransport(down_handler))
    emb_down = OllamaEmbedder("http://127.0.0.1:11434/api/embed", client=down_client)
    assert emb_down.is_available() is False
    with pytest.raises(EmbedderUnavailableError):
        emb_down.embed(["hello"])

    # Hybrid re-verification: rev=1 superseded by rev=2, stub filtered, local filtered, reply graph included
    now_ms = 2_000_000_000_000
    a1_old = _make_art(1, "n1", rev=1, posted_ms=now_ms - 1000)
    a1_new = _make_art(2, "n1", rev=2, posted_ms=now_ms - 500)
    a_reply = _make_art(3, "n2", rev=1, posted_ms=now_ms - 500)
    a_stub = _make_art(4, "n3", rev=1, storage=StorageTier.STUB, posted_ms=now_ms - 500)
    a_local = _make_art(5, "n4", rev=1, scope=ArtifactScope.LOCAL, posted_ms=now_ms - 500)
    a_expired = _make_art(6, "n5", rev=1, posted_ms=now_ms - 10_000_000)

    radar = _MemRadar([a1_old, a1_new, a_reply, a_stub, a_local, a_expired])
    derived = _MemDerived()
    derived.edges["n1"] = ["n2"]
    fts = FtsIndexAdapter(derived, lambda s: " ".join(s.lower().split()))
    fts.index_document("d-old", 1, "m4pro", now_ms)
    fts.index_document("d-stub", 4, "m4pro", now_ms)
    fts.index_document("d-local", 5, "m4pro", now_ms)
    fts.index_document("d-exp", 6, "m4pro", now_ms)

    # Degrades cleanly when Ollama is down
    hybrid = HybridSearchAdapter(
        radar, derived, fts, embedder=emb_down,
        allowed_scopes=frozenset({ArtifactScope.PUBLIC}), max_age_ms=100_000,
    )
    results = hybrid.search("m4pro", limit=10, now_ms=now_ms)
    result_ids = [a for a, _score in results]
    assert 2 in result_ids  # rev=1 re-verified to latest rev=2
    assert 1 not in result_ids
    assert 3 in result_ids  # reply neighbor
    assert 4 not in result_ids  # stub blocked
    assert 5 not in result_ids  # local scope blocked
    assert 6 not in result_ids  # expired blocked


def _make_tiny_png(gray_val: int) -> bytes:
    w, h = 16, 16
    raw = b"".join(b"\x00" + bytes([gray_val] * w) for _ in range(h))
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 0, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b"")


def test_vision_object_store_phash_and_ocr_fallback(tmp_path: Path) -> None:
    store = ContentAddressedObjectStore(tmp_path / "objects")
    digest = store.put_bytes(b"sample-image-bytes")
    assert store.path_for(digest) == tmp_path / "objects" / "sha256" / digest[:2] / digest[2:4] / digest
    assert store.exists(digest)
    assert store.get_bytes(digest) == b"sample-image-bytes"

    # Referenced object MUST NOT be deleted by GC
    assert store.delete_unreferenced(digest, lambda s: s == digest) is False
    assert store.exists(digest)
    assert store.delete_unreferenced(digest, lambda _s: False) is True
    assert not store.exists(digest)

    # Deterministic pHash / dHash on gradient images
    img_a = np.tile(np.linspace(0, 255, 32, dtype=np.float32), (32, 1))
    img_b = img_a + 1.0
    assert compute_dhash(img_a) == compute_dhash(img_b)
    assert hamming_distance(compute_phash(img_a), compute_phash(img_b)) <= 2
    assert len(compute_phash(_make_tiny_png(128))) == 16

    # OCR wrapper with injected backend + unavailable fallback
    ocr_mock = AppleVisionOCR(recognize_fn=lambda _b, _l: [("M4 Pro 实测", 0.96)])
    res = ocr_mock.recognize_bytes(b"png")
    assert res.available and "M4 Pro" in res.text and res.avg_confidence == pytest.approx(0.96)

    def _no_vision(_b: bytes, _l: Sequence[str]):
        raise ImportError("No module named 'Vision'")

    ocr_down = AppleVisionOCR(recognize_fn=_no_vision)
    fallback = ocr_down.recognize_bytes(b"png")
    assert fallback.available is False and fallback.text == ""
