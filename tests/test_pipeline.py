import io
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from PIL import Image, ImageDraw

from app.collectors import dropzone, email_imap
from app.db import stable_id
from app.jobs.collect import run as collect
from app.jobs.digest import run as digest
from app.memory.entities import update_entities
from app.memory.markdown_store import MarkdownStore
from app.memory.reflect import replace_constitution
from app.memory.retriever import MemoryQuery, MemoryRetriever
from app.pipeline.analyze import Analyzer
from app.pipeline.ingest import ingest
from app.pipeline.ocr import OCR
from app.pipeline.sanitize import llm_text
from app.schemas import IngestItem
from app.vector_store import VectorStore


def test_sqlite_markdown_are_enough(settings, db, item):
    ids = ingest([IngestItem.model_validate(item)], settings, db)
    notes = MarkdownStore(settings.memory, db)
    note = notes.write(stable_id("test-note"), "topics", "Mac mini", "Mac mini 部署",
                       "保留本地数据和启动日志", tuple(ids))
    assert note.text and note.relative_path in notes.index()
    recall = MemoryRetriever(settings, db, notes)
    result = recall.retrieve(MemoryQuery("Mac mini"))
    assert {source for hit in result for source in hit.sources} == {"markdown_index", "sqlite_fts5"}
    assert digest(settings, "am")["events"] == 1
    assert db.rows("SELECT count(*) AS n FROM reports")[0]["n"] == 1
    replace_constitution(settings, "旧的轮换偏好")
    replace_constitution(settings, "新的轮换偏好")
    assert "旧的轮换偏好" in {file.read_text() for file in (settings.data / "constitution_history").glob("*.md")}


def test_vector_rebuild_and_reciprocal_rank(settings, db, item):
    memory_id = ingest([IngestItem.model_validate(item)], settings, db)[0]
    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    notes = MarkdownStore(settings.memory, db)
    notes.write(stable_id("vector-test-note"), "preferences", "Mac mini", "Mac mini", "持续保存配置")
    writes = []

    class MockVectors(VectorStore):
        def ensure(self):
            pass

        def upsert(self, kind, rows):
            writes.append((kind, rows))

        def search(self, _query, _limit):
            return [{"id": memory_id, "payload": {"title": "验收", "text": item["content"]}}]

    mock = MockVectors(enabled)
    assert mock.rebuild_from_truth(db, notes) == 2
    assert {kind for kind, _ in writes} == {"items", "events"}
    assert mock.index_new_items(db) == 1
    assert mock.index_new_items(db) == 0
    hits = MemoryRetriever(enabled, db, notes, mock).retrieve(MemoryQuery("Mac mini", budget=16))
    assert hits[0].memory_id == memory_id
    assert set(hits[0].sources) == {"qdrant_vector", "sqlite_fts5"}
    assert len(hits[0].text) < 16


def test_analysis_splits_length_and_redacts(settings, db, item):
    match = IngestItem.model_validate({**item, "content": item["content"] * 100 + "\n13800138000"})
    ingest([match], settings, db)
    row = db.rows("SELECT * FROM raw_items")[0]
    assert llm_text(row).startswith("[我的投喂·验收")
    assert "[手机号]" in llm_text(row)
    settings = replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})
    requests = []

    def send(body):
        requests.append(body)
        if len(requests) == 1:
            return {"finish_reason": "length", "message": {"reasoning_content": "private"}}
        return {"finish_reason": "stop", "message": {
            "content": '{"title":"Mac mini 部署","summary":"完成信息雷达部署。","score":0.8}',
            "reasoning_content": "private",
        }}

    analyzer = Analyzer(settings, MemoryRetriever(settings, db, MarkdownStore(settings.memory, db)), send)
    result = analyzer.analyze([row])
    assert len(requests) == 3
    assert requests[0]["reasoning_effort"] == "high"
    assert requests[0]["response_format"] == {"type": "json_object"}
    assert "thinking" not in requests[0]
    assert result.summary == "完成信息雷达部署。\n完成信息雷达部署。"
    assert "private" not in result.summary


def source_picture(size, compression):
    image = Image.new("RGB", size, "white")
    draw = ImageDraw.Draw(image)
    draw.rectangle((30, 100, 200, 310), fill="black")
    buffer = io.BytesIO()
    image.save(buffer, "PNG", compress_level=compression)
    return buffer.getvalue()


def test_ocr_slicing_and_hash_cache(settings, db):
    tiles = []

    def recognize(image):
        tiles.append(image.height)
        return [("共享文字", .9), (f"图高{image.height}", 1.0)]

    ocr = OCR(settings, db, recognize)
    first = source_picture((500, 2500), 3)
    second = source_picture((500, 2500), 6)
    assert ocr.run(first, sticker=True) == ""
    text = ocr.run(first)
    assert text.count("共享文字") == 1
    assert tiles == [1600, 1050]
    assert ocr.run(first) == text and ocr.run(second) == text
    assert len(tiles) == 2
    assert ocr.run(source_picture((120, 250), 3)) == ""


def test_dropzone_and_imap(settings, db, item):
    pending = settings.data / "dropzone" / "pending"
    pending.mkdir(parents=True)
    encoded = IngestItem.model_validate(item).model_dump_json()
    (pending / "draft.jsonl.tmp").write_text(encoded)
    (pending / "done.jsonl").write_text(encoded)
    (pending / "bad.jsonl").write_text("incomplete")
    assert dropzone.collect(settings, db) == {"accepted": 1, "processed": 1, "failed": 1}
    assert (pending / "draft.jsonl.tmp").exists()
    (pending / "redo.jsonl").write_text(encoded)
    assert dropzone.collect(settings, db)["accepted"] == 0

    class FakeMailbox:
        def __init__(self, *_args, **_kw):
            self.folder = self

        def login(self, _user, _password, initial_folder):
            assert initial_folder is None
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def set(self, folder, readonly):
            assert folder == "INBOX" and readonly is True

        def status(self, _folder, keys):
            assert keys == ("UIDVALIDITY",)
            return {"UIDVALIDITY": 42}

        def fetch(self, _criteria, mark_seen, limit, reverse=False):
            assert mark_seen is False and limit == 100
            for uid, subject in ((1, "验证码 123456"), (2, "技术新闻")):
                yield SimpleNamespace(uid=str(uid), subject=subject, from_="news@example.test", text="内容",
                                      date=datetime.now(timezone.utc))

    settings = replace(settings, values={**settings.values, "IMAP_PASSWORD": "local-test"})
    spec = dict(id="mock", host="localhost", password_env="IMAP_PASSWORD", username="test@example.test")
    assert email_imap.collect_account(settings, db, spec, {"skip_subject_keywords": ["验证码"]}, FakeMailbox) == 1
    assert email_imap.collect_account(settings, db, spec, {}, FakeMailbox) == 0
    assert db.rows("SELECT content FROM raw_items WHERE source='email'")[0]["content"] == "技术新闻\n内容"


def test_collect_skips_mail_without_credentials(settings):
    folder = settings.root / "config"
    folder.mkdir()
    (folder / "email_accounts.yaml").write_text(
        "accounts:\n"
        "  - id: missing\n"
        "    host: imap.example.test\n"
        "    username: someone@example.test\n"
        "    password_env: UNCONFIGURED_IMAP\n"
    )
    assert collect(settings)["missing"] == 0


def test_event_index_resumes_after_partial_outage(settings, db, monkeypatch):
    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    vectors = VectorStore(enabled)
    indexed = []
    for number in range(19):
        db.execute("INSERT INTO events(memory_id,title,summary,score,sources,created_at,status) VALUES (?,?,?,?,?,?,?)",
                   (stable_id("event-test", str(number)), "title", "summary", 1, "[]", "2026", "active"))

    def upsert(kind, rows):
        assert kind == "events"
        if len(indexed) == 16:
            raise ConnectionError("offline")
        indexed.extend(row["memory_id"] for row in rows)

    monkeypatch.setattr(vectors, "upsert", upsert)
    with pytest.raises(ConnectionError):
        vectors.index_new_events(db)
    monkeypatch.setattr(vectors, "upsert", lambda kind, rows: indexed.extend(row["memory_id"] for row in rows))
    assert vectors.index_new_events(db) == 3
    assert vectors.index_new_events(db) == 0
    assert len(set(indexed)) == 19


def test_collect_reconciles_changed_memory_after_outage(settings, db, monkeypatch):
    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true"})
    notes = MarkdownStore(enabled.memory, db)
    note_id = stable_id("feedback-test")
    notes.write(note_id, "feedbacks", "First vote", "", "Original")
    update_entities(db, ("Example",), "Summary")
    points = {"entities": {}, "feedbacks": {}}
    fail = True

    def request(self, method, path, body):
        assert method == "POST"
        kind = path.split("/")[2].removeprefix("info_radar_")
        if "points" in body:
            for key in body["points"]:
                del points[kind][key]
            return {"result": True}
        return {"result": [{"id": key, "payload": points[kind][key]}
                           for key in body["ids"] if key in points[kind]]}

    def upsert(self, kind, rows):
        if fail and kind == "feedbacks":
            raise ConnectionError
        for row in rows:
            points[kind][row["memory_id"]] = row

    monkeypatch.setattr(VectorStore, "ensure", lambda self: None)
    monkeypatch.setattr(VectorStore, "_request", request)
    monkeypatch.setattr(VectorStore, "upsert", upsert)
    assert collect(enabled)["indexed_memory"] == {"error": "ConnectionError"}
    assert len(points["entities"]) == 1 and not points["feedbacks"]
    fail = False
    assert collect(enabled)["indexed_memory"] == 1
    notes.write(note_id, "feedbacks", "Edited vote", "", "Updated")
    assert collect(enabled)["indexed_memory"] == 1
    assert points["feedbacks"][note_id]["text"] == "Updated"
    assert collect(enabled)["indexed_memory"] == 0
    notes.write(note_id, "feedbacks", "Edited vote", "", "Updated", status="archived")
    assert collect(enabled)["indexed_memory"] == 1
    assert not points["feedbacks"] and len(points["entities"]) == 1


def test_analyzer_parses_preamble_fenced_json_and_handles_none_content(settings, db, item):
    ingest([IngestItem.model_validate(item)], settings, db)
    row = db.rows("SELECT * FROM raw_items")[0]
    cfg = replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})
    retriever = MemoryRetriever(cfg, db, MarkdownStore(cfg.memory, db))

    def send_preamble(_body):
        return {
            "finish_reason": "stop",
            "message": {
                "content": '分析完成：\n```json\n{"title":"Mac mini 信息雷达","summary":"信息雷达部署在 Mac mini 上。",'
                           '"score":0.9,"entities":["Mac mini"]}\n```',
            },
        }

    result = Analyzer(cfg, retriever, send_preamble).analyze([row])
    assert result.title == "Mac mini 信息雷达"
    assert result.summary == "信息雷达部署在 Mac mini 上。"
    assert result.score == 0.9
    assert result.entities == ("Mac mini",)

    def send_none(_body):
        return {"finish_reason": "stop", "message": {"content": None}}

    fallback = Analyzer(cfg, retriever, send_none).analyze([row])
    assert fallback.score == 0.5


@pytest.mark.parametrize("content", ["```", "[]", '{"title":"t","summary":"s","score":"NaN"}'])
def test_invalid_model_output_preserves_digest(settings, db, item, content):
    ingest([IngestItem.model_validate(item)], settings, db)
    cfg = replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})
    memory = MemoryRetriever(cfg, db, MarkdownStore(cfg.memory, db))
    analyzer = Analyzer(cfg, memory, lambda _: {"finish_reason": "stop", "message": {"content": content}})
    fallback = analyzer.analyze(db.rows("SELECT * FROM raw_items"))
    assert fallback.score == 0.5 and fallback.title == item["content"]


@pytest.mark.parametrize("indices", [[0, 0], [1, 2], [False, 1]])
def test_magpie_batch_indices_preserve_item_vectors_and_retry_cursor(settings, db, item, monkeypatch, indices):
    import httpx

    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true",
                      "EMBEDDING_BACKEND": "magpie", "EMBEDDING_DIM": "2",
                      "MAGPIE_BASE_URL": "http://gateway.test/v1", "MAGPIE_API_KEY": "synthetic"})
    ids = ingest([IngestItem.model_validate({**item, "message_id": str(i), "content": f"sample {i}"})
                  for i in range(2)], settings, db)
    rows = [{"index": idx, "embedding": [float(i), 1.0]} for i, idx in enumerate(indices)]
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"data": rows}))
    monkeypatch.setattr(type(settings), "http", lambda *a, **kw: httpx.Client(transport=transport))
    store = VectorStore(enabled)
    writes = []
    monkeypatch.setattr(store, "_request", lambda method, path, body: writes.extend(body["points"]))
    with pytest.raises(ValueError):
        store.index_new_items(db)
    assert not writes and not db.rows("SELECT value FROM job_state WHERE name='vector_item_rowid'")
    rows[:] = [{"index": 1, "embedding": [0.0, 1.0]}, {"index": 0, "embedding": [1.0, 0.0]}]
    assert store.index_new_items(db) == 2
    assert [(p["id"], p["vector"]) for p in writes] == list(zip(ids, [[1.0, 0.0], [0.0, 1.0]]))
    assert store.index_new_items(db) == 0


def test_ollama_context_limit_preserves_other_inputs_full_payload_and_cursor(settings, db, item, monkeypatch):
    import json
    import httpx

    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true", "EMBEDDING_DIM": "2",
                                        "HEAVY_GPU_LOCK_FILE": str(settings.data / "gpu.lock")})
    originals = ["abc", "XYZXYZXYZXYZXYZ", "789"]
    ids = ingest([IngestItem.model_validate({**item, "message_id": str(i), "content": text})
                  for i, text in enumerate(originals)], settings, db)
    seen = []

    def embed(request):
        texts = json.loads(request.content)["input"]
        seen.append(texts)
        if any(len(text) > 5 for text in texts):
            return httpx.Response(413)
        return httpx.Response(200, json={"embeddings": [[float(ord(text[0])), 1.0] for text in texts]})

    monkeypatch.setattr(type(settings), "http", lambda *_, **kw: httpx.Client(transport=httpx.MockTransport(embed)))
    store = VectorStore(enabled)
    writes = []
    monkeypatch.setattr(store, "_request", lambda method, path, body: writes.extend(body["points"]))
    assert store.index_new_items(db) == 3 and store.index_new_items(db) == 0
    assert [p["id"] for p in writes] == ids
    assert [p["payload"]["text"] for p in writes] == [text + "\n" for text in originals]
    assert [p["vector"][0] for p in writes] == [float(ord(text[0])) for text in originals]
    assert any(len(texts) == 1 and texts[0] == "XYZX" for texts in seen)


@pytest.mark.parametrize("response_status", [413, 503])
def test_rejected_embedding_cannot_advance_cursor(settings, db, item, monkeypatch, response_status):
    import json
    import httpx

    enabled = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "true",
                                        "HEAVY_GPU_LOCK_FILE": str(settings.data / "gpu.lock")})
    ingest([IngestItem.model_validate({**item, "content": "x"})], settings, db)
    seen = []

    def reject(request):
        seen.append(json.loads(request.content)["input"])
        return httpx.Response(response_status)

    monkeypatch.setattr(type(settings), "http", lambda *_, **kw: httpx.Client(transport=httpx.MockTransport(reject)))
    store = VectorStore(enabled)
    monkeypatch.setattr(store, "_request", lambda *a: pytest.fail("incomplete batch was written"))
    with pytest.raises(httpx.HTTPStatusError):
        store.index_new_items(db)
    assert seen == ([["x\n"], ["x"]] if response_status == 413 else [["x\n"]])
    assert not db.rows("SELECT value FROM job_state WHERE name='vector_item_rowid'")
