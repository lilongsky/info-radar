import fcntl
import json
import os
import plistlib
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from io import BytesIO
from pathlib import Path
from sqlite3 import SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app import media_cache
from app.collectors.rss import collect_source
from app.db import SCHEMA, Database, stable_id
from app.jobs.housekeeping import main, run
from app.main import create_app
from app.pipeline.ingest import ingest_image
from app.schemas import CollectedItem, IngestItem
from app.vector_store import VectorStore


NOW = datetime(2026, 12, 2, tzinfo=timezone.utc)
SINGAPORE = timezone(timedelta(hours=8))
MISSING_MEDIA_ID = stable_id("media", "missing")


def _item(db, name, *, days, highlighted=False, disposition="filtered", media_ids=()):
    item = CollectedItem(
        source="manual",
        channel_id="housekeeping",
        channel_name="Housekeeping",
        message_id=name,
        timestamp=NOW - timedelta(days=days),
        content=name,
        batch_meta={"is_manual_highlight": highlighted},
        media=[{"media_id": media_id} for media_id in media_ids],
    )
    [item_id] = db.ingest([(item, "")])
    if disposition is not None:
        db.mark_reviewed([item_id], disposition)
    return item_id


def _asset(db, name, *, path=None, days=31):
    media_id = db.register_media(f"https://example.test/{name}", "manual")
    created_at = (NOW - timedelta(days=days)).isoformat(timespec="seconds")
    db.execute("UPDATE media_assets SET local_path=?,created_at=? WHERE media_id=?",
               (str(path) if path is not None else None, created_at, media_id))
    return media_id


def _cache(settings):
    cache = settings.data / "media_cache"
    cache.mkdir()
    return cache


def _history(settings, count):
    history = settings.data / "constitution_history"
    history.mkdir()
    paths = []
    for index in range(count):
        stamp = NOW + timedelta(seconds=index)
        path = history / f"{stamp:%Y-%m-%d-%H%M%S-%f}.md"
        path.write_text(f"Snapshot {index}", encoding="utf-8")
        paths.append(path)
    return paths


@pytest.mark.parametrize(("hot_setting", "expected"), [("1", 14), ("42", 42)])
def test_retention_protects_the_full_hot_window(db, settings, hot_setting, expected):
    settings.values.update(HOUSEKEEPING_HOT_DAYS=hot_setting, HOUSEKEEPING_COLD_DAYS="1")
    inside = _item(db, "inside", days=expected - 1)
    boundary = _item(db, "boundary", days=expected)
    outside = _item(db, "outside", days=expected + 1)

    result = run(settings, moment=NOW.astimezone(SINGAPORE))

    assert result["hot_days"] == expected
    assert result["cold_days"] == expected
    assert result["deleted_raw_items"] == 1
    assert {row["memory_id"]: row["status"] for row in db.rows("SELECT memory_id,status FROM raw_items")} == {
        inside: "active", boundary: "active", outside: "pruned",
    }


def test_cold_cleanup_preserves_protected_items_and_clears_tombstone_text(db, settings):
    filtered = _item(db, "stalefilteredmarker", days=31)
    db.execute("UPDATE raw_items SET ocr_text='staleocrmarker' WHERE memory_id=?", (filtered,))
    highlighted = _item(db, "highlighted", days=40, highlighted=True)
    linked = _item(db, "linked", days=40)
    at_cutoff = _item(db, "atcutoff", days=30)
    recent = _item(db, "recent", days=29)
    unreviewed = _item(db, "unreviewed", days=40, disposition=None)
    reviewed = _item(db, "reviewed", days=40, disposition="reviewed")
    inactive = _item(db, "inactive", days=40)
    db.execute("UPDATE raw_items SET status='archived' WHERE memory_id=?", (inactive,))
    western_time = timezone(timedelta(hours=-8))
    offset = (NOW - timedelta(days=30) + timedelta(hours=1)).astimezone(western_time)
    offset_recent = _item(db, "offsetrecent", days=29)
    db.execute("UPDATE raw_items SET timestamp=? WHERE memory_id=?", (offset.isoformat(), offset_recent))
    event = db.add_event("Linked event", "Summary", 0.7, [{"memory_id": linked}])

    fts_query = "SELECT rowid FROM raw_items_fts WHERE raw_items_fts MATCH ?"
    for term in ("stalefilteredmarker", "staleocrmarker"):
        assert db.rows(fts_query, (term,)) == db.rows("SELECT rowid FROM raw_items WHERE memory_id=?", (filtered,))

    result = run(settings, moment=NOW)

    assert (result["hot_days"], result["cold_days"], result["deleted_raw_items"]) == (14, 30, 1)
    assert db.rows(fts_query, ("stalefilteredmarker",)) == []
    assert db.rows(fts_query, ("staleocrmarker",)) == []
    assert {row["memory_id"] for row in db.rows("SELECT memory_id FROM raw_items WHERE status='active'")} == {
        highlighted, linked, at_cutoff, recent, unreviewed, reviewed, offset_recent,
    }
    assert {row["item_id"] for row in db.rows("SELECT item_id FROM reviewed_items")} == {
        filtered, highlighted, linked, at_cutoff, recent, reviewed, inactive, offset_recent,
    }
    assert filtered not in {row["memory_id"] for row in db.search("Housekeeping")}
    assert db.rows("SELECT status FROM raw_items WHERE memory_id=?", (inactive,)) == [{"status": "archived"}]
    assert db.rows("SELECT event_id,item_id FROM event_items") == [{"event_id": event, "item_id": linked}]


def test_unchanged_rss_entry_stays_pruned_and_vector_cursor_advances(db, settings, monkeypatch):
    published = format_datetime(NOW - timedelta(days=45))
    feed = f"""<rss version="2.0"><channel><title>Retention feed</title><item>
        <guid>old-article</guid><title>Old article</title><description>Old RSS content</description>
        <pubDate>{published}</pubDate></item></channel></rss>"""
    transport = httpx.MockTransport(lambda _: httpx.Response(200, text=feed))
    monkeypatch.setattr(type(settings), "http", lambda *args, **kwargs: httpx.Client(transport=transport))
    spec = {"url": "https://feed.test/rss", "source": "coolapk", "id": "feed", "name": "Retention feed"}
    assert collect_source(settings, db, spec, allow_vision=False) == 1
    [old] = db.rows("SELECT * FROM raw_items")
    old_id = old["memory_id"]
    identity = (old["source"], old["channel_id"], old["message_id"])
    db.upsert_item_enrichment(*identity, ocr_text="old OCR", media_json='[{"media_id":"old-image"}]',
                              extra_json='{"title":"old extra"}')
    db.mark_reviewed([old_id], "filtered")

    settings.values["MEMORY_VECTOR_ENABLED"] = "true"
    vectors = VectorStore(settings, embedder=SimpleNamespace(embed=lambda texts: [[1.0] for _ in texts]))
    upserted, removed = [], []

    def record_request(method, path, body):
        if method == "PUT":
            upserted.extend(point["id"] for point in body["points"])
        else:
            assert method == "POST" and path.endswith("/points/delete?wait=true")
            removed.extend(body["points"])

    monkeypatch.setattr(vectors, "_request", record_request)
    assert vectors.index_new_items(db) == 1
    assert upserted == [old_id]
    assert db.rows("SELECT value FROM job_state WHERE name='vector_item_rowid'") == [{"value": str(old["rowid"])}]

    assert run(settings, moment=NOW, vacuum=True)["deleted_raw_items"] == 1
    assert collect_source(settings, db, spec, allow_vision=False) == 0
    db.upsert_item_enrichment(*identity, ocr_text="late OCR", media_json='[{"media_id":"late-image"}]',
                              extra_json='{"title":"late extra"}', merge_images=True)
    assert db.rows("SELECT rowid,memory_id,status,content,ocr_text,media_json,extra_json FROM raw_items") == [{
        "rowid": old["rowid"], "memory_id": old_id, "status": "pruned", "content": "", "ocr_text": "",
        "media_json": "[]", "extra_json": "{}",
    }]
    assert db.rows("SELECT memory_id FROM vector_updates WHERE kind='items'") == [{"memory_id": old_id}]

    new_id = _item(db, "new-indexed-item", days=0)
    [new] = db.rows("SELECT rowid FROM raw_items WHERE memory_id=?", (new_id,))
    assert new["rowid"] > old["rowid"]
    assert vectors.index_new_items(db) == 2
    assert upserted == [old_id, new_id]
    assert removed == [old_id]
    assert db.rows("SELECT value FROM job_state WHERE name='vector_item_rowid'") == [{"value": str(new["rowid"])}]
    assert db.rows("SELECT * FROM vector_updates") == []
    assert run(settings, moment=NOW)["deleted_raw_items"] == 0


def test_pruning_an_already_empty_item_queues_vector_cleanup(db, settings):
    item = CollectedItem(source="manual", channel_id="housekeeping", channel_name="Housekeeping",
                         message_id="already-empty", timestamp=NOW - timedelta(days=45), content="")
    [item_id] = db.ingest([(item, "")])
    db.mark_reviewed([item_id], "filtered")
    assert db.rows("SELECT * FROM vector_updates") == []

    assert run(settings, moment=NOW)["deleted_raw_items"] == 1

    assert db.rows("SELECT kind,memory_id FROM vector_updates") == [{"kind": "items", "memory_id": item_id}]


def test_rss_skips_media_for_an_entry_pruned_mid_collection(db, settings, monkeypatch):
    spec = {"url": "https://feed.test/rss", "source": "coolapk", "id": "feed", "name": "Retention feed"}
    moment = datetime.now(timezone.utc)
    old = CollectedItem(source=spec["source"], channel_id=spec["id"], channel_name=spec["name"], message_id="later",
                        timestamp=moment - timedelta(days=45), content="Old article")
    [old_id] = db.ingest([(old, "")])
    db.mark_reviewed([old_id], "filtered")
    first_url, later_url = "https://images.test/first.png", "https://images.test/later.png"
    feed = f"""<rss version="2.0"><channel><title>Retention feed</title>
        <item><guid>first</guid><title>First article</title>
            <description><![CDATA[<img src="{first_url}">]]></description></item>
        <item><guid>later</guid><title>Old article</title>
            <description><![CDATA[<img src="{later_url}">]]></description></item>
        </channel></rss>"""
    transport = httpx.MockTransport(lambda _: httpx.Response(200, text=feed))
    monkeypatch.setattr(type(settings), "http", lambda *args, **kwargs: httpx.Client(transport=transport))
    monkeypatch.setattr(media_cache, "ensure_cached", lambda *_args: None)

    registered, read = [], []
    register_media = db.register_media

    def register(url, *args, **kwargs):
        registered.append(url)
        return register_media(url, *args, **kwargs)

    def read_images(_settings, _db, item, **_kwargs):
        read.append(item.message_id)
        if item.message_id == "first":
            assert run(settings, moment=moment)["deleted_raw_items"] == 1

    monkeypatch.setattr(db, "register_media", register)
    monkeypatch.setattr("app.collectors.rss.read_item_images", read_images)

    assert collect_source(settings, db, spec, allow_vision=False) == 1
    assert registered == [first_url]
    assert read == ["first"]
    assert db.rows("SELECT url FROM media_assets") == [{"url": first_url}]
    assert db.rows("SELECT status,media_json FROM raw_items WHERE memory_id=?", (old_id,)) == [
        {"status": "pruned", "media_json": "[]"},
    ]


def test_media_cleanup_limits_deletion_to_cold_orphans_and_safe_files(db, settings):
    cache = _cache(settings)
    orphan = cache / "orphan.png"
    orphan_size = orphan.write_bytes(b"orphan file")
    retained = cache / "retained.png"
    retained.write_bytes(b"kept file")
    recent = cache / "recent.png"
    recent.write_bytes(b"recent file")
    outside_dir = cache.with_name("media_cache_outside")
    outside_dir.mkdir()
    outside = outside_dir / "outside.png"
    outside.write_bytes(b"outside file")
    escape = cache / "escape.png"
    escape.symlink_to(outside)
    alias = cache / "internal.png"
    alias.symlink_to(retained)

    orphan_id = _asset(db, "orphan", path=orphan)
    retained_id = _asset(db, "retained", path=retained)
    recent_id = _asset(db, "recent", path=recent, days=30)
    _item(db, "staleonly", days=31, media_ids=[orphan_id])
    archived = _item(db, "archivedref", days=40, media_ids=[retained_id])
    db.execute("UPDATE raw_items SET status='archived' WHERE memory_id=?", (archived,))
    _asset(db, "duplicate-orphan-path", path=orphan)
    _asset(db, "retained-path-alias", path=alias)
    _asset(db, "traversal", path=cache / ".." / outside_dir.name / outside.name)
    _asset(db, "escape", path=escape)
    _asset(db, "directory", path=cache)
    _asset(db, "missing", path=cache / "missing.png")
    _asset(db, "uncached")

    result = run(settings, moment=NOW)

    assert result["deleted_media_assets"] == 8
    assert result["deleted_media_files"] == 1
    assert result["freed_bytes"] == orphan_size
    assert not orphan.exists()
    assert retained.read_bytes() == b"kept file"
    assert recent.read_bytes() == b"recent file"
    assert outside.read_bytes() == b"outside file"
    assert escape.is_symlink()
    assert {row["media_id"] for row in db.rows("SELECT media_id FROM media_assets")} == {retained_id, recent_id}


@pytest.mark.parametrize("during_upload", [False, True], ids=["timestamp", "before-attachment"])
def test_reuploading_identical_image_refreshes_retention(db, settings, monkeypatch, during_upload):
    buffer = BytesIO()
    Image.new("RGB", (160, 160), "blue").save(buffer, "PNG")
    data = buffer.getvalue()
    ocr = SimpleNamespace(analyze_image=lambda *args, **kwargs: ("", "", None))
    stamp = (NOW - timedelta(days=45)).isoformat(timespec="seconds")
    monkeypatch.setattr("app.db.now", lambda: stamp)
    first = ingest_image(data, "manual", settings, db, ocr, allow_vision=False)
    media_id = first["media_id"]
    asset = db.get_media(media_id)
    path = Path(asset["local_path"])
    assert asset["created_at"] == stamp

    if during_upload:
        store = media_cache.store_ingested_image

        def run_before_storing(settings, media_id, ext, data):
            assert db.rows("SELECT memory_id FROM raw_items") == []
            result = run(settings, moment=NOW)
            assert (result["deleted_media_assets"], result["deleted_media_files"]) == (0, 0)
            assert path.read_bytes() == data
            return store(settings, media_id, ext, data)

        monkeypatch.setattr(media_cache, "store_ingested_image", run_before_storing)

    stamp = NOW.isoformat(timespec="seconds")
    second = ingest_image(data, "manual", settings, db, ocr, allow_vision=False)
    assert second == first
    assert db.get_media(media_id) == {**asset, "created_at": stamp}
    item_id = _item(db, "reattached", days=0, media_ids=[media_id])
    assert db.rows("SELECT media_json FROM raw_items WHERE memory_id=?", (item_id,)) == [
        {"media_json": json.dumps([{"media_id": media_id}])},
    ]


@pytest.mark.parametrize("legacy_json", [False, True], ids=["nested-json", "serialized-fields"])
def test_saved_report_media_survives_without_raw_item_references(db, settings, legacy_json):
    cache = _cache(settings)
    cover = cache / "cover.png"
    linked = cache / "linked.png"
    for path in (cover, linked):
        Image.new("RGB", (160, 160), "blue").save(path)
    cover_id = _asset(db, "report-cover", path=cover)
    linked_id = _asset(db, "report-linked", path=linked)
    orphan_id = _asset(db, "no-report-reference")
    for media_id, path in ((cover_id, cover), (linked_id, linked)):
        db.update_media_cache(media_id, str(path), "image/png", 160, 160)

    _item(db, "pruned-report-source", days=45, media_ids=[cover_id, orphan_id])
    images = [
        {"media_id": cover_id, "role": "cover"},
        {"proxy_url": f"https://radar.test/api/media/{linked_id}?w=960#cover"},
    ]
    events = [{"memory_id": "saved-event", "images": json.dumps(images) if legacy_json else images}]
    content = {"events": json.dumps(events) if legacy_json else events}
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)",
               ("saved-report", "2026-10-01", "am", NOW.isoformat(), json.dumps(content)))
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)",
               ("invalid-report", "2026-10-01", "pm", NOW.isoformat(), "invalid JSON"))

    preview = run(settings, dry_run=True, moment=NOW)
    assert (preview["deleted_raw_items"], preview["deleted_media_assets"], preview["deleted_media_files"]) == (1, 1, 0)
    assert run(settings, moment=NOW) == {**preview, "dry_run": False}
    assert db.rows("SELECT media_json FROM raw_items WHERE status!='pruned'") == []
    assert {row["media_id"] for row in db.rows("SELECT media_id FROM media_assets")} == {cover_id, linked_id}

    headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        for media_id, path in ((cover_id, cover), (linked_id, linked)):
            response = client.get(f"/api/media/{media_id}?w=960", headers=headers)
            assert response.status_code == 200
            assert response.content == path.read_bytes()


def test_media_cleanup_protects_retained_inode_with_different_path_casing(db, settings):
    cache = _cache(settings)
    orphan_spelling = cache / "cover.png"
    retained_spelling = cache / "COVER.PNG"
    orphan_spelling.write_bytes(b"shared image")
    if not retained_spelling.exists():
        retained_spelling.hardlink_to(orphan_spelling)
    assert orphan_spelling.samefile(retained_spelling)

    retained = _asset(db, "retained", path=retained_spelling)
    orphan = _asset(db, "orphan", path=orphan_spelling)
    _item(db, "retained-ref", days=0, media_ids=[retained])

    preview = run(settings, dry_run=True, moment=NOW)
    assert (preview["deleted_media_assets"], preview["deleted_media_files"], preview["freed_bytes"]) == (1, 0, 0)
    assert run(settings, moment=NOW) == {**preview, "dry_run": False}
    assert retained_spelling.read_bytes() == orphan_spelling.read_bytes() == b"shared image"
    assert db.get_media(retained) is not None and db.get_media(orphan) is None


def test_media_cleanup_removes_orphan_thumbnails_and_protects_retained_inodes(db, settings):
    thumbs = _cache(settings) / "thumbs"
    thumbs.mkdir()
    orphan = _asset(db, "orphan-with-thumbnails")
    retained = _asset(db, "retained-with-thumbnails")
    _item(db, "retained-ref", days=0, media_ids=[retained])
    small = thumbs / f"{orphan}_w480.jpeg"
    large = thumbs / f"{orphan}_w960.webp"
    size = small.write_bytes(b"small preview") + large.write_bytes(b"large preview")

    retained_thumb = thumbs / f"{retained}_w480.jpeg"
    retained_thumb.write_bytes(b"retained preview")
    shared = thumbs / f"{orphan}_w720.jpeg"
    shared.hardlink_to(retained_thumb)
    outside = settings.data / "outside.jpeg"
    outside.write_bytes(b"outside preview")
    unrelated = thumbs / "release_weekly.txt"
    unrelated.write_bytes(b"unrelated preview")
    for target, width in ((outside, 120), (unrelated, 240)):
        (thumbs / f"{orphan}_w{width}.jpeg").symlink_to(target)
    (thumbs / f"{orphan}_w320.jpeg").mkdir()
    loop = thumbs / f"{orphan}_w360.jpeg"
    loop.symlink_to(loop.name)
    kept = set(thumbs.iterdir()) - {small, large}

    preview = run(settings, dry_run=True, moment=NOW)
    assert (preview["deleted_media_assets"], preview["deleted_media_files"], preview["freed_bytes"]) == (1, 2, size)
    assert small.is_file() and large.is_file()
    assert run(settings, moment=NOW) == {**preview, "dry_run": False}
    assert set(thumbs.iterdir()) == kept
    assert shared.samefile(retained_thumb)
    assert outside.read_bytes() == b"outside preview"
    assert unrelated.read_bytes() == b"unrelated preview"
    assert db.get_media(orphan) is None and db.get_media(retained) is not None


def test_media_cleanup_reclaims_thumbnails_without_orphan_media_rows(db, settings):
    thumbs = _cache(settings) / "thumbs"
    thumbs.mkdir()
    orphan = thumbs / f"{MISSING_MEDIA_ID}_w480.jpeg"
    size = orphan.write_bytes(b"leftover preview")

    live_id = _asset(db, "live-with-thumbnail", days=0)
    live = thumbs / f"{live_id}_w480.jpeg"
    live.write_bytes(b"live preview")
    referenced_id = stable_id("media", "referenced_without_asset")
    _item(db, "retained-ref", days=0, media_ids=[referenced_id])
    referenced = thumbs / f"{referenced_id}_w480.jpeg"
    referenced.write_bytes(b"referenced preview")
    shared = thumbs / f"{MISSING_MEDIA_ID}_w960.jpeg"
    shared.hardlink_to(referenced)
    kept = {live, referenced, shared}

    preview = run(settings, dry_run=True, moment=NOW)
    assert (preview["deleted_media_assets"], preview["deleted_media_files"], preview["freed_bytes"]) == (0, 1, size)
    assert set(thumbs.iterdir()) == {*kept, orphan}
    assert run(settings, dry_run=False, moment=NOW) == {**preview, "dry_run": False}
    assert set(thumbs.iterdir()) == kept
    assert shared.samefile(referenced)
    assert db.rows("SELECT media_id FROM media_assets") == [{"media_id": live_id}]


def test_media_cleanup_ignores_a_symlinked_thumbnail_directory(db, settings):
    cache = _cache(settings)
    outside = settings.data / "outside"
    outside.mkdir()
    (cache / "thumbs").symlink_to(outside, target_is_directory=True)
    orphan = _asset(db, "orphan-with-external-thumbnails")
    thumbnail = outside / f"{orphan}_w480.jpeg"
    thumbnail.write_bytes(b"outside preview")

    result = run(settings, moment=NOW)

    assert (result["deleted_media_assets"], result["deleted_media_files"], result["freed_bytes"]) == (1, 0, 0)
    assert thumbnail.read_bytes() == b"outside preview"


@pytest.mark.parametrize("thumbnail", [False, True], ids=["original", "thumbnail"])
def test_media_file_removal_can_be_retried(db, settings, monkeypatch, thumbnail):
    media = (_cache(settings) / "orphan.png").resolve()
    if thumbnail:
        media_id = _asset(db, "orphan")
        thumbs = media.parent / "thumbs"
        thumbs.mkdir()
        media = thumbs / f"{media_id}_w480.jpeg"
    else:
        media_id = _asset(db, "orphan", path=media)
    size = media.write_bytes(b"retryable orphan")
    _item(db, "stale", days=31, media_ids=[media_id])
    unlink = Path.unlink

    def deny_media_unlink(path, *args, **kwargs):
        if path == media:
            raise PermissionError("cache deletion temporarily blocked")
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", deny_media_unlink)
        failed = run(settings, moment=NOW)

    assert failed["deleted_raw_items"] == 1
    assert (failed["deleted_media_assets"], failed["deleted_media_files"], failed["freed_bytes"]) == (0, 0, 0)
    assert db.get_media(media_id) is not None
    assert media.exists()

    retried = run(settings, moment=NOW)

    assert (retried["deleted_media_assets"], retried["deleted_media_files"], retried["freed_bytes"]) == (1, 1, size)
    assert db.get_media(media_id) is None
    assert not media.exists()


@pytest.mark.parametrize(("setting", "total", "keep"), [(None, 52, 50), ("2", 8, 5), ("6", 8, 6)])
def test_history_keeps_the_newest_regular_markdown_files(db, settings, setting, total, keep):
    if setting is not None:
        settings.values["HOUSEKEEPING_CONSTITUTION_KEEP"] = setting
    snapshots = _history(settings, total)
    history = snapshots[0].parent
    os.utime(snapshots[0], (NOW.timestamp(), NOW.timestamp() + 100_000_000))
    link = history / "9999.md"
    link.symlink_to(snapshots[-1])
    directory = history / "9998.md"
    directory.mkdir()
    unrelated = history / "9997.txt"
    unrelated.write_text("Keep me", encoding="utf-8")

    result = run(settings, moment=NOW)

    assert result["pruned_constitution_history"] == total - keep
    assert set(history.iterdir()) == {*snapshots[-keep:], link, directory, unrelated}
    assert link.is_symlink()


def _disk_snapshot(data):
    return {path.relative_to(data): path.read_bytes() if path.is_file() else None for path in data.rglob("*")}


def test_dry_run_predicts_all_deletions_without_changing_data(db, settings):
    media = _cache(settings) / "orphan.png"
    size = media.write_bytes(b"fixture media content")
    media_id = _asset(db, "old", path=media)
    _item(db, "dryrunfiltered", days=31, media_ids=[media_id])
    _history(settings, 7)
    settings.values["HOUSEKEEPING_CONSTITUTION_KEEP"] = "5"
    (settings.data / ".housekeeping.lock").touch()
    before = _disk_snapshot(settings.data)

    preview = run(settings, dry_run=True, vacuum=True, moment=NOW)

    assert preview == {
        "dry_run": True, "hot_days": 14, "cold_days": 30, "deleted_raw_items": 1,
        "deleted_media_assets": 1, "deleted_media_files": 1, "freed_bytes": size,
        "pruned_constitution_history": 2, "vacuumed": False,
    }
    assert _disk_snapshot(settings.data) == before
    assert run(settings, moment=NOW) == {**preview, "dry_run": False}


def test_dry_run_reads_pending_wal_without_checkpointing(db, settings):
    with db.transaction(), db.connect() as conn:
        conn.setconfig(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, True)
        _item(db, "uncheckpointed", days=31)
    wal = db.path.with_name(db.path.name + "-wal")
    before = (db.path.read_bytes(), wal.read_bytes())

    preview = run(settings, dry_run=True, moment=NOW)

    assert preview["deleted_raw_items"] == 1
    assert (db.path.read_bytes(), wal.read_bytes()) == before


@pytest.mark.parametrize("has_media_table", [False, True], ids=["missing-tables", "missing-raw-columns"])
def test_legacy_schema_can_be_previewed_and_migrates_on_apply(settings, has_media_table):
    db = Database(settings.data / "radar.db")
    with db.connect() as conn:
        conn.execute("""
            CREATE TABLE raw_items(
                rowid INTEGER PRIMARY KEY, memory_id TEXT UNIQUE NOT NULL,
                source TEXT NOT NULL, channel_id TEXT NOT NULL, channel_name TEXT NOT NULL,
                message_id TEXT NOT NULL, author TEXT NOT NULL, timestamp TEXT NOT NULL,
                content TEXT NOT NULL, url TEXT, ocr_text TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active', received_at TEXT NOT NULL,
                highlighted INTEGER NOT NULL DEFAULT 0,
                UNIQUE(source, channel_id, message_id)
            )
            """)
        if has_media_table:
            conn.executescript(SCHEMA)
            conn.execute("DROP TABLE reviewed_items")
        timestamp = (NOW - timedelta(days=45)).isoformat()
        conn.execute("""
            INSERT INTO raw_items(memory_id,source,channel_id,channel_name,message_id,author,timestamp,
                                  content,ocr_text,received_at)
            VALUES ('old-item','manual','legacy','Legacy','old-entry','',?,'Legacy article','',?)
            """, (timestamp, timestamp))
    if has_media_table:
        _asset(db, "legacy-orphan")
    thumbs = _cache(settings) / "thumbs"
    thumbs.mkdir()
    thumbnail = thumbs / f"{MISSING_MEDIA_ID}_w480.jpeg"
    size = thumbnail.write_bytes(b"legacy preview")
    (settings.data / ".housekeeping.lock").touch()
    before = _disk_snapshot(settings.data)

    preview = run(settings, dry_run=True, moment=NOW)
    assert (preview["deleted_raw_items"], preview["deleted_media_assets"]) == (0, int(has_media_table))
    assert (preview["deleted_media_files"], preview["freed_bytes"]) == (1, size)
    assert _disk_snapshot(settings.data) == before

    assert run(settings, moment=NOW) == {**preview, "dry_run": False}
    assert not thumbnail.exists()
    assert db.rows("SELECT media_json,extra_json FROM raw_items") == [{"media_json": "[]", "extra_json": "{}"}]
    assert db.rows("SELECT * FROM reviewed_items") == []
    assert db.rows("SELECT * FROM media_assets") == []
    assert [row["memory_id"] for row in db.search("Legacy article")] == ["old-item"]


@pytest.mark.parametrize(("stored", "incoming"), [
    ("search:Aurora", "search:aurora"),
    ("search:CAFÉ", "search:café"),
    ("search:Straße", "search:STRASSE"),
])
def test_ingest_blacklist_casefolds_xiaohongshu_channels(db, settings, item, stored, incoming):
    db.execute("INSERT INTO channel_blacklist(source,channel_id,created_at) VALUES (?,?,?)",
               ("xiaohongshu", stored, NOW.isoformat()))
    db.blacklist_channel("manual", stored)
    blocked = {**item, "source": "xiaohongshu", "channel_id": incoming,
               "images": [{"ref": str(settings.data / "unavailable.png")}]}
    allowed = {**item, "source": "manual", "channel_id": incoming}
    assert db.ingest([(IngestItem.model_validate(blocked), "")]) == []

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        headers = {"Authorization": "Bearer " + settings.get("INGEST_BEARER_TOKEN")}
        response = client.post("/api/ingest", json=[blocked, allowed], headers=headers)
        assert response.status_code == 200

    [entry] = db.rows("SELECT source,channel_id,memory_id FROM raw_items")
    assert (entry["source"], entry["channel_id"]) == ("manual", incoming)
    assert response.json() == {"accepted": 1, "duplicates": 0, "ignored": 1, "ids": [entry["memory_id"]]}
    assert db.rows("SELECT source,channel_id FROM channel_watermarks") == [{"source": "manual", "channel_id": incoming}]


def test_blacklist_upsert_and_removal_match_unicode_channel_variants(db):
    db.blacklist_channel("xiaohongshu", "search:CAFÉ")
    updated = db.blacklist_channel("xiaohongshu", "search:café", reason="updated")
    assert (updated["channel_id"], updated["reason"]) == ("search:CAFÉ", "updated")
    assert db.list_blacklisted_channels() == [updated]
    assert ("xiaohongshu", "Search:Café") in db.blacklisted_channels()

    db.execute("INSERT INTO channel_blacklist(source,channel_id,created_at) VALUES (?,?,?)",
               ("xiaohongshu", "SEARCH:CAFÉ", NOW.isoformat()))
    assert db.unblacklist_channel("xiaohongshu", "search:café")
    assert db.list_blacklisted_channels() == []
    assert not db.unblacklist_channel("xiaohongshu", "search:café")


@pytest.mark.parametrize("dry_run", [False, True])
def test_lock_returns_busy_before_accessing_database(settings, dry_run):
    settings.data.mkdir()
    with (settings.data / ".housekeeping.lock").open("ab") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert run(settings, dry_run=dry_run, moment=NOW) == {"busy": True}
    assert not (settings.data / "radar.db").exists()


def test_maintenance_runs_outside_write_transaction(db, settings, monkeypatch):
    _item(db, "vacuum", days=31)
    original = Database.connect
    statements = []

    @contextmanager
    def trace_connection(database):
        with original(database) as conn:
            conn.set_trace_callback(lambda sql: statements.append((sql, conn.in_transaction)))
            yield conn

    monkeypatch.setattr(Database, "connect", trace_connection)

    result = run(settings, vacuum=True, moment=NOW)

    assert result["vacuumed"] is True
    assert result["deleted_raw_items"] == 1
    assert ("BEGIN IMMEDIATE", False) in statements
    assert ("PRAGMA wal_checkpoint(TRUNCATE)", False) in statements
    assert ("PRAGMA optimize", False) in statements
    assert ("VACUUM", False) in statements


@pytest.mark.parametrize("has_thumbnail", [False, True], ids=["empty", "loose-thumbnail"])
def test_cli_outputs_a_preview_on_a_fresh_data_directory(settings, monkeypatch, capsys, has_thumbnail):
    thumbnail = settings.data / "media_cache" / "thumbs" / f"{MISSING_MEDIA_ID}_w480.jpeg"
    size = 0
    if has_thumbnail:
        thumbnail.parent.mkdir(parents=True)
        size = thumbnail.write_bytes(b"loose preview")
    monkeypatch.setenv("INFO_RADAR_DATA_DIR", str(settings.data))
    monkeypatch.setattr("sys.argv", ["housekeeping", "--dry-run", "--vacuum"])

    main()

    output = capsys.readouterr().out
    assert output.startswith('{\n  "dry_run": true,')
    preview = json.loads(output)
    assert preview["vacuumed"] is False
    assert (preview["deleted_media_assets"], preview["deleted_media_files"], preview["freed_bytes"]) == (
        0, int(has_thumbnail), size,
    )
    assert thumbnail.is_file() == has_thumbnail
    assert not (settings.data / "radar.db").exists()


def test_launchd_plist():
    plist = Path(__file__).resolve().parents[1] / "launchd" / "com.inforadar.housekeeping.plist"
    with plist.open("rb") as file:
        config = plistlib.load(file)

    assert config == {
        "Label": "com.inforadar.housekeeping",
        "WorkingDirectory": "/Users/YOUR_USER/info-radar",
        "ProgramArguments": ["/opt/homebrew/bin/uv", "run", "--no-sync", "python", "-m", "app.jobs.housekeeping"],
        "EnvironmentVariables": {"PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"},
        "StartCalendarInterval": [{"Hour": 3, "Minute": 5}],
        "StandardOutPath": "/Users/YOUR_USER/info-radar/logs/housekeeping.out.log",
        "StandardErrorPath": "/Users/YOUR_USER/info-radar/logs/housekeeping.err.log",
    }
