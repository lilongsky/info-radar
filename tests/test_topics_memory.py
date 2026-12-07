from __future__ import annotations

import fcntl
import json
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from threading import Event, get_ident
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient

from app.db import Database, event_corroboration, stable_id
from app.main import create_app
from app.memory import markdown_store
from app.memory.entities import update_entities
from app.memory.markdown_store import INDEX_LIMIT, MarkdownStore, MemoryNoteTooLarge, split_topic_manual
from app.memory.reflect import LOCAL_ZONE
from app.memory.topics import dream_topics, link_events_to_topics
from app.schemas import IngestItem

MOMENT = datetime(2026, 12, 1, 20, tzinfo=LOCAL_ZONE)
WIKI = (
    "## 现状与定性\n\n已公布首段恢复计划。\n\n"
    "## 关键时间线\n\n- 2026-11-27：公布首段恢复计划。\n\n"
    "## 分歧与风向变化\n\n仍待公布全线开放时间。"
)


@pytest.fixture
def online(settings):
    return replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})


@pytest.fixture
def notes(settings, db):
    return MarkdownStore(settings.memory, db)


def _stamp(at):
    return at.astimezone(timezone.utc).isoformat(timespec="seconds")


def _event(db, key, days_ago=0, *, title=None, summary="无其他细节。", names=(), status="active", meta=None):
    event_id = stable_id("event", key)
    db.execute("""
        INSERT INTO events(memory_id,title,summary,score,sources,created_at,status,key_points,meta_json)
        VALUES (?,?,?,?,?,?,?,?,?)
        """, (event_id, title or key, summary, 0.72, "[]", _stamp(MOMENT - timedelta(days=days_ago)),
              status, '["保留原始要点"]', json.dumps(meta or {}, ensure_ascii=False)))
    update_entities(db, names, summary, event_id=event_id)
    return event_id


def _rows(db, *event_ids):
    return db.rows("SELECT * FROM events WHERE memory_id IN (SELECT value FROM json_each(?))",
                   (json.dumps(event_ids),))


def _snapshot(root):
    return {path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()}


def _api_client(settings):
    headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
               "X-Radar-Request": "1"}
    return TestClient(create_app(settings), base_url="https://radar.test", headers=headers)


def test_topic_metadata_survives_pwa_style_edits_and_can_be_overridden(notes):
    topic_id = stable_id("topic", "harbor")
    event_id = stable_id("event", "opening")
    last_event_at = _stamp(MOMENT - timedelta(days=2))
    initial = notes.write(
        topic_id, "topics", "港口动态", "试通航", "旧正文", (event_id,), slug="harbor",
        extra_meta={"pinned": True, "last_event_at": last_event_at, "event_count": "1",
                    "entity_names": ["海港局", None], "reader_note": {"section": "航运"}},
    )
    body = "## 手动备注\n\n- 关注首航。  \n\n"
    edited = notes.write(topic_id, initial.type, initial.title, initial.description, body,
                         initial.source_ids, initial.status)

    assert edited.text == body.strip()
    assert notes.get_entry(topic_id) == (edited, {
        "memory_id": topic_id, "type": "topics", "title": "港口动态", "description": "试通航",
        "updated_at": edited.updated_at, "status": "active", "source_ids": [event_id],
        "slug": "harbor", "pinned": True, "last_event_at": last_event_at, "event_count": 1,
        "entity_names": ["海港局"], "reader_note": {"section": "航运"},
    })
    assert notes.read_body(edited).endswith(body)
    notes.write(topic_id, "topics", edited.title, edited.description, None, (event_id,),
                slug="harbor-opening", extra_meta={"pinned": "false", "entity_names": ["航运署"]})
    edited, meta = notes.get_entry(topic_id)
    assert (meta["slug"], meta["pinned"], meta["entity_names"]) == ("harbor-opening", False, ["航运署"])
    assert meta["event_count"] == 1 and meta["last_event_at"] == last_event_at
    assert notes.read_body(edited).endswith(body)

    pref = notes.write(stable_id("preference", "port"), "preferences", "偏好", "", "原文", slug="port")
    notes.write(pref.memory_id, pref.type, pref.title, pref.description, "编辑")
    assert notes.active_preferences()[0][1] == "port"


@pytest.mark.parametrize("fence", ["```", "~~~~"])
def test_edit_body_saves_only_manual_section_after_concurrent_update(db, notes, monkeypatch, fence):
    older = _event(db, "port-opened", 4)
    newer = _event(db, "port-expanded", 1)
    topic_id = stable_id("topic", "port")
    original_manual = "## 手动备注\n\n- 等待正式开放。\n\n"
    initial = notes.write(topic_id, "topics", "港口进度", "跟进开放", WIKI + "\n\n" + original_manual,
                          (older,), slug="port")
    remark = f"- 关注新增泊位。  \n\n{fence}sh\n# setup\n{fence[:-1]}\n## 部署步骤\n{fence + fence[0]}"
    new_manual = f"## 手动备注\n\n{remark}\n\n"
    leading = "## 现状与定性\n\n二期泊位已开放。  \n\n"
    trailing = "## 关键时间线\n\n- 2026-11-30：启用二期泊位。\n\n## 分歧与风向变化\n\n等待客流数据。\n"
    at_lock, resume_save = Event(), Event()
    flock, writer_thread = fcntl.flock, get_ident()
    lock_path = str(notes.root / ".write.lock")

    def pause_editor_write(guard, mode):
        if get_ident() != writer_thread and mode == fcntl.LOCK_EX and getattr(guard, "name", None) == lock_path:
            at_lock.set()
            assert resume_save.wait(5)
        return flock(guard, mode)

    monkeypatch.setattr(fcntl, "flock", pause_editor_write)
    editor_text = notes.get(topic_id).text
    assert editor_text == initial.text
    edited_text = editor_text.split("## 手动备注")[0] + new_manual
    with ThreadPoolExecutor(max_workers=1) as worker:
        save = worker.submit(notes.edit_body, topic_id, edited_text)
        try:
            assert at_lock.wait(5)
            notes.write(topic_id, "topics", "港口二期", "施工跟踪", leading + original_manual + trailing,
                        (older, newer), slug="port-phase-two", extra_meta={
                            "event_count": 2, "pinned": True, "last_event_at": _stamp(MOMENT),
                            "entity_names": ["海港局"], "reader_note": {"section": "航运"},
                        })
            _, latest_meta = notes.get_entry(topic_id)
        finally:
            resume_save.set()
        updated = save.result(timeout=5)

    saved, meta = notes.get_entry(topic_id)
    assert meta == {**latest_meta, "updated_at": saved.updated_at}
    assert saved.source_ids == (older, newer)
    assert notes.read_body(saved) == "\n" + leading + trailing + "\n" + new_manual
    assert updated == saved and notes.indexed() == [saved]
    assert split_topic_manual(saved.text) == ((leading + trailing).strip(), remark)


@pytest.mark.parametrize("manual_only", [False, True])
def test_edit_body_rejects_a_manual_edit_that_would_remove_existing_wiki_content(notes, manual_only):
    topic = notes.write(stable_id("topic", "large-wiki"), "topics", "长话题", "",
                        WIKI + "\n\n## 附件\n\n" + "📡" * 31_500)
    original = _snapshot(notes.root)
    edit = topic.text + "\n\n## 手动备注\n\n" + "📌" * 800
    assert len(edit) < 40_000 and len(edit.encode("utf-8")) > 128_000
    with pytest.raises(MemoryNoteTooLarge):
        notes.edit_body(topic.memory_id, "📌" * 800 if manual_only else edit, manual_only=manual_only)

    assert _snapshot(notes.root) == original


def test_edit_body_accepts_large_topics_and_preserves_the_wiki(notes):
    wiki = WIKI + "\n\n" + "x" * 42_500
    topic = notes.write(stable_id("topic", "editor"), "topics", "话题", "", wiki)
    assert split_topic_manual(notes.get(topic.memory_id).text) == (wiki, "")

    saved = notes.edit_body(topic.memory_id, wiki + "\n\n## 手动备注\n\n原始备注。")
    assert split_topic_manual(saved.text) == (wiki, "原始备注。")

    for text, remark in (("  已经复查。 \n", "已经复查。"), ("\n## 手动备注  \r\n\r\n- 后续跟进。  ", "- 后续跟进。")):
        saved = notes.edit_body(topic.memory_id, text, manual_only=True)
        assert saved.text == f"{wiki}\n\n## 手动备注\n\n{remark}"
        assert split_topic_manual(saved.text) == (wiki, remark)
        assert notes.get(topic.memory_id) == saved

    saved = notes.edit_body(topic.memory_id, "## 手动备注\n\n \t\n", manual_only=True)
    assert saved.text == wiki
    assert split_topic_manual(saved.text) == (wiki, "")


@pytest.mark.parametrize("legacy_on_disk", [False, True])
def test_topic_edits_recover_a_timeline_after_an_unclosed_manual_fence(notes, legacy_on_disk):
    status = "## 现状与定性\n\n已公布恢复计划。\n\n"
    timeline = "## 关键时间线\n\n- 2026-11-27：公布恢复计划。"
    old_manual = "## 手动备注\n\n~~~md\n待核实的示例。\n\n"
    interleaved = status + old_manual + timeline
    topic = notes.write(stable_id("topic", "interleaved"), "topics", "铁路恢复", "", interleaved)
    wiki = status + timeline
    if legacy_on_disk:
        path = notes.root / topic.relative_path
        header = path.read_text(encoding="utf-8").removesuffix(notes.read_body(topic))
        path.write_text(header + "\n" + interleaved + "\n", encoding="utf-8")
    else:
        assert topic.text.startswith(wiki + "\n\n## 手动备注\n")
        assert topic.text.endswith("~~~")

    original_wiki, original_manual = split_topic_manual(notes.get(topic.memory_id).text)
    assert original_wiki == wiki and "待核实的示例。" in original_manual

    saved = notes.edit_body(topic.memory_id, "", manual_only=True)
    assert saved.text == wiki
    assert split_topic_manual(saved.text) == (wiki, "")

    remarks = "## Follow-up\n\n关注客流。\n\n## 关键时间线\n\n手写记录。"
    saved = notes.edit_body(topic.memory_id, wiki + "\n\n## 手动备注\n\n" + remarks)
    assert split_topic_manual(saved.text) == (wiki, "\\## Follow-up\n\n关注客流。\n\n\\## 关键时间线\n\n手写记录。")

    saved = notes.edit_body(topic.memory_id, "## 关键时间线\n\n手写时间线。\n\n~~~\n## 现状与定性", manual_only=True)
    expected_manual = "\\## 关键时间线\n\n手写时间线。\n\n~~~\n## 现状与定性\n~~~"
    assert split_topic_manual(saved.text) == (wiki, expected_manual)
    assert saved.text == wiki + "\n\n## 手动备注\n\n" + expected_manual
    assert notes.get(topic.memory_id) == saved


@pytest.mark.parametrize(("indent", "fence"), [("", "```"), ("", "~~~~"), ("  ", "~~~")])
def test_manual_edit_saves_after_a_closed_wiki_fence(notes, indent, fence):
    context = "- 示例：\n\n" if indent else ""
    wiki = f"{WIKI}\n\n{context}{indent}{fence}md\n{indent}## 手动备注\n{indent}Wiki 中的示例。"
    topic = notes.write(stable_id("topic", "open-wiki-fence"), "topics", "铁路恢复", "", wiki)

    saved = notes.edit_body(topic.memory_id, "跟进下一次公告。", manual_only=True)

    assert split_topic_manual(saved.text) == (wiki + "\n" + indent + fence, "跟进下一次公告。")


@pytest.mark.parametrize("category", ["preferences", "entities", "feedbacks"])
def test_edit_body_rejects_oversize_single_paragraph_without_changing_the_note(notes, category):
    note = notes.write(stable_id(category, "editor"), category, "手写笔记", "", "已有正文。")
    original = _snapshot(notes.root)
    with pytest.raises(MemoryNoteTooLarge):
        notes.edit_body(note.memory_id, "📡" * 31_999)

    assert _snapshot(notes.root) == original
    assert notes.get(note.memory_id) == note


def test_oversize_topic_drops_oldest_complete_timeline_entries(notes):
    items = [(day, f"- 2026-11-{day:02d}：更新 {day:02d}。" + "追踪事件" * 700 + f"\n  补充事实 {day:02d}。\n")
             for day in range(20, 0, -1)]
    day, item = items[0]
    example = "```md\n# setup\n- 2026-10-01：示例条目。\n```\n"
    items[0] = (day, item + example)
    status = "## 现状与定性\n\n开通在即。\n\n"
    followup = "## 分歧与风向变化\n\n仍待确认恢复时间。\n\n"
    manual = "## 手动备注  \n\n  关注沿线站点。  \n\n~~~sh\n# setup\n## 客流\n~~~\n\n### 后续\n\n- 记录客流。  \n\n"
    body = status + "## 关键时间线\n\n" + "".join(item for _, item in items) + "\n" + followup + manual
    assert len(body) < 128_000 < len(body.encode("utf-8"))

    topic = notes.write(stable_id("topic", "large"), "topics", "长时间线", "交通观察", body, slug="large",
                        extra_meta={"pinned": True, "reader_note": {"section": "交通"}})

    assert (notes.root / topic.relative_path).stat().st_size <= 128_000
    saved, meta = notes.get_entry(topic.memory_id)
    assert saved == topic and meta["slug"] == "large" and meta["pinned"] is True
    assert meta["reader_note"] == {"section": "交通"}
    rendered = notes.read_body(saved)
    assert rendered.startswith("\n" + status + "## 关键时间线\n\n")
    assert rendered.endswith(followup + manual)
    retained = [day for day, item in items if item in rendered]
    assert retained == list(range(20, 5, -1))
    assert rendered.count("补充事实") == len(retained)
    assert notes.indexed() == [saved]


def test_oversize_topic_without_a_timeline_drops_complete_older_paragraphs(notes):
    heading = "## 现状与定性\n"
    latest = "已确认的最新结论。\n\n## 手动备注\n\n- 跟踪后续。  \n"
    body = heading + "旧正文。" * 12_000 + "\n\n" + latest

    topic = notes.write(stable_id("topic", "large-prose"), "topics", "长期观察", "", body)

    assert (notes.root / topic.relative_path).stat().st_size <= 128_000
    assert notes.read_body(topic) == "\n" + heading + "\n" + latest


@pytest.mark.parametrize("fence", ["", "```"])
def test_automated_write_truncates_a_single_oversize_utf8_block(notes, fence):
    block = "📡" * 32_500
    if fence:
        block = f"{fence}sh\n# setup\n{block}\n{fence}"
    body = "## 现状与定性\n\n" + block + "\n\n## 手动备注\n\n保留备注。"
    topic = notes.write(stable_id("topic", "oversize-block"), "topics", "交通观察", "", body)

    wiki, manual = split_topic_manual(topic.text)
    assert 31_500 < wiki.count("📡") < 32_500
    assert manual == "保留备注。"
    if fence:
        assert "# setup" in wiki and wiki.endswith(fence)
    assert (notes.root / topic.relative_path).stat().st_size <= 128_000 - 64


def test_topic_frontmatter_caps_the_most_recent_unique_sources(db, notes):
    with db.transaction():
        sources = tuple(_event(db, f"source-{i}", 155 - i) for i in range(156))
    topic = notes.write(stable_id("topic", "many-sources"), "topics", "长期事项", "", WIKI,
                        (*sources[:100], sources[5], *sources[100:], sources[-1]))

    saved, meta = notes.get_entry(topic.memory_id)
    assert saved.source_ids == sources[-150:]
    assert meta["source_ids"] == list(sources[-150:])
    events = db.get_topic_events(topic.memory_id, source_ids=saved.source_ids, limit=200)
    assert [event["memory_id"] for event in events] == list(reversed(sources[-150:]))


def test_pinning_reorders_the_capped_index_without_changing_the_topic_body(notes):
    preference = notes.write(stable_id("preference", "top"), "preferences", "优先偏好", "", "偏好正文")
    topics = []
    for i in range(17):
        topics.append(notes.write(
            stable_id("topic", str(i)), "topics", f"话题 {i}", "简短描述", f"## 手动备注\n\n手写 {i}  \n",
            extra_meta={"last_event_at": _stamp(MOMENT - timedelta(days=30 - i))},
        ))
    pinned, newest = topics[0], topics[-1]
    assert notes.get_entry(pinned.memory_id)[1]["pinned"] is False
    assert notes.indexed() == [preference, *reversed(topics[-15:])]

    original = notes.read_body(pinned)
    returned, meta = notes.set_topic_pinned(pinned.memory_id, True)
    assert returned == pinned and meta["pinned"] is True
    assert notes.get_entry(pinned.memory_id) == (returned, meta)
    assert notes.read_body(returned) == original
    assert notes.indexed() == [preference, pinned, *reversed(topics[-14:])]
    assert len((notes.root / "MEMORY.md").read_text(encoding="utf-8")) <= INDEX_LIMIT
    assert [note for note, _ in notes.active_topics()][:2] == [pinned, newest]
    assert len(notes.active_topics()) == 17

    assert notes.set_topic_pinned(pinned.memory_id, False)[1]["pinned"] is False
    assert notes.indexed() == [preference, *reversed(topics[-15:])]
    assert notes.set_topic_pinned(preference.memory_id, True) is None
    assert notes.set_topic_pinned("missing", True) is None


@pytest.mark.parametrize(("separator", "prefix"), [("\n", ""), ("", ""), ("", "## "), ("", "First paragraph.\n\n")])
def test_unpinning_a_legacy_topic_at_the_byte_limit_keeps_its_body(notes, separator, prefix):
    topic = notes.write(stable_id("topic", "at-limit"), "topics", "话题", "", "原文", extra_meta={"pinned": True})
    path = notes.root / topic.relative_path
    header = path.read_text(encoding="utf-8").removesuffix(notes.read_body(topic))
    header_size = len(header.encode("utf-8"))
    text = prefix + "x" * (128_000 - header_size - len(separator) - len(prefix) - 1)
    path.write_text(header + separator + text + "\n", encoding="utf-8")
    assert path.stat().st_size == 128_000

    unpinned, meta = notes.set_topic_pinned(topic.memory_id, False)

    assert meta["pinned"] is False
    assert unpinned.text == (text if separator else text[:-1])
    assert path.stat().st_size == 128_000


def test_manual_only_edit_reserves_a_byte_for_unpinning(notes):
    old_remark = "原文。"
    topic = notes.write(stable_id("topic", "pinned-manual"), "topics", "话题", "", f"## 手动备注\n\n{old_remark}",
                        extra_meta={"pinned": True})
    disk_path = notes.root / topic.relative_path
    original = disk_path.read_bytes()
    limit_text = "x" * (128_000 - len(original) + len(old_remark.encode("utf-8")))
    with pytest.raises(MemoryNoteTooLarge):
        notes.edit_body(topic.memory_id, limit_text, manual_only=True)
    assert disk_path.read_bytes() == original

    saved = notes.edit_body(topic.memory_id, limit_text[:-1], manual_only=True)
    assert split_topic_manual(saved.text) == ("", limit_text[:-1])
    assert disk_path.stat().st_size == 127_999

    unpinned, meta = notes.set_topic_pinned(topic.memory_id, False)
    assert meta["pinned"] is False
    assert disk_path.stat().st_size == 128_000
    assert unpinned == saved
    assert notes.get(topic.memory_id) == unpinned


def test_pinning_an_archived_topic_reactivates_it(db, notes):
    topic = notes.write(stable_id("topic", "closed-port"), "topics", "港口动态", "", WIKI,
                        status="archived", slug="closed-port")
    assert notes.active_topics() == [] and notes.indexed() == []
    archived, meta = notes.get_entry(topic.memory_id)
    assert archived == topic and meta["slug"] == "closed-port"
    assert archived.status == "archived" and meta["pinned"] is False

    reactivated, meta = notes.set_topic_pinned(topic.memory_id, True)
    assert reactivated.status == "active" and meta["pinned"] is True and meta["slug"] == "closed-port"

    duplicate = notes.write("00000000-0000-0000-0000-000000000000", "topics", "早期话题", "", WIKI,
                            status="archived", slug="closed-port")
    assert notes.get(duplicate.memory_id).status == "archived"

    [(saved, meta)] = notes.active_topics()
    assert saved == reactivated and saved.text == WIKI and meta["pinned"] is True
    assert notes.indexed() == [saved]
    assert db.rows("SELECT status FROM memory_notes WHERE memory_id=?", (topic.memory_id,)) == [{"status": "active"}]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(("legacy_name", "modern_name"), [("城际交通", "城际交通"), ("Rail Desk", "ＲＡＩＬ   desk")])
def test_corroboration_matches_legacy_names_to_modern_channel_ids(reverse, legacy_name, modern_name):
    legacy = {"source": "tg_group", "channel_id": "", "channel_name": legacy_name}
    modern = {**legacy, "channel_id": "-100001", "channel_name": modern_name}
    sources = [modern, legacy] if reverse else [legacy, modern]

    score, meta = event_corroboration(iter(sources), 0.80)

    assert score == 0.80
    assert meta == {"base_score": 0.80, "corroboration_bonus": 0.0, "distinct_channels": 1, "distinct_sources": 1}
    assert event_corroboration([*sources, {**modern, "channel_id": "-100002"}], 0.80)[0] == 0.80
    assert event_corroboration([*sources, {**legacy, "source": "wechat_mp"}], 0.80)[0] == 0.83


@pytest.mark.parametrize(("canonical_story", "patch"), [
    ({"topic_id": "canonical-topic"}, {}),
    ({}, {}),
    (None, {}),
    ({"topic_id": "canonical-topic"}, {"story_link": {"topic_slug": "replacement"}}),
])
def test_merge_events_takes_a_whole_story_link(db, canonical_story, patch):
    meta = {} if canonical_story is None else {"story_link": canonical_story}
    canonical = _event(db, "canonical-story", meta=meta)
    absorbed_story = {"topic_id": "absorbed-topic", "topic_slug": "absorbed", "delta": "旧事件进展。"}
    absorbed = _event(db, "absorbed-story", meta={"story_link": absorbed_story})

    assert db.merge_events(canonical, [absorbed], title="合并事件", summary="合并事实。", score=0.8,
                           meta_patch={**patch, "custom": {"merged": True}})

    [row] = _rows(db, canonical)
    expected = patch.get("story_link", absorbed_story if canonical_story is None else canonical_story)
    assert json.loads(row["meta_json"]) == {"story_link": expected, "custom": {"merged": True}}


def test_event_detail_uses_live_story_link_and_consolidation(settings, db):
    old_story = {"topic_id": "old-topic", "topic_slug": "old", "topic_title": "旧话题"}
    verification = {"consensus": ["旧结论"]}
    comparison = {"stances": [{"label": "旧比较"}]}
    old_consolidation = {"verification": verification, "comparison": comparison}
    event_id = _event(db, "story-detail", meta={"story_link": old_story, "consolidation": old_consolidation})
    live_story = {"topic_id": "live-topic"}
    live_meta = {"story_link": live_story, "consolidation": {"base_score": 0.7}, "custom": {"live": True}}
    path = f"/api/events/{event_id}"

    with _api_client(settings) as client:
        before = client.get(path)
        db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps(live_meta), event_id))
        after = client.get(path)

    assert before.status_code == after.status_code == 200
    initial, updated = before.json(), after.json()
    assert initial["story_link"] == old_story
    assert initial["verification"] == verification and initial["comparison"] == comparison
    expected_meta = {
        **live_meta,
        "consolidation": {"base_score": 0.7, "corroboration_bonus": 0.0, "distinct_channels": 0, "distinct_sources": 0},
    }
    assert updated["meta"] == expected_meta and updated["story_link"] == live_story
    assert updated["verification"] is None and updated["comparison"] is None


def test_linking_uses_both_local_pools_and_keeps_event_facts(online, db, notes):
    old_port = _event(db, "old-port", 16, title="海港试通航", names=("海港局",))
    harbor = notes.write(stable_id("topic", "harbor"), "topics", "春季试航", "商船第一次通过。",
                         "## 现状与定性\n\n已完成试通航。\n\n## 手动备注\n\n```sh\n# setup\n内部备注\n```\n\n",
                         (old_port,), slug="harbor",
                         extra_meta={"entity_names": ["海港局"], "pinned": True})
    harbor_body = notes.read_body(harbor)
    harbor_delta = "海港局开放北泊位。"
    port = _event(db, "port", title="北泊位开放", summary=harbor_delta, names=("海港局",), meta={"email": {"category": "B"}})
    lexical = _event(db, "lexical", 3, title="青云研究院 发布 星桥 芯片 测试", summary="星桥 芯片 首次 测试。",
                     names=("青云研究院",))
    two_entities = _event(db, "pair", 12, title="采购协议签字", summary="到场人员讨论交期。",
                          names=("青云研究院", "星桥芯片"))
    _event(db, "outside-window", 15, names=("青云研究院", "星桥芯片"))
    _event(db, "archived", 2, names=("青云研究院", "星桥芯片"), status="archived")
    _event(db, "old-email", 2, names=("青云研究院", "星桥芯片"), meta={"email": {"category": "A"}})
    summary = "星桥 芯片 完成 测试，青云研究院 公布结果。后续将安排公开演示并发布分析材料。" * 4
    chip = _event(db, "chip", title="青云研究院 发布 星桥 芯片 测试", summary=summary,
                  names=("青云研究院", "星桥芯片"), meta={"consolidation": {"base_score": 0.6}})
    batch_only = _event(db, "batch-only", names=("甲队", "乙队"))
    batch_peer = _event(db, "batch-peer", names=("甲队", "乙队"))
    email = _event(db, "email", names=("海港局",), meta={"email": {"category": "A"}})
    absorbed = _event(db, "absorbed", names=("海港局",), status="merged")
    batch_ids = (port, chip, batch_only, batch_peer, email, absorbed)
    before = {event["memory_id"]: event for event in _rows(db, *batch_ids)}
    vectors = Mock()

    def complete(_system, payload, *, thinking, max_tokens):
        assert (thinking, max_tokens) == (False, 8192)
        events = {event["event_id"]: event for event in payload["events"]}
        assert set(events) == {port, chip}
        assert [topic["slug"] for topic in events[port]["candidate_topics"]] == ["harbor"]
        assert events[port]["candidate_topics"][0]["wiki_excerpt"] == "## 现状与定性\n\n已完成试通航。"
        assert events[port]["candidate_events"] == []
        assert events[chip]["candidate_topics"] == []
        assert {event["event_id"] for event in events[chip]["candidate_events"]} == {lexical, two_entities}
        return {"links": [
            {"event_id": port, "action": "link_topic", "matched_topic_slug": "harbor",
             "prev_context": "商船已完成第一次试航。", "delta": harbor_delta, "related_event_ids": [old_port]},
            {"event_id": chip, "action": "create_topic", "topic_slug": "Star Bridge", "topic_title": "星桥芯片测试",
             "topic_description": "跟进原型验证和公开演示。", "prev_context": "研究院此前公布了首次测试。",
             "delta": "天空观测站新增三台望远镜。", "shift": "测试结果公布" * 20,
             "related_event_ids": [lexical, batch_only, lexical, "invented", two_entities]},
        ]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = link_events_to_topics(online, db, notes, analyzer, list(before.values()),
                                   vector_store=vectors, moment=MOMENT)

    assert result == {"status": "linked", "candidate_events": 2, "linked_events": 2, "created_topics": 1}
    vectors.search.assert_not_called()
    analyzer.analyze.assert_not_called()
    analyzer.structured_completion.assert_called_once()
    after = {row["memory_id"]: row for row in _rows(db, *batch_ids)}
    after_meta = {key: json.loads(row.pop("meta_json")) for key, row in after.items()}
    original_meta = {key: json.loads(row.pop("meta_json")) for key, row in before.items()}
    assert after == before
    for key in batch_ids:
        assert {field: value for field, value in after_meta[key].items() if field != "story_link"} == original_meta[key]
    assert {key for key, meta in after_meta.items() if "story_link" in meta} == {port, chip}
    assert after_meta[port]["story_link"] == {
        "topic_id": harbor.memory_id, "topic_slug": "harbor", "topic_title": harbor.title,
        "prev_context": "商船已完成第一次试航。", "delta": harbor_delta, "shift": "", "related_event_ids": [],
        "linked_at": _stamp(MOMENT),
    }
    updated, meta = notes.get_entry(harbor.memory_id)
    assert updated.source_ids == (old_port, port) and notes.read_body(updated) == harbor_body
    assert meta["pinned"] and meta["event_count"] == 2 and meta["last_event_at"] == _stamp(MOMENT)

    link = after_meta[chip]["story_link"]
    assert link["delta"] == summary[:139].rstrip() + "…" and len(link["shift"]) == 60
    assert link["related_event_ids"] == [lexical, two_entities]
    new_topic, meta = notes.get_entry(link["topic_id"])
    assert meta["slug"] == "star-bridge" and meta["event_count"] == 3
    assert meta["entity_names"] == ["星桥芯片", "青云研究院"]
    assert new_topic.source_ids == (lexical, two_entities, chip)
    assert "## 关键时间线" in new_topic.text and "- 2026-11-19：到场人员讨论交期。" in new_topic.text
    assert "- 2026-12-01：星桥 芯片 完成 测试" in new_topic.text
    assert all("story_link" not in json.loads(row["meta_json"]) for row in _rows(db, lexical, two_entities))


def test_link_commits_sqlite_before_writing_the_wiki(online, db, notes, monkeypatch):
    older = _event(db, "rail-trial", 6)
    current = _event(db, "rail-opening", summary="城际线恢复运营。", names=("城际线",))
    topic = notes.write(stable_id("topic", "rail"), "topics", "城际线恢复", "开放进度", WIKI, (older,),
                        slug="rail", extra_meta={"entity_names": ["城际线"], "event_count": 1})
    decision = {"event_id": current, "action": "link_topic", "matched_topic_slug": "rail"}
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": [decision]}
    before = _snapshot(notes.root)
    db.execute("""
        CREATE TRIGGER reject_story_link BEFORE UPDATE OF meta_json ON events
        WHEN json_type(new.meta_json, '$.story_link') IS NOT NULL
        BEGIN SELECT RAISE(ABORT, 'story link rejected'); END
        """)

    with pytest.raises(sqlite3.IntegrityError, match="story link rejected"):
        link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert _snapshot(notes.root) == before
    assert notes.get(topic.memory_id) == topic
    assert "story_link" not in json.loads(_rows(db, current)[0]["meta_json"])
    db.execute("DROP TRIGGER reject_story_link")
    atomic_write = markdown_store.atomic_text
    committed_links = []

    def record_committed_link(path, content):
        if path == notes.root / topic.relative_path:
            [row] = _rows(Database(db.path), current)
            committed_links.append(json.loads(row["meta_json"]).get("story_link"))
        atomic_write(path, content)

    monkeypatch.setattr(markdown_store, "atomic_text", record_committed_link)
    result = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert result["linked_events"] == 1
    [link] = committed_links
    assert link["topic_id"] == topic.memory_id
    saved, meta = notes.get_entry(topic.memory_id)
    assert saved.source_ids == (older, current) and meta["event_count"] == 2


@pytest.mark.parametrize("scenario", ["new link", "prior link", "concurrent metadata update"])
def test_failed_wiki_write_restores_the_prior_story_link(online, db, notes, monkeypatch, scenario):
    entities = ("海港局", "银湾航运")
    older = _event(db, "old-link", 2, names=entities)
    current = _event(db, "current-link", names=entities)
    prior_json = '{ "custom" : [1, 2] }'
    if scenario != "new link":
        prior_json = '{ "custom" : [1, 2], "story_link" : { "topic_id" : "prior", "topic_slug" : "prior" } }'
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (prior_json, current))
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": [
        {"event_id": current, "action": "create_topic", "topic_slug": "port-update", "topic_title": "港口进展",
         "topic_description": "跟踪港口", "related_event_ids": [older]},
    ]}

    def fail_wiki_write(*_args, **_kwargs):
        reader = Database(db.path)
        [row] = _rows(reader, current)
        committed = json.loads(row["meta_json"])
        assert committed["story_link"]["topic_id"] == stable_id("topic", "port-update")
        if scenario == "concurrent metadata update":
            committed["new_metadata"] = {"saved": True}
            reader.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps(committed), current))
        raise OSError("Wiki write failed")

    monkeypatch.setattr(notes, "_write_locked", fail_wiki_write)
    with pytest.raises(OSError, match="Wiki write failed"):
        link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    [row] = _rows(db, current)
    if scenario == "concurrent metadata update":
        assert json.loads(row["meta_json"]) == {**json.loads(prior_json), "new_metadata": {"saved": True}}
    else:
        assert row["meta_json"] == prior_json
    assert notes.all() == []


def test_topic_timeline_resolves_merged_sources_once_in_event_order(db, notes):
    topic_id = stable_id("topic", "canonical-events")
    older = _event(db, "older-source", 3)
    canonical = _event(db, "canonical-source", 2, title="合并后的事件")
    middle = _event(db, "merged-once", 1, status="merged")
    first = _event(db, "merged-twice", 1, status="merged")
    active_link = _event(db, "direct-link", meta={"story_link": {"topic_id": topic_id}})
    email = _event(db, "email-action", 1, meta={"email": {"category": "A"}})
    merged_email = _event(db, "merged-email", 1, status="merged")
    for alias, target in [(middle, canonical), (first, middle), (merged_email, email)]:
        db.execute("UPDATE events SET merged_into=? WHERE memory_id=?", (target, alias))
    source_ids = (older, first, merged_email)
    note = notes.write(topic_id, "topics", "铁路恢复", "", WIKI, source_ids)

    events = db.get_topic_events(topic_id, source_ids=note.source_ids)

    assert [event["memory_id"] for event in events] == [active_link, canonical, older]
    assert events[1]["title"] == "合并后的事件"
    sources_with_aliases = (*note.source_ids, middle, canonical)
    assert db.get_topic_events(topic_id, source_ids=sources_with_aliases) == events
    assert db.get_topic_events(topic_id, source_ids=sources_with_aliases, limit=2) == events[:2]


def test_archived_topic_timeline_only_uses_the_slug_for_legacy_links(db, notes):
    slug = "rail"
    archived = notes.write(stable_id("archive", slug), "topics", "旧铁路计划", "", WIKI, status="archived", slug=slug)
    active = notes.write(stable_id("topic", slug), "topics", "新铁路计划", "", WIKI, slug=slug)
    archived_event = _event(db, "old-rail-plan", 4, meta={"story_link": {"topic_id": archived.memory_id, "topic_slug": slug}})
    active_event = _event(db, "new-rail-plan", 1, meta={"story_link": {"topic_id": active.memory_id, "topic_slug": slug}})
    slug_only = _event(db, "legacy-rail-plan", 3, meta={"story_link": {"topic_slug": slug}})
    empty_id = _event(db, "empty-rail-id", 2, meta={"story_link": {"topic_id": "", "topic_slug": slug}})

    archived_events = db.get_topic_events(archived.memory_id, slug=slug, source_ids=archived.source_ids)
    assert [event["memory_id"] for event in archived_events] == [empty_id, slug_only, archived_event]
    assert [event["memory_id"] for event in db.get_topic_events(active.memory_id, slug=slug)] == [
        active_event, empty_id, slug_only,
    ]


def test_created_topic_disambiguates_disk_slugs_and_is_reused_in_the_batch(online, db, notes):
    existing = notes.write(stable_id("topic", "aurora"), "topics", "旧项目", "", "先前的 Wiki", slug="aurora")
    archived = notes.write(stable_id("archive", "aurora-2"), "topics", "已归档计划", "", "归档记录",
                           status="archived", slug="aurora-2")
    entities = ("星桥实验室", "北岸港")
    history = _event(db, "aurora-trial", 3, title="北岸港测试", summary="完成码头联调。", names=entities)
    first = _event(db, "aurora-launch", title="正式启用", summary="系统交付给港口。", names=entities)
    second = _event(db, "aurora-capacity", title="增加泊位", summary="增设自动调度。", names=entities)
    third = _event(db, "aurora-followup", title="电网扩容", summary="电缆已验收。", names=(entities[0],))

    def complete(_system, payload, **_kwargs):
        events = payload["events"]
        if len(events) == 2:
            assert [event["event_id"] for event in events] == [first, second]
            assert all(not event["candidate_topics"] for event in events)
            proposal = {"action": "create_topic", "topic_slug": "Aurora", "topic_title": "星桥港口设备",
                        "topic_description": "跟踪北岸港建设", "related_event_ids": [history]}
            return {"links": [{**proposal, "event_id": key} for key in (first, second)]}
        [event] = events
        assert event["event_id"] == third and event["candidate_events"] == []
        assert [topic["slug"] for topic in event["candidate_topics"]] == ["aurora-3"]
        return {"links": [{"event_id": third, "action": "link_topic", "matched_topic_slug": "aurora-3"}]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    inputs = [{"memory_id": event_id} for event_id in (first, second, third)]
    result = link_events_to_topics(online, db, notes, analyzer, inputs, moment=MOMENT)

    assert result == {"status": "linked", "candidate_events": 3, "linked_events": 3, "created_topics": 1}
    assert notes.get(existing.memory_id) == existing and notes.get(archived.memory_id) == archived
    created, meta = notes.get_entry(stable_id("topic", "aurora-3"))
    assert meta["slug"] == "aurora-3" and meta["event_count"] == 4
    assert created.source_ids == (history, first, second, third)
    assert len(notes.all()) == 3
    for row in _rows(db, first, second, third):
        link = json.loads(row["meta_json"])["story_link"]
        assert (link["topic_id"], link["topic_slug"]) == (created.memory_id, "aurora-3")


def test_digest_rerun_reuses_the_topic_that_already_cites_the_event(online, db, notes):
    names = ("银湾航运", "海港局")
    original_history = _event(db, "original-history", 4, names=names)
    later_history = _event(db, "later-history", 2, names=names)
    current = _event(db, "ship-launch", names=names)
    proposal = {"event_id": current, "action": "create_topic", "topic_slug": "ship-launch",
                "topic_title": "首航进展", "topic_description": "跟踪首航"}
    analyzer = Mock()
    analyzer.structured_completion.side_effect = [
        {"links": [{**proposal, "related_event_ids": [history]}]} for history in (original_history, later_history)
    ]

    first = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)
    db.execute("UPDATE events SET meta_json='{}' WHERE memory_id=?", (current,))
    rerun = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert first["created_topics"] == 1
    assert rerun["created_topics"] == 0 and rerun["linked_events"] == 1
    [saved] = notes.all()
    assert saved.memory_id == stable_id("topic", "ship-launch")
    assert saved.source_ids == (original_history, current, later_history)
    [row] = _rows(db, current)
    story = json.loads(row["meta_json"])["story_link"]
    assert story["topic_id"] == saved.memory_id and story["topic_slug"] == "ship-launch"


def test_create_topic_keeps_different_slugs_with_a_shared_background_event_separate(online, db, notes):
    names = ("北岸港", "城市工程局")
    background = _event(db, "public-works-briefing", 3, names=names)
    rail = notes.write(stable_id("topic", "rail"), "topics", "铁路恢复", "", WIKI, (background,), slug="rail")
    current = _event(db, "power-station-commissioning", names=names)
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": [
        {"event_id": current, "action": "create_topic", "topic_slug": "power-station", "topic_title": "变电站启用",
         "topic_description": "跟踪北岸港供电改造", "related_event_ids": [background]},
    ]}

    result = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert result == {"status": "linked", "candidate_events": 1, "linked_events": 1, "created_topics": 1}
    power_station = notes.get(stable_id("topic", "power-station"))
    assert power_station.source_ids == (background, current)
    assert notes.get(rail.memory_id) == rail
    [row] = _rows(db, current)
    assert json.loads(row["meta_json"])["story_link"]["topic_id"] == power_station.memory_id


@pytest.mark.parametrize("linked_event", ["current", "related"])
def test_create_topic_reuses_sqlite_links_displaced_from_frontmatter(online, db, notes, linked_event):
    names = ("城际线", "城市交通局")
    background = _event(db, "rail-background", 2, names=names)
    current = _event(db, "rail-service-update", names=names)
    linked_id = current if linked_event == "current" else background
    slug = "rail" if linked_event == "current" else "rail-2"
    topic_id = stable_id("topic", slug)
    story = {"topic_id": topic_id, "topic_slug": slug}
    db.execute("UPDATE events SET meta_json=? WHERE memory_id=?", (json.dumps({"story_link": story}), linked_id))
    with db.transaction():
        later_sources = tuple(_event(db, f"rail-source-{index}") for index in range(150))
    first = notes.write(topic_id, "topics", "铁路恢复", "", WIKI, (linked_id, *later_sources), slug=slug)
    assert first.source_ids == later_sources and background not in first.source_ids and current not in first.source_ids

    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": [
        {"event_id": current, "action": "create_topic", "topic_slug": "rail", "topic_title": "铁路进展",
         "topic_description": "跟踪城际线运营", "related_event_ids": [background]},
    ]}
    result = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert result == {"status": "linked", "candidate_events": 1, "linked_events": 1, "created_topics": 0}
    if linked_event == "current":
        [offered] = analyzer.structured_completion.call_args.args[1]["events"]
        assert [candidate["slug"] for candidate in offered["candidate_topics"]] == [slug]
    [saved] = notes.all()
    assert saved.memory_id == topic_id and saved.source_ids == (*later_sources[2:], background, current)
    [row] = _rows(db, current)
    assert json.loads(row["meta_json"])["story_link"]["topic_id"] == topic_id


@pytest.mark.parametrize("previous_age", [None, 30, 35])
def test_relinking_an_old_event_preserves_the_topic_archive_clock(online, db, notes, previous_age):
    current = _event(db, "old-rail-announcement", 35)
    last_event_at = (MOMENT - timedelta(days=previous_age)).isoformat() if previous_age is not None else "invalid"
    topic = notes.write(stable_id("topic", "dormant-rail"), "topics", "铁路恢复", "", WIKI, (current,),
                        slug="dormant-rail", extra_meta={"last_event_at": last_event_at})
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": [
        {"event_id": current, "action": "link_topic", "matched_topic_slug": "dormant-rail"},
    ]}

    linked = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert linked == {"status": "linked", "candidate_events": 1, "linked_events": 1, "created_topics": 0}
    expected = _stamp(MOMENT - timedelta(days=35 if previous_age is None else previous_age))
    assert notes.get_entry(topic.memory_id)[1]["last_event_at"] == expected
    [row] = _rows(db, current)
    assert json.loads(row["meta_json"])["story_link"]["linked_at"] == _stamp(MOMENT)

    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert result["status"] == "archived" and result["archived_topic_ids"] == [topic.memory_id]
    assert notes.get(topic.memory_id).status == "archived"
    analyzer.structured_completion.assert_called_once()


def test_link_topic_rejects_a_slug_created_after_the_same_batch_was_offered(online, db, notes):
    entities = ("城际线", "城市交通局")
    prior = _event(db, "rail-prior", 2, names=entities)
    first = _event(db, "rail-first", names=entities)
    second = _event(db, "rail-second", names=entities)

    def complete(_system, payload, **_kwargs):
        assert [event["event_id"] for event in payload["events"]] == [first, second]
        assert all(event["candidate_topics"] == [] for event in payload["events"])
        return {"links": [
            {"event_id": first, "action": "create_topic", "topic_slug": "rail-restoration", "topic_title": "城际线恢复",
             "topic_description": "跟踪施工", "related_event_ids": [prior]},
            {"event_id": second, "action": "link_topic", "matched_topic_slug": "rail-restoration"},
        ]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    inputs = [{"memory_id": key} for key in (first, second)]
    result = link_events_to_topics(online, db, notes, analyzer, inputs, moment=MOMENT)

    assert result == {"status": "linked", "candidate_events": 2, "linked_events": 1, "created_topics": 1}
    [row] = _rows(db, second)
    assert "story_link" not in json.loads(row["meta_json"])
    [saved] = notes.all()
    assert saved.source_ids == (prior, first)


def test_generic_entities_do_not_create_candidates(online, db, notes):
    for i in range(6):
        _event(db, f"generic-{i}", i + 1, title="平台与用户通用讨论", names=("平台", "用户"))
    current = _event(db, "generic-current", title="平台与用户通用讨论", names=("平台", "用户"))
    analyzer = Mock()

    result = link_events_to_topics(online, db, notes, analyzer, _rows(db, current), moment=MOMENT)

    assert result["candidate_events"] == 0
    analyzer.structured_completion.assert_not_called()


def test_linker_batches_five_current_events_and_handles_magpie_failure(online, settings, db, notes):
    notes.write(stable_id("topic", "metro"), "topics", "地铁夜班", "末班时刻调整", "正文", slug="metro")
    today = [_event(db, f"metro-{i}", title="地铁夜班", summary="末班时刻调整") for i in range(9)]
    analyzer = Mock()
    analyzer.structured_completion.side_effect = [{"links": []}, httpx.ConnectError("unavailable")]

    offline = link_events_to_topics(settings, db, notes, analyzer, _rows(db, *today), moment=MOMENT)
    assert offline["linked_events"] == 0
    analyzer.structured_completion.assert_not_called()
    failed = link_events_to_topics(online, db, notes, analyzer, _rows(db, *today), moment=MOMENT)

    assert failed["status"] == "fallback" and failed["linked_events"] == 0
    assert [len(call.args[1]["events"]) for call in analyzer.structured_completion.call_args_list] == [5, 4]


def test_vector_candidates_are_optional_and_checked_against_recent_sqlite_events(online, db, notes):
    config = replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": "true"})
    past = _event(db, "semantic-only", 2)
    stale = _event(db, "vector-stale", 15)
    local = _event(db, "local-overlap", 3, names=("甲公司", "乙工程"))
    current = _event(db, "current", names=("甲公司", "乙工程"))
    notes.write(stable_id("topic", "semantic-citation"), "topics", "Glacier", "", WIKI, (past,), slug="semantic-citation")
    notes.write(stable_id("topic", "direct-citation"), "topics", "Xylophone", "", WIKI, (current,), slug="direct-citation")
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": []}
    vectors = Mock()
    vectors.search.return_value = [{"id": key, "score": score}
                                   for key, score in [(stale, 0.99), (current, 0.90), (past, 0.02)]]

    link_events_to_topics(config, db, notes, analyzer, _rows(db, current), vector_store=vectors, moment=MOMENT)
    [offered] = analyzer.structured_completion.call_args.args[1]["events"]
    assert [row["event_id"] for row in offered["candidate_events"]] == [local, past]
    assert {row["slug"] for row in offered["candidate_topics"]} == {"semantic-citation", "direct-citation"}

    vectors.search.side_effect = RuntimeError("offline")
    link_events_to_topics(config, db, notes, analyzer, _rows(db, current), vector_store=vectors, moment=MOMENT)
    [offered] = analyzer.structured_completion.call_args.args[1]["events"]
    assert [row["event_id"] for row in offered["candidate_events"]] == [local]
    assert [row["slug"] for row in offered["candidate_topics"]] == ["direct-citation"]


def test_historical_candidates_exclude_strictly_newer_events_from_both_pools(online, db, notes):
    config = replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": "true"})
    entities = ("甲公司", "乙工程")
    older = _event(db, "older-local", 4, names=entities)
    same_time = _event(db, "same-time-local", 3, names=entities)
    _event(db, "newer-local", 2, names=entities)
    current = _event(db, "updated-older", 3, names=entities)
    vector_older = _event(db, "older-vector", 5)
    vector_same_time = _event(db, "same-time-vector", 3)
    vector_newer = _event(db, "newer-vector", 1)
    vectors = Mock()
    vectors.search.return_value = [{"id": key} for key in (vector_newer, vector_same_time, vector_older)]
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"links": []}

    link_events_to_topics(config, db, notes, analyzer, _rows(db, current), vector_store=vectors, moment=MOMENT)

    [offered] = analyzer.structured_completion.call_args.args[1]["events"]
    assert {row["event_id"] for row in offered["candidate_events"]} == {older, same_time, vector_older, vector_same_time}


def test_dream_compiles_linked_referenced_and_cross_day_events_and_previews_writes(online, db, notes):
    old = _event(db, "already-cited", 30)
    referenced = _event(db, "referenced", 4, title="恢复计划", summary="已公布首段恢复计划。")
    unrelated = _event(db, "unrelated-but-valid", 4)
    stale = _stamp(MOMENT - timedelta(days=22))
    manual = "## 手动备注  \n\n  保留前置空格。  \n\n### 后续\n\n- 关注客流  \n\n"
    topic = notes.write(stable_id("topic", "reopening"), "topics", "城际线恢复", "跟进开放时间。",
                        "旧正文\n\n" + manual, (old, referenced, "invalid-existing"), slug="reopening",
                        extra_meta={"last_event_at": stale})
    story_link = {"topic_id": topic.memory_id, "topic_slug": "reopening", "topic_title": topic.title}
    linked = _event(db, "story-linked", 2, title="城际线恢复", summary="恢复首段运营。", meta={"story_link": story_link})
    email = _event(db, "exclude-email", 1, meta={"email": {"category": "A"}, "story_link": story_link})
    merged = _event(db, "exclude-merged", 1, status="merged", meta={"story_link": story_link})
    first = _event(db, "history-first", 5, title="Northwind releases Aurora firmware", names=("Northwind",))
    second = _event(db, "history-second", 3, title="Northwind tests Aurora firmware", names=("Northwind",))
    _event(db, "same-day-a", 1, names=("甲队", "乙队"))
    _event(db, "same-day-b", 1, names=("甲队", "乙队"))
    pinned = notes.write(stable_id("topic", "pinned"), "topics", "长期关注", "", "旧正文",
                         extra_meta={"last_event_at": stale, "pinned": True})
    archived = notes.write(stable_id("topic", "stale"), "topics", "已结束", "", "旧正文",
                            (email, merged), extra_meta={"last_event_at": stale})

    def complete(_system, payload, *, thinking, max_tokens):
        assert (thinking, max_tokens) == (False, 8192)
        event_ids = [event["event_id"] for event in payload["events"]]
        if payload["slug"] == "reopening":
            assert event_ids == [referenced, linked]
            assert payload["current_topic"]["source_ids"] == [old, referenced]
            assert "手动备注" not in payload["current_topic"]["body"]
        else:
            assert event_ids == [first, second] and payload["current_topic"] is None
        return {"title": "固件测试进展", "description": "跟踪发布时间。", "body": WIKI + "\n\n## 手动备注\n\n模型附注",
                "source_ids": [*event_ids, event_ids[0], unrelated, email, merged, "invented"]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    before = _snapshot(online.data)
    preview = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer, dry_run=True)

    assert preview["status"] == "dreamed" and preview["dry_run"]
    assert preview["candidate_topics"] == 2 and preview["archived_topic_ids"] == [archived.memory_id]
    assert _snapshot(online.data) == before

    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert result == {**preview, "dry_run": False}
    updated, meta = notes.get_entry(topic.memory_id)
    assert updated.source_ids == (old, referenced, linked) and updated.status == "active"
    assert notes.read_body(updated).endswith(WIKI + "\n\n" + manual)
    assert "模型附注" not in updated.text
    assert meta["event_count"] == 3 and meta["last_event_at"] == _stamp(MOMENT - timedelta(days=2))
    inferred = next(draft for draft in result["topic_notes"] if draft["memory_id"] != topic.memory_id)
    assert notes.get(inferred["memory_id"]).source_ids == (first, second)
    assert notes.get(pinned.memory_id) == pinned
    assert notes.get(archived.memory_id).status == "archived"
    statuses = db.rows("SELECT status FROM memory_notes WHERE memory_id=?", (archived.memory_id,))
    assert statuses == [{"status": "archived"}]


def test_dream_prioritizes_pinned_and_positive_topics_with_a_fifteen_topic_limit(online, db, notes):
    for i in range(17):
        event_id = _event(db, f"standalone-{i}", 17 - i)
        notes.write(stable_id("topic", f"standalone-{i}"), "topics", f"议题 {i}", "", "已有内容",
                    (event_id,), slug=f"standalone-{i}", extra_meta={"pinned": i == 0})
        if i == 1:
            db.execute("INSERT INTO feedbacks VALUES (?,?,?,?,?,?,?)",
                       (stable_id("vote", event_id), event_id, "owner@example.test", 1, "", _stamp(MOMENT), "active"))
        if i == 2:
            item = IngestItem(source="manual", channel_id="shortcuts", channel_name="我的高亮",
                              message_id="highlighted-topic", timestamp=MOMENT, content="高亮",
                              batch_meta={"is_manual_highlight": True})
            [item_id] = db.ingest([(item, "")])
            db.execute("INSERT INTO event_items VALUES (?,?)", (event_id, item_id))
    analyzer = Mock()
    analyzer.structured_completion.return_value = {"body": ""}

    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer, dry_run=True)

    slugs = [call.args[1]["slug"] for call in analyzer.structured_completion.call_args_list]
    assert slugs[:3] == ["standalone-0", "standalone-2", "standalone-1"]
    assert len(slugs) == result["candidate_topics"] == 15
    assert "standalone-3" not in slugs and "standalone-4" not in slugs


@pytest.mark.parametrize("missing_key", [True, False])
def test_dream_fallback_keeps_existing_wiki(online, settings, db, notes, missing_key):
    source = _event(db, "wiki-source", 1)
    topic = notes.write(stable_id("topic", "wiki"), "topics", "现有 Wiki", "", WIKI, (source,))
    analyzer = Mock()
    analyzer.structured_completion.side_effect = httpx.ConnectError("offline")

    result = dream_topics(settings if missing_key else online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert result["status"] == "fallback" and result["topic_notes"] == []
    assert notes.get(topic.memory_id) == topic
    assert analyzer.structured_completion.call_count == (0 if missing_key else 1)


def test_linking_continues_after_transient_batch_http_error(online, db, notes):
    harbor = notes.write(stable_id("topic", "harbor"), "topics", "春季试航", "商船试航。",
                         "## 现状与定性\n\n已完成试通航。",
                         (_event(db, "old-port", 16, title="海港试通航", names=("海港局",)),),
                         slug="harbor", extra_meta={"entity_names": ["海港局"]})
    candidates = [_event(db, f"port-{i}", title=f"泊位动态 {i}", summary="海港局更新泊位安排。", names=("海港局",))
                  for i in range(6)]
    calls = 0
    linked_id = ""

    def complete(_system, payload, *, thinking, max_tokens):
        nonlocal calls, linked_id
        calls += 1
        assert (thinking, max_tokens) == (False, 8192)
        if calls == 1:
            assert len(payload["events"]) == 5
            req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
            raise httpx.HTTPStatusError("bad gateway", request=req, response=httpx.Response(502, request=req))
        assert len(payload["events"]) == 1
        linked_id = payload["events"][0]["event_id"]
        return {"links": [{
            "event_id": linked_id, "action": "link_topic", "matched_topic_slug": "harbor",
            "prev_context": "海港局此前完成试通航。", "delta": "海港局更新泊位安排。",
        }]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = link_events_to_topics(online, db, notes, analyzer, _rows(db, *candidates), moment=MOMENT)

    assert calls == 2
    assert result == {"status": "linked", "candidate_events": 6, "linked_events": 1, "created_topics": 0}
    meta = json.loads(_rows(db, linked_id)[0]["meta_json"])
    assert meta["story_link"]["topic_id"] == harbor.memory_id
    assert meta["story_link"]["delta"] == "海港局更新泊位安排。"


def _seed_topics(db, notes, count: int) -> list[tuple[str, str]]:
    seeded = []
    for i in range(count):
        slug = f"topic-{i}"
        event_id = _event(db, f"dream-err-{i}", days_ago=i)
        topic = notes.write(stable_id("topic", slug), "topics", f"议题 {i}", "", "旧正文", (event_id,), slug=slug)
        seeded.append((slug, topic.memory_id))
    return seeded


def test_dream_continues_after_parse_and_transient_errors_and_resets_counter(online, db, notes, caplog):
    seeded = _seed_topics(db, notes, 7)
    req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
    outcomes = [
        None,
        ValueError("Magpie did not finish the structured answer"),
        httpx.ReadTimeout("timeout", request=req),
        httpx.HTTPStatusError("bad gateway", request=req, response=httpx.Response(502, request=req)),
        None,
        httpx.ReadTimeout("timeout-2", request=req),
        httpx.HTTPStatusError("unavailable", request=req, response=httpx.Response(503, request=req)),
    ]
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        assert (thinking, max_tokens) == (False, 8192)
        idx = len(calls)
        calls.append(payload["slug"])
        outcome = outcomes[idx]
        if outcome is not None:
            raise outcome
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    with caplog.at_level(logging.WARNING):
        result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert calls == [slug for slug, _ in seeded]
    assert result["status"] == "dreamed"
    assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-0", "topic-4"]
    assert notes.get(seeded[0][1]).text == WIKI
    assert notes.get(seeded[1][1]).text == "旧正文"
    assert notes.get(seeded[4][1]).text == WIKI
    warnings = [record.getMessage() for record in caplog.records]
    assert any("topic-1" in msg and "ValueError" in msg for msg in warnings)
    assert any("topic-3" in msg and "HTTPStatusError status=502" in msg for msg in warnings)


def test_dream_consecutive_parse_errors_do_not_trip_transport_breaker(online, db, notes):
    seeded = _seed_topics(db, notes, 5)
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        idx = len(calls)
        calls.append(payload["slug"])
        if idx < 3:
            raise ValueError("Magpie did not finish the structured answer")
        if idx == 3:
            raise json.JSONDecodeError("bad json", "{", 1)
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert calls == [slug for slug, _ in seeded]
    assert result["status"] == "dreamed"
    assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-4"]


@pytest.mark.parametrize("interleaved_error", [
    lambda _req: ValueError("Magpie did not finish the structured answer"),
    lambda req: httpx.HTTPStatusError("payload too large", request=req, response=httpx.Response(413, request=req)),
])
def test_dream_interleaved_parse_error_and_413_do_not_trip_transport_breaker(online, db, notes, interleaved_error):
    seeded = _seed_topics(db, notes, 5)
    req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
    outcomes = [
        httpx.ReadTimeout("timeout-1", request=req),
        httpx.ReadTimeout("timeout-2", request=req),
        interleaved_error(req),
        httpx.ReadTimeout("timeout-3", request=req),
        None,
    ]
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        idx = len(calls)
        calls.append(payload["slug"])
        if outcomes[idx] is not None:
            raise outcomes[idx]
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert calls == [slug for slug, _ in seeded]
    assert result["status"] == "dreamed"
    assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-4"]


def test_dream_413_payload_too_large_is_per_topic_and_does_not_trip_breaker(online, db, notes):
    seeded = _seed_topics(db, notes, 4)
    req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        idx = len(calls)
        calls.append(payload["slug"])
        if idx < 3:
            raise httpx.HTTPStatusError("payload too large", request=req, response=httpx.Response(413, request=req))
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert calls == [slug for slug, _ in seeded]
    assert result["status"] == "dreamed"
    assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-3"]


def test_dream_breaks_after_three_consecutive_transport_errors_keeping_dreamed_status(online, db, notes):
    seeded = _seed_topics(db, notes, 5)
    req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
    outcomes = [
        None,
        httpx.ReadTimeout("timeout", request=req),
        httpx.HTTPStatusError("bad gateway", request=req, response=httpx.Response(502, request=req)),
        OSError("connection reset"),
        None,
    ]
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        idx = len(calls)
        calls.append(payload["slug"])
        if outcomes[idx] is not None:
            raise outcomes[idx]
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert calls == [slug for slug, _ in seeded[:4]]
    assert result["status"] == "dreamed"
    assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-0"]


@pytest.mark.parametrize("error_factory", [
    lambda req: httpx.ConnectError("offline", request=req),
    lambda _req: httpx.InvalidURL("bad url"),
    lambda req: httpx.HTTPStatusError("unauthorized", request=req, response=httpx.Response(401, request=req)),
    lambda req: httpx.HTTPStatusError("forbidden", request=req, response=httpx.Response(403, request=req)),
])
@pytest.mark.parametrize("fail_on_second", [False, True])
def test_dream_fatal_errors_break_immediately_and_preserve_prior_success(online, db, notes, error_factory, fail_on_second):
    _seed_topics(db, notes, 3)
    archived = notes.write(
        stable_id("topic", "stale-fatal"), "topics", "已过期", "", "旧正文",
        (_event(db, "stale-fatal-ev", 30),), slug="stale-fatal",
        extra_meta={"last_event_at": _stamp(MOMENT - timedelta(days=30))},
    )
    req = httpx.Request("POST", "https://gateway.test/v1/chat/completions")
    calls = []

    def complete(_system, payload, *, thinking, max_tokens):
        idx = len(calls)
        calls.append(payload["slug"])
        if (idx == 1) if fail_on_second else (idx == 0):
            raise error_factory(req)
        return {"body": WIKI, "source_ids": [event["event_id"] for event in payload["events"]]}

    analyzer = Mock()
    analyzer.structured_completion.side_effect = complete
    result = dream_topics(online, db, notes, moment=MOMENT, analyzer=analyzer)

    assert result["archived_topic_ids"] == [archived.memory_id]
    if fail_on_second:
        assert calls == ["topic-0", "topic-1"]
        assert result["status"] == "dreamed"
        assert [draft["slug"] for draft in result["topic_notes"]] == ["topic-0"]
    else:
        assert calls == ["topic-0"]
        assert result["status"] == "fallback"
        assert result["topic_notes"] == []
