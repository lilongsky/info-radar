"""Review regressions found on 9a1fcfb (PR #1, round 10).

- A write from before logout that is still running on the server must not overwrite
  the same note's newer save after re-login (same-document saves stay ordered across sessions).
- A late, low-priority "saved" confirmation must not push out another note's recovery reminder.
- Removing only a leading BOM must be savable (Python's str.strip() keeps U+FEFF; JS trim() does not).
"""
from threading import Event

import pytest
from playwright.sync_api import expect

from app.memory.markdown_store import MarkdownStore
from tests.browser import seed

pytestmark = pytest.mark.browser
NOTE = f"/api/memory/notes/{seed.NOTE_A}"


def test_relogin_keeps_the_last_acknowledged_write_to_the_same_note(app, radar, monkeypatch):
    older, newer = "旧会话的初稿", "重新登录后确认的新稿"
    entered, release, finished = Event(), Event(), Event()
    write = MarkdownStore.write

    # 暂缓已进入笔记保存处理程序的第一次写入，保留真实的登录、存储和 HTTP 应答。
    def delayed_write(store, memory_id, category, title, description, body, source_ids=(), status="active"):
        earlier = memory_id == seed.NOTE_A and body == older
        if earlier:
            entered.set()
            if not release.wait(20):
                raise TimeoutError("测试未放行第一次写入")
        try:
            return write(store, memory_id, category, title, description, body, source_ids, status)
        finally:
            if earlier:
                finished.set()

    monkeypatch.setattr(MarkdownStore, "write", delayed_write)
    app.open_memory()
    app.open_note(seed.NOTE_A)
    app.editor.fill(older)
    try:
        app.save()
        assert app.eventually(entered.is_set, True), "第一次写入应已进入服务端"
        app.nav("sources")
        app.page.locator("#logout").click()
        expect(app.page.locator("#token")).to_be_visible()
        app.login()
        app.open_memory()
        app.open_note(seed.NOTE_A)
        app.editor.fill(newer)
        app.save()
        # 若同一文档仍然串行，放行旧稿后再等新稿；两种执行顺序都检查最终存储。
        if app.eventually(lambda: radar.note(seed.NOTE_A), newer, timeout=1.5) == newer:
            app.assert_document(editor=newer, state="已保存")
    finally:
        release.set()
    assert app.eventually(finished.is_set, True)
    app.assert_document(editor=newer, state="已保存")
    on_disk = radar.note(seed.NOTE_A)
    with app.page.expect_response(lambda res: res.url.endswith(NOTE) and res.request.method == "GET") as read:
        app.note_row(seed.NOTE_A).click()
    assert (on_disk, read.value.json()["text"]) == (newer, newer)


def test_late_success_leaves_the_failed_notes_recovery_action_visible(app, radar):
    app.open_memory()
    app.open_constitution()
    older = app.hold("/api/constitution", "PUT", served=True, limit=1)
    app.editor.fill("先保存的宪法")
    app.save()
    older.wait()
    app.open_note(seed.NOTE_A)
    rejected = app.hold(NOTE, "PUT", served=True, limit=1)
    too_long = "甲" * 40_001
    app.editor.fill(too_long)
    app.save()
    app.nav("reports")

    # 并发时让较早的成功应答最后到达；串行时则按队列本来的顺序完成。
    newer_arrived_first = app.eventually(lambda: rejected.seen, 1, timeout=1.5) == 1
    if not newer_arrived_first:
        older.release()
    rejected.wait()
    assert rejected.held[0].response.status == 422
    rejected.release()
    expect(app.toast_action).to_have_text("返回编辑")
    if newer_arrived_first:
        older.release()

    app.open_memory()
    app.open_constitution()
    expect(app.editor_state).not_to_contain_text("正在保存")
    expect(app.note_row(seed.NOTE_A)).to_have_attribute("data-draft", "true")
    reminder = app.toast.inner_text()
    can_return = app.toast_action.count() == 1
    app.open_note(seed.NOTE_A)
    app.assert_document(editor=too_long, state="未保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A]))
    assert can_return, f"失败笔记仍留有草稿，但恢复入口已经消失。当前提示为 {reminder!r}"


def test_removing_a_bom_from_note_text_can_be_saved(app, radar):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    body = "# 本周偏好"
    app.editor.fill("\ufeff" + body)
    app.save()
    app.assert_document(state="已保存", backend=(lambda: radar.note(seed.NOTE_A), "\ufeff" + body))
    app.editor.fill(body)
    enabled = app.page.locator("#note-save").is_enabled()
    app.save()
    app.eventually(lambda: radar.note(seed.NOTE_A), body, timeout=1.5)
    app.open_note(seed.NOTE_B)
    app.open_note(seed.NOTE_A)
    assert (enabled, radar.note(seed.NOTE_A), app.editor.input_value()) == (True, body, body)
