"""Switching documents while requests are in flight."""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser


@pytest.mark.parametrize("how", ["constitution_row", "memory_tab"])
def test_reselecting_the_current_document_keeps_the_draft(app, radar, how):
    app.open_memory()
    app.open_constitution()
    app.append("草稿A")
    if how == "constitution_row":
        app.page.locator("#constitution-row").click()
    else:
        app.refresh_memory()
    app.settle()
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "草稿A", state="未保存",
                        backend=(radar.constitution, seed.CONSTITUTION_TEXT))
    assert not app.dialogs


def test_phone_memory_tab_while_editing_asks_before_leaving(open_app, radar):
    app = open_app("phone", dialogs="dismiss")
    app.open_memory()
    app.open_constitution()
    app.append("草稿C")
    app.editor.blur()
    app.nav("memory")  # iOS: re-tapping the tab pops back to the list
    expect(app.page.locator("#memory")).to_have_class("view is-editing")
    assert app.dialogs == ["当前修改尚未保存，确定放弃吗？"]
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "草稿C", state="未保存")


def test_a_late_note_load_does_not_override_a_newer_selection(app):
    app.open_memory()
    reads = app.hold(f"/api/memory/notes/{seed.NOTE_A}", "GET")
    app.note_row(seed.NOTE_A).click()
    reads.wait(1)
    app.open_constitution()
    app.append("草稿B")
    reads.release(0)
    app.settle()
    expect(app.page.locator("#note-title")).to_have_text("个人兴趣宪法")
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "草稿B", state="未保存")


def test_typing_while_the_next_note_loads_asks_first(open_app):
    app = open_app(dialogs="dismiss")
    app.open_memory()
    app.open_constitution()
    reads = app.hold(f"/api/memory/notes/{seed.NOTE_B}", "GET")
    app.note_row(seed.NOTE_B).click()
    reads.wait(1)
    app.append("改")
    reads.release(0)
    app.settle()
    assert app.dialogs == ["当前修改尚未保存，确定放弃吗？"]
    expect(app.page.locator("#note-title")).to_have_text("个人兴趣宪法")
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "改", state="未保存")


@pytest.mark.parametrize("failure", ["rejected", "network"])
@pytest.mark.parametrize("timing", ["before_the_switch_completes", "after_the_switch_completes"])
def test_a_save_failing_around_a_switch_keeps_the_draft(app, radar, timing, failure):
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT")
    reads = app.hold(f"/api/memory/notes/{seed.NOTE_B}", "GET")
    app.append("甲")
    app.save()
    puts.wait(1)
    app.note_row(seed.NOTE_B).click()
    reads.wait(1)
    fail = puts.fail if failure == "rejected" else puts.abort
    if timing == "before_the_switch_completes":
        fail(0)
        app.assert_document(state="上次保存失败")  # still on the constitution for a moment
        reads.release(0)
    else:
        reads.release(0)
        expect(app.page.locator("#note-title")).to_have_text(seed.NOTE_TITLE[seed.NOTE_B])
        fail(0)
    expect(app.page.locator("#note-title")).to_have_text(seed.NOTE_TITLE[seed.NOTE_B])
    expect(app.page.locator("#constitution-row")).to_have_attribute("data-draft", "true")
    expect(app.toast).to_contain_text("保存失败，草稿已保留")
    expect(app.toast_action).to_have_text("返回编辑")
    assert not app.dialogs, "a failure the user did not cause must not ask them to discard"
    app.toast_action.click()
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "甲", state="未保存",
                        backend=(radar.constitution, seed.CONSTITUTION_TEXT))


def test_return_to_edit_opens_the_local_draft_at_once(app, radar):
    """The late index must neither delay the draft nor override the user's next choice."""
    app.open_memory()
    app.open_note(seed.NOTE_A)
    puts = app.hold(f"/api/memory/notes/{seed.NOTE_A}", "PUT")
    app.append("庚")
    app.save()
    puts.wait(1)
    app.nav("reports")
    puts.fail(0)
    expect(app.toast_action).to_have_text("返回编辑")
    index = app.hold("/api/memory/index", "GET")
    app.toast_action.click()
    app.assert_document(editor=seed.NOTE_TEXT[seed.NOTE_A] + "庚", state="未保存")  # before the index arrives
    index.wait(1)
    app.open_constitution()  # discards the draft (dialog accepted) and picks something else
    index.release(0)
    app.settle()
    expect(app.page.locator("#note-title")).to_have_text("个人兴趣宪法")
