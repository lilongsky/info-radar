"""Draft retention: leaving while saving, offline recovery, reminders, discarding."""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser


def fail_constitution_save_after_leaving(app, *, append="丁"):
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT")
    app.append(append)
    app.save()
    puts.wait(1)
    app.nav("reports")  # not dirty while saving: leaves without asking
    puts.fail(0)
    puts.close()
    expect(app.toast).to_contain_text("保存失败，草稿已保留")


def test_a_save_failing_after_leaving_the_view_keeps_the_draft(app, radar):
    fail_constitution_save_after_leaving(app)
    assert app.unload_blocked()
    app.open_memory()  # desktop opens the constitution, taking the draft into the editor
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "丁", state="上次保存失败",
                        backend=(radar.constitution, seed.CONSTITUTION_TEXT))


def test_discarding_a_kept_draft_clears_badge_guard_and_reminder(app, radar):
    fail_constitution_save_after_leaving(app)
    app.toast_action.click()
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "丁", state="未保存")
    expect(app.toast).not_to_contain_text("草稿已保留")  # reminder done: the draft is on screen
    app.nav("reports")  # confirm → discard
    assert app.dialogs == ["当前修改尚未保存，确定放弃吗？"]
    assert not app.unload_blocked()
    expect(app.toast).not_to_contain_text("草稿")
    app.open_memory()
    expect(app.page.locator("#constitution-row")).to_have_attribute("data-draft", "false")
    app.assert_document(editor=seed.CONSTITUTION_TEXT, state="", backend=(radar.constitution, seed.CONSTITUTION_TEXT))


def test_discarding_after_relogin_clears_the_stored_draft_reminder(app, radar):
    """PR #1 round 6, item 4: open the draft via the 「记忆」 tab after re-login, then discard it."""
    app.open_memory()
    app.open_constitution()
    app.append("+草稿")
    app.expire_session()
    app.refresh_memory()
    expect(app.page.locator("#token")).to_be_visible()
    app.login()
    expect(app.toast).to_contain_text("有未保存的草稿")
    app.open_memory()  # the draft moves into the editor
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "+草稿", state="未保存")
    expect(app.toast).not_to_contain_text("有未保存的草稿")
    app.nav("reports")  # confirm → discard
    assert not app.unload_blocked()
    expect(app.toast_action).to_have_count(0)
    app.open_memory()
    app.assert_document(editor=seed.CONSTITUTION_TEXT, state="", backend=(radar.constitution, seed.CONSTITUTION_TEXT))


@pytest.mark.parametrize("entry", ["toast", "list"])
def test_a_kept_note_draft_opens_offline(app, radar, entry):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    puts = app.hold(f"/api/memory/notes/{seed.NOTE_A}", "PUT")
    app.append("己")
    app.save()
    puts.wait(1)
    app.nav("reports")
    puts.fail(0)
    puts.close()
    expect(app.toast_action).to_have_text("返回编辑")
    app.context.set_offline(True)
    if entry == "toast":
        app.toast_action.click()
    else:
        app.refresh_memory()  # fails offline; the list is still there
        app.note_row(seed.NOTE_A).click()
    expect(app.page.locator("#note-title")).to_have_text(seed.NOTE_TITLE[seed.NOTE_A])
    app.assert_document(editor=seed.NOTE_TEXT[seed.NOTE_A] + "己", state="未保存")
    app.context.set_offline(False)
    app.save()
    app.assert_document(state="已保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A] + "己"))


def test_phone_return_to_edit_pushes_the_editor(open_app, radar):
    app = open_app("phone")
    app.open_memory()
    app.note_row(seed.NOTE_A).click()
    puts = app.hold(f"/api/memory/notes/{seed.NOTE_A}", "PUT")
    app.editor.fill("手机草稿")
    app.save()
    puts.wait(1)
    app.editor.blur()
    app.nav("reports")
    puts.fail(0)
    app.toast_action.click()
    expect(app.page.locator("#memory")).to_have_class("view is-editing")
    expect(app.editor).to_be_visible()
    app.assert_document(editor="手机草稿", state="未保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A]))
