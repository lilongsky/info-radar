"""Memory saves: serialized queue, response ordering, failures, honest status."""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser


@pytest.fixture
def constitution(app):
    app.open_memory()
    app.open_constitution()
    return app


def test_reverting_during_an_inflight_save_is_saved_in_order(constitution, radar):
    """A→B is saving; the user types A again and saves: the server must end with A."""
    app = constitution
    radar.set_constitution("A")
    app.refresh_memory()
    app.assert_document(editor="A", state="")
    puts = app.hold("/api/constitution", "PUT")
    app.editor.fill("B")
    app.save()
    puts.wait(1)
    app.editor.fill("A")
    app.assert_document(state="未保存")
    expect(app.page.locator("#note-save")).to_be_enabled()
    assert app.unload_blocked()
    app.save()
    puts.release(0)
    puts.release(1)
    app.assert_document(editor="A", state="已保存", backend=(radar.constitution, "A"))


@pytest.mark.parametrize("sequence", ["fail", "fail_then_succeed"])
def test_failed_saves_stay_unsaved_and_retryable(constitution, radar, sequence):
    app = constitution
    puts = app.hold("/api/constitution", "PUT")
    app.editor.fill("第一版")
    app.save()
    if sequence == "fail":
        puts.fail(0)
        app.assert_document(editor="第一版", state="上次保存失败",
                            backend=(radar.constitution, seed.CONSTITUTION_TEXT))
        expect(app.page.locator("#note-save")).to_be_enabled()
    else:
        puts.wait(1)
        app.editor.fill("第二版")
        app.save()
        puts.fail(0)
        puts.release(1)
        app.assert_document(editor="第二版", state="已保存", backend=(radar.constitution, "第二版"))


def test_reopening_during_a_save_shows_the_pending_text(constitution, radar):
    app = constitution
    puts = app.hold("/api/constitution", "PUT")
    app.editor.fill("第三版")
    app.save()
    puts.wait(1)
    app.open_note(seed.NOTE_A)
    app.assert_document(state="")
    app.open_constitution()
    app.assert_document(editor="第三版", state="正在保存")
    puts.release(0)
    app.assert_document(editor="第三版", state="已保存", backend=(radar.constitution, "第三版"))


def test_a_save_reply_only_updates_its_own_document(constitution, radar):
    """While the constitution saves, a note typed with the same text must stay unsaved."""
    app = constitution
    puts = app.hold("/api/constitution", "PUT")
    app.editor.fill("相同的文字")
    app.save()
    puts.wait(1)
    app.open_note(seed.NOTE_A)
    app.editor.fill("相同的文字")
    puts.release(0)
    app.assert_document(editor="相同的文字", state="未保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A]))
    assert app.eventually(radar.constitution, "相同的文字") == "相同的文字"


def test_an_older_save_reply_does_not_clear_a_newer_draft(constitution, radar):
    """Save 甲, submit 乙, edit back to 甲; the session expires (甲 becomes the draft).
    甲's late reply must not clear that draft just because the text matches."""
    app = constitution
    puts = app.hold("/api/constitution", "PUT", served=True)
    app.editor.fill("甲")
    app.save()
    puts.wait(1)
    app.editor.fill("乙")
    app.save()
    app.editor.fill("甲")
    app.expire_session()
    app.refresh_memory()
    expect(app.page.locator("#token")).to_be_visible()
    app.login()
    puts.release(0)
    app.settle(600)
    assert puts.seen == 1, "乙 belongs to the expired session and must not be sent afterwards"
    app.open_memory()
    # The server holds 甲 and the user's last edit is 甲: nothing is lost, nothing is pending.
    app.assert_document(editor="甲", state="", backend=(radar.constitution, "甲"))
    expect(app.page.locator("#constitution-row")).to_have_attribute("data-draft", "false")


@pytest.mark.parametrize("newer", ["none", "still_in_editor", "stashed_as_draft"])
def test_save_status_is_honest_about_newer_edits(constitution, radar, newer):
    app = constitution
    puts = app.hold("/api/constitution", "PUT")
    app.editor.fill("第一句。")
    app.save()
    puts.wait(1)
    if newer == "still_in_editor":
        app.append("第二句。")
    elif newer == "stashed_as_draft":
        app.append("第二句。")
        app.expire_session()
        app.refresh_memory()
        expect(app.page.locator("#token")).to_be_visible()
        app.login()
    puts.release(0)
    assert app.eventually(radar.constitution, "第一句。") == "第一句。"
    if newer == "none":
        expect(app.toast).to_have_text("兴趣宪法已保存")
        app.assert_document(state="已保存")
    else:
        expect(app.toast).to_contain_text("已保存较早的版本")
        assert app.toast.text_content() != "兴趣宪法已保存"  # transient toast: check now, not eventually
        if newer == "still_in_editor":
            app.assert_document(editor="第一句。第二句。", state="未保存")


# ---------------------------------------------------------------- PR #1 round 9

@pytest.mark.parametrize("when", ["same_session", "after_relogin"])
def test_a_stuck_save_of_one_document_does_not_block_another(app, radar, when):
    app.open_memory()
    app.open_constitution()
    stuck = app.hold("/api/constitution", "PUT", served=True)
    app.editor.fill("宪法新稿")
    app.save()
    stuck.wait(1)  # written on the server, reply never arrives
    if when == "after_relogin":
        app.nav("sources")
        app.page.locator("#logout").click()
        expect(app.page.locator("#token")).to_be_visible()
        app.login()
        app.open_memory()
    note_puts = []
    app.page.on("request", lambda r: note_puts.append(r) if r.method == "PUT" and "/api/memory/notes/" in r.url else None)
    app.open_note(seed.NOTE_A)
    app.append("+另一篇")
    app.save()
    app.assert_document(state="已保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A] + "+另一篇"))
    assert len(note_puts) == 1
    assert radar.constitution() == "宪法新稿"


def test_whitespace_the_server_trims_is_not_an_unsaved_change(app, radar):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    app.editor.fill("末尾有换行\n")
    app.save()
    app.assert_document(state="已保存", backend=(lambda: radar.note(seed.NOTE_A), "末尾有换行"))
    app.page.keyboard.press("Control+End")
    app.page.keyboard.press("Backspace")  # now identical to the backend
    app.assert_document(editor="末尾有换行", state="")  # clean: no unsaved change
    app.open_note(seed.NOTE_B)
    assert not app.dialogs, "nothing differs from the backend, so leaving must not ask to discard"
