"""Memory drafts across session boundaries: expiry, re-login, logout, load failures."""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser


def expire_via_refresh(app):
    app.expire_session()
    if app.is_phone and "is-editing" in (app.page.locator("#memory").get_attribute("class") or ""):
        app.nav("memory")  # on iPhone the first re-tap pops back to the list
    app.refresh_memory()  # the refresh is answered with 401
    expect(app.page.locator("#token")).to_be_visible()


# ---------------------------------------------------------------- logout & re-login (PR #1 round 6, item 1)

def test_logout_drops_saves_that_were_not_sent(app, radar):
    """甲 is in flight, 乙 is still queued when the user logs out. After re-login another
    device saves a new text; 甲's late reply must not release 乙 over it."""
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT", served=True)
    app.editor.fill("甲")
    app.save()
    puts.wait(1)
    app.editor.fill("乙")
    app.save()  # queued behind 甲, not sent yet
    app.nav("sources")
    app.page.locator("#logout").click()  # confirms dropping unsaved memory
    expect(app.page.locator("#token")).to_be_visible()
    assert any("退出后将丢失" in message for message in app.dialogs)

    app.login()
    radar.set_constitution("另一台设备的新稿")
    puts.release(0)
    app.settle(800)
    assert puts.seen == 1, "the queued save from the old session must never be sent"
    assert radar.constitution() == "另一台设备的新稿"
    assert "已保存" not in (app.toast.text_content() or "")


def test_session_expiry_turns_unsent_saves_into_a_draft(app, radar):
    """Saves queued before the session expired are not sent after re-login; their text becomes a draft."""
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT", served=True)
    app.editor.fill("第一版")
    app.save()
    puts.wait(1)
    app.editor.fill("第二版")
    app.save()  # queued
    expire_via_refresh(app)
    app.login()
    radar.set_constitution("另一台设备的新稿")
    puts.release(0)
    app.settle(800)
    assert puts.seen == 1
    assert radar.constitution() == "另一台设备的新稿"
    app.open_memory()
    app.assert_document(editor="第二版", state="未保存")


# ---------------------------------------------------------------- load failure after login (round 6, item 2)

def test_report_failure_after_login_keeps_a_recovery_entry(app, radar):
    app.open_memory()
    app.open_constitution()
    app.append("+草稿")
    expire_via_refresh(app)
    reports = app.hold("/api/reports/latest*", "GET")
    app.page.fill("#token", seed.TOKEN)
    app.page.press("#token", "Enter")
    reports.fail(0, status=503)
    reports.close()
    expect(app.page.locator("#content")).to_be_visible()
    expect(app.page.locator(".report-error")).to_be_visible()
    expect(app.toast_action).to_have_text("返回编辑")
    app.toast_action.click()
    app.assert_document(editor="宪法原文+草稿", state="未保存", backend=(radar.constitution, "宪法原文"))


def test_report_failure_offers_retry_without_reload(app):
    reports = app.hold("/api/reports/latest*", "GET")
    app.page.reload()
    app.page.fill("#token", seed.TOKEN) if app.page.locator("#token").is_visible() else None
    reports.fail(0, status=503)
    reports.close()
    expect(app.page.locator(".report-error")).to_be_visible()
    app.page.locator(".report-error button").click()
    expect(app.page.locator(".event-card").first).to_be_visible()


# ---------------------------------------------------------------- expiry keeps the latest text

@pytest.mark.parametrize("how", ["refresh_401", "typed_after_save_401", "note_draft"])
def test_session_expiry_keeps_the_latest_editor_text(app, radar, how):
    app.open_memory()
    if how == "refresh_401":
        app.open_constitution()
        app.editor.fill("原文+草稿")
        expire_via_refresh(app)
        expected, read, backend = "原文+草稿", radar.constitution, seed.CONSTITUTION_TEXT
    elif how == "typed_after_save_401":
        app.open_constitution()
        puts = app.hold("/api/constitution", "PUT")
        app.append("+保存时")
        app.save()
        puts.wait(1)
        app.page.keyboard.type("+后来")
        app.expire_session()
        puts.release(0)  # reaches the server without a session → 401
        expect(app.page.locator("#token")).to_be_visible()
        expected, read, backend = "宪法原文+保存时+后来", radar.constitution, seed.CONSTITUTION_TEXT
    else:
        app.open_note(seed.NOTE_A)
        app.editor.fill("笔记+过期前草稿")
        expire_via_refresh(app)
        expected, read, backend = "笔记+过期前草稿", (lambda: radar.note(seed.NOTE_A)), seed.NOTE_TEXT[seed.NOTE_A]

    app.login()
    assert not app.dialogs, "logging in must not ask to discard anything"
    app.open_memory()
    if how == "note_draft":
        expect(app.note_row(seed.NOTE_A)).to_have_attribute("data-draft", "true")
        app.open_note(seed.NOTE_A)
    app.assert_document(editor=expected, state="未保存", backend=(read, backend))
    if how == "note_draft":
        app.save()
        app.assert_document(state="已保存", backend=(read, expected))
        expect(app.note_row(seed.NOTE_A)).to_have_attribute("data-draft", "false")
        assert not app.unload_blocked()


# ---------------------------------------------------------------- the login page never takes drafts

@pytest.mark.parametrize("trigger", ["save_401", "late_index", "late_note_read"])
def test_login_page_leaves_drafts_alone(app, radar, trigger):
    app.open_memory()
    app.open_constitution()
    if trigger == "save_401":
        app.editor.fill("草稿X")
        app.expire_session()
        app.save()  # 401 → login page; the draft is kept
        expect(app.page.locator("#token")).to_be_visible()
        expect(app.toast).to_contain_text("重新登录后")
        expect(app.toast_action).to_have_count(0)
        expected = "草稿X"
    elif trigger == "late_index":
        app.editor.fill("草稿Y")
        index = app.hold("/api/memory/index", "GET", served=True)  # answered with the old session
        app.refresh_memory()
        index.wait(1)
        app.expire_session()
        app.save()  # 401 → login page
        expect(app.page.locator("#token")).to_be_visible()
        index.release(0)  # the pre-expiry reply lands on the login page
        app.settle()
        expected = "草稿Y"
    else:
        note = app.hold(f"/api/memory/notes/{seed.NOTE_B}", "GET", served=True)
        app.note_row(seed.NOTE_B).click()
        note.wait(1)
        expire_via_refresh(app)
        note.release(0)
        app.settle()
        expect(app.page.locator("#note-form")).to_be_hidden()
        expected = seed.CONSTITUTION_TEXT

    app.login()
    assert not app.dialogs, "logging in must not ask to discard anything"
    if trigger != "late_note_read":
        expect(app.toast_action).to_have_text("返回编辑")
        app.toast_action.click()
    else:
        app.open_memory()
    app.assert_document(editor=expected, backend=(radar.constitution, seed.CONSTITUTION_TEXT))


# ---------------------------------------------------------------- PR #1 round 7

def test_an_old_queue_does_not_revive_a_version_the_user_moved_past(app, radar):
    """v1 saving (reply late), v2 queued, user writes v3; the session expires. After re-login the
    user takes the v3 draft back and saves it. The old queue winding down must not resurrect v2."""
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT", served=True, limit=1)
    app.editor.fill("第一版")
    app.save()
    puts.wait(1)
    app.editor.fill("第二版")
    app.save()  # queued
    app.editor.fill("第三版")
    expire_via_refresh(app)
    app.login()
    expect(app.toast_action).to_have_text("返回编辑")
    app.toast_action.click()
    app.assert_document(editor="第三版", state="未保存")
    puts.release(0)  # v1's reply arrives; v2 is dropped
    app.settle()
    app.save()
    app.assert_document(editor="第三版", state="已保存", backend=(radar.constitution, "第三版"))
    app.nav("reports")
    app.open_memory()
    expect(app.page.locator("#constitution-row")).to_have_attribute("data-draft", "false")
    app.assert_document(editor="第三版", state="", backend=(radar.constitution, "第三版"))


def test_a_read_sent_before_logout_never_touches_the_new_session(app, radar):
    app.open_memory()
    app.open_constitution()
    reads = app.hold("/api/constitution", "GET", served=True, limit=1)
    app.refresh_memory()
    reads.wait(1)  # holds the pre-logout text
    app.nav("sources")
    app.page.locator("#logout").click()
    expect(app.page.locator("#token")).to_be_visible()
    app.login()
    app.open_memory()
    app.editor.fill("新稿")
    app.save()
    app.assert_document(state="已保存", backend=(radar.constitution, "新稿"))
    reads.release(0)  # the pre-logout read finally lands
    app.settle()
    app.assert_document(editor="新稿", state="已保存")
    app.append("+续写")
    app.save()
    app.assert_document(state="已保存", backend=(radar.constitution, "新稿+续写"))


# ---------------------------------------------------------------- PR #1 round 8

@pytest.mark.parametrize("device", ["desktop", "phone"])
def test_viewing_a_queued_version_after_relogin_then_leaving_keeps_it(open_app, radar, device):
    """v1 is written (reply late), v2 is queued; the session expires. After re-login the user
    looks at v2 ("正在保存"), switches to reports, then v1's reply arrives: v2 must survive."""
    app = open_app(device)
    app.open_memory()
    app.open_constitution()
    puts = app.hold("/api/constitution", "PUT", served=True, limit=1)
    app.editor.fill("第一版")
    app.save()
    puts.wait(1)
    app.editor.fill("第二版")
    app.save()  # queued behind 第一版
    app.editor.blur()
    expire_via_refresh(app)
    app.login()
    app.open_memory()
    app.open_constitution()
    app.assert_document(editor="第二版", state="正在保存")
    app.nav("reports")  # nothing unsaved in the editor: leaves without asking
    puts.release(0)
    expect(app.toast).to_contain_text("草稿已保留")
    assert not app.dialogs
    app.toast_action.click()
    app.assert_document(editor="第二版", state="未保存", backend=(radar.constitution, "第一版"))
    app.save()
    app.assert_document(state="已保存", backend=(radar.constitution, "第二版"))
