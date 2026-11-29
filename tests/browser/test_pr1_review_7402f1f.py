"""Review regressions found on 7402f1f (PR #1, round 11).

- A late feedback reply from before logout must not replace the annotation saved after re-login.
- A vote confirmation must not push out a draft reminder's 「返回编辑」.
- Cancelling the discard prompt after 「返回编辑」 must keep the recovery action.
"""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser
FEEDBACK = "/api/feedback"
NOTE_A = f"/api/memory/notes/{seed.NOTE_A}"


def test_old_feedback_reply_cannot_replace_the_new_sessions_saved_annotation(app, radar):
    page = app.page
    first = page.locator(".event-card").first
    title = first.locator(".event-title").inner_text()
    card = page.locator(".event-card", has_text=title).first
    note = card.locator(".feedback-note-bar input")
    old_text, new_text = "最初的日报批注", "重新登录后补充的批注"

    first.locator(".note-toggle-btn").click()
    old = app.hold(FEEDBACK, "POST", served=True, limit=1)
    note.fill(old_text)
    note.press("Enter")
    old.wait()
    event_id = old.held[0].route.request.post_data_json["event_id"]

    def stored():
        row = radar.db.rows("SELECT vote, note FROM feedbacks WHERE event_id=? AND status='active'", (event_id,))[0]
        return row["vote"], row["note"]

    assert stored() == (1, old_text)
    page.locator('[data-view="sources"]:visible').first.click()
    page.locator("#logout").click()
    expect(page.locator("#token")).to_be_visible()
    app.login()
    expect(note).to_have_value(old_text)
    note.fill(new_text)
    new_responses = []
    page.on("response", lambda res: new_responses.append(res) if res.url.endswith(FEEDBACK)
            and res.request.method == "POST" and res.request.post_data_json.get("note") == new_text else None)
    note.press("Enter")
    # 同一条反馈跨会话排队（8c097d5 审查要求）时，新提交要等旧请求结束才会发出；
    # 并发实现则会先完成新提交。两种顺序都检查同样的最终结果。
    if app.eventually(lambda: bool(new_responses), True, timeout=1.5):
        assert new_responses[0].ok
        assert stored() == (1, new_text)

    # 旧请求已完成真实服务端写入，仅延迟它的浏览器应答。
    with page.expect_request_finished(lambda req: req.method == "POST" and req.url.endswith(FEEDBACK)
                                      and req.post_data_json["note"] == old_text):
        old.release()
    assert app.eventually(lambda: bool(new_responses), True)
    assert new_responses[0].ok
    expect(card.locator(".vote-btn").first).to_be_enabled()
    assert stored() == (1, new_text)
    page.evaluate("() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
    after_reply = note.input_value()
    with page.expect_response(lambda res: res.url.endswith(FEEDBACK) and res.request.method == "POST") as voted:
        card.locator('.vote-btn[aria-label="降低频率"]').click()
    assert voted.value.ok
    submitted = voted.value.request.post_data_json["note"]
    assert (after_reply, submitted, stored()) == (new_text, new_text, (-1, new_text))


def test_delayed_vote_confirmation_preserves_the_draft_recovery_action(app):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    write = app.hold(NOTE_A, "PUT", limit=1)
    draft = "需要找回的笔记正文"
    app.editor.fill(draft)
    app.save()
    write.wait()
    app.nav("reports")
    vote = app.hold(FEEDBACK, "POST", served=True, limit=1)
    button = app.page.locator(".event-card .vote-btn").first
    button.click()
    vote.wait()
    assert vote.held[0].response.ok
    write.fail(status=503)
    expect(app.toast_action).to_have_text("返回编辑")
    vote.release()
    expect(button).to_have_attribute("aria-pressed", "true")
    reminder = app.toast.inner_text()
    app.open_memory()
    expect(app.note_row(seed.NOTE_A)).to_have_attribute("data-draft", "true")
    app.open_note(seed.NOTE_A)
    app.assert_document(editor=draft, state="未保存")
    assert "返回编辑" in reminder, f"投票应答后的提示为 {reminder!r}"


def test_cancel_return_to_edit_keeps_the_recovery_action(open_app):
    app = open_app(dialogs="dismiss")
    app.open_memory()
    app.open_note(seed.NOTE_A)
    write = app.hold(NOTE_A, "PUT", limit=1)
    app.editor.fill("第一篇笔记的草稿")
    app.save()
    write.wait()
    app.open_note(seed.NOTE_B)
    app.editor.fill("当前笔记还在写")
    write.fail(status=503)
    expect(app.toast_action).to_have_text("返回编辑")
    app.toast_action.click()
    assert app.dialogs == ["当前修改尚未保存，确定放弃吗？"]
    expect(app.page.locator("#note-title")).to_have_text(seed.NOTE_TITLE[seed.NOTE_B])
    app.assert_document(editor="当前笔记还在写", state="未保存")
    expect(app.note_row(seed.NOTE_A)).to_have_attribute("data-draft", "true")
    assert app.toast_action.all_text_contents() == ["返回编辑"]
