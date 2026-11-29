"""Review regressions found on 8c097d5 (PR #1, round 12).

- After re-login, a vote alone must keep the annotation the old session's request just stored.
- Feedback for the same item stays ordered across sessions: an older request finishing last on
  the server must not overwrite the newer annotation.
- Recovering one of two failed drafts keeps a 「返回编辑」 for the other.
"""
import re
from threading import Event

import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser
FEEDBACK = "/api/feedback"
OLD_NOTE = "第一次提交的批注"
NEW_NOTE = "重新登录后保存的新批注"


def feedback_row(radar, event_id):
    row = radar.db.rows("SELECT vote, note FROM feedbacks WHERE event_id=? AND status='active'", (event_id,))[0]
    return row["vote"], row["note"]


@pytest.fixture
def delayed_feedback(app, radar, monkeypatch):
    # 延迟已通过正常请求校验的旧批注，实际的两次登录、数据库写入和 HTTP 应答都照常执行。
    route = next(route for route in radar.server.config.app.routes if getattr(route, "path", None) == FEEDBACK)
    original = route.dependant.call
    entered, release = Event(), Event()

    def delay_first(**kwargs):
        if kwargs["body"].note == OLD_NOTE and not entered.is_set():
            entered.set()
            if not release.wait(45):
                raise TimeoutError("未在测试期间放行第一次批注写入")
        return original(**kwargs)

    monkeypatch.setattr(route.dependant, "call", delay_first)
    page = app.page
    title = page.locator(".event-card .event-title").first.inner_text()
    card = page.locator(".event-card", has_text=title).first
    editor = card.locator(".feedback-note-bar input")
    card.locator(".note-toggle-btn").click()
    editor.fill(OLD_NOTE)
    try:
        with page.expect_request(lambda req: req.method == "POST" and req.url.endswith(FEEDBACK)) as started:
            editor.press("Enter")
        request = started.value
        assert app.eventually(entered.is_set, True)
        page.locator('[data-view="sources"]:visible').first.click()
        page.locator("#logout").click()
        expect(page.locator("#token")).to_be_visible()
        app.login()
        expect(card).to_be_visible()
        yield card, editor, request, release
    finally:
        release.set()


def finish_old_write(app, request, release):
    release.set()
    response = request.response()
    assert response.ok
    memory_id = response.json()["memory_id"]
    app.page.evaluate("() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
    return memory_id


def test_voting_without_editing_keeps_the_annotation_that_just_reached_storage(app, radar, delayed_feedback):
    card, editor, first, release = delayed_feedback
    event_id = first.post_data_json["event_id"]
    expect(editor).to_have_value("")
    memory_id = finish_old_write(app, first, release)
    assert feedback_row(radar, event_id) == (1, OLD_NOTE)

    with app.page.expect_response(lambda res: res.request.method == "POST" and res.url.endswith(FEEDBACK)) as voted:
        card.locator('.vote-btn[aria-label="降低频率"]').click()
    assert voted.value.ok
    actual = feedback_row(radar, event_id), radar.note(memory_id)
    assert actual == ((-1, OLD_NOTE), "降低频率\n\n" + OLD_NOTE), (
        f"只改投票后，提交的批注为 {voted.value.request.post_data_json.get('note')!r}，存储为 {actual!r}"
    )


def test_same_event_keeps_the_newer_saved_annotation_when_the_first_write_finishes_last(app, radar, delayed_feedback):
    card, editor, first, release = delayed_feedback
    event_id = first.post_data_json["event_id"]
    new_responses = []

    def capture(response):
        if response.url.endswith(FEEDBACK) and response.request.method == "POST":
            if response.request.post_data_json.get("note") == NEW_NOTE:
                new_responses.append(response)

    app.page.on("response", capture)
    if not editor.is_visible():
        card.locator(".note-toggle-btn").click()
    editor.fill(NEW_NOTE)
    editor.press("Enter")
    # 实现若让同一条反馈排队，也接受先完成旧写入，再由新写入收尾。
    if app.eventually(lambda: bool(new_responses), True, timeout=1.5):
        assert new_responses[0].ok
        expect(app.toast).to_contain_text("反馈与批注已保存")
        assert feedback_row(radar, event_id) == (1, NEW_NOTE)
    memory_id = finish_old_write(app, first, release)
    assert app.eventually(lambda: bool(new_responses), True)
    assert new_responses[0].json()["memory_id"] == memory_id
    actual = feedback_row(radar, event_id), radar.note(memory_id)
    assert actual == ((1, NEW_NOTE), "多关注\n\n" + NEW_NOTE), (
        f"编辑框为 {editor.input_value()!r}，两处存储为 {actual!r}"
    )


def test_recovering_one_of_two_failed_notes_keeps_an_action_for_the_other(app, radar):
    drafts = {seed.NOTE_A: "需要保留的甲", seed.NOTE_B: "需要保留的乙"}
    writes = {}
    app.open_memory()
    for key, text in drafts.items():
        app.open_note(key)
        writes[key] = app.hold(f"/api/memory/notes/{key}", "PUT", limit=1)
        app.editor.fill(text)
        app.save()
        writes[key].wait()
    app.nav("reports")
    for key, write in writes.items():
        write.fail(status=503)
        expect(app.note_row(key)).to_have_attribute("data-draft", "true")
    expect(app.toast_action).to_have_text("返回编辑")
    app.toast_action.click()
    expect(app.editor).to_have_value(re.compile("需要保留的[甲乙]"))
    first_text = app.editor.input_value()
    first = next(key for key, text in drafts.items() if text == first_text)
    other = next(key for key in drafts if key != first)
    app.save()
    app.assert_document(state="已保存", backend=(lambda: radar.note(first), first_text))
    app.nav("reports")
    reminder = app.toast.inner_text()
    action = app.toast_action.all_text_contents()
    app.open_memory()
    expect(app.note_row(other)).to_have_attribute("data-draft", "true")
    app.open_note(other)
    app.assert_document(editor=drafts[other], state="未保存")
    assert action == ["返回编辑"], f"另一篇草稿仍待处理，此时提示为 {reminder!r}"
