"""Votes and notes on report cards, including a report refresh mid-request."""
import pytest
from playwright.sync_api import expect

pytestmark = pytest.mark.browser


def card_titled(app, title):
    return app.page.locator(".event-card", has_text=title).first


def saved_feedback(app, title):
    events = [e for r in app.api("/api/reports/latest") for e in r["content"]["events"] if e["title"] == title]
    return events[0].get("vote"), events[0].get("note")


def test_vote_then_refresh_restores_the_buttons(app):
    card = app.page.locator(".event-card").first
    title = card.locator(".event-title").text_content()
    posts = app.hold("/api/feedback", "POST")
    card.locator(".vote-btn").first.click()
    posts.wait(1)
    app.reload_reports()
    expect(card_titled(app, title).locator(".vote-btn").first).to_be_disabled()
    posts.release(0)
    refreshed = card_titled(app, title).locator(".vote-btn").first
    expect(refreshed).to_be_enabled()
    expect(refreshed).to_have_attribute("aria-pressed", "true")
    assert saved_feedback(app, title)[0] == 1


@pytest.mark.parametrize("then", ["vote_again", "keep_typing", "request_fails"])
def test_a_refreshed_card_keeps_the_note(app, then):
    card = app.page.locator(".event-card").nth(1)
    title = card.locator(".event-title").text_content()
    card.locator(".note-toggle-btn").click()
    if then == "request_fails":
        card.locator(".feedback-note-bar input").fill("旧批注")
        card.locator(".feedback-note-bar input").press("Enter")
        expect(app.toast).to_contain_text("已保存")
    posts = app.hold("/api/feedback", "POST")
    card.locator(".feedback-note-bar input").fill("批注X")
    card.locator(".feedback-note-bar input").press("Enter")
    posts.wait(1)
    app.reload_reports()
    card = card_titled(app, title)
    if card.locator(".feedback-note-bar").is_hidden():
        card.locator(".note-toggle-btn").click()
    note_input = card.locator(".feedback-note-bar input")
    if then == "keep_typing":
        note_input.fill("继续写的批注")
    if then == "request_fails":
        posts.fail(0, status=500)
        expect(note_input).to_have_value("旧批注")
        assert saved_feedback(app, title)[1] == "旧批注"
        return
    posts.release(0)
    posts.close()
    if then == "keep_typing":
        app.settle()
        expect(note_input).to_have_value("继续写的批注")
        return
    expect(card.locator(".note-toggle-btn")).to_have_attribute("data-has-note", "true")
    expect(note_input).to_have_value("批注X")
    card.locator(".vote-btn").nth(1).click()  # 降低频率
    expect(app.toast).to_contain_text("反馈与批注已保存")
    assert saved_feedback(app, title) == (-1, "批注X")
