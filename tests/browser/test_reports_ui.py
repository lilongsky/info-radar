"""Report reading, filtering and channel management UI."""
import json

import pytest
from playwright.sync_api import expect

pytestmark = pytest.mark.browser


def mocked_report(app, events):
    report = [{"memory_id": "r1", "day": "2026-11-29", "edition": "pm", "created_at": "2026-11-29T10:00:00Z",
               "content": {"headline": "晚报", "llm_enabled": True,
                           "overview": {"highlights": ["要点"], "by_source": []}, "events": events}}]
    app.page.route("**/api/reports/latest*", lambda route: route.fulfill(
        status=200, content_type="application/json", body=json.dumps(report, ensure_ascii=False)))
    app.page.reload()
    expect(app.page.locator(".event-card").first).to_be_visible()


def qq_event(index, channel):
    return {"memory_id": f"qq-{index}", "title": f"QQ 消息 {index}", "summary": "摘要", "source": "qq_group",
            "channel_name": channel, "sources": [{"source": "qq_group", "channel_name": channel}],
            "has_full_content": False}


def test_tapping_a_card_opens_the_reader(open_app):
    app = open_app("phone")
    app.page.locator(".event-summary").first.click()
    expect(app.page.locator("#reader-dialog")).to_be_visible()
    expect(app.page.locator("#reader-body .reader-paragraph").first).to_be_visible()
    app.page.locator("#reader-close").click()
    expect(app.page.locator("#reader-dialog")).to_be_hidden()


def test_single_source_reports_keep_channel_filters_across_layouts(app):
    mocked_report(app, [qq_event(1, "群甲"), qq_event(2, "群乙")])
    app.page.locator("#sidebar-reports .rail-btn", has_text="全部").first.click()  # wide layout
    app.page.set_viewport_size({"width": 393, "height": 852})  # then narrow
    app.page.locator("#reports .channel-filters .filter-pill", has_text="群乙").click()
    expect(app.page.locator(".event-card:visible .event-title")).to_have_text(["QQ 消息 2"])


def test_video_cover_has_no_misleading_play_badge(app):
    mocked_report(app, [{"memory_id": "v1", "title": "视频", "summary": "s", "source": "bilibili",
                         "video_meta": {"duration": 125, "stat": {"view": 1000}},
                         "images": [{"proxy_url": "/api/media/abc", "role": "cover"}]}])
    expect(app.page.locator(".video-cover")).to_have_count(1)
    expect(app.page.locator(".play-badge")).to_have_count(0)
    expect(app.page.locator(".video-cover .duration")).to_have_text("02:05")


def open_qq_group(app):
    app.nav("sources")
    group = app.page.locator('.watermark-group[data-source="qq_group"]')
    if group.get_attribute("open") is None:
        group.locator("summary").click()
    return group


def test_the_hidden_block_button_is_not_keyboard_reachable(app, radar):
    group = open_qq_group(app)
    group.locator("summary").focus()
    for _ in range(8):
        app.page.keyboard.press("Tab")
        assert "watermark-swipe-btn" not in app.page.evaluate("document.activeElement.className")
    assert radar.db.blacklisted_channels() == set()


def test_phone_swipe_reveals_then_hides_the_block_button(open_app):
    app = open_app("phone")
    group = open_qq_group(app)
    item = group.locator(".watermark-swipe-item").first
    card = item.locator(".watermark-card")
    card.scroll_into_view_if_needed()
    box = card.bounding_box()
    card.evaluate("""(card, [x0, y]) => {
        const touch = x => new Touch({identifier: 1, target: card, clientX: x, clientY: y});
        const fire = (type, x) => card.dispatchEvent(new TouchEvent(type, {bubbles: true, cancelable: true,
            touches: type === 'touchend' ? [] : [touch(x)], changedTouches: [touch(x)]}));
        fire('touchstart', x0);
        for (let i = 1; i <= 10; i++) fire('touchmove', x0 - 12 * i);
        fire('touchend', x0 - 120);
    }""", [box["x"] + box["width"] - 30, box["y"] + box["height"] / 2])
    expect(item).to_have_class("watermark-swipe-item is-swiped")
    button = item.locator(".watermark-swipe-btn")
    expect(button).to_be_visible()
    expect(button).to_have_attribute("tabindex", "0")
    app.page.locator("#sources-group-status").click()
    expect(item).not_to_have_class("watermark-swipe-item is-swiped")
    expect(button).to_have_attribute("tabindex", "-1")


def failing_first_load(app):
    reports = app.hold("/api/reports/latest*", "GET")
    app.page.reload()
    reports.fail(0, status=503)
    expect(app.page.locator(".report-error")).to_be_visible()
    return reports


def test_an_older_failed_retry_does_not_replace_loaded_reports(app):
    reports = failing_first_load(app)
    retry = app.page.locator(".report-error button")
    retry.click()
    reports.wait(2)
    retry.click()
    reports.wait(3)
    reports.release(2)  # the second retry succeeds first
    expect(app.page.locator(".event-card").first).to_be_visible()
    reports.fail(1, status=503)  # then the first retry fails
    app.settle()
    expect(app.page.locator(".report-error")).to_have_count(0)
    expect(app.page.locator(".event-card").first).to_be_visible()


def test_reports_recovered_via_the_tab_clear_the_failure_notice(app):
    reports = failing_first_load(app)
    expect(app.toast).to_contain_text("日报加载失败")
    reports.close()
    app.nav("memory")
    app.nav("reports")
    expect(app.page.locator(".event-card").first).to_be_visible()
    expect(app.toast).not_to_contain_text("日报加载失败")
    expect(app.page.locator(".report-error")).to_have_count(0)


def test_a_superseded_refresh_does_not_claim_success(app):
    reports = failing_first_load(app)
    app.page.locator("#reload-reports").click()  # toolbar refresh
    reports.wait(2)
    app.page.locator(".report-error button").click()  # then 重试
    reports.wait(3)
    reports.fail(2, status=503)  # the retry fails first
    reports.fail(1, status=503)  # then the superseded refresh fails
    app.settle()
    # Toasts disappear on their own, so a retrying negative expectation would pass eventually: check now.
    assert "日报已是最新" not in (app.toast.text_content() or "")
    expect(app.page.locator(".event-card")).to_have_count(0)
    expect(app.page.locator(".report-error")).to_be_visible()


def test_rapid_historical_report_switching_out_of_order_clears_loading(app, radar):
    for rid, day, edition, ts, title, body in [
        ("rep-a", "2026-12-01", "pm", "2026-12-01T10:00:00+00:00", "历史甲事件", "历史甲摘要"),
        ("rep-b", "2026-12-01", "am", "2026-12-01T02:00:00+00:00", "历史乙事件", "历史乙摘要"),
    ]:
        payload = {
            "headline": f"日报-{rid}",
            "llm_enabled": True,
            "overview": {"highlights": [title], "by_source": []},
            "events": [{
                "memory_id": f"ev-{rid}", "title": title, "summary": body,
                "source": "qq_group", "channel_name": f"群-{rid}",
                "sources": [{"source": "qq_group", "channel_name": f"群-{rid}"}],
                "has_full_content": False,
            }],
        }
        radar.db.execute(
            "INSERT INTO reports VALUES (?,?,?,?,?)",
            (rid, day, edition, ts, json.dumps(payload, ensure_ascii=False)),
        )

    gate_a = app.hold("/api/reports/rep-a", "GET")
    gate_b = app.hold("/api/reports/rep-b", "GET")

    app.page.reload()
    expect(app.page.locator(".event-card").first).to_be_visible()
    chips = app.page.locator("#sidebar-reports .rail-card").first.locator(".rail-btn")
    expect(chips).to_have_count(3)

    # Switch A -> B -> A while both historical requests are still in flight
    chips.nth(1).click()
    gate_a.wait(1)
    chips.nth(2).click()
    gate_b.wait(1)
    chips.nth(1).click()

    # B resolves first while A is active, then A resolves
    gate_b.release(0)
    gate_a.release(0)
    gate_a.close()
    gate_b.close()

    expect(app.page.locator(".event-card .event-title")).to_have_text(["历史甲事件"])
    expect(app.page.locator("#reports .report-note")).to_have_count(0)

    chips.nth(2).click()
    expect(app.page.locator(".event-card .event-title")).to_have_text(["历史乙事件"])
