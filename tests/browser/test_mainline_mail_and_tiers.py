"""Mainline features carried into the redesigned UI: A-class mail actions and chat channel tiers.

Every case runs on desktop and phone widths and reads the result back from storage
(``events.meta_json`` / ``channel_tiers``) after a full page reload.
"""
import json

import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser
DEVICES = ["desktop", "phone"]
QQ_EVENT_TITLE = "macOS 窗口平铺能否替代第三方工具"


def resolved_flags(radar):
    rows = radar.db.rows("SELECT title, meta_json FROM events WHERE title IN (?, ?) ORDER BY title",
                         tuple(row[1] for row in seed.MAIL_ACTIONS))
    return {row["title"]: bool(json.loads(row["meta_json"])["email"].get("resolved")) for row in rows}


def tier(radar, source="qq_group", channel_id="qq-1"):
    return radar.db.channel_tier_map().get((source, channel_id), "normal")


def mail_badge(app):
    scope = ".tabbar" if app.is_phone else "#desktop-nav"
    return app.page.locator(f'{scope} [data-view="mail-actions"] [data-mail-actions-badge]')


@pytest.mark.parametrize("device", DEVICES)
def test_mail_actions_entry_count_resolve_restore_and_persist(open_app, radar, device):
    app = open_app(device)
    badge = mail_badge(app)
    expect(badge).to_have_text("2")
    app.nav("mail-actions")
    page = app.page
    expect(page.locator("#mail-actions-title")).to_be_visible()
    expect(page.locator("#mail-actions-count")).to_have_text("待处理 2 封")
    cards = page.locator("#mail-actions-list .event-card")
    expect(cards).to_have_count(2)
    bill = cards.filter(has_text="云主机账单扣费失败")
    expect(bill.locator(".email-badge.action")).to_have_text("需处理")
    expect(bill.locator(".email-badge.deadline")).to_have_text("截止 2026-12-10")
    expect(bill.locator(".email-action-hint")).to_have_text("建议动作：登录控制台更新付款方式")
    expect(cards.filter(has_text="域名即将到期提醒").locator(".email-badge.notice")).to_have_text("事务邮件")

    bill.locator(".mail-action-resolve-btn").click()
    expect(cards).to_have_count(1)
    expect(badge).to_have_text("1")
    expect(page.locator("#mail-actions-count")).to_have_text("待处理 1 封")
    assert app.eventually(lambda: resolved_flags(radar), {"云主机账单扣费失败": True, "域名即将到期提醒": False})

    # 已处理的仍可查看并恢复
    toggle = page.locator("#mail-actions-toggle")
    expect(toggle).to_have_text("显示已处理（1）")
    toggle.click()
    expect(cards).to_have_count(2)
    resolved = cards.filter(has_text="云主机账单扣费失败")
    expect(resolved).to_contain_class("is-resolved")
    expect(resolved.locator(".email-badge.resolved")).to_have_text("已处理")
    expect(resolved.locator(".mail-action-resolve-btn")).to_have_text("恢复待处理")

    # 刷新后保持（服务端持久化）
    page.reload()
    expect(page.locator("#content")).to_be_visible()
    expect(mail_badge(app)).to_have_text("1")
    app.nav("mail-actions")
    expect(page.locator("#mail-actions-list .event-card")).to_have_count(1)
    page.locator("#mail-actions-toggle").click()
    page.locator("#mail-actions-list .event-card", has_text="云主机账单扣费失败").locator(".mail-action-resolve-btn").click()
    expect(mail_badge(app)).to_have_text("2")
    assert app.eventually(lambda: resolved_flags(radar), {"云主机账单扣费失败": False, "域名即将到期提醒": False})


@pytest.mark.parametrize("device", DEVICES)
def test_report_card_tier_badge_and_toggle_persist(open_app, radar, device):
    app = open_app(device)
    page = app.page
    card = page.locator("#reports .event-card", has_text=QQ_EVENT_TITLE)
    expect(card.locator(".report-tier-badge")).to_have_text("普通群")
    button = card.locator(".channel-tier-button")
    expect(button).to_have_text("设为高价值群")
    button.click()
    expect(card.locator(".report-tier-badge")).to_have_text("★ 高价值群")
    expect(button).to_have_text("设为普通群")
    assert app.eventually(lambda: tier(radar), "high") == "high"

    page.reload()
    card = page.locator("#reports .event-card", has_text=QQ_EVENT_TITLE)
    expect(card.locator(".report-tier-badge")).to_have_text("★ 高价值群")
    card.locator(".channel-tier-button").click()
    expect(card.locator(".report-tier-badge")).to_have_text("普通群")
    assert app.eventually(lambda: tier(radar), "normal") == "normal"


@pytest.mark.parametrize("device", DEVICES)
def test_memory_weekly_review_filters_and_adjusts_tiers(open_app, radar, device):
    app = open_app(device)
    page = app.page
    app.open_memory()
    review = page.locator("#tier-review")
    review.locator("summary").click()
    rows = review.locator(".channel-tier-row")
    expect(rows).to_have_count(2)
    expect(page.locator("#channel-tier-overview")).to_have_text("周度复盘 · 0 个高价值 / 2 个群")

    review.locator('[data-tier-source="qq_group"]').click()
    expect(rows).to_have_count(2)
    expect(rows).to_contain_text(["Mac 玩家俱乐部", "开发者交流群"])
    review.locator('[data-tier-source=""]').click()
    page.fill("#channel-tier-search", "qq-1")  # 按群 ID
    expect(rows).to_have_count(1)
    page.fill("#channel-tier-search", "玩家")  # 按群名
    row = rows.filter(has_text="Mac 玩家俱乐部")
    expect(rows).to_have_count(1)
    expect(row).to_contain_text("近 7 天 1 条消息 · 1 个话题")
    row.locator(".channel-tier-button").click()
    expect(row.locator(".channel-tier-badge")).to_have_text("★ 高价值")
    expect(page.locator("#channel-tier-overview")).to_have_text("周度复盘 · 1 个高价值 / 2 个群")
    assert app.eventually(lambda: tier(radar), "high") == "high"
    page.fill("#channel-tier-search", "不存在的群")
    expect(page.locator("#channel-tier-status")).to_have_text("没有匹配的群聊。")

    # 日报卡片同步，且刷新后周度复盘读回服务端结果（手机上先收起键盘，标签栏才会回来）
    page.locator("#channel-tier-search").blur()
    app.nav("reports")
    expect(page.locator("#reports .event-card", has_text=QQ_EVENT_TITLE).locator(".report-tier-badge")).to_have_text("★ 高价值群")
    page.reload()
    app.open_memory()
    page.locator("#tier-review summary").click()
    expect(page.locator("#tier-review .channel-tier-row", has_text="Mac 玩家俱乐部").locator(".channel-tier-badge")).to_have_text("★ 高价值")


def open_qq_group(app):
    app.nav("sources")
    group = app.page.locator('.watermark-group[data-source="qq_group"]')
    if group.get_attribute("open") is None:
        group.locator("summary").click()
    return group


@pytest.mark.parametrize("device", DEVICES)
def test_channel_menu_adjusts_tier_and_filters_high_value(open_app, radar, device):
    app = open_app(device)
    page = app.page
    group = open_qq_group(app)
    card = group.locator(".watermark-card", has_text="Mac 玩家俱乐部")
    expect(card.locator(".channel-tier-badge")).to_have_count(0)
    card.locator(".watermark-menu-btn").click()
    if app.is_phone:
        sheet = page.locator("#channel-action-sheet")
        expect(sheet).to_be_visible()
        expect(page.locator("#action-sheet-tier")).to_have_text("设为高价值群聊")
        page.locator("#action-sheet-tier").click()
    else:
        expect(page.locator("#channel-context-menu")).to_be_visible()
        expect(page.locator("#ctx-menu-tier")).to_have_text("设为高价值群聊")
        page.locator("#ctx-menu-tier").click()
    assert app.eventually(lambda: tier(radar), "high") == "high"
    card = group.locator(".watermark-card", has_text="Mac 玩家俱乐部")
    expect(card.locator(".channel-tier-badge")).to_have_text("★ 高价值")
    expect(card.locator(".watermark-menu-btn")).to_be_focused()

    group.locator(".watermark-status-filter").select_option("high")
    expect(group.locator(".watermark-card")).to_have_count(1)
    expect(group.locator(".watermark-card")).to_contain_text("Mac 玩家俱乐部")

    page.reload()
    group = open_qq_group(app)
    group.locator(".watermark-status-filter").select_option("high")
    expect(group.locator(".watermark-card")).to_have_count(1)
    group.locator(".watermark-card .watermark-menu-btn").click()
    item = page.locator("#action-sheet-tier" if app.is_phone else "#ctx-menu-tier")
    expect(item).to_have_text("设为普通群聊")
    item.click()
    assert app.eventually(lambda: tier(radar), "normal") == "normal"
    expect(group.locator(".watermark-empty")).to_have_text("没有匹配的群聊或通道。")


def test_report_email_metadata_digest_note_and_detail_fallback(app):
    report = [{"memory_id": "r1", "day": "2026-11-29", "edition": "pm", "created_at": "2026-11-29T10:00:00Z",
               "content": {"headline": "晚报", "llm_enabled": True,
                           "overview": {"highlights": ["要点"], "by_source": [],
                                        "email_digest_note": "另有 2 封事务邮件，见「事务邮件」。"},
                           "events": [
                               {"memory_id": "mail-a", "title": "账单提醒", "summary": "s", "source": "email",
                                "email_meta": {"category": "A", "urgency": "urgent", "deadline": "2026-12-10",
                                               "action_hint": "更新付款方式"}},
                               {"memory_id": "mail-b", "title": "周报", "summary": "s", "source": "email",
                                "meta": {"email": {"category": "B"}}},
                           ]}}]
    app.page.route("**/api/reports/latest*", lambda route: route.fulfill(
        status=200, content_type="application/json", body=json.dumps(report, ensure_ascii=False)))
    app.page.route("**/api/events/mail-a", lambda route: route.fulfill(
        status=200, content_type="application/json",
        body=json.dumps({"items": [{"source": "email", "content": "", "images": []}]})))
    app.page.reload()
    page = app.page
    expect(page.locator(".email-digest-note")).to_have_text("另有 2 封事务邮件，见「事务邮件」。")
    bill = page.locator(".event-card", has_text="账单提醒")
    expect(bill.locator(".email-badge.action")).to_have_text("需处理")
    expect(bill.locator(".email-badge.deadline")).to_have_text("截止 2026-12-10")
    expect(bill.locator(".email-action-hint")).to_have_text("建议动作：更新付款方式")
    expect(page.locator(".event-card", has_text="周报").locator(".email-badge.newsletter")).to_have_text("订阅资讯")
    bill.locator(".expand-button").click()
    expect(page.locator("#reader-body .detail-status")).to_contain_text("此邮件无纯文本正文")


def test_logout_clears_mail_badge_and_tier_review(app):
    expect(mail_badge(app)).to_have_text("2")
    app.open_memory()
    app.page.locator("#tier-review summary").click()
    expect(app.page.locator("#tier-review .channel-tier-row")).to_have_count(2)
    app.nav("sources")
    app.page.locator("#logout").click()
    expect(app.page.locator("#login")).to_be_visible()
    expect(mail_badge(app)).to_be_hidden()
    expect(app.page.locator("#tier-review .channel-tier-row")).to_have_count(0)
