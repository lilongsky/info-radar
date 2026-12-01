"""Review regressions found on ec6dddc (PR #1): feedback on A-class mail cards.

- A collect & refresh that finishes while 「事务邮件」 is open re-renders the daily report; the mail
  cards still on screen must keep reflecting their feedback (aria-pressed) after a vote.
- Rebuilding the mail list (re-tap, 显示已处理 toggle, 处理 / 恢复) must not keep the replaced cards
  alive or keep updating their controls; the cards currently shown stay in sync.
"""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser
DEVICES = ["desktop", "phone"]
BILL = seed.MAIL_ACTIONS[0][1]  # 云主机账单扣费失败
MAIL_CARDS = "#mail-actions-list .event-card"


def mail_vote(radar, title):
    rows = radar.db.rows(
        "SELECT f.vote FROM feedbacks f JOIN events e ON e.memory_id = f.event_id "
        "WHERE e.title=? AND f.status='active'", (title,))
    return rows[0]["vote"] if rows else None


def upvote(card):
    return card.locator('.vote-btn[aria-label="多关注"]')


@pytest.mark.parametrize("device", DEVICES)
def test_mail_card_feedback_stays_visible_after_collect_refresh_rerenders_reports(open_app, radar, device):
    app = open_app(device)
    page = app.page
    # 只拦住采集端点并在稍后以成功应答放行；日报重载、事务邮件、反馈写入都走真实后端。
    collect = app.hold("/api/collect/refresh", "POST")
    app.nav("sources")
    page.locator("#collect-refresh").click()
    collect.wait()

    app.nav("mail-actions")
    bill = page.locator(MAIL_CARDS, has_text=BILL)
    expect(bill).to_be_visible()
    collect.succeed({"events": 0})
    expect(page.locator("#collect-refresh")).not_to_have_attribute("aria-busy", "true")
    expect(app.toast).to_contain_text("采集完成，日报已更新")

    up = upvote(bill)
    expect(up).to_have_attribute("aria-pressed", "false")
    up.click()
    assert app.eventually(lambda: mail_vote(radar, BILL), 1) == 1
    expect(up).to_have_attribute("aria-pressed", "true")
    expect(up).to_be_enabled()


TRACK_CARDS = """() => {
    window.__mailCardRefs = window.__mailCardRefs || [];
    for (const card of document.querySelectorAll('#mail-actions-list .event-card')) {
        window.__mailCardRefs.push(new WeakRef(card));
    }
}"""
OLD_CARDS_GONE = """() => window.__mailCardRefs.every(ref => !ref.deref()?.isConnected)
    && document.querySelectorAll('#mail-actions-list .event-card').length > 0"""
RETAINED_DETACHED = """() => window.__mailCardRefs.filter(ref => {
    const card = ref.deref();
    return card && !card.isConnected;
}).length"""


def test_rebuilt_mail_lists_release_old_cards_and_only_sync_current_ones(app, radar):
    page = app.page
    app.nav("mail-actions")
    cards = page.locator(MAIL_CARDS)
    expect(cards).to_have_count(2)
    toggle = page.locator("#mail-actions-toggle")
    resolve = lambda: page.locator(MAIL_CARDS, has_text=BILL).locator(".mail-action-resolve-btn").click()

    # 八次正常的列表重建：再次点「事务邮件」、切换显示已处理、处理与恢复。
    rounds = [
        lambda: app.nav("mail-actions"),
        resolve,                       # 标记已处理 → 1 张
        lambda: toggle.click(),        # 显示已处理 → 2 张
        lambda: app.nav("mail-actions"),
        resolve,                       # 恢复待处理（仍显示已处理）→ 2 张
        lambda: toggle.click(),        # 仅看未处理 → 2 张
        lambda: app.nav("mail-actions"),
        lambda: app.nav("mail-actions"),
    ]
    for action in rounds:
        page.evaluate(TRACK_CARDS)
        action()
        page.wait_for_function(OLD_CARDS_GONE)
    expect(cards).to_have_count(2)
    expect(page.locator("#mail-actions-count")).to_have_text("待处理 2 封")

    cdp = app.context.new_cdp_session(page)
    cdp.send("HeapProfiler.enable")
    for _ in range(3):
        cdp.send("HeapProfiler.collectGarbage")
    assert page.evaluate(RETAINED_DETACHED) == 0, "被替换的事务邮件卡片在强制 GC 后仍被引用"

    # 留一张即将被替换的旧卡片做对照，再重建一次：投票只同步当前卡片，旧控件不再被更新。
    page.evaluate("() => { window.__oldBill = [...document.querySelectorAll('#mail-actions-list .event-card')]"
                  ".find(card => card.textContent.includes('云主机账单扣费失败')); }")
    app.nav("mail-actions")
    page.wait_for_function("() => window.__oldBill && !window.__oldBill.isConnected")
    up = upvote(page.locator(MAIL_CARDS, has_text=BILL))
    up.click()
    assert app.eventually(lambda: mail_vote(radar, BILL), 1) == 1
    expect(up).to_have_attribute("aria-pressed", "true")
    old_state = page.evaluate("() => window.__oldBill.querySelector('.vote-btn').getAttribute('aria-pressed')")
    assert old_state == "false", "已移除的旧卡片控件仍在接收反馈更新"
