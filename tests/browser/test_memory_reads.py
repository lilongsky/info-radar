"""Memory reads: stale responses, other-device edits, metadata order, first load."""
import pytest
from playwright.sync_api import expect

from tests.browser import seed

pytestmark = pytest.mark.browser


@pytest.mark.parametrize("path", ["constitution_refresh", "note_refresh"])
def test_a_stale_read_never_overrides_a_newer_save(app, radar, path):
    """The read is served before the save lands but delivered after it completed."""
    app.open_memory()
    if path == "constitution_refresh":
        app.open_constitution()
        url, read, base = "/api/constitution", radar.constitution, seed.CONSTITUTION_TEXT
        reads = app.hold(url, "GET", served=True)
        app.refresh_memory()
        reads.wait(1)
        app.append("+新保存")
        app.save()
        app.assert_document(state="已保存", backend=(read, base + "+新保存"))
        reads.release(0)
    else:
        app.open_note(seed.NOTE_A)
        url = f"/api/memory/notes/{seed.NOTE_A}"
        read, base = (lambda: radar.note(seed.NOTE_A)), seed.NOTE_TEXT[seed.NOTE_A]
        puts = app.hold(url, "PUT")
        app.append("+新保存")
        app.save()
        puts.wait(1)
        reads = app.hold(url, "GET", served=True)
        app.refresh_memory()
        reads.wait(1)        # served while the save is still waiting → old text
        puts.release(0)      # the save lands
        assert app.eventually(read, base + "+新保存") == base + "+新保存"
        reads.release(0)     # the stale read arrives last
        puts.close()
    reads.close()
    app.settle()
    app.assert_document(editor=base + "+新保存", backend=(read, base + "+新保存"))
    expect(app.editor_state).not_to_contain_text("未保存")
    # A further edit must build on the saved text, not the stale one.
    app.append("+再改")
    app.save()
    app.assert_document(state="已保存", backend=(read, base + "+新保存+再改"))


def test_reopening_a_note_during_its_save_uses_the_local_text(app, radar):
    """With a save in flight the note reopens from local state; no (possibly stale) read is made."""
    app.open_memory()
    app.open_note(seed.NOTE_A)
    url = f"/api/memory/notes/{seed.NOTE_A}"
    puts = app.hold(url, "PUT")
    app.append("+新保存")
    app.save()
    puts.wait(1)
    reads = app.hold(url, "GET", served=True)
    app.open_note(seed.NOTE_B)
    app.note_row(seed.NOTE_A).click()
    app.assert_document(editor=seed.NOTE_TEXT[seed.NOTE_A] + "+新保存", state="正在保存")
    assert reads.seen == 0
    puts.release(0)
    app.assert_document(state="已保存",
                        backend=(lambda: radar.note(seed.NOTE_A), seed.NOTE_TEXT[seed.NOTE_A] + "+新保存"))


def test_a_refresh_reply_keeps_text_typed_while_it_loaded(app, radar):
    app.open_memory()
    app.open_constitution()
    index = app.hold("/api/memory/index", "GET")
    app.refresh_memory()
    index.wait(1)
    app.append("+新草稿")
    index.release(0)
    app.settle()
    app.assert_document(editor=seed.CONSTITUTION_TEXT + "+新草稿", state="未保存",
                        backend=(radar.constitution, seed.CONSTITUTION_TEXT))


@pytest.mark.parametrize("how", ["refresh", "reselect"])
def test_clean_note_picks_up_another_devices_edit(app, radar, how):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    radar.set_note(seed.NOTE_A, "另一台设备的修改")
    if how == "refresh":
        app.refresh_memory()
    else:
        app.note_row(seed.NOTE_A).click()
    app.assert_document(editor="另一台设备的修改", state="")


def test_an_open_draft_survives_another_devices_edit(app, radar):
    app.open_memory()
    app.open_note(seed.NOTE_A)
    app.editor.fill("我的草稿")
    radar.set_note(seed.NOTE_A, "外部修改")
    app.refresh_memory()
    app.settle()
    app.assert_document(editor="我的草稿", state="未保存")


@pytest.mark.parametrize("order", ["in_order", "older_read_arrives_last"])
def test_note_subtitle_follows_the_latest_read(app, radar, order):
    event_title = app.page.locator(".event-card .event-title").nth(2).text_content()
    reports = app.api("/api/reports/latest")
    event = next(e for r in reports for e in r["content"]["events"] if e["title"] == event_title)
    app.api("/api/feedback", "POST", {"event_id": event["memory_id"], "vote": 1, "note": ""})
    note_id = next(n["memory_id"] for n in app.api("/api/memory/index")["notes"]
                   if n["type"] == "feedbacks" and n["title"] == event_title)
    app.open_memory()
    app.note_row(note_id).click()
    expect(app.page.locator("#note-desc")).to_have_text("多关注")
    if order == "in_order":
        app.api("/api/feedback", "POST", {"event_id": event["memory_id"], "vote": -1, "note": ""})
        app.refresh_memory()
        expect(app.page.locator("#note-desc")).to_have_text("降低频率")
        app.note_row(note_id).click()
    else:
        reads = app.hold(f"/api/memory/notes/{note_id}", "GET", served=True)
        app.note_row(note_id).click()            # read #1 → 多关注
        reads.wait(1)
        app.api("/api/feedback", "POST", {"event_id": event["memory_id"], "vote": -1, "note": ""})
        app.refresh_memory()                     # read #2 → 降低频率
        reads.wait(2)
        reads.release(1)
        expect(app.page.locator("#note-desc")).to_have_text("降低频率")
        reads.release(0)                         # the older read arrives last
        app.settle()
    expect(app.page.locator("#note-desc")).to_have_text("降低频率")
    assert radar.note_description(note_id) == "降低频率"


def test_the_constitution_cannot_be_opened_before_it_loads(app, radar):
    reads = app.hold("/api/constitution", "GET")
    app.nav("memory")
    reads.wait(1)
    row = app.page.locator("#constitution-row")
    expect(row).to_be_disabled()
    expect(row).to_contain_text("正在加载")
    row.click(force=True)
    expect(app.page.locator("#note-form")).to_be_hidden()
    reads.release(0)
    expect(row).to_be_enabled()
    app.assert_document(editor=seed.CONSTITUTION_TEXT, backend=(radar.constitution, seed.CONSTITUTION_TEXT))


def test_phone_constitution_recovers_after_an_interrupted_first_load(open_app):
    app = open_app("phone")
    index = app.hold("/api/memory/index", "GET")
    app.nav("memory")
    index.wait(1)
    app.nav("reports")
    index.release(0)
    index.close()
    app.open_memory()
    app.refresh_memory()
    app.open_constitution()
    expect(app.editor).to_be_visible()
    app.assert_document(editor=seed.CONSTITUTION_TEXT)
