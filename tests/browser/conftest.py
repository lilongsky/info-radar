"""Browser test fixtures.

Each test gets its own copy of a seeded Info Radar instance served by uvicorn
in a background thread, and drives it with Playwright (Chromium).

The key tool is ``Gate``: it intercepts matching requests so a test decides,
explicitly and deterministically, *when* each request reaches the server and
*when* its response reaches the page. That is how the suites below pin down
races such as "a read served before a save but delivered after it".

Run with:  scripts/run_browser_tests.sh   (see README, 浏览器测试)
"""
from __future__ import annotations

import json
import shutil
import socket
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import pytest
import uvicorn
from playwright.sync_api import Browser, BrowserContext, Page, Route, expect

from app.db import Database
from app.main import create_app
from app.memory.markdown_store import MarkdownStore
from app.memory.reflect import constitution, replace_constitution
from tests.browser import seed

DESKTOP = {"viewport": {"width": 1440, "height": 900}}
PHONE = {"viewport": {"width": 393, "height": 852}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2}
expect.set_options(timeout=5000)


# --------------------------------------------------------------------------- server

@pytest.fixture(scope="session")
def radar_template(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("radar-template")
    seed.build(root)
    return root


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Radar:
    """A running Info Radar server plus direct access to its storage (the "backend readback")."""

    def __init__(self, root: Path):
        self.settings = seed.settings_for(root)
        self.db = Database(self.settings.data / "radar.db")
        self.notes = MarkdownStore(self.settings.memory, self.db)
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}/"
        config = uvicorn.Config(create_app(self.settings), host="127.0.0.1", port=self.port,
                                log_level="warning", lifespan="on")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()
        deadline = time.monotonic() + 10
        while not self.server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("Info Radar test server did not start")
            time.sleep(0.02)

    def stop(self):
        self.server.should_exit = True
        self.thread.join(timeout=10)

    # Backend state, read straight from storage.
    def constitution(self) -> str:
        return constitution(self.settings)

    def note(self, memory_id: str) -> str:
        return self.notes.get(memory_id).text

    def note_description(self, memory_id: str) -> str:
        return self.notes.get(memory_id).description

    # Writes made "from another device", equivalent to the PUT handlers.
    def set_constitution(self, text: str):
        replace_constitution(self.settings, text)

    def set_note(self, memory_id: str, text: str):
        note = self.notes.get(memory_id)
        self.notes.write(note.memory_id, note.type, note.title, note.description, text,
                         note.source_ids, note.status)

    def eventually(self, read, expected, *, pump, timeout: float = 5.0):
        """Poll a backend read until it equals ``expected``; returns the last value.

        ``pump`` must keep Playwright's event loop running (e.g. ``page.wait_for_timeout``):
        in sync mode, network routing only progresses while a Playwright call is waiting.
        """
        deadline = time.monotonic() + timeout
        value = read()
        while value != expected and time.monotonic() < deadline:
            pump(50)
            value = read()
        return value


@pytest.fixture
def radar(radar_template, tmp_path) -> Radar:
    root = tmp_path / "radar"
    shutil.copytree(radar_template, root)
    server = Radar(root)
    yield server
    server.stop()


# --------------------------------------------------------------------------- network gates

@dataclass
class Held:
    route: Route
    response: object | None  # set when the server already handled the request ("served")


class Gate:
    """Hold matching requests until the test releases them.

    served=False: the request waits *before* reaching the server.
    served=True:  the server handles it immediately, only the response is delayed.
    limit:        hold only the first ``limit`` matching requests; later ones pass through.
    """

    def __init__(self, page: Page, pattern: str, method: str, served: bool, limit: int | None = None):
        self.page, self.pattern, self.method, self.served, self.limit = page, pattern, method, served, limit
        self.held: list[Held] = []
        self.claimed = 0  # requests this gate took on (slot reserved on arrival)
        self.seen = 0     # requests actually held (and served by the server, if served=True)
        page.route(pattern, self._handle)

    def _handle(self, route: Route):
        if route.request.method != self.method or (self.limit is not None and self.claimed >= self.limit):
            route.fallback()
            return
        self.claimed += 1  # reserve before route.fetch(): concurrent requests must not both slip in
        response = route.fetch() if self.served else None
        self.held.append(Held(route, response))
        self.seen += 1  # counted only once the request is actually held (and served, if requested)

    def wait(self, count: int = 1, timeout: float = 5.0) -> "Gate":
        deadline = time.monotonic() + timeout
        while self.seen < count:
            if time.monotonic() > deadline:
                raise AssertionError(f"expected {count} {self.method} {self.pattern} request(s), saw {self.seen}")
            self.page.wait_for_timeout(20)
        return self

    def _take(self, index: int) -> Held:
        self.wait(index + 1)
        return self.held[index]

    def release(self, index: int = 0):
        item = self._take(index)
        if item.response is not None:
            item.route.fulfill(response=item.response)
        else:
            item.route.continue_()

    def succeed(self, body, index: int = 0):
        """Answer a held (not yet served) request with a 200 JSON body instead of the server."""
        self._take(index).route.fulfill(status=200, content_type="application/json",
                                        body=json.dumps(body, ensure_ascii=False))

    def fail(self, index: int = 0, status: int = 422):
        self._take(index).route.fulfill(status=status, content_type="application/json",
                                        body=json.dumps({"detail": "测试模拟的写入失败"}))

    def abort(self, index: int = 0):
        self._take(index).route.abort("failed")

    def close(self):
        self.page.unroute(self.pattern, self._handle)


# --------------------------------------------------------------------------- app driver

@dataclass
class App:
    page: Page
    radar: Radar
    dialogs: list[str] = field(default_factory=list)
    dialog_policy: str = "accept"
    errors: list[str] = field(default_factory=list)

    @property
    def context(self) -> BrowserContext:
        return self.page.context

    @property
    def is_phone(self) -> bool:
        return self.page.viewport_size["width"] < 900

    # locators
    @property
    def editor(self):
        return self.page.locator("#note-text")

    @property
    def editor_state(self):
        return self.page.locator("#note-dirty")

    @property
    def toast(self):
        return self.page.locator("#status")

    @property
    def toast_action(self):
        return self.page.locator("#status .status-action")

    def note_row(self, memory_id: str):
        return self.page.locator(f'.memory-note-btn[data-memory-id="{memory_id}"]')

    # navigation
    def login(self):
        self.page.fill("#token", seed.TOKEN)
        self.page.press("#token", "Enter")
        expect(self.page.locator("#content")).to_be_visible()

    def nav(self, view: str):
        scope = ".tabbar" if self.is_phone else "#desktop-nav"
        self.page.locator(f'{scope} [data-view="{view}"]').click()

    def reload_reports(self):
        """Tap the toolbar refresh and wait until the new cards have rendered."""
        button = self.page.locator("#reload-reports")
        button.click()
        expect(button).not_to_have_attribute("aria-busy", "true")

    def refresh_memory(self):
        """Re-tap 「记忆」 at the top of the page (a re-tap while scrolled only scrolls up)."""
        self.page.evaluate("window.scrollTo(0, 0)")
        self.nav("memory")

    def open_memory(self):
        self.nav("memory")
        expect(self.page.locator("#constitution-row")).to_be_enabled()
        expect(self.page.locator("#notes .memory-note-btn").first).to_be_visible()

    def open_constitution(self):
        self.page.locator("#constitution-row").click()
        expect(self.page.locator("#note-title")).to_have_text("个人兴趣宪法")

    def open_note(self, memory_id: str):
        self.note_row(memory_id).click()
        expect(self.page.locator("#note-title")).to_have_text(seed.NOTE_TITLE[memory_id])

    # editing
    def append(self, text: str):
        self.editor.click()
        self.page.keyboard.press("Control+End")
        self.page.keyboard.type(text)

    def save(self):
        self.editor.press("Control+s")

    def unload_blocked(self) -> bool:
        return self.page.evaluate("""() => {
            const event = new Event('beforeunload', {cancelable: true});
            window.dispatchEvent(event);
            return event.defaultPrevented;
        }""")

    def expire_session(self):
        self.context.clear_cookies()

    def hold(self, path: str, method: str, *, served: bool = False, limit: int | None = None) -> Gate:
        return Gate(self.page, f"**{path}", method, served, limit)

    def settle(self, ms: int = 400):
        """Give the page time to do something it must NOT do (negative assertions only)."""
        self.page.wait_for_timeout(ms)

    def api(self, path: str, method: str = "GET", body=None):
        return self.page.evaluate("""async ([path, method, body]) => {
            const options = {method, cache: 'no-store', headers: {'X-Radar-Request': '1'}};
            if (body !== null) { options.headers['Content-Type'] = 'application/json'; options.body = JSON.stringify(body); }
            const response = await fetch(path, options);
            return response.ok ? response.json() : {status: response.status};
        }""", [path, method, body])

    def assert_document(self, *, editor: str | None = None, state: str | None = None,
                        backend: tuple | None = None):
        """Assert editor text, draft state label and backend text together."""
        if editor is not None:
            expect(self.editor).to_have_value(editor)
        if state is not None:
            if state == "":
                expect(self.editor_state).to_have_text("")
            else:
                expect(self.editor_state).to_contain_text(state)
        if backend is not None:
            read, expected = backend
            assert self.eventually(read, expected) == expected

    def eventually(self, read, expected, timeout: float = 5.0):
        return self.radar.eventually(read, expected, pump=self.page.wait_for_timeout, timeout=timeout)


@pytest.fixture
def open_app(browser: Browser, radar: Radar):
    apps: list[App] = []

    def _open(device: str = "desktop", *, dialogs: str = "accept", login: bool = True) -> App:
        options = DESKTOP if device == "desktop" else PHONE
        context = browser.new_context(base_url=radar.url, locale="zh-CN",
                                      extra_http_headers={"tailscale-user-login": seed.USER}, **options)
        page = context.new_page()
        app = App(page, radar, dialog_policy=dialogs)
        apps.append(app)
        page.on("pageerror", lambda error: app.errors.append(str(error)))

        def on_dialog(dialog):
            app.dialogs.append(dialog.message)
            dialog.accept() if app.dialog_policy == "accept" else dialog.dismiss()
        page.on("dialog", on_dialog)
        page.goto(radar.url)
        if login:
            app.login()
        return app

    yield _open
    errors = [error for app in apps for error in app.errors]
    for app in apps:
        app.context.close()
    assert not errors, f"page errors: {errors}"


@pytest.fixture
def app(open_app) -> App:
    return open_app()
