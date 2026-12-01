"""Checks for the test harness itself."""
import pytest

pytestmark = pytest.mark.browser


def test_gate_limit_reserves_its_slot_when_the_request_arrives(app):
    """Two concurrent served reads with limit=1: only the first is held, the second passes."""
    gate = app.hold("/api/constitution", "GET", served=True, limit=1)
    app.page.evaluate("""() => {
        window.__reads = [];
        for (const n of [1, 2]) fetch('/api/constitution', {cache: 'no-store'}).then(() => window.__reads.push(n));
    }""")
    gate.wait(1)
    app.page.wait_for_function("window.__reads.length === 1")
    assert gate.claimed == 1 and gate.seen == 1
    gate.release(0)
    app.page.wait_for_function("window.__reads.length === 2")
