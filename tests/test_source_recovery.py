import plistlib
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx

from app.collectors import email_imap, icloud_inbox
from app.jobs.collect import run as run_collection


def test_http_200_login_page_preserves_rss_watermark_and_recovers(settings, db, monkeypatch):
    (settings.root / "config").mkdir()
    (settings.root / "config/channels.yaml").write_text(
        "rss_sources:\n  - {id: first, name: first, source: rss, url: 'http://first.test'}\n"
        "  - {id: second, name: second, source: rss, url: 'http://second.test'}\n"
    )
    atom = '<feed xmlns="http://www.w3.org/2005/Atom"><title>empty</title></feed>'
    responses = {"first.test": "<html><body>Sign in</body></html>", "second.test": atom}
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=responses[req.url.host]))
    monkeypatch.setattr(type(settings), "http", lambda *_: httpx.Client(transport=transport))
    db.mark_source("rss", "first", "first", 12, cursor="previous")
    db.execute("UPDATE channel_watermarks SET last_success='2026-01-01T00:00:00+00:00'")
    run_collection(settings)
    first, second = db.rows("SELECT * FROM channel_watermarks WHERE source='rss' ORDER BY channel_id")
    assert first["error"] and first["cursor"] == "previous"
    assert first["last_success"] == "2026-01-01T00:00:00+00:00"
    assert second["last_success"] and second["error"] is None
    responses["first.test"] = atom
    run_collection(settings)
    recovered = db.rows("SELECT * FROM channel_watermarks WHERE channel_id='first'")[0]
    assert recovered["error"] is None and recovered["last_success"] != first["last_success"]


def test_icloud_skips_nondict_webloc_and_ocr_runtime_error_and_parses_bom_url(settings, db, tmp_path, monkeypatch):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    (inbox / "a_bad.webloc").write_bytes(plistlib.dumps(["not", "a", "dict"]))
    (inbox / "b_link.url").write_bytes("\ufeff[InternetShortcut]\r\nurl = https://example.com/bom\r\n".encode("utf-8"))
    (inbox / "c_bad.png").write_bytes(b"\x89PNG\r\n\x1a\nfake")
    (inbox / "d_ok.txt").write_text("正常备忘内容", encoding="utf-8")

    monkeypatch.setattr(
        icloud_inbox.OCR,
        "run",
        lambda self, data, *, allow_vision: (_ for _ in ()).throw(RuntimeError("Apple Vision transient failure")),
    )
    cfg = replace(settings, values={**settings.values, "ICLOUD_INBOX_DIR": str(inbox)})
    accepted = icloud_inbox.collect(cfg, db, scanner=lambda r, o, k, t: icloud_inbox.scan_directory(r, o, k))
    assert accepted == 2
    assert "2 个文件" in db.rows("SELECT error FROM channel_watermarks WHERE channel_id='icloud'")[0]["error"]
    rows = db.rows("SELECT content, url FROM raw_items WHERE source='manual' AND channel_id='icloud' ORDER BY content")
    assert any(row["url"] == "https://example.com/bom" for row in rows)
    assert any(row["content"] == "正常备忘内容" for row in rows)


def test_email_imap_handles_none_fields_and_marks_watermarks_on_errors(settings, db):
    assert email_imap.blocked(None, None, {"skip_subject_keywords": ["OTP"], "skip_sender_patterns": ["edm@"]}) is False

    spec = {
        "id": "sample",
        "host": "imap.example.test",
        "port": 993,
        "username": "reader@example.test",
        "password_env": "EMAIL_QQ_PASSWORD",
        "folders": ["INBOX", "Newsletters"],
        "expected_interval_hours": 24,
    }
    cfg = replace(settings, values={**settings.values, "EMAIL_QQ_PASSWORD": "secret"})

    class FailingLogin:
        def __init__(self, *args, **kwargs):
            pass

        def login(self, *args, **kwargs):
            raise TimeoutError("timed out")

    db.mark_source("email", "sample/INBOX", "sample", 24, cursor='{"epoch": 7, "uid": 23}')
    assert email_imap.collect_account(cfg, db, spec, {}, connect=FailingLogin) == 0
    marks = db.rows("SELECT channel_id, error FROM channel_watermarks WHERE source='email' ORDER BY channel_id")
    assert len(marks) == 2
    assert all("TimeoutError" in row["error"] for row in marks)

    class PartialFolderBox:
        def __init__(self, *args, **kwargs):
            self.folder = self
            self.active = None

        def login(self, *args, **kwargs):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def set(self, folder, readonly=True):
            if folder == "INBOX":
                raise RuntimeError("folder unavailable")
            self.active = folder

        def status(self, folder, _fields):
            return {"UIDVALIDITY": "7"}

        def fetch(self, *args, **kwargs):
            return [SimpleNamespace(uid="1", subject=None, from_=None, text="正文", html="", date=datetime.now(timezone.utc))]

    assert email_imap.collect_account(cfg, db, spec, {}, connect=PartialFolderBox) == 1
    marks_by_id = {
        row["channel_id"]: row["error"]
        for row in db.rows("SELECT channel_id, error FROM channel_watermarks WHERE source='email'")
    }
    assert "RuntimeError" in marks_by_id["sample/INBOX"]
    assert marks_by_id["sample/Newsletters"] is None
    assert db.cursor("email", "sample/INBOX") == '{"epoch": 7, "uid": 23}'
