import base64
import hashlib
import json
import os
import subprocess
import sys
import time
from dataclasses import replace

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi.testclient import TestClient
from py_vapid import Vapid

from app.collectors import icloud_inbox
from app.config import Settings
from app.main import create_app
from app.push import webpush as push_module


def _generate_vapid_pair() -> tuple[str, str]:
    v = Vapid()
    v.generate_keys()
    raw_priv = v.private_key.private_numbers().private_value.to_bytes(32, "big")
    raw_pub = v.public_key.public_bytes(
        serialization.Encoding.X962,
        serialization.PublicFormat.UncompressedPoint,
    )
    return (
        base64.urlsafe_b64encode(raw_pub).decode().rstrip("="),
        base64.urlsafe_b64encode(raw_priv).decode().rstrip("="),
    )


def _fake_subscription() -> dict:
    client_key = ec.generate_private_key(ec.SECP256R1())
    client_pub = client_key.public_key().public_bytes(
        serialization.Encoding.X962,
        serialization.PublicFormat.UncompressedPoint,
    )
    return {
        "endpoint": "https://web.push.apple.com/QTestSubscription123",
        "keys": {
            "p256dh": base64.urlsafe_b64encode(client_pub).decode().rstrip("="),
            "auth": base64.urlsafe_b64encode(b"0123456789abcdef").decode().rstrip("="),
        },
    }


def test_webpush_accepts_str_vapid_key_and_empty_subject_fallback(monkeypatch, settings, db):
    pub, priv = _generate_vapid_pair()
    cfg = replace(settings, values={
        **settings.values,
        "VAPID_PUBLIC_KEY": pub,
        "VAPID_PRIVATE_KEY": priv,
        "VAPID_SUBJECT": "",
        "PUBLIC_BASE_URL": "https://radar.example.test",
    })
    sub = _fake_subscription()
    db.execute(
        "INSERT INTO push_subscriptions VALUES (?,?,?,?)",
        (sub["endpoint"], json.dumps(sub), "2026-11-25T00:00:00+00:00", "owner@example.test"),
    )
    captured = []

    class FakeResponse:
        status_code = 201
        text = ""
        headers = {}

    def fake_request(self, method, url, **kwargs):
        captured.append((method, url, kwargs.get("headers") or {}, kwargs.get("allow_redirects")))
        return FakeResponse()

    monkeypatch.setattr(push_module.requests.Session, "request", fake_request)
    delivered = push_module.notify(cfg, db, "测试标题", "测试内容", actor="owner@example.test")
    assert delivered == 1
    assert len(captured) == 1
    assert captured[0][1] == sub["endpoint"]
    assert captured[0][3] is False
    header_keys = {k.lower() for k in captured[0][2]}
    assert "authorization" in header_keys


def test_icloud_inbox_collects_dedups_and_skips_unsafe_or_dataless(monkeypatch, settings, db, tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    (inbox / "note.txt").write_text("https://example.test/post\n", encoding="utf-8")
    (inbox / "link.url").write_text("[InternetShortcut]\nURL=https://example.test/link\n", encoding="utf-8")
    (inbox / ".hidden.txt.icloud").write_text("placeholder", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    (inbox / "escape.txt").symlink_to(outside)

    cfg = replace(settings, values={
        **settings.values,
        "ICLOUD_INBOX_DIR": str(inbox),
        "ICLOUD_IO_TIMEOUT_SEC": "5",
    })
    assert icloud_inbox.collect(cfg, db) == 2
    assert icloud_inbox.collect(cfg, db) == 0
    rows = db.rows("SELECT url, content FROM raw_items WHERE source='manual' AND channel_id='icloud' ORDER BY url")
    assert [row["url"] for row in rows] == ["https://example.test/link", "https://example.test/post"]

    # Simulate macOS SF_DATALESS evicted file skip
    (inbox / "evicted.txt").write_text("not yet local", encoding="utf-8")
    real_is_dataless = icloud_inbox._is_dataless
    monkeypatch.setattr(icloud_inbox, "_is_dataless", lambda info: True)
    stage = tmp_path / "stage"
    stage.mkdir()
    report = icloud_inbox.scan_directory(inbox, stage, set())
    monkeypatch.setattr(icloud_inbox, "_is_dataless", real_is_dataless)
    assert report["status"] == "ok"
    assert report["entries"] == []
    assert report["skipped_dataless"] == 3


def test_icloud_inbox_timeout_and_permission_mark_watermark(settings, db, tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    cfg = replace(settings, values={
        **settings.values,
        "ICLOUD_INBOX_DIR": str(inbox),
        "ICLOUD_IO_TIMEOUT_SEC": "1",
    })

    def hanging_scanner(*_args):
        raise subprocess.TimeoutExpired(cmd="scan", timeout=1)

    assert icloud_inbox.collect(cfg, db, scanner=hanging_scanner) == 0
    wm = db.rows("SELECT error FROM channel_watermarks WHERE source='manual' AND channel_id='icloud'")[0]
    assert "超时" in wm["error"]

    def denied_scanner(*_args):
        return {"status": "permission_denied", "entries": [], "skipped_dataless": 0}

    assert icloud_inbox.collect(cfg, db, scanner=denied_scanner) == 0
    wm = db.rows("SELECT error FROM channel_watermarks WHERE source='manual' AND channel_id='icloud'")[0]
    assert "权限" in wm["error"]


@pytest.mark.parametrize("path", ["/", "/sw.js", "/app.js", "/manifest.json", "/styles.css"])
def test_pwa_assets_revalidate(settings, path):
    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        resp = client.get(path)
        assert resp.status_code == 200
        assert resp.headers.get("cache-control") == "no-cache"


def test_icloud_scan_reaches_new_file_after_known_file(tmp_path):
    inbox, stage = tmp_path / "inbox", tmp_path / "stage"
    inbox.mkdir()
    stage.mkdir()
    (inbox / "a.txt").write_bytes(b"known")
    (inbox / "b.txt").write_bytes(b"new")
    known = {hashlib.sha256(b"known").hexdigest()}
    report = icloud_inbox.scan_directory(inbox, stage, known, max_files=1)
    assert [entry["stem"] for entry in report["entries"]] == ["b"]


def test_icloud_worker_is_reaped_after_deadline(monkeypatch, settings, db, tmp_path):
    pid_file = tmp_path / "pid"
    sleeper = tmp_path / "worker"
    sleeper.write_text(f"#!{sys.executable}\nimport os, time\n"
                       f"with open({str(pid_file)!r}, 'w') as out: out.write(str(os.getpid()))\n"
                       "time.sleep(30)\n")
    sleeper.chmod(0o700)
    monkeypatch.setattr(sys, "executable", str(sleeper))
    config = replace(settings, values={**settings.values, "ICLOUD_INBOX_DIR": str(tmp_path),
                                       "ICLOUD_IO_TIMEOUT_SEC": "1"})
    start = time.monotonic()
    assert icloud_inbox.collect(config, db) == 0
    assert time.monotonic() - start < 5
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)


@pytest.mark.parametrize("legacy", [False, True])
def test_imap_verifier_uses_readonly_config_or_environment(settings, tmp_path, capsys, legacy):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from scripts.verify_email_imap import verify

    config = tmp_path / "config"
    config.mkdir()
    (config / "email_accounts.yaml").write_text(
        "accounts:\n"
        "  - {id: news, host: imap.example.test, username: reader, password_env: NEWS_PASS, folders: [News]}\n"
        "  - {id: empty, host: imap.example.test, username: your_name@gmail.com, password_env: NEWS_PASS}\n"
    )
    values = {"NEWS_PASS": "secret"}
    if legacy:
        values.update(IMAP_HOST="imap.example.test", IMAP_USER="reader", IMAP_PASS="secret", IMAP_FOLDER="News")
    cfg = replace(settings, values=values)
    calls = []

    def connect(host, port, timeout):
        assert (host, port, timeout) == ("imap.example.test", 993, 20)

        def login(username, password, initial_folder):
            assert (username, password, initial_folder) == ("reader", "secret", None)
            def select(folder, readonly):
                assert (folder, readonly) == ("News", True)

            def fetch(**kwargs):
                assert kwargs == dict(limit=5, reverse=True, mark_seen=False, headers_only=True)
                calls.append(1)
                return [object()]

            return nullcontext(SimpleNamespace(folder=SimpleNamespace(set=select), fetch=fetch))
        return SimpleNamespace(login=login)

    assert verify(cfg, connect=connect) == 1 and len(calls) == 1
    output = capsys.readouterr().out
    assert "抽查 1 封邮件头" in output and "secret" not in output and "reader" not in output
    assert verify(cfg, account="empty", connect=connect) == 0 and len(calls) == 1


def test_settings_empty_env_values_fall_back_to_defaults(tmp_path):
    cfg = Settings(
        tmp_path,
        {
            "ICLOUD_IO_TIMEOUT_SEC": "",
            "MEMORY_DIR": "   ",
            "MEMORY_VECTOR_ENABLED": "",
            "CUA_ENABLED": "",
        },
    )
    assert cfg.integer("ICLOUD_IO_TIMEOUT_SEC", 10) == 10
    assert cfg.path("MEMORY_DIR", "data/memory") == tmp_path / "data/memory"
    assert cfg.flag("MEMORY_VECTOR_ENABLED", True) is True
    assert cfg.flag("CUA_ENABLED", False) is False
