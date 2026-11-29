from __future__ import annotations

import io
import json
import sqlite3
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from urllib.parse import quote, urlsplit, unquote

import pytest
from PIL import Image

from app import media_cache
from app.collectors import apple_mail
from app.config import Settings
from app.jobs.collect import run as run_collect
from app.jobs.digest import backfill_pending_vision
from app.pipeline import ocr
from app.pipeline.sanitize import llm_content


def _configure(settings, **values):
    return replace(settings, values={**settings.values, **values})


def _emlx_bytes(msg: EmailMessage, *, trailing_plist: bool = True) -> bytes:
    raw_rfc822 = msg.as_bytes()
    header = f"{len(raw_rfc822)}\n".encode("ascii")
    tail = b"\n<?xml version=\"1.0\" encoding=\"UTF-8\"?><plist><dict/></plist>" if trailing_plist else b""
    return header + raw_rfc822 + tail


def _write_emlx(version_dir: Path, mailbox_url: str, rowid: int, msg: EmailMessage, *, partial: bool = False) -> Path:
    parsed = urlsplit(mailbox_url)
    account_uuid = parsed.netloc
    segments = [unquote(seg) for seg in parsed.path.strip("/").split("/") if seg]
    mbox_dir = version_dir / account_uuid
    for seg in segments:
        mbox_dir = mbox_dir / f"{seg}.mbox"
    store_dir = mbox_dir / "STORE-UUID" / "Data"
    if rowid >= 1000:
        for digit in reversed(str(rowid // 1000)):
            store_dir = store_dir / digit
    msg_dir = store_dir / "Messages"
    msg_dir.mkdir(parents=True, exist_ok=True)
    ext = ".partial.emlx" if partial else ".emlx"
    out = msg_dir / f"{rowid}{ext}"
    out.write_bytes(_emlx_bytes(msg))
    return out


def _create_mail_store(root: Path, version: str = "V10") -> tuple[Path, Path]:
    version_dir = root / version
    mail_data = version_dir / "MailData"
    mail_data.mkdir(parents=True, exist_ok=True)
    index_path = mail_data / "Envelope Index"
    with sqlite3.connect(index_path) as conn:
        conn.executescript(
            """
            CREATE TABLE mailboxes (ROWID INTEGER PRIMARY KEY, url TEXT NOT NULL, total_count INTEGER DEFAULT 0);
            CREATE TABLE subjects (ROWID INTEGER PRIMARY KEY, subject TEXT);
            CREATE TABLE addresses (ROWID INTEGER PRIMARY KEY, address TEXT, comment TEXT);
            CREATE TABLE summaries (ROWID INTEGER PRIMARY KEY, summary TEXT);
            CREATE TABLE labels (message_id INTEGER, mailbox_id INTEGER);
            CREATE TABLE messages (
                ROWID INTEGER PRIMARY KEY,
                message_id INTEGER,
                global_message_id INTEGER,
                sender INTEGER,
                subject INTEGER,
                summary INTEGER,
                date_sent INTEGER,
                date_received INTEGER,
                mailbox INTEGER,
                deleted INTEGER DEFAULT 0,
                size INTEGER DEFAULT 0,
                list_id_hash INTEGER,
                unsubscribe_type INTEGER
            );
            """
        )
    return version_dir, index_path


def _add_mailbox(index_path: Path, rowid: int, url: str) -> None:
    with sqlite3.connect(index_path) as conn:
        conn.execute("INSERT INTO mailboxes(ROWID, url, total_count) VALUES (?,?,1)", (rowid, url))


def _insert_message(
    index_path: Path,
    rowid: int,
    mailbox_id: int,
    received_dt: datetime,
    *,
    subject_text: str = "",
    sender_addr: str = "",
    sender_name: str = "",
    summary_text: str = "",
    deleted: int = 0,
    label_mailboxes: tuple[int, ...] = (),
) -> None:
    with sqlite3.connect(index_path) as conn:
        conn.execute("INSERT INTO subjects(ROWID, subject) VALUES (?,?)", (rowid, subject_text))
        conn.execute("INSERT INTO addresses(ROWID, address, comment) VALUES (?,?,?)", (rowid, sender_addr, sender_name))
        conn.execute("INSERT INTO summaries(ROWID, summary) VALUES (?,?)", (rowid, summary_text))
        conn.execute(
            """
            INSERT INTO messages(ROWID, message_id, global_message_id, sender, subject, summary,
                                 date_sent, date_received, mailbox, deleted)
            VALUES (?,?,?,?,?,?,?,?,?,?)
            """,
            (rowid, rowid, rowid, rowid, rowid, rowid, int(received_dt.timestamp()), int(received_dt.timestamp()),
             mailbox_id, deleted),
        )
        for lbl_id in label_mailboxes:
            conn.execute("INSERT INTO labels(message_id, mailbox_id) VALUES (?,?)", (rowid, lbl_id))


def _inline_png(size=(80, 200)) -> bytes:
    output = io.BytesIO()
    Image.new("RGB", size, "white").save(output, "PNG")
    return output.getvalue()


def test_apple_mail_inline_png_is_cached_and_ocrd_without_network(settings, db, tmp_path, monkeypatch):
    mail_root = tmp_path / "Mail"
    version_dir, index_path = _create_mail_store(mail_root)
    inbox = "imap://ACCT/INBOX"
    _add_mailbox(index_path, 1, inbox)
    _insert_message(index_path, 1, 1, datetime.now(timezone.utc))
    image = _inline_png((40, 200))
    msg = EmailMessage()
    msg["Subject"] = "Statement"
    msg["From"] = "Bank <bank@example.com>"
    msg.set_content('<html><body><img src="cid:statement"></body></html>', subtype="html")
    msg.add_related(image, maintype="image", subtype="png", cid="<statement>")
    msg.add_attachment(b"not a png", maintype="image", subtype="png", filename="broken.png")
    _write_emlx(version_dir, inbox, 1, msg)
    monkeypatch.setattr(ocr, "apple_vision", lambda picture: [(f"Statement {picture.width} by {picture.height}", 0.99)])
    monkeypatch.setattr(media_cache, "_request_image", lambda *_: pytest.fail("Unexpected image request"))
    monkeypatch.setattr(media_cache.security, "public_addresses", lambda *_: pytest.fail("Unexpected DNS lookup"))
    monkeypatch.setattr(Settings, "http", lambda *_a, **_kw: pytest.fail("Unexpected network request"))

    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root))
    assert apple_mail.collect(cfg, db, allow_vision=False) == 1
    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    [ref] = json.loads(row["media_json"])
    asset = db.get_media(ref["media_id"])
    assert (asset["width"], asset["height"], asset["mime_type"]) == (40, 200, "image/png")
    assert Path(asset["local_path"]).read_bytes() == image
    assert row["ocr_text"] == "Statement 40 by 200"
    assert json.loads(row["extra_json"])["image_notes"][0]["ocr_text"] == row["ocr_text"]


def test_apple_mail_html_only_records_remote_images_and_filters_pixels(settings, db, tmp_path, monkeypatch):
    mail_root = tmp_path / "Mail"
    version_dir, index_path = _create_mail_store(mail_root)
    inbox = "imap://ACCT/INBOX"
    _add_mailbox(index_path, 1, inbox)
    _insert_message(index_path, 1, 1, datetime.now(timezone.utc))
    msg = EmailMessage()
    msg["Subject"] = "Image-only statement"
    msg.set_content(
        '<a href="https://bank.example/statement"><img src="https://bank.example/banner.png" alt="Statement"></a>'
        '<img src="https://bank.example/open.gif?id=123" width="1" height="1">'
        '<img src="https://bank.example/pixel.gif">', subtype="html",
    )
    _write_emlx(version_dir, inbox, 1, msg)
    monkeypatch.setattr(media_cache, "download_public_image", lambda *_: pytest.fail("Downloaded during collection"))
    monkeypatch.setattr(media_cache, "_request_image", lambda *_: pytest.fail("Unexpected network request"))

    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root))
    assert apple_mail.collect(cfg, db, allow_vision=False) == 1
    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    assert row["content"] == "Image-only statement\n"
    assert json.loads(row["extra_json"])["remote_images"] == [
        {"url": "https://bank.example/banner.png", "alt": "Statement"}
    ]
    assert not json.loads(row["media_json"])


def test_apple_mail_keeps_inline_image_when_ocr_unavailable(settings, db, tmp_path, monkeypatch):
    mail_root = tmp_path / "Mail"
    version_dir, index_path = _create_mail_store(mail_root)
    inbox = "imap://ACCT/INBOX"
    _add_mailbox(index_path, 1, inbox)
    _insert_message(index_path, 1, 1, datetime.now(timezone.utc))
    msg = EmailMessage()
    msg["Subject"] = "Receipt"
    msg.set_content("<img src='cid:receipt'>", subtype="html")
    msg.add_related(_inline_png(), maintype="image", subtype="png", cid="<receipt>")
    _write_emlx(version_dir, inbox, 1, msg)

    def unavailable(_picture):
        raise RuntimeError("OCR unavailable")

    monkeypatch.setattr(ocr, "apple_vision", unavailable)
    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root))
    assert apple_mail.collect(cfg, db, allow_vision=False) == 1
    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    [ref] = json.loads(row["media_json"])
    assert Path(db.get_media(ref["media_id"])["local_path"]).is_file()
    assert not row["ocr_text"] and not ref["vision_text"]
    monkeypatch.setattr(ocr, "apple_vision", lambda _: [("Receipt recovered", 0.99)])
    retry_cfg = _configure(cfg, MAGPIE_API_KEY="test-key", MAGPIE_BASE_URL="https://magpie.example.test",
                           OCR_VISION_FALLBACK_ENABLED="false")
    backfill_pending_vision(retry_cfg, db, [row])
    assert row["ocr_text"] == "Receipt recovered"
    assert db.get_media(ref["media_id"])["ocr_text"] == "Receipt recovered"


def test_apple_mail_gmail_labels_junk_partial_emlx_and_excludes_sent(settings, db, tmp_path: Path):
    mail_root = tmp_path / "Mail"
    version_dir, index_path = _create_mail_store(mail_root, "V10")
    now_utc = datetime.now(timezone.utc)

    gmail_all_url = f"imap://ACCT-GMAIL/%5BGmail%5D/{quote('所有邮件')}"
    gmail_inbox_url = "imap://ACCT-GMAIL/INBOX"
    ews_junk_url = f"ews://ACCT-EWS/{quote('垃圾邮件')}"
    ews_sent_url = f"ews://ACCT-EWS/{quote('已发送邮件')}"

    _add_mailbox(index_path, 1, gmail_all_url)
    _add_mailbox(index_path, 2, gmail_inbox_url)
    _add_mailbox(index_path, 3, ews_junk_url)
    _add_mailbox(index_path, 4, ews_sent_url)

    # 1. Gmail message stored under [Gmail]/所有邮件 with INBOX label
    msg_inbox = EmailMessage()
    msg_inbox["Subject"] = "Re: Stripe Invoice #99"
    msg_inbox["From"] = "Billing <billing@stripe.com>"
    msg_inbox["To"] = "me@example.com, finance@example.com"
    msg_inbox["In-Reply-To"] = "<prev@stripe.com>"
    msg_inbox["List-Unsubscribe"] = "<https://stripe.com/unsub>"
    msg_inbox.set_content("Your invoice $42 is due on 2026-12-01. Reply to billing@stripe.com.")
    msg_inbox.add_attachment(b"%PDF-1.4", maintype="application", subtype="pdf", filename="receipt_99.pdf")
    _write_emlx(version_dir, gmail_all_url, 46652, msg_inbox, partial=False)
    _insert_message(index_path, 46652, 1, now_utc - timedelta(hours=2), label_mailboxes=(2,))

    # 2. Chinese EWS Junk message with .partial.emlx and HTML-only body
    msg_junk = EmailMessage()
    msg_junk["Subject"] = "域名续费最后提醒"
    msg_junk["From"] = "Registrar <renew@nic.example>"
    msg_junk["To"] = "me@example.com"
    msg_junk.add_alternative("<html><body><p>您的域名将于 <b>2026-12-03</b> 到期。</p></body></html>", subtype="html")
    _write_emlx(version_dir, ews_junk_url, 46653, msg_junk, partial=True)
    _insert_message(index_path, 46653, 3, now_utc - timedelta(hours=1))

    # 3. Sent message must be skipped
    msg_sent = EmailMessage()
    msg_sent["Subject"] = "My own reply"
    msg_sent["From"] = "Me <me@example.com>"
    msg_sent.set_content("Sent message body")
    _write_emlx(version_dir, ews_sent_url, 46654, msg_sent)
    _insert_message(index_path, 46654, 4, now_utc - timedelta(minutes=30))

    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root), APPLE_MAIL_INCLUDE_JUNK="true")
    accepted = apple_mail.collect(cfg, db)
    assert accepted == 2

    rows = {row["message_id"]: row for row in db.rows("SELECT * FROM raw_items WHERE source='email' ORDER BY message_id")}
    assert set(rows) == {"apple_mail:V10:46652", "apple_mail:V10:46653"}

    r_inbox = rows["apple_mail:V10:46652"]
    extra_inbox = json.loads(r_inbox["extra_json"])
    assert extra_inbox["sender_name"] == "Billing"
    assert extra_inbox["sender_domain"] == "stripe.com"
    assert extra_inbox["has_list_unsubscribe"] is True
    assert extra_inbox["is_reply_or_thread"] is True
    assert extra_inbox["recipient_count"] == 2
    assert extra_inbox["attachments"] == ["receipt_99.pdf"]
    assert extra_inbox["mail_folder"] == "INBOX"
    assert "in_junk" not in extra_inbox

    r_junk = rows["apple_mail:V10:46653"]
    extra_junk = json.loads(r_junk["extra_json"])
    assert extra_junk["in_junk"] is True
    assert extra_junk["mail_folder"] == "垃圾邮件"
    assert "2026-12-03" in r_junk["content"]

    rendered_junk = llm_content(r_junk)
    assert "系统垃圾箱(待LLM复核防误杀)" in rendered_junk
    assert "文件夹(垃圾邮件)" in rendered_junk

    # Cursor advanced to max ROWID (46654, including skipped Sent row)
    assert json.loads(db.cursor("email", "apple_mail/local")) == {"version": "V10", "last_rowid": 46654}


def test_apple_mail_include_junk_false_and_incremental_rowid_cursor(settings, db, tmp_path: Path):
    mail_root = tmp_path / "Mail"
    version_dir, index_path = _create_mail_store(mail_root, "V10")
    now_utc = datetime.now(timezone.utc)

    inbox_url = f"ews://ACCT-1/{quote('收件箱')}"
    junk_url = f"ews://ACCT-1/{quote('垃圾邮件')}"
    _add_mailbox(index_path, 1, inbox_url)
    _add_mailbox(index_path, 2, junk_url)

    old_msg = EmailMessage()
    old_msg["Subject"] = "去年旧邮件"
    old_msg["From"] = "old@example.com"
    old_msg.set_content("Too old for initial 36h lookback")
    _write_emlx(version_dir, inbox_url, 10, old_msg)
    _insert_message(index_path, 10, 1, now_utc - timedelta(hours=72))

    recent_msg = EmailMessage()
    recent_msg["Subject"] = "今日收件箱通知"
    recent_msg["From"] = "news@example.com"
    recent_msg.set_content("Recent body")
    _write_emlx(version_dir, inbox_url, 20, recent_msg)
    _insert_message(index_path, 20, 1, now_utc - timedelta(hours=2))

    junk_msg = EmailMessage()
    junk_msg["Subject"] = "垃圾箱推广"
    junk_msg["From"] = "ads@example.com"
    junk_msg.set_content("Promo body")
    _write_emlx(version_dir, junk_url, 21, junk_msg)
    _insert_message(index_path, 21, 2, now_utc - timedelta(hours=1))

    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root), APPLE_MAIL_INCLUDE_JUNK="false")
    assert apple_mail.collect(cfg, db) == 1
    assert [r["message_id"] for r in db.rows("SELECT message_id FROM raw_items")] == ["apple_mail:V10:20"]
    assert json.loads(db.cursor("email", "apple_mail/local")) == {"version": "V10", "last_rowid": 21}

    # Second run with no new mail inserts 0
    assert apple_mail.collect(cfg, db) == 0

    # Insert new message after cursor
    new_msg = EmailMessage()
    new_msg["Subject"] = "新到达重要提醒"
    new_msg["From"] = "alert@example.com"
    new_msg.set_content("New arrival")
    _write_emlx(version_dir, inbox_url, 22, new_msg)
    _insert_message(index_path, 22, 1, now_utc)

    assert apple_mail.collect(cfg, db) == 1
    assert json.loads(db.cursor("email", "apple_mail/local")) == {"version": "V10", "last_rowid": 22}


def test_apple_mail_missing_emlx_falls_back_to_index_metadata(settings, db, tmp_path: Path):
    mail_root = tmp_path / "Mail"
    _, index_path = _create_mail_store(mail_root, "V10")
    now_utc = datetime.now(timezone.utc)
    _add_mailbox(index_path, 1, "imap://ACCT-1/INBOX")
    _insert_message(
        index_path,
        3001,
        1,
        now_utc - timedelta(minutes=10),
        subject_text="Re: 仅索引摘要邮件",
        sender_addr="alice@partner.org",
        sender_name="Alice",
        summary_text="本地尚未缓存 emlx 正文时的索引摘要。",
    )

    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", APPLE_MAIL_ROOT=str(mail_root))
    assert apple_mail.collect(cfg, db) == 1
    row = db.rows("SELECT * FROM raw_items WHERE source='email'")[0]
    assert row["content"] == "Re: 仅索引摘要邮件\n本地尚未缓存 emlx 正文时的索引摘要。"
    extra = json.loads(row["extra_json"])
    assert extra["emlx_missing"] is True
    assert extra["sender_domain"] == "partner.org"
    assert extra["is_reply_or_thread"] is True


def test_apple_mail_permission_error_marks_watermark_and_collect_dispatch(settings, db, monkeypatch, tmp_path: Path):
    cfg = _configure(settings, APPLE_MAIL_ENABLED="true", MEMORY_VECTOR_ENABLED="false")
    monkeypatch.setattr(apple_mail, "find_mail_store", lambda *_args, **_kwargs: (_ for _ in ()).throw(PermissionError("denied")))

    assert apple_mail.collect(cfg, db) == 0
    mark = db.rows("SELECT error FROM channel_watermarks WHERE source='email' AND channel_id='apple_mail/local'")[0]
    assert "完全磁盘访问权限" in mark["error"]

    # Verify collect.run dispatches apple_mail only when enabled
    config_dir = cfg.root / "config"
    config_dir.mkdir(exist_ok=True)
    (config_dir / "channels.yaml").write_text("rss_sources: []\n")
    (config_dir / "email_accounts.yaml").write_text("accounts: []\napple_mail:\n  enabled: false\n")

    disabled_cfg = _configure(settings, APPLE_MAIL_ENABLED="", MEMORY_VECTOR_ENABLED="false")
    disabled_result = run_collect(disabled_cfg)
    assert "apple_mail" not in disabled_result

    enabled_result = run_collect(cfg)
    assert enabled_result["apple_mail"] == 0
