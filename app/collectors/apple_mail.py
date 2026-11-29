from __future__ import annotations

import email
import email.policy
import json
import logging
import os
import re
import shutil
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.utils import getaddresses, parseaddr
from pathlib import Path
from urllib.parse import unquote, urlsplit

from ..config import Settings
from ..db import Database
from ..pipeline.ingest import ingest
from ..schemas import CollectedItem, ImageRef
from .email_imap import _IMAGE_TYPES, _image_ref, blocked
from .rss import _parse_html

log = logging.getLogger(__name__)

APPLE_MAIL_CHANNEL_ID = "apple_mail/local"
APPLE_MAIL_CHANNEL_NAME = "Apple Mail"
_VERSION_DIR = re.compile(r"^V(\d+)$")
_THREAD_SUBJECT = re.compile(r"^(?:re|fwd|fw|回复|转发)\s*[:：]", re.IGNORECASE)

_INBOX_EXACT = frozenset({"inbox", "收件箱", "订阅邮件", "newsletters", "newsletter"})
_INBOX_PREFIXES = ("inbox/", "收件箱/")
_JUNK_NAMES = frozenset({"junk", "junk email", "spam", "bulk mail", "垃圾邮件", "广告邮件"})
_SENT_NAMES = frozenset({"sent", "sent items", "sent messages", "已发送邮件", "[gmail]/已发邮件"})
_HARD_EXCLUDED_EXACT = frozenset({
    "drafts", "草稿", "草稿箱", "[gmail]/草稿",
    "trash", "deleted items", "deleted messages", "已删除邮件", "[gmail]/已删除邮件",
    "outbox", "发件箱", "sendlater",
    "calendar", "contacts", "tasks", "任务", "notes", "注释", "journal", "日记",
    "对话历史记录", "conversation history", "同步问题", "病毒文件夹", "rss 订阅",
})
_HARD_EXCLUDED_PREFIXES = ("calendar/", "同步问题/", "deleted ", "已删除")


def _config_flag(settings: Settings, env_name: str, config: dict | None, key: str, default: bool) -> bool:
    raw = settings.get(env_name, "").strip()
    if raw:
        return settings.flag(env_name, default)
    if isinstance(config, dict) and key in config:
        return bool(config[key])
    return default


def _config_int(config: dict | None, key: str, default: int, *, minimum: int = 1) -> int:
    if isinstance(config, dict) and key in config:
        try:
            return max(minimum, int(config[key]))
        except (TypeError, ValueError):
            return default
    return default


def is_enabled(settings: Settings, config: dict | None = None) -> bool:
    return _config_flag(settings, "APPLE_MAIL_ENABLED", config, "enabled", False)


def _decode_folder(mailbox_url: str) -> str:
    return unquote(urlsplit(mailbox_url).path.strip("/"))


def _is_inbox_folder(folder: str) -> bool:
    lowered = folder.strip().casefold()
    return lowered in _INBOX_EXACT or lowered.startswith(_INBOX_PREFIXES)


def _is_junk_folder(folder: str) -> bool:
    lowered = folder.strip().casefold()
    if not lowered:
        return False
    tail = lowered.rsplit("/", 1)[-1]
    return lowered in _JUNK_NAMES or tail in _JUNK_NAMES


def _is_sent_folder(folder: str) -> bool:
    lowered = folder.strip().casefold()
    tail = lowered.rsplit("/", 1)[-1]
    return lowered in _SENT_NAMES or tail in _SENT_NAMES


def _is_hard_excluded(folder: str) -> bool:
    lowered = folder.strip().casefold()
    if not lowered:
        return False
    tail = lowered.rsplit("/", 1)[-1]
    return (
        lowered in _HARD_EXCLUDED_EXACT
        or tail in _HARD_EXCLUDED_EXACT
        or lowered.startswith(_HARD_EXCLUDED_PREFIXES)
    )


def _classify_folders(
    primary_folder: str,
    label_folders: list[str],
    *,
    include_junk: bool,
) -> tuple[bool, bool, str]:
    effective = [folder for folder in (primary_folder, *label_folders) if folder]
    if not effective or any(_is_hard_excluded(folder) for folder in effective):
        return False, False, ""
    has_inbox = any(_is_inbox_folder(folder) for folder in effective)
    has_junk = any(_is_junk_folder(folder) for folder in effective)
    if not has_inbox and any(_is_sent_folder(folder) for folder in effective):
        return False, False, ""
    if not has_inbox and not (include_junk and has_junk):
        return False, False, ""
    if has_inbox:
        display = next(folder for folder in effective if _is_inbox_folder(folder))
        return True, False, display
    display = next(folder for folder in effective if _is_junk_folder(folder))
    return True, True, display


def find_mail_store(mail_root: Path | None = None) -> tuple[str, Path, Path] | None:
    root = (mail_root or (Path.home() / "Library" / "Mail")).expanduser()
    if not root.exists():
        return None
    candidates: list[tuple[int, str, Path, Path]] = []
    with os.scandir(root) as entries:
        for entry in entries:
            if not entry.is_dir() or not (match := _VERSION_DIR.match(entry.name)):
                continue
            version_dir = Path(entry.path)
            index_path = version_dir / "MailData" / "Envelope Index"
            if index_path.is_file():
                candidates.append((int(match[1]), entry.name, version_dir, index_path))
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    _, version_name, version_dir, index_path = candidates[0]
    return version_name, version_dir, index_path


@contextmanager
def _open_envelope_index(index_path: Path):
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{index_path}?mode=ro", uri=True, timeout=5)
        conn.execute("SELECT 1 FROM messages LIMIT 1").fetchone()
    except sqlite3.OperationalError:
        if conn is not None:
            conn.close()
            conn = None
    if conn is not None:
        try:
            yield conn
        finally:
            conn.close()
        return

    with tempfile.TemporaryDirectory(prefix="apple_mail_idx_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        for suffix in ("", "-wal", "-shm"):
            src = Path(str(index_path) + suffix)
            if src.exists():
                shutil.copy2(src, tmp_root / src.name)
        snap = sqlite3.connect(f"file:{tmp_root / index_path.name}?mode=ro", uri=True, timeout=5)
        try:
            yield snap
        finally:
            snap.close()


def locate_emlx(version_dir: Path, mailbox_url: str, rowid: int) -> Path | None:
    parsed = urlsplit(mailbox_url)
    account_uuid = parsed.netloc
    segments = [unquote(seg) for seg in parsed.path.strip("/").split("/") if seg]
    if not account_uuid or not segments:
        return None
    mbox_dir = version_dir / account_uuid
    for seg in segments:
        mbox_dir = mbox_dir / f"{seg}.mbox"
    if not mbox_dir.is_dir():
        return None

    rel_parts = ["Data", *(reversed(str(rowid // 1000)) if rowid >= 1000 else ()), "Messages"]
    bases = [mbox_dir]
    try:
        bases.extend(entry for entry in mbox_dir.iterdir() if entry.is_dir())
    except OSError:
        pass
    for base in bases:
        msg_dir = base.joinpath(*rel_parts)
        for ext in (".emlx", ".partial.emlx"):
            candidate = msg_dir / f"{rowid}{ext}"
            if candidate.is_file():
                return candidate
    for ext in (".emlx", ".partial.emlx"):
        if match := next(mbox_dir.rglob(f"{rowid}{ext}"), None):
            if match.is_file():
                return match
    return None


def _header_str(msg: email.message.Message, name: str) -> str:
    try:
        value = msg.get(name)
        return str(value).strip() if value is not None else ""
    except Exception:
        return ""


def _decode_part(part: email.message.Message) -> str:
    try:
        content = part.get_content()
        if isinstance(content, str):
            return content
    except Exception:
        pass
    payload = part.get_payload(decode=True)
    if not isinstance(payload, (bytes, bytearray)):
        return ""
    charset = part.get_content_charset() or "utf-8"
    try:
        return bytes(payload).decode(charset, errors="replace")
    except LookupError:
        return bytes(payload).decode("utf-8", errors="replace")


def parse_emlx_bytes(raw: bytes, *, images: list[ImageRef] | None = None) -> tuple[str, str, str, dict]:
    first_nl = raw.find(b"\n")
    payload = raw
    if first_nl != -1:
        prefix = raw[:first_nl].strip()
        if prefix.isdigit():
            byte_len = int(prefix)
            payload = raw[first_nl + 1 : first_nl + 1 + byte_len]
    msg = email.message_from_bytes(payload, policy=email.policy.default)

    subject = _header_str(msg, "Subject")
    sender = _header_str(msg, "From")
    parsed_name, parsed_addr = parseaddr(sender)
    sender_name = parsed_name.strip()[:120]
    sender_domain = parsed_addr.partition("@")[2].strip().casefold()[:120] if "@" in parsed_addr else ""

    plain_parts: list[str] = []
    html_parts: list[str] = []
    attachments: list[str] = []
    parts = msg.walk() if msg.is_multipart() else (msg,)
    for part in parts:
        if part.is_multipart():
            continue
        disposition = (part.get_content_disposition() or "").casefold()
        filename = ""
        try:
            filename = (part.get_filename() or "").strip()
        except Exception:
            filename = ""
        if filename:
            attachments.append(filename[:120])
        ctype = part.get_content_type()
        if images is not None and len(images) < 4 and ctype in _IMAGE_TYPES:
            try:
                image = _image_ref(ctype, part.get_payload(decode=True))
            except (OSError, TypeError, ValueError) as error:
                log.warning("Skipping invalid Apple Mail image (%s)", type(error).__name__)
            else:
                if image:
                    images.append(image)
        if disposition == "attachment":
            continue
        if ctype == "text/plain":
            if text := _decode_part(part).strip():
                plain_parts.append(text)
        elif ctype == "text/html":
            if html := _decode_part(part).strip():
                html_parts.append(html)

    parsed_html = _parse_html("\n".join(html_parts)) if html_parts else None
    body = "\n".join(plain_parts).strip()
    if not body and parsed_html:
        body = parsed_html.text.strip()

    extra: dict[str, object] = {}
    if parsed_html and parsed_html.images:
        extra["remote_images"] = [{"url": img["url"], "alt": img["alt"]} for img in parsed_html.images[:4]]
    if sender_name:
        extra["sender_name"] = sender_name
    if sender_domain:
        extra["sender_domain"] = sender_domain
    if msg.get("List-Unsubscribe") is not None or msg.get("List-Id") is not None:
        extra["has_list_unsubscribe"] = True
    if precedence := _header_str(msg, "Precedence").casefold():
        extra["precedence"] = precedence[:40]
    if (auto_submitted := _header_str(msg, "Auto-Submitted").casefold()) and auto_submitted != "no":
        extra["auto_submitted"] = auto_submitted[:60]
    if (
        msg.get("In-Reply-To") is not None
        or msg.get("References") is not None
        or _THREAD_SUBJECT.match(subject)
    ):
        extra["is_reply_or_thread"] = True

    recipient_headers = [value for name in ("To", "Cc") if (value := _header_str(msg, name))]
    if recipient_headers:
        recipients = {
            addr.strip().casefold()
            for _, addr in getaddresses(recipient_headers)
            if addr and addr.strip()
        }
        if recipients:
            extra["recipient_count"] = len(recipients)
    if attachments:
        extra["attachments"] = list(dict.fromkeys(attachments))[:10]
    if subject:
        extra["email_subject"] = subject[:300]
    return subject, sender, body, extra


def _fallback_from_row(row: sqlite3.Row) -> tuple[str, str, str, dict]:
    subject = str(row["db_subject"] or "").strip()
    addr = str(row["db_sender_addr"] or "").strip()
    name = str(row["db_sender_name"] or "").strip()
    sender = f"{name} <{addr}>" if name and addr else (addr or name)
    body = str(row["db_summary"] or "").strip()
    extra: dict[str, object] = {"emlx_missing": True}
    if name:
        extra["sender_name"] = name[:120]
    if "@" in addr:
        extra["sender_domain"] = addr.partition("@")[2].strip().casefold()[:120]
    if row["list_id_hash"] is not None or row["unsubscribe_type"] is not None:
        extra["has_list_unsubscribe"] = True
    if subject and _THREAD_SUBJECT.match(subject):
        extra["is_reply_or_thread"] = True
    if subject:
        extra["email_subject"] = subject[:300]
    return subject, sender, body, extra


def _load_cursor(raw: str | None, version: str) -> int | None:
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(parsed, dict) or parsed.get("version") != version:
        return None
    try:
        return max(0, int(parsed.get("last_rowid", 0)))
    except (TypeError, ValueError):
        return None


def collect(
    settings: Settings,
    db: Database,
    config: dict | None = None,
    filters: dict | None = None,
    *,
    allow_vision: bool = True,
) -> int:
    if not is_enabled(settings, config):
        return 0

    hours = None
    if isinstance(config, dict) and config.get("expected_interval_hours") is not None:
        try:
            hours = float(config["expected_interval_hours"])
        except (TypeError, ValueError):
            hours = 24.0
    else:
        hours = 24.0

    root_override = settings.get("APPLE_MAIL_ROOT", "").strip() or (
        config.get("mail_root") if isinstance(config, dict) else None
    )
    mail_root = Path(root_override) if isinstance(root_override, str) and root_override.strip() else None
    include_junk = _config_flag(settings, "APPLE_MAIL_INCLUDE_JUNK", config, "include_junk", True)
    lookback_hours = _config_int(config, "initial_lookback_hours", 36)
    batch_limit = _config_int(config, "limit", 200)

    try:
        store = find_mail_store(mail_root)
    except PermissionError:
        db.mark_source(
            "email", APPLE_MAIL_CHANNEL_ID, APPLE_MAIL_CHANNEL_NAME, hours,
            error="缺少完全磁盘访问权限，无法只读 Apple Mail（请在系统设置中授权）",
        )
        return 0

    if store is None:
        db.mark_source(
            "email", APPLE_MAIL_CHANNEL_ID, APPLE_MAIL_CHANNEL_NAME, hours,
            error="未找到本机 Apple Mail 邮件目录",
        )
        return 0

    version, version_dir, index_path = store
    try:
        with _open_envelope_index(index_path) as conn:
            conn.row_factory = sqlite3.Row
            mailboxes = {
                int(row["ROWID"]): (str(row["url"] or ""), _decode_folder(str(row["url"] or "")))
                for row in conn.execute("SELECT ROWID, url FROM mailboxes")
            }
            has_labels = bool(
                conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='labels'").fetchone()
            )
            last_rowid = _load_cursor(db.cursor("email", APPLE_MAIL_CHANNEL_ID), version)
            max_rowid = int(conn.execute("SELECT coalesce(MAX(ROWID), 0) FROM messages").fetchone()[0])

            select_cols = """
                SELECT m.ROWID, m.mailbox, m.date_received,
                       coalesce(s.subject, '') AS db_subject,
                       coalesce(a.address, '') AS db_sender_addr,
                       coalesce(a.comment, '') AS db_sender_name,
                       coalesce(sm.summary, '') AS db_summary,
                       m.list_id_hash, m.unsubscribe_type
                FROM messages m
                LEFT JOIN subjects s ON s.ROWID = m.subject
                LEFT JOIN addresses a ON a.ROWID = m.sender
                LEFT JOIN summaries sm ON sm.ROWID = m.summary
            """
            if last_rowid is None:
                cutoff_ts = int((datetime.now(timezone.utc) - timedelta(hours=lookback_hours)).timestamp())
                rows = conn.execute(
                    f"{select_cols} WHERE m.deleted = 0 AND m.date_received >= ? ORDER BY m.ROWID DESC LIMIT ?",
                    (cutoff_ts, batch_limit),
                ).fetchall()
                rows = list(reversed(rows))
                high = max_rowid
            else:
                rows = conn.execute(
                    f"{select_cols} WHERE m.deleted = 0 AND m.ROWID > ? ORDER BY m.ROWID ASC LIMIT ?",
                    (last_rowid, batch_limit),
                ).fetchall()
                high = max([last_rowid, *(int(row["ROWID"]) for row in rows)])

            labels_by_msg: dict[int, list[str]] = {}
            if has_labels and rows:
                rowids = [int(row["ROWID"]) for row in rows]
                marks = ",".join("?" for _ in rowids)
                for lbl in conn.execute(
                    f"SELECT message_id, mailbox_id FROM labels WHERE message_id IN ({marks})",
                    tuple(rowids),
                ):
                    mb = mailboxes.get(int(lbl["mailbox_id"]))
                    if mb and mb[1]:
                        labels_by_msg.setdefault(int(lbl["message_id"]), []).append(mb[1])

            items: list[CollectedItem] = []
            for row in rows:
                rowid = int(row["ROWID"])
                mailbox_url, primary_folder = mailboxes.get(int(row["mailbox"] or 0), ("", ""))
                eligible, in_junk, display_folder = _classify_folders(
                    primary_folder,
                    labels_by_msg.get(rowid, []),
                    include_junk=include_junk,
                )
                if not eligible:
                    continue

                emlx_path = locate_emlx(version_dir, mailbox_url, rowid)
                parsed = None
                images: list[ImageRef] = []
                if emlx_path is not None:
                    try:
                        parsed = parse_emlx_bytes(emlx_path.read_bytes(), images=images)
                    except PermissionError:
                        raise
                    except Exception as error:
                        log.warning("Failed to parse Apple Mail emlx %s (%s)", rowid, type(error).__name__)
                        images.clear()

                subject, sender, body, extra = parsed if parsed is not None else _fallback_from_row(row)
                if blocked(subject, sender, filters or {}):
                    continue

                extra["mail_source"] = "apple_mail"
                if display_folder:
                    extra["mail_folder"] = display_folder[:80]
                if in_junk:
                    extra["in_junk"] = True

                raw_ts = row["date_received"]
                try:
                    stamp = datetime.fromtimestamp(float(raw_ts), tz=timezone.utc) if raw_ts else datetime.now(timezone.utc)
                except (TypeError, ValueError, OSError):
                    stamp = datetime.now(timezone.utc)

                items.append(CollectedItem(
                    source="email",
                    channel_id=APPLE_MAIL_CHANNEL_ID,
                    channel_name=APPLE_MAIL_CHANNEL_NAME,
                    message_id=f"apple_mail:{version}:{rowid}",
                    author=sender[:250],
                    timestamp=stamp,
                    content=(subject + "\n" + body)[:120_000],
                    extra=extra,
                    images=images,
                    batch_meta={"expected_interval_hours": hours},
                ))
    except PermissionError:
        db.mark_source(
            "email", APPLE_MAIL_CHANNEL_ID, APPLE_MAIL_CHANNEL_NAME, hours,
            error="缺少完全磁盘访问权限，无法只读 Apple Mail（请在系统设置中授权）",
        )
        return 0

    accepted = len(ingest(items, settings, db, allow_vision=allow_vision, strict_media=False))
    db.mark_source(
        "email", APPLE_MAIL_CHANNEL_ID, APPLE_MAIL_CHANNEL_NAME, hours,
        cursor=json.dumps({"version": version, "last_rowid": high}),
    )
    return accepted
