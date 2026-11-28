from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from imap_tools import AND, MailBox

from ..config import Settings
from ..db import Database
from ..pipeline.ingest import ingest
from ..schemas import IngestItem
from .rss import plain_text

log = logging.getLogger(__name__)


def blocked(subject: str | None, sender: str | None, filters: dict) -> bool:
    subject_text, sender_text = (subject or "").casefold(), (sender or "").casefold()
    return (any(word.casefold() in subject_text for word in filters.get("skip_subject_keywords", []))
            or any(fragment.casefold() in sender_text for fragment in filters.get("skip_sender_patterns", [])))


def account_credentials(settings: Settings, spec: dict) -> tuple[str, str] | None:
    password = settings.get(spec["password_env"])
    username = spec.get("username", "").strip()
    if (not password or not username or username.startswith("{{")
            or username in {"your_qq@qq.com", "your_name@gmail.com"}):
        return None
    return username, password


def _load_cursor(raw: str | None, epoch: int) -> int:
    if not raw:
        return 0
    try:
        previous = json.loads(raw)
    except ValueError:
        return 0
    if not isinstance(previous, dict) or previous.get("epoch") != epoch:
        return 0
    try:
        return max(0, int(previous.get("uid", 0)))
    except (TypeError, ValueError):
        return 0


def collect_account(settings: Settings, db: Database, spec: dict, filters: dict, connect=MailBox, *,
                    allow_vision: bool = True) -> int:
    credentials = account_credentials(settings, spec)
    if not credentials:
        return 0
    folders = spec.get("folders", ["INBOX"])
    hours = spec.get("expected_interval_hours")
    accepted = 0
    try:
        client = connect(spec["host"], port=spec.get("port", 993), timeout=20).login(
            *credentials, initial_folder=None
        )
    except Exception as error:
        log.warning("Email IMAP login failed for %s (%s)", spec["id"], type(error).__name__)
        for folder in folders:
            db.mark_source("email", f"{spec['id']}/{folder}", spec["id"], hours,
                           error=f"邮箱连接或登录失败（{type(error).__name__}）")
        return 0
    with client as mailbox:
        for folder in folders:
            channel = f"{spec['id']}/{folder}"
            try:
                mailbox.folder.set(folder, readonly=True)
                status = mailbox.folder.status(folder, ("UIDVALIDITY",))
                uidvalidity = status.get("UIDVALIDITY") or status.get("uidvalidity")
                if uidvalidity is None:
                    raise ValueError("Missing IMAP UIDVALIDITY")
                epoch = int(uidvalidity)
                cursor = db.cursor("email", channel)
                last = _load_cursor(cursor, epoch)
                high = last
                items = []
                fetch_kwargs = {"mark_seen": False, "limit": 100}
                if cursor is None:
                    fetch_kwargs["reverse"] = True
                for message in mailbox.fetch(AND(uid=f"{last+1}:*"), **fetch_kwargs):
                    if message.uid is None:
                        continue
                    uid = int(message.uid)
                    if uid <= last:
                        continue
                    high = max(high, uid)
                    subject = message.subject or ""
                    sender = message.from_ or ""
                    if blocked(subject, sender, filters):
                        continue
                    body = message.text or plain_text(message.html or "")
                    stamp = message.date or datetime.now(timezone.utc)
                    if stamp.utcoffset() is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    items.append(IngestItem(
                        source="email", channel_id=channel, channel_name=spec["id"],
                        message_id=f"{epoch}:{uid}", author=sender[:250], timestamp=stamp,
                        content=(subject + "\n" + body)[:120_000],
                        batch_meta={"expected_interval_hours": hours},
                    ))
                accepted += len(ingest(items, settings, db, allow_vision=allow_vision))
                db.mark_source("email", channel, spec["id"], hours,
                               cursor=json.dumps({"epoch": epoch, "uid": high}))
            except Exception as error:
                log.warning("Email folder %s failed (%s)", channel, type(error).__name__)
                db.mark_source("email", channel, spec["id"], hours,
                               error=f"邮箱文件夹采集失败（{type(error).__name__}）")
    return accepted
