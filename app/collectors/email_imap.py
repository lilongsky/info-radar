from __future__ import annotations

import base64
import json
import logging
import re
from datetime import datetime, timezone
from email.utils import parseaddr

from imap_tools import AND, MailBox

from ..config import Settings
from ..db import Database
from ..pipeline.ingest import ingest
from ..schemas import CollectedItem, ImageRef
from ..security import MAX_IMAGE_BYTES
from .rss import _parse_html

log = logging.getLogger(__name__)
_THREAD_SUBJECT = re.compile(r"^(?:re|fwd|fw|回复|转发)\s*[:：]", re.IGNORECASE)
_IMAGE_TYPES = {"image/png", "image/jpeg", "image/webp"}


def _image_ref(ctype: str, data: object) -> ImageRef | None:
    if ctype not in _IMAGE_TYPES or not isinstance(data, bytes) or not 0 < len(data) <= MAX_IMAGE_BYTES:
        return None
    encoded = base64.b64encode(data).decode("ascii")
    return ImageRef(ref=f"data:{ctype};base64,{encoded}")


def _header_value(headers: dict[str, object], name: str) -> str:
    value = headers.get(name)
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (list, tuple)):
        for item in value:
            if isinstance(item, str) and item.strip():
                return item.strip()
    return ""


def _recipient_count(message: object) -> int:
    seen: set[str] = set()
    for field in ("to", "cc"):
        raw = getattr(message, field, None)
        entries = (raw,) if isinstance(raw, str) else (raw if isinstance(raw, (list, tuple, set)) else ())
        for entry in entries:
            text = getattr(entry, "email", entry) if not isinstance(entry, str) else entry
            if isinstance(text, str) and (cleaned := text.strip().casefold()):
                seen.add(cleaned)
    return len(seen)


def _email_extra(message: object, subject: str, sender: str) -> dict:
    from_values = getattr(message, "from_values", None)
    raw_name = getattr(from_values, "name", "") if from_values is not None else ""
    raw_email = getattr(from_values, "email", "") if from_values is not None else ""
    parsed_name, parsed_addr = parseaddr(sender or "")
    sender_name = (raw_name or parsed_name or "").strip()[:120]
    email_addr = (raw_email or parsed_addr or "").strip()
    sender_domain = email_addr.partition("@")[2].strip().casefold()[:120] if "@" in email_addr else ""

    raw_headers = getattr(message, "headers", None)
    headers = {
        str(key).casefold(): value
        for key, value in raw_headers.items()
    } if isinstance(raw_headers, dict) else {}

    extra: dict[str, object] = {}
    if sender_name:
        extra["sender_name"] = sender_name
    if sender_domain:
        extra["sender_domain"] = sender_domain
    if "list-unsubscribe" in headers or "list-id" in headers:
        extra["has_list_unsubscribe"] = True
    if precedence := _header_value(headers, "precedence").casefold():
        extra["precedence"] = precedence[:40]
    if (auto_submitted := _header_value(headers, "auto-submitted").casefold()) and auto_submitted != "no":
        extra["auto_submitted"] = auto_submitted[:60]
    if "in-reply-to" in headers or "references" in headers or _THREAD_SUBJECT.match(subject.strip()):
        extra["is_reply_or_thread"] = True
    if count := _recipient_count(message):
        extra["recipient_count"] = count
    attachments = [
        name[:120]
        for att in (getattr(message, "attachments", None) or ())
        if isinstance(name := getattr(att, "filename", None), str) and (name := name.strip())
    ][:10]
    if attachments:
        extra["attachments"] = attachments
    if subject.strip():
        extra["email_subject"] = subject.strip()[:300]
    return extra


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
                    html = getattr(message, "html", "") or ""
                    parsed_html = _parse_html(html) if html else None
                    body = message.text or (parsed_html.text if parsed_html else "")
                    extra = _email_extra(message, subject, sender)
                    if parsed_html and parsed_html.images:
                        extra["remote_images"] = [{"url": img["url"], "alt": img["alt"]}
                                                  for img in parsed_html.images[:4]]
                    images = []
                    for attachment in getattr(message, "attachments", None) or ():
                        ctype = getattr(attachment, "content_type", "")
                        if ctype not in _IMAGE_TYPES:
                            continue
                        try:
                            image = _image_ref(ctype, attachment.payload)
                        except (OSError, TypeError, ValueError) as error:
                            log.warning("Skipping invalid email image (%s)", type(error).__name__)
                            continue
                        if image:
                            images.append(image)
                            if len(images) == 4:
                                break
                    stamp = message.date or datetime.now(timezone.utc)
                    if stamp.utcoffset() is None:
                        stamp = stamp.replace(tzinfo=timezone.utc)
                    items.append(CollectedItem(
                        source="email", channel_id=channel, channel_name=spec["id"],
                        message_id=f"{epoch}:{uid}", author=sender[:250], timestamp=stamp,
                        content=(subject + "\n" + body)[:120_000],
                        extra=extra, images=images,
                        batch_meta={"expected_interval_hours": hours},
                    ))
                accepted += len(ingest(items, settings, db, allow_vision=allow_vision, strict_media=False))
                db.mark_source("email", channel, spec["id"], hours,
                               cursor=json.dumps({"epoch": epoch, "uid": high}))
            except Exception as error:
                log.warning("Email folder %s failed (%s)", channel, type(error).__name__)
                db.mark_source("email", channel, spec["id"], hours,
                               error=f"邮箱文件夹采集失败（{type(error).__name__}）")
    return accepted
