"""Read-only IMAP and Apple Mail (.emlx) collector emitting LOCAL-scoped artifacts and actions."""

from __future__ import annotations

import email, email.policy, hashlib, imaplib, json, os, re, ssl, time
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from inforadar.adapters.sources.common import (
    CollectResult, build_artifact_envelope, clean_text, normalize_timestamp_ms,
    now_ms, outbound_ssl_context, parse_html_rich,
)
from inforadar.contracts.artifact import ArtifactEnvelope, ArtifactScope
from inforadar.contracts.sources import EmailActionItem, SourceFeedRecord
from inforadar.ports.source_config import SourceConfigStorePort

SOURCE = "email"
_IMAP_CURSOR_PREFIX = "cursor:email:imap:"
_APPLE_MAIL_CURSOR_KEY = "cursor:email:apple_mail:inbox"
_SAFE_PASSWORD_ENV_PREFIXES = ("EMAIL_", "MAIL_", "IMAP_", "INFORADAR_MAIL_")
_EXCLUDED_MBOXES = frozenset({"trash", "deleted items", "deleted messages", "已删除邮件", "[gmail]/已删除邮件", "drafts", "草稿", "草稿箱", "[gmail]/草稿", "outbox", "发件箱", "sendlater", "sent", "sent items", "sent messages", "已发送邮件", "[gmail]/已发邮件"})
_JUNK_MBOXES = frozenset({"junk", "junk email", "spam", "bulk mail", "垃圾邮件", "广告邮件"})
_VERSION_DIR_RE = re.compile(r"^V(\d+)$")
_AMOUNT_RE = re.compile(r"(?:[¥￥$]\s*\d+(?:,\d{3})*(?:\.\d{1,2})?|(?:CNY|RMB|USD)\s*\d+(?:,\d{3})*(?:\.\d{1,2})?|\d+(?:,\d{3})*(?:\.\d{1,2})?\s*元)", re.I)
_DEADLINE_RE = re.compile(r"(?:截止|到期|逾期|最晚|请于|before|due(?:\s+by|\s+on)?)\s*[:：]?\s*(\d{4}[-/年]\d{1,2}[-/月]\d{1,2}日?|\d{1,2}月\d{1,2}日)", re.I)
_KIND_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("bill", re.compile(r"账单|还款|缴费|续费|扣款|发票|付款|应付|bill|invoice|payment due", re.I)),
    ("verification", re.compile(r"验证码|安全提醒|异常登录|新设备登录|verification code|one-time code|security alert", re.I)),
    ("deadline", re.compile(r"截止|到期|逾期|待办|请及时|deadline|expires?\b|action required", re.I)),
)
_APPLE_MAIL_SCRIPT = (
    'tell application "Mail"\n  set outLines to {}\n  set inboxMsgs to messages of inbox\n'
    '  set totalCount to count of inboxMsgs\n  if totalCount > __LIMIT__ then set totalCount to __LIMIT__\n'
    '  repeat with i from 1 to totalCount\n    set m to item i of inboxMsgs\n'
    '    set end of outLines to ((id of m) as string) & "|||" & ((subject of m) as string) & "|||" & ((sender of m) as string) & "|||" & ((date received of m) as string) & "|||" & ((content of m) as string)\n'
    '  end repeat\n  set AppleScript\'s text item delimiters to "\\n<<<MSG_END>>>\\n"\n  return outLines as string\nend tell'
)


def _extract_email_body(msg: email.message.Message) -> str:
    plain, html = [], []
    for part in (msg.walk() if msg.is_multipart() else (msg,)):
        if part.is_multipart() or (part.get_content_disposition() or "").lower() == "attachment":
            continue
        payload = part.get_payload(decode=True)
        if not isinstance(payload, (bytes, bytearray)):
            continue
        try:
            decoded = bytes(payload).decode(part.get_content_charset() or "utf-8", errors="replace")
        except LookupError:
            decoded = bytes(payload).decode("utf-8", errors="replace")
        if part.get_content_type() == "text/plain":
            plain.append(decoded)
        elif part.get_content_type() == "text/html":
            html.append(decoded)
    return clean_text("\n".join(plain)) if plain else (parse_html_rich("\n".join(html)).text if html else "")


def _parse_email_date_ms(raw_date: str | None, default_ms: int) -> int:
    if not raw_date:
        return default_ms
    try:
        return normalize_timestamp_ms(parsedate_to_datetime(raw_date), default_ms=default_ms) or default_ms
    except (TypeError, ValueError, IndexError):
        return normalize_timestamp_ms(raw_date, default_ms=default_ms) or default_ms


def _is_safe_password_env(name: str) -> bool:
    return bool(name) and name.startswith(_SAFE_PASSWORD_ENV_PREFIXES) and re.fullmatch(r"[A-Z0-9_]+", name) is not None


def _env_flag(env: Mapping[str, str], name: str, default: bool = False) -> bool:
    raw = env.get(name, "").strip().lower()
    return default if not raw else (raw in {"1", "true", "yes", "on"})


def _parse_emlx_bytes(raw: bytes) -> email.message.Message:
    nl = raw.find(b"\n")
    payload = raw[nl + 1 : nl + 1 + int(prefix)] if (nl != -1 and (prefix := raw[:nl].strip()).isdigit()) else raw
    return email.message_from_bytes(payload, policy=email.policy.default)


def _excluded_mbox(parts: tuple[str, ...], *, include_junk: bool) -> bool:
    for part in parts:
        if part.lower().endswith(".mbox"):
            name = part[:-5].strip().casefold()
            if name in _EXCLUDED_MBOXES or (not include_junk and name in _JUNK_MBOXES):
                return True
    return False


def _find_latest_mail_version(root: Path) -> tuple[str, Path] | None:
    if not root.is_dir():
        return None
    candidates = [
        (int(m.group(1)), e.name, Path(e.path))
        for e in os.scandir(root) if e.is_dir() and (m := _VERSION_DIR_RE.match(e.name))
    ]
    candidates.sort(key=lambda item: item[0], reverse=True)
    return (candidates[0][1], candidates[0][2]) if candidates else None


def extract_email_actions(
    *, message_id: str, account_id: str, subject: str, sender: str,
    body: str, received_ms: int, folder: str = "",
) -> list[EmailActionItem]:
    """Extract structured bill, verification, and deadline action items from one email."""
    combined = f"{subject}\n{body}"
    kind = next((k for k, pat in _KIND_RULES if pat.search(combined)), None)
    if kind is None:
        return []
    amt, due = _AMOUNT_RE.search(combined), _DEADLINE_RE.search(combined)
    ts_iso = datetime.fromtimestamp(received_ms / 1000.0, tz=timezone.utc).isoformat()
    aid = hashlib.sha256(f"{account_id}\0{folder}\0{message_id}\0{kind}".encode("utf-8")).hexdigest()[:24]
    return [EmailActionItem(
        action_id=aid, message_id=message_id[:300], account_id=account_id[:120],
        subject=clean_text(subject)[:300], sender=clean_text(sender)[:250], received_at=ts_iso,
        kind=kind, deadline=due.group(1).strip() if due else None,
        amount=amt.group(0).strip() if amt else None, status="pending",
        source_snippet=clean_text(body)[:240], created_at=ts_iso, updated_at=ts_iso,
    )]


def _load_imap_cursor(raw: str | None, epoch: int) -> int:
    try:
        parsed = json.loads(raw) if raw else None
        if isinstance(parsed, Mapping) and parsed.get("epoch") == epoch:
            return max(0, int(parsed.get("uid") or 0))
    except (TypeError, ValueError):
        pass
    return 0


def _load_seen_ids(raw: str | None) -> list[str]:
    try:
        loaded = json.loads(raw) if raw else None
        return list(dict.fromkeys(str(x) for x in loaded)) if isinstance(loaded, list) else []
    except ValueError:
        return []


def _parse_uidvalidity(resp_data: Any) -> int:
    if resp_data and isinstance(resp_data[0], (bytes, bytearray)):
        if m := re.search(r"UIDVALIDITY\s+(\d+)", resp_data[0].decode("ascii", errors="ignore"), re.I):
            return int(m.group(1))
    return 0


def _verified_ssl_context(host: str, env: Mapping[str, str]) -> ssl.SSLContext:
    ctx = outbound_ssl_context(host, env) or ssl.create_default_context()
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


class MailCollector:
    """Strictly read-only IMAP and Apple Mail (.emlx) collector (always ArtifactScope.LOCAL)."""

    source_name = SOURCE

    def __init__(
        self, store: SourceConfigStorePort, *, env: Mapping[str, str] | None = None,
        imap_factory: Callable[..., Any] = imaplib.IMAP4_SSL,
        osascript_runner: Callable[[str, float], str] | None = None, timeout: float = 20.0,
    ) -> None:
        self._store, self._env, self._imap_factory, self._osascript_runner, self._timeout = store, (env if env is not None else os.environ), imap_factory, osascript_runner, timeout

    def _emit_and_extract(
        self, *, channel: str, folder: str, native_id: str, account_id: str,
        subject: str, sender: str, body: str, received_ms: int, known_ms: int, kind: str,
    ) -> tuple[ArtifactEnvelope, int]:
        art = build_artifact_envelope(
            source=SOURCE, channel=channel, native_id=native_id, scope=ArtifactScope.LOCAL,
            title=subject or None, text=clean_text(f"{subject}\n{body}"), author=sender or None,
            posted_ms=received_ms, received_ms=received_ms, known_ms=known_ms, channel_kind=kind,
        )
        actions = extract_email_actions(
            message_id=native_id, account_id=account_id, subject=subject,
            sender=sender, body=body, received_ms=received_ms, folder=folder,
        )
        for act in actions:
            self._store.upsert_email_action(act)
        return art, len(actions)

    def _collect_imap_account(
        self, feed: SourceFeedRecord, *, limit: int, known_ms: int,
    ) -> tuple[list[ArtifactEnvelope], int, int, dict[str, str]]:
        cfg = feed.config_json
        host, port = str(cfg.get("host") or "").strip(), int(cfg.get("port") or 993)
        username, pw_env = str(cfg.get("username") or "").strip(), str(cfg.get("password_env") or "").strip()
        if pw_env and not _is_safe_password_env(pw_env):
            raise ValueError(f"Disallowed password_env prefix: {pw_env}")
        password = self._env.get(pw_env, "") if pw_env else ""
        folders = cfg.get("folders") if isinstance(cfg.get("folders"), list) else [cfg.get("mailbox") or "INBOX"]
        if not (host and username and password):
            return [], 0, 0, {}
        mailbox = self._imap_factory(host, port, timeout=self._timeout, ssl_context=_verified_ssl_context(host, self._env))
        artifacts: list[ArtifactEnvelope] = []; cursor_updates: dict[str, str] = {}; actions_saved = fetched = 0
        try:
            mailbox.login(username, password)
            for folder in folders:
                folder_name = str(folder).strip() or "INBOX"
                channel = f"{feed.feed_key}/{folder_name}"
                if self._store.is_channel_blacklisted(SOURCE, channel):
                    continue
                status, sel_data = mailbox.select(folder_name, readonly=True)
                if status != "OK":
                    continue
                epoch = _parse_uidvalidity(sel_data)
                if not epoch and hasattr(mailbox, "status"):
                    st, st_data = mailbox.status(folder_name, "(UIDVALIDITY)")
                    epoch = _parse_uidvalidity(st_data) if st == "OK" else 0
                cursor_key = f"{_IMAP_CURSOR_PREFIX}{feed.feed_key}:{folder_name}"
                last_uid = high_uid = _load_imap_cursor(self._store.get_collector_kv(cursor_key), epoch)
                srch_st, uid_data = mailbox.uid("search", None, f"UID {last_uid + 1}:*")
                if srch_st != "OK" or not uid_data or not uid_data[0]:
                    continue
                for uid in sorted(int(t) for t in uid_data[0].split() if t.isdigit() and int(t) > last_uid)[:limit]:
                    fetched += 1
                    f_st, msg_data = mailbox.uid("fetch", str(uid), "(BODY.PEEK[])")
                    raw_bytes = next((p[1] for p in (msg_data or ()) if isinstance(p, tuple) and isinstance(p[1], (bytes, bytearray))), None) if f_st == "OK" else None
                    if not raw_bytes:
                        continue
                    high_uid = max(high_uid, uid)
                    msg = email.message_from_bytes(bytes(raw_bytes), policy=email.policy.default)
                    art, a_cnt = self._emit_and_extract(
                        channel=channel, folder=folder_name, native_id=f"{epoch}:{uid}", account_id=feed.feed_key,
                        subject=clean_text(str(msg.get("Subject") or "")), sender=clean_text(str(msg.get("From") or "")),
                        body=_extract_email_body(msg), received_ms=_parse_email_date_ms(msg.get("Date"), known_ms),
                        known_ms=known_ms, kind="email_imap",
                    )
                    artifacts.append(art); actions_saved += a_cnt
                if high_uid > last_uid:
                    cursor_updates[cursor_key] = json.dumps({"epoch": epoch, "uid": high_uid})
        finally:
            try:
                mailbox.logout()
            except Exception:
                pass
        return artifacts, fetched, actions_saved, cursor_updates

    def _collect_apple_mail_emlx(
        self, *, limit: int, known_ms: int,
    ) -> tuple[list[ArtifactEnvelope], int, int, dict[str, str]]:
        root = Path(self._env.get("APPLE_MAIL_ROOT") or (Path.home() / "Library" / "Mail")).expanduser()
        found = _find_latest_mail_version(root)
        if found is None:
            return [], 0, 0, {}
        version, vdir = found
        include_junk = _env_flag(self._env, "APPLE_MAIL_INCLUDE_JUNK", True)
        try:
            lookback_hours = max(1.0, float(self._env.get("APPLE_MAIL_LOOKBACK_HOURS") or 48))
        except ValueError:
            lookback_hours = 48.0
        cutoff = time.time() - lookback_hours * 3600
        seen_list = _load_seen_ids(self._store.get_collector_kv(_APPLE_MAIL_CURSOR_KEY))
        seen_set = set(seen_list)
        candidates: list[tuple[float, Path]] = []
        for dirpath, dirnames, filenames in os.walk(vdir):
            if _excluded_mbox(Path(dirpath).relative_to(vdir).parts, include_junk=include_junk):
                dirnames[:] = []
                continue
            for fn in filenames:
                if fn.endswith((".emlx", ".partial.emlx")):
                    p = Path(dirpath) / fn
                    try:
                        if (mtime := p.stat().st_mtime) >= cutoff:
                            candidates.append((mtime, p))
                    except OSError:
                        continue
        candidates.sort(key=lambda item: (item[0], str(item[1])))
        artifacts: list[ArtifactEnvelope] = []; actions_saved = fetched = 0
        for mtime, path in candidates:
            if len(artifacts) >= limit:
                break
            native_id = f"apple_mail:{version}:{path.name.split('.', 1)[0]}"
            if native_id in seen_set:
                continue
            fetched += 1
            msg = _parse_emlx_bytes(path.read_bytes())
            seen_set.add(native_id); seen_list.append(native_id)
            folder_lbl = next((pt[:-5] for pt in reversed(path.relative_to(vdir).parts) if pt.lower().endswith(".mbox")), "INBOX")
            art, a_cnt = self._emit_and_extract(
                channel="apple_mail/INBOX", folder=folder_lbl, native_id=native_id, account_id="apple_mail",
                subject=clean_text(str(msg.get("Subject") or "")), sender=clean_text(str(msg.get("From") or "")),
                body=_extract_email_body(msg), received_ms=_parse_email_date_ms(msg.get("Date"), int(mtime * 1000)),
                known_ms=known_ms, kind="apple_mail",
            )
            artifacts.append(art); actions_saved += a_cnt
        return artifacts, fetched, actions_saved, ({_APPLE_MAIL_CURSOR_KEY: json.dumps(list(dict.fromkeys(seen_list))[-2000:])} if artifacts else {})

    def _collect_apple_mail(self, *, limit: int, known_ms: int) -> tuple[list[ArtifactEnvelope], int, int, dict[str, str]]:
        if self._osascript_runner is None:
            return self._collect_apple_mail_emlx(limit=limit, known_ms=known_ms)
        output = self._osascript_runner(_APPLE_MAIL_SCRIPT.replace("__LIMIT__", str(max(1, min(limit, 100)))), self._timeout)
        if not output.strip():
            return [], 0, 0, {}
        seen_list = _load_seen_ids(self._store.get_collector_kv(_APPLE_MAIL_CURSOR_KEY))
        seen_set = set(seen_list)
        artifacts: list[ArtifactEnvelope] = []; actions_saved = fetched = 0
        for chunk in output.split("\n<<<MSG_END>>>\n"):
            parts = chunk.split("|||", 4)
            if len(parts) < 5 or not (msg_id := parts[0].strip()):
                continue
            _, subject, sender, date_str, body = (p.strip() for p in parts)
            fetched += 1; native_id = f"apple_mail:{msg_id}"
            if native_id in seen_set:
                continue
            seen_set.add(native_id); seen_list.append(native_id)
            art, a_cnt = self._emit_and_extract(
                channel="apple_mail/INBOX", folder="INBOX", native_id=native_id, account_id="apple_mail",
                subject=subject, sender=sender, body=body,
                received_ms=_parse_email_date_ms(date_str, known_ms), known_ms=known_ms, kind="apple_mail",
            )
            artifacts.append(art); actions_saved += a_cnt
        return artifacts, fetched, actions_saved, ({_APPLE_MAIL_CURSOR_KEY: json.dumps(list(dict.fromkeys(seen_list))[-2000:])} if artifacts else {})

    def collect(self, *, limit: int = 100) -> CollectResult:
        """Collect read-only IMAP accounts and Apple Mail (.emlx) with deferred cursors."""
        known_ms = now_ms()
        feeds = self._store.list_source_feeds(source=SOURCE, enabled_only=True)
        artifacts: list[ArtifactEnvelope] = []; errors: list[str] = []; cursor_updates: dict[str, str] = {}
        fetched = actions_saved = 0
        apple_enabled = _env_flag(self._env, "APPLE_MAIL_ENABLED")
        for feed in feeds:
            if str(feed.config_json.get("kind") or "imap").lower() == "apple_mail":
                apple_enabled = True
                continue
            try:
                batch, f_cnt, a_cnt, updates = self._collect_imap_account(feed, limit=limit, known_ms=known_ms)
                artifacts.extend(batch); cursor_updates.update(updates); fetched += f_cnt; actions_saved += a_cnt
            except Exception as exc:
                errors.append(f"imap/{feed.feed_key}: {type(exc).__name__}")
        if apple_enabled and not self._store.is_channel_blacklisted(SOURCE, "apple_mail/INBOX"):
            try:
                batch, f_cnt, a_cnt, updates = self._collect_apple_mail(limit=limit, known_ms=known_ms)
                artifacts.extend(batch); cursor_updates.update(updates); fetched += f_cnt; actions_saved += a_cnt
            except Exception as exc:
                errors.append(f"apple_mail: {type(exc).__name__}")
        return CollectResult(
            source=SOURCE, artifacts=tuple(artifacts), fetched_count=fetched, errors=tuple(errors),
            meta={"actions_saved": actions_saved, "scope": ArtifactScope.LOCAL.value},
            cursor_updates=cursor_updates,
        )
