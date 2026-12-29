"""Read-only V1 source configuration importer (mode=ro + PRAGMA query_only=ON)."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from inforadar.contracts.sources import (
    BilibiliFollowRecord,
    BilibiliTier,
    ChannelRuleRecord,
    FeedTier,
    PlatformAccountRecord,
    SourceFeedRecord,
    TelegramChannelRecord,
    TelegramMediaMode,
    V1SourceImportReport,
    XhsScreenLogRecord,
)
from inforadar.ports.source_config import SourceConfigStorePort


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _open_v1_readonly(db_path: Path) -> sqlite3.Connection:
    resolved = db_path.resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"V1 database not found: {resolved}")
    conn = sqlite3.connect(f"file:{resolved}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON;")
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {str(r["name"]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()}


def _groups(raw: Any) -> tuple[str, ...]:
    if isinstance(raw, list):
        return tuple(str(x) for x in raw)
    try:
        parsed = json.loads(str(raw)) if raw else []
    except (json.JSONDecodeError, TypeError):
        return ()
    return tuple(str(x) for x in parsed) if isinstance(parsed, list) else ()


def _bili_tier(raw: Any) -> BilibiliTier:
    s = str(raw or "normal")
    return "core" if s == "core" else "muted" if s == "muted" else "normal"

def _feed_tier(raw: Any) -> FeedTier:
    s = str(raw or "normal")
    return "high" if s == "high" else "muted" if s == "muted" else "normal"

def _media_mode(raw: Any) -> TelegramMediaMode:
    s = str(raw or "on_demand")
    return "off" if s == "off" else "always" if s == "always" else "on_demand"

def _yaml_dict(path: Path) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) if path.is_file() else None
    return data if isinstance(data, dict) else {}


def _atomic_write_0600(dst: Path, content: bytes) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".constitution.", dir=str(dst.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, dst)
        os.chmod(dst, 0o600)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _write_constitution_with_backup(dst: Path, content: bytes) -> str | None:
    backup_path: str | None = None
    if dst.is_file():
        existing = dst.read_bytes()
        if existing != content:
            bdir = dst.parent / "constitution_backups"
            bname = f"constitution-{int(time.time() * 1000)}.md"
            _atomic_write_0600(bdir / bname, existing)
            backup_path = f"constitution_backups/{bname}"
            files = sorted(
                (p for p in bdir.iterdir() if p.is_file() and p.name.startswith("constitution-")),
                key=lambda p: p.name, reverse=True,
            )
            for old in files[10:]:
                old.unlink(missing_ok=True)
    _atomic_write_0600(dst, content)
    return backup_path


def _bump(d: dict[str, int], k: str) -> None:
    d[k] = d.get(k, 0) + 1


def _import_db(
    conn: sqlite3.Connection, store: SourceConfigStorePort, *,
    dry_run: bool, counts: dict[str, int], skipped: dict[str, int], warnings: list[str],
) -> None:
    tables, now = _tables(conn), _utc_now()
    accts = {a.account_id for a in store.list_platform_accounts(platform="telegram")}

    if "telegram_accounts" in tables:
        for r in conn.execute("SELECT * FROM telegram_accounts;").fetchall():
            aid = str(r["account_id"] or "").strip()
            if not aid:
                _bump(skipped, "telegram_accounts")
                continue
            rec = PlatformAccountRecord(
                account_id=aid, platform="telegram", label=str(r["label"] or ""),
                session_name=str(r["session_name"] or ""),
                external_user_id=str(r["telegram_user_id"] or ""),
                display_name=str(r["display_name"] or ""), username=str(r["username"] or ""),
                enabled=bool(r["enabled"]), created_at=str(r["created_at"] or now),
                updated_at=str(r["updated_at"] or now),
            )
            if not dry_run:
                store.upsert_platform_account(rec)
            accts.add(aid)
            _bump(counts, "telegram_accounts")

    if "telegram_channels" in tables:
        cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(telegram_channels);").fetchall()}
        for r in conn.execute("SELECT * FROM telegram_channels;").fetchall():
            aid, cid = str(r["account_id"] or "default").strip(), str(r["channel_id"] or "").strip()
            if not cid or aid not in accts:
                _bump(skipped, "telegram_channels")
                if cid and aid not in accts:
                    warnings.append(f"skipped orphan telegram_channel {cid} (missing account {aid})")
                continue
            iv = r["expected_interval_hours"]
            ch = TelegramChannelRecord(
                account_id=aid, channel_id=cid, title=str(r["title"] or ""),
                username=str(r["username"] or ""), kind=str(r["kind"] or "channel"),
                enabled=bool(r["enabled"]),
                expected_interval_hours=float(iv) if iv is not None else None,
                sync_media=bool(r["sync_media"]),
                media_mode=_media_mode(r["media_mode"]) if "media_mode" in cols else "on_demand",
                updated_at=str(r["updated_at"] or now),
            )
            if not dry_run:
                store.upsert_telegram_channel(ch)
            _bump(counts, "telegram_channels")

    if "bilibili_follows" in tables:
        for r in conn.execute("SELECT * FROM bilibili_follows;").fetchall():
            mid = int(r["mid"])
            if mid <= 0:
                _bump(skipped, "bilibili_follows")
                continue
            bf = BilibiliFollowRecord(
                mid=mid, uname=str(r["uname"] or f"mid:{mid}"), sign=str(r["sign"] or ""),
                group_names=_groups(r["group_names"]), special=bool(r["special"]),
                tier=_bili_tier(r["tier"]), synced_to_alt=bool(r["synced_to_alt"]),
                last_polled_at=str(r["last_polled_at"]) if r["last_polled_at"] is not None else None,
                last_featured_at=str(r["last_featured_at"]) if r["last_featured_at"] is not None else None,
                imported_at=str(r["imported_at"] or now), updated_at=str(r["updated_at"] or now),
            )
            if not dry_run:
                store.upsert_bilibili_follow(bf)
            _bump(counts, "bilibili_follows")

    for tbl, kind, ts_col in (("channel_tiers", "tier", "updated_at"), ("channel_blacklist", "blacklist", "created_at")):
        if tbl not in tables:
            continue
        for r in conn.execute(f"SELECT * FROM {tbl};").fetchall():
            src, cid = str(r["source"] or "").strip(), str(r["channel_id"] or "").strip()
            if not src or not cid:
                _bump(skipped, tbl)
                continue
            rule = ChannelRuleRecord(
                source=src, channel_id=cid, channel_name=str(r["channel_name"] or ""),
                rule_kind="blacklist" if kind == "blacklist" else "tier",
                tier="muted" if kind == "blacklist" else _feed_tier(r["tier"]),
                reason=str(r["reason"] or "") if kind == "blacklist" else "",
                updated_at=str(r[ts_col] or now),
            )
            if not dry_run:
                store.upsert_channel_rule(rule)
            _bump(counts, "channel_rules")

    if "xhs_screen_logs" in tables:
        has_fn = getattr(store, "has_xhs_screen_log", None)
        seen = set() if callable(has_fn) else {
            (x.run_at, x.channel_id, x.feed_id) for x in store.list_xhs_screen_logs(limit=20000)
        }
        for r in conn.execute("SELECT * FROM xhs_screen_logs ORDER BY id ASC;").fetchall():
            ra, cid, fid = str(r["run_at"] or ""), str(r["channel_id"] or "").strip(), str(r["feed_id"] or "").strip()
            eff_ra = ra or now
            dup = (not cid or not fid or (eff_ra, cid, fid) in seen
                   or (bool(has_fn(eff_ra, cid, fid)) if callable(has_fn) else False))
            if dup:
                _bump(skipped, "xhs_screen_logs")
                continue
            log = XhsScreenLogRecord(
                run_at=eff_ra, run_kind=str(r["run_kind"] or "scheduled"), channel_id=cid,
                channel_name=str(r["channel_name"] or ""), lane=str(r["lane"] or "regular"),
                feed_id=fid, title=str(r["title"] or ""), author=str(r["author"] or ""),
                cover_text=str(r["cover_text"] or ""), bucket=str(r["bucket"] or "unknown"),
                quality=float(r["quality"]) if r["quality"] is not None else None,
                relevance=float(r["relevance"]) if r["relevance"] is not None else None,
                score=float(r["score"]) if r["score"] is not None else None,
                content_kind=str(r["content_kind"] or ""), topic=str(r["topic"] or ""),
                reason=str(r["reason"] or ""), clicked=bool(r["clicked"]),
            )
            if not dry_run:
                store.append_xhs_screen_log(log)
            seen.add((eff_ra, cid, fid))
            _bump(counts, "xhs_screen_logs")

    if "job_state" in tables:
        for r in conn.execute("SELECT name, value FROM job_state;").fetchall():
            k = str(r["name"] or "").strip()
            if not k:
                continue
            if not dry_run:
                store.set_collector_kv(k, str(r["value"] or ""), updated_at=now)
            _bump(counts, "collector_kv")


def _import_yaml(
    store: SourceConfigStorePort, channels_yaml: Path, email_yaml: Path, *,
    dry_run: bool, counts: dict[str, int], warnings: list[str],
) -> None:
    now = _utc_now()
    channels = _yaml_dict(channels_yaml)
    if channels_yaml.is_file():
        for e in channels.get("rss_sources") or []:
            if not isinstance(e, dict):
                continue
            key, src, url = str(e.get("id") or "").strip(), str(e.get("source") or "rss").strip(), str(e.get("url") or "").strip()
            if not key or not url:
                warnings.append(f"skipped incomplete rss_source entry: {key or '<empty>'}")
                continue
            feed = SourceFeedRecord(
                id=f"{src}:{key}", source=src, feed_key=key, name=str(e.get("name") or key), url=url,
                enabled=bool(e.get("enabled", True)), tier="normal",
                config_json={"expected_interval_hours": e.get("expected_interval_hours", 12)}, updated_at=now,
            )
            if not dry_run:
                store.upsert_source_feed(feed)
            _bump(counts, "source_feeds")
        for flag, src, key, name in (("bilibili_popular", "bilibili", "popular", "Bilibili Popular"), ("xiaoheihe_news", "xiaoheihe", "news", "Xiaoheihe News")):
            if flag in channels:
                feed = SourceFeedRecord(id=f"{src}:{key}", source=src, feed_key=key, name=name, enabled=bool(channels[flag]), updated_at=now)
                if not dry_run:
                    store.upsert_source_feed(feed)
                _bump(counts, "source_feeds")
    emails = _yaml_dict(email_yaml)
    if email_yaml.is_file():
        for a in emails.get("accounts") or []:
            if not isinstance(a, dict) or not str(a.get("id") or "").strip():
                continue
            ak, folders = str(a["id"]).strip(), list(a.get("folders") or ["INBOX"])
            cfg = {
                "kind": "imap", "host": str(a.get("host") or ""), "port": int(a.get("port") or 993),
                "username": str(a.get("username") or ""), "password_env": str(a.get("password_env") or ""),
                "mailbox": str(folders[0]) if folders else "INBOX", "folders": folders,
                "readonly": True, "expected_interval_hours": a.get("expected_interval_hours", 6),
            }
            feed = SourceFeedRecord(id=f"email:{ak}", source="email", feed_key=ak, name=str(a.get("username") or ak), enabled=bool(a.get("enabled", True)), config_json=cfg, updated_at=now)
            if not dry_run:
                store.upsert_source_feed(feed)
            _bump(counts, "source_feeds")
        apple = emails.get("apple_mail")
        if isinstance(apple, dict):
            cfg = {
                "kind": "apple_mail", "include_junk": bool(apple.get("include_junk", False)),
                "initial_lookback_hours": int(apple.get("initial_lookback_hours", 24)),
                "expected_interval_hours": apple.get("expected_interval_hours", 6), "readonly": True,
            }
            feed = SourceFeedRecord(id="email:apple_mail", source="email", feed_key="apple_mail", name="Apple Mail (Read-Only)", enabled=bool(apple.get("enabled", False)), config_json=cfg, updated_at=now)
            if not dry_run:
                store.upsert_source_feed(feed)
            _bump(counts, "source_feeds")
        filters = emails.get("filters")
        if isinstance(filters, dict) and filters:
            if not dry_run:
                store.set_collector_kv("email_filters", json.dumps(filters, ensure_ascii=False), updated_at=now)
            _bump(counts, "collector_kv")


def import_v1_source_config(
    store: SourceConfigStorePort, v1_db_path: str | Path, *,
    v1_config_dir: str | Path | None = None,
    constitution_src: str | Path | None = None,
    constitution_dst: str | Path | None = None,
    dry_run: bool = True,
) -> V1SourceImportReport:
    """Import V1 source tables, YAML configs, and constitution.md strictly read-only."""
    db_path = Path(v1_db_path)
    cfg_dir = Path(v1_config_dir) if v1_config_dir is not None else db_path.parent.parent / "config"
    ch_yaml, em_yaml = cfg_dir / "channels.yaml", cfg_dir / "email_accounts.yaml"
    c_src = Path(constitution_src) if constitution_src is not None else db_path.parent / "constitution.md"
    c_dst = Path(constitution_dst) if constitution_dst is not None else Path("")
    counts: dict[str, int] = {}
    skipped: dict[str, int] = {}
    warnings: list[str] = []

    conn = _open_v1_readonly(db_path)
    try:
        _import_db(conn, store, dry_run=dry_run, counts=counts, skipped=skipped, warnings=warnings)
    finally:
        conn.close()
    _import_yaml(store, ch_yaml, em_yaml, dry_run=dry_run, counts=counts, warnings=warnings)

    copied, c_bytes = False, 0
    if c_src.is_file():
        payload = c_src.read_bytes()
        c_bytes = len(payload)
        if constitution_dst is not None and not dry_run:
            _write_constitution_with_backup(c_dst, payload)
            copied = True
    elif constitution_src is not None:
        warnings.append(f"constitution.md not found: {c_src}")

    return V1SourceImportReport(
        dry_run=dry_run, v1_db_path=str(db_path),
        channels_yaml_path=str(ch_yaml) if ch_yaml.is_file() else "",
        email_yaml_path=str(em_yaml) if em_yaml.is_file() else "",
        constitution_src_path=str(c_src) if c_src.is_file() else "",
        constitution_dst_path=str(c_dst) if constitution_dst is not None else "",
        constitution_copied=copied, constitution_bytes=c_bytes,
        counts=counts, skipped=skipped, warnings=tuple(warnings),
    )
