"""Unit tests for collector repairs: Coolapk RSS, read-only mirror, TG pacing, and FDA plists."""

from __future__ import annotations

import asyncio
import json
import os
import plistlib
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from inforadar.adapters.sources.dropzone_collector import DropzoneCollector
from inforadar.adapters.sources.rss_collector import _DEFAULT_RSS_SOURCES, RssCollector
from inforadar.adapters.sources.telegram_collector import TelegramCollector, cursor_key
from inforadar.adapters.sources.telegram_pacing import rr_cursor_key
from inforadar.contracts.sources import (
    CollectorKvRecord,
    PlatformAccountRecord,
    SourceFeedRecord,
    TelegramChannelRecord,
)


class _MemStore:
    def __init__(self) -> None:
        self.feeds: dict[str, SourceFeedRecord] = {}
        self.accounts: dict[str, PlatformAccountRecord] = {}
        self.channels: dict[tuple[str, str], TelegramChannelRecord] = {}
        self.kv: dict[str, str] = {}
        self.blacklisted: set[tuple[str, str]] = set()

    def list_source_feeds(self, *, source: str | None = None, enabled_only: bool = False):
        return [f for f in self.feeds.values() if (source is None or f.source == source) and (not enabled_only or f.enabled)]

    def is_channel_blacklisted(self, source: str, channel_id: str) -> bool:
        return (source, channel_id) in self.blacklisted

    def list_platform_accounts(self, *, platform: str | None = None, enabled_only: bool = False):
        return [a for a in self.accounts.values() if (platform is None or a.platform == platform) and (not enabled_only or a.enabled)]

    def get_platform_account(self, account_id: str):
        return self.accounts.get(account_id)

    def list_telegram_channels(self, *, account_id: str | None = None, enabled_only: bool = False):
        return [c for c in self.channels.values() if (account_id is None or c.account_id == account_id) and (not enabled_only or c.enabled)]

    def get_collector_kv(self, key: str) -> str | None:
        return self.kv.get(key)

    def set_collector_kv(self, key: str, value: str, *, updated_at: str | None = None) -> None:
        self.kv[key] = value

    def list_collector_kv(self, *, prefix: str | None = None):
        return [CollectorKvRecord(key=k, value=v) for k, v in self.kv.items() if prefix is None or k.startswith(prefix)]


def test_coolapk_rss_source_is_polled() -> None:
    assert "coolapk" in _DEFAULT_RSS_SOURCES
    store = _MemStore()
    store.feeds["ck1"] = SourceFeedRecord(
        id="ck1", source="coolapk", feed_key="coolapk_hot",
        name="Coolapk Hot", url="http://127.0.0.1:1200/coolapk/huati/test", enabled=True,
    )
    xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        "<rss version='2.0'><channel><title>Coolapk</title>"
        "<item><title>M4 Test</title><guid>ck-1</guid><link>https://coolapk.com/feed/1</link>"
        "<description>Quiet and fast</description></item></channel></rss>"
    ).encode("utf-8")
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=xml))
    res = RssCollector(store, transport=transport, check_we_mp_health=False).collect(limit=10)
    assert res.meta["feeds_total"] == 1 and res.meta["feeds_ok"] == 1
    assert [a.source for a in res.artifacts] == ["coolapk"]
    assert res.artifacts[0].native_id == "ck-1"


def test_dropzone_mirror_readonly_cursor_offset_and_fallback_media(tmp_path: Path) -> None:
    mirror_root = tmp_path / "v1" / "dropzone"
    mirror_pending = mirror_root / "pending"
    mirror_media = mirror_root / "media"
    mirror_pending.mkdir(parents=True)
    mirror_media.mkdir(parents=True)
    img = mirror_media / "pic.png"
    img.write_bytes(b"fake-png")

    def _row(mid: str, img_ref: str | None = None) -> str:
        rec = {
            "source": "qq_group", "channel_id": "g1", "message_id": mid,
            "content": f"msg {mid}", "timestamp": 1_767_000_000,
        }
        if img_ref:
            rec["images"] = [{"ref": img_ref}]
        return json.dumps(rec, ensure_ascii=False)

    f_done = mirror_pending / "batch_20261229T010000Z_aaa_part01.jsonl"
    f_done.write_text(_row("d1") + "\n", encoding="utf-8")
    f_old = mirror_pending / "batch_20261201T010000Z_old_part01.jsonl"
    f_old.write_text(_row("old1") + "\n", encoding="utf-8")
    f_active = mirror_pending / "batch_20261229T020000Z_bbb_part01.jsonl"
    active_raw = "\n".join([_row("m1", str(img)), _row("m2"), _row("m3")]) + "\n"
    f_active.write_text(active_raw, encoding="utf-8")
    hb = mirror_pending / "batch_heartbeat.json"
    hb.write_text('{"source":"radar_sync"}', encoding="utf-8")

    now_s = datetime.now(timezone.utc).timestamp()
    os.utime(f_old, (now_s - 20 * 86400, now_s - 20 * 86400))
    os.utime(f_done, (now_s - 100, now_s - 100))
    os.utime(f_active, (now_s - 50, now_s - 50))

    store = _MemStore()
    done_key = f"mirror:dropzone:{f_done.name}:{f_done.stat().st_size}"
    active_key = f"mirror:dropzone:{f_active.name}:{f_active.stat().st_size}"
    store.set_collector_kv(done_key, "done")

    v2_data = tmp_path / "v2"
    col = DropzoneCollector(v2_data, store=store, env={"INFORADAR_LEGACY_DROPZONE_MIRROR": str(mirror_pending)})
    before_names = sorted(p.name for p in mirror_pending.iterdir())

    # First pass limited to 2 -> deferred offset = "2"
    r1 = col.collect(limit=2)
    assert [a.native_id for a in r1.artifacts] == ["m1", "m2"]
    assert r1.artifacts[0].body is not None and r1.artifacts[0].body.media[0].object_ref == str(img.resolve())
    assert r1.cursor_updates[active_key] == "2"

    # Simulate commit and resume -> reads m3 and marks "done"
    store.set_collector_kv(active_key, r1.cursor_updates[active_key])
    r2 = col.collect(limit=10)
    assert [a.native_id for a in r2.artifacts] == ["m3"]
    assert r2.cursor_updates[active_key] == "done"

    # Strictly read-only: files untouched in mirror_pending
    assert sorted(p.name for p in mirror_pending.iterdir()) == before_names
    assert f_active.read_text(encoding="utf-8") == active_raw
    assert hb.read_text(encoding="utf-8") == '{"source":"radar_sync"}'


def test_telegram_initial_lookback_dormant_cursor_and_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TG_INITIAL_LIMIT_PER_CHANNEL", "5")
    monkeypatch.setenv("TG_INITIAL_LOOKBACK_HOURS", "48")
    store = _MemStore()
    store.accounts["a1"] = PlatformAccountRecord(account_id="a1", platform="telegram", label="m", enabled=True)
    store.channels[("a1", "-1001")] = TelegramChannelRecord(account_id="a1", channel_id="-1001", title="Dormant", kind="channel", enabled=True)
    store.channels[("a1", "-1002")] = TelegramChannelRecord(account_id="a1", channel_id="-1002", title="Active", kind="channel", enabled=True)
    seen_limits: dict[int, int] = {}
    now = datetime.now(timezone.utc)

    class _Client:
        async def connect(self): pass
        async def disconnect(self): pass
        async def get_messages(self, peer, limit=100, min_id=0, reverse=False):
            cid = getattr(peer, "channel_id", getattr(peer, "chat_id", peer))
            seen_limits[cid] = limit
            if cid == 1001:
                return [SimpleNamespace(id=77, message="ancient", date=now - timedelta(hours=72), sender_id=1, sender=SimpleNamespace(title="D"))]
            return [
                SimpleNamespace(id=10, message="old", date=now - timedelta(hours=60), sender_id=1, sender=SimpleNamespace(title="A")),
                SimpleNamespace(id=11, message="fresh", date=now - timedelta(hours=2), sender_id=1, sender=SimpleNamespace(title="A")),
            ]

    res = TelegramCollector(store, data_dir=tmp_path, api_id="1", api_hash="h", client_factory=lambda *_: _Client()).collect(limit=50)
    assert seen_limits[1001] == 5 and seen_limits[1002] == 5
    assert [a.native_id for a in res.artifacts] == ["11"]
    assert res.cursor_updates[cursor_key("a1", "-1001")] == "77"  # Dormant channel still advances cursor!
    assert res.cursor_updates[cursor_key("a1", "-1002")] == "11"


def test_telegram_round_robin_and_floodwait_early_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TG_CHANNEL_CONCURRENCY", "1")
    store = _MemStore()
    store.accounts["a1"] = PlatformAccountRecord(account_id="a1", platform="telegram", label="m", enabled=True)
    for cid, title in (("-1001", "A"), ("-1002", "B"), ("-1003", "C")):
        store.channels[("a1", cid)] = TelegramChannelRecord(account_id="a1", channel_id=cid, title=title, kind="channel", enabled=True)
        store.set_collector_kv(cursor_key("a1", cid), "1")
    # Last scanned was -1001, so order MUST rotate to: -1002, -1003, -1001
    store.set_collector_kv(rr_cursor_key("a1"), "-1001")
    order: list[int] = []
    now = datetime.now(timezone.utc)

    class FloodWaitError(RuntimeError):
        def __init__(self, seconds: int) -> None:
            super().__init__(f"wait {seconds}s")
            self.seconds = seconds

    class _Client:
        async def connect(self): pass
        async def disconnect(self): pass
        async def get_messages(self, peer, limit=100, min_id=0, reverse=False):
            cid = getattr(peer, "channel_id", getattr(peer, "chat_id", peer))
            order.append(cid)
            if cid == 1002:
                return [SimpleNamespace(id=2, message="ok-before-wait", date=now, sender_id=1, sender=SimpleNamespace(title="B"))]
            if cid == 1003:
                raise FloodWaitError(30)
            return [SimpleNamespace(id=3, message="should-not-run", date=now, sender_id=1, sender=SimpleNamespace(title="A"))]

    res = TelegramCollector(store, data_dir=tmp_path, api_id="1", api_hash="h", client_factory=lambda *_: _Client()).collect(limit=50)
    assert order == [1002, 1003]  # -1001 aborted after FloodWait on -1003
    assert [a.native_id for a in res.artifacts] == ["2"]
    assert res.cursor_updates[cursor_key("a1", "-1002")] == "2"
    assert res.cursor_updates[rr_cursor_key("a1")] == "-1003"
    assert any("FloodWaitError" in e for e in res.errors)


def test_telegram_multi_account_concurrent(tmp_path: Path) -> None:
    store = _MemStore()
    for aid in ("a1", "a2"):
        store.accounts[aid] = PlatformAccountRecord(account_id=aid, platform="telegram", label=aid, enabled=True)
        store.channels[(aid, "-1001")] = TelegramChannelRecord(account_id=aid, channel_id="-1001", title="C", kind="channel", enabled=True)
    entered = 0
    both_entered = asyncio.Event()
    now = datetime.now(timezone.utc)

    class _Client:
        async def connect(self): pass
        async def disconnect(self): pass
        async def get_messages(self, peer, limit=100, min_id=0, reverse=False):
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            await asyncio.wait_for(both_entered.wait(), timeout=2.0)
            return [SimpleNamespace(id=9, message="hi", date=now, sender_id=1, sender=SimpleNamespace(title="C"))]

    res = TelegramCollector(store, data_dir=tmp_path, api_id="1", api_hash="h", client_factory=lambda *_: _Client()).collect(limit=20)
    assert len(res.artifacts) == 2 and not res.errors


def test_setup_production_renders_uv_preflight_plists_and_lints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo_root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(repo_root / "ops"))
    try:
        import setup_production as sp
    finally:
        sys.path.pop(0)

    support_dir = tmp_path / "support"
    data_root = tmp_path / "data"
    data_root.mkdir(parents=True)
    (data_root / ".instance_id").write_text("inst-test-001\n", encoding="utf-8")
    monkeypatch.setattr(sp, "_read_volume_uuid", lambda _mp: "00000000-0000-0000-0000-000000000001")

    rc = sp.main([
        "--repo-root", str(repo_root),
        "--support-dir", str(support_dir),
        "--data-root", str(data_root),
        "--mountpoint", str(tmp_path),
        "--skip-verify",
    ])
    assert rc == 0
    for name in ("com.inforadar2.main.plist", "com.inforadar2.server.plist"):
        plist_path = support_dir / "launchd" / name
        assert plist_path.is_file()
        lint = subprocess.run(["/usr/bin/plutil", "-lint", str(plist_path)], capture_output=True, text=True, check=False)
        assert lint.returncode == 0, lint.stderr or lint.stdout
        parsed = plistlib.loads(plist_path.read_bytes())
        prog = parsed["ProgramArguments"]
        assert prog[1:6] == ["run", "--no-project", "--python", "/usr/bin/python3", str(support_dir.resolve() / "preflight.py")]
        assert parsed["WorkingDirectory"] == str(support_dir.resolve())
        assert "__UV_BIN__" not in plist_path.read_text(encoding="utf-8")
