"""100% mocked unit tests for Bilibili, Telegram, and Xiaohongshu native platform adapters."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import stat
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from inforadar.adapters.sources.bilibili_auth import (
    BilibiliAuthManager,
    cookie_file_path,
    extract_bvid,
    load_cookies,
    mixin_key,
    sign_wbi,
)
from inforadar.adapters.sources.bilibili_collector import BilibiliCollector, map_group_to_tier
from inforadar.adapters.sources.telegram_auth import (
    TelegramAuthError,
    TelegramAuthManager,
    parse_api_id,
    parse_proxy_url,
    redact_phone,
    session_path,
    validate_account_id,
)
from inforadar.adapters.sources.telegram_collector import (
    BURST_MAX_GAP_MS,
    RawTelegramMessage,
    TelegramCollector,
    _compute_uid,
    _message_url,
    cursor_key,
    group_tg_bursts,
)
from inforadar.adapters.sources.xhs_collector import (
    KEYWORD_CURSOR_KEY,
    XhsCollector,
    XhsConfig,
    XhsLoginRequiredError,
    XhsMcpClient,
    import_cookies_from_file,
    XhsUnavailableError,
)
from inforadar.adapters.v1_bridge.mapper import compute_artifact_uid, compute_canonical_digest
from inforadar.contracts.artifact import ArtifactBody, ArtifactScope
from inforadar.contracts.sources import (
    BilibiliFollowRecord,
    ChannelRuleRecord,
    CollectorKvRecord,
    EmailActionItem,
    PlatformAccountRecord,
    SourceFeedRecord,
    TelegramChannelRecord,
    XhsScreenLogRecord,
)


class _MemStore:
    """In-memory fake implementing SourceConfigStorePort methods used by platform adapters."""

    def __init__(self) -> None:
        self.feeds: dict[str, SourceFeedRecord] = {}
        self.rules: dict[tuple[str, str, str], ChannelRuleRecord] = {}
        self.accounts: dict[str, PlatformAccountRecord] = {}
        self.channels: dict[tuple[str, str], TelegramChannelRecord] = {}
        self.follows: dict[int, BilibiliFollowRecord] = {}
        self.xhs_logs: list[XhsScreenLogRecord] = []
        self.kv: dict[str, str] = {}
        self.email_actions: dict[str, EmailActionItem] = {}

    def upsert_source_feed(self, feed: SourceFeedRecord) -> SourceFeedRecord:
        self.feeds[feed.id] = feed
        return feed

    def list_source_feeds(self, *, source: str | None = None, enabled_only: bool = False):
        return [f for f in self.feeds.values() if (source is None or f.source == source) and (not enabled_only or f.enabled)]

    def is_channel_blacklisted(self, source: str, channel_id: str) -> bool:
        return (source, channel_id, "blacklist") in self.rules

    def upsert_channel_rule(self, rule: ChannelRuleRecord) -> ChannelRuleRecord:
        self.rules[(rule.source, rule.channel_id, rule.rule_kind)] = rule
        return rule

    def upsert_platform_account(self, account: PlatformAccountRecord) -> PlatformAccountRecord:
        self.accounts[account.account_id] = account
        return account

    def list_platform_accounts(self, *, platform: str | None = None, enabled_only: bool = False):
        return [a for a in self.accounts.values() if (platform is None or a.platform == platform) and (not enabled_only or a.enabled)]

    def get_platform_account(self, account_id: str) -> PlatformAccountRecord | None:
        return self.accounts.get(account_id)

    def upsert_telegram_channel(self, channel: TelegramChannelRecord) -> TelegramChannelRecord:
        self.channels[(channel.account_id, channel.channel_id)] = channel
        return channel

    def list_telegram_channels(self, *, account_id: str | None = None, enabled_only: bool = False):
        return [c for c in self.channels.values() if (account_id is None or c.account_id == account_id) and (not enabled_only or c.enabled)]

    def upsert_bilibili_follow(self, follow: BilibiliFollowRecord) -> BilibiliFollowRecord:
        self.follows[follow.mid] = follow
        return follow

    def list_bilibili_follows(self, *, tier: str | None = None, query: str | None = None, limit: int = 500):
        return [f for f in self.follows.values() if tier is None or f.tier == tier][:limit]

    def append_xhs_screen_log(self, log: XhsScreenLogRecord) -> int:
        self.xhs_logs.append(log)
        return len(self.xhs_logs)

    def list_xhs_screen_logs(self, *, limit: int = 100, channel_id: str | None = None, bucket: str | None = None):
        return self.xhs_logs[:limit]

    def get_collector_kv(self, key: str) -> str | None:
        return self.kv.get(key)

    def set_collector_kv(self, key: str, value: str, *, updated_at: str | None = None) -> None:
        self.kv[key] = value

    def list_collector_kv(self, *, prefix: str | None = None):
        return [CollectorKvRecord(key=k, value=v) for k, v in self.kv.items() if prefix is None or k.startswith(prefix)]


def _mock_client(handler):
    return lambda: httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)


# --- Bilibili ---

def test_bilibili_wbi_and_bvid() -> None:
    assert extract_bvid("https://www.bilibili.com/video/BV1xx411c7mD/?p=1") == "BV1xx411c7mD"
    assert extract_bvid("no video here") == ""
    img = "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png"
    sub = "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png"
    key = mixin_key(img, sub)
    assert len(key) == 32
    signed = sign_wbi({"keyword": "test!'()*", "page": 1}, key, timestamp=1700000000)
    assert "wts=1700000000" in signed and "w_rid=" in signed and "!" not in signed


def test_bilibili_qr_svg_and_0600_cookie_storage(tmp_path: Path) -> None:
    calls = {"poll": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/generate"):
            return httpx.Response(200, json={"code": 0, "data": {"url": "https://passport.bilibili.com/h5-app/passport/login/scan?navhide=1", "qrcode_key": "abc_123"}})
        if req.url.path.endswith("/poll"):
            calls["poll"] += 1
            if calls["poll"] == 1:
                return httpx.Response(200, json={"code": 0, "data": {"code": 86101, "url": ""}})
            return httpx.Response(200, json={"code": 0, "data": {"code": 0, "url": "https://www.bilibili.com/?SESSDATA=secret_sess&bili_jct=secret_jct&DedeUserID=42"}})
        if req.url.path.endswith("/nav"):
            return httpx.Response(200, json={"code": 0, "data": {"isLogin": True, "uname": "alice", "mid": 42}})
        return httpx.Response(404)

    mgr = BilibiliAuthManager(tmp_path, http_factory=_mock_client(handler))
    gen = mgr.generate_qr()
    assert gen["qr_data_uri"].startswith("data:image/svg+xml;base64,")
    assert b"<svg" in base64.b64decode(gen["qr_data_uri"].split(",", 1)[1])

    assert mgr.poll_qr("abc_123")["status"] == "waiting"
    res = mgr.poll_qr("abc_123")
    assert res["status"] == "confirmed" and res["uname"] == "alice"
    assert "secret_sess" not in json.dumps(res)

    cpath = cookie_file_path(tmp_path)
    assert stat.S_IMODE(os.stat(cpath).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(cpath.parent).st_mode) == 0o700
    assert load_cookies(tmp_path)["SESSDATA"] == "secret_sess"
    assert mgr.status()["logged_in"] is True and "secret_sess" not in json.dumps(mgr.status())
    mgr.logout()
    assert not cpath.exists()


def test_bilibili_collector_oldest_first_deferred_cursor_and_disabled_popular(tmp_path: Path) -> None:
    assert map_group_to_tier(["普通"]) == "normal"
    assert map_group_to_tier(["核心UP"]) == "core"
    assert map_group_to_tier(["抽奖屏蔽"]) == "muted"
    assert map_group_to_tier(["普通"], special=True) == "core"
    assert map_group_to_tier(["自定义"], overrides={"自定义": "core"}) == "core"

    store = _MemStore()
    store.set_collector_kv("bilibili:dynamic:cursor", "999")
    store.upsert_source_feed(SourceFeedRecord(id="bili-pop", source="bilibili", feed_key="bilibili_popular", enabled=False))
    img = "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png"
    sub = "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png"
    popular_hit = {"count": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        p = req.url.path
        if p == "/x/web-interface/nav":
            return httpx.Response(200, json={"code": 0, "data": {"isLogin": True, "mid": 7, "wbi_img": {"img_url": img, "sub_url": sub}}})
        if p == "/x/relation/tags":
            return httpx.Response(200, json={"code": 0, "data": [{"tagid": 1, "name": "核心技术"}, {"tagid": 2, "name": "静音列表"}]})
        if p == "/x/relation/followings":
            return httpx.Response(200, json={"code": 0, "data": {"total": 2, "list": [
                {"mid": 100, "uname": "core_up", "sign": "hi", "special": 0, "tag": [1]},
                {"mid": 200, "uname": "muted_up", "sign": "", "special": 0, "tag": [2]},
            ]}})
        if p == "/x/polymer/web-dynamic/v1/feed/all":
            return httpx.Response(200, json={"code": 0, "data": {"items": [
                {"id_str": "1002", "type": "DYNAMIC_TYPE_WORD", "modules": {"module_author": {"mid": 100, "name": "core_up", "pub_ts": 1700000300}, "module_dynamic": {"desc": {"text": "最新动态"}}}},
                {"id_str": "1001", "type": "DYNAMIC_TYPE_WORD", "modules": {"module_author": {"mid": 200, "name": "muted_up", "pub_ts": 1700000200}, "module_dynamic": {"desc": {"text": "静音"}}}},
                {"id_str": "1000", "type": "DYNAMIC_TYPE_AV", "modules": {"module_author": {"mid": 100, "name": "core_up", "pub_ts": 1700000100}, "module_dynamic": {"major": {"archive": {"title": "新评测", "desc": "详情", "bvid": "BV1xx411c7mD"}}}}},
            ]}})
        if p == "/x/web-interface/popular":
            popular_hit["count"] += 1
            return httpx.Response(200, json={"code": 0, "data": {"list": []}})
        if p == "/x/web-interface/wbi/search/type":
            assert "w_rid" in req.url.query.decode()
            return httpx.Response(200, json={"code": 0, "data": {"result": [{"bvid": "BV1ab411c7mD", "title": "搜索结果", "description": "s", "author": "a", "pubdate": 1700000400}]}})
        return httpx.Response(404)

    (tmp_path / "sessions").mkdir(mode=0o700)
    (tmp_path / "sessions" / "bilibili_cookies.json").write_text(json.dumps({"SESSDATA": "s"}), encoding="utf-8")
    col = BilibiliCollector(store, data_dir=tmp_path, http_factory=_mock_client(handler))
    follows = col.sync_follows(cookies={"SESSDATA": "s"})
    assert {f.mid: f.tier for f in follows} == {100: "core", 200: "muted"}

    # Oldest-first limit=1 MUST emit 1000 and advance deferred cursor ONLY to 1000 (not 1002!)
    res = col.collect(limit=1)
    assert [a.native_id for a in res.artifacts] == ["1000"]
    assert res.cursor_updates == {"bilibili:dynamic:cursor": "1000"}
    assert store.get_collector_kv("bilibili:dynamic:cursor") == "999"  # NOT persisted prematurely!

    # Disabled bilibili_popular feed MUST skip network request
    assert col.fetch_popular() == [] and popular_hit["count"] == 0
    assert len(col.search_videos("AI")) == 1


# --- Telegram ---

def test_telegram_distinct_sessions_background_qr_and_delete(tmp_path: Path) -> None:
    assert parse_api_id("12345") == 12345
    assert parse_proxy_url("socks5h://user:pw@127.0.0.1:1080") == ("socks5", "127.0.0.1", 1080, True, "user", "pw")
    with pytest.raises(TelegramAuthError):
        parse_api_id("bad")
    with pytest.raises(TelegramAuthError):
        parse_proxy_url("ftp://bad")
    with pytest.raises(ValueError):
        validate_account_id("../evil")
    assert "+8613800138000" not in redact_phone("err for +8613800138000")

    # Distinct session files for 'default' and 'radar' (#13)
    assert session_path(tmp_path, "default").name == "tg_default.session"
    assert session_path(tmp_path, "radar").name == "tg_radar.session"
    assert session_path(tmp_path, "default") != session_path(tmp_path, "radar")

    gate = asyncio.Event()
    class _SlowQR:
        url = "tg://login?token=abc"
        async def wait(self, timeout=120):
            await gate.wait()
            return SimpleNamespace(id=99, first_name="Bob", last_name="+8613800138000", username="bob", phone="8613800138000")

    class _FakeClient:
        def __init__(self, sess: Path): self.sess = sess
        async def connect(self): pass
        async def disconnect(self): pass
        async def qr_login(self): return _SlowQR()
        async def get_dialogs(self, limit=500):
            ch = type("Channel", (), {"id": 123456789, "title": "NineDigit", "username": "ninedigit", "megagroup": False, "gigagroup": False})()
            return [SimpleNamespace(entity=ch)]

    store = _MemStore()
    mgr = TelegramAuthManager(store, data_dir=tmp_path, api_id="123", api_hash="hash", client_factory=lambda s, *_: _FakeClient(s))

    async def _run():
        qr = await mgr.start_qr_login("acct1")
        assert qr["qr_data_uri"].startswith("data:image/svg+xml;base64,")
        assert (await mgr.poll_qr_login(qr["auth_key"], wait_timeout=0.05))["status"] == "waiting"
        gate.set()
        done = await mgr.poll_qr_login(qr["auth_key"], wait_timeout=1.0)
        assert done["status"] == "confirmed" and "13800138000" not in done["display_name"]
        chs = await mgr.sync_channels("acct1")
        assert chs[0].channel_id == "-1000123456789" and chs[0].kind == "channel"

    asyncio.run(_run())
    spath = session_path(tmp_path, "acct1")
    assert stat.S_IMODE(os.stat(spath).st_mode) == 0o600
    assert mgr.delete_account_session("acct1") is True
    assert not spath.exists()


def _tg_msg(msg_id: int, text: str, *, sender: str = "u1", ts_ms: int | None = 1_700_000_000_000, kind: str = "group", broadcast: bool = False, has_url_entity: bool = False):
    return RawTelegramMessage(account_id="a1", channel_id="-1001", channel_kind=kind, msg_id=msg_id, sender_id=sender, sender_name=sender, text=text, posted_ms=ts_ms, is_broadcast=broadcast, has_url_entity=has_url_entity)


def test_telegram_burst_start_anchor_entities_and_uid_parity() -> None:
    base = 1_700_000_000_000
    # Same sender, <= 10 min from burst start -> merged
    merged = group_tg_bursts([_tg_msg(1, "第一句", ts_ms=base), _tg_msg(2, "第二句", ts_ms=base + BURST_MAX_GAP_MS)])
    assert len(merged) == 1 and merged[0].native_id == "burst:-1001:1:2" and merged[0].scope == ArtifactScope.PRIVATE

    # 0m / 9m / 18m MUST split into 2 bursts anchored on burst_start_ts (#23)
    nine_m = 9 * 60 * 1000
    chained = group_tg_bursts([_tg_msg(1, "a", ts_ms=base), _tg_msg(2, "b", ts_ms=base + nine_m), _tg_msg(3, "c", ts_ms=base + 2 * nine_m)])
    assert len(chained) == 2 and chained[0].native_id == "burst:-1001:1:2" and chained[1].native_id == "3"

    # Hidden URL entity MUST block burst merge (#23)
    assert len(group_tg_bursts([_tg_msg(1, "点击这里", has_url_entity=True, ts_ms=base), _tg_msg(2, "继续", ts_ms=base + 1000)])) == 2

    # UID parity with V1 bridge mapper (#22)
    body = ArtifactBody(text="hello", author="alice", url="https://t.me/test/1", canonical_url="https://t.me/test/1", channel_kind="group")
    assert _compute_uid("-1001", "1", body) == compute_artifact_uid("tg_group", "-1001", "1", compute_canonical_digest(body))

    # Headline / URL / >160c / multi-paragraph / broadcast / untimestamped
    for bad in ("x" * 161, "https://example.com", "t.me/test", "p1\n\np2", "#快讯", "【重磅】", "「引」", "⚡突发", "1. 第一", "一、要点"):
        assert len(group_tg_bursts([_tg_msg(1, bad, ts_ms=base), _tg_msg(2, "ok", ts_ms=base + 1000)])) == 2
    assert group_tg_bursts([_tg_msg(1, "a", kind="channel", ts_ms=base)])[0].scope == ArtifactScope.PUBLIC
    assert len(group_tg_bursts([_tg_msg(1, "a", ts_ms=base), _tg_msg(2, "b", ts_ms=None), _tg_msg(3, "c", ts_ms=base + 2000)])) == 3


def test_telegram_collector_reverse_deferred_cursor_and_error_isolation(tmp_path: Path) -> None:
    # Message URL uses Telethon resolve_id (no leading zero on 9-digit PeerChannel, None for PeerChat)
    ch_9digit = TelegramChannelRecord(account_id="a1", channel_id="-1000123456789", title="Nine", kind="channel", enabled=True)
    ch_basic = TelegramChannelRecord(account_id="a1", channel_id="-1002", title="BasicChat", kind="group", enabled=True)
    ch_pub = TelegramChannelRecord(account_id="a1", channel_id="-1000123456789", username="technews", title="Pub", kind="channel", enabled=True)
    assert _message_url(ch_9digit, 42) == "https://t.me/c/123456789/42"
    assert _message_url(ch_basic, 42) is None
    assert _message_url(ch_pub, 42) == "https://t.me/technews/42"

    store = _MemStore()
    store.upsert_platform_account(PlatformAccountRecord(account_id="a1", platform="telegram", label="main", enabled=True))
    store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1001", title="Grp1", kind="group", enabled=True))
    store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1002", title="FailGrp", kind="group", enabled=True))
    store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1003", title="Blocked", kind="group", enabled=True))
    store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1004", title="FreshGrp", kind="group", enabled=True))
    store.upsert_channel_rule(ChannelRuleRecord(source="tg_group", channel_id="-1003", rule_kind="blacklist"))
    store.set_collector_kv(cursor_key("a1", "-1001"), "10")

    seen_reverse: dict[int, bool] = {}
    class _FakeCollectorClient:
        async def connect(self): pass
        async def disconnect(self): pass
        async def get_messages(self, peer, limit=100, min_id=0, reverse=False):
            cid = getattr(peer, "channel_id", getattr(peer, "chat_id", peer))
            seen_reverse[cid] = reverse
            assert reverse == (min_id > 0)  # min_id==0 -> newest-first, min_id>0 -> oldest-first
            if cid == 1002 or peer == -1002:
                raise RuntimeError("channel temporarily broken")
            if cid == 1004 or peer == -1004:
                return [SimpleNamespace(id=500, message="latest", date=datetime.now(timezone.utc), sender_id=6, sender=SimpleNamespace(first_name="B"))]
            return [
                SimpleNamespace(id=11, message="hello", date=datetime(2026, 1, 1, tzinfo=timezone.utc), sender_id=5, sender=SimpleNamespace(first_name="A")),
                SimpleNamespace(id=12, message="world", date=datetime(2026, 1, 1, 0, 2, tzinfo=timezone.utc), sender_id=5, sender=SimpleNamespace(first_name="A")),
            ]

    col = TelegramCollector(store, data_dir=tmp_path, api_id="1", api_hash="h", client_factory=lambda *_: _FakeCollectorClient())
    res = col.collect(limit=50)
    assert seen_reverse[1001] is True and seen_reverse[1004] is False
    assert [a.native_id for a in res.artifacts] == ["burst:-1001:11:12", "500"]
    assert res.cursor_updates == {cursor_key("a1", "-1001"): "12", cursor_key("a1", "-1004"): "500", "tg:a1:rr_cursor": "-1004"}
    assert store.get_collector_kv(cursor_key("a1", "-1001")) == "10"  # NOT written prematurely (#8)!
    assert any("-1002" in e for e in res.errors)  # Per-channel error isolated (#7)!


# --- Xiaohongshu ---

def test_xhs_mcp_validation_screening_and_deferred_cursor(tmp_path: Path) -> None:
    with pytest.raises(XhsUnavailableError):
        XhsMcpClient("https://evil.example:18060").health()

    # Verify trust_env=False so HTTP_PROXY never intercepts localhost (#15)
    os.environ["HTTP_PROXY"] = "http://127.0.0.1:9999"
    try:
        default_client = XhsMcpClient("http://127.0.0.1:18060")._http_factory()
        try:
            assert default_client._trust_env is False
        finally:
            default_client.close()
    finally:
        os.environ.pop("HTTP_PROXY", None)

    png_b64 = base64.b64encode(b"\x89PNG\r\n\x1a\nfake").decode("ascii")
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v1/login/qrcode":
            return httpx.Response(200, json={"success": True, "data": {"img": png_b64, "timeout": "120s"}})
        if req.url.path == "/api/v1/feeds/list":
            return httpx.Response(200, json={"success": True, "data": {"feeds": [
                {"id": "n1", "xsecToken": "tok1", "noteCard": {"displayTitle": "M4 Mac mini 实测降噪与功耗体验分享指南", "user": {"nickname": "dev"}}},
                {"id": "n2", "xsecToken": "tok2", "noteCard": {"displayTitle": "私信领资料加微vx变现", "user": {"nickname": "spam"}}},
            ]}})
        if req.url.path == "/api/v1/feeds/detail":
            return httpx.Response(200, json={"success": True, "data": {"note": {"title": "M4 Mac mini 实测降噪与功耗体验分享指南", "desc": "很安静"}}})
        if req.url.path == "/api/v1/feeds/search":
            return httpx.Response(200, json={"success": False, "code": "LOGIN_REQUIRED"})
        return httpx.Response(503, json={"success": False})

    client = XhsMcpClient("http://127.0.0.1:18060", http_factory=_mock_client(handler))
    assert client.login_qrcode()["qr_data_uri"].startswith("data:image/png;base64,")
    with pytest.raises(XhsLoginRequiredError):
        client.search("test")

    store = _MemStore()
    col = XhsCollector(store, client=client)
    col.save_config(XhsConfig(collect_home_feed=True, keywords=("mac mini", "ai"), min_click_score=0.5))
    # Partial PUT must merge with existing config rather than wiping keywords
    merged_cfg = col.save_config({"enabled": False})
    assert merged_cfg.enabled is False and merged_cfg.keywords == ("mac mini", "ai")
    col.save_config({"enabled": True, "keywords": []})
    res = col.collect()
    assert [a.native_id for a in res.artifacts] == ["n1"] and res.artifacts[0].scope == ArtifactScope.PUBLIC
    assert len(store.xhs_logs) == 2 and store.xhs_logs[0].clicked is True and store.xhs_logs[1].bucket == "reject"
    assert KEYWORD_CURSOR_KEY not in store.kv

    down_col = XhsCollector(store, client=XhsMcpClient("http://127.0.0.1:18060", http_factory=_mock_client(lambda _: httpx.Response(503))))
    down_res = down_col.collect()
    assert down_res.artifacts == () and down_res.errors == ("XhsUnavailableError",)

    cf = tmp_path / "cookies.json"
    cf.write_text(json.dumps([{"name": "a1", "value": "v"}]), encoding="utf-8")
    assert import_cookies_from_file(cf) == [{"name": "a1", "value": "v"}]
