"""Unit tests for light native V2 source collectors (100% mocked, zero network)."""

from __future__ import annotations

import email
import json
from pathlib import Path
from typing import Any

import httpx

from inforadar.adapters.sources import (
    DropzoneCollector,
    MailCollector,
    RssCollector,
    XiaoheiheCollector,
    build_native_collectors,
    check_we_mp_rss_health,
    extract_email_actions,
)
from inforadar.adapters.sources.common import outbound_ssl_context
from inforadar.adapters.sources.xiaoheihe_collector import sign_url
from inforadar.contracts.artifact import ArtifactScope
from inforadar.contracts.sources import (
    ChannelRuleRecord,
    EmailActionItem,
    SourceFeedRecord,
)


class FakeSourceStore:
    """Minimal in-memory SourceConfigStorePort fake for collector unit tests."""

    def __init__(self) -> None:
        self.feeds: dict[str, SourceFeedRecord] = {}
        self.rules: dict[tuple[str, str, str], ChannelRuleRecord] = {}
        self.kv: dict[str, str] = {}
        self.actions: dict[str, EmailActionItem] = {}

    def upsert_source_feed(self, feed: SourceFeedRecord) -> SourceFeedRecord:
        self.feeds[feed.id] = feed
        return feed

    def list_source_feeds(
        self,
        *,
        source: str | None = None,
        enabled_only: bool = False,
    ) -> list[SourceFeedRecord]:
        out = list(self.feeds.values())
        if source is not None:
            out = [f for f in out if f.source == source]
        if enabled_only:
            out = [f for f in out if f.enabled]
        return out

    def upsert_channel_rule(self, rule: ChannelRuleRecord) -> ChannelRuleRecord:
        self.rules[(rule.source, rule.channel_id, rule.rule_kind)] = rule
        return rule

    def is_channel_blacklisted(self, source: str, channel_id: str) -> bool:
        return (source, channel_id, "blacklist") in self.rules

    def get_collector_kv(self, key: str) -> str | None:
        return self.kv.get(key)

    def set_collector_kv(self, key: str, value: str, *, updated_at: str | None = None) -> None:
        self.kv[key] = value

    def upsert_email_action(self, item: EmailActionItem) -> EmailActionItem:
        self.actions[item.action_id] = item
        return item


class FakeImapMailbox:
    """Mock IMAP4_SSL verifying readonly=True and BODY.PEEK[] semantics."""

    def __init__(self, messages: dict[str, bytes]) -> None:
        self.messages = messages
        self.calls: list[tuple[str, Any]] = []
        self.logged_out = False

    def login(self, username: str, password: str) -> tuple[str, list[bytes]]:
        self.calls.append(("login", username))
        return "OK", [b"Logged in"]

    def select(self, mailbox: str = "INBOX", readonly: bool = False) -> tuple[str, list[bytes]]:
        self.calls.append(("select", (mailbox, readonly)))
        assert readonly is True, "IMAP select MUST be readonly=True"
        return "OK", [b"[UIDVALIDITY 42] OK"]

    def status(self, mailbox: str, names: str) -> tuple[str, list[bytes]]:
        return "OK", [b'INBOX (UIDVALIDITY 42)']

    def uid(self, command: str, *args: Any) -> tuple[str, list[Any]]:
        self.calls.append(("uid", (command, args)))
        if command == "search":
            return "OK", [b" ".join(k.encode() for k in sorted(self.messages, key=int))]
        if command == "fetch":
            uid_key, fetch_spec = str(args[0]), str(args[1])
            assert "PEEK" in fetch_spec.upper(), "IMAP fetch MUST use BODY.PEEK[]"
            return "OK", [(b"1 (UID " + uid_key.encode() + b")", self.messages[uid_key])]
        raise AssertionError(f"Forbidden IMAP command: {command}")

    def logout(self) -> tuple[str, list[bytes]]:
        self.logged_out = True
        return "BYE", [b"bye"]


def test_outbound_ssl_context_respects_allowlist(tmp_path: Path) -> None:
    ca_file = tmp_path / "dummy.pem"
    ca_file.write_text("not-a-cert", encoding="utf-8")
    env = {"OUTBOUND_CA_HOSTS": "api.example.com", "OUTBOUND_CA_FILE": str(ca_file)}
    assert outbound_ssl_context("other.example.com", env) is None
    assert outbound_ssl_context("api.example.com", {}) is None


def test_rss_collector_and_we_mp_rss_health() -> None:
    store = FakeSourceStore()
    store.upsert_source_feed(
        SourceFeedRecord(
            id="f1",
            source="wechat_mp",
            feed_key="mp_tech",
            name="科技公众号",
            url="http://127.0.0.1:14000/feed/mp_tech.atom",
        )
    )
    rss_xml = """<?xml version="1.0" encoding="utf-8"?>
    <rss version="2.0"><channel><title>Tech</title>
    <item>
      <guid>entry-1</guid>
      <title>新架构发布</title>
      <link>https://example.org/post-1</link>
      <description><![CDATA[<p>正文内容</p><img src="https://example.org/a.jpg"/><img width="1" height="1" src="https://example.org/px.gif"/>]]></description>
      <pubDate>Tue, 29 Dec 2026 04:00:00 GMT</pubDate>
    </item></channel></rss>""".encode("utf-8")

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v1/wx/sys/base_info":
            return httpx.Response(200, json={"code": 0, "data": {"docker_version": "2.1.0"}})
        return httpx.Response(200, content=rss_xml, headers={"content-type": "application/xml"})

    transport = httpx.MockTransport(handler)
    health = check_we_mp_rss_health(base_url="http://127.0.0.1:14000", transport=transport)
    assert health["reachable"] is True
    assert health["version"] == "2.1.0"

    collector = RssCollector(store, transport=transport, env={"WE_MP_RSS_BASE_URL": "http://127.0.0.1:14000"})
    res = collector.collect()
    assert len(res.artifacts) == 1
    art = res.artifacts[0]
    assert art.source == "wechat_mp"
    assert art.channel == "mp_tech"
    assert art.scope == ArtifactScope.PUBLIC
    assert art.body is not None and len(art.body.media) == 1
    assert res.meta["we_mp_rss"]["reachable"] is True

    # Cursor updates are deferred (NOT written directly to store before persistence).
    assert store.kv == {}
    assert any(k.startswith("cursor:rss:wechat_mp:mp_tech") for k in res.cursor_updates)
    for k, v in res.cursor_updates.items():
        store.set_collector_kv(k, v)

    # Second run skips already-seen GUID via committed collector_kv cursor.
    res2 = collector.collect()
    assert len(res2.artifacts) == 0

    # Rejects non-http(s) feed URLs (e.g. file://).
    store.upsert_source_feed(
        SourceFeedRecord(id="f-bad", source="rss", feed_key="local_file", name="bad", url="file:///etc/passwd")
    )
    res3 = collector.collect()
    assert any("local_file" in e for e in res3.errors)


def test_xiaoheihe_collector_sign_and_fetch() -> None:
    signed = sign_url("https://api.xiaoheihe.cn/bbs/app/hot_news/main_list?limit=10", timestamp=1700000000, nonce="ABCDEF123456")
    assert "hkey=" in signed and "_time=1700000000" in signed and "nonce=ABCDEF123456" in signed

    store = FakeSourceStore()

    def handler(req: httpx.Request) -> httpx.Response:
        if "hot_news/main_list" in str(req.url):
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "result": {
                        "links": [
                            {
                                "linkid": 12345,
                                "title": "测试游戏公告[cube_smile]",
                                "description": "详细版本更新内容",
                                "topics": [{"name": "PC"}],
                                "imgs": ["https://example.org/cover.jpg"],
                                "modify_at": 1766980800,
                            }
                        ]
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "status": "ok",
                "result": {
                    "link": {"user": {"username": "editor"}, "text": '[{"type":"text","text":"完整正文内容比摘要更长更详细"}]'},
                    "comments": [{"comment": [{"commentid": "c1", "text": "期待更新", "up": 8, "user": {"username": "u1"}}]}],
                },
            },
        )

    collector = XiaoheiheCollector(store, transport=httpx.MockTransport(handler))
    res = collector.collect(limit=10)
    assert len(res.artifacts) == 1
    art = res.artifacts[0]
    assert art.source == "xiaoheihe"
    assert art.scope == ArtifactScope.PUBLIC
    assert art.body is not None
    assert art.body.title == "测试游戏公告"
    assert "完整正文内容" in art.body.text
    assert len(art.body.hot_comments) == 1
    assert store.kv == {}
    assert res.cursor_updates

    # Respects disabled xiaoheihe source_feed rows.
    store.upsert_source_feed(
        SourceFeedRecord(id="xh-off", source="xiaoheihe", feed_key="xiaoheihe_news", enabled=False)
    )
    res_off = collector.collect(limit=10)
    assert res_off.artifacts == ()
    assert res_off.meta.get("disabled") is True


def test_mail_collector_readonly_local_scope_and_actions() -> None:
    store = FakeSourceStore()
    store.upsert_source_feed(
        SourceFeedRecord(
            id="mail-1",
            source="email",
            feed_key="personal_qq",
            name="个人邮箱",
            enabled=True,
            config_json={
                "kind": "imap",
                "host": "imap.example.com",
                "port": 993,
                "username": "user@example.com",
                "password_env": "IMAP_TEST_PW",
                "folders": ["INBOX"],
            },
        )
    )
    msg = email.message.EmailMessage()
    msg["Subject"] = "本月信用卡账单提醒"
    msg["From"] = "billing@bank.example.com"
    msg["Date"] = "Tue, 29 Dec 2026 04:00:00 +0000"
    msg.set_content("本期应还金额 $1234.56，请于 2027-01-10 前完成还款。")
    msg_new = email.message.EmailMessage()
    msg_new["Subject"] = "更新通知"
    msg_new["From"] = "news@example.org"
    msg_new["Date"] = "Tue, 29 Dec 2026 04:05:00 +0000"
    msg_new.set_content("普通通知内容。")
    fake_box = FakeImapMailbox({"101": msg.as_bytes(), "102": msg_new.as_bytes()})
    seen_ssl: list[Any] = []

    def fake_imap_factory(*a: Any, **kw: Any) -> FakeImapMailbox:
        seen_ssl.append(kw.get("ssl_context"))
        return fake_box

    seen_scripts: list[str] = []

    def fake_osascript(script: str, timeout: float) -> str:
        seen_scripts.append(script)
        low = script.lower()
        assert "set read status" not in low
        assert "move " not in low
        assert "delete " not in low
        return "99|||安全验证码|||noreply@example.org|||2026-12-29T04:10:00Z|||您的验证码是 123456"

    collector = MailCollector(
        store,
        env={"IMAP_TEST_PW": "secret", "APPLE_MAIL_ENABLED": "1"},
        imap_factory=fake_imap_factory,
        osascript_runner=fake_osascript,
    )
    res = collector.collect(limit=1)
    assert len(res.artifacts) == 2
    assert all(a.scope == ArtifactScope.LOCAL for a in res.artifacts)
    assert fake_box.logged_out is True
    assert seen_ssl and seen_ssl[0] is not None and seen_ssl[0].check_hostname is True
    assert store.kv == {}
    assert any(k.startswith("cursor:email:imap:") for k in res.cursor_updates)
    assert json.loads(res.cursor_updates["cursor:email:imap:personal_qq:INBOX"])["uid"] == 101
    assert len(seen_scripts) == 1
    assert len(store.actions) == 2
    kinds = {act.kind for act in store.actions.values()}
    assert kinds == {"bill", "verification"}
    bill = next(act for act in store.actions.values() if act.kind == "bill")
    assert bill.amount == "$1234.56"
    assert bill.deadline == "2027-01-10"

    # Folder name differentiates action_id hashes for matching UIDs across folders.
    a1 = extract_email_actions(message_id="42:1", account_id="a", subject="账单", sender="b", body="$10", received_ms=1, folder="INBOX")
    a2 = extract_email_actions(message_id="42:1", account_id="a", subject="账单", sender="b", body="$10", received_ms=1, folder="Archive")
    assert a1[0].action_id != a2[0].action_id

    # Disallowed password_env prefix is rejected with an error.
    bad_store = FakeSourceStore()
    bad_store.upsert_source_feed(
        SourceFeedRecord(
            id="mail-bad",
            source="email",
            feed_key="bad",
            enabled=True,
            config_json={"kind": "imap", "host": "imap.example.com", "username": "u", "password_env": "BRAVE_API_KEY"},
        )
    )
    bad_res = MailCollector(bad_store, env={"BRAVE_API_KEY": "nope"}, imap_factory=fake_imap_factory).collect()
    assert not bad_res.artifacts and any("ValueError" in e for e in bad_res.errors)

    # Helper works cleanly in isolation too.
    assert extract_email_actions(
        message_id="m0",
        account_id="a0",
        subject="普通周报",
        sender="news@example.org",
        body="本周行业观察汇总。",
        received_ms=1766980800000,
    ) == []


def test_dropzone_collector_atomic_move_and_corrupt_handling(tmp_path: Path) -> None:
    store = FakeSourceStore()
    dz = tmp_path / "dropzone"
    pending = dz / "pending"
    media = dz / "media"
    pending.mkdir(parents=True)
    media.mkdir(parents=True)
    img_path = media / "pic.png"
    img_path.write_bytes(b"png")

    good_qq = {
        "source": "qq_group",
        "channel_id": "10001",
        "channel_name": "测试群",
        "message_id": "qq-m1",
        "author": "群友A",
        "timestamp": "2026-12-29T04:00:00Z",
        "content": "讨论一条新消息",
        "images": [{"ref": str(img_path), "ocr_text": "图片文字"}],
    }
    good_wx = {
        "source": "wechat_group",
        "channel_id": "wx_20002",
        "channel_name": "微信群",
        "message_id": "wx-m1",
        "author": "群友B",
        "timestamp": 1766980800,
        "content": "另一条微信消息",
    }
    (pending / "batch.jsonl").write_text(
        json.dumps(good_qq, ensure_ascii=False) + "\n{bad json\n" + json.dumps(good_wx, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (dz / "corrupt.json").write_text("{not valid", encoding="utf-8")
    (pending / "qq_heartbeat.json").write_text(
        json.dumps({"source": "qq_group", "status": "ok"}),
        encoding="utf-8",
    )
    (pending / "mail_drop.json").write_text(
        json.dumps({"source": "email", "channel_id": "mb", "message_id": "em-1", "content": "私密邮件"}),
        encoding="utf-8",
    )

    collector = DropzoneCollector(tmp_path, store=store)
    res = collector.collect()
    assert len(res.artifacts) == 3
    by_src = {a.source: a for a in res.artifacts}
    assert by_src["qq_group"].scope == ArtifactScope.PRIVATE
    assert by_src["wechat_group"].scope == ArtifactScope.PRIVATE
    assert by_src["email"].scope == ArtifactScope.LOCAL
    assert not (pending / "batch.jsonl").exists()
    assert (dz / "processed" / "batch.jsonl").exists()
    assert (dz / "processed" / "qq_heartbeat.json").exists()
    assert not (dz / "corrupt.json").exists()
    assert (dz / "failed" / "corrupt.json").exists()
    assert list((dz / "failed").glob("batch-failed-*.jsonl"))
    assert store.kv == {}
    assert "heartbeat:dropzone:qq_group" in res.cursor_updates

    # Limit pagination MUST NOT archive a file before all records are emitted.
    (pending / "paged.jsonl").write_text(
        "\n".join(
            json.dumps({"source": "qq_group", "channel_id": "g1", "message_id": f"p-{i}", "content": f"msg {i}"})
            for i in range(3)
        )
        + "\n",
        encoding="utf-8",
    )
    page1 = collector.collect(limit=2)
    assert len(page1.artifacts) == 2
    assert (pending / "paged.jsonl").exists()
    for k, v in page1.cursor_updates.items():
        store.set_collector_kv(k, v)
    page2 = collector.collect(limit=2)
    assert len(page2.artifacts) == 1
    assert not (pending / "paged.jsonl").exists()
    assert (dz / "processed" / "paged.jsonl").exists()

    # Blacklisted channels and malformed images field are skipped/quarantined safely.
    store.upsert_channel_rule(ChannelRuleRecord(source="qq_group", channel_id="blocked_g", rule_kind="blacklist"))
    (pending / "bl.jsonl").write_text(
        json.dumps({"source": "qq_group", "channel_id": "blocked_g", "message_id": "b1", "content": "drop"})
        + "\n"
        + json.dumps({"source": "qq_group", "channel_id": "ok_g", "message_id": "bad-img", "content": "x", "images": "oops"})
        + "\n",
        encoding="utf-8",
    )
    res_bl = collector.collect()
    assert res_bl.artifacts == ()
    assert res_bl.meta["skipped_blacklisted"] == 1
    assert res_bl.meta["failed_files"] == 1

    factory_map = build_native_collectors(store, data_dir=tmp_path, env={})
    assert {"rss", "xiaoheihe", "mail", "dropzone"}.issubset(factory_map.keys())


def test_apple_mail_emlx_reader_and_custom_ca_strict_flag(tmp_path: Path, monkeypatch: Any) -> None:
    import ssl
    from inforadar.adapters.sources import common as src_common

    # 1. Verify VERIFY_X509_STRICT cleared ONLY when loading custom OUTBOUND_CA_FILE.
    class FakeSslCtx:
        def __init__(self) -> None:
            self.verify_flags = getattr(ssl, "VERIFY_X509_STRICT", 0x20)
            self.loaded: str | None = None

        def load_verify_locations(self, cafile: str) -> None:
            self.loaded = cafile

    fake_ctx = FakeSslCtx()
    monkeypatch.setattr(src_common.ssl, "create_default_context", lambda: fake_ctx)
    ca = tmp_path / "proxy-ca.pem"
    ca.write_text("dummy", encoding="utf-8")
    ctx = outbound_ssl_context("api.xiaoheihe.cn", {"OUTBOUND_CA_HOSTS": "api.xiaoheihe.cn", "OUTBOUND_CA_FILE": str(ca)})
    assert ctx is fake_ctx and fake_ctx.loaded == str(ca)
    assert (fake_ctx.verify_flags & getattr(ssl, "VERIFY_X509_STRICT", 0x20)) == 0

    # 2. Verify read-only .emlx scanner skips Trash/Drafts/Sent, honors APPLE_MAIL_INCLUDE_JUNK, emits LOCAL.
    mail_root = tmp_path / "Mail"
    inbox_dir = mail_root / "V10" / "acct" / "INBOX.mbox" / "Data" / "Messages"
    trash_dir = mail_root / "V10" / "acct" / "Trash.mbox" / "Data" / "Messages"
    junk_dir = mail_root / "V10" / "acct" / "Junk.mbox" / "Data" / "Messages"
    for d in (inbox_dir, trash_dir, junk_dir):
        d.mkdir(parents=True)

    def write_emlx(path: Path, subj: str, body: str) -> None:
        m = email.message.EmailMessage()
        m["Subject"] = subj
        m["From"] = "sender@example.com"
        m["Date"] = "Tue, 29 Dec 2026 04:00:00 +0000"
        m.set_content(body)
        raw = m.as_bytes()
        path.write_bytes(f"{len(raw)}\n".encode("ascii") + raw + b"<plist>ignored</plist>")

    write_emlx(inbox_dir / "10.emlx", "水电账单提醒", "应缴金额 ¥88.00，请于 2027-01-05 前缴费。")
    write_emlx(trash_dir / "11.emlx", "已删除账单", "应忽略")
    write_emlx(junk_dir / "12.emlx", "垃圾邮件", "低优先级广告")

    store = FakeSourceStore()
    res_no_junk = MailCollector(
        store,
        env={"APPLE_MAIL_ENABLED": "1", "APPLE_MAIL_ROOT": str(mail_root), "APPLE_MAIL_INCLUDE_JUNK": "0"},
    ).collect(limit=20)
    assert len(res_no_junk.artifacts) == 1
    assert res_no_junk.artifacts[0].scope == ArtifactScope.LOCAL
    assert res_no_junk.artifacts[0].body is not None and "水电账单提醒" in res_no_junk.artifacts[0].body.title
    assert store.kv == {} and "cursor:email:apple_mail:inbox" in res_no_junk.cursor_updates
    assert len(store.actions) == 1 and next(iter(store.actions.values())).amount == "¥88.00"

    res_with_junk = MailCollector(
        FakeSourceStore(),
        env={"APPLE_MAIL_ENABLED": "1", "APPLE_MAIL_ROOT": str(mail_root), "APPLE_MAIL_INCLUDE_JUNK": "1"},
    ).collect(limit=20)
    assert len(res_with_junk.artifacts) == 2


def test_dropzone_defer_archive_mail_fifo_and_rss_backlog(tmp_path: Path) -> None:
    # 1. Dropzone defer_archive=True keeps files in pending/ until on_commit runs.
    dz = tmp_path / "dropzone"
    pending = dz / "pending"
    pending.mkdir(parents=True)
    drop_file = pending / "commit_test.json"
    drop_file.write_text(json.dumps({"source": "qq_group", "channel_id": "g1", "message_id": "m1", "content": "hi"}), encoding="utf-8")
    hb_file = pending / "qq_heartbeat.json"
    hb_file.write_text(json.dumps({"source": "qq_group", "status": "ok"}), encoding="utf-8")

    dz_res = DropzoneCollector(tmp_path, store=FakeSourceStore()).collect(defer_archive=True)
    assert len(dz_res.artifacts) == 1
    assert len(dz_res.on_commit) == 2
    assert drop_file.exists() and hb_file.exists()
    for cb in dz_res.on_commit:
        cb()
    assert not drop_file.exists() and (dz / "processed" / "commit_test.json").exists()
    assert not hb_file.exists() and (dz / "processed" / "qq_heartbeat.json").exists()

    # 2. Mail FIFO seen_ids preserves new 5-digit IDs alongside 550+ 4-digit IDs.
    mail_root = tmp_path / "MailFifo"
    inbox_dir = mail_root / "V10" / "acct" / "INBOX.mbox" / "Data" / "Messages"
    inbox_dir.mkdir(parents=True)
    m = email.message.EmailMessage()
    m["Subject"] = "新邮件"
    m["From"] = "a@example.com"
    m["Date"] = "Tue, 29 Dec 2026 04:00:00 +0000"
    m.set_content("正文")
    raw = m.as_bytes()
    (inbox_dir / "10000.emlx").write_bytes(f"{len(raw)}\n".encode("ascii") + raw)
    mail_store = FakeSourceStore()
    prior_ids = [f"apple_mail:V10:{i}" for i in range(2000, 2600)]
    mail_store.set_collector_kv("cursor:email:apple_mail:inbox", json.dumps(prior_ids))
    mail_res = MailCollector(
        mail_store, env={"APPLE_MAIL_ENABLED": "1", "APPLE_MAIL_ROOT": str(mail_root)}
    ).collect(limit=10)
    saved_ids = json.loads(mail_res.cursor_updates["cursor:email:apple_mail:inbox"])
    assert "apple_mail:V10:10000" in saved_ids
    assert saved_ids[-1] == "apple_mail:V10:10000"
    assert len(saved_ids) == 601

    # 3. RSS scans past already-seen top entry to fetch unseen backlog when limit=1.
    rss_store = FakeSourceStore()
    rss_store.upsert_source_feed(
        SourceFeedRecord(id="rss-bg", source="rss", feed_key="bg", name="bg", url="https://example.org/feed.xml")
    )
    rss_store.set_collector_kv("cursor:rss:rss:bg", json.dumps({"last_seen_ms": 0, "seen_ids": ["id-new"]}))
    xml = """<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>T</title>
      <item><guid>id-new</guid><title>已读</title><link>https://example.org/1</link></item>
      <item><guid>id-old</guid><title>未读补抓</title><link>https://example.org/2</link></item>
    </channel></rss>""".encode("utf-8")
    rss_res = RssCollector(rss_store, transport=httpx.MockTransport(lambda r: httpx.Response(200, content=xml))).collect(limit=1)
    assert len(rss_res.artifacts) == 1
    assert rss_res.artifacts[0].native_id == "id-old"

