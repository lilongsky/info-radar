"""Unit tests for Phase 2 native source orchestration, constitution, HTTP routes, CSRF, and CLI."""

from __future__ import annotations

import http.client
import json
import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from inforadar.adapters.sqlite import SqliteOpsStore, SqliteRadarStore, SqliteSourceConfigStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.sources import BilibiliFollowRecord, EmailActionItem, XhsScreenLogRecord
from inforadar.entrypoints.cli import build_cli_parser, dispatch_cli
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.http.server import create_http_server
from inforadar.usecases.collect_native import reset_collect_state, run_native_collectors
from inforadar.usecases.constitution import MAX_CONSTITUTION_BYTES, read_constitution, write_constitution


class _FixedClock:
    def __init__(self, ts_ms: int = 1_767_000_000_000) -> None:
        self.ts_ms = ts_ms

    def now_ms(self) -> int:
        return self.ts_ms


@dataclass
class _FakeCollectResult:
    source: str
    artifacts: tuple[ArtifactEnvelope, ...] = ()
    fetched_count: int = 0
    errors: tuple[str, ...] = ()
    meta: dict[str, Any] = field(default_factory=dict)


def _make_art(uid: str, source: str = "rss", channel: str = "feed-1", text: str = "hello") -> ArtifactEnvelope:
    return ArtifactEnvelope(
        uid=uid, source=source, channel=channel, native_id=uid, rev=1,
        posted_ms=1_767_000_000_000, received_ms=1_767_000_000_000, known_ms=1_767_000_000_000,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title=text, text=text),
    )


@pytest.fixture()
def env_rt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    reset_collect_state()
    monkeypatch.delenv("INFORADAR_INGEST_TOKEN", raising=False)
    monkeypatch.delenv("INFORADAR_NATIVE_COLLECT", raising=False)
    data_root = tmp_path / "data"
    web_root = tmp_path / "web"
    web_root.mkdir()
    init_databases(data_root)
    r_conn = open_sqlite(data_root / "radar.sqlite", allow_create=False)
    o_conn = open_sqlite(data_root / "ops.sqlite", allow_create=False)
    radar_store = SqliteRadarStore(r_conn)
    ops_store = SqliteOpsStore(o_conn)
    cfg_store = SqliteSourceConfigStore(o_conn)
    clock = _FixedClock()
    cfg = RuntimeConfig(env="shadow")

    class _FakeBiliAuth:
        def status(self) -> dict[str, Any]:
            return {"logged_in": True, "account": {"uname": "tester"}}

        def generate_qr(self) -> dict[str, Any]:
            return {"qrcode_key": "k123", "qr_data_uri": "data:image/svg+xml;base64,PHN2Zz4=", "expires_in": 180}

        def poll_qr(self, key: str) -> dict[str, Any]:
            return {"status": "confirmed", "logged_in": True, "cookies": {"SESSDATA": "SECRET_SHOULD_STRIP"}}

        def logout(self) -> dict[str, Any]:
            return {"ok": True, "logged_in": False}

    class _FakeBiliCollector:
        def sync_follows(self) -> list[BilibiliFollowRecord]:
            rec = BilibiliFollowRecord(mid=101, uname="UP主A", tier="core")
            cfg_store.upsert_bilibili_follow(rec)
            return [rec]

        def search_videos(self, keyword: str, *, limit: int = 20) -> list[dict[str, Any]]:
            return [{"title": f"video:{keyword}", "limit": limit}]

    class _FakeTgAuth:
        async def start_qr_login(self, account_id: str = "default") -> dict[str, Any]:
            return {"auth_key": "ak1", "account_id": account_id, "status": "waiting", "qr_data_uri": "data:image/svg+xml;base64,PHN2Zz4="}

        async def poll_qr_login(self, auth_key: str) -> dict[str, Any]:
            return {"status": "confirmed", "account_id": "tg1", "auth_key": auth_key}

        async def start_phone_login(self, phone: str, account_id: str = "default") -> dict[str, Any]:
            return {"auth_key": "pk1", "account_id": account_id, "status": "code_sent"}

        async def submit_code(self, auth_key: str, code: str, *, password: str = "") -> dict[str, Any]:
            return {"status": "password_required" if not password else "confirmed", "auth_key": auth_key}

        async def submit_password(self, auth_key: str, password: str) -> dict[str, Any]:
            return {"status": "confirmed", "auth_key": auth_key}

        async def sync_channels(self, account_id: str = "default") -> list[dict[str, Any]]:
            return [{"account_id": account_id, "channel_id": "-1001", "title": "Chan"}]

    class _FakeXhsClient:
        def login_status(self) -> dict[str, Any]:
            return {"is_logged_in": True, "username": "xhs_user"}

        def login_qrcode(self) -> dict[str, Any]:
            return {"status": "pending", "qr_data_uri": "data:image/png;base64,AAAA"}

    class _FakeXhsCollector:
        def __init__(self) -> None:
            self._client = _FakeXhsClient()
            self._cfg: dict[str, Any] = {"keywords": ["科技"], "enabled": True}

        def get_config(self) -> dict[str, Any]:
            return dict(self._cfg)

        def save_config(self, payload: dict[str, Any]) -> dict[str, Any]:
            self._cfg.update(payload)
            return dict(self._cfg)

    class _GoodCollector:
        def collect(self, *, limit: int = 200) -> _FakeCollectResult:
            return _FakeCollectResult(source="rss", artifacts=(_make_art("u1"),), fetched_count=1)

    class _FailCollector:
        def collect(self, *, limit: int = 200) -> _FakeCollectResult:
            raise RuntimeError("network down")

    class _AsyncTgCollector:
        async def collect_all(self, *, limit_per_channel: int = 100) -> list[ArtifactEnvelope]:
            return [_make_art("tg1", source="telegram", channel="-1001", text="chat line")]

    import_calls: list[dict[str, Any]] = []

    def _fake_importer(**kwargs: Any) -> dict[str, Any]:
        import_calls.append(dict(kwargs))
        return {"dry_run": kwargs["dry_run"], "counts": {"source_feeds": 3}}

    rt = SimpleNamespace(
        env="shadow", data_root=data_root, web_root=web_root, config=cfg,
        radar_store=radar_store, derived_store=None, ops_store=ops_store,
        clock=clock, source_config_store=cfg_store,
        native_collectors={"rss": _GoodCollector(), "broken": _FailCollector(), "telegram": _AsyncTgCollector(), "bilibili": _FakeBiliCollector(), "xiaohongshu": _FakeXhsCollector()},
        bilibili_auth=_FakeBiliAuth(), telegram_auth=_FakeTgAuth(),
        v1_config_importer=_fake_importer,
        wechat_mp_health_fn=lambda: {"reachable": True, "base_url": "http://127.0.0.1:14000", "version": "1.0"},
        write_lock=None, import_calls=import_calls,
    )
    yield rt
    r_conn.close()
    o_conn.close()


def _req(rt: Any, method: str, path: str, body: dict[str, Any] | None = None, *, query: str = "", headers: dict[str, str] | None = None):
    raw = json.dumps(body).encode("utf-8") if body is not None else b""
    return handle_api_request(method, path, query, raw, rt, headers=headers)


def test_constitution_atomic_0600_backup_and_sanitization(env_rt: Any) -> None:
    st, data = _req(env_rt, "GET", "/api/constitution")
    assert st == 200 and data["exists"] is False and data["content"] == ""

    st, saved = _req(env_rt, "PUT", "/api/constitution", {"content": "Rule A\r\n\x00\x07Rule B"})
    assert st == 200 and saved["content"] == "Rule A\nRule B" and saved["changed"] is True
    cpath = env_rt.data_root / "constitution.md"
    assert stat.S_IMODE(cpath.stat().st_mode) == 0o600

    st, updated = _req(env_rt, "PUT", "/api/constitution", {"content": "Rule A\nRule C"})
    assert st == 200 and updated["backup_path"]
    bpath = env_rt.data_root / updated["backup_path"]
    assert bpath.is_file() and bpath.read_text(encoding="utf-8") == "Rule A\nRule B"
    assert stat.S_IMODE(bpath.stat().st_mode) == 0o600

    st, err = _req(env_rt, "PUT", "/api/constitution", {"content": "x" * (MAX_CONSTITUTION_BYTES + 1)})
    assert st == 400 and "max size" in err["error"]
    assert read_constitution(env_rt.data_root)["content"] == "Rule A\nRule C"
    assert write_constitution(env_rt.data_root, "Rule A\nRule C", now_ms=100)["changed"] is False


def test_feeds_rules_and_email_actions_crud(env_rt: Any) -> None:
    st, created = _req(env_rt, "POST", "/api/sources/feeds", {"source": "rss", "feed_key": "k1", "name": "Tech", "url": "https://example.com/rss", "tier": "high"})
    assert st == 201 and created["feed"]["tier"] == "high"
    fid = created["feed"]["id"]

    st, listed = _req(env_rt, "GET", "/api/sources/feeds", query="source=rss&enabled_only=1")
    assert st == 200 and len(listed["feeds"]) == 1

    st, upd = _req(env_rt, "PUT", f"/api/sources/feeds/{fid}", {"enabled": False, "name": "Tech2"})
    assert st == 200 and upd["feed"]["enabled"] is False and upd["feed"]["name"] == "Tech2"

    st, deleted = _req(env_rt, "DELETE", f"/api/sources/feeds/{fid}")
    assert st == 200 and deleted["deleted"] is True

    st, rule = _req(env_rt, "POST", "/api/channels/rules", {"source": "telegram", "channel_id": "-10099", "rule_kind": "blacklist", "reason": "noise"})
    assert st == 201 and rule["rule"]["tier"] == "muted"
    assert _req(env_rt, "GET", "/api/channels/rules", query="rule_kind=blacklist")[1]["rules"][0]["channel_id"] == "-10099"
    assert _req(env_rt, "DELETE", "/api/channels/rules", {"source": "telegram", "channel_id": "-10099", "rule_kind": "blacklist"})[0] == 200

    env_rt.source_config_store.upsert_email_action(EmailActionItem(action_id="ea1", subject="账单提醒", kind="bill", status="pending"))
    assert _req(env_rt, "GET", "/api/email/actions", query="status=pending")[1]["actions"][0]["action_id"] == "ea1"
    st, done = _req(env_rt, "POST", "/api/email/actions/ea1/status", {"status": "done"})
    assert st == 200 and done["action"]["status"] == "done"
    assert _req(env_rt, "POST", "/api/email/actions/ea1/status", {"status": "bad"})[0] == 400
    assert _req(env_rt, "POST", "/api/email/actions/missing/status", {"status": "done"})[0] == 404


def test_direct_ingest_token_and_shortcut(env_rt: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    st, res = _req(env_rt, "POST", "/api/ingest/shortcut", {"url": "https://example.com/p/1", "note": "interesting"})
    assert st == 201 and res["ingested_count"] == 1 and res["stream"] == "shortcut_ingest"
    art = env_rt.radar_store.get_artifact_by_uid(res["uids"][0])
    assert art is not None and art.scope == ArtifactScope.PRIVATE

    monkeypatch.setenv("INFORADAR_INGEST_TOKEN", "tok-secret")
    assert _req(env_rt, "POST", "/api/ingest", {"text": "blocked"})[0] == 401
    assert _req(env_rt, "POST", "/api/ingest", {"text": "blocked"}, headers={"X-Ingest-Token": "wrong"})[0] == 401
    st, ok = _req(env_rt, "POST", "/api/ingest", {"text": "allowed", "scope": "local"}, headers={"Authorization": "Bearer tok-secret"})
    assert st == 201 and env_rt.radar_store.get_artifact_by_uid(ok["uids"][0]).scope == ArtifactScope.LOCAL


def test_collect_isolation_import_v1_and_wechat_health(env_rt: Any) -> None:
    subset = {k: env_rt.native_collectors[k] for k in ("rss", "broken", "telegram")}
    res = run_native_collectors(
        subset, radar_store=env_rt.radar_store, ops_store=env_rt.ops_store,
        clock=env_rt.clock, config=env_rt.config,
    )
    assert res["sources"]["rss"]["ingested_count"] == 1
    assert res["sources"]["telegram"]["ingested_count"] == 1
    assert res["sources"]["broken"]["status"] == "unavailable"
    assert res["error_count"] == 1

    st, imp_dry = _req(env_rt, "POST", "/api/sources/import-v1", {})
    assert st == 200 and imp_dry["dry_run"] is True
    st, imp_app = _req(env_rt, "POST", "/api/sources/import-v1", {"apply": True})
    assert st == 200 and imp_app["dry_run"] is False

    st, health = _req(env_rt, "GET", "/api/wechat-mp/health")
    assert st == 200 and health["ok"] is True and health["status"] == "ok"


def test_bootstrap_wires_native_services_offline(tmp_path: Path) -> None:
    from inforadar.bootstrap import build_runtime
    data_root = tmp_path / "boot_data"
    init_databases(data_root)
    rt = build_runtime(env="shadow", data_root=data_root, offline=True)
    try:
        assert rt.source_config_store is not None
        assert rt.bilibili_auth is not None
        assert rt.telegram_auth is not None
        assert callable(rt.v1_config_importer)
        assert callable(rt.wechat_mp_health_fn)
        assert {"rss", "xiaoheihe", "mail", "dropzone"}.issubset(set(rt.native_collectors or {}))
    finally:
        if rt.close_fn is not None:
            rt.close_fn()


def test_platform_routes_bilibili_telegram_xhs(env_rt: Any) -> None:
    assert _req(env_rt, "GET", "/api/bilibili/status")[1]["logged_in"] is True
    qr = _req(env_rt, "POST", "/api/bilibili/qr/generate")[1]
    assert qr["qr_svg_data_uri"].startswith("data:image/svg+xml;base64,")
    polled = _req(env_rt, "POST", "/api/bilibili/qr/poll", {"qrcode_key": "k123"})[1]
    assert polled["logged_in"] is True and "cookies" not in polled
    assert _req(env_rt, "POST", "/api/bilibili/follows/sync")[1]["synced"] == 1
    assert _req(env_rt, "PUT", "/api/bilibili/follows/101/tier", {"tier": "muted"})[1]["follow"]["tier"] == "muted"
    assert _req(env_rt, "POST", "/api/bilibili/discovery", {"keyword": "ai"})[1]["count"] == 1

    st, acct = _req(env_rt, "POST", "/api/telegram/accounts", {"account_id": "tg1", "label": "主号"})
    assert st == 201 and acct["account"]["account_id"] == "tg1"
    assert _req(env_rt, "PUT", "/api/telegram/accounts/tg1/toggle", {"enabled": False})[1]["account"]["enabled"] is False
    tg_qr = _req(env_rt, "POST", "/api/telegram/auth/qr/start", {"account_id": "tg1"})[1]
    assert tg_qr["qr_svg_data_uri"].startswith("data:image/svg+xml;base64,")
    assert _req(env_rt, "POST", "/api/telegram/auth/qr/poll", {"auth_key": tg_qr["auth_key"]})[1]["status"] == "confirmed"
    sent = _req(env_rt, "POST", "/api/telegram/auth/phone/send-code", {"account_id": "tg1", "phone": "+10000000000"})[1]
    assert _req(env_rt, "POST", "/api/telegram/auth/phone/verify", {"phone_code_hash": sent["phone_code_hash"], "code": "12345"})[1]["status"] == "password_required"
    assert _req(env_rt, "POST", "/api/telegram/auth/2fa", {"auth_key": sent["auth_key"], "password": "pw"})[1]["status"] == "confirmed"
    assert _req(env_rt, "POST", "/api/telegram/channels/sync", {"account_id": "tg1"})[1]["synced"] == 1
    assert _req(env_rt, "DELETE", "/api/telegram/accounts/tg1")[0] == 200

    assert _req(env_rt, "GET", "/api/xiaohongshu/status")[1]["logged_in"] is True
    assert _req(env_rt, "GET", "/api/xiaohongshu/qr")[1]["qr_svg_data_uri"].startswith("data:image/png;base64,")
    assert _req(env_rt, "PUT", "/api/xiaohongshu/config", {"enabled": False})[1]["config"]["enabled"] is False
    env_rt.source_config_store.append_xhs_screen_log(XhsScreenLogRecord(channel_id="c1", feed_id="f1", title="note", bucket="pick"))
    assert len(_req(env_rt, "GET", "/api/xiaohongshu/screen-logs")[1]["logs"]) == 1


def test_http_server_csrf_origin_and_content_type(env_rt: Any) -> None:
    srv = create_http_server(env_rt, host="127.0.0.1", port=0)
    import threading
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        port = srv.server_address[1]
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("PUT", "/api/constitution", body='{"content":"x"}', headers={"Content-Type": "application/json", "Origin": "https://evil.example"})
        assert conn.getresponse().status == 403
        conn.close()

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("POST", "/api/sources/feeds", body="not-json", headers={"Content-Type": "text/plain"})
        assert conn.getresponse().status == 415
        conn.close()

        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("POST", "/api/sources/feeds", body='{"source":"rss","feed_key":"ok","url":"https://a.example/rss"}', headers={"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{port}"})
        assert conn.getresponse().status == 201
        conn.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_cli_phase2_commands_and_flags(env_rt: Any) -> None:
    parser = build_cli_parser()
    a1 = parser.parse_args(["collect", "--source", "rss", "--limit", "50"])
    assert a1.command == "collect" and a1.source == "rss" and a1.limit == 50
    assert dispatch_cli(a1, env_rt) == 0

    a2 = parser.parse_args(["import-v1-sources", "--apply", "--v1-db", "/tmp/v1.db"])
    assert a2.command == "import-v1-sources" and a2.apply is True
    assert dispatch_cli(a2, env_rt) == 0
    assert env_rt.import_calls[-1]["dry_run"] is False

    a3 = parser.parse_args(["sync-and-cycle", "--native"])
    assert a3.command == "sync-and-cycle" and a3.native is True and a3.v1_db is None

    a4 = parser.parse_args(["sync-and-cycle"])
    assert dispatch_cli(a4, env_rt) == 2


def test_codex_audit_fixes_p0_to_p2(env_rt: Any, tmp_path: Path) -> None:
    # #1 (P0): email source forced to LOCAL even when caller requests public
    st, em = _req(env_rt, "POST", "/api/ingest", {"source": "email", "text": "private bill", "scope": "public"})
    assert st == 201 and env_rt.radar_store.get_artifact_by_uid(em["uids"][0]).scope == ArtifactScope.LOCAL
    st, im = _req(env_rt, "POST", "/api/ingest/shortcut", {"source": "imap", "text": "otp 1234", "scope": "public"})
    assert st == 201 and env_rt.radar_store.get_artifact_by_uid(im["uids"][0]).scope == ArtifactScope.LOCAL

    # #2 (P0) & #27 (P2): reject path overrides and non-bool/conflicting apply/dry_run
    assert _req(env_rt, "POST", "/api/sources/import-v1", {"constitution_path": "/etc/passwd"})[0] == 400
    assert _req(env_rt, "POST", "/api/sources/import-v1", {"v1_db_path": "/tmp/other.db"})[0] == 400
    assert _req(env_rt, "POST", "/api/sources/import-v1", {"apply": "false"})[0] == 400
    assert _req(env_rt, "POST", "/api/sources/import-v1", {"apply": True, "dry_run": True})[0] == 400

    # #4 (P0): password_env allowlist on source_feed
    assert _req(env_rt, "POST", "/api/sources/feeds", {"source": "mail", "feed_key": "m1", "config_json": {"password_env": "BRAVE_API_KEY"}})[0] == 400
    assert _req(env_rt, "POST", "/api/sources/feeds", {"source": "mail", "feed_key": "m2", "config_json": {"password_env": "EMAIL_IMAP_PASS"}})[0] == 201

    # #21 (P1): direct ingest hashes full text (beyond 512 chars)
    prefix = "a" * 600
    u1 = _req(env_rt, "POST", "/api/ingest", {"text": prefix + "ONE"})[1]["uids"][0]
    u2 = _req(env_rt, "POST", "/api/ingest", {"text": prefix + "TWO"})[1]["uids"][0]
    assert u1 != u2

    # #8 (P1) & #24 (P2): deferred cursor_updates committed strictly after ingest, truthful status on errors
    @dataclass
    class _CursorRes:
        source: str
        artifacts: tuple[ArtifactEnvelope, ...] = ()
        fetched_count: int = 1
        errors: tuple[str, ...] = ()
        status: str = "partial"
        cursor_updates: dict[str, str] = field(default_factory=dict)

    class _PartialCursorCollector:
        def collect(self, *, limit: int = 200) -> _CursorRes:
            return _CursorRes(source="cur", artifacts=(_make_art("cu1", source="cur"),), errors=("timeout",), cursor_updates={"cur:k": "v1"})

    out = run_native_collectors(
        {"cur": _PartialCursorCollector()}, radar_store=env_rt.radar_store, ops_store=env_rt.ops_store,
        clock=env_rt.clock, config=env_rt.config, source_config_store=env_rt.source_config_store,
    )
    assert out["sources"]["cur"]["status"] == "partial"
    assert env_rt.source_config_store.get_collector_kv("cur:k") == "v1"

    # #8 persistence failure must NOT advance cursor
    class _BrokenRadar:
        def ingest_batch_with_checkpoint(self, **kwargs: Any) -> Any:
            raise RuntimeError("disk full")

    class _FailCursorCollector:
        def collect(self, *, limit: int = 200) -> _CursorRes:
            return _CursorRes(source="cur2", artifacts=(_make_art("cu2", source="cur2"),), cursor_updates={"cur2:k": "v2"})

    run_native_collectors(
        {"cur2": _FailCursorCollector()}, radar_store=_BrokenRadar(), ops_store=env_rt.ops_store,
        clock=env_rt.clock, config=env_rt.config, source_config_store=env_rt.source_config_store,
    )
    assert env_rt.source_config_store.get_collector_kv("cur2:k") is None

    # #13 (P1): delete_account_session called on Telegram account delete
    deleted_sessions: list[str] = []
    env_rt.telegram_auth.delete_account_session = lambda acct: deleted_sessions.append(acct.account_id)
    assert _req(env_rt, "POST", "/api/telegram/accounts", {"account_id": "tg_del", "label": "temp"})[0] == 201
    assert _req(env_rt, "DELETE", "/api/telegram/accounts/tg_del")[0] == 200
    assert deleted_sessions == ["tg_del"]

    # #22 (P1): sync-and-cycle --native must NOT call V1 bridge even when --v1-db exists
    bridge_called: list[str] = []
    env_rt.bridge_v1_fn = lambda *a: bridge_called.append("called")
    v1_dummy = tmp_path / "v1.db"
    v1_dummy.write_text("", encoding="utf-8")
    env_rt.native_collectors = {"rss": env_rt.native_collectors["rss"]}
    env_rt.derived_store = SimpleNamespace(
        list_recent_observations=lambda **kw: [], list_recent_observations_page=lambda **kw: [],
        get_topic_observations=lambda tid: [], list_observations_for_segments=lambda sids: [],
        list_existing_observation_segment_ids=lambda sids: set(), get_segments_for_artifact=lambda a: [],
    )
    env_rt.reader = SimpleNamespace(_offline=True, _client=None)
    env_rt.synthesizer = env_rt.reader
    env_rt.delivery = SimpleNamespace(ping_deadman=lambda: (True, "ok"))
    args = build_cli_parser().parse_args(["sync-and-cycle", "--native", "--deterministic", "--v1-db", str(v1_dummy)])
    try:
        dispatch_cli(args, env_rt)
    except Exception:
        pass
    assert bridge_called == []

    # #17 (P1): strict Origin + empty-body POST CSRF check
    srv = create_http_server(env_rt, host="127.0.0.1", port=0)
    import threading
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        port = srv.server_address[1]
        for bad_origin in (f"http://127.0.0.1:{port + 1}", "https://other.ts.net"):
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c.request("POST", "/api/bilibili/logout", body="", headers={"Origin": bad_origin, "X-Requested-With": "fetch"})
            assert c.getresponse().status == 403
            c.close()
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c.request("POST", "/api/bilibili/logout", body="", headers={"Origin": f"http://127.0.0.1:{port}"})
        assert c.getresponse().status == 415
        c.close()
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        c.request("POST", "/api/bilibili/logout", body="", headers={"Origin": f"http://127.0.0.1:{port}", "X-Requested-With": "fetch"})
        assert c.getresponse().status == 200
        c.close()
    finally:
        srv.shutdown()
        srv.server_close()

    # #25 (P2): /api/xiaohongshu/status accurate ok/logged_in when client omits/fails
    env_rt.xhs_service = SimpleNamespace(get_status=lambda: {"ok": False})
    xs = _req(env_rt, "GET", "/api/xiaohongshu/status")[1]
    assert xs["ok"] is False and xs["logged_in"] is False


def test_gemini_carbon_review_fixes(env_rt: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    # #1 (P0 Gate 5): batch items inherit top-level source/channel/scope and force LOCAL for email
    st, batch = _req(env_rt, "POST", "/api/ingest", {
        "source": "email", "channel": "bank",
        "items": [{"text": "statement", "scope": "public"}, {"text": "receipt"}],
    })
    assert st == 201 and len(batch["uids"]) == 2
    for uid in batch["uids"]:
        art = env_rt.radar_store.get_artifact_by_uid(uid)
        assert art is not None and art.source == "email" and art.channel == "bank" and art.scope == ArtifactScope.LOCAL
    st_loc, batch_loc = _req(env_rt, "POST", "/api/ingest", {
        "source": "manual", "scope": "local",
        "items": [{"text": "private note", "scope": "public"}],
    })
    assert st_loc == 201 and env_rt.radar_store.get_artifact_by_uid(batch_loc["uids"][0]).scope == ArtifactScope.LOCAL

    # #2 (P1): defer_archive=True passed & on_commit invoked ONLY after persistence succeeds
    committed: list[str] = []
    seen_defer: list[bool] = []

    @dataclass
    class _ArchiveRes:
        source: str
        artifacts: tuple[ArtifactEnvelope, ...] = ()
        fetched_count: int = 1
        errors: tuple[str, ...] = ()
        cursor_updates: dict[str, str] = field(default_factory=dict)
        on_commit: list[Any] = field(default_factory=list)

    class _DropCollector:
        def collect(self, *, limit: int = 200, defer_archive: bool = False) -> _ArchiveRes:
            seen_defer.append(defer_archive)
            return _ArchiveRes(source="dropzone", artifacts=(_make_art("dz1", source="dropzone"),), on_commit=[lambda: committed.append("archived")])

    run_native_collectors({"dropzone": _DropCollector()}, radar_store=env_rt.radar_store, ops_store=env_rt.ops_store, clock=env_rt.clock, config=env_rt.config)
    assert seen_defer == [True] and committed == ["archived"]

    class _BrokenStore:
        def ingest_batch_with_checkpoint(self, **kw: Any) -> Any:
            raise RuntimeError("write failed")

    committed.clear()
    run_native_collectors({"dropzone": _DropCollector()}, radar_store=_BrokenStore(), ops_store=env_rt.ops_store, clock=env_rt.clock, config=env_rt.config)
    assert committed == []

    # #3 (P1): feed_key derived safely without query tokens & embedded creds rejected
    assert _req(env_rt, "POST", "/api/sources/feeds", {"source": "rss", "url": "https://user:pass@feed.example/rss"})[0] == 400
    st_f, feed_res = _req(env_rt, "POST", "/api/sources/feeds", {"source": "rss", "url": "https://feed.example/sub?token=SECRET_123"})
    assert st_f == 201 and "SECRET_123" not in feed_res["feed"]["feed_key"] and "SECRET_123" not in feed_res["feed"]["id"]
    assert feed_res["feed"]["feed_key"].startswith("rss:feed.example:")

    # #4 (P2): start_manual_sync honors INFORADAR_NATIVE_COLLECT=1 without V1 DB
    from inforadar.entrypoints.jobs_ops import get_sync_state, reset_sync_state, start_manual_sync
    import time
    reset_sync_state()
    monkeypatch.setenv("INFORADAR_NATIVE_COLLECT", "1")
    monkeypatch.setenv("INFORADAR_V1_DB", "/nonexistent/v1.db")
    monkeypatch.setattr("inforadar.entrypoints.jobs.run_cycle", lambda *_a, **_kw: {"published_issues": []})
    bridge_hits: list[str] = []
    env_rt.bridge_v1_fn = lambda *_a: bridge_hits.append("hit")
    env_rt.wal_checkpoint_fn = None
    env_rt.native_collectors = {"rss": env_rt.native_collectors["rss"]}
    st_s, _ = start_manual_sync(env_rt, respect_schedule=True, force_publish=False)
    assert st_s == 202
    for _ in range(100):
        cur = get_sync_state()
        if not cur["running"]:
            break
        time.sleep(0.02)
    cur = get_sync_state()
    reset_sync_state()
    assert cur["running"] is False and cur["last_error"] is None
    assert "native_collect" in cur["last_result"] and bridge_hits == []

    # #5 (P2): PUT /api/xiaohongshu/config maps ValidationError/ValueError -> 400 and uses xiaohongshu:config fallback
    env_rt.xhs_service = SimpleNamespace(save_config=lambda _p: (_ for _ in ()).throw(ValueError("bad keywords")))
    assert _req(env_rt, "PUT", "/api/xiaohongshu/config", {"keywords": "oops"})[0] == 400
    env_rt.xhs_service = SimpleNamespace()
    env_rt.native_collectors = {}
    assert _req(env_rt, "PUT", "/api/xiaohongshu/config", {"enabled": False})[0] == 200
    assert env_rt.source_config_store.get_collector_kv("xiaohongshu:config") is not None
