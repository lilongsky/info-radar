"""Unit tests for settings, intents CRUD/supersede, feedback, sources, sync, push, status, and citation enrichment."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from inforadar.adapters.sqlite import SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.intent import IntentKind
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.http.server import create_http_server
from inforadar.entrypoints.http.settings_routes import reset_sync_state
from inforadar.entrypoints.jobs import AppRuntime


class _FakeClock:
    def __init__(self, now_ms: int = 1_798_300_000_000) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now


def _build_runtime(tmp_path: Path, *, budget: int | None = None):
    init_databases(tmp_path)
    r_conn = open_sqlite(tmp_path / "radar.sqlite")
    d_conn = open_sqlite(tmp_path / "derived.sqlite")
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    radar = SqliteRadarStore(r_conn)
    derived = SqliteDerivedStore(d_conn)
    ops = SqliteOpsStore(o_conn)
    web_root = tmp_path / "web"
    web_root.mkdir(parents=True, exist_ok=True)
    (web_root / "icon.png").write_bytes(b"\x89PNG\r\n\x1a\n")
    (web_root / "app.webmanifest").write_text('{"name":"InfoRadar2"}', encoding="utf-8")
    cfg = RuntimeConfig(env="main", daily_budget_usd_micro=1_500_000, tz_offset_hours=8)
    if budget is None:
        cfg = cfg.model_copy(update={"daily_budget_usd_micro": None})
    else:
        cfg = cfg.model_copy(update={"daily_budget_usd_micro": budget})
    rt = AppRuntime(
        env="main",
        data_root=tmp_path,
        web_root=web_root,
        config=cfg,
        radar_store=radar,
        derived_store=derived,
        ops_store=ops,
        object_store=None,
        clock=_FakeClock(),
        reader=None,
        synthesizer=None,
        delivery=type("_NoopDelivery", (), {"send": lambda *_a, **_kw: (True, "ok")})(),
        hybrid_search=None,
        budget=None,
        init_fn=lambda: {},
        bridge_v1_fn=lambda *_a: {"bridged": 0},
        rebuild_derived_fn=lambda: 0,
        restore_drill_fn=lambda *_a: {},
        erase_fn=lambda *_a: {},
        hindsight_fn=lambda *_a: {},
        wal_checkpoint_fn=lambda: (0, 0, 0),
        write_lock=threading.RLock(),
        ask_options_fn=lambda: {"model": "group/test-flash", "reasoning_levels": ["none", "low", "high"], "source": "magpie"},
    )
    return r_conn, d_conn, o_conn, rt


def _req(method: str, path: str, body: dict[str, Any] | None, rt: AppRuntime, qs: str = "") -> tuple[int, dict[str, Any]]:
    raw = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else b""
    return handle_api_request(method, path, qs, raw, rt)


def test_settings_get_put_validation_and_persistence(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path, budget=None)
    try:
        st, data = _req("GET", "/api/settings", None, rt)
        assert st == 200
        assert data["daily_budget_usd_micro"] is None
        assert data["cadence_modes"] == ["mode_a", "mode_b"]
        assert data["runtime_info"]["model"] == "group/test-flash"
        assert data["runtime_info"]["reasoning_levels"] == ["none", "low", "high"]
        assert data["runtime_info"]["env"] == "main"

        # Validation failures -> 400
        bad_cases = [
            {"unknown_key": 1},
            {"digest_am_hour": True},
            {"digest_am_hour": 24},
            {"digest_pm_hour": -1},
            {"tz_offset_hours": 15},
            {"cadence_modes": []},
            {"cadence_modes": ["mode_x"]},
            {"cadence_modes": ["mode_a"], "primary_cadence_mode": "mode_b"},
            {"daily_budget_usd_micro": -100},
            {"daily_budget_usd_micro": "100"},
            {"dynamic_effort_enabled": "yes"},
            {"max_cards_per_issue": 0},
            {"max_alert_cards_per_issue": 999},
        ]
        for bad in bad_cases:
            st, _ = _req("PUT", "/api/settings", bad, rt)
            assert st == 400, f"expected 400 for {bad}"

        # Live budget.update_config hook (#1)
        updated_cfgs: list[Any] = []
        rt.budget = type("_FakeBudget", (), {"update_config": lambda _self, cfg: updated_cfgs.append(cfg)})()

        # Valid update persists atomically and updates live rt.config + budget
        st, updated = _req("PUT", "/api/settings", {
            "cadence_modes": ["mode_a"],
            "digest_pm_hour": 21,
            "daily_budget_usd_micro": 2_000_000,
            "max_alert_cards_per_issue": 10,
            "dynamic_effort_enabled": False,
        }, rt)
        assert st == 200
        assert updated["cadence_modes"] == ["mode_a"]
        assert updated["primary_cadence_mode"] == "mode_a"
        assert updated["digest_pm_hour"] == 21
        assert updated["daily_budget_usd_micro"] == 2_000_000
        assert updated["dynamic_effort_enabled"] is False
        assert rt.config.digest_pm_hour == 21
        assert rt.config.cadence_modes == ("mode_a",)
        assert len(updated_cfgs) == 1 and updated_cfgs[0].daily_budget_usd_micro == 2_000_000

        persisted = json.loads((tmp_path / "user_settings.json").read_text(encoding="utf-8"))
        assert persisted["cadence_modes"] == ["mode_a"]
        assert persisted["daily_budget_usd_micro"] == 2_000_000

        # Setting budget back to null preserves prior fields
        st, cleared = _req("PUT", "/api/settings", {"daily_budget_usd_micro": None}, rt)
        assert st == 200 and cleared["daily_budget_usd_micro"] is None and cleared["digest_pm_hour"] == 21
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_intents_crud_supersede_and_import_v1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    try:
        # Invalid inputs -> 400 (#7 NaN/bad keywords)
        assert _req("POST", "/api/intents", {"kind": "bogus", "target": "a", "value": "b"}, rt)[0] == 400
        assert _req("POST", "/api/intents", {"kind": "preference", "target": "", "value": "b"}, rt)[0] == 400
        assert _req("POST", "/api/intents", {"kind": "watch", "target": "t", "value": "q", "expires_days": 0}, rt)[0] == 400
        assert _req("POST", "/api/intents", {"kind": "preference", "target": "x", "value": '{"keywords": []}'}, rt)[0] == 400
        assert _req("POST", "/api/intents", {"kind": "preference", "target": "x", "value": '{"keywords": [" "]}'}, rt)[0] == 400
        assert _req("POST", "/api/intents", {"kind": "preference", "target": "x", "value": '{"score": NaN}'}, rt)[0] == 400

        # Optional note/value (#13) derives keywords/query from target
        st_opt, opt_pref = _req("POST", "/api/intents", {"kind": "preference", "target": "Linux"}, rt)
        assert st_opt == 201 and json.loads(opt_pref["value"])["keywords"] == ["Linux"]
        st_opt_w, opt_w = _req("POST", "/api/intents", {"kind": "watch", "target": "M5"}, rt)
        assert st_opt_w == 201 and opt_w["target"] == "M5"
        _req("DELETE", f"/api/intents/{opt_pref['i']}", None, rt)
        opt_w_id = next(x["i"] for x in _req("GET", "/api/intents", None, rt)[1]["intents"] if x["target"] == "M5")
        _req("DELETE", f"/api/intents/{opt_w_id}", None, rt)

        # Create preference, boundary, watch
        st1, pref = _req("POST", "/api/intents", {"kind": "preference", "target": "OLED", "value": "护眼"}, rt)
        st2, bnd = _req("POST", "/api/intents", {"kind": "boundary", "target": "exclude:ads", "value": "广告"}, rt)
        st3, watch = _req("POST", "/api/intents", {"kind": "watch", "target": "M4 Mac mini", "value": "M4 Mac mini 降价", "expires_days": 5}, rt)
        assert st1 == 201 and pref["kind"] == "rule" and pref["i"] is not None
        assert st2 == 201 and bnd["kind"] == "boundary"
        assert st3 == 201 and watch["target"] == "M4 Mac mini"

        st, listed = _req("GET", "/api/intents", None, rt)
        assert st == 200 and len(listed["intents"]) == 3

        # Append-only supersede delete
        pref_id = pref["i"]
        st_del, del_res = _req("DELETE", f"/api/intents/{pref_id}", None, rt)
        assert st_del == 200 and del_res["deleted"] is True and del_res["superseded_by"] > pref_id

        # Second delete -> 404; invalid id -> 400
        assert _req("DELETE", f"/api/intents/{pref_id}", None, rt)[0] == 404
        assert _req("DELETE", "/api/intents/notanint", None, rt)[0] == 400

        # Active list now has only 2, raw ledger still contains original row + tombstone
        active_after = _req("GET", "/api/intents", None, rt)[1]["intents"]
        assert len(active_after) == 2
        rows = r_conn.execute("SELECT i, supersedes, value FROM intent WHERE i IN (?, ?) ORDER BY i;", (pref_id, del_res["superseded_by"])).fetchall()
        assert len(rows) == 2
        assert rows[0]["value"] is not None and json.loads(rows[0]["value"])["note"] == "护眼"
        assert rows[1]["supersedes"] == pref_id and rows[1]["value"] is None

        # Import V1 constitution via env var (read-only + idempotent)
        missing_path = tmp_path / "missing.md"
        monkeypatch.setenv("INFORADAR_V1_CONSTITUTION", str(missing_path))
        assert _req("POST", "/api/intents/import-v1", {}, rt)[0] == 404

        const_file = tmp_path / "constitution.md"
        const_file.write_text("## 优先收录\n- 开源AI工具\n## 排除\n- 促销带货\n", encoding="utf-8")
        monkeypatch.setenv("INFORADAR_V1_CONSTITUTION", str(const_file))
        st_imp1, imp1 = _req("POST", "/api/intents/import-v1", {}, rt)
        st_imp2, imp2 = _req("POST", "/api/intents/import-v1", {}, rt)
        assert st_imp1 == 200 and imp1["imported"] == 2
        assert st_imp2 == 200 and imp2["imported"] == 0 and imp2["skipped"] == 2
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_feedback_appends_real_intents(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    try:
        assert _req("POST", "/api/feedback", {"title": "x", "signal": "love"}, rt)[0] == 400
        assert _req("POST", "/api/feedback", {"signal": "useful"}, rt)[0] == 400

        st1, r1 = _req("POST", "/api/feedback", {"tid": "t1", "title": "小米17评测", "signal": "useful"}, rt)
        st2, r2 = _req("POST", "/api/feedback", {"tid": "t2", "title": "某品牌营销", "signal": "not_interested", "note": "太水"}, rt)
        st3, r3 = _req("POST", "/api/feedback", {"tid": "t3", "title": "抽奖转发", "signal": "mute"}, rt)
        assert st1 == 201 and r1["intent"]["kind"] == "rule" and r1["intent"]["target"] == "小米17评测"
        assert st2 == 201 and r2["intent"]["kind"] == "rule" and r2["intent"]["target"] == "demote:某品牌营销"
        assert st3 == 201 and r3["intent"]["kind"] == "boundary" and r3["intent"]["target"] == "exclude:抽奖转发"

        assert "card_feedback:useful" in r1["intent"]["value"]
        assert "太水" in r2["intent"]["value"]
        assert "card_feedback:mute" in r3["intent"]["value"]
        assert json.loads(r1["intent"]["value"])["keywords"] == ["小米17评测"]

        # Feedback supersede (#14): switching signal supersedes previous opposite intent
        st_flip, r_flip = _req("POST", "/api/feedback", {"tid": "t1", "title": "小米17评测", "signal": "mute"}, rt)
        assert st_flip == 201 and r_flip["intent"]["target"] == "exclude:小米17评测"
        active_xiaomi = [x for x in _req("GET", "/api/intents", None, rt)[1]["intents"] if "小米17评测" in x["target"]]
        assert len(active_xiaomi) == 1 and active_xiaomi[0]["kind"] == "boundary"
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_sources_health_and_status_with_unlimited_budget(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path, budget=None)
    try:
        now = rt.clock.now_ms()
        rt.radar_store.ingest_batch_with_checkpoint([
            ArtifactEnvelope(uid="u1", source="coolapk", channel="feed", native_id="n1", rev=1, posted_ms=now - 1000, received_ms=now, known_ms=now, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="a")),
            ArtifactEnvelope(uid="u2", source="bilibili", channel="up1", native_id="n2", rev=1, posted_ms=now - 1000, received_ms=now, known_ms=now, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="b")),
        ], "s", "c1", now)
        rt.ops_store.record_source_health(SourceCoverage(source="coolapk", channel="feed", status=CoverageStatus.COMPLETE, collected_count=12, note="正常"), now)
        rt.ops_store.record_source_health(SourceCoverage(source="bilibili", channel="up1", status=CoverageStatus.COMPLETE, collected_count=5, note="正常"), now)

        st, src_res = _req("GET", "/api/sources", None, rt)
        assert st == 200 and src_res["coverage"] == "complete" and src_res["a_max"] == 2
        by_name = {s["source"]: s for s in src_res["sources"]}
        assert by_name["coolapk"]["collected_count"] == 12
        assert by_name["bilibili"]["collected_count"] == 5

        st_status, status = _req("GET", "/api/status", None, rt)
        assert st_status == 200
        assert status["daily_budget_usd_micro"] is None
        assert status["env"] == "main"
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_sync_action_single_flight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    reset_sync_state()
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    gate = threading.Event()
    calls: list[tuple[bool, str | None]] = []

    def _fake_run_cycle(_rt: Any, *, respect_schedule: bool = False, day_label: str | None = None, **_kw: Any) -> dict[str, Any]:
        calls.append((respect_schedule, day_label))
        gate.wait(timeout=3.0)
        return {"published_issues": ["iss-test"], "observations_saved": 0}

    monkeypatch.setattr("inforadar.entrypoints.jobs.run_cycle", _fake_run_cycle)
    try:
        # Missing v1_db -> 400 (#9)
        monkeypatch.setenv("INFORADAR_V1_DB", str(tmp_path / "no_such_v1.db"))
        assert _req("POST", "/api/actions/sync", {"force_publish": True}, rt)[0] == 400

        # Non-bool flags -> 400 (#8)
        v1_db = tmp_path / "fake_v1.db"
        v1_db.write_bytes(b"")
        monkeypatch.setenv("INFORADAR_V1_DB", str(v1_db))
        assert _req("POST", "/api/actions/sync", {"force_publish": "yes"}, rt)[0] == 400
        assert _req("POST", "/api/actions/sync", {"respect_schedule": 1}, rt)[0] == 400

        st1, res1 = _req("POST", "/api/actions/sync", {"force_publish": True}, rt)
        assert st1 == 202 and res1["started"] is True and res1["running"] is True

        st2, res2 = _req("POST", "/api/actions/sync", {"respect_schedule": True}, rt)
        assert st2 == 200 and res2["already_running"] is True and res2["running"] is True

        gate.set()
        deadline = time.monotonic() + 3.0
        status: dict[str, Any] = {}
        while time.monotonic() < deadline:
            _, status = _req("GET", "/api/actions/sync", None, rt)
            if not status["running"]:
                break
            time.sleep(0.02)

        assert status["running"] is False
        assert status["last_error"] is None
        assert status["last_result"]["cycle"]["published_issues"] == ["iss-test"]
        assert len(calls) == 1 and calls[0][0] is False and calls[0][1] is not None
    finally:
        gate.set()
        reset_sync_state()
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_push_status_subscribe_unsubscribe_no_private_key_leak(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import stat

    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    monkeypatch.delenv("VAPID_PUBLIC_KEY", raising=False)
    monkeypatch.delenv("VAPID_PRIVATE_KEY", raising=False)
    monkeypatch.setenv("INFORADAR_VAPID_PUBLIC_KEY", "PUB_KEY_SAFE")
    monkeypatch.delenv("INFORADAR_VAPID_PRIVATE_KEY", raising=False)
    try:
        # Public key alone is NOT configured (#16)
        st, ps0 = _req("GET", "/api/push/status", None, rt)
        assert st == 200 and ps0["vapid_configured"] is False

        monkeypatch.setenv("INFORADAR_VAPID_PRIVATE_KEY", "TOP_SECRET_NEVER_EXPOSE")
        st, ps = _req("GET", "/api/push/status", None, rt)
        assert st == 200 and ps["vapid_configured"] is True and ps["vapid_public_key"] == "PUB_KEY_SAFE"
        assert "TOP_SECRET_NEVER_EXPOSE" not in json.dumps(ps)
        assert ps["subscription_count"] == 0

        # Plain VAPID_* aliases (V1 naming) also work identically without leaking private key
        monkeypatch.delenv("INFORADAR_VAPID_PUBLIC_KEY", raising=False)
        monkeypatch.delenv("INFORADAR_VAPID_PRIVATE_KEY", raising=False)
        monkeypatch.setenv("VAPID_PUBLIC_KEY", "PUB_ALIAS_SAFE")
        monkeypatch.setenv("VAPID_PRIVATE_KEY", "ALIAS_SECRET_NEVER_EXPOSE")
        st_a, ps_a = _req("GET", "/api/push/status", None, rt)
        assert st_a == 200 and ps_a["vapid_configured"] is True and ps_a["vapid_public_key"] == "PUB_ALIAS_SAFE"
        assert "ALIAS_SECRET_NEVER_EXPOSE" not in json.dumps(ps_a)

        # Require https + keys.p256dh + keys.auth (#15)
        assert _req("POST", "/api/push/subscribe", {"endpoint": "http://push.example/1", "keys": {"p256dh": "p", "auth": "a"}}, rt)[0] == 400
        assert _req("POST", "/api/push/subscribe", {"endpoint": "https://push.example/1"}, rt)[0] == 400
        st_sub, sub_res = _req("POST", "/api/push/subscribe", {"endpoint": "https://push.example/1", "keys": {"p256dh": "p", "auth": "a"}}, rt)
        assert st_sub == 201 and sub_res["subscription_count"] == 1
        assert stat.S_IMODE((tmp_path / "push_subscriptions.json").stat().st_mode) == 0o600

        # Upsert same endpoint does not duplicate
        st_sub2, sub_res2 = _req("POST", "/api/push/subscribe", {"endpoint": "https://push.example/1", "keys": {"p256dh": "p2", "auth": "a2"}}, rt)
        assert st_sub2 == 201 and sub_res2["subscription_count"] == 1

        # DELETE without endpoint rejected (#6)
        assert _req("DELETE", "/api/push/subscribe", {}, rt)[0] == 400

        st_del, del_res = _req("DELETE", "/api/push/subscribe", {"endpoint": "https://push.example/1"}, rt)
        assert st_del == 200 and del_res["removed"] == 1 and del_res["subscription_count"] == 0

        # Verify MainDeliveryAdapter._send_web_push accepts VAPID_* alias & prunes 410 dead endpoint
        import types
        import sys
        from inforadar.adapters.notify.main_delivery import MainDeliveryAdapter
        subs_file = tmp_path / "push_subscriptions.json"
        subs_file.write_text(json.dumps([
            {"endpoint": "https://push.example/ok", "keys": {"p256dh": "p", "auth": "a"}},
            {"endpoint": "https://push.example/gone", "keys": {"p256dh": "p", "auth": "a"}},
        ]), encoding="utf-8")

        class _FakeWebPushExc(Exception):
            def __init__(self, code: int) -> None:
                self.response = types.SimpleNamespace(status_code=code)

        def _fake_webpush(**kw: Any) -> None:
            if kw["subscription_info"]["endpoint"].endswith("/gone"):
                raise _FakeWebPushExc(410)

        fake_wp_mod = types.ModuleType("pywebpush")
        fake_wp_mod.WebPushException = _FakeWebPushExc  # type: ignore[attr-defined]
        fake_wp_mod.webpush = _fake_webpush  # type: ignore[attr-defined]
        fake_vapid_mod = types.ModuleType("py_vapid")
        fake_vapid_mod.Vapid = types.SimpleNamespace(from_string=lambda s: f"parsed:{len(s)}")  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "pywebpush", fake_wp_mod)
        monkeypatch.setitem(sys.modules, "py_vapid", fake_vapid_mod)
        monkeypatch.delenv("INFORADAR_VAPID_SUBJECT", raising=False)
        monkeypatch.delenv("VAPID_SUBJECT", raising=False)
        adapter = MainDeliveryAdapter(tmp_path)
        ok_wp, tag_wp = adapter._send_web_push({"slot": "s1", "card_count": 1, "digest": "d", "issue_id": "i1"})
        assert ok_wp is True and tag_wp == "webpush:sent=1,failed=1"
        remaining = json.loads(subs_file.read_text(encoding="utf-8"))
        assert [x["endpoint"] for x in remaining] == ["https://push.example/ok"]
        assert stat.S_IMODE(subs_file.stat().st_mode) == 0o600
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_issue_detail_enriches_blank_citation_sources_with_cache(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    try:
        day1_ms = 1_798_200_000_000  # 2026-12-26 UTC+8
        day2_ms = day1_ms + 86_400_000
        saved = rt.radar_store.ingest_batch_with_checkpoint([
            ArtifactEnvelope(uid="ue1", source="tg_group", channel="geek_chat", native_id="ne1", rev=1, posted_ms=day1_ms, received_ms=day1_ms, known_ms=day1_ms, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="first")),
            ArtifactEnvelope(uid="ue2", source="coolapk", channel="feed", native_id="ne2", rev=1, posted_ms=day2_ms, received_ms=day2_ms, known_ms=day2_ms, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="second")),
        ], "s", "c1", day2_ms)
        a1, a2 = int(saved[0].a), int(saved[1].a)

        card = Card(
            card_id="c1", tid="t1", tier=CardTier.INTEGRATED, title="跨日话题", summary="汇总",
            statements=(Statement(sid="s1", text="要点", citations=(
                EvidenceCitation(sid="s1", tid="t1", a=a1, span="0:5", quote="first", source="spoofed", channel="wrong"),
                EvidenceCitation(sid="s1", tid="t1", a=a1, span="0:3", quote="fir", source="", channel=""),
                EvidenceCitation(sid="s1", tid="t1", a=a2, span="0:6", quote="second", source="", channel=""),
            )),),
            char_count=2,
        )
        issue = Issue(
            id="iss-enrich", slot="2026-12-28-mode_a-pm", kind=IssueKind.DIGEST, at_ms=day2_ms, a_max=a2, i_max=0,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A),
            coverage=CoverageSnapshot(captured_ms=day2_ms, overall_status=CoverageStatus.COMPLETE, receipt_line="ok"),
            cards=(card,), digest="ok",
        )
        rt.radar_store.publish_issue_bundle((), issue, (), ("local_web",))

        lookups: list[int] = []
        orig_get = rt.radar_store.get_artifact

        def _counting_get(a: int):
            lookups.append(a)
            return orig_get(a)

        rt.radar_store.get_artifact = _counting_get  # type: ignore[method-assign]
        st, detail = _req("GET", "/api/issues/iss-enrich", None, rt)
        assert st == 200
        c0 = detail["cards"][0]
        assert c0["is_cross_day"] is True
        cits = c0["statements"][0]["citations"]
        assert cits[0]["source"] == "tg_group" and cits[0]["channel"] == "geek_chat"
        assert cits[1]["source"] == "tg_group" and cits[1]["channel"] == "geek_chat"
        assert cits[2]["source"] == "coolapk" and cits[2]["channel"] == "feed"
        # Per-request cache ensures a1 is fetched only once!
        assert lookups.count(a1) == 1 and lookups.count(a2) == 1
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_http_server_put_delete_and_mime_types(tmp_path: Path) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    server = create_http_server(rt, host="127.0.0.1", port=0)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        # Static MIME types
        with urlopen(f"http://127.0.0.1:{port}/icon.png", timeout=3.0) as resp:
            assert resp.headers.get("Content-Type") == "image/png"
        with urlopen(f"http://127.0.0.1:{port}/app.webmanifest", timeout=3.0) as resp:
            assert resp.headers.get("Content-Type") == "application/manifest+json"

        # PUT /api/settings
        put_req = Request(
            f"http://127.0.0.1:{port}/api/settings",
            data=json.dumps({"digest_am_hour": 7}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urlopen(put_req, timeout=3.0) as resp:
            assert resp.status == 200 and json.loads(resp.read())["digest_am_hour"] == 7

        # POST + DELETE /api/intents
        post_req = Request(
            f"http://127.0.0.1:{port}/api/intents",
            data=json.dumps({"kind": "preference", "target": "rust", "value": "rust"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(post_req, timeout=3.0) as resp:
            created = json.loads(resp.read())
            assert resp.status == 201
        del_req = Request(f"http://127.0.0.1:{port}/api/intents/{created['i']}", method="DELETE")
        with urlopen(del_req, timeout=3.0) as resp:
            assert resp.status == 200 and json.loads(resp.read())["deleted"] is True

        # Non-API PUT rejected cleanly
        bad_put = Request(f"http://127.0.0.1:{port}/index.html", data=b"{}", headers={"Content-Type": "application/json"}, method="PUT")
        with pytest.raises(HTTPError) as exc:
            urlopen(bad_put, timeout=3.0)
        assert exc.value.code == 404

        # Cross-origin rejected with 403 (#5)
        xorig = Request(f"http://127.0.0.1:{port}/api/settings", data=b"{}", headers={"Content-Type": "application/json", "Origin": "https://evil.example"}, method="PUT")
        with pytest.raises(HTTPError) as exc_orig:
            urlopen(xorig, timeout=3.0)
        assert exc_orig.value.code == 403

        # Non-JSON Content-Type rejected with 415 (#5)
        bad_ct = Request(f"http://127.0.0.1:{port}/api/settings", data=b"{}", headers={"Content-Type": "text/plain"}, method="PUT")
        with pytest.raises(HTTPError) as exc_ct:
            urlopen(bad_ct, timeout=3.0)
        assert exc_ct.value.code == 415
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=2.0)
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_card_probe_route_404_and_issue_attachment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    try:
        now = rt.clock.now_ms()
        card = Card(card_id="c-probe-1", tid="t-p1", tier=CardTier.INTEGRATED, title="深挖测试卡", summary="摘要", statements=(), char_count=2)
        issue = Issue(
            id="iss-probe-1", slot="2026-12-28-mode_a-pm", kind=IssueKind.DIGEST, at_ms=now, a_max=0, i_max=0,
            recipe=IssueRecipe(mode=CadenceMode.MODE_A),
            coverage=CoverageSnapshot(captured_ms=now, overall_status=CoverageStatus.COMPLETE, receipt_line="ok"),
            cards=(card,), digest="ok",
        )
        rt.radar_store.publish_issue_bundle((), issue, (), ("local_web",))

        probe_store: dict[str, dict[str, Any]] = {}

        def _fake_probe(issue_id: str, card_id: str, **kwargs: Any) -> dict[str, Any]:
            if issue_id != "iss-probe-1" or card_id != "c-probe-1":
                raise KeyError("not found")
            result = {
                "issue_id": issue_id, "card_id": card_id, "summary": "联网核实完成",
                "verdict": "web_verified", "web_verified": True, "local_only": False,
                "probed_ms": now, "web_sources": [], "local_hits": [],
            }
            probe_store[card_id] = result
            return result

        monkeypatch.setattr("inforadar.entrypoints.http.settings_routes.probe_issue_card", _fake_probe)
        monkeypatch.setattr("inforadar.entrypoints.http.routes.load_issue_probes", lambda _dr, iid: dict(probe_store) if iid == "iss-probe-1" else {})

        assert _req("POST", "/api/issues/iss-probe-1/cards/missing/probe", {}, rt)[0] == 404
        assert _req("POST", "/api/issues/iss-probe-1/badpath/probe", {}, rt)[0] == 400

        st_ok, res = _req("POST", "/api/issues/iss-probe-1/cards/c-probe-1/probe", {}, rt)
        assert st_ok == 200 and res["ok"] is True and res["probe"]["verdict"] == "web_verified"

        st_iss, detail = _req("GET", "/api/issues/iss-probe-1", None, rt)
        assert st_iss == 200 and detail["cards"][0]["probe"]["summary"] == "联网核实完成"

        # Ref-counted probe locks must be completely cleaned up after 200/404 (#8)
        from inforadar.entrypoints.http.settings_routes import _PROBE_LOCKS
        assert len(_PROBE_LOCKS) == 0
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_http_gzip_etag_304_head_and_bootstrap(tmp_path: Path) -> None:
    import gzip
    import httpx
    from inforadar.contracts.topic import Topic

    web_dir = tmp_path / "web"
    web_dir.mkdir()
    big_css = "body { color: #1d1d1f; }\n" * 120
    (web_dir / "styles.css").write_text(big_css, encoding="utf-8")

    r_conn, d_conn, o_conn, rt = _build_runtime(tmp_path)
    rt.web_root = web_dir
    rt.config = rt.config.model_copy(update={"cadence_modes": ("mode_b",), "primary_cadence_mode": "mode_b"})
    now = rt.clock.now_ms()
    cov = CoverageSnapshot(captured_ms=now, overall_status=CoverageStatus.COMPLETE)
    art = rt.radar_store.ingest_batch_with_checkpoint(
        [ArtifactEnvelope(uid="boot-u1", source="coolapk", channel="tech", native_id="boot-1", rev=1, posted_ms=now, received_ms=now, known_ms=now, scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, body=ArtifactBody(text="测试弱网压缩" * 80))],
        "coolapk", "tech", now,
    )[0]
    cit = EvidenceCitation(sid="s-b1", tid="t-b1", a=art.a, span="0:6", quote="测试弱网压缩")
    card = Card(
        card_id="c-boot-1", tid="t-b1", tier=CardTier.INTEGRATED, title="弱网优化",
        summary="聚合首屏接口并开启 gzip 与 ETag 缓存。" * 30,
        statements=(Statement(sid="s-b1", text="测试陈述" * 20, citations=(cit,)),),
    )
    iss = Issue(
        id="2026-12-29-mode_b-am", slot="2026-12-29-mode_b-am", kind=IssueKind.DIGEST,
        at_ms=now, a_max=art.a, i_max=0, fmt=1,
        recipe=IssueRecipe(mode=CadenceMode.MODE_B, degradation="full", window_start_ms=0, window_end_ms=now),
        coverage=cov, cards=(card,), digest="早间快讯",
    )
    rt.radar_store.publish_issue_bundle([Topic(tid="t-b1", subject="弱网优化", episode="init", opened_ms=now)], iss, (cit,), ())

    server = create_http_server(rt, host="127.0.0.1", port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        # 1) /api/bootstrap with gzip + Mode B fallback + enriched citation source
        raw_resp = httpx.get(f"{base}/api/bootstrap?mode=mode_a", headers={"Accept-Encoding": "gzip"}, timeout=5.0)
        assert raw_resp.status_code == 200
        assert raw_resp.headers.get("content-encoding") == "gzip"
        assert "accept-encoding" in (raw_resp.headers.get("vary") or "").lower()
        etag = raw_resp.headers.get("etag")
        assert etag
        boot = json.loads(raw_resp.content.decode("utf-8"))
        assert boot["mode"] == "mode_b"
        assert boot["active_issue"]["id"] == "2026-12-29-mode_b-am"
        assert boot["active_issue"]["cards"][0]["statements"][0]["citations"][0]["source"] == "coolapk"
        assert "status" in boot and "sync" in boot

        # 2) ETag 304 on /api/bootstrap
        r304 = httpx.get(f"{base}/api/bootstrap?mode=mode_a", headers={"If-None-Match": f"W/{etag}", "Accept-Encoding": "gzip"}, timeout=5.0)
        assert r304.status_code == 304 and r304.content == b""

        # 3) HEAD returns 200 with empty body (no 501)
        rhead = httpx.head(f"{base}/api/bootstrap?mode=mode_a", timeout=5.0)
        assert rhead.status_code == 200 and rhead.content == b""

        # 4) Static CSS gzip + ETag 304 + Accept-Encoding: identity
        rcss = httpx.get(f"{base}/styles.css", headers={"Accept-Encoding": "gzip"}, timeout=5.0)
        assert rcss.status_code == 200 and rcss.headers.get("content-encoding") == "gzip"
        assert rcss.text == big_css
        css_etag = rcss.headers.get("etag")
        assert httpx.get(f"{base}/styles.css", headers={"If-None-Match": css_etag}, timeout=5.0).status_code == 304
        rcss_raw = httpx.get(f"{base}/styles.css", headers={"Accept-Encoding": "gzip;q=0"}, timeout=5.0)
        assert rcss_raw.status_code == 200 and not rcss_raw.headers.get("content-encoding")
        assert gzip.compress(big_css.encode("utf-8"))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
        r_conn.close()
        d_conn.close()
        o_conn.close()
