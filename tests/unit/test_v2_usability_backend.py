"""Unit tests for V2 usability backend changes: unlimited budget, TG burst safety, health, overlay."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from inforadar import bootstrap
from inforadar.adapters.sqlite import SqliteOpsStore, SqliteRadarStore, init_databases, open_sqlite
from inforadar.adapters.v1_bridge import V1BridgeSource
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageStatus, SourceCoverage
from inforadar.domain.budget import compute_plan_estimate, evaluate_budget
from inforadar.usecases.ingest import ingest_from_source
from inforadar.usecases.maintain import summarize_coverage_snapshot


class _FakeClock:
    def __init__(self, now_ms: int) -> None:
        self._now = now_ms

    def now_ms(self) -> int:
        return self._now


def _create_v1_db(db_path: Path, rows: list[tuple[object, ...]]) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE raw_items (
            rowid INTEGER PRIMARY KEY, memory_id TEXT UNIQUE NOT NULL,
            source TEXT NOT NULL, channel_id TEXT NOT NULL, channel_name TEXT NOT NULL,
            message_id TEXT NOT NULL, author TEXT NOT NULL, timestamp TEXT NOT NULL,
            content TEXT NOT NULL, url TEXT, ocr_text TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active', received_at TEXT NOT NULL,
            highlighted INTEGER NOT NULL DEFAULT 0, media_json TEXT NOT NULL DEFAULT '[]',
            extra_json TEXT NOT NULL DEFAULT '{}', UNIQUE(source, channel_id, message_id)
        );
        """
    )
    conn.executemany(
        "INSERT INTO raw_items (memory_id,source,channel_id,channel_name,message_id,author,timestamp,content,url,ocr_text,status,received_at,highlighted,media_json,extra_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        rows,
    )
    conn.commit()
    conn.close()


def _tg_row(
    mid: str,
    channel: str,
    msg_id: str,
    author: str,
    ts: str,
    text: str,
    *,
    kind: str = "group",
    received: str | None = None,
) -> tuple[object, ...]:
    return (
        mid, "tg_group", channel, channel, msg_id, author, ts, text, None, "",
        "active", received or ts, 0, "[]", json.dumps({"tg_kind": kind}),
    )


def test_unlimited_budget_default_and_zero_budget_halt(tmp_path: Path) -> None:
    cfg = RuntimeConfig()
    assert cfg.daily_budget_usd_micro is None

    dec = evaluate_budget(5_000_000, 1_000_000, cfg, for_backfill=True)
    assert dec.allowed is True
    assert dec.degrade_to_light is False
    assert dec.allow_backfill is True
    assert dec.daily_limit_usd_micro == 0
    assert dec.usage_pct == 0.0
    assert dec.reason == "unlimited daily budget"

    plan = compute_plan_estimate(100, cfg, 10_000, 50_000, current_spent_micro=999_999_999)
    assert plan.within_budget is True
    assert plan.reason == "unlimited daily budget"

    zero_cfg = RuntimeConfig(daily_budget_usd_micro=0)
    z_dec = evaluate_budget(0, 100, zero_cfg)
    assert z_dec.allowed is False
    assert z_dec.degrade_to_light is True
    assert z_dec.allow_backfill is False
    assert compute_plan_estimate(4, zero_cfg, 10, 20).within_budget is False

    # OpsBudgetAdapter skips cap when limit is None while still tracking spend ledger.
    init_databases(tmp_path)
    conn_o = open_sqlite(tmp_path / "ops.sqlite")
    try:
        ops = SqliteOpsStore(conn_o)
        clock = _FakeClock(1_798_500_000_000)
        adapter = bootstrap.OpsBudgetAdapter(ops, clock, cfg)
        assert adapter.check_budget(99_999_999).allowed is True
        assert adapter.reserve("sp-1", "flash", 5_000_000) is True
        adapter.settle("sp-1", 4_200_000)
        assert adapter.reserve("sp-2", "flash", 9_000_000) is True
        assert ops.get_daily_spend_usd_micro(adapter.current_day()) == 13_200_000
        # Live budget updates: None -> 0 halts, 0 -> None re-enables.
        adapter.update_config(RuntimeConfig(daily_budget_usd_micro=0))
        assert adapter.check_budget(100).allowed is False
        assert adapter.reserve("sp-blocked", "flash", 100) is False
        adapter.update_config(RuntimeConfig(daily_budget_usd_micro=None))
        assert adapter.check_budget(100).allowed is True
        assert adapter.reserve("sp-unblocked", "flash", 100) is True
    finally:
        conn_o.close()


def test_tg_burst_merging_isolates_news_and_merges_short_chat(tmp_path: Path) -> None:
    cfg = RuntimeConfig()
    assert cfg.tg_burst_window_seconds == 600
    assert cfg.tg_burst_max_chars == 1200
    assert cfg.tg_burst_max_item_chars == 160

    db = tmp_path / "v1_tg.db"
    rows = [
        # 1-3: short chat messages, 8 min apart each (total span 16m > 10m, gap <= 10m -> merge!)
        _tg_row("c1", "chat1", "1", "A", "2026-12-29T01:00:00+00:00", "今天天气不错"),
        _tg_row("c2", "chat1", "2", "B", "2026-12-29T01:08:00+00:00", "嗯嗯刚出门"),
        _tg_row("c3", "chat1", "3", "C", "2026-12-29T01:16:00+00:00", "顺便买杯咖啡"),
        # 4: gap 11m from previous -> new standalone message
        _tg_row("c4", "chat1", "4", "D", "2026-12-29T01:27:00+00:00", "过了一会又来了"),
        # 5: multi-paragraph news post breaks burst even 1m later
        _tg_row("n1", "chat1", "5", "Bot", "2026-12-29T01:28:00+00:00", "第一段新闻内容\n\n第二段完全无关新闻"),
        # 6: short msg right after news post does NOT merge with #4
        _tg_row("c5", "chat1", "6", "E", "2026-12-29T01:29:00+00:00", "看到新闻了"),
        # 6b-6d: untimestamped TG msg between two short msgs breaks burst (never merge across it)
        _tg_row("ut1", "ut_chat", "30", "A", "2026-12-29T04:00:00+00:00", "第一条短消息"),
        _tg_row("ut2", "ut_chat", "31", "B", "not-a-timestamp", "无时间戳新闻消息", received="2026-12-29T04:01:00+00:00"),
        _tg_row("ut3", "ut_chat", "32", "C", "2026-12-29T04:02:00+00:00", "第二条短消息"),
        # 7: channel/broadcast never merges
        _tg_row("b1", "chan1", "10", "News", "2026-12-29T02:00:00+00:00", "某社区公开动态消息", kind="channel"),
        _tg_row("b2", "chan1", "11", "News", "2026-12-29T02:01:00+00:00", "散热器实测对比", kind="broadcast"),
        # 8: >1 newline, overlong, URL, and headline/forward markers never merge
        _tg_row("u1", "mix1", "20", "U", "2026-12-29T03:00:00+00:00", "line1\nline2\nline3"),
        _tg_row("u2", "mix1", "21", "U", "2026-12-29T03:01:00+00:00", "长" * 161),
        _tg_row("u3", "mix1", "22", "U", "2026-12-29T03:02:00+00:00", "详情 https://example.com/a"),
        _tg_row("u4", "mix1", "23", "U", "2026-12-29T03:03:00+00:00", "看这里 http://example.com/b"),
        _tg_row("u5", "mix1", "24", "U", "2026-12-29T03:04:00+00:00", "✖️ 某新闻标题"),
        _tg_row("u6", "mix1", "25", "U", "2026-12-29T03:05:00+00:00", "【快讯】另一条新闻"),
        _tg_row("u7", "mix1", "26", "U", "2026-12-29T03:06:00+00:00", "📰 日报消息"),
        _tg_row("u8", "mix1", "27", "U", "2026-12-29T03:07:00+00:00", "⚡ 突发提醒"),
        _tg_row("u9", "mix1", "28", "U", "2026-12-29T03:08:00+00:00", "网友投稿：某地事件"),
    ]
    _create_v1_db(db, rows)
    src = V1BridgeSource(
        db,
        clock=_FakeClock(1_798_520_000_000),
        tg_burst_window_ms=cfg.tg_burst_window_seconds * 1000,
        tg_burst_max_chars=cfg.tg_burst_max_chars,
        tg_burst_max_item_chars=cfg.tg_burst_max_item_chars,
    )
    batch, _ = src.fetch_batch(None, limit=50)
    ids = [e.native_id for e in batch]
    assert ids == [
        "burst:chat1:1:3", "4", "5", "6",
        "10", "11",
        "20", "21", "22", "23", "24", "25", "26", "27", "28",
        "30", "31", "32",
    ]


def test_per_source_health_recording_and_24h_grace_window(tmp_path: Path) -> None:
    init_databases(tmp_path)
    conn_r = open_sqlite(tmp_path / "radar.sqlite")
    conn_o = open_sqlite(tmp_path / "ops.sqlite")
    try:
        radar = SqliteRadarStore(conn_r)
        ops = SqliteOpsStore(conn_o)
        now_ms = 1_798_520_000_000
        clock = _FakeClock(now_ms)

        class _MixedSource:
            last_raw_row_count = 3

            def fetch_batch(self, cursor: str | None, limit: int = 200):  # noqa: ANN001, ANN201
                arts = (
                    ArtifactEnvelope(uid="u-b", source="bilibili", channel="up1", native_id="b1", received_ms=now_ms, known_ms=now_ms, scope=ArtifactScope.PUBLIC, body=ArtifactBody(text="bili", subtitles=("sub",))),
                    ArtifactEnvelope(uid="u-t", source="tg_group", channel="g1", native_id="t1", received_ms=now_ms, known_ms=now_ms, scope=ArtifactScope.PRIVATE, body=ArtifactBody(text="tg")),
                    ArtifactEnvelope(uid="u-c", source="coolapk", channel="c1", native_id="c1", received_ms=now_ms, known_ms=now_ms, scope=ArtifactScope.PUBLIC, body=ArtifactBody(text="ck")),
                )
                return arts, "cur-1"

            def sweep_revisions(self, since_ms: int, limit: int = 500):  # noqa: ANN001, ANN201
                return ()

        rep = ingest_from_source(_MixedSource(), radar, ops, clock, RuntimeConfig(), stream="v1_bridge", source_name="v1_bridge", max_items=10)
        assert rep.ingested_count == 3
        for s in ("bilibili", "tg_group", "coolapk", "v1_bridge"):
            hist = ops.list_source_health(s, now_ms - 1000)
            assert len(hist) == 1 and hist[0].status == CoverageStatus.COMPLETE

        # Low-volume source with no recent row gets 24h grace COMPLETE when v1_bridge is COMPLETE.
        snap = summarize_coverage_snapshot(ops, clock, ["bilibili", "rare_rss"])
        by_src = {c.source: c for c in snap}
        assert by_src["bilibili"].status == CoverageStatus.COMPLETE
        assert by_src["bilibili"].collected_count == 1
        assert by_src["rare_rss"].status == CoverageStatus.COMPLETE
        assert by_src["rare_rss"].note == "近 24 小时正常（本窗口暂无新条目）"

        # If a newer v1_bridge row within 24h is PARTIAL/FAILED, do NOT grant grace from an older COMPLETE row.
        ops.record_source_health(SourceCoverage(source="v1_bridge", channel="*", status=CoverageStatus.PARTIAL, collected_count=0, note="timeout"), now_ms + 1000)
        outage_snap = summarize_coverage_snapshot(ops, _FakeClock(now_ms + 2000), ["rare_rss"])
        assert outage_snap[0].status == CoverageStatus.PARTIAL
        assert outage_snap[0].note == "本周期未记录采样健康度"

        # After >24h with no fresh v1_bridge COMPLETE row, missing source falls back to PARTIAL.
        stale_clock = _FakeClock(now_ms + 2 * 86_400_000)
        ops.record_source_health(SourceCoverage(source="v1_bridge", channel="*", status=CoverageStatus.PARTIAL, collected_count=0), stale_clock.now_ms())
        stale_snap = summarize_coverage_snapshot(ops, stale_clock, ["rare_rss"])
        assert stale_snap[0].status == CoverageStatus.PARTIAL
        assert stale_snap[0].note == "本周期未记录采样健康度"
    finally:
        conn_r.close()
        conn_o.close()


def test_user_settings_json_overlay_in_bootstrap(tmp_path: Path, monkeypatch) -> None:  # noqa: ANN001
    monkeypatch.setenv("INFORADAR_V1_DB", str(tmp_path / "missing_v1.db"))

    # 1. Valid overlay applies allowlisted fields and ignores unknown keys.
    d_ok = tmp_path / "ok"
    init_databases(d_ok)
    (d_ok / "user_settings.json").write_text(
        json.dumps({
            "cadence_modes": ["mode_b"],
            "primary_cadence_mode": "mode_b",
            "digest_am_hour": 7,
            "digest_pm_hour": 21,
            "tz_offset_hours": 8,
            "daily_budget_usd_micro": 2_500_000,
            "max_cards_per_issue": 40,
            "max_alert_cards_per_issue": 6,
            "dynamic_effort_enabled": False,
            "cold_days": 999,  # not allowlisted -> ignored
        }),
        encoding="utf-8",
    )
    rt = bootstrap.build_runtime(env="main", data_root=d_ok, open_existing_dbs=True, offline=True)
    try:
        assert rt.config.cadence_modes == ("mode_b",)
        assert rt.config.primary_cadence_mode == "mode_b"
        assert rt.config.digest_am_hour == 7
        assert rt.config.digest_pm_hour == 21
        assert rt.config.tz_offset_hours == 8
        assert rt.config.daily_budget_usd_micro == 2_500_000
        assert rt.config.max_cards_per_issue == 40
        assert rt.config.max_alert_cards_per_issue == 6
        assert rt.config.dynamic_effort_enabled is False
        assert rt.config.cold_days == 120
    finally:
        if rt.close_fn is not None:
            rt.close_fn()

    # 2. Malformed JSON and invalid range are ignored cleanly.
    for name, body in [("bad_json", "{not-json"), ("bad_val", json.dumps({"digest_am_hour": 99}))]:
        d_bad = tmp_path / name
        init_databases(d_bad)
        (d_bad / "user_settings.json").write_text(body, encoding="utf-8")
        rt_bad = bootstrap.build_runtime(env="shadow", data_root=d_bad, open_existing_dbs=True, offline=True)
        try:
            assert rt_bad.config.digest_am_hour == 8
            assert rt_bad.config.daily_budget_usd_micro is None
        finally:
            if rt_bad.close_fn is not None:
                rt_bad.close_fn()


def test_reader_adapter_ask_state_is_thread_local() -> None:
    import threading

    from inforadar.adapters.magpie.reader_adapter import MagpieReaderAdapter

    adapter = MagpieReaderAdapter(offline=True)
    barrier = threading.Barrier(2)
    results: dict[str, tuple[bool, str]] = {}

    def _worker(name: str, used: bool, effort: str) -> None:
        adapter.last_ask_used_llm = used
        adapter.last_ask_effort = effort
        barrier.wait(timeout=5.0)
        results[name] = (adapter.last_ask_used_llm, adapter.last_ask_effort)

    t1 = threading.Thread(target=_worker, args=("ask", False, ""))
    t2 = threading.Thread(target=_worker, args=("probe", True, "high"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert results["ask"] == (False, "")
    assert results["probe"] == (True, "high")
    assert adapter.last_ask_used_llm is False
    assert adapter.last_ask_effort == ""
