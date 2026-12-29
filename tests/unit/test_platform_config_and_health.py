"""Unit tests for Track 3: source health alignment, channel labels, platform configs, test push, hindsight."""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from inforadar.adapters.notify.main_delivery import MainDeliveryAdapter
from inforadar.adapters.sources.bilibili_collector import BilibiliCollector
from inforadar.adapters.sources.bilibili_config import BilibiliDiscoveryConfig, pick_round_robin_keywords
from inforadar.adapters.sources.telegram_pacing import load_pacing_config, save_pacing_config
from inforadar.adapters.sqlite import (
    SqliteDerivedStore, SqliteOpsStore, SqliteRadarStore, SqliteSourceConfigStore, init_databases, open_sqlite,
)
from inforadar.adapters.v1_bridge.channel_names import clean_channel_id, load_v1_channel_names
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.sources import BilibiliFollowRecord, ChannelRuleRecord, PlatformAccountRecord, SourceFeedRecord, TelegramChannelRecord
from inforadar.contracts.topic import Topic
from inforadar.entrypoints.http.routes import handle_api_request
from inforadar.entrypoints.http.server import _needs_write_lock
from inforadar.usecases.collect_native import run_native_collectors
from inforadar.usecases.maintain import summarize_coverage_snapshot


class _FixedClock:
    def __init__(self, ts_ms: int = 1_767_000_000_000) -> None:
        self.ts_ms = ts_ms

    def now_ms(self) -> int:
        return self.ts_ms


def _art(
    uid: str, source: str, channel: str, *, posted_ms: int, text: str = "hello", tags: tuple[str, ...] = (),
) -> ArtifactEnvelope:
    return ArtifactEnvelope(
        uid=uid, source=source, channel=channel, native_id=uid, rev=1,
        posted_ms=posted_ms, received_ms=posted_ms, known_ms=posted_ms,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT,
        body=ArtifactBody(title=text[:20], text=text, tags=tags),
    )


def _req(rt: Any, method: str, path: str, body: dict[str, Any] | None = None, query: str = "") -> tuple[int, dict[str, Any]]:
    raw = json.dumps(body).encode("utf-8") if body is not None else b""
    return handle_api_request(method, path, query, raw, rt)


def test_source_health_recorded_ms_zero_items_complete_and_aliases(tmp_path: Path) -> None:
    init_databases(tmp_path)
    r_conn, o_conn = open_sqlite(tmp_path / "radar.sqlite"), open_sqlite(tmp_path / "ops.sqlite")
    try:
        radar, ops, cfg_store = SqliteRadarStore(r_conn), SqliteOpsStore(o_conn), SqliteSourceConfigStore(o_conn)
        clock = _FixedClock(1_767_000_000_000)
        cfg_store.upsert_source_feed(SourceFeedRecord(id="rss:c1", source="coolapk", feed_key="coolapk_hot", name="酷安热榜", enabled=True))

        @dataclass
        class _Res:
            source: str
            artifacts: tuple[ArtifactEnvelope, ...] = ()
            fetched_count: int = 0
            errors: tuple[str, ...] = ()
            cursor_updates: dict[str, str] = field(default_factory=dict)

        class _EmptyMail:
            def collect(self, *, limit: int = 200) -> _Res:
                return _Res(source="mail")

        class _Dropzone:
            def collect(self, *, limit: int = 200) -> _Res:
                return _Res(
                    source="dropzone",
                    artifacts=(_art("q1", "qq_group", "123", posted_ms=clock.ts_ms),),
                    fetched_count=1,
                )

        class _Rss:
            def collect(self, *, limit: int = 200) -> _Res:
                return _Res(
                    source="rss",
                    artifacts=(_art("r1", "rss", "tech", posted_ms=clock.ts_ms),),
                    fetched_count=1,
                )

        out = run_native_collectors(
            {"mail": _EmptyMail(), "dropzone": _Dropzone(), "rss": _Rss()},
            radar_store=radar, ops_store=ops, clock=clock, config=RuntimeConfig(env="shadow"),
            source_config_store=cfg_store,
        )
        assert out["sources"]["mail"]["status"] == "complete"
        assert "采样正常（本窗口无新增）" in out["sources"]["mail"]["note"]
        mail_hist = ops.list_source_health("mail", 0)
        assert mail_hist and mail_hist[-1].recorded_ms == clock.ts_ms
        # Per-artifact-source rows recorded
        assert ops.list_source_health("email", 0)[-1].status == CoverageStatus.COMPLETE
        assert ops.list_source_health("qq_group", 0)[-1].collected_count == 1
        assert ops.list_source_health("wechat_group", 0)[-1].collected_count == 0
        assert ops.list_source_health("coolapk", 0)[-1].status == CoverageStatus.COMPLETE

        # Alias fallback in summarize_coverage_snapshot when direct row absent
        ops.record_source_health(SourceCoverage(source="telegram", status=CoverageStatus.PARTIAL, collected_count=5, note="fw"), clock.ts_ms)
        cov = summarize_coverage_snapshot(ops, clock, ["tg_group"])
        assert cov[0].source == "tg_group" and cov[0].collected_count == 5 and cov[0].status == CoverageStatus.PARTIAL
    finally:
        r_conn.close()
        o_conn.close()


def test_v1_channel_names_ro_watermarks_and_route_enrichment(tmp_path: Path) -> None:
    # Build synthetic V1 DB with quoted channel_id
    v1_db = tmp_path / "v1_radar.db"
    v_conn = sqlite3.connect(str(v1_db))
    v_conn.execute("CREATE TABLE raw_items (source TEXT, channel_id TEXT, channel_name TEXT);")
    v_conn.execute("INSERT INTO raw_items VALUES ('qq_group', \"'1038393057'\", '硬件发烧群');")
    v_conn.execute("INSERT INTO raw_items VALUES ('wechat_mp', 'mp_1', '   ');")
    v_conn.commit()
    v_conn.close()

    assert clean_channel_id(" '1038393057' ") == "1038393057"
    loaded = load_v1_channel_names(v1_db)
    assert loaded == {"qq_group:1038393057": "硬件发烧群"}

    data_root = tmp_path / "v2"
    init_databases(data_root)
    r_conn = open_sqlite(data_root / "radar.sqlite")
    d_conn = open_sqlite(data_root / "derived.sqlite")
    o_conn = open_sqlite(data_root / "ops.sqlite")
    try:
        radar, derived, ops, cfg_store = SqliteRadarStore(r_conn), SqliteDerivedStore(d_conn), SqliteOpsStore(o_conn), SqliteSourceConfigStore(o_conn)
        clock = _FixedClock(1_767_000_000_000)
        cfg_store.set_collector_kv("channel_names_cache", json.dumps(loaded, ensure_ascii=False))
        cfg_store.upsert_platform_account(PlatformAccountRecord(account_id="a1", platform="telegram", label="主号"))
        cfg_store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-10099", title="AI 讨论群", enabled=True))
        cfg_store.upsert_channel_rule(ChannelRuleRecord(source="qq_group", channel_id="1038393057", channel_name="硬件发烧群", rule_kind="tier", tier="high"))

        old_ms = clock.ts_ms - 48 * 3_600_000
        radar.ingest_batch_with_checkpoint([
            _art("u1", "qq_group", "'1038393057'", posted_ms=old_ms, text="old msg"),
            _art("u2", "qq_group", "'1038393057'", posted_ms=clock.ts_ms - 1000, text="new msg"),
            _art("u3", "tg_group", "-10099", posted_ms=clock.ts_ms - 500, text="tg msg", tags=("fallback_tag",)),
            _art("u4", "bilibili", "bilibili_popular", posted_ms=clock.ts_ms, text="bili pop"),
        ], "s", "c", clock.ts_ms)
        recent = radar.list_recent_artifacts(0, limit=2)
        assert [a.uid for a in recent] == ["u4", "u3"]

        # Publish minimal issue citing artifact a=2
        issue = Issue(
            id="2026-12-30-mode_a-pm", slot="2026-12-30-mode_a-pm", kind=IssueKind.DIGEST, at_ms=clock.ts_ms,
            a_max=4, i_max=0, digest="摘要",
            recipe=IssueRecipe(mode=CadenceMode.MODE_A),
            coverage=CoverageSnapshot(captured_ms=clock.ts_ms, overall_status=CoverageStatus.COMPLETE),
            cards=(Card(
                card_id="c1", tid="t1", tier=CardTier.BRIEF, title="测试卡", summary="摘要。",
                statements=(Statement(sid="s1", text="要点", citations=(EvidenceCitation(sid="s1", tid="t1", a=2, span="0:3", quote="new"),)),),
            ),),
        )
        radar.publish_issue_bundle((Topic(tid="t1", subject="测试", episode="e1", opened_ms=clock.ts_ms),), issue, issue.cards[0].statements[0].citations, ())

        h_calls: list[str] = []
        def _fake_hindsight(v1_db: Any, since_days: int, limit: int, output: str | None) -> dict[str, Any]:
            h_calls.append(str(output))
            rep = {"generated_ms": clock.ts_ms, "v2_funnel": {"stage_counts": {"published": 1}}}
            if output:
                Path(output).write_text(json.dumps(rep), encoding="utf-8")
            return rep

        rt = SimpleNamespace(
            env="shadow", data_root=data_root, config=RuntimeConfig(env="shadow"),
            radar_store=radar, derived_store=derived, ops_store=ops, clock=clock,
            source_config_store=cfg_store, native_collectors={}, hybrid_search=None,
            synthesizer=None, delivery=None, hindsight_fn=_fake_hindsight,
        )

        # Watermarks endpoint
        st, wm = _req(rt, "GET", "/api/channels/watermarks", query="hours=24")
        assert st == 200
        by_key = {(c["source"], c["channel_id"]): c for c in wm["channels"]}
        assert by_key[("qq_group", "1038393057")]["channel_name"] == "硬件发烧群"
        assert by_key[("qq_group", "1038393057")]["recent_count"] == 1
        assert by_key[("qq_group", "1038393057")]["total_count"] == 2
        assert by_key[("qq_group", "1038393057")]["tier"] == "high"
        assert by_key[("tg_group", "-10099")]["channel_name"] == "AI 讨论群"
        assert by_key[("bilibili", "bilibili_popular")]["channel_name"] == "B 站热门"

        # Route enrichment strips quotes & adds channel_name
        assert _req(rt, "GET", "/api/artifacts/2")[1]["channel"] == "1038393057"
        assert _req(rt, "GET", "/api/artifacts/2")[1]["channel_name"] == "硬件发烧群"
        cits = _req(rt, "GET", "/api/citations/2026-12-30-mode_a-pm/c1")[1]["citations"]
        assert cits[0]["channel"] == "1038393057" and cits[0]["channel_name"] == "硬件发烧群"
        detail_cit = _req(rt, "GET", "/api/issues/2026-12-30-mode_a-pm")[1]["cards"][0]["statements"][0]["citations"][0]
        assert detail_cit["channel"] == "1038393057" and detail_cit["channel_name"] == "硬件发烧群"

        # Hindsight auto-refresh when cached published==0 while issues>0
        cached_path = data_root / "reports" / "hindsight_baseline.json"
        cached_path.parent.mkdir(parents=True, exist_ok=True)
        cached_path.write_text(json.dumps({"generated_ms": clock.ts_ms + 100, "v2_funnel": {"stage_counts": {"published": 0}}}), encoding="utf-8")
        st_h, h_res = _req(rt, "GET", "/api/hindsight")
        assert st_h == 200 and h_res["v2_funnel"]["stage_counts"]["published"] == 1 and len(h_calls) == 1
        assert _req(rt, "GET", "/api/hindsight")[0] == 200 and len(h_calls) == 1  # now cached & fresh
        assert _req(rt, "GET", "/api/hindsight", query="refresh=1")[0] == 200 and len(h_calls) == 2
    finally:
        r_conn.close()
        d_conn.close()
        o_conn.close()


def test_bilibili_telegram_config_batch_and_push_test(tmp_path: Path, monkeypatch: Any) -> None:
    assert _needs_write_lock("/api/bilibili/discovery/config")
    assert _needs_write_lock("/api/telegram/config")
    assert _needs_write_lock("/api/push/test")

    init_databases(tmp_path)
    o_conn = open_sqlite(tmp_path / "ops.sqlite")
    try:
        cfg_store = SqliteSourceConfigStore(o_conn)
        searched: list[str] = []
        popular_called: list[bool] = []
        bili = BilibiliCollector(cfg_store, data_dir=tmp_path)
        bili.fetch_dynamic = lambda **kw: []  # type: ignore[method-assign]
        bili.fetch_popular = lambda **kw: (popular_called.append(True) or [])  # type: ignore[method-assign]
        bili.search_videos = lambda kw, **k: (searched.append(kw) or [])  # type: ignore[method-assign]

        # Round-robin keywords helper
        dcfg = BilibiliDiscoveryConfig(discovery_keywords=("AI", "GPU", "Rust"), keywords_per_run=2)
        assert pick_round_robin_keywords(dcfg, "AI@123") == ["GPU", "Rust"]

        # Telegram pacing KV merge over env
        monkeypatch.setenv("TG_LIMIT_PER_CHANNEL", "40")
        assert load_pacing_config(cfg_store).limit_per_channel == 40
        save_pacing_config(cfg_store, {"limit_per_channel": 15, "channels_per_run": 5})
        assert load_pacing_config(cfg_store).limit_per_channel == 15
        assert load_pacing_config(cfg_store).channels_per_run == 5

        cfg_store.upsert_bilibili_follow(BilibiliFollowRecord(mid=1, uname="UP1", group_names=("科技",), special=True, tier="normal"))
        cfg_store.upsert_bilibili_follow(BilibiliFollowRecord(mid=2, uname="UP2", group_names=("科技",), special=False, tier="normal"))
        cfg_store.upsert_bilibili_follow(BilibiliFollowRecord(mid=3, uname="UP3", group_names=("游戏",), special=False, tier="normal"))
        cfg_store.upsert_platform_account(PlatformAccountRecord(account_id="a1", platform="telegram", label="主号"))
        cfg_store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1001", title="C1", enabled=False))
        cfg_store.upsert_telegram_channel(TelegramChannelRecord(account_id="a1", channel_id="-1002", title="C2", enabled=False))

        monkeypatch.delenv("INFORADAR_VAPID_PRIVATE_KEY", raising=False)
        monkeypatch.delenv("VAPID_PRIVATE_KEY", raising=False)
        real_delivery = MainDeliveryAdapter(tmp_path)
        rt = SimpleNamespace(
            source_config_store=cfg_store,
            native_collectors={"bilibili": bili},
            delivery=real_delivery,
        )

        # Bilibili discovery config API + collect honors it
        assert _req(rt, "PUT", "/api/bilibili/discovery/config", {"popular_enabled": "yes"})[0] == 400
        st, saved_bili = _req(rt, "PUT", "/api/bilibili/discovery/config", {
            "popular_enabled": False, "fetch_subtitles": False, "popular_limit": 12,
            "discovery_keywords": "AI, GPU, Rust", "keywords_per_run": 2,
        })
        assert st == 200 and saved_bili["discovery_keywords"] == ["AI", "GPU", "Rust"]
        assert _req(rt, "GET", "/api/bilibili/discovery/config")[1] == saved_bili
        bili.collect(limit=20)
        assert popular_called == [] and searched == ["AI", "GPU"]

        # Bilibili group-tier bulk update (including 特别关注 via special flag)
        st, g_res = _req(rt, "POST", "/api/bilibili/follows/group-tier", {"group_name": "特别关注", "tier": "core"})
        assert st == 200 and g_res["updated"] == 1
        st, g2 = _req(rt, "POST", "/api/bilibili/follows/group-tier", {"group_name": "科技", "tier": "muted"})
        assert st == 200 and g2["updated"] == 2
        tiers = {f.mid: f.tier for f in cfg_store.list_bilibili_follows(limit=10)}
        assert tiers == {1: "muted", 2: "muted", 3: "normal"}

        # Telegram config + batch channels
        assert _req(rt, "PUT", "/api/telegram/config", {"limit_per_channel": "bad"})[0] == 400
        st, tg_cfg = _req(rt, "PUT", "/api/telegram/config", {"channels_per_run": 8, "channel_concurrency": 4})
        assert st == 200 and tg_cfg["channels_per_run"] == 8 and tg_cfg["channel_concurrency"] == 4
        st, batch = _req(rt, "POST", "/api/telegram/channels/batch", {
            "account_id": "a1", "channel_ids": ["-1001"], "enabled": True,
            "media_mode": "always", "expected_interval_hours": 6.5,
        })
        assert st == 200 and batch["updated"] == 1
        ch_map = {c.channel_id: c for c in cfg_store.list_telegram_channels(account_id="a1", enabled_only=False)}
        assert ch_map["-1001"].enabled is True and ch_map["-1001"].media_mode == "always"
        assert ch_map["-1001"].expected_interval_hours == 6.5 and ch_map["-1002"].enabled is False

        # Test push returns 400 when VAPID missing, 200 when delivery succeeds
        st_p400, p400 = _req(rt, "POST", "/api/push/test")
        assert st_p400 == 400 and p400["ok"] is False and "VAPID" in p400["detail"]
        rt.delivery = SimpleNamespace(send_test_push=lambda: {"ok": True, "sent": 1, "failed": 0, "detail": "sent=1,failed=0"})
        st_p200, p200 = _req(rt, "POST", "/api/push/test")
        assert st_p200 == 200 and p200 == {"ok": True, "sent": 1, "failed": 0, "detail": "sent=1,failed=0"}
    finally:
        o_conn.close()
