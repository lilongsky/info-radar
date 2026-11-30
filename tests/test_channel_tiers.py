import json
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app.jobs import digest
from app.main import create_app
from app.schemas import OFFLINE_SYNC_CHANNEL_ID, CollectedItem


def _headers(settings):
    return {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}


def _item(db, source, channel, message, *, stamp=None, channel_name=None, highlighted=False):
    [item_id] = db.ingest([(CollectedItem(
        source=source, channel_id=channel, channel_name=channel_name or channel, message_id=message,
        timestamp=stamp or datetime.now(timezone.utc), content=f"详细记录 {message}",
        batch_meta={"is_manual_highlight": highlighted},
    ), "")])
    return db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))[0]


def _event(db, title, score, *items):
    return db.add_event(title, f"{title}的具体记录", score, list(items), key_points=(title,))


def _report(settings, db, **overrides):
    config = replace(settings, values={**settings.values, "CONSOLIDATE_ENABLED": "false", **overrides})
    result = digest._digest(config, db, datetime.now(timezone.utc), "am")
    [report] = db.rows("SELECT * FROM reports WHERE memory_id=?", (result["report_id"],))
    return report, json.loads(report["content"])["events"]


def test_db_channel_tiers_are_scoped_by_source_and_store_explicit_normal(db):
    assert db.list_channel_tiers() == []
    db.mark_source("qq_group", "42", "硬件讨论群", None)
    high = db.set_channel_tier("qq_group", " 42 ", "high")
    assert high == {"source": "qq_group", "channel_id": "42", "channel_name": "硬件讨论群",
                    "tier": "high", "updated_at": high["updated_at"]}
    db.set_channel_tier("tg_group", "42", "high", "备份交流")
    normal = db.set_channel_tier("qq_group", "42", "normal")
    db.initialize()
    assert normal["channel_name"] == "硬件讨论群" and normal["tier"] == "normal"
    assert db.list_channel_tiers("qq_group") == [normal]
    assert db.channel_tier_map(["tg_group"]) == {("tg_group", "42"): "high"}
    assert db.channel_tier_map([]) == {}
    assert db.channel_tier_map() == {("qq_group", "42"): "normal", ("tg_group", "42"): "high"}
    for source, channel, tier in [("bilibili", "42", "high"), ("qq_group", "42", "muted"),
                                  ("qq_group", " ", "normal"), ("wechat_group", OFFLINE_SYNC_CHANNEL_ID, "high")]:
        with pytest.raises(ValueError):
            db.set_channel_tier(source, channel, tier)


def test_channel_tiers_api_returns_config_recent_activity_and_watermark_tiers(settings, db):
    moment = datetime.now(timezone.utc)
    recent = moment - timedelta(hours=1)
    older = _item(db, "qq_group", "primary", "one", stamp=recent - timedelta(days=1), channel_name="旧群名")
    newest = _item(db, "qq_group", "primary", "two", stamp=recent, channel_name="技术群")
    wx = _item(db, "wechat_group", "wx", "three", stamp=recent)
    _item(db, "tg_group", "tg", "four", stamp=recent)
    _item(db, "qq_group", "primary", "too old", stamp=recent - timedelta(days=8))
    _item(db, "qq_group", "primary", "future", stamp=moment + timedelta(hours=1))
    _item(db, "qq_group", "blocked", "ignored", stamp=recent)
    db.blacklist_channel("qq_group", "blocked")
    _event(db, "本周话题", 0.7, older, newest, wx)
    old_topic = _event(db, "此前的话题", 0.8, older)
    db.execute("UPDATE events SET created_at=? WHERE memory_id=?", ((recent - timedelta(days=8)).isoformat(), old_topic))
    db.mark_source("wechat_group", OFFLINE_SYNC_CHANNEL_ID, "离线同步", None)
    db.mark_source("bilibili", "bili", "B站", None)

    with TestClient(create_app(settings), base_url="https://radar.test") as client:
        path = "/api/channels/tiers"
        headers = _headers(settings)
        assert client.get(path).status_code == 403
        assert client.put(path).status_code == 403
        body = {"source": "qq_group", "channel_id": "primary", "channel_name": "技术群", "tier": "high"}
        changed = client.put(path, headers=headers, json=body)
        assert changed.status_code == 200
        assert all(changed.json()[key] == value for key, value in body.items())
        quiet = client.put(path, headers=headers, json={**body, "channel_id": "quiet", "channel_name": "安静群"}).json()

        payload = client.get(path, headers=headers).json()
        assert payload["window_days"] == 7
        assert {row["channel_id"] for row in payload["items"]} == {"primary", quiet["channel_id"]}
        assert payload["by_source"] == {
            "qq_group": {"active": 1, "configured": 2, "high": 2, "normal": 0},
            "wechat_group": {"active": 1, "configured": 0, "high": 0, "normal": 1},
            "tg_group": {"active": 1, "configured": 0, "high": 0, "normal": 1},
        }
        active = {row["channel_id"]: row for row in payload["active_channels"]}
        assert set(active) == {"primary", "wx", "tg"}
        assert active["primary"]["channel_name"] == "技术群" and active["primary"]["tier"] == "high"
        assert [(active[key]["recent_7d_count"], active[key]["recent_7d_topic_count"]) for key in ("primary", "wx", "tg")] == [
            (2, 1), (1, 1), (1, 0),
        ]

        watermarks = {row["channel_id"]: row["tier"] for row in client.get("/api/watermarks", headers=headers).json()}
        assert watermarks == {"primary": "high", "wx": "normal", "tg": "normal",
                              OFFLINE_SYNC_CHANNEL_ID: "normal", "bili": "normal"}
        demoted = client.put(path, headers=headers, json={**body, "tier": "normal"})
        assert demoted.json()["tier"] == "normal"
        assert next(row for row in client.get("/api/watermarks", headers=headers).json()
                    if row["channel_id"] == "primary")["tier"] == "normal"
        for override in ({"source": "bilibili"}, {"tier": "muted"}, {"channel_id": " "},
                         {"channel_id": OFFLINE_SYNC_CHANNEL_ID}):
            assert client.put(path, headers=headers, json={**body, **override}).status_code == 422


def test_digest_keeps_all_chat_scores_eligible_without_a_high_channel(settings, db):
    db.set_channel_tier("qq_group", "explicit-normal", "normal")
    first = _event(db, "较高的普通群话题", 0.58, _item(db, "qq_group", "unconfigured", "first"))
    second = _event(db, "较低的普通群话题", 0.23, _item(db, "qq_group", "explicit-normal", "second"))

    _, events = _report(settings, db)
    assert [row["memory_id"] for row in events] == [first, second]
    assert all(event["channel_tier"] == "normal" and event["normal_breakout"] is False for event in events)


def test_digest_admits_normal_breakouts_and_keeps_high_weight_out_of_displayed_scores(settings, db):
    db.set_channel_tier("qq_group", "high", "high")
    _event(db, "普通群低分噪音", 0.54, _item(db, "qq_group", "normal", "noise"))
    high = _event(db, "高价值群话题", 0.57, _item(db, "qq_group", "high", "prefer"))
    normal = _event(db, "普通群兴趣话题", 0.60, _item(db, "qq_group", "normal", "interest"))
    threshold = _event(db, "普通群达标话题", 0.55, _item(db, "qq_group", "normal", "threshold"))
    protected = _event(db, "普通群高分话题", 0.65, _item(db, "qq_group", "normal", "strong"))
    merged = _event(db, "普通群和酷安交叉印证", 0.34, _item(db, "qq_group", "normal", "combined"),
                    _item(db, "coolapk", "cool", "combined"))
    combined_high = _event(db, "包含高价值群观点", 0.22, _item(db, "qq_group", "normal", "mixed"),
                           _item(db, "qq_group", "high", "mixed"))
    highlight = _event(db, "用户标记", 0.1, _item(db, "qq_group", "normal", "manual", highlighted=True))
    other = _event(db, "其他未分级来源", 0.2, _item(db, "wechat_group", "wechat", "keep"))

    report, events = _report(settings, db)
    assert {row["memory_id"] for row in events} == {
        protected, high, normal, threshold, merged, combined_high, highlight, other,
    }
    qq = [row for row in events if row["source"] == "qq_group" and not row["highlighted"]]
    assert [(row["memory_id"], row["score"], row["channel_tier"], row["normal_breakout"]) for row in qq] == [
        (protected, 0.65, "normal", True), (high, 0.57, "high", False), (normal, 0.60, "normal", True),
        (threshold, 0.55, "normal", True),
        (merged, 0.34, "normal", True), (combined_high, 0.22, "high", False),
    ]
    assert events[0]["memory_id"] == highlight and events[0]["normal_breakout"] is False
    assert next(row for row in events if row["memory_id"] == other)["normal_breakout"] is False
    markdown = (settings.data / "reports" / f"{report['day']}_am.md").read_text()
    assert "> 普通群精选" in markdown and "> ★ 高价值群" in markdown

    with TestClient(create_app(settings), base_url="https://radar.test", headers=_headers(settings)) as client:
        [current] = client.get("/api/reports/latest").json()
        assert current["content"]["events"] == events
        body = {"source": "qq_group", "channel_id": "normal", "tier": "high"}
        assert client.put("/api/channels/tiers", json=body).status_code == 200
        refreshed = client.get(f"/api/reports/{report['memory_id']}").json()["content"]["events"]
        chosen = next(row for row in refreshed if row["memory_id"] == protected)
        assert chosen["channel_tier"] == "high" and chosen["score"] == 0.65 and chosen["normal_breakout"] is False


@pytest.mark.parametrize(("high_score", "normal_score"), [(0.64, 0.65), (0.74, 0.75)])
def test_strong_normal_chat_wins_the_last_slot_against_a_lower_score_high_group(settings, db, high_score, normal_score):
    db.set_channel_tier("tg_group", "high", "high")
    _event(db, "高价值群的较低分话题", high_score, _item(db, "tg_group", "high", "topic"))
    ordinary = _event(db, "普通群高分话题", normal_score, _item(db, "tg_group", "normal", "topic"))

    _, [winner] = _report(settings, db, DIGEST_MAX_EVENTS="1")
    assert winner["memory_id"] == ordinary and winner["normal_breakout"]


def test_chat_candidate_cap_applies_after_tier_filtering(settings, db):
    db.set_channel_tier("wechat_group", "high", "high")
    for index in range(20):
        _event(db, f"多条低分条目 {index}", 0.66, _item(db, "wechat_group", "normal", str(index)))
    eligible = _event(db, "较低分但属于高价值群", 0.57, _item(db, "wechat_group", "high", "keep"))

    _, [row] = _report(settings, db, NORMAL_CHAT_MIN_SCORE="0.67")
    assert row["memory_id"] == eligible and row["score"] == 0.57


def test_tier_adjusted_chat_score_competes_for_the_last_slot_across_sources(settings, db):
    db.set_channel_tier("qq_group", "high", "high")
    coverage = {
        _event(db, f"{source} 保底话题 {index}", score, _item(db, source, "normal", str(index)))
        for source in ("qq_group", "coolapk") for index, score in enumerate((0.92, 0.88))
    }
    _event(db, "普通群兴趣话题", 0.62, _item(db, "qq_group", "normal", "interest"))
    priority = _event(db, "高价值群优先话题", 0.58, _item(db, "qq_group", "high", "prefer"))
    _event(db, "酷安候选话题", 0.63, _item(db, "coolapk", "normal", "compete"))

    _, events = _report(settings, db, DIGEST_MAX_EVENTS="5")

    assert {event["memory_id"] for event in events} == coverage | {priority}
    chosen = next(event for event in events if event["memory_id"] == priority)
    assert chosen["score"] == 0.58 and chosen["channel_tier"] == "high"


def test_report_fills_unused_source_budget_by_score_with_bilibili_coverage(settings, db):
    db.set_channel_tier("qq_group", "high", "high")
    volumes = {"qq_group": 14, "bilibili": 16, "wechat_group": 12, "tg_group": 12, "wechat_mp": 12,
               "coolapk": 12, "email": 12, "xiaoheihe": 12, "xiaohongshu": 12}
    for source, count in volumes.items():
        for index in range(count):
            row = _item(db, source, "normal", str(index))
            score = (0.91 if source in ("qq_group", "bilibili") else 0.55) - index / 1000
            _event(db, f"独立话题 {source} {index}", score, row)

    _, events = _report(settings, db)
    counts = Counter(row["source"] for row in events)
    assert len(events) == 60 and counts["bilibili"] == 12 and counts["qq_group"] == 14
    assert set(counts) == set(volumes) and min(counts.values()) >= 2
    assert all(row["normal_breakout"] for row in events if row["source"] == "qq_group")


@pytest.mark.parametrize("association", ["sources", "items", "perspectives"])
def test_hydration_includes_tiers_of_associated_chat_groups(association):
    chat = {"source": "tg_group", "channel_id": "group", "channel_name": "Telegram 技术群"}
    event = {"memory_id": "event", "source": "coolapk", "channel_id": "original", "title": "同一话题",
             "summary": "归纳原文", "key_points": ["可核实的结论"], "normal_breakout": True}
    items = []
    if association == "sources":
        event["sources"] = [{"source": "coolapk", "channel_id": "original"}, chat]
    elif association == "items":
        items = [{"memory_id": "item", **chat}]
    else:
        event["meta"] = {"consolidation": {"perspectives": [chat]}}

    result = digest.hydrate_report_event(event, items, channel_tiers={("tg_group", "group"): "high"})
    assert result["channel_tier"] == "high" and result["normal_breakout"] is False
    assert result["chat_channels"] == [{**chat, "tier": "high"}]
