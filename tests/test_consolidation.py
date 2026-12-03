import json
import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from itertools import count
from threading import Barrier
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient

from app.db import Database, deep_merge_meta, event_sources, now, stable_id
from app.jobs import digest
from app.main import create_app
from app.memory.entities import update_entities
from app.pipeline import consolidate
from app.pipeline.analyze import REPORT_SYSTEM, Analysis, Analyzer, _analysis_material
from app.pipeline.chat_distill import (CHAT_REDUCE_SYSTEM, ChatTopic, MapResult, _map_fallback, _reduce_batches,
                                       reduce_chat_topics)
from app.pipeline.consolidate import CONSOLIDATE_SYSTEM, cluster_texts, consolidate_events, extract_consolidation_blocks
from app.schemas import IngestItem

TITLE = "Hysteria v2.6.1 修复反向代理断流"
SUMMARY = "Hysteria v2.6.1 修复反向代理断流，并修正握手超时。"
POINTS = ("修复反向代理断流", "修正握手超时")
OWNER = "owner@example.test"


def _config(settings, **values):
    return replace(settings, values={**settings.values, **values})


def _answer(**payload):
    return {"message": {"content": json.dumps(payload, ensure_ascii=False)}, "finish_reason": "stop"}


def _event(db, event_id):
    [row] = db.rows("SELECT * FROM events WHERE memory_id=?", (event_id,))
    return row


def _consolidate(settings, db, *, send=None, embedder=None, events=None):
    analyzer = Analyzer(settings, Mock(retrieve=Mock(return_value=[])), send)
    if events is None:
        events = db.rows("SELECT * FROM events WHERE status='active'")
    return consolidate_events(settings, db, analyzer, events, embedder=embedder)


@pytest.fixture
def make_event(db):
    indices = count(1)

    def make(source="tg_group", channel=None, *, channel_name=None, title=TITLE, summary=SUMMARY, score=0.80,
             points=POINTS, highlighted=False, meta=None, prior_items=()):
        index = next(indices)
        channel = channel or f"channel-{index}"
        row = IngestItem.model_validate({
            "source": source, "channel_id": channel, "channel_name": channel_name or channel,
            "message_id": str(index), "timestamp": datetime.now(timezone.utc) - timedelta(minutes=index),
            "content": f"{title}\n{summary}", "url": f"https://example.test/{source}/{index}", "author": "编辑部",
            "batch_meta": {"is_manual_highlight": highlighted},
        })
        [item_id] = db.ingest([(row, "")])
        [raw] = db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))
        return db.add_event(title, summary, score, [raw, *prior_items], points, meta=meta), raw

    return make


def test_digest_consolidates_eight_tg_channels_before_ranking_and_fills_slots(settings, db, make_event):
    copies = [make_event(score=0.90 - index * 0.01)[0] for index in range(8)]
    unique = [
        make_event(title=f"城市交通调度项目第 {index} 次评审", summary=f"本次评审记录了第 {index} 次运行状态。",
                   score=0.75 - index * 0.01, points=())[0]
        for index in range(19)
    ]
    moment = datetime.now(timezone.utc)
    before = digest._digest(_config(settings, CONSOLIDATE_ENABLED="false"), db, moment, "am")
    assert before["events"] == 5
    [saved] = db.rows("SELECT content FROM reports")
    assert [row["memory_id"] for row in json.loads(saved["content"])["events"]] == copies[:5]

    after = digest._digest(settings, db, moment, "am")

    assert after == before
    [saved] = db.rows("SELECT content FROM reports")
    events = json.loads(saved["content"])["events"]
    assert [row["memory_id"] for row in events] == [copies[0], *unique[:4]]
    assert events[0]["source_summary"] == {
        "channel_count": 8, "platform_count": 1, "platforms": ["tg_group"], "merged_count": 7,
        "corroboration_bonus": 0.0, "spectrum": None,
    }
    assert [row["memory_id"] for row in db.rows(
        "SELECT memory_id FROM events WHERE status='merged' AND merged_into=? ORDER BY memory_id", (copies[0],)
    )] == sorted(copies[1:])
    md = (settings.data / "reports" / f"{moment.date()}_am.md").read_text()
    assert "> 同源多频道折叠：TG（8 个频道）" in md


def test_cross_platform_merge_keeps_primary_order_and_absorbed_snapshot(settings, db, make_event):
    absorbed, secondary = make_event(channel="TG 维护频道", score=0.82)
    canonical, primary = make_event("coolapk", "酷安编辑", title="Hysteria v2.6.1 修复断流", score=0.75)
    original = _event(db, absorbed)
    stale = db.rows("SELECT * FROM events")

    assert _consolidate(settings, db, events=stale)["absorbed_events"] == 1

    merged = _event(db, canonical)
    assert merged["status"] == "active" and merged["score"] == 0.85
    assert [src["item_id"] for src in json.loads(merged["sources"])] == [primary["memory_id"], secondary["memory_id"]]
    assert _event(db, absorbed) == {**original, "status": "merged", "merged_into": canonical}
    assert db.event_items([canonical, absorbed]).keys() == {canonical}
    hydrated = digest.hydrate_report_event(merged, db.event_items([canonical])[canonical])
    assert hydrated["source"] == "coolapk" and hydrated["primary_url"] == primary["url"]
    assert hydrated["source_summary"] == {
        "channel_count": 2, "platform_count": 2, "platforms": ["coolapk", "tg_group"], "merged_count": 1,
        "corroboration_bonus": 0.03, "spectrum": None,
    }
    assert _consolidate(settings, db, events=stale)["absorbed_events"] == 0
    assert _event(db, canonical) == merged


def test_fallback_merge_excludes_blacklisted_channels_after_reanalysis(settings, db, make_event, monkeypatch):
    canonical, primary = make_event(channel="rail-42", channel_name="Transit Desk", score=0.9)
    absorbed, blocked = make_event(channel="rail-muted", channel_name="Transit Desk")
    assert db.merge_events(canonical, [absorbed], title=TITLE, summary=SUMMARY, score=0.92,
                           meta_patch={"consolidation": {"base_score": 0.9}})
    db.blacklist_channel("tg_group", "rail-muted", "Transit Desk")
    [(evidence, members, event_id)] = digest._recent_analysis_groups(db, [primary])
    assert [row["memory_id"] for row in evidence] == [primary["memory_id"]]
    analyzer = Mock()
    analyzer.analyze_batch.return_value = [Analysis(TITLE, SUMMARY, 0.9, key_points=POINTS)]
    assert digest._reanalyze_groups(db, analyzer, "", [(evidence, members, event_id)]) == [canonical]
    analyzer.analyze_batch.assert_called_once_with([evidence], "")

    duplicate, secondary = make_event(channel="rail-42", channel_name="Transit Desk")
    legacy_snapshot = {"source": "tg_group", "channel_name": " Transit  Desk ", "url": "https://example.test/old"}
    db.execute("UPDATE events SET sources=json_insert(sources,'$[#]',json(?)) WHERE memory_id=?",
               (json.dumps(legacy_snapshot), duplicate))
    expected_ids = {primary["memory_id"], secondary["memory_id"]}
    verifier_called = False

    def unavailable(_analyzer, members, _reference, _thinking, _deduped_item_ids=()):
        nonlocal verifier_called
        verifier_called = True
        assert {item["memory_id"] for member in members for item in member.items} == expected_ids
        assert {source.get("item_id") for member in members for source in member.sources} == expected_ids
        raise httpx.ReadTimeout("mock timeout")

    monkeypatch.setattr(consolidate, "_verify_cluster_llm", unavailable)
    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db)["absorbed_events"] == 1
    assert verifier_called is True

    detail = db.get_event_detail(canonical, OWNER)
    assert detail["score"] == 0.9
    assert detail["meta"]["consolidation"]["corroboration_bonus"] == 0.0
    assert {source.get("item_id") for source in detail["sources"]} == expected_ids
    assert {view["channel_id"] for view in detail["perspectives"]} == {"rail-42"}
    assert db.rows("SELECT status FROM raw_items WHERE memory_id=?", (blocked["memory_id"],)) == [{"status": "active"}]


def test_consolidation_excludes_unicode_casefolded_xhs_channels(settings, db, make_event):
    canonical, primary = make_event("qq_group", score=0.9)
    blocked_event, blocked = make_event("xiaohongshu", "search:café")
    duplicate, allowed = make_event("xiaohongshu", "search:reviews", prior_items=[blocked])
    db.blacklist_channel("xiaohongshu", "search:CAFÉ")

    assert _consolidate(settings, db)["absorbed_events"] == 1

    assert _event(db, duplicate)["merged_into"] == canonical
    assert _event(db, blocked_event)["status"] == "active"
    expected = [primary["memory_id"], allowed["memory_id"]]
    sources = json.loads(_event(db, canonical)["sources"])
    assert [source["item_id"] for source in sources] == expected
    assert {row["memory_id"] for row in db.event_items([canonical])[canonical]} == set(expected)


@pytest.mark.parametrize(("entity", "first", "second"), [
    ("英伟达", "英伟达发布新一代高带宽互连标准，面向数据中心训练集群。", "英伟达在欧洲收购自动驾驶地图供应商。"),
    ("明日方舟", "明日方舟开启春节限时地图，加入角色刻章奖励。", "明日方舟公布线下音乐会座位分区和入场安排。"),
    ("替尔泊肽", "海外发布替尔泊肽长期随访研究，比较受试者退出情况。", "机构更新替尔泊肽的医保采购流程，公布申报材料。"),
])
def test_generic_entity_overlap_cannot_override_unrelated_claims(settings, db, make_event, entity, first, second):
    make_event(title=f"{entity} · {first}", summary=first, points=())
    make_event("coolapk", title=f"{entity} · {second}", summary=second, points=())
    embedder = Mock(embed=Mock(return_value=[[1, 1], [1, 1]]))
    send = Mock()

    result = _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send, embedder=embedder)

    assert result["absorbed_events"] == 0
    embedder.embed.assert_called_once()
    send.assert_not_called()


def test_specific_entities_reach_verifier_without_vectors_and_generic_entities_do_not(
    settings, db, make_event, monkeypatch,
):
    articles = [
        ("Meridian gateway rollout paused",
         "Starport crew froze the deployment after encryption handshake errors disrupted overnight testing."),
        ("Starport confirms update hold",
         "Meridian gateway rollout remains paused pending an independent lab audit of certificate handling."),
        ("Meridian gateway firmware halted",
         "Starport reports a temporary halt on distribution while the crew gathers certificate failure "
         "reports in regional offices."),
        ("Harbor festival concert",
         "Harbor festival confirms an outdoor orchestra performance with reserved summer seating."),
        ("Harbor festival vendors",
         "Harbor festival announces a weekend schedule for seafood demonstrations and craft stalls."),
    ]
    event_ids = []
    for index, (title, summary) in enumerate(articles):
        event_id, _ = make_event(channel=f"channel-{index}", title=title, summary=summary, points=(),
                                 score=0.9 if index == 0 else 0.8)
        event_ids.append(event_id)
        specific = ("Meridian", "Starport") if index < 3 else ()
        update_entities(db, ("Community", "Updates", *specific), summary, event_id=event_id)

    embedder = Mock()
    monkeypatch.setattr(consolidate, "Embedder", embedder)

    def send(body):
        events = json.loads(body["messages"][1]["content"])["events"]
        assert {event["channel_name"] for event in events} == {"channel-0", "channel-1", "channel-2"}
        return _answer(groups=[{
            "event_ids": [event["id"] for event in events],
            "title": articles[0][0],
            "summary": " ".join(summary for _, summary in articles[:3]),
        }])

    assert _consolidate(settings, db) == {"clusters": 1, "merged_groups": 0, "absorbed_events": 0}
    verify = Mock(side_effect=send)
    result = _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=verify)

    assert result == {"clusters": 1, "merged_groups": 1, "absorbed_events": 2}
    verify.assert_called_once()
    embedder.assert_not_called()
    assert all(_event(db, event_id)["merged_into"] == event_ids[0] for event_id in event_ids[1:3])
    assert all(_event(db, event_id)["status"] == "active" for event_id in event_ids[3:])


def test_conflicting_wechat_mp_or_shared_items_stay_separate(settings, db, make_event):
    short = "https://mp.weixin.qq.com/s/shared"
    long = "https://mp.weixin.qq.com/s?__biz=publisher&mid=1234&idx="
    first_mp, raw_a = make_event("wechat_mp", "公众号A", title=TITLE, summary=SUMMARY, points=())
    second_mp, raw_b = make_event("wechat_mp", "公众号B", title=TITLE, summary=SUMMARY, points=())
    for event_id, raw, suffix in [(first_mp, raw_a, "1"), (second_mp, raw_b, "2")]:
        sources = json.dumps([
            {"source": "wechat_mp", "channel_id": raw["channel_id"], "url": short},
            {"source": "wechat_mp", "channel_id": raw["channel_id"], "url": long + suffix, "item_id": raw["memory_id"]},
        ])
        db.execute("UPDATE raw_items SET url=? WHERE memory_id=?", (long + suffix, raw["memory_id"]))
        db.execute("UPDATE events SET sources=? WHERE memory_id=?", (sources, event_id))

    embedder = Mock(embed=Mock(return_value=[[1, 1], [1, 1]]))
    send = Mock()
    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send, embedder=embedder)["absorbed_events"] == 0
    send.assert_not_called()


def test_consolidation_keeps_topics_with_partial_item_overlap(settings, db, make_event):
    summary = "星洲网关固件更新支持离线部署，开放下载包与加密模块升级说明。"
    first, shared = make_event(title="星洲网关固件正式版开放下载", summary=summary, points=())
    second, _ = make_event(title="星洲网关固件测试版开放下载", summary=summary, points=(), prior_items=(shared,))
    assert _consolidate(settings, db)["absorbed_events"] == 0
    assert _event(db, first)["status"] == _event(db, second)["status"] == "active"


def test_grounded_consolidation_keeps_rumor_rebuttal_and_attribution(settings, db, make_event):
    title = "星洲网关固件 X9 回滚公告"
    first = "内测群传闻星洲网关固件 X9 将回滚加密模块。复测记录同步到项目公告栏。"
    second = "维护者澄清星洲网关固件 X9 未回滚加密模块。复测记录同步到项目公告栏。维护者开放离线校验包下载。"
    canonical, rumour = make_event(channel="内测群", title=title, summary=first, score=0.9, points=())
    db.set_channel_tier("tg_group", "内测群", "high")
    _, rebuttal = make_event("coolapk", "维护者", title=title, summary=second, points=())
    combined = first.split("。")[0] + "。" + second.split("。")[0] + "。"
    config = _config(settings, MAGPIE_API_KEY="test")
    verification = {
        "consensus": ["复测记录同步到项目公告栏"],
        "single_source": [{"claim": "维护者开放离线校验包下载", "source": "维护者"}],
        "conflicts": [{"point": "是否回滚加密模块", "positions": [
            {"source": "内测群", "stance": "星洲网关固件 X9 将回滚加密模块"},
            {"source": "维护者", "stance": "星洲网关固件 X9 未回滚加密模块"},
        ]}],
    }
    comparison = {
        "stances": [
            {"label": "回滚传闻", "summary": "内测群传闻星洲网关固件 X9 将回滚加密模块", "sources": ["内测群"]},
            {"label": "维护者回应", "summary": "维护者澄清星洲网关固件 X9 未回滚加密模块", "sources": ["维护者"]},
        ],
        "platform_diffs": [
            {"platform": "Telegram", "focus": "内测群传闻星洲网关固件 X9 将回滚加密模块", "tone": "转述"},
            {"platform": "酷安", "focus": "维护者开放离线校验包下载", "tone": "实务说明"},
        ],
    }

    def send(body):
        system, user = [message["content"] for message in body["messages"]]
        assert system == CONSOLIDATE_SYSTEM and "客观并列保留各方表述与来源名称" in system
        assert body["max_tokens"] == 8192
        events = json.loads(user)["events"]
        assert {event["channel_name"] for event in events} == {"内测群", "维护者"}
        assert {(ref["source"], ref["channel_name"]) for event in events for ref in event["sources"]} == {
            ("tg_group", "内测群"), ("coolapk", "维护者"),
        }
        return _answer(groups=[{
            "event_ids": [event["id"] for event in events], "title": title, "summary": combined,
            "key_points": ["复测记录同步到项目公告栏", "吞吐提升 45%"], "entities": ["星洲网关", "海王星基地"],
            "verification": verification, "comparison": comparison,
        }])

    result = _consolidate(config, db, send=send)

    assert result["merged_groups"] == 1
    details = db.get_event_detail(canonical, OWNER)
    assert details["summary"] == combined and details["key_points"] == ["复测记录同步到项目公告栏"]
    assert {entry["channel_name"]: (entry["summary"], entry["url"], entry["item_ids"])
            for entry in details["perspectives"]} == {
        "内测群": (first, rumour["url"], [rumour["memory_id"]]),
        "维护者": (second, rebuttal["url"], [rebuttal["memory_id"]]),
    }
    assert details["meta"]["consolidation"]["perspectives"] == details["perspectives"]
    assert extract_consolidation_blocks(json.loads(_event(db, canonical)["meta_json"])) == {
        "perspectives": details["perspectives"], "verification": verification, "comparison": comparison,
    }
    assert db.rows("SELECT name FROM entities") == [{"name": "星洲网关"}]


@pytest.mark.parametrize(("second_source", "second_channel", "second_label"), [
    ("coolapk", "维护频道", "酷安"), ("tg_group", "测评频道", "测评频道"),
], ids=["different-source", "different-channel"])
def test_numeric_conflict_retains_supported_positions(settings, db, make_event,
                                                     second_source, second_channel, second_label):
    title = "星洲网关固件 X9 订阅价格"
    first = "星洲网关固件 X9 的订阅价格为 20 元"
    second = "星洲网关固件 X9 的订阅价格为 30 元"
    canonical, _ = make_event(channel="维护频道", title=title, summary=first, points=(), score=0.9)
    db.set_channel_tier("tg_group", "维护频道", "high")
    make_event(second_source, second_channel, title=title, summary=second, points=())
    positions = [{"source": "维护频道", "stance": first}, {"source": second_label, "stance": second}]

    def send(body):
        events = json.loads(body["messages"][1]["content"])["events"]
        return _answer(groups=[{
            "event_ids": [event["id"] for event in events],
            "title": title, "summary": f"维护频道称{first}。{second_label}称{second}。",
            "verification": {"conflicts": [{"point": "订阅价格", "positions": [
                *positions, {"source": "维护频道", "stance": "星洲网关固件 X9 的订阅价格为 99 元"},
            ]}]},
        }])

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["merged_groups"] == 1
    meta = json.loads(_event(db, canonical)["meta_json"])
    assert extract_consolidation_blocks(meta)["verification"] == {
        "consensus": [], "single_source": [], "conflicts": [{"point": "订阅价格", "positions": positions}],
    }


def test_same_name_channels_with_distinct_ids_can_cluster_and_support_conflicts(settings, db, make_event):
    title = "Weekend rail service update"
    first = "Weekend rail service resumes at 10 am."
    second = "Weekend rail service resumes at 11 am."
    canonical, _ = make_event(channel="rail-42", channel_name="Rail Desk", title=title, summary=first,
                              points=(), score=0.9)
    make_event(channel="rail-43", channel_name="Rail Desk", title=title, summary=second, points=())
    conflict = {"point": "Resumption time", "positions": [
        {"source": "rail-42", "stance": first}, {"source": "rail-43", "stance": second},
    ]}
    send = Mock(return_value=_answer(groups=[{
        "event_ids": ["E1", "E2"], "title": title, "summary": f"{first} {second}",
        "verification": {"conflicts": [conflict, {"point": "Ambiguous time", "positions": [
            {"source": "Rail Desk", "stance": first}, {"source": "rail-43", "stance": second},
        ]}]},
    }]))

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["merged_groups"] == 1
    send.assert_called_once()
    meta = json.loads(_event(db, canonical)["meta_json"])
    assert meta["consolidation"]["distinct_channels"] == 2
    assert extract_consolidation_blocks(meta)["verification"]["conflicts"] == [conflict]


@pytest.mark.parametrize(("channels", "names"), [
    (("rail-42", "rail-42"), ("Rail Desk", "Rail Desk")),
    (("", "rail-42"), ("Rail Desk", " ＲＡＩＬ   desk ")),
    (("rail-42", " RAIL-42 "), ("Rail Desk", "Transit Desk")),
], ids=["same-channel", "legacy-name", "renamed-channel"])
def test_numbered_series_from_one_channel_stays_separate(settings, db, make_event, channels, names):
    titles = [f"星洲网关固件部署教程（第 {part} 期）" for part in (1, 2)]
    for title, channel, name in zip(titles, channels, names, strict=True):
        _, raw = make_event(title=title, summary="星洲网关固件部署教程。", points=())
        db.execute("UPDATE raw_items SET channel_id=?,channel_name=? WHERE memory_id=?",
                   (channel, name, raw["memory_id"]))
    send = Mock()

    result = _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)

    assert result["clusters"] == 0
    send.assert_not_called()
    assert all(len(group.indices) == 1 for group in cluster_texts(titles))


@pytest.mark.parametrize("mode", ["offline", "verifier-timeout", "verifier-declined"])
def test_only_verifier_approval_can_merge_numeric_disagreements(settings, db, make_event, mode):
    title = "星洲网关固件 X9 订阅价格"
    for source, price in [("tg_group", 20), ("coolapk", 30)]:
        make_event(source, title=title, summary=f"星洲网关固件 X9 的订阅价格为 {price} 元", points=())
    config = _config(settings, MAGPIE_API_KEY="test") if mode != "offline" else settings
    send = Mock(return_value=_answer(groups=[]))
    if mode == "verifier-timeout":
        send.side_effect = httpx.ReadTimeout("mock timeout")

    assert _consolidate(config, db, send=send)["merged_groups"] == 0
    assert send.call_count == int(mode != "offline")
    assert len(db.rows("SELECT memory_id FROM events WHERE status='active'")) == 2


def test_analysis_whitelists_participating_sources_and_keeps_paraphrases(settings, db, make_event):
    title = "Atlas gateway rollout"
    first_price = "Atlas gateway rollout pricing is 20 元"
    second_price = "Atlas gateway rollout pricing is 30 元"
    paraphrase = "The scheduler will retry"
    canonical, _ = make_event(channel="Firmware Desk", title=title, score=0.9, points=(),
                              summary=f"{first_price}. The scheduler resubmits failed jobs.")
    db.set_channel_tier("tg_group", "Firmware Desk", "high")
    make_event("coolapk", "测评频道", title=title, points=(),
               summary=f"{second_price}. The dispatcher can retry unsuccessful tasks.")
    model_label = " ＦＩＲＭＷＡＲＥ   desk "
    unknown = "Imaginary Desk"
    single = {"claim": first_price, "source": "Firmware Desk"}
    first_position = {"source": model_label, "stance": first_price}
    second_position = {"source": "酷安", "stance": second_price}
    invented_position = {"source": unknown, "stance": second_price}
    stance = {"label": "Retry after errors", "summary": paraphrase, "sources": ["Firmware Desk"]}
    send = Mock(return_value=_answer(groups=[{
        "event_ids": ["E1", "E2"], "title": title, "summary": f"{first_price}. {second_price}.",
        "verification": {
            "consensus": [paraphrase],
            "single_source": [{**single, "source": model_label}, {**single, "source": unknown}],
            "conflicts": [
                {"point": "Price", "positions": [first_position, second_position, invented_position]},
                {"point": "Alleged price conflict", "positions": [first_position, invented_position]},
            ],
        },
        "comparison": {"stances": [
            {**stance, "sources": [model_label, unknown]}, {**stance, "sources": [unknown]},
        ]},
    }]))

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["merged_groups"] == 1
    blocks = extract_consolidation_blocks(json.loads(_event(db, canonical)["meta_json"]))
    assert blocks["verification"] == {
        "consensus": [paraphrase], "single_source": [single],
        "conflicts": [{"point": "Price", "positions": [{**first_position, "source": "Firmware Desk"}, second_position]}],
    }
    assert blocks["comparison"] == {"stances": [stance], "platform_diffs": []}


@pytest.mark.parametrize("legacy", [False, True], ids=["same-id", "legacy-name"])
def test_channel_aliases_share_one_identity_in_analysis(settings, db, make_event, legacy):
    title = "Weekend rail service update"
    first = "Weekend rail service is suspended."
    second = "Weekend rail service remains open."
    canonical, primary = make_event(channel="rail-42", channel_name="Rail Desk", title=title, summary=first,
                                    score=0.9, points=())
    make_event(channel="rail-42", channel_name="Rail Desk", title=title, summary=second, points=())
    if legacy:
        db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (primary["memory_id"],))
    send = Mock(return_value=_answer(groups=[{
        "event_ids": ["E1", "E2"], "title": title, "summary": f"{first} {second}",
        "verification": {
            "single_source": [{"claim": second, "source": "rail-42"}],
            "conflicts": [{"point": "Weekend service", "positions": [
                {"source": "Rail Desk", "stance": first}, {"source": alias, "stance": second},
            ]} for alias in ("rail-42", "TG", "Telegram")],
        },
        "comparison": {"stances": [
            {"label": "Weekend service", "summary": second, "sources": ["Rail Desk", "rail-42", "TG", "Telegram"]},
        ]},
    }]))

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["merged_groups"] == 1

    blocks = extract_consolidation_blocks(json.loads(_event(db, canonical)["meta_json"]))
    assert blocks["verification"] == {
        "consensus": [], "single_source": [{"claim": second, "source": "Rail Desk"}], "conflicts": [],
    }
    assert blocks["comparison"] == {
        "stances": [{"label": "Weekend service", "summary": second, "sources": ["Rail Desk"]}],
        "platform_diffs": [],
    }


@pytest.mark.parametrize(("source", "supported_names", "unsupported_names"), [
    ("tg_group", ("TG", "Telegram 频道/群", "tg_group", "来自 Telegram 的讨论"), ("Reddit", "RedditGroup")),
    ("wechat_group", ("微信", "微信群", "微信群聊", "wechat_group", "来自微信群的讨论"),
     ("微信公众号", "wechat_mp", "来自微信公众号的文章")),
    ("wechat_mp", ("公众号", "微信公众号", "wechat_mp"), ("微信群", "微信群聊", "wechat_group")),
])
def test_platform_diffs_require_a_participating_platform(settings, db, make_event,
                                                       source, supported_names, unsupported_names):
    canonical, _ = make_event(source, "Rail Desk", score=0.9)
    make_event(source, "Transit Desk")
    supported = [
        {"platform": name, "focus": POINTS[0], "tone": "快讯"}
        for name in (*supported_names, "Rail Desk")
    ]
    unsupported = [{**supported[0], "platform": name} for name in unsupported_names]
    send = Mock(return_value=_answer(groups=[{
        "event_ids": ["E1", "E2"], "title": TITLE, "summary": SUMMARY,
        "comparison": {"platform_diffs": [*supported, *unsupported]},
    }]))

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["merged_groups"] == 1

    blocks = extract_consolidation_blocks(json.loads(_event(db, canonical)["meta_json"]))
    assert blocks["comparison"] == {"stances": [], "platform_diffs": supported}


def test_unsupported_analysis_items_do_not_block_grounded_merge(settings, db, make_event):
    canonical, _ = make_event(channel="维护频道", score=0.9)
    db.set_channel_tier("tg_group", "维护频道", "high")
    focus = "酷安实测关注弱网重连"
    absorbed, _ = make_event("coolapk", "酷安测评", summary=SUMMARY + focus + "。")
    single = {"claim": focus, "source": "酷安测评"}
    stance = {"label": "网络实测", "summary": focus, "sources": ["酷安测评"]}
    platform = {"platform": "酷安", "focus": focus, "tone": "测试体验"}
    unsupported_measurement = f"{POINTS[0]}后吞吐提升 45%"
    unsupported_video = f"{POINTS[0]} BV1234567890"
    unsupported_claim = "海王星轨道站部署人工重力模块"

    def send(body):
        events = json.loads(body["messages"][1]["content"])["events"]
        return _answer(groups=[{
            "event_ids": [event["id"] for event in events], "title": TITLE, "summary": SUMMARY,
            "key_points": POINTS,
            "verification": {
                "consensus": [POINTS[0], unsupported_measurement, unsupported_claim, {"claim": POINTS[1]}],
                "single_source": [single, {"claim": POINTS[1], "source": None}],
                "conflicts": [{"point": "吞吐表现", "positions": [
                    {"source": "维护频道", "stance": POINTS[0]},
                    {"source": "酷安测评", "stance": unsupported_measurement},
                ]}],
            },
            "comparison": {
                "stances": [{**stance, "sources": ["酷安测评", {}]}, {**stance, "summary": unsupported_claim}],
                "platform_diffs": [platform, {**platform, "focus": unsupported_video}],
            },
        }])

    result = _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)

    assert result == {"clusters": 1, "merged_groups": 1, "absorbed_events": 1}
    assert _event(db, absorbed)["merged_into"] == canonical
    merged = _event(db, canonical)
    assert (merged["title"], merged["summary"], json.loads(merged["key_points"])) == (TITLE, SUMMARY, list(POINTS))
    blocks = extract_consolidation_blocks(json.loads(merged["meta_json"]))
    assert blocks["verification"] == {"consensus": [POINTS[0]], "single_source": [single], "conflicts": []}
    assert blocks["comparison"] == {"stances": [stance], "platform_diffs": [platform]}


def test_remerge_clears_stale_analysis_blocks(settings, db, make_event):
    canonical, _ = make_event(channel="维护频道", score=0.9, meta={"consolidation": {"extension": "retained"}})
    db.set_channel_tier("tg_group", "维护频道", "high")
    first_absorbed, _ = make_event("coolapk")
    config = _config(settings, MAGPIE_API_KEY="test")
    group = {"event_ids": ["E1", "E2"], "title": TITLE, "summary": SUMMARY, "key_points": POINTS}
    send = Mock(side_effect=[
        _answer(groups=[{**group, "verification": {"consensus": [POINTS[0]]}, "comparison": {"stances": [
            {"label": "修复重点", "summary": POINTS[1], "sources": ["维护频道"]},
        ]}}]),
        _answer(groups=[{**group, "verification": {}}]),
    ])
    assert _consolidate(config, db, send=send)["merged_groups"] == 1
    old = json.loads(_event(db, canonical)["meta_json"])["consolidation"]
    assert old["verification"] and old["comparison"]

    second_absorbed, _ = make_event("tg_group")
    assert _consolidate(config, db, send=send)["merged_groups"] == 1

    current = json.loads(_event(db, canonical)["meta_json"])["consolidation"]
    assert "verification" not in current and "comparison" not in current
    assert current["extension"] == "retained"
    assert set(current["merged_event_ids"]) == {first_absorbed, second_absorbed}


@pytest.mark.parametrize("base", [0.0, 0.90, 0.97])
def test_corroboration_uses_original_score_and_caps_bonus_on_later_merges(settings, db, make_event, base):
    canonical, _ = make_event(channel="shared", score=base, highlighted=True, meta={"schema_version": 2})
    same_channel, _ = make_event(channel="shared", score=base)
    absorbed = {same_channel}
    for channel_count, source_count, bonus, source, channel in [
        (1, 1, 0.0, None, None),
        (2, 1, 0.0, "tg_group", "tg-extra"),
        (3, 2, 0.03, "coolapk", "shared"),
        (4, 3, 0.06, "wechat_mp", "fourth"),
        (5, 4, 0.06, "qq_group", "fifth"),
    ]:
        if source:
            absorbed.add(make_event(source, channel, score=base)[0])
        stale = db.rows("SELECT * FROM events")
        assert _consolidate(settings, db, events=stale)["absorbed_events"] == 1
        event = _event(db, canonical)
        stored_meta = json.loads(event["meta_json"])
        assert stored_meta["schema_version"] == 2
        meta = stored_meta["consolidation"]
        assert event["score"] == min(0.98, round(base + bonus, 4))
        assert meta["base_score"] == base and meta["corroboration_bonus"] == bonus
        assert meta["distinct_channels"] == channel_count and meta["distinct_sources"] == source_count
        assert set(meta["merged_event_ids"]) == absorbed
        assert _consolidate(settings, db, events=stale)["absorbed_events"] == 0
        assert _event(db, canonical) == event


def test_corroboration_tracks_new_links_and_explicit_score_updates(settings, db, make_event):
    canonical, _ = make_event(highlighted=True)
    make_event("coolapk", score=0.75)
    assert _consolidate(settings, db)["absorbed_events"] == 1

    _, third = make_event("tg_group")
    db.link_event_items(canonical, [third["memory_id"]])
    linked = _event(db, canonical)
    linked_meta = json.loads(linked["meta_json"])["consolidation"]
    assert linked["score"] == 0.83
    assert (linked_meta["base_score"], linked_meta["corroboration_bonus"]) == (0.80, 0.03)
    assert (linked_meta["distinct_channels"], linked_meta["distinct_sources"]) == (3, 2)
    db.link_event_items(canonical, [third["memory_id"]])
    assert _event(db, canonical) == linked

    _, fourth = make_event("wechat_mp")
    db.update_event(canonical, TITLE, SUMMARY, 0.90, [fourth], key_points=POINTS,
                    meta={"consolidation": {"review_model": "v2"}})
    updated = _event(db, canonical)
    updated_meta = json.loads(updated["meta_json"])["consolidation"]
    assert updated["score"] == 0.96
    assert (updated_meta["base_score"], updated_meta["corroboration_bonus"]) == (0.90, 0.06)
    assert (updated_meta["distinct_channels"], updated_meta["distinct_sources"]) == (4, 3)
    assert updated_meta["review_model"] == "v2" and updated_meta["perspectives"] == linked_meta["perspectives"]

    fifth, _ = make_event("tg_group", score=0.81)
    assert _consolidate(settings, db, events=[updated, _event(db, fifth)])["absorbed_events"] == 1
    assert _event(db, canonical)["score"] == 0.96

    db.update_event(canonical, TITLE, SUMMARY, 0.96, [], key_points=POINTS,
                    meta={"consolidation": {"base_score": 0.88}})
    overridden = _event(db, canonical)
    assert overridden["score"] == 0.94
    assert json.loads(overridden["meta_json"])["consolidation"]["base_score"] == 0.88


def test_highlights_are_split_before_verification_and_feedback_and_entities_move(settings, db, make_event):
    canonical, _ = make_event(channel="highlight-one", score=0.65, highlighted=True)
    protected_summary = SUMMARY + "另一位维护者同步了后续版本安排。"
    protected, _ = make_event(channel="highlight-two", score=0.89, summary=protected_summary, highlighted=True)
    original = _event(db, protected)
    assert _consolidate(settings, db)["absorbed_events"] == 0
    duplicate, _ = make_event("coolapk", "duplicate", score=0.95)
    feedback = [(canonical, "conflict", 1, "已有反馈", "2026-11-25T08:00:00+00:00"),
                (duplicate, "conflict", -1, "较新的重复反馈", "2026-11-26T08:00:00+00:00"),
                (duplicate, OWNER, 1, "吸收侧批注", "2026-11-26T09:00:00+00:00")]
    for event_id, actor, vote, note, stamp in feedback:
        db.execute("INSERT INTO feedbacks(memory_id,event_id,actor,vote,note,created_at) VALUES (?,?,?,?,?,?)",
                   (stable_id("feedback", event_id, actor), event_id, actor, vote, note, stamp))
    update_entities(db, ("共同实体",), SUMMARY, event_id=canonical)
    update_entities(db, ("共同实体", "吸收侧实体"), SUMMARY, event_id=duplicate)

    def send(body):
        events = json.loads(body["messages"][1]["content"])["events"]
        assert {event["channel_name"] for event in events} == {"highlight-one", "duplicate"}
        return _answer(groups=[{"event_ids": [event["id"] for event in events], "title": TITLE, "summary": SUMMARY}])

    assert _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=send)["absorbed_events"] == 1
    assert _event(db, protected) == original
    assert _event(db, duplicate)["merged_into"] == canonical
    unique_feedback_id = stable_id("feedback", duplicate, OWNER)
    assert db.rows("SELECT actor,event_id,vote,note FROM feedbacks WHERE status='active' ORDER BY actor") == [
        {"actor": "conflict", "event_id": canonical, "vote": 1, "note": "已有反馈"},
        {"actor": OWNER, "event_id": canonical, "vote": 1, "note": "吸收侧批注"},
    ]
    assert db.rows("SELECT event_id FROM event_entities") == [{"event_id": canonical}] * 2
    assert db.get_event_detail(canonical, OWNER)["note"] == "吸收侧批注"
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": OWNER, "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        posted = client.post("/api/feedback", json={"event_id": canonical, "vote": -1, "note": "补充批注"})
        assert posted.json() == {"memory_id": unique_feedback_id, "vote": -1}
        assert client.post("/api/feedback", json={"event_id": duplicate, "vote": 1}).status_code == 404


@pytest.mark.parametrize("mode", ["offline", "transport", "ungrounded"])
def test_only_unavailable_verifier_uses_conservative_fallback(settings, db, make_event, mode):
    canonical, _ = make_event(channel="high-tg", score=0.87)
    db.set_channel_tier("tg_group", "high-tg", "high")
    duplicate, _ = make_event("coolapk")
    unrelated, _ = make_event("coolapk", title="Hysteria v2.6.1 网关测速记录",
                              summary="Hysteria v2.6.1 的安卓网关测速，记录不同设备的丢包表现。", points=())
    config = settings if mode == "offline" else _config(settings, MAGPIE_API_KEY="test")

    def fail(body):
        if mode == "transport":
            raise httpx.ReadTimeout("mock timeout")
        events = json.loads(body["messages"][1]["content"])["events"]
        return _answer(groups=[{
            "event_ids": [event["id"] for event in events], "title": TITLE,
            "summary": SUMMARY + "\n全站带宽达到 150 Gbps。",
        }])

    send = Mock(side_effect=fail)
    embedder = Mock(embed=Mock(return_value=[[1, 1]] * 3))
    should_merge = mode != "ungrounded"
    assert _consolidate(config, db, send=send, embedder=embedder)["absorbed_events"] == int(should_merge)
    assert send.call_count == (mode != "offline")
    assert _event(db, canonical)["summary"] == SUMMARY
    assert _event(db, duplicate)["merged_into"] == (canonical if should_merge else None)
    assert _event(db, unrelated)["status"] == "active"


def test_vector_fallback_merges_eight_paraphrased_reports(settings, db, make_event, caplog):
    canonical, _ = make_event(score=0.91)
    title = "Hysteria v2.6.1 反向代理连接中断已修正"
    summary = "新版 Hysteria v2.6.1 恢复反向代理链路稳定性，处理握手等待过长的问题。"
    reports = [make_event(title=title, summary=summary, points=())[0] for _ in range(7)]

    def send(body):
        events = json.loads(body["messages"][1]["content"])["events"]
        assert len(events) == 8
        return {"finish_reason": "stop", "message": {"content": '{"groups":['}}

    verify = Mock(side_effect=send)
    embedder = Mock(embed=Mock(side_effect=lambda texts: [[1, 0]] * len(texts)))
    result = _consolidate(_config(settings, MAGPIE_API_KEY="test"), db, send=verify, embedder=embedder)

    assert result == {"clusters": 1, "merged_groups": 1, "absorbed_events": 7}
    verify.assert_called_once()
    assert "JSONDecodeError" in caplog.text
    assert _event(db, canonical)["summary"] == SUMMARY
    assert all(_event(db, report)["merged_into"] == canonical for report in reports)


def test_large_duplicate_cluster_finishes_in_one_run(settings, db, make_event):
    copies = [make_event()[0] for _ in range(19)]
    assert _consolidate(settings, db)["absorbed_events"] == len(copies) - 1
    before = db.rows("SELECT * FROM events")
    assert _consolidate(settings, db, events=before)["absorbed_events"] == 0
    assert db.rows("SELECT * FROM events") == before


def test_existing_database_migrates_columns_foreign_key_and_source_profiles(tmp_path):
    database = Database(tmp_path / "legacy.sqlite")
    with sqlite3.connect(database.path) as conn:
        conn.execute("""CREATE TABLE events (
            memory_id TEXT PRIMARY KEY, title TEXT NOT NULL, summary TEXT NOT NULL, score REAL NOT NULL,
            sources TEXT NOT NULL, created_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active'
        )""")
        conn.execute("INSERT INTO events VALUES ('legacy','旧标题','旧摘要',0.5,'[]',?,'active')", (now(),))
    database.initialize()
    database.initialize()

    legacy = _event(database, "legacy")
    assert legacy["key_points"] == "[]" and legacy["meta_json"] == "{}" and legacy["merged_into"] is None
    assert "events_merged_into" in {row["name"] for row in database.rows("PRAGMA index_list(events)")}
    [foreign_key] = database.rows("PRAGMA foreign_key_list(events)")
    assert (foreign_key["from"], foreign_key["table"], foreign_key["on_delete"]) == ("merged_into", "events", "SET NULL")
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        database.execute("UPDATE events SET merged_into='missing' WHERE memory_id='legacy'")
    database.execute("INSERT INTO source_profiles(source,channel_id,channel_name,updated_at) VALUES (?,?,?,?)",
                     ("tg_group", "001", "频道", now()))
    [profile] = database.rows("SELECT * FROM source_profiles")
    assert profile["tags_json"] == "[]" and profile["spectrum_json"] == "{}" and profile["source_kind"] == "auto"
    assert database.rows("PRAGMA foreign_key_check") == []


def test_merge_preserves_legacy_source_snapshots_without_item_links(db):
    primary = {"source": "tg_group", "channel_name": "旧频道", "url": "https://example.test/legacy"}
    secondary = {"source": "coolapk", "channel_name": "归档频道", "url": "https://example.test/archive"}
    for event_id, sources in [("canonical", [primary]), ("absorbed", [secondary, primary])]:
        db.execute("INSERT INTO events(memory_id,title,summary,score,sources,created_at) VALUES (?,?,?,?,?,?)",
                   (event_id, TITLE, SUMMARY, 0.8, json.dumps(sources), now()))

    assert db.merge_events("canonical", ["absorbed"], title=TITLE, summary=SUMMARY, score=0.82)

    assert json.loads(_event(db, "canonical")["sources"]) == [primary, secondary]
    assert json.loads(_event(db, "absorbed")["sources"]) == [secondary, primary]


@pytest.mark.parametrize("has_matching_raw", [False, True])
def test_event_sources_preserves_distinct_channel_ids_for_matching_snapshot_fields(has_matching_raw):
    saved = {"source": "tg_group", "channel_id": "rail-old", "channel_name": "Rail Desk", "author": None,
             "timestamp": "2026-11-30T08:00:00+00:00", "url": "https://example.test/rail"}
    items = [{**saved, "memory_id": "new-item", "channel_id": "rail-new"}]
    if has_matching_raw:
        items.append({**saved, "memory_id": "old-item"})

    sources = event_sources([saved], items)

    assert [(source["channel_id"], source.get("item_id")) for source in sources] == [
        ("rail-old", "old-item" if has_matching_raw else None), ("rail-new", "new-item"),
    ]


def test_metadata_extensions_survive_merging_digest_snapshots_and_detail(settings, db, make_event):
    canonical_meta = {
        "schema_version": 2,
        "classification": {"topics": ["网络"], "future": {"group": ["release"]}},
        "spectrum": {"axes": {"editorial": {"score": 0.2, "future": "value"}}},
        "vendor_extension": {"flags": {"manual": True}},
    }
    absorbed_meta = {
        "classification": {"flags": ["test"]},
        "spectrum": {"axes": {"language": "zh"}},
        "vendor_extension": {"flags": {"secondary": True}},
    }
    canonical, primary = make_event(channel="high-tg", score=0.84, meta=canonical_meta)
    db.set_channel_tier("tg_group", "high-tg", "high")
    absorbed, _ = make_event("coolapk", meta=absorbed_meta)
    patch = {"spectrum": {"axes": {"editorial": {"confidence": 0.7}}}}
    expected = {
        "schema_version": 2,
        "classification": {"topics": ["网络"], "future": {"group": ["release"]}, "flags": ["test"]},
        "spectrum": {"axes": {"language": "zh", "editorial": {"score": 0.2, "future": "value", "confidence": 0.7}}},
        "vendor_extension": {"flags": {"manual": True, "secondary": True}},
    }
    assert _consolidate(settings, db)["absorbed_events"] == 1
    db.add_event(TITLE, SUMMARY, 0.84, [primary], POINTS, meta=patch)
    stored = _event(db, canonical)
    meta = json.loads(stored["meta_json"])
    assert {key: meta[key] for key in expected} == expected
    hydrated = digest.hydrate_report_event(stored, [])
    assert hydrated["source_summary"]["spectrum"] == expected["spectrum"]
    assert hydrated["classification"] == expected["classification"] and hydrated["meta"] == meta
    assert hydrated["source_summary"]["merged_count"] == 1

    snapshot_overlay = {"vendor_extension": {"snapshot": {"future": ["kept"]}}}
    snapshot = {**hydrated, "meta": snapshot_overlay, "source_summary": {**hydrated["source_summary"], "extra_axis": 5}}
    legacy = {"memory_id": "old-snapshot", "title": "旧条目", "summary": "历史快照。",
              "sources": [{"source": "tg_group", "channel_name": name} for name in ("旧频道 A", "旧频道 B")]}
    snapshot_only = {
        "memory_id": "future-snapshot", "classification": ["future-format"], "meta": {"snapshot_only": True},
        "source_summary": {"channel_count": 3, "platform_count": 2, "platforms": ["manual", "coolapk"],
                           "spectrum": ["future-spectrum"], "extra_axis": {"value": 5}},
    }
    db.execute("INSERT INTO reports VALUES (?,?,?,?,?)", (
        "snapshot-report", "2026-11-28", "am", now(), json.dumps({"events": [snapshot, legacy, snapshot_only]}),
    ))
    with TestClient(create_app(settings), base_url="https://radar.test", headers={
        "Tailscale-User-Login": OWNER, "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN"),
    }) as client:
        [report] = client.get("/api/reports/latest").json()
        updated, old, future = report["content"]["events"]
        assert updated["meta"] == deep_merge_meta(meta, snapshot_overlay)
        assert updated["classification"] == expected["classification"]
        assert updated["source_summary"] == snapshot["source_summary"]
        assert old["source_summary"] == {"channel_count": 2, "platform_count": 1, "platforms": ["tg_group"],
                                         "merged_count": 0, "corroboration_bonus": 0.0, "spectrum": None}
        assert old["meta"] == {} and old["classification"] is None
        assert future["classification"] == snapshot_only["classification"] and future["meta"] == snapshot_only["meta"]
        assert all(future["source_summary"][key] == value for key, value in snapshot_only["source_summary"].items())
        detail = client.get(f"/api/events/{canonical}").json()
        assert detail["meta"] == json.loads(detail["meta_json"]) == meta
        assert {view["event_id"] for view in detail["perspectives"]} == {canonical, absorbed}
        assert client.get(f"/api/events/{absorbed}").status_code == 404


def test_merge_rolls_back_and_reanalysis_cannot_rewrite_absorbed_rows(settings, db, make_event):
    canonical, prim = make_event(channel="high-tg", score=0.9)
    db.set_channel_tier("tg_group", "high-tg", "high")
    absorbed, secondary = make_event("coolapk")
    original = _event(db, absorbed)
    before = db.rows("SELECT * FROM event_items")
    db.execute("""CREATE TRIGGER reject_test_merge BEFORE UPDATE OF status ON events
                  WHEN NEW.status='merged' BEGIN SELECT RAISE(ABORT, 'test rollback'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="test rollback"):
        _consolidate(settings, db)
    assert db.rows("SELECT * FROM event_items") == before
    assert _event(db, absorbed) == original and _event(db, canonical)["score"] == 0.9
    db.execute("DROP TRIGGER reject_test_merge")
    assert _consolidate(settings, db)["absorbed_events"] == 1

    archive = _event(db, absorbed)
    assert db.add_event("冲突写入", "无效正文", 0.99, [secondary], meta={"replace": True}) == canonical
    db.update_event(absorbed, "重新分析", "无效正文", 0.5, [secondary])
    db.link_event_items(absorbed, [secondary["memory_id"]])
    assert _event(db, absorbed) == archive and absorbed not in db.event_items([absorbed])

    db.execute("INSERT INTO event_items(event_id,item_id) VALUES (?,?)", (absorbed, secondary["memory_id"]))
    [(_, items, group_id)] = list(digest._recent_analysis_groups(db, [prim, secondary]))
    assert group_id == canonical and {row["memory_id"] for row in items} == {prim["memory_id"], secondary["memory_id"]}


def test_detail_keeps_the_items_from_the_same_snapshot_during_merge(db, make_event, monkeypatch):
    canonical, _ = make_event()
    absorbed, raw = make_event("coolapk")
    media_id = db.register_media("https://example.test/original.png", "coolapk", caption="合并前配图")
    db.execute("UPDATE raw_items SET media_json=? WHERE memory_id=?", (json.dumps([{"media_id": media_id}]),
                                                                        raw["memory_id"]))
    writer = Database(db.path)
    original_connect = db.connect
    merged = []

    def commit_before_loading_items(sql):
        if "FROM event_items ei JOIN raw_items" in sql and not merged:
            with writer.transaction():
                did_merge = writer.merge_events(canonical, [absorbed], title=TITLE, summary=SUMMARY, score=0.82)
                writer.execute("UPDATE media_assets SET caption=? WHERE media_id=?", ("合并后配图", media_id))
            merged.append(did_merge)

    @contextmanager
    def connect():
        with original_connect() as connection:
            connection.set_trace_callback(commit_before_loading_items)
            yield connection

    monkeypatch.setattr(db, "connect", connect)
    detail = db.get_event_detail(absorbed, OWNER)

    assert merged == [True]
    assert detail["status"] == "active"
    [item] = detail["items"]
    assert item["memory_id"] == raw["memory_id"] and item["images"][0]["caption"] == "合并前配图"
    assert db.get_event_detail(absorbed, OWNER) is None
    [item] = [row for row in db.get_event_detail(canonical, OWNER)["items"] if row["memory_id"] == raw["memory_id"]]
    assert item["images"][0]["caption"] == "合并后配图"


def test_reanalyze_recent_uses_full_absorbed_evidence_beyond_36_hours(settings, db, make_event, monkeypatch):
    moment = datetime.now(timezone.utc)
    title = "星洲网关固件维护记录"
    rumour = "内测群传闻固件已回滚加密模块。"
    correction = "维护者澄清固件未回滚加密模块。"
    canonical, recent = make_event(title=title, summary=rumour, points=())
    absorbed, older = make_event("coolapk", title=title, summary=correction, points=())
    highlighted, pinned = make_event("qq_group", title=title, summary="复测记录已归档。", highlighted=True, points=())
    for row, hours in [(older, 37), (pinned, 38)]:
        db.execute("UPDATE raw_items SET timestamp=? WHERE memory_id=?",
                   ((moment - timedelta(hours=hours)).isoformat(), row["memory_id"]))
    db.execute("UPDATE raw_items SET content=? WHERE memory_id=?", ("补充记录" * 1600 + correction, older["memory_id"]))
    assert db.merge_events(canonical, [absorbed, highlighted], title=title, summary=rumour + correction, score=0.84)

    def analyze_batch(_analyzer, groups, _reference):
        [evidence] = groups
        assert [item["memory_id"] for item in evidence] == [pinned["memory_id"], recent["memory_id"], older["memory_id"]]
        assert evidence[-1]["content"].endswith(correction)
        return [Analysis(title, rumour + correction, 0.85)]

    monkeypatch.setattr(digest.Analyzer, "analyze_batch", analyze_batch)
    digest._digest(settings, db, moment, "am", reanalyze_recent=True)

    assert _event(db, canonical)["summary"] == rumour + correction
    [saved] = db.rows("SELECT content FROM reports")
    [event] = json.loads(saved["content"])["events"]
    assert event["summary"] == rumour + correction and len(event["sources"]) == 3


def test_reanalyze_recent_reserves_model_input_for_a_37_hour_old_correction(settings, db, make_event, monkeypatch):
    moment = datetime.now(timezone.utc)
    title = "星洲网关固件维护记录"
    rumour = "内测群传闻固件已回滚加密模块。"
    correction = "维护者澄清固件未回滚加密模块。"
    canonical, recent = make_event(title=title, summary=rumour, points=())
    absorbed, older = make_event("coolapk", title=title, summary=correction, points=())
    long_original = (f"{title}\n{rumour}\n" + "跟进记录" * 4750)[:19_000]
    db.execute("UPDATE raw_items SET content=? WHERE memory_id=?", (long_original, recent["memory_id"]))
    db.execute("UPDATE raw_items SET timestamp=? WHERE memory_id=?",
               ((moment - timedelta(hours=37)).isoformat(), older["memory_id"]))
    assert db.merge_events(canonical, [absorbed], title=title, summary=rumour, score=0.84)
    seen = []

    def send(_analyzer, body):
        system, user = body["messages"]
        if system["content"] == REPORT_SYSTEM:
            return _answer(highlights=[], by_source=[])
        items = json.loads(user["content"])["items"]
        seen.append(items)
        assert len(items) <= 18_000 and items.index(rumour) < items.index(correction)
        return _answer(title=title, summary=rumour + correction, score=0.91)

    monkeypatch.setattr(digest.Analyzer, "_send", send)
    monkeypatch.setattr(digest, "notify", lambda *_: None)
    digest._digest(_config(settings, MAGPIE_API_KEY="test"), db, moment, "am", reanalyze_recent=True)

    assert len(seen) == 1
    assert _event(db, canonical)["summary"] == rumour + correction
    [saved] = db.rows("SELECT content FROM reports")
    [event] = json.loads(saved["content"])["events"]
    assert event["summary"] == rumour + correction and len(event["sources"]) == 2


def _topic(channel, item_id, title=TITLE, summary=SUMMARY, score=0.7):
    return ChatTopic("tg_group", channel, channel, Analysis(title, summary, score), (item_id,))


@pytest.mark.parametrize(("override", "effort"), [(None, "low"), ("true", "high")])
def test_reduce_packs_clusters_into_parallel_batches_with_explicit_thinking(settings, override, effort):
    values = {"CHAT_REDUCE_BATCH_SIZE": "2", "LLM_ANALYZE_CONCURRENCY": "2", "LLM_THINKING_ENABLED": "true"}
    if override is not None:
        values["CHAT_REDUCE_THINKING_ENABLED"] = override
    config = _config(settings, **values)
    topics = [
        _topic("one", "a"), _topic("three", "other-a", "月球车完成低温测试", "月球车在低温环境运行两小时。", 0.94),
        _topic("four", "other-b", "市政中心公布公交方案", "市政中心公布公交线路调整时间。", 0.49),
        _topic("two", "b"), _topic("five", "other-c", "台风移动路径更新", "气象机构更新台风移动路径。", 0.92),
    ]
    simultaneous = Barrier(2, timeout=5)
    requests = []

    def send(body):
        assert body["reasoning_effort"] == effort and body["messages"][0]["content"] == CHAT_REDUCE_SYSTEM
        candidates = json.loads(body["messages"][1]["content"])["topics"]
        requests.append(candidates)
        if len(candidates) == 2:
            simultaneous.wait()
        by_title = {}
        for row in candidates:
            event = by_title.setdefault(row["title"], {**row, "topic_ids": []})
            event["topic_ids"].append(row["id"])
        return _answer(events=list(by_title.values()))

    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), send)
    events, note = reduce_chat_topics(analyzer, topics, "", scanned_channels=5, telegram_channels=5)

    assert sorted(map(len, requests)) == [1, 2, 2]
    assert any({row["channel_id"] for row in request} == {"one", "two"} for request in requests)
    assert [row.item_ids for row in events] == [("other-a",), ("other-c",), ("a", "b"), ("other-b",)]
    assert note == "已扫描 5 个 Telegram 来源、提炼 4 项高价值话题"


def test_map_fallback_deduplicates_distinct_items_and_protects_shared_item_topics():
    topics = [
        _topic("one", "a", score=0.72), _topic("one", "b", score=0.8), _topic("two", "c", score=0.7),
        _topic("three", "shared", "固件性能数据", "固件性能数据记录了吞吐变化。", 0.67),
        _topic("three", "shared", "固件兼容性数据", "固件兼容性数据列出通过测试的设备。", 0.45),
        _topic("four", "low", score=0.44),
    ]

    best, performance, compatibility = _map_fallback(topics)

    assert best.analysis.score == 0.8 and best.item_ids == ("b", "a", "c")
    assert performance.item_ids == compatibility.item_ids == ("shared",)
    assert [performance.analysis.title, compatibility.analysis.title] == ["固件性能数据", "固件兼容性数据"]


def test_map_fallback_keeps_partial_item_overlap():
    summary = "星洲网关固件更新支持离线部署，开放下载包与加密模块升级说明。"
    first = _topic("one", "shared", "星洲网关固件 X9 正式版开放下载", summary, 0.9)
    second = replace(_topic("one", "shared", "星洲网关固件 X9 测试版开放下载", summary),
                     item_ids=("shared", "extra"))
    unguarded = cluster_texts([f"{topic.analysis.title}\n{summary}" for topic in (first, second)], lex_threshold=0.72)
    assert [group.indices for group in unguarded] == [(0, 1)]
    assert [event.item_ids for event in _map_fallback([first, second])] == [("shared",), ("shared", "extra")]


@pytest.mark.parametrize("include_grounded", [True, False])
def test_reduce_preserves_missed_and_rejected_high_scores_without_reviving_drops(settings, db, monkeypatch,
                                                                                  include_grounded):
    moment = datetime.now(timezone.utc)
    config = _config(settings, MAGPIE_API_KEY="test", CHAT_REDUCE_BATCH_SIZE="4")
    rows = [
        ("grounded", "月球车完成低温测试", 0.90),
        ("missed", "市政中心公布公交线路调整", 0.90),
        ("rejected", "气象台公布台风路径预报", 0.90),
        ("dropped", "动物园公布开放日安排", 0.90),
        ("other", "博物馆公布展览策划名单", 0.90),
        ("low_score", "环保小组举办回收活动", 0.44),
    ]
    item_ids = db.ingest([(IngestItem.model_validate({
        "source": "tg_group", "channel_id": channel, "channel_name": channel, "message_id": channel,
        "timestamp": moment - timedelta(minutes=1), "content": title,
    }), "") for channel, title, _ in rows])
    topics = [_topic(channel, item_id, title, f"今早{title}。", score)
              for (channel, title, score), item_id in zip(rows, item_ids, strict=True)]
    mapped = MapResult(topics, set(item_ids), {(topic.source, topic.channel_id) for topic in topics})
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_args: mapped)

    def send(body):
        batch = json.loads(body["messages"][1]["content"])["topics"]
        events, dropped = [], []
        for row in batch:
            channel = row["channel_id"]
            if channel == "other" or (include_grounded and channel == "grounded"):
                events.append({**row, "topic_ids": [row["id"]]})
            elif channel == "rejected":
                events.append({**row, "topic_ids": [row["id"]], "summary": row["summary"] + "\n降水增加 99%。"})
            elif channel == "dropped":
                dropped.append(row["id"])
        return _answer(events=events, dropped_topic_ids=[*dropped, "unknown", 1])

    send = Mock(side_effect=send)
    analyzer = Analyzer(config, Mock(retrieve=Mock(return_value=[])), send)
    digest._analyze_pending(config, db, analyzer, "", moment, reanalyze_recent=False)

    assert send.call_count == 2
    reviewed = {row["item_id"]: row["disposition"] for row in db.rows("SELECT * FROM reviewed_items")}
    dispositions = {channel: reviewed[item_id] for (channel, _, _), item_id in zip(rows, item_ids, strict=True)}
    assert dispositions == {"grounded": "event", "missed": "event", "rejected": "event", "dropped": "filtered",
                            "other": "event", "low_score": "filtered"}


def test_reduce_batches_cluster_8000_topics_without_dense_allocations(settings, monkeypatch):
    def dense_allocation(*_args, **_kwargs):
        pytest.fail("Large topic clustering must use sparse lexical neighbors")

    monkeypatch.setattr(consolidate, "_embed_similarity", dense_allocation)
    for constructor in ("zeros", "ones", "eye"):
        monkeypatch.setattr(consolidate.np, constructor, dense_allocation)
    topics = []
    for index in range(8000):
        terms = [f"term{index:x}_{offset:x}" for offset in range(60)]
        topic = _topic(str(index), str(index), "commonword " + " ".join(terms[:10]), " ".join(terms[10:30]))
        topics.append(replace(topic, analysis=replace(topic.analysis, key_points=(" ".join(terms[30:]),))))
    topics[0] = _topic("first", "0")
    topics[-1] = _topic("last", "7999", summary=SUMMARY + "维护者已确认。")

    batches = _reduce_batches(topics, _config(settings, MEMORY_VECTOR_ENABLED="true"), 40)

    assert len(batches) == 200 and all(len(batch) == 40 for batch in batches)
    assert {topic.item_ids for batch in batches for topic in batch} == {topic.item_ids for topic in topics}
    first_batch = next(batch for batch in batches if topics[0] in batch)
    assert topics[-1] in first_batch


def test_analysis_material_keeps_full_article_when_short_reposts_fit():
    long_article = "导语：" + ("事实细节记录。" * 1100) + "末尾关键更正。"
    rows = [
        {"source": "wechat_mp", "channel_name": "长文号", "timestamp": "2026-11-28T08:00:00", "content": long_article},
        *[
            {"source": "tg_group", "channel_name": f"频道{i}", "timestamp": "2026-11-28T08:01:00",
             "content": f"短转载确认情况第 {i} 条。"}
            for i in range(8)
        ],
    ]
    text, evidence, _ = _analysis_material(rows)
    assert len(text) < 18_000 and "末尾关键更正。" in text and "末尾关键更正。" in evidence


def test_remerge_clears_conflict_after_excluding_a_blacklisted_channel(settings, db, make_event):
    allowed_summary = "允许频道原文。"
    blocked_summary = "已拉黑频道敏感正文。"
    canonical, allowed = make_event("tg_group", "allowed-ch", summary=allowed_summary, score=0.85, points=())
    absorbed, blocked = make_event("coolapk", "blocked-ch", summary=blocked_summary, points=())
    meta = {
        "story_link": {"topic_title": "旧专题"},
        "consolidation": {
            "base_score": 0.85,
            "verification": {"conflicts": [{"point": "争议内容", "positions": [
                {"source": "allowed-ch", "stance": allowed_summary},
                {"source": "blocked-ch", "stance": blocked_summary},
            ]}]},
            "perspectives": [{"source": "coolapk", "channel_id": "blocked-ch", "summary": blocked_summary,
                              "item_ids": [blocked["memory_id"]]}],
        },
        "extension": {"retained": True},
    }
    assert db.merge_events(canonical, [absorbed], title=TITLE, summary="合并摘要。", score=0.87, meta_patch=meta)
    db.blacklist_channel("coolapk", "blocked-ch", "屏蔽频道")

    [(evidence, members, group_id)] = list(digest._recent_analysis_groups(db, [allowed]))
    assert group_id == canonical
    assert [row["memory_id"] for row in evidence] == [allowed["memory_id"]]
    assert {row["memory_id"] for row in members} == {allowed["memory_id"], blocked["memory_id"]}

    analyzer = Mock()
    analyzer.analyze_batch.return_value = [Analysis(TITLE, allowed_summary, 0.85)]
    assert digest._reanalyze_groups(db, analyzer, "", [(evidence, members, group_id)]) == [canonical]
    duplicate, repeated = make_event("tg_group", "allowed-ch", summary=allowed_summary, points=())

    assert _consolidate(settings, db)["absorbed_events"] == 1

    assert _event(db, duplicate)["merged_into"] == canonical
    detail = db.get_event_detail(canonical, OWNER)
    assert detail["summary"] == allowed_summary and detail["score"] == 0.85
    assert detail["meta"]["extension"] == meta["extension"] and detail["story_link"] == meta["story_link"]
    assert detail["verification"] is None
    assert {view["channel_id"] for view in detail["perspectives"]} == {"allowed-ch"}
    assert {item["memory_id"] for item in detail["items"]} == {allowed["memory_id"], repeated["memory_id"]}


def test_mp_upgrade_keeps_cross_source_evidence_and_disambiguates_shared_shortlinks(settings, db, make_event):
    short = "https://mp.weixin.qq.com/s/shared"
    long_base = "https://mp.weixin.qq.com/s?__biz=pub1&mid=900&idx="
    moment = datetime.now(timezone.utc)

    def mp_raw(msg_id, content, url, offset_hours=1):
        row = IngestItem.model_validate({
            "source": "wechat_mp", "channel_id": "mp-1", "channel_name": "测试号", "message_id": msg_id,
            "timestamp": moment - timedelta(hours=offset_hours), "content": content, "url": url,
        })
        [mid] = db.ingest([(row, "")])
        return db.rows("SELECT * FROM raw_items WHERE memory_id=?", (mid,))[0]

    # Part A: MP full-text upgrade preserves already-merged non-blacklisted TG evidence
    short_a1 = mp_raw("s1a", "星洲网关新规快讯\n短报摘要。", short, 3)
    short_a2 = mp_raw("s1b", "星洲网关新规快讯\n短报摘要。", long_base + "1", 3)
    mp_event = db.add_event("星洲网关新规快讯", "短报摘要。", 0.8, [short_a1, short_a2])
    tg_event, tg_raw = make_event("tg_group", "tg-corr", title="星洲网关新规快讯", summary="TG 更正：延迟执行。", points=())
    blocked_event, blocked_raw = make_event("coolapk", "bad-ch", title="星洲网关新规快讯", summary="黑名单内容。", points=())
    db.blacklist_channel("coolapk", "bad-ch")
    assert db.merge_events(mp_event, [tg_event, blocked_event], title="星洲网关新规快讯", summary="短报+更正。", score=0.82)

    # Part B: Second historical article sharing the same shortlink with a distinct idx & title
    short_b1 = mp_raw("s2a", "第二篇独立硬件评测\n" + ("正文" * 200), short, 2)
    short_b2 = mp_raw("s2b", "第二篇独立硬件评测\n原文", long_base + "2", 2)
    second_event = db.add_event("第二篇独立硬件评测", "第二篇摘要。", 0.75, [short_b1, short_b2])

    since = (moment - timedelta(days=1)).isoformat()
    full_1 = mp_raw("full-1", "星洲网关新规快讯\n" + ("详细条款解析。" * 160), long_base + "1", 0)
    match_2 = mp_raw("match-2", "第二篇独立硬件评测\n短转载补充。", short, 0)
    new_groups, upgrades = digest._prepare_wechat_mp(db, [full_1, match_2], since)
    assert new_groups == [] and len(upgrades) == 1 and upgrades[0].event_id == mp_event
    evidence_ids = {row["memory_id"] for row in upgrades[0].evidence}
    assert {full_1["memory_id"], short_a1["memory_id"], tg_raw["memory_id"]}.issubset(evidence_ids)
    assert blocked_raw["memory_id"] not in evidence_ids
    assert match_2["memory_id"] in {row["memory_id"] for row in db.event_items([second_event])[second_event]}

    # Ambiguous shortlink with no matching historical title stays as a new group instead of mis-attaching
    ambig = mp_raw("ambig", "完全不同的第三篇文章\n仅带共享短链。", short, 0)
    ambig_groups, ambig_upgrades = digest._prepare_wechat_mp(db, [ambig], since)
    assert ambig_upgrades == []
    assert [row["memory_id"] for group in ambig_groups for row in group] == [ambig["memory_id"]]


def test_chat_fallback_perspectives_preserve_channel_claims_across_consolidation(settings, db, monkeypatch, make_event):
    moment = datetime.now(timezone.utc)
    rows = [
        ("ch-a", "星洲网关新版本发布计划", "频道 A 称星洲网关新版本已经暂停上线。", 0.85),
        ("ch-b", "星洲网关新版本发布计划", "频道 B 称星洲网关新版本没有暂停上线，按期推送。", 0.72),
    ]
    item_ids = db.ingest([(IngestItem.model_validate({
        "source": "tg_group", "channel_id": ch, "channel_name": ch, "message_id": ch,
        "timestamp": moment - timedelta(minutes=2), "content": body, "url": f"https://t.me/{ch}/1",
    }), "") for ch, _, body, _ in rows])
    topics = [_topic(ch, mid, title, body, score) for (ch, title, body, score), mid in zip(rows, item_ids, strict=True)]
    mapped = MapResult(topics, set(item_ids), {(t.source, t.channel_id) for t in topics})
    monkeypatch.setattr(digest, "map_chat_batches", lambda *_args: mapped)

    def timeout_reduce(body):
        raise httpx.ReadTimeout("mock timeout")

    analyzer = Analyzer(_config(settings, MAGPIE_API_KEY="test"), Mock(retrieve=Mock(return_value=[])), timeout_reduce)
    digest._analyze_pending(_config(settings, MAGPIE_API_KEY="test"), db, analyzer, "", moment, reanalyze_recent=False)
    [chat_event] = db.rows("SELECT * FROM events WHERE status='active'")

    extra, _ = make_event("coolapk", "cool-ch", title="星洲网关新版本发布计划",
                          summary="酷安讨论星洲网关新版本已经暂停上线。", points=(), score=0.6)
    assert _consolidate(settings, db)["absorbed_events"] == 1
    perspectives = {entry["channel_name"]: entry["summary"] for entry in db.get_event_detail(extra, OWNER)["perspectives"]}
    assert perspectives == {
        "ch-a": "频道 A 称星洲网关新版本已经暂停上线。",
        "ch-b": "频道 B 称星洲网关新版本没有暂停上线，按期推送。",
        "cool-ch": "酷安讨论星洲网关新版本已经暂停上线。",
    }


def test_consolidate_allows_distinct_mp_publishers_but_blocks_same_push_indexes(settings, db, make_event):
    long_a = "https://mp.weixin.qq.com/s?__biz=pubA&mid=100&idx=1"
    long_b = "https://mp.weixin.qq.com/s?__biz=pubB&mid=200&idx=1"
    ev_a, raw_a = make_event("wechat_mp", "公众号A", score=0.85)
    ev_b, raw_b = make_event("wechat_mp", "公众号B", score=0.80)
    db.execute("UPDATE raw_items SET url=? WHERE memory_id=?", (long_a, raw_a["memory_id"]))
    db.execute("UPDATE raw_items SET url=? WHERE memory_id=?", (long_b, raw_b["memory_id"]))
    assert _consolidate(settings, db)["absorbed_events"] == 1
    assert _event(db, ev_b)["merged_into"] == ev_a


def test_sparse_mode_computes_full_cosine_and_highlight_pair_sims(monkeypatch):
    monkeypatch.setattr(consolidate, "_DENSE_CLUSTER_LIMIT", 4)
    high_df = " ".join(f"通用高频词{i}" for i in range(6))
    texts = [
        f"网关专有词 甲方核心A {high_df}",
        f"无关新闻{0} 独特词A {high_df}",
        f"网关专有词 乙方补充B {high_df}",
        *[f"背景文档第{i}篇 其它话题{i} {high_df}" for i in range(22)],
    ]
    clusters, pair_sims, vecs = consolidate._cluster_items(texts, max_cluster_size=25)
    assert vecs is None
    grouped = [g.indices for g in clusters if len(g.indices) >= 2]
    assert grouped == [(0, 2)]
    assert (0, 2) in pair_sims and pair_sims[(0, 2)] > 0.5


def test_sparse_mode_finds_entity_matches_without_indexed_lexical_terms(monkeypatch):
    monkeypatch.setattr(consolidate, "_DENSE_CLUSTER_LIMIT", 4)
    texts = [f"breaking daily digest headlines morning edition topic{suffix} detail{suffix}"
             for suffix in "abcdefghijklmnopqrstuvwxy"]
    entity_sets = [frozenset({"specific-1", "specific-2"}) if idx in (0, 24) else frozenset() for idx in range(25)]

    clusters = cluster_texts(texts, entity_sets=entity_sets)

    assert [group.indices for group in clusters if len(group.indices) > 1] == [(0, 24)]


def test_legacy_sources_without_channel_id_consistent_counts_and_perspectives(settings, db):
    primary = {"source": "tg_group", "channel_id": "", "channel_name": "旧频道A", "url": "https://example.test/a"}
    secondary = {"source": "tg_group", "channel_id": "", "channel_name": "旧频道B", "url": "https://example.test/b"}
    for eid, src in [("canon", primary), ("abs", secondary)]:
        db.execute("INSERT INTO events(memory_id,title,summary,score,sources,created_at) VALUES (?,?,?,?,?,?)",
                   (eid, TITLE, SUMMARY, 0.8, json.dumps([src]), now()))
    assert _consolidate(settings, db)["absorbed_events"] == 1
    detail = db.get_event_detail("canon", OWNER)
    assert detail["score"] == 0.8
    assert detail["meta"]["consolidation"]["distinct_channels"] == 2
    assert {(p["channel_name"], p["url"]) for p in detail["perspectives"]} == {
        ("旧频道A", "https://example.test/a"), ("旧频道B", "https://example.test/b"),
    }
    assert extract_consolidation_blocks(detail["meta"]) == {
        "perspectives": detail["perspectives"], "verification": None, "comparison": None,
    }
    hydrated = digest.hydrate_report_event(detail, [])
    assert hydrated["source_summary"]["channel_count"] == 2
