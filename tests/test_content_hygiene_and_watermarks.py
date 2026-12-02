import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from threading import Event
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient

from app.collectors import rss
from app.config import Settings
from app.db import Database
from app.jobs.housekeeping import run as run_housekeeping
from app.main import create_app
from app.pipeline.sanitize import llm_content, strip_media_player_noise
from app.schemas import IngestItem


BEFORE = "欢迎关注我们，接下来是这次实测的背景。"
AFTER = "分享一下心得，实际使用时还要留意环境。"
ACCOUNT = "数码观察室"
PLAYER_LINES = (
    "，时长01:30", "已关注", "关注", "重播 分享 赞", "关闭", "观看更多", "更多", "退出全屏",
    "切换到竖屏全屏", "切换到横屏", "全屏", "倍速", "0.5倍", "0.75倍", "1.0倍", "1.25倍",
    "1.5倍", "2.0倍", "超清", "高清", "流畅", "00:00", "00:12 / 01:30", "继续观看",
    "您的浏览器不支持 video 标签",
)


def test_llm_content_preserves_numbers_alongside_contact_details():
    text = "发布批次 20261130，实测 1000000 tokens，第123456届，价格 800000 元。"
    assert llm_content({
        "source": "qq_group",
        "content": f"{text}\nQQ 12345678；群号: 987654321；电话 13800138000；邮箱 user@example.test",
    }) == f"{text}\nQQ [号码]；群号: [号码]；电话 [手机号]；邮箱 [邮箱]"


@pytest.mark.parametrize("block", [
    "关闭\n重播　分享　赞\n00:00",
    "高清\n观看更多\n00:00",
    "更多\n您的浏览器不支持video标签",
    "00:00\n倍速\n\n观看更多\n\n1.25倍\n00:12 / 01:30",
    "00:00\n倍速\n1.25倍\n流畅\n00:12 / 01:30",
    "以下音频来源于：音频档案\n继续观看\n00:12",
])
def test_strip_media_player_noise_recognizes_control_context(block):
    assert strip_media_player_noise(f"{BEFORE}\n{block}\n{AFTER}") == f"{BEFORE}\n{AFTER}"


@pytest.mark.parametrize(("opening", "ending"), [
    ("切换到竖屏全屏 退出全屏", "已同步到看一看 写下你的评论\n\n视频详情"),
    ("以下视频来源于", "已同步到看一看 写下你的评论"),
    ("以下视频来源于：广州青年", "视频详情"),
])
def test_strip_media_player_noise_removes_wechat_video_card(opening, ending):
    before = "两个乘组在中国空间站会合。"
    after = "随后， 6名航天员合影留念，记录下这一时刻。"
    block = f"""{opening}

广州青年 已关注

分享视频

，时长 01:17

0 / 0

00:00 / 01:17

切换到横屏模式

继续播放

进度条，百分之0

播放

00:00
/
01:17

01:17

全屏

倍速播放中

0.5倍 0.75倍 1.0倍 1.5倍 2.0倍

超清 流畅

神舟二十四号发射圆满成功，宇宙级合影上新！

转载

,

神舟二十四号发射圆满成功，宇宙级合影上新！

广州青年 已关注

分享 点赞 推荐 在看

{ending}"""
    assert strip_media_player_noise(f"{before}\n{block}\n\n{after}") == f"{before}\n\n{after}"


def test_strip_media_player_noise_preserves_prose_and_isolated_labels():
    before = (
        "  欢迎关注我们。  \r\n"
        "关注\r\n"
        "分享一下心得。\r\n"
        "00:00\r\n"
        "以下视频来源于作者拍摄的纪录片，字幕随后发布。\r\n"
    )
    assert strip_media_player_noise(f"{before}重播 分享 赞\r\n{AFTER}") == before + AFTER


@pytest.mark.parametrize("text", [
    "功能规格如下\n高清\n\n流畅\n网络条件说明",
    f"{BEFORE}\n超清\n高清\n流畅\n{AFTER}",
    f"{BEFORE}\n倍速\n高清\n倍速\n{AFTER}",
    f"{BEFORE}\n倍速\n1.25倍\n \t\n流畅\n{AFTER}",
    f"{BEFORE}\n广州青年 已关注\n转载\n,\n视频详情\n{AFTER}",
    f"{BEFORE}\n以下视频来源于作者拍摄的纪录片\n播放\n{AFTER}",
    f"{BEFORE}\n切换到竖屏全屏 退出全屏\n\n播放\n\n这句话属于正文。\n\n视频详情\n{AFTER}",
])
def test_strip_media_player_noise_preserves_unanchored_labels(text):
    assert strip_media_player_noise(text) == text


def test_strip_media_player_noise_preserves_labels_separated_from_control_block():
    text = f"{BEFORE}\n高清\n\n倍速\n1.25倍\n关闭\n{AFTER}"
    assert strip_media_player_noise(text) == f"{BEFORE}\n高清\n\n{AFTER}"


def test_strip_media_player_noise_preserves_labels_next_to_wechat_card():
    text = "功能规格如下\n高清\n\n切换到竖屏全屏 退出全屏\n\n继续播放\n\n视频详情\n流畅\n网络条件说明"
    assert strip_media_player_noise(text) == "功能规格如下\n高清\n\n流畅\n网络条件说明"


def test_wechat_rss_strips_player_dom_before_ingestion(settings, db, monkeypatch):
    spec = {"source": "wechat_mp", "id": "tech", "name": ACCOUNT, "url": "https://rss.example.test/wechat"}
    controls = "\n".join(f"<div>{label}</div>" for label in PLAYER_LINES)
    feed = f"""<rss version="2.0"><channel><title>{ACCOUNT}</title>
      <item><title>使用记录</title><guid isPermaLink="false">fixture-article</guid>
        <description><![CDATA[
          <p>{BEFORE}</p>
          <section class="wx_video_context">
            <div>以下视频来源于<br><span>{ACCOUNT}</span></div>
            {controls}
          </section>
          <p>{AFTER}</p>
        ]]></description>
      </item>
    </channel></rss>"""
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, content=feed.encode()))
    monkeypatch.setattr(Settings, "http", lambda _self, _url: httpx.Client(transport=transport))

    assert rss.collect_source(settings, db, spec) == 1
    assert db.rows("SELECT content FROM raw_items") == [{"content": f"使用记录\n{BEFORE}\n\n{AFTER}"}]


def test_rss_fallback_message_id_uses_body_before_player_cleanup(settings, db, item, monkeypatch):
    spec = {"source": "wechat_mp", "id": "tech", "name": ACCOUNT, "url": "https://rss.example.test/wechat"}
    title = "使用记录"
    raw_body = f"{BEFORE}\n\n重播 分享 赞\n\n您的浏览器不支持 video 标签"
    legacy_id = hashlib.sha256((title + raw_body).encode()).hexdigest()
    article = IngestItem(**{
        **item, "source": spec["source"], "channel_id": spec["id"], "channel_name": spec["name"],
        "message_id": legacy_id, "content": f"{title}\n{raw_body}",
    })
    [existing_id] = db.ingest([(article, "")])

    feed = f"""<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
      <channel><title>{ACCOUNT}</title><item><title>{title}</title>
        <description><![CDATA[<p>{BEFORE}</p><p>{AFTER}</p>]]></description>
        <content:encoded><![CDATA[
          <p>{BEFORE}</p><div>重播 分享 赞</div><div>您的浏览器不支持 video 标签</div>
        ]]></content:encoded>
      </item></channel></rss>"""
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, content=feed.encode()))
    monkeypatch.setattr(Settings, "http", lambda _self, _url: httpx.Client(transport=transport))

    assert rss.collect_source(settings, db, spec) == 0
    assert db.rows("SELECT memory_id, message_id, content FROM raw_items") == [{
        "memory_id": existing_id, "message_id": legacy_id, "content": f"{title}\n{BEFORE}\n\n{AFTER}",
    }]


def test_unchanged_rss_poll_skips_media_for_pruned_entry(settings, db, monkeypatch):
    spec = {"source": "coolapk", "id": "tech", "name": ACCOUNT, "url": "https://rss.example.test/coolapk"}
    feed = """<rss version="2.0"><channel><title>Tech</title>
      <item><title>Article with an image</title><guid isPermaLink="false">old-article</guid>
        <description><![CDATA[<p>Article body</p><img src="https://image.coolapk.com/article.png">]]></description>
      </item>
    </channel></rss>"""
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, text=feed))
    monkeypatch.setattr(Settings, "http", lambda _self, _url: httpx.Client(transport=transport))
    register_media = Mock(wraps=db.register_media)
    read_images = Mock()
    monkeypatch.setattr(db, "register_media", register_media)
    monkeypatch.setattr(rss, "read_item_images", read_images)
    monkeypatch.setattr(rss.media_cache, "ensure_cached", Mock())

    assert rss.collect_source(settings, db, spec) == 1
    register_media.assert_called_once()
    read_images.assert_called_once()
    [entry] = db.rows("SELECT memory_id FROM raw_items")
    db.mark_reviewed([entry["memory_id"]], "filtered")
    cleanup = run_housekeeping(settings, moment=datetime.now(timezone.utc) + timedelta(days=31))
    assert cleanup["deleted_raw_items"] == cleanup["deleted_media_assets"] == 1

    register_media.reset_mock()
    read_images.reset_mock()
    assert rss.collect_source(settings, db, spec) == 0
    register_media.assert_not_called()
    read_images.assert_not_called()
    assert db.rows("SELECT memory_id, status FROM raw_items") == [{**entry, "status": "pruned"}]
    assert db.rows("SELECT media_id FROM media_assets") == []


def test_event_detail_strips_player_noise_from_previously_stored_content(db, item):
    block = "\n\n".join(("以下视频来源于", ACCOUNT, *PLAYER_LINES))
    original = f"[公众号·{ACCOUNT} 11-26 08:30] 使用记录\n{BEFORE}\n\n{block}\n\n{AFTER}"
    article = IngestItem(**{**item, "source": "wechat_mp", "channel_id": "tech", "channel_name": ACCOUNT,
                            "content": original})
    db.ingest([(article, "")])
    event_id = db.add_event("使用记录", "实测总结", 0.9, db.rows("SELECT * FROM raw_items"))

    event = db.get_event_detail(event_id, "owner@example.test")
    [detail] = event["items"]
    assert detail["content"] == f"使用记录\n{BEFORE}\n\n{AFTER}"
    assert db.rows("SELECT content FROM raw_items") == [{"content": original}]


def test_initialize_clears_legacy_passive_alerts_idempotently(db):
    passive = {(source, "offline-channel") for source in ("qq_group", "wechat_group", "wechat_mp")}
    protected = {(source, "__offline_sync__") for source in ("qq_group", "wechat_group", "wechat_mp")}
    protected.add(("wechat_mp", "wechat_mp_all"))
    protected.update((source, "active-channel") for source in ("bilibili", "coolapk", "xiaoheihe", "tg_group", "email"))
    with db.connect() as connection:
        connection.executemany(
            "INSERT INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
            [(source, channel_id, channel_id, f"2026-11-25T00:00:{index:02}+08:00", 26,
              "saved cursor", "saved error", "2026-11-26T12:00:00+00:00")
             for index, (source, channel_id) in enumerate(sorted(passive | protected))],
        )
    db.execute("INSERT INTO channel_watermarks VALUES (?,?,?,?,?,?,?,?)",
               ("wechat_mp", "already-passive", "静默公众号", None, None, None, None, "preserved"))
    query = "SELECT * FROM channel_watermarks ORDER BY source, channel_id"
    expected = db.rows(query)
    for row in expected:
        if (row["source"], row["channel_id"]) in passive:
            row.update(expected_interval_hours=None, alert_at=None)
    for _ in range(2):
        db.initialize()
        assert db.rows(query) == expected


def test_ingest_serializes_with_concurrent_blacklist(db, item, monkeypatch):
    message = IngestItem.model_validate(item)
    ingester = Database(db.path)
    original_connect = ingester.connect
    ingest_attempt = Event()
    begins = []
    blacklist_read_transactions = []

    @contextmanager
    def trace_ingester():
        with original_connect() as connection:
            def observe(sql):
                if sql.startswith("BEGIN"):
                    begins.append(sql.strip())
                    ingest_attempt.set()
                elif "FROM channel_blacklist" in sql:
                    blacklist_read_transactions.append(connection.in_transaction)

            connection.set_trace_callback(observe)
            yield connection

    monkeypatch.setattr(ingester, "connect", trace_ingester)
    with ThreadPoolExecutor(max_workers=1) as workers:
        with db.transaction():
            db.blacklist_channel(message.source, message.channel_id, message.channel_name)
            accepted = workers.submit(ingester.ingest, [(message, "")])
            # Commit the blacklist as ingestion attempts to start its write transaction.
            assert ingest_attempt.wait(timeout=5)
        assert accepted.result(timeout=5) == []

    assert begins == ["BEGIN IMMEDIATE"]
    assert blacklist_read_transactions == [True]
    assert db.rows("SELECT memory_id FROM raw_items") == []
    assert db.rows("SELECT channel_id FROM channel_watermarks") == []


@pytest.mark.parametrize("source", ["qq_group", "wechat_group", "wechat_mp"])
def test_ingest_drops_passive_channel_threshold_even_for_legacy_senders(db, item, monkeypatch, source):
    stamp = "2026-11-28T00:00:00+00:00"
    monkeypatch.setattr("app.db.now", lambda: stamp)
    message = IngestItem.model_validate({**item, "source": source, "batch_meta": {"expected_interval_hours": 26}})
    assert len(db.ingest([(message, "")])) == 1
    query = "SELECT last_success, expected_interval_hours, error, alert_at FROM channel_watermarks"
    expected = [{"last_success": stamp, "expected_interval_hours": None, "error": None, "alert_at": None}]
    assert db.rows(query) == expected

    db.execute("""
        UPDATE channel_watermarks SET last_success='legacy', expected_interval_hours=26,
                                      error='legacy error', alert_at='legacy alert'
        """)
    assert db.ingest([(message, "")]) == []
    assert db.rows(query) == expected


def test_watermarks_preserves_fields_and_counts_recent_receipts_by_channel(settings, db, item):
    moment = datetime.now(timezone.utc)
    channels = {
        ("bilibili", "shared"): ("视频动态", "B站", 1),
        ("coolapk", "hot"): ("酷安热榜", "酷安", 0),
        ("qq_group", "__offline_sync__"): ("QQ 群离线同步（MacBook）", "QQ", 0),
        ("wechat_mp", "shared"): (ACCOUNT, "公众号", 2),
        ("wechat_mp", "other"): ("另一个公众号", "公众号", 0),
        ("wechat_mp", "wechat_mp_all"): ("主动拉取", "公众号", 0),
        ("xiaoheihe", "games"): ("游戏资讯", "小黑盒", 0),
    }
    arrivals = [
        ("wechat_mp", "shared", 9), ("wechat_mp", "shared", 23), ("wechat_mp", "shared", 25),
        ("bilibili", "shared", 2), ("wechat_mp", "other", 25), ("xiaoheihe", "games", -1),
    ]
    for number, (source, channel_id, hours_ago) in enumerate(arrivals):
        name, _, _ = channels[source, channel_id]
        article = IngestItem(**{
            **item, "source": source, "channel_id": channel_id, "channel_name": name, "message_id": str(number),
            "timestamp": moment - timedelta(days=7),
        })
        [item_id] = db.ingest([(article, "")])
        received_at = (moment - timedelta(hours=hours_ago)).isoformat(timespec="seconds")
        db.execute("UPDATE raw_items SET received_at=? WHERE memory_id=?", (received_at, item_id))

    for (source, channel_id), (name, _, _) in channels.items():
        db.mark_source(source, channel_id, name, 6, cursor="private-cursor")
    db.execute("""
        UPDATE channel_watermarks SET last_success=?, error=?, alert_at=?
        WHERE source='wechat_mp' AND channel_id='wechat_mp_all'
        """, ((moment - timedelta(hours=8)).isoformat(timespec="seconds"), "upstream unavailable",
              (moment - timedelta(hours=1)).isoformat(timespec="seconds")))

    headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}
    with TestClient(create_app(settings)) as client:
        response = client.get("/api/watermarks", headers=headers)

    assert response.status_code == 200
    saved = db.rows("SELECT * FROM channel_watermarks ORDER BY source, channel_id")
    for existing, row in zip(saved, response.json(), strict=True):
        key = existing["source"], existing["channel_id"]
        _, label, count = channels[key]
        active_feed = key == ("wechat_mp", "wechat_mp_all")
        existing.pop("cursor")
        assert row == {**existing, "overdue": active_feed, "source_label": label, "recent_24h_count": count,
                       "tier": "normal",
                       "is_sync_heartbeat": key == ("qq_group", "__offline_sync__"),
                       "is_passive_channel": key in {("wechat_mp", "shared"), ("wechat_mp", "other")},
                       "is_active_feed": active_feed}


@pytest.mark.parametrize("fraction", [0, 123456])
def test_watermarks_counts_mixed_timezones_at_exact_window_boundaries(settings, db, item, monkeypatch, fraction):
    moment = datetime(2026, 11, 26, 20, 30, 0, fraction, tzinfo=timezone.utc)
    cutoff = moment - timedelta(hours=24)
    microsecond = timedelta(microseconds=1)
    utc_plus_eight = timezone(timedelta(hours=8))

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return moment.astimezone(tz)

    monkeypatch.setattr("app.main.datetime", FixedDatetime)
    arrivals = {
        "before": cutoff - microsecond,
        "cutoff": cutoff,
        "moment": moment,
        "after": moment + microsecond,
    }
    for channel_id, instant in arrivals.items():
        utc_stamp = instant.isoformat()
        stamps = (utc_stamp.replace("+00:00", "Z"), utc_stamp, instant.astimezone(utc_plus_eight).isoformat())
        for number, received_at in enumerate(stamps):
            article = IngestItem(**{**item, "channel_id": channel_id, "message_id": str(number)})
            [item_id] = db.ingest([(article, "")])
            db.execute("UPDATE raw_items SET received_at=? WHERE memory_id=?", (received_at, item_id))

    headers = {"Tailscale-User-Login": "owner@example.test", "X-Radar-Token": settings.get("PWA_ACCESS_TOKEN")}
    with TestClient(create_app(settings)) as client:
        response = client.get("/api/watermarks", headers=headers)

    assert response.status_code == 200
    counts = {row["channel_id"]: row["recent_24h_count"] for row in response.json()}
    assert counts == {"before": 0, "cutoff": 3, "moment": 3, "after": 0}
