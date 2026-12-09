import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from html import escape
from threading import Event
from types import SimpleNamespace

import httpx
import pytest

from app.config import Settings
from app.db import _bilibili_bvid, stable_id
from app.jobs.digest import _report_analysis_fields, _report_markdown
from app.memory.entities import update_entities
from app.memory.markdown_store import MarkdownStore
from app.pipeline.analyze import Analyzer
from app.push import fallback_alert
from app.schemas import IngestItem
from app.search import WebSearchRouter, probe_digest_events, probe_event, select_probe_candidates
from app.search import local, probe
from app.search.local import salvage_local_evidence
from app.search.web import BRAVE_URL, TAVILY_URL, clean_search_text, search_brave, search_tavily, unescape_html_entities

@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(at=datetime(2026, 12, 2, 10, tzinfo=timezone.utc))

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.at.astimezone(tz) if tz is not None else clock.at.replace(tzinfo=None)

    monkeypatch.setattr(local, "datetime", FrozenDateTime)
    monkeypatch.setattr(probe, "datetime", FrozenDateTime)
    monkeypatch.setattr(probe, "now", lambda: clock.at.isoformat())
    return clock


@pytest.fixture(autouse=True)
def http(monkeypatch):
    mock = SimpleNamespace(calls=[], routes={})

    def client(_settings, url, timeout=20):
        def handle(request):
            mock.calls.append((request, timeout))
            assert request.url.host == httpx.URL(url).host
            route = mock.routes[request.url.path]
            result = route(request) if callable(route) else route
            if isinstance(result, Exception):
                raise result
            return result if isinstance(result, httpx.Response) else httpx.Response(200, json=result)

        return httpx.Client(transport=httpx.MockTransport(handle))

    monkeypatch.setattr(Settings, "http", client)
    return mock


@pytest.fixture
def notes(settings, db):
    return MarkdownStore(settings.memory, db)


def raw(db, stamp, source, channel, message, text, *, ocr="", **extra):
    [item_id] = db.ingest([(IngestItem(source=source, channel_id=channel, channel_name=extra.pop("channel_name", channel),
                                      message_id=message, timestamp=stamp, content=text, **extra), ocr)])
    return db.rows("SELECT * FROM raw_items WHERE memory_id=?", (item_id,))[0]


def entry(db, key, *, score=0.75, items=(), meta=None, title="Aurora 发布安排", summary="Aurora 发布会筹备中。",
          key_points=()):
    return db.add_event(title, summary, score, list(items), key_points, event_key=key, meta=meta)


def web_result(url, title="Aurora release", **fields):
    return {"url": url, "title": title, **fields}


def test_web_providers_match_request_parameters_and_clean_text(settings, http):
    settings.values.update(BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    bad_urls = ["javascript:alert(1)", "//example.test/path", "https:///missing", "https://[malformed",
                "https://user:secret@example.test/", "https://exam\nple.test/"]
    http.routes[httpx.URL(BRAVE_URL).path] = {"web": {"results": [
        *[web_result(url) for url in bad_urls],
        42,
        web_result("https://web.example.test/news", "<b>Aurora</b> &amp; launch",
                   description="<p>First\u200b step.</p><script>unwanted</script><p>Next &lt; 5.</p>\x00"),
        web_result("https://untitled.example.test:8443/brief", "  ", description="Aurora brief"),
    ]}}
    http.routes[httpx.URL(TAVILY_URL).path] = {"results": [
        web_result("ftp://invalid.test"),
        {"url": "https://no-text.example.test/"},
        web_result("http://tavily.example.test/", "Aurora", content="<em>Panel</em> update"),
        {"url": "https://untitled-tavily.example.test/brief", "content": "Aurora brief"},
    ]}

    brave, brave_untitled = search_brave(settings, "Aurora panel", count=2, freshness="pd")
    tavily, tavily_untitled = search_tavily(settings, "Aurora panel", max_results=2, topic="general", days=2)
    assert (brave.kind, brave.source, brave.title, brave.snippet) == (
        "web_brave", "brave", "Aurora & launch", "First step. Next < 5.",
    )
    assert (tavily.kind, tavily.source, tavily.title, tavily.snippet) == (
        "web_tavily", "tavily", "Aurora", "Panel update",
    )
    assert (brave_untitled.title, brave_untitled.snippet) == ("untitled.example.test:8443", "Aurora brief")
    assert (tavily_untitled.title, tavily_untitled.snippet) == ("untitled-tavily.example.test", "Aurora brief")
    (first, brave_timeout), (second, tavily_timeout) = http.calls
    assert (first.method, str(first.url.copy_with(query=None)), brave_timeout) == ("GET", BRAVE_URL, 15)
    assert first.headers["X-Subscription-Token"] == "brave-token"
    assert first.headers["Accept"] == "application/json"
    assert dict(first.url.params) == {"q": "Aurora panel", "count": "2", "freshness": "pd"}
    assert (second.method, str(second.url), tavily_timeout) == ("POST", TAVILY_URL, 20)
    assert json.loads(second.content) == {
        "api_key": "tavily-token", "query": "Aurora panel", "search_depth": "basic", "topic": "general",
        "days": 2, "max_results": 2, "include_raw_content": False,
    }


def test_web_router_broad_then_deep_with_canonical_url_dedup_and_cap(settings, http):
    settings.values.update(BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    first_url = "https://news.example.test/aurora/?utm_source=brave#intro"
    http.routes[httpx.URL(BRAVE_URL).path] = lambda request: {"web": {"results": (
        [web_result(first_url), web_result("https://news.example.test/second")] if request.url.params["q"] == "Aurora one"
        else [web_result("https://NEWS.example.test/aurora"), web_result("https://news.example.test/third")]
    )}}
    http.routes[httpx.URL(TAVILY_URL).path] = {"results": [
        web_result("https://news.example.test/aurora?utm_source=tavily"), web_result("https://tavily.example.test/aurora"),
    ]}
    router = WebSearchRouter(settings)
    queries = ["Aurora one", "Aurora two", "Aurora three"]
    shallow = router.search(queries)
    assert [hit.source for hit in shallow] == ["brave", "brave", "brave"]
    assert [request.url.params["q"] for request, _ in http.calls] == queries[:2]
    assert shallow[0].url == first_url

    http.calls.clear()
    deep = router.search(queries, deep=True, max_results=3)
    assert [request.method for request, _ in http.calls] == ["GET", "GET", "POST"]
    assert [hit.source for hit in deep] == ["brave", "brave", "tavily"]
    assert deep[-1].url == "https://tavily.example.test/aurora"


@pytest.mark.parametrize("brave_response", [
    None, httpx.Response(429), httpx.ConnectError("offline"), httpx.Response(200, content="bad-json"), {"web": []},
])
def test_web_router_falls_back_to_tavily(settings, http, brave_response):
    settings.values["TAVILY_API_KEY"] = "tavily-token"
    if brave_response is not None:
        settings.values["BRAVE_API_KEY"] = "brave-token"
        http.routes[httpx.URL(BRAVE_URL).path] = brave_response
    http.routes[httpx.URL(TAVILY_URL).path] = {"results": [web_result("https://fallback.example.test/")]}
    [hit] = WebSearchRouter(settings).search(["Aurora"])
    assert hit.source == "tavily"
    assert len(http.calls) == (1 if brave_response is None else 2)


def test_web_router_handles_unconfigured_providers_and_tavily_failure(settings, http):
    router = WebSearchRouter(settings)
    assert router.search(["Aurora"], deep=True) == []
    assert http.calls == []
    settings.values["TAVILY_API_KEY"] = "tavily-token"
    http.routes[httpx.URL(TAVILY_URL).path] = httpx.Response(200, content="<html>Bad gateway</html>")
    assert router.search(["Aurora"]) == []


def test_search_html_entities_require_semicolons_and_decode_two_layers():
    assert unescape_html_entities("&ltoken=DEMO_URL &ltoken; &#34 &amp;quot; &amp;#x27; &amp;amp;quot;") == (
        """&ltoken=DEMO_URL &ltoken; &#34 " ' &quot;"""
    )


def test_search_snippets_preserve_semicolonless_query_keys(settings, http):
    settings.values.update(BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    url = "https://example.test/?x=1&ltoken=DEMO_URL"
    description = f"<b>Aurora</b> {url} &amp;quot;panel&amp;quot;"
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [web_result(url, description=description)]}},
        httpx.URL(TAVILY_URL).path: {"results": [web_result(url, content=description)]},
    })

    [brave] = search_brave(settings, "Aurora")
    [tavily] = search_tavily(settings, "Aurora")

    assert brave.url == tavily.url == url
    assert brave.snippet == tavily.snippet == f'Aurora {url} "panel"'


@pytest.mark.parametrize(("text", "expected"), [
    ('api_key=\u2060"DEMO_CLIP"', ""),
    ('api\u200b_key="DEMO_CLIP"', ""),
    ("sid sid=DEMO_CLIP", "sid"),
    ("token=abc; 说明", "; 说明"),
    ("token=abc;说明", ";说明"),
    ('/login?q=1,password="DEMO_PASS"', "/login?q=1,"),
])
def test_search_text_scrubs_credentials_and_preserves_prose(text, expected):
    assert clean_search_text(text) == expected


@pytest.mark.parametrize("block_source", ["qq_group"])
def test_local_salvages_reviewed_blocks_with_tier_ranking_and_filters(db, clock, block_source):
    at = clock.at - timedelta(hours=1)
    older = raw(db, at - timedelta(minutes=20), block_source, "high", "older", "[08:40 张三]: 上个分块")
    match = raw(db, at, block_source, "high", "match", "折叠屏电池首发，邮箱 person@example.test。")
    raw(db, at + timedelta(minutes=20), block_source, "high", "next", "紧接分块")
    raw(db, at - timedelta(minutes=25), block_source, "high", "skip-back", "隔了一个分块")
    raw(db, at + timedelta(minutes=31), block_source, "high", "outside", "超过半小时")
    excluded = raw(db, at + timedelta(minutes=5), block_source, "high", "already-linked", "已知原引文")
    inactive = raw(db, at - timedelta(minutes=1), block_source, "high", "inactive", "不活动分块")
    db.execute("UPDATE raw_items SET status='deleted' WHERE memory_id=?", (inactive["memory_id"],))
    normal = raw(db, at + timedelta(minutes=30), "qq_group", "normal", "normal", "折叠屏电池今日更新")
    archive = raw(db, at, "coolapk", "news", "archive", "产品说明", ocr="折叠屏电池参数")
    reported = raw(db, at, "coolapk", "forum", "reported", "折叠屏电池已经报道")
    reported_event = entry(db, "reported", items=[reported])
    db.execute("INSERT INTO report_events VALUES (?,?,?)", ("report", reported_event, at.isoformat()))
    raw(db, at, "qq_group", "blocked", "blocked", "折叠屏电池泄露")
    raw(db, at - timedelta(days=15), "coolapk", "old", "old", "折叠屏电池过期")
    db.blacklist_channel("qq_group", "blocked")
    db.set_channel_tier(block_source, "high", "high")
    db.set_channel_tier("qq_group", "blocked", "high")
    db.mark_reviewed([match["memory_id"]], "map_rejected")

    hits = salvage_local_evidence(db, ["折叠屏电池", "折叠屏"], exclude_item_ids=[excluded["memory_id"]])
    assert [item.item_id for item in hits] == [match["memory_id"], normal["memory_id"], archive["memory_id"]]
    assert [(item.kind, item.channel_tier) for item in hits] == [
        ("local_chat", "high"), ("local_chat", "normal"), ("local_archive", "normal"),
    ]
    snippet = hits[0].snippet
    assert snippet.split("\n\n") == [older["content"], "折叠屏电池首发，邮箱 [邮箱]。", "紧接分块"]
    assert "折叠屏电池参数" in hits[-1].snippet
    assert salvage_local_evidence(db, ["折叠屏电池"], limit=1)[0].item_id == match["memory_id"]


def test_short_local_query_uses_like_fallback_and_excludes_linked_item(db, clock):
    linked = raw(db, clock.at, "xiaoheihe", "tech", "one", "露营准备")
    archive = raw(db, clock.at, "xiaoheihe", "tech", "two", "露营地点")
    [hit] = salvage_local_evidence(db, ["露营"], exclude_item_ids=[linked["memory_id"]])
    assert hit.item_id == archive["memory_id"]


@pytest.mark.parametrize("term", ["AI", "3D", "5G", "M4"])
def test_local_salvage_matches_short_ascii_subjects_with_or_without_cjk(db, clock, term):
    chip = raw(db, clock.at, "coolapk", "tech", "match", f"{term.lower()} 芯片已经交付。")
    product = raw(db, clock.at, "coolapk", "tech", "product", f"{term} 新品已经发布。")
    raw(db, clock.at, "coolapk", "tech", "unrelated-chip", "通用芯片已公布。")

    expected = {chip["memory_id"], product["memory_id"]}
    assert {row["memory_id"] for row in db.search(term)} == expected
    assert {item.item_id for item in salvage_local_evidence(db, [term])} == expected
    assert {item.item_id for item in salvage_local_evidence(db, [f"{term} in"])} == expected
    assert [item.item_id for item in salvage_local_evidence(db, [f"{term} 芯片"])] == [chip["memory_id"]]


@pytest.mark.parametrize("query", ["AI", "AI 芯片"])
def test_local_salvage_requires_ascii_subject_boundaries(db, clock, query):
    matches = [
        raw(db, clock.at, "coolapk", "tech", "standalone", "AI 芯片已经交付。"),
        raw(db, clock.at, "coolapk", "tech", "adjacent-cjk", "新款AI芯片已经交付。"),
        raw(db, clock.at, "coolapk", "tech", "hyphenated", "chair " + "context " * 140 + "AI-powered 芯片"),
    ]
    for word in ("chair", "stairs", "fair", "2AI", "AI2"):
        raw(db, clock.at, "coolapk", "tech", word, f"{word} 芯片")

    hits = {item.item_id: item for item in salvage_local_evidence(db, [query])}

    assert hits.keys() == {row["memory_id"] for row in matches}
    assert "AI-powered 芯片" in hits[matches[-1]["memory_id"]].snippet


def test_local_salvage_searches_past_url_only_matches_with_empty_excerpts(db, clock):
    for i in range(8):
        url = f"https://docs.example.test/aurora/{i}/" + "x" * 1000
        raw(db, clock.at, "qq_group", "links", str(i), url, url=url)
    article = raw(db, clock.at, "coolapk", "tech", "readable", "Aurora 电池已经通过认证。")

    [hit] = salvage_local_evidence(db, ["Aurora"], limit=8)

    assert hit.item_id == article["memory_id"]
    assert hit.snippet == article["content"]


def test_local_excerpt_keeps_whole_words_around_redacted_urls(db, clock):
    left_url = "https://left.example.test/O'Brien/" + "x" * 70 + "?token=R2STARTVALUE"
    right_url = "https://right.example.test/O'Brien/" + "y" * 280 + "?token=R2ENDVALUE"
    fact = "Aurora 电池通过认证。"
    text = f"{'before ' * 60}{left_url}\n{fact}\n{right_url}\n{'next ' * 180}"
    raw(db, clock.at, "qq_group", "panel", "long-excerpt", text)

    [hit] = salvage_local_evidence(db, ["Aurora 电池"])

    assert hit.snippet.startswith("…before ")
    assert hit.snippet.endswith(" next…")
    assert fact in hit.snippet
    assert set(hit.snippet.removeprefix("…").removesuffix("…").split()) == {
        "before", "Aurora", "电池通过认证。", "next",
    }


def test_local_evidence_redacts_urls_from_title_and_snippet(db, clock):
    url = "https://long.example.test/" + "x" * 280 + "?token=R2TITLE"
    fact = "Aurora 电池已经通过认证。"
    raw(db, clock.at, "coolapk", "tech", "long-title", f"{fact} {url}")

    [hit] = salvage_local_evidence(db, ["Aurora 电池"])

    assert hit.title == hit.snippet == fact


@pytest.mark.parametrize("assignment", [" = ", "=\u200b", "\u200c = \u200d\ufeff"])
def test_local_excerpt_redacts_a_credential_before_its_key_is_clipped(db, clock, assignment):
    fact = "Aurora 电池通过认证。"
    value = '"DEMO_CLIP"'
    # The unredacted excerpt would start at the opening quote, after the key.
    text = f"{'前文 ' * 80}api_key{assignment}{value} " + "中" * (249 - len(value)) + fact + "后" * 1000
    raw(db, clock.at, "coolapk", "tech", "credential-at-excerpt-start", text)

    [hit] = salvage_local_evidence(db, ["Aurora 电池"])

    assert fact in hit.snippet
    assert hit.snippet.startswith("…") and hit.snippet.endswith("…")
    for excerpt in (hit.title, hit.snippet):
        assert "api_key" not in excerpt and "DEMO_CLIP" not in excerpt


@pytest.mark.parametrize(("blacklist_id", "stored_id"), [
    ("search:Aurora", "search:aurora"), ("search:CAFÉ", "search:café"), ("search:STRASSE", "search:Straße"),
])
def test_local_salvage_honors_case_insensitive_xhs_blacklist(db, clock, blacklist_id, stored_id):
    raw(db, clock.at, "xiaohongshu", stored_id, "blocked", "Aurora 电池认证")
    allowed = raw(db, clock.at, "xiaohongshu", "search:reviews", "allowed", "Aurora 电池拆解")
    other_source = raw(db, clock.at, "coolapk", stored_id, "other", "Aurora 电池送检")
    db.blacklist_channel("xiaohongshu", blacklist_id)

    hits = salvage_local_evidence(db, ["Aurora 电池"])

    assert {hit.item_id for hit in hits} == {allowed["memory_id"], other_source["memory_id"]}


def test_bilibili_bvid_requires_real_bilibili_host():
    assert _bilibili_bvid("https://news.example.com/a?ref=https://www.bilibili.com/video/BV1AbCdEfGh1") == ""
    assert _bilibili_bvid("https://www.bilibili.com/video/BV1AbCdEfGh1?spm_id_from=333.1") == "BV1AbCdEfGh1"


def test_local_salvage_excludes_urlless_legacy_qq_by_timestamp_and_source(db, clock):
    blocked_row = raw(db, clock.at, "qq_group", "qq18-blk", "r18-4", "harbor18 港口夜间停泊公告。",
                      channel_name="OtherQQ", url="")
    event_id = db.add_event("港口停泊", "公告。", 0.80, [blocked_row])
    db.execute("UPDATE raw_items SET channel_id='' WHERE memory_id=?", (blocked_row["memory_id"],))
    db.execute("UPDATE events SET sources=? WHERE memory_id=?", (json.dumps([
        {"source": "qq_group", "channel_id": "qq18-blk", "channel_name": "OldQQ",
         "url": "", "timestamp": blocked_row["timestamp"]},
    ]), event_id))
    db.blacklist_channel("qq_group", "qq18-blk", "RealBlkQQ")

    assert salvage_local_evidence(db, ["harbor18 港口夜间停泊公告"]) == []


def test_overdue_alert_excludes_unicode_casefolded_xhs_channel(settings, db, monkeypatch):
    db.mark_source("xiaohongshu", "search:café", "Café", 12)
    db.mark_source("xiaohongshu", "search:reviews", "Reviews", 12)
    db.execute("UPDATE channel_watermarks SET last_success='2020-01-01T00:00:00+00:00'")
    db.blacklist_channel("xiaohongshu", "search:CAFÉ")
    alerts = []
    monkeypatch.setattr(fallback_alert, "notify", lambda _settings, _db, _title, body: alerts.append(body) or 1)

    assert [row["channel_id"] for row in fallback_alert.overdue_sources(db)] == ["search:reviews"]
    assert fallback_alert.warn_if_overdue(settings, db) == 1
    assert alerts == ["Reviews"]


@pytest.mark.parametrize("query", ["Aurora 发货安排", "露营"])
def test_local_salvage_excludes_all_email(db, clock, query):
    for message in ("invoice", "verification", "transaction", "newsletter"):
        raw(db, clock.at, "email", "inbox", message, f"{query} {message}")
    archive = raw(db, clock.at, "coolapk", "news", "archive", f"{query} 已公布。")

    [hit] = salvage_local_evidence(db, [query])
    assert hit.item_id == archive["memory_id"]


def test_local_salvage_requires_two_distinct_subject_terms_when_available(db, clock):
    match = raw(db, clock.at, "coolapk", "news", "match", "Aurora 已公布发货名单。")
    entity_only = raw(db, clock.at, "qq_group", "aurora", "entity", "Aurora 最新进展")
    raw(db, clock.at, "qq_group", "unrelated", "filler", "其他项目的最新进展")
    raw(db, clock.at, "qq_group", "panel", "single", "好几个品牌的面板型号")
    for channel in ("aurora", "unrelated", "panel"):
        db.set_channel_tier("qq_group", channel, "high")

    assert [item.item_id for item in salvage_local_evidence(
        db, ["Aurora aurora 发货名单 面板型号 最新进展"], limit=1,
    )] == [match["memory_id"]]
    assert [item.item_id for item in salvage_local_evidence(db, ["Aurora 最新进展"])] == [
        entity_only["memory_id"], match["memory_id"],
    ]
    assert salvage_local_evidence(db, ["最新进展"]) == []


def test_local_salvage_keeps_two_character_subjects_and_discards_cjk_boilerplate(db, clock):
    chip = raw(db, clock.at, "coolapk", "tech", "chip", "芯片已经交付。")
    battery = raw(db, clock.at, "coolapk", "tech", "battery", "Aurora 测评", ocr="电池已经通过认证。")
    raw(db, clock.at, "qq_group", "high", "rail", "铁路最新进展。")
    raw(db, clock.at, "qq_group", "high", "merch", "Aurora 发布了新款外套。", channel_name="Aurora 电池")
    raw(db, clock.at, "qq_group", "high", "other-battery", "其他品牌的电池已交付。")
    db.set_channel_tier("qq_group", "high", "high")

    assert [item.item_id for item in salvage_local_evidence(db, ["芯片最新进展"], limit=1)] == [chip["memory_id"]]
    assert [item.item_id for item in salvage_local_evidence(db, ["Aurora 电池"], limit=1)] == [battery["memory_id"]]
    assert salvage_local_evidence(db, ["最新消息 报道 最新进展"]) == []


def test_local_salvage_requires_non_overlapping_subject_occurrences(db, clock):
    match = raw(db, clock.at, "coolapk", "tech", "both", "电池壳正在测试，另一组电池已经交付。")
    raw(db, clock.at, "qq_group", "high", "overlap", "只订购了电池壳。")
    db.set_channel_tier("qq_group", "high", "high")

    [hit] = salvage_local_evidence(db, ["电池 电池壳"], limit=1)

    assert hit.item_id == match["memory_id"]


def test_local_archive_distinguishes_reported_items_after_event_merge(db, clock):
    reported = raw(db, clock.at, "coolapk", "tech", "old", "Aurora 报道已经送达")
    fresh = raw(db, clock.at, "coolapk", "tech", "new", "Aurora 新的测评")
    absorbed = entry(db, "reported", items=[reported])
    db.execute("INSERT INTO report_events VALUES (?,?,?)", ("report", absorbed, clock.at.isoformat()))
    survivor = entry(db, "new", items=[fresh])
    assert db.merge_events(survivor, [absorbed], title="Aurora", summary="测评", score=0.9)
    [hit] = salvage_local_evidence(db, ["Aurora"])
    assert hit.item_id == fresh["memory_id"]


def test_probe_gate_uses_report_coverage_high_tiers_highlights_and_pinned_notes(settings, db, notes, clock):
    settings.values["ACTIVE_SEARCH_MAX_PER_DIGEST"] = "10"
    topic_id = stable_id("topic", "aurora")
    notes.write(topic_id, "topics", "Aurora", "", "时间线", slug="aurora", extra_meta={"pinned": True})
    high = raw(db, clock.at, "qq_group", "premium", "msg", "Aurora")
    db.set_channel_tier("qq_group", "premium", "high")
    high_id = entry(db, "high", items=[high], score=0.72)
    events = [
        {"memory_id": "two-sources", "score": 0.70, "source_summary": {"platform_count": 2}},
        {"memory_id": "small", "score": 0.69, "distinct_sources": 2, "distinct_channels": 4},
        {"memory_id": "three-channels", "score": 0.70, "meta": {"consolidation": {"distinct_channels": 3}}},
        {"memory_id": "single", "score": 0.95},
        {"memory_id": "near-threshold", "score": 0.719, "channel_tier": "high"},
        {"memory_id": high_id, "score": 0.72},
        {"memory_id": "highlight", "score": 0.1, "highlighted": True},
        {"memory_id": "pinned", "score": 0.1, "story_link": {"topic_slug": "aurora"}},
    ]
    assert [event["memory_id"] for event in select_probe_candidates(settings, db, notes, events)] == [
        "two-sources", "three-channels", high_id, "highlight", "pinned",
    ]


def test_selection_cools_events_and_topics_across_batches_and_caps_at_three(settings, db, notes, clock):
    topic = stable_id("topic", "previous")
    notes.write(topic, "topics", "Previously probed", "", "Context", slug="previous")
    same_topic = stable_id("topic", "this-batch")
    notes.write(same_topic, "topics", "Current batch", "", "Context", slug="this-batch")
    cutoff = clock.at - timedelta(hours=24)
    entry(db, "previous-outside-batch", meta={"story_link": {"topic_slug": "previous"},
                                            "probe": {"probed_at": (cutoff + timedelta(seconds=1)).isoformat()}})
    recent = entry(db, "same-event", meta={"probe": {"probed_at": (clock.at - timedelta(hours=1)).isoformat()}})
    old = entry(db, "old-enough", meta={"probe": {"probed_at": cutoff.isoformat()}})
    inactive = entry(db, "inactive")
    db.execute("UPDATE events SET status='merged' WHERE memory_id=?", (inactive,))
    events = [{"memory_id": event_id, "highlighted": True, "score": 0.9, "story_link": link} for event_id, link in [
        (recent, {}), ("previous-topic", {"topic_id": topic}), (inactive, {}),
        ("first-in-topic", {"topic_id": same_topic}), ("same-batch-topic", {"topic_slug": "this-batch"}),
        (old, {}), ("third", {}), ("fourth", {}),
    ]]
    assert [event["memory_id"] for event in select_probe_candidates(settings, db, notes, events, max_count=10)] == [
        "first-in-topic", old, "third",
    ]
    assert len(select_probe_candidates(settings, db, notes, events, max_count=2)) == 2
    settings.values["ACTIVE_SEARCH_ENABLED"] = "false"
    assert select_probe_candidates(settings, db, notes, events) == []


def test_explicit_topic_id_controls_pinning_and_probe_context(settings, db, notes):
    pinned, unpinned, missing = (stable_id("topic", key) for key in ("pinned", "unpinned", "missing"))
    notes.write(pinned, "topics", "Pinned topic", "", "Timeline", slug="shared", extra_meta={"pinned": True})
    notes.write(unpinned, "topics", "Unpinned topic", "", "Timeline", slug="shared")
    invalid_link, unpinned_link, legacy_link = [
        entry(db, key, score=0.1, meta={"story_link": {"topic_id": topic_id, "topic_slug": "shared"}})
        for key, topic_id in [("invalid-link", missing), ("unpinned-link", unpinned), ("legacy-link", "")]
    ]
    events = [{"memory_id": eid} for eid in (invalid_link, unpinned_link, legacy_link)]
    assert select_probe_candidates(settings, db, notes, events) == [events[-1]]

    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    titles = []

    def send(body):
        assert body["max_tokens"] == 1536
        context = json.loads(body["messages"][1]["content"])
        titles.append(context.get("topic", {}).get("title"))
        return {"finish_reason": "stop", "message": {"content": json.dumps({"queries": ["Aurora 时间", "Aurora 发布"]})}}

    analyzer = Analyzer(settings, None, send)
    for eid in (invalid_link, unpinned_link, legacy_link):
        result = probe_event(settings, db, notes, analyzer, eid, trigger="auto")
        assert result["queries"] == ["Aurora 时间", "Aurora 发布"]
    assert titles == [None, "Unpinned topic", "Pinned topic"]


def test_selection_isolates_topic_cooldown_for_distinct_ids_with_shared_slug(settings, db, notes, clock):
    first, second, unresolved, another = (stable_id("topic", key) for key in ("first", "second", "unknown", "another"))
    notes.write(first, "topics", "First", "", "Timeline", slug="shared")
    notes.write(second, "topics", "Second", "", "Timeline", slug="shared", extra_meta={"pinned": True})
    settings.values["ACTIVE_SEARCH_MAX_PER_DIGEST"] = "10"
    entry(db, "earlier", meta={"story_link": {"topic_id": first, "topic_slug": "shared"},
                              "probe": {"probed_at": (clock.at - timedelta(hours=1)).isoformat()}})
    events = [
        {"memory_id": key, "highlighted": True, "story_link": {"topic_id": topic_id, "topic_slug": slug}}
        for key, topic_id, slug in [
            ("cooled-id", first, "renamed"), ("separate-id", second, "shared"), ("legacy-second", "", "shared"),
            ("unresolved", unresolved, "shared"), ("same-unresolved", unresolved, "other"),
            ("another-id", another, "shared"),
        ]
    ]
    assert [event["memory_id"] for event in select_probe_candidates(settings, db, notes, events)] == [
        "separate-id", "unresolved", "another-id",
    ]
    assert select_probe_candidates(settings, db, notes, [events[2]]) == [events[2]]


def test_probe_persists_grounded_findings_and_keeps_concurrent_metadata_updates(settings, db, notes, http, clock):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    topic_id = stable_id("topic", "release")
    notes.write(topic_id, "topics", "Aurora 时间线", "等待发布日期", "新机发布会。", slug="release")
    linked = raw(db, clock.at, "coolapk", "announcements", "known", "Aurora 已有线索",
                 url="https://docs.example.test/announcement")
    blocked = raw(db, clock.at, "qq_group", "Hidden group", "secret", "Aurora 黑名单文字 OnlyInBlockedItem")
    blocked_xhs = raw(db, clock.at, "xiaohongshu", "search:café", "private", "Aurora OnlyInBlockedXhs")
    db.blacklist_channel("qq_group", "Hidden group")
    db.blacklist_channel("xiaohongshu", "search:CAFÉ")
    eid = entry(db, "event", items=[linked, blocked, blocked_xhs], summary="Aurora 发布会筹备中。联系 desk@example.test",
                meta={"story_link": {"topic_slug": "release"}, "consolidation": {"stable": True},
                      "probe": {"legacy_field": True}})
    update_entities(db, ("Aurora", "OnlyInBlockedItem", "OnlyInBlockedXhs"), "新机", event_id=eid)
    chat = raw(db, clock.at, "qq_group", "讨论群", "fresh", "Aurora 发布会定在3月12日。\n可拨 13800138000。")
    db.mark_reviewed([chat["memory_id"]])
    brave_url = "https://news.example.test/aurora"
    tavily_url = "https://other.example.test/panel"
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [web_result(brave_url, "Aurora 正式公布于3月15日。")]}},
        httpx.URL(TAVILY_URL).path: {"results": [web_result(tavily_url, "Aurora panel")]},
    })
    calls = []

    def send(body):
        calls.append(body["max_tokens"])
        assert body["reasoning_effort"] == "low"
        payload = json.loads(body["messages"][1]["content"])
        assert "desk@example.test" not in json.dumps(payload)
        if body["max_tokens"] == 1536:
            assert payload["topic"]["title"] == "Aurora 时间线"
            assert payload["entities"] == ["Aurora"]
            assert payload["sources"] == [{"source": "coolapk", "channel_name": "announcements"}]
            answer = {"queries": ["Aurora 时间", "aurora 时间", "Aurora 发布", "Aurora 体验"]}
        else:
            assert "13800138000" not in json.dumps(payload)
            assert "editor@example.test" not in payload["constitution"]
            db.execute("""
                UPDATE events SET meta_json=json_set(meta_json,'$.consolidation.concurrent',3,'$.story_link.delta','new')
                WHERE memory_id=?
                """, (eid,))
            refs = {item["kind"]: item["evidence_id"] for item in payload["evidence"]}
            valid_chat = dict(claim="Aurora 发布会定在3月12日。", source="qq_group", kind="local_chat",
                              evidence_id=refs["local_chat"])
            valid_web = dict(claim="Aurora 正式公布于3月15日。", source="brave", kind="web_brave",
                             evidence_id=refs["web_brave"])
            answer = {"summary": "Aurora 发布会定在9月30日。", "findings": [
                valid_chat, valid_web, {**valid_web, "claim": "Aurora 售价999元。"},
                {**valid_web, "evidence_id": "E999"},
                {**valid_web, "claim": valid_chat["claim"]},
                {**valid_web, "evidence_id": refs["web_tavily"]},
                valid_web, None,
            ]}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer, ensure_ascii=False)}}

    result = probe_event(settings, db, notes, Analyzer(settings, None, send), eid,
                         constitution="资料联系人 editor@example.test")
    assert calls == [1536, 6144]
    assert result["probed_at"] == clock.at.isoformat() and result["trigger"] == "manual"
    assert result["queries"] == ["Aurora 时间", "Aurora 发布", "Aurora 体验"]
    assert result["counts"] == {"local_chat": 1, "local_archive": 0, "web": 2}
    assert result["findings"] == [
        {"claim": "Aurora 发布会定在3月12日。", "source": "qq_group", "kind": "local_chat", "url": ""},
        {"claim": "Aurora 正式公布于3月15日。", "source": "brave", "kind": "web_brave", "url": brave_url},
    ]
    assert "9月30日" not in result["summary"]
    assert result["chat_highlights"][0]["snippet"] == "Aurora 发布会定在3月12日。\n可拨 [手机号]。"
    assert [item["url"] for item in result["web_sources"]] == [brave_url, tavily_url]
    assert all(request.url.host != "127.0.0.1" for request, _ in http.calls)
    persisted = json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]["meta_json"])
    assert persisted == {"probe": result, "story_link": {"topic_slug": "release", "delta": "new"},
                         "consolidation": {"stable": True, "concurrent": 3}}


@pytest.mark.parametrize(("text", "expected"), [
    ("?v=2.0&api_key=&quot;DEMO_CHAIN&quot; TDP=65W, n=128, v=2.0", "TDP=65W, n=128, v=2.0"),
    ('/login?q=1,password="DEMO_PASS"', "/login,"),
    ("api_key=&amp;quot;DEMO_CLIP&amp;quot; TDP=65W, n=128, v=2.0", "TDP=65W, n=128, v=2.0"),
    ('TDP=65W, n=128, v=2.0 api_key = "DEMO_CLIP', "TDP=65W, n=128, v=2.0"),
    ('TDP=65W, n=128, v=2.0 &api_key\u200b=\ufeff"DEMO_CLIP', "TDP=65W, n=128, v=2.0"),
    ('https://example.test/?x=1&ltoken=DEMO_URL &quot;Aurora &amp; panel&quot;', '"Aurora & panel"'),
    ("'https://example.test/brief'说明电池通过认证。", "''说明电池通过认证。"),
    ("'https://example.test/brief?v=2.0'说明电池通过认证。", "''说明电池通过认证。"),
    ("‘https://example.test/brief’说明电池通过认证。", "‘’说明电池通过认证。"),
    ("See 'https://example.test/search?q=' for the latest results.", "See '' for the latest results."),
    ("See 'https://example.test/search?q=' and 'https://example.test/other' today.", "See '' and '' today."),
    ("'https://example.test/O'Brien/项目/简报/internal-board#DEMO_REF'. Aurora", "''. Aurora"),
    ("'https://example.test/O'Brien/项目/简报/internal-board?x=1#DEMO_REF' Aurora", "'' Aurora"),
])
def test_gateway_text_redacts_credentials_and_urls(text, expected):
    assert probe._prompt_text(text) == expected


def test_gateway_gets_evidence_references_without_private_url_parts(settings, db, http, clock):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token")
    xhs_url = ("https://www.xiaohongshu.com/explore/person%40example.test"
               "?xsec_token=private-xhs-signature#xhs-fragment")
    web_url = "https://docs.example.test/p/13800138000?email=desk%40example.test&token=private-web#web-fragment"
    unicode_url = "https://docs.example.test/项目/board-only#draft"
    inline_url = "https://example.test/release(v2)/private-board#team"
    fact = "电池已经通过认证。"
    specs = "Aurora TDP=65W, n=128, v=2.0 (foo.py)."
    eid = entry(db, "private-links", summary=(
        f'Aurora 相关说明 api_key=\u200b"DEMO_CLIP" {xhs_url} {unicode_url} {inline_url}。{fact}'
    ))
    raw(db, clock.at, "xiaohongshu", "search:Aurora", "note", (
        f"Aurora 实测电池规格。\nxsec_token=R2BARE,{specs}\n{xhs_url}\n{unicode_url}\n"
        f"https://news.example.test/notice。{fact}\n"
        f"({inline_url})保留括号后的文字。\n"
        "https://example.test/release(v2(rc1))/nested-board#draft-team\n"
        "//192.0.2.1/private-mirror?key=R2IPV4；保留实测。\n"
        "//mirror.example.test/brief?key=R2RELATIVE，保留资料。\n"
        "xhslink.com/a/share-demo（保留注解。）github.com/project/demo-only\n"
        "short.example.test/+R2SHORT）保留结论。legacy.example.test/R2LEGACY”保留引文。\n"
        '"https://quoted.example.test/notice"保留引号后的原文。\n'
        '截取 …?token=R2TEST &signature=R2AMP (?sig="R2QUERY") '
        "&encoded=&#x201c;R2ENCODED&#x201d;\n"
        'api_key=&amp;quot;DEMO_CLIP&amp;quot; &sig= &quot;R2SPACE&quot; https&#58;//example.test/保密地址#R2ENTITY\n'
        '''(sig="R2QUOTED with spaces") [SeSSion_ID='R2SINGLE'] sample_token=128'''
    ), url=xhs_url)
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [
            web_result(web_url, "Aurora 发布电池规格", description=f"Aurora 规格原文 {web_url}"),
        ]}},
    })
    calls = []

    def send(body):
        serialized = body["messages"][1]["content"]
        for private in ("xsec_token", "private-xhs-signature", "xhs-fragment", "person%40example.test",
                        "13800138000", "desk%40example.test", "private-web", "web-fragment", "email=",
                        "项目", "board-only", "#draft", "news.example.test", "mirror.example.test", "quoted.example.test",
                        "192.0.2.1", "private-mirror", "R2IPV4", "xhslink.com", "share-demo", "github.com", "demo-only",
                        "short.example.test/", "legacy.example.test/", "?token=", "R2RELATIVE", "R2SHORT", "R2LEGACY", "R2TEST", "R2AMP",
                        "(v2)", "private-board", "#team", "rc1", "nested-board", "#draft-team", "R2BARE",
                        "R2QUOTED", "with spaces", "R2SINGLE", "R2QUERY", "R2ENCODED", "api_key", "DEMO",
                        "R2SPACE", "保密地址", "R2ENTITY"):
            assert private not in serialized
        payload = json.loads(serialized)
        calls.append(body["max_tokens"])
        if body["max_tokens"] == 1536:
            assert fact in payload["summary"]
            answer = {"queries": ["Aurora 电池规格", "Aurora 实测"]}
        else:
            archive, web = payload["evidence"]
            assert [(row["evidence_id"], row["host"]) for row in (archive, web)] == [
                ("E1", "www.xiaohongshu.com"), ("E2", "docs.example.test"),
            ]
            for text in (specs, fact, "()保留括号后的文字。", "；保留实测。", "，保留资料。", "（保留注解。）",
                         "）保留结论。", "”保留引文。", '"保留引号后的原文。', "sample_token=128"):
                assert text in archive["snippet"]
            answer = {"summary": specs, "findings": [
                {"claim": claim, "source": row["source"], "kind": row["kind"],
                 "evidence_id": row["evidence_id"], "url": "https://invented.example.test/"}
                for row, claim in ((archive, specs), (web, web["title"]))
            ]}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), eid, constitution=f"见 {web_url}")
    assert calls == [1536, 6144]
    assert result["summary"] == result["findings"][0]["claim"] == specs
    assert [item["url"] for item in result["findings"]] == [xhs_url, web_url]
    assert [item["url"] for item in result["web_sources"]] == [web_url]
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]
    assert json.loads(row["meta_json"])["probe"] == result


def test_probe_redacts_brave_and_tavily_credentials_before_clipping(settings, db, http):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    event_id = entry(db, "credential-at-snippet-cap")
    fact = "电池通过认证。"
    credential = 'api_key = "DEMO_CLIP"'
    snippet = f"{'实' * (900 - len(credential))} {credential} {fact} {'测' * 40}"
    assert snippet[899:901] == 'P"'
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [
            web_result("https://news.example.test/aurora", description=snippet),
        ]}},
        httpx.URL(TAVILY_URL).path: {"results": [web_result("https://example.test/aurora", content=snippet)]},
    })

    def check_snippets(rows):
        for row in rows:
            assert len(row["snippet"]) == 900
            assert fact in row["snippet"]
            assert "api_key" not in row["snippet"] and "DEMO_CLIP" not in row["snippet"]

    def send(body):
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora 电池", "Aurora 认证"]}
        else:
            rows = json.loads(body["messages"][1]["content"])["evidence"]
            assert [row["source"] for row in rows] == ["brave", "tavily"]
            check_snippets(rows)
            answer = {"summary": fact, "findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), event_id)

    assert [row["provider"] for row in result["web_sources"]] == ["brave", "tavily"]
    check_snippets(result["web_sources"])
    assert result["summary"] == fact


@pytest.mark.parametrize(("snippet", "saved_snippet", "gateway_snippet"), [
    # The provider's 900-character snippet ends before the closing quote.
    pytest.param("实" * 877 + ' auth="Bearer DEMO_CLIP', "实" * 877, "实" * 877, id="truncated-bearer"),
    pytest.param('Aurora\u200bapi_key=\u200b"DEMO_CLIP"', "Aurora", "Aurora", id="zero-width-separator"),
    pytest.param("…?cookie=lang=en;sid=DEMO_CLIP", "…", "…", id="cookie-session"),
    pytest.param('…?cookie=lang=en;sessionid="DEMO_QUOTED"', "…", "…", id="quoted-cookie-session"),
    pytest.param("'https://example.test/brief?token=DEMO_CLIP'说明电池通过认证。",
                 "'https://example.test/brief'说明电池通过认证。", "''说明电池通过认证。", id="quoted-url"),
])
def test_probe_scrubs_provider_snippets_before_saving_and_sending(settings, db, http,
                                                               snippet, saved_snippet, gateway_snippet):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token")
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [
            web_result("https://example.test/aurora", description=snippet),
        ]}},
    })
    event_id = entry(db, "provider-snippet")
    requests = []

    def send(body):
        requests.append(body["messages"][1]["content"])
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora 电池", "Aurora 认证"]}
        else:
            answer = {"findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    probe_event(settings, db, None, Analyzer(settings, None, send), event_id)

    _, synthesis_request = requests
    assert "DEMO_" not in synthesis_request and "sessionid" not in synthesis_request
    [evidence] = json.loads(synthesis_request)["evidence"]
    assert evidence["snippet"] == gateway_snippet
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (event_id,))[0]
    [source] = json.loads(row["meta_json"])["probe"]["web_sources"]
    assert source["snippet"] == saved_snippet


@pytest.mark.parametrize(("private_text", "saved_chat_text", "saved_web_text", "gateway_web_text"), [
    pytest.param("Authorization: Bearer DEMO_HEADER\nCookie: session=DEMO_SESSION", "", "", "", id="bearer-and-cookie"),
    pytest.param('…?cookie=lang=en;sessionid="DEMO_QUOTED"', "…", "…", "…", id="quoted-cookie-session"),
    pytest.param('path="/login?token=" password="DEMO_PASSWORD"',
                 'path="/login"', 'path="/login"', 'path="/login"', id="empty-query-token"),
    pytest.param("GET /login?password=blue,green HTTP/1.1", "GET /login HTTP/1.1", "GET /login HTTP/1.1",
                 "GET /login HTTP/1.1", id="comma-in-query-password"),
    pytest.param("/login?token=DEMO_QUERY,Authorization: Bearer DEMO_HEADER", "/login,", "/login,", "/login,",
                 id="query-token-before-header"),
    pytest.param("/login?q=1,Authorization: Bearer DEMO_HEADER", "/login,", "/login?q=1,", "/login",
                 id="ordinary-query-before-header"),
    pytest.param('/login?token=DEMO_QUERY,password="DEMO_PASS"', "/login,", "/login,", "/login,",
                 id="query-token-before-password"),
    pytest.param('/login?token=DEMO_QUERY,"password=""DEMO_PASS"""', '/login,""', '/login,""', '/login,""',
                 id="csv-doubled-password-quotes"),
    pytest.param('"password="" demo passphrase"""', '""', '""', '""', id="csv-password-leading-space"),
    pytest.param("/login?q=1,Cookie: sid=DEMO_SESSION,401", "/login,,401", "/login?q=1,,401", "/login,,401",
                 id="csv-cookie-before-http-status"),
    pytest.param('token="" b=""', 'b=""', 'b=""', 'b=""', id="separate-empty-quotes"),
    pytest.param('token="" some prose b=""', 'some prose b=""', 'some prose b=""', 'some prose b=""',
                 id="separate-empty-quotes-with-prose"),
    pytest.param('password=" demo passphrase"', "", "", "", id="double-quoted-password"),
    pytest.param("password=' demo passphrase'", "", "", "", id="single-quoted-password"),
    pytest.param(
        'Authorization: Digest username="alice", realm="api", nonce="n1", uri="/v1", '
        'qop=auth, nc=00000001, cnonce="c1", response="DEMO_DIGEST"',
        "", "", "", id="digest-header",
    ),
    pytest.param("X-Subscription-Token: DEMO_BRAVE_KEY", "", "", "", id="brave-header"),
    pytest.param("Authorization: AWS4-HMAC-SHA256 Credential=DEMO_CREDENTIAL, Signature=DEMO_SIGNATURE", "", "", "",
                 id="aws4-header"),
])
def test_probe_scrubs_credentials_before_saving_and_sending(settings, db, http, clock, private_text, saved_chat_text,
                                                            saved_web_text, gateway_web_text):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token")
    before = "Aurora 电池通过认证。"
    after = "The cookie example describes how authorization works."
    snippet = f"{before}\n{private_text}\n{after}"
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [
            web_result("https://example.test/aurora", description=snippet),
        ]}},
    })
    raw(db, clock.at, "qq_group", "tech", "credentials", snippet)
    event_id = entry(db, "credentials")
    requests = []

    def send(body):
        requests.append(body["messages"][1]["content"])
        answer = {"queries": ["Aurora 电池", "Aurora 认证"]} if body["max_tokens"] == 1536 else {"findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    probe_event(settings, db, None, Analyzer(settings, None, send), event_id)

    for request in requests:
        for fragment in ("DEMO_", "sessionid", "demo passphrase", "blue", ",green"):
            assert fragment not in request
    _, synthesis_request = requests
    evidence = {item["kind"]: item["snippet"] for item in json.loads(synthesis_request)["evidence"]}
    assert evidence == {
        "local_chat": f"{before}\n{saved_chat_text}\n{after}",
        "web_brave": " ".join(f"{before} {gateway_web_text} {after}".split()),
    }
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (event_id,))[0]
    saved_probe = json.loads(row["meta_json"])["probe"]
    [chat] = saved_probe["chat_highlights"]
    [web] = saved_probe["web_sources"]
    assert chat["snippet"] == evidence["local_chat"]
    assert web["snippet"] == " ".join(f"{before} {saved_web_text} {after}".split())


@pytest.mark.parametrize(("private_text", "private_fragments"), [
    pytest.param('api_key=\u2060"DEMO_CLIP"', ("DEMO_CLIP",), id="word-joiner"),
    pytest.param("https://example.test/L'Équipe/项目/internal-board#DEMO_REF",
                 ("'Équipe", "DEMO_REF"), id="unicode-apostrophe"),
])
def test_gateway_scrubs_local_evidence(settings, db, http, clock, private_text, private_fragments):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    fact = "Aurora 电池通过认证。"
    raw(db, clock.at, "coolapk", "tech", "private-evidence", f"{fact}\n{private_text}")
    event_id = entry(db, "local-evidence")
    requests = []

    def send(body):
        requests.append(body["messages"][1]["content"])
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora 电池", "Aurora 认证"]}
        else:
            answer = {"summary": fact, "findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    probe_event(settings, db, None, Analyzer(settings, None, send), event_id)

    _, synthesis_request = requests
    for fragment in private_fragments:
        assert fragment not in synthesis_request
    [archive] = json.loads(synthesis_request)["evidence"]
    assert archive["kind"] == "local_archive"
    assert archive["title"] == archive["snippet"] == fact


@pytest.mark.parametrize("prefix", ["https://host.example/", "https://example.test/O'Brien/"])
def test_gateway_snippet_drops_unicode_url_at_excerpt_boundary(settings, db, http, clock, prefix):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    event_id = entry(db, "unicode-excerpt")
    private_path = "项目/简报/internal-board#DEMO_REF"
    fact = "Aurora 电池通过认证。"
    # Before redaction, the 1,000-character window would start inside the URL path.
    text = f"{'前文 ' * 80}{prefix}{private_path} " + "中" * (249 - len(private_path)) + fact + "后" * 1000
    raw(db, clock.at, "coolapk", "tech", "unicode-link", text)

    def send(body):
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora 电池", "Aurora 认证"]}
        else:
            payload = json.loads(body["messages"][1]["content"])
            [archive] = payload["evidence"]
            assert fact in archive["snippet"]
            for private in (prefix, "O'Brien", "项目", "简报", "internal-board", "DEMO_REF"):
                assert private not in archive["snippet"] and private not in archive["title"]
            answer = {"summary": fact, "findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer)}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), event_id)
    assert result["summary"] == fact


def test_probe_summary_strips_unlisted_url_and_retains_adjacent_cjk_fact(settings, db, http):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token")
    eid = entry(db, "adjacent-cjk")
    fact = "电池已经通过认证。"
    cited_url = "https://evidence.example.test/approved"
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [web_result(cited_url, fact)]}},
    })

    def send(body):
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora 电池", "Aurora 认证"]}
        else:
            answer = {"summary": f"//unlisted.example.test/mirror https://news.example.test/notice。{fact}",
                      "findings": []}
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer, ensure_ascii=False)}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), eid)

    assert result["summary"] == fact


def test_probe_summary_and_findings_are_grounded_in_cited_publication_dates(settings, db, http):
    settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1",
                           BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    eid = entry(db, "summary-links")
    brave_url = "https://news.example.test/aurora?edition=1&region=asia#notice"
    tavily_url = "https://other.example.test/aurora"
    title = "Aurora shipment notice"
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [
            web_result(brave_url, title, page_age="2026-03-12T22:05:00-07:00"),
        ]}},
        httpx.URL(TAVILY_URL).path: {"results": [
            web_result(tavily_url, title, published_date="Fri, 13 Mar 2026 03:00:00 GMT"),
        ]},
    })

    def send(body):
        if body["max_tokens"] == 1536:
            answer = {"queries": ["Aurora shipment notice", "Aurora shipping"]}
        else:
            evidence = json.loads(body["messages"][1]["content"])["evidence"]
            brave, tavily = evidence
            assert (brave["timestamp"], tavily["timestamp"]) == (
                "2026-03-12T22:05:00-07:00", "Fri, 13 Mar 2026 03:00:00 GMT",
            )
            brave_finding = {"kind": "web_brave", "source": "brave", "evidence_id": brave["evidence_id"],
                             "claim": f"{title} 于2026年3月12日发布。"}
            tavily_finding = {"kind": "web_tavily", "source": "tavily", "evidence_id": tavily["evidence_id"],
                              "claim": f"{title} 于2026年3月13日发布。"}
            answer = {
                "summary": (
                    f'[{title}](https://unlisted.test/forged(foo) "title") 于2026年3月12日发布。'
                    f"{title} https://unlisted.test/adjacent[公告](<{brave_url}>) "
                    f"'{brave_url}!'，{brave_url}?token=unlisted "
                    'https://unlisted.test/bare www.unlisted.test <https://unlisted.test/angle> '
                    '<a href="https://unlisted.test/html">公告</a>。'
                ),
                "findings": [
                    {**brave_finding, "kind": "web_tavily", "claim": title},
                    {**brave_finding, "source": "tavily", "claim": title},
                    {**brave_finding, "claim": tavily_finding["claim"]},
                    brave_finding, tavily_finding,
                ],
            }
        return {"finish_reason": "stop", "message": {"content": json.dumps(answer, ensure_ascii=False)}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), eid)
    assert result["summary"].startswith(f"{title} 于2026年3月12日发布。")
    assert result["summary"].count(f"(<{escape(brave_url)}>)") == 2
    assert "unlisted" not in result["summary"]
    assert [(row["kind"], row["source"], row["url"], row["claim"]) for row in result["findings"]] == [
        ("web_brave", "brave", brave_url, f"{title} 于2026年3月12日发布。"),
        ("web_tavily", "tavily", tavily_url, f"{title} 于2026年3月13日发布。"),
    ]
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]
    report_event = {"title": title, "summary": title, "key_points": [],
                    **_report_analysis_fields(json.loads(row["meta_json"]))}
    overview = {"highlights": [], "by_source": [{"source": "manual", "label": "投喂", "count": 1, "summary": title}]}
    markdown = _report_markdown("2026-12-02", title, overview, {"manual": [report_event]})
    assert f"> 主动深挖补充：{result['summary']}" in markdown
    assert "unlisted" not in markdown


@pytest.mark.parametrize("gateway_configured", [False, True])
def test_probe_returns_deterministic_evidence_without_a_working_gateway(settings, db, notes, clock,
                                                                       gateway_configured):
    if gateway_configured:
        settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    eid = entry(db, "fallback")
    update_entities(db, ("Aurora",), "发布会", event_id=eid)
    raw(db, clock.at, "coolapk", "产品动态", "only", "Aurora 发布安排公布。")
    raw(db, clock.at, "qq_group", "unrelated", "filler", "周末团购的最新进展。")
    attempts = []

    def fail(body):
        attempts.append(body["max_tokens"])
        raise httpx.ConnectError("offline")

    result = probe_event(settings, db, notes, Analyzer(settings, None, fail), eid)
    assert attempts == ([1536, 6144] if gateway_configured else [])
    assert result["queries"] == ["Aurora 发布安排", "Aurora"]
    assert result["counts"] == {"local_chat": 0, "local_archive": 1, "web": 0}
    assert result["findings"] == [{"claim": "Aurora 发布安排公布。", "source": "coolapk", "kind": "local_archive", "url": ""}]
    assert "本地存档 1 条" in result["summary"]
    assert result["chat_highlights"] == result["web_sources"] == []


@pytest.mark.parametrize("gateway_configured", [False, True])
def test_probe_caps_fallback_findings_at_eight(settings, db, http, clock, gateway_configured):
    settings.values.update(BRAVE_API_KEY="brave-token", TAVILY_API_KEY="tavily-token")
    if gateway_configured:
        settings.values.update(MAGPIE_API_KEY="gateway-token", MAGPIE_BASE_URL="https://gateway.test/v1")
    eid = entry(db, "fallback-cap")
    for index in range(8):
        raw(db, clock.at, "coolapk", "news", str(index), f"Aurora 发布安排记录 {index}")
    http.routes.update({
        httpx.URL(BRAVE_URL).path: {"web": {"results": [web_result("https://news.example.test/aurora")]}},
        httpx.URL(TAVILY_URL).path: {"results": [web_result("https://tavily.example.test/aurora")]},
    })

    def send(body):
        if body["max_tokens"] == 6144:
            raise httpx.ConnectError("offline")
        return {"finish_reason": "stop", "message": {"content": json.dumps({"queries": ["Aurora 发布安排", "Aurora"]})}}

    result = probe_event(settings, db, None, Analyzer(settings, None, send), eid)
    assert result["counts"] == {"local_chat": 0, "local_archive": 8, "web": 2}
    assert len(result["findings"]) == 8
    assert {row["kind"] for row in result["findings"]} == {"local_archive"}
    assert len(result["web_sources"]) == 2


@pytest.mark.parametrize(("trigger", "score", "conflict", "corroborated", "deep"), [
    ("manual", 0.60, False, False, True), ("auto", 0.80, False, False, True),
    ("auto", 0.70, True, False, True), ("auto", 0.79, False, True, False),
])
def test_probe_deep_web_mode_depends_on_trigger_score_and_conflicts(
    settings, db, notes, monkeypatch, trigger, score, conflict, corroborated, deep,
):
    consolidation = {"distinct_sources": 2 if corroborated else 1}
    if conflict:
        consolidation["verification"] = {"conflicts": [{"point": "发布时间"}]}
    eid = entry(db, "deep", score=score, meta={"consolidation": consolidation})
    seen = []
    monkeypatch.setattr(WebSearchRouter, "search", lambda self, queries, *, deep: seen.append(deep) or [])
    result = probe_event(settings, db, notes, None, eid, trigger=trigger)
    assert seen == [deep]
    assert result["trigger"] == trigger


def test_auto_probe_preserves_manual_probe_written_during_retrieval(settings, db, clock, monkeypatch):
    eid = entry(db, "auto-manual-race", meta={"consolidation": {"distinct_sources": 2}})
    manual = {}

    def search(_router, _queries, *, deep):
        if not deep:
            clock.at += timedelta(seconds=1)
            manual.update(probe_event(settings, db, None, None, eid, trigger="manual"))
        return []

    monkeypatch.setattr(WebSearchRouter, "search", search)
    result = probe_event(settings, db, None, None, eid, trigger="auto")
    assert result is None
    assert manual["trigger"] == "manual"
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]
    assert json.loads(row["meta_json"]) == {"consolidation": {"distinct_sources": 2}, "probe": manual}


@pytest.mark.parametrize(("trigger", "offset_hours", "preserved"), [
    ("manual", -26, False), ("manual", -23, True), ("manual", 0, True),
    ("auto", 1, True), ("auto", 0, True), ("auto", -23, True), ("auto", -24, False),
])
def test_auto_probe_checks_live_trigger_and_cooldown_at_commit(settings, db, clock, monkeypatch,
                                                             trigger, offset_hours, preserved):
    eid = entry(db, "auto-cooldown-race", meta={"consolidation": {"distinct_sources": 2}})
    stamp = (clock.at + timedelta(hours=offset_hours)).astimezone(timezone(timedelta(hours=8)))
    live = {"probed_at": stamp.isoformat(), "trigger": trigger, "summary": "Live probe"}

    def search(_router, _queries, *, deep):
        db.execute("UPDATE events SET meta_json=json_set(meta_json,'$.probe',json(?)) WHERE memory_id=?",
                   (json.dumps(live), eid))
        return []

    monkeypatch.setattr(WebSearchRouter, "search", search)
    result = probe_event(settings, db, None, None, eid, trigger="auto")
    if preserved:
        assert result is None
    else:
        assert result["trigger"] == "auto"
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]
    assert json.loads(row["meta_json"])["probe"] == (live if preserved else result)


def test_digest_budget_can_refresh_a_26_hour_old_manual_probe(settings, db, clock):
    settings.values["ACTIVE_SEARCH_MAX_PER_DIGEST"] = "1"
    old_probe = {"trigger": "manual", "probed_at": (clock.at - timedelta(hours=26)).isoformat()}
    old = entry(db, "manual-expired", meta={"probe": old_probe})
    new = entry(db, "unprobed")
    reports = [{"memory_id": eid, "highlighted": True} for eid in (old, new)]

    assert select_probe_candidates(settings, db, None, reports) == reports[:1]
    refreshed = probe_digest_events(settings, db, None, None, reports)

    assert list(refreshed) == [old]
    assert (refreshed[old]["trigger"], refreshed[old]["probed_at"]) == ("auto", clock.at.isoformat())
    row = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (old,))[0]
    assert json.loads(row["meta_json"])["probe"] == refreshed[old]


@pytest.mark.parametrize(("peer_status", "age_hours", "same_topic"), [
    ("merged", 1, True), ("active", 26, True), ("active", 1, False),
])
def test_topic_cooldown_ignores_inactive_expired_or_unrelated_probes(settings, db, notes, clock,
                                                                    peer_status, age_hours, same_topic):
    topic_id = stable_id("topic", "live")
    other_topic_id = stable_id("topic", "other")
    notes.write(topic_id, "topics", "Live topic", "", "Timeline", slug="shared")
    notes.write(other_topic_id, "topics", "Another topic", "", "Timeline", slug="shared")
    event_id = entry(db, "current", meta={"story_link": {"topic_id": topic_id, "topic_slug": "shared"}})
    earlier = entry(db, "peer", meta={
        "story_link": {"topic_id": topic_id if same_topic else other_topic_id, "topic_slug": "shared"},
        "probe": {"trigger": "manual", "probed_at": (clock.at - timedelta(hours=age_hours)).isoformat()},
    })
    db.execute("UPDATE events SET status=? WHERE memory_id=?", (peer_status, earlier))
    reports = [{"memory_id": event_id, "highlighted": True}]

    assert select_probe_candidates(settings, db, notes, reports) == reports
    assert probe_event(settings, db, notes, None, event_id, trigger="auto")["trigger"] == "auto"


@pytest.mark.parametrize(("pending_link", "winner_link", "winner_trigger"), [
    ("explicit", "explicit", "manual"),
    ("explicit", "slug-only", "auto"),
    ("empty-id", "explicit", "auto"),
])
def test_auto_probe_checks_topic_cooldown_after_concurrent_probe(settings, db, notes, monkeypatch, clock,
                                                                 pending_link, winner_link, winner_trigger):
    topic_id = stable_id("topic", "concurrent")
    notes.write(topic_id, "topics", "Aurora 时间线", "", "Timeline", slug="concurrent")
    links = {
        "explicit": {"topic_id": topic_id, "topic_slug": "old-slug"},
        "slug-only": {"topic_slug": "concurrent"},
        "empty-id": {"topic_id": "", "topic_slug": "concurrent"},
    }
    coverage = {"distinct_sources": 2}
    pending = entry(db, "pending", meta={"story_link": links[pending_link], "consolidation": coverage})
    winner_id = entry(db, "winner", title="Aurora 认证确认",
                      meta={"story_link": links[winner_link], "consolidation": coverage})
    auto_searching, winner_committed = Event(), Event()

    def search(_router, queries, *, deep):
        if queries == ["Aurora 发布安排"]:
            auto_searching.set()
            assert winner_committed.wait(timeout=10)
        return []

    monkeypatch.setattr(WebSearchRouter, "search", search)
    reports = [{"memory_id": pending}]
    with ThreadPoolExecutor(max_workers=1) as executor:
        digest = executor.submit(probe_digest_events, settings, db, notes, None, reports)
        try:
            assert auto_searching.wait(timeout=10)
            winner = probe_event(settings, db, notes, None, winner_id, trigger=winner_trigger)
            assert (winner["trigger"], winner["probed_at"]) == (winner_trigger, clock.at.isoformat())
        finally:
            winner_committed.set()
        assert digest.result(timeout=10) == {}

    rows = db.rows("SELECT memory_id, meta_json FROM events")
    saved = {row["memory_id"]: json.loads(row["meta_json"]).get("probe") for row in rows}
    assert saved == {pending: None, winner_id: winner}
    assert select_probe_candidates(settings, db, notes, reports) == []


@pytest.mark.parametrize("changed_field", ["title", "summary", "key_points"])
@pytest.mark.parametrize("trigger", ["manual", "auto"])
def test_probe_aborts_when_reanalysis_changes_event_text(settings, db, monkeypatch, changed_field, trigger):
    original = {"title": "Aurora 发布安排", "summary": "Aurora 发布会筹备中。", "key_points": ["等待发布会日期。"]}
    new_text = "Aurora 正式确定发布时间。"
    revised = {**original, changed_field: [new_text] if changed_field == "key_points" else new_text}
    meta = {"consolidation": {"distinct_sources": 2}}
    eid = entry(db, "reanalyzed-during-probe", meta=meta, **original)

    def search(_router, _queries, *, deep):
        db.update_event(eid, revised["title"], revised["summary"], 0.75, [], key_points=revised["key_points"],
                        meta={"reanalyzed": True})
        return []

    monkeypatch.setattr(WebSearchRouter, "search", search)

    assert probe_event(settings, db, None, None, eid, trigger=trigger) is None
    row = db.rows("SELECT title,summary,key_points,meta_json FROM events WHERE memory_id=?", (eid,))[0]
    live_meta = json.loads(row.pop("meta_json"))
    assert live_meta["reanalyzed"] is True
    assert "probe" not in live_meta
    row["key_points"] = json.loads(row["key_points"])
    assert row == revised


def test_probe_leaves_inactive_and_missing_events_without_http_or_writes(settings, db, notes, http):
    eid = entry(db, "inactive")
    db.execute("UPDATE events SET status='merged' WHERE memory_id=?", (eid,))
    assert probe_event(settings, db, notes, None, eid) is None
    assert probe_event(settings, db, notes, None, "missing") is None
    assert http.calls == []
    assert json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]["meta_json"]) == {}


def test_probe_avoids_writes_when_event_is_deactivated_during_search(settings, db, notes, monkeypatch):
    eid = entry(db, "will-merge")

    def search(_router, _queries, *, deep):
        db.execute("UPDATE events SET status='merged' WHERE memory_id=?", (eid,))
        return []

    monkeypatch.setattr(WebSearchRouter, "search", search)
    assert probe_event(settings, db, notes, None, eid) is None
    assert json.loads(db.rows("SELECT meta_json FROM events WHERE memory_id=?", (eid,))[0]["meta_json"]) == {}


def test_digest_skips_failed_and_uncommitted_probes(settings, db, notes, monkeypatch):
    calls = []

    def run(_settings, _db, _notes, _analyzer, event_id, *, trigger, constitution):
        calls.append((event_id, trigger, constitution))
        if event_id == "first":
            raise RuntimeError("unexpected")
        if event_id == "second":
            return None
        return {"summary": event_id}

    monkeypatch.setattr(probe, "probe_event", run)
    events = [{"memory_id": event_id, "highlighted": True} for event_id in ("first", "second", "third", "fourth")]
    result = probe_digest_events(settings, db, notes, None, events, constitution="偏好资料")
    assert calls == [(event_id, "auto", "偏好资料") for event_id in ("first", "second", "third")]
    assert result == {"third": {"summary": "third"}}
