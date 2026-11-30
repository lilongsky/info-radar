import json
from dataclasses import replace
from unittest.mock import Mock

import pytest

from app.db import stable_id
from app.memory.markdown_store import MarkdownStore
from app.memory.retriever import MemoryHit, MemoryQuery, MemoryRetriever
from app.pipeline.analyze import (BILIBILI_GUIDANCE, CHAT_GROUP_SYSTEM, REPORT_SYSTEM, SYSTEM, Analysis, Analyzer,
                                  _local_analyze, _parse_json_object)
from app.pipeline.chat_distill import CHAT_MAP_SYSTEM, ChatTopic, build_map_batches, map_chat_batches, reduce_chat_topics
from app.pipeline.grounding import check_grounding, grounded_entities
from app.pipeline.sanitize import llm_content
from app.schemas import CollectedItem


def _answer(title, summary, *, points=(), entities=()):
    return {"finish_reason": "stop", "message": {"content": json.dumps({
        "title": title, "summary": summary, "key_points": points, "entities": entities, "score": 0.81,
    }, ensure_ascii=False)}}


@pytest.fixture
def online(settings):
    return replace(settings, values={**settings.values, "MAGPIE_API_KEY": "test"})


@pytest.mark.parametrize("wrapper", ["```json\n{}\n```", "```\r\n{}\r\n```", "结果如下\n{}\n完毕", "{}"])
def test_structured_answer_recovers_trailing_commas_without_modifying_strings(wrapper):
    payload = r'{"topics": [{"text": "保留 , }、, ] 和 \"引号\" 以及 \\ ,]",}, ], }'
    assert _parse_json_object(wrapper.format(payload)) == {"topics": [{"text": '保留 , }、, ] 和 "引号" 以及 \\ ,]'}]}


@pytest.mark.parametrize("payload", ['{"topics":[,]}', '{"topics":[1,,]}', '```json\n[{"topics":[]},]\n```'])
def test_structured_answer_still_rejects_invalid_or_non_object_payload(payload):
    with pytest.raises(ValueError):
        _parse_json_object(payload)


@pytest.mark.parametrize("channel,raw,foreign,answer,anchor", [
    ("广州奥体优托邦", "泰国后摇大团 INSPIRATIVE 2026 中国巡演官宣\n12月12日广州双专场",
     "COP31 气候谈判", _answer("COP31 气候谈判失败", "B站视频梳理安塔利亚闭幕乱局。",
                               points=("封面文字提到非洲代表",), entities=("COP31",)), "INSPIRATIVE"),
    ("EMS中国邮政速递物流", "谁在我身上安监控了？！\n内含EMS寄件福利", "大肥鱼你真的是串麻了",
     _answer("EMS 寄件福利与大肥鱼二创", "EMS 推文提到寄件福利，B 站字幕是女仆对白。",
             points=("热门评论讨论二创",), entities=("大肥鱼", "EMS")), "EMS"),
], ids=["wechat-tour-vs-cop31", "wechat-ems-vs-animation"])
def test_analysis_uses_only_current_items_even_when_recall_finds_another_source(
    online, db, item, monkeypatch, channel, raw, foreign, answer, anchor,
):
    db.ingest([(CollectedItem.model_validate({**item, "source": "bilibili", "content": f"{anchor} {foreign}",
                                              "extra": {"subtitle_text": f"{foreign}字幕"}}), "")])
    notes = MarkdownStore(online.memory, db)
    notes.write(stable_id("pref"), "preferences", anchor + "偏好", anchor, "重视来源明确的公告")
    notes.write(stable_id("old-topic"), "topics", anchor + "旧主题", anchor, f"历史记录：{foreign}")
    settings = replace(online, values={**online.values, "MEMORY_VECTOR_ENABLED": "true"})
    vectors = Mock()
    vectors.search.return_value = [{"id": "old-video", "payload": {"title": foreign, "text": "视频字幕"}}]
    memory = MemoryRetriever(settings, db, notes, vectors)
    assert {source for hit in memory.retrieve(MemoryQuery(anchor)) for source in hit.sources} == {
        "markdown_index", "sqlite_fts5", "qdrant_vector",
    }
    vectors.search.reset_mock()
    fts = Mock(side_effect=AssertionError("analysis queried full-text history"))
    monkeypatch.setattr(db, "search", fts)
    send = Mock(return_value=answer)
    rows = [{**item, "source": "wechat_mp", "channel_name": channel, "content": raw}]

    result = Analyzer(settings, memory, send).analyze(rows, "优先一手来源")

    assert result == _local_analyze(rows)
    assert result.entities == () and foreign not in result.summary
    messages = send.call_args.args[0]["messages"]
    payload = json.loads(messages[1]["content"])
    assert set(payload) == {"items", "preferences"}
    assert foreign not in messages[1]["content"] and raw in payload["items"]
    assert "优先一手来源" in payload["preferences"] and "重视来源明确的公告" in payload["preferences"]
    assert messages[0]["content"] == SYSTEM
    assert all(word not in SYSTEM for word in ("B 站", "封面文字", "字幕", "热门评论"))
    fts.assert_not_called()
    vectors.search.assert_not_called()


def test_unrelated_output_without_platform_markers_falls_back(online, item):
    rows = [{**item, "source": "wechat_mp", "content": "INSPIRATIVE 后摇巡演\n广州双专场已官宣"}]
    memory = Mock()
    memory.retrieve.return_value = [MemoryHit("external", "安塔利亚气候谈判", "COP31 是气候大会", ("sqlite_fts5",))]
    send = Mock(return_value=_answer("安塔利亚气候谈判", "COP31 会议未通过两份草案。"))

    assert Analyzer(online, memory, send).analyze(rows) == _local_analyze(rows)
    assert "安塔利亚" not in send.call_args.args[0]["messages"][1]["content"]


def test_quoted_question_in_summary_does_not_cut_off_source_facts(online, item):
    rows = [{**item, "source": "wechat_mp", "channel_name": "EMS中国邮政速递物流",
             "content": "谁在我身上安监控了？！\n内含EMS寄件福利"}]
    summary = "EMS公众号发布《谁在我身上安监控了？！》，并注明内含EMS寄件福利。"
    send = Mock(return_value=_answer("EMS公众号推送寄件福利", summary))

    assert Analyzer(online, Mock(retrieve=Mock(return_value=[])), send).analyze(rows).summary == summary


@pytest.mark.parametrize("source,body,channel,answer,system", [
    ("manual", "The Atlas team rolled out a new search cache. Requests now finish 30% faster in local tests.",
     "Engineering", _answer("Atlas search gets a new cache", "Local tests show a 30% speedup for Atlas requests.",
                            points=("New search cache rolled out", "Requests ran 30% faster"), entities=("Atlas",)), SYSTEM),
    ("wechat_mp", "广州公布国际灯光节将于12月4日举办，地点为花城广场，实行预约入场。", "广州发布",
     _answer("广州国际灯光节12月4日开幕", "灯光节将在花城广场举行，观众需预约入场。",
             points=("12月4日开幕", "花城广场需预约"), entities=("花城广场",)), SYSTEM),
    ("qq_group", "[14:04 张三]: 支持动态批处理的推理引擎新版上线。\n[14:06 李四]: 压测吞吐提高三成，尾延迟仍待确认。",
     "推理工具讨论群", _answer("推理引擎动态批处理压测", "群内实测吞吐增加三成。尾延迟还要验证。",
                            points=("动态批处理已随新版上线", "尾延迟表现未确认"), entities=("推理引擎",)), CHAT_GROUP_SYSTEM),
], ids=["english-rewrite", "chinese-rewrite", "chat-slice"])
def test_grounding_accepts_normal_paraphrases(online, item, source, body, channel, answer, system):
    send = Mock(return_value=answer)
    rows = [{**item, "source": source, "channel_name": channel, "content": body}]
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send).analyze(rows)

    expected = json.loads(answer["message"]["content"])
    assert result.title == expected["title"] and result.summary == expected["summary"]
    assert result.key_points == tuple(expected["key_points"]) and result.entities == tuple(expected["entities"])
    assert result.score == expected["score"]
    assert send.call_args.args[0]["messages"][0]["content"] == system


def test_analysis_discards_unrelated_key_points_and_unmentioned_entities(online, item):
    rows = [{**item, "source": "wechat_mp", "content": "广州奥体优托邦发布泰国乐队 INSPIRATIVE 巡演。\n12月12日有广州双专场。"}]
    send = Mock(return_value=_answer("INSPIRATIVE 巡演官宣", "泰国乐队将于12月12日开广州双专场。",
                                    points=("12月12日有广州双专场", "安塔利亚未通过两份气候草案"),
                                    entities=("INSPIRATIVE", "COP31", "安塔利亚")))
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send).analyze(rows)

    assert result.title == "INSPIRATIVE 巡演官宣" and result.score == 0.81
    assert result.entities == ("INSPIRATIVE",)
    assert not any("安塔利亚" in point for point in result.key_points)


def test_bilibili_guidance_uses_current_group_source(online, item):
    memory = Mock(retrieve=Mock(return_value=[]))
    analyzer = Analyzer(online, memory)
    wechat = {**item, "source": "wechat_mp", "channel_id": "discovery"}
    video = {**item, "source": "bilibili", "extra": {"cover_ocr": "新设备实测", "subtitle_text": "延迟降低"}}

    assert BILIBILI_GUIDANCE not in analyzer._prepare_analysis([wechat]).system
    prepared = analyzer._prepare_analysis([wechat, video])
    assert prepared.system == SYSTEM + BILIBILI_GUIDANCE
    assert "封面文字：新设备实测" in prepared.text and "字幕摘录：延迟降低" in prepared.text


@pytest.mark.parametrize(("title", "summary"), [
    ("EMS 寄件福利", "EMS 宣布关闭全国网点。"),
    ("EMS 宣布关闭全国网点", "推文提到 EMS 寄件福利。"),
    ("EMS 寄件福利", "推文提到 EMS 寄件福利。安塔利亚未通过两份气候草案。"),
    ("EMS 寄件福利", "推文提到 EMS 寄件福利；EMS 宣布关闭全国网点。"),
    ("蓝海资料站公布裁员名单", "推文提到 EMS 寄件福利。"),
    ("蓝海资料站公布裁员名单", "蓝海资料站公布裁员名单。"),
], ids=["single-word-summary", "single-word-title", "second-sentence", "second-sentence-with-keyword",
        "channel-only-title", "channel-only-title-and-summary"])
def test_analysis_rejects_unsupported_title_or_summary(online, item, title, summary):
    rows = [{**item, "source": "wechat_mp", "channel_name": "蓝海资料站",
             "content": "谁在我身上安监控了？！\n内含EMS寄件福利"}]
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=_answer(title, summary)))

    assert analyzer.analyze(rows) == _local_analyze(rows)


@pytest.mark.parametrize("second_line", ["蓝牙连接更稳定", "安塔利亚未通过两份气候草案"],
                         ids=["supported", "unrelated"])
def test_analysis_checks_each_title_line_before_flattening(online, item, second_line):
    rows = [{**item, "content": "新版固件修复待机耗电。\n蓝牙连接更稳定。"}]
    title = "新版固件修复待机耗电"
    answer = _answer(f"{title}\n{second_line}", "新版固件修复了待机耗电。")
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    if second_line == "蓝牙连接更稳定":
        assert result.title == f"{title} {second_line}" and result.score == 0.81
    else:
        assert result == _local_analyze(rows)


def test_analysis_scrubs_key_point_with_a_single_shared_keyword(online, item):
    rows = [{**item, "content": "EMS 寄件福利今日上线。活动期间可领取寄件优惠券。"}]
    good_points = ("EMS 寄件福利今日上线", "活动期间可领取寄件优惠券")
    answer = _answer("EMS 寄件福利", "活动期间可领取寄件优惠券。",
                     points=(*good_points, "EMS 宣布关闭全国网点"))
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result.score == 0.81
    assert result.key_points == good_points


@pytest.mark.parametrize("separator", ["。", "\n", "．"], ids=["punctuation", "newline", "fullwidth-period"])
def test_analysis_scrubs_key_point_with_an_unsupported_second_sentence(online, item, separator):
    rows = [{**item, "content": "新版固件修复待机耗电。蓝牙连接变得更稳定。"}]
    good_points = ("新版固件修复待机耗电", "蓝牙连接变得更稳定")
    bad_point = f"新版固件修复待机耗电{separator}安塔利亚未通过两份气候草案。"
    answer = _answer("新版固件更新", "新版固件修复待机耗电。", points=(*good_points, bad_point))
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result.score == 0.81
    assert result.key_points == good_points


@pytest.mark.parametrize(("title", "summary"), [
    ("广州国际灯光节12月14日开幕", "广州国际灯光节免费预约入场。"),
    ("广州国际灯光节开放预约", "广州国际灯光节改于12月14日在花城广场开放。"),
    ("广州国际灯光节开放预约", "广州国际灯光节门票80元且无需预约。"),
    ("广州国际灯光节开放预约", "广州国际灯光节的预约人数增加80%。"),
], ids=["changed-title-date", "changed-summary-date", "invented-price", "invented-percentage"])
def test_analysis_blocks_unsupported_measurements_in_title_and_summary(online, item, title, summary):
    rows = [{**item, "content": "广州国际灯光节12-4在花城广场举办，免费预约入场，现场配有80名志愿者。"}]
    answer = _answer(title, summary)
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer))

    assert analyzer.analyze(rows) == _local_analyze(rows)


def test_analysis_accepts_equivalent_dates_prices_and_percentages_and_scrubs_wrong_points(online, item):
    rows = [{**item, "content": "设备展定于12-4开放，设备展门票八十元。\n新版检索吞吐提升三成。"}]
    good_points = ("设备展门票￥80", "新版检索吞吐提升30%")
    summary = "设备展门票￥80。新版检索吞吐提升30%。"
    answer = _answer("设备展十二月四日开放", summary,
                     points=(*good_points, "设备展门票88元", "设备展将于12月14日开放"))
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result.title == "设备展十二月四日开放"
    assert result.summary == summary and result.score == 0.81
    assert result.key_points == good_points


@pytest.mark.parametrize(("fact", "original", "equivalent", "changed"), [
    ("门票为{}", "$80", "80美元", "$99"),
    ("门票为{}", "¥80", "80元", "¥99"),
    ("门票为{}", "€80", "80欧元", "€99"),
    ("门票为{}", "£80", "80英镑", "£99"),
    ("门票为{}", "80美元", "$80", "99美元"),
    ("门票为{}", "200刀", "200 美元", "201 美元"),
    ("门票为{}", "200 刀", "200美元", "200元"),
    ("门票为{}", "200美刀", "200 美元", "200欧元"),
    ("门票为{}", "200美元", "200美刀", "201 刀"),
    ("门票为{}", "200刀套餐", "200美元套餐", "201 美元套餐"),
    ("门票为{}", "100刀赠金", "100美元赠金", "101 美元赠金"),
    ("门票为{}", "80块钱", "80元", "80美元"),
    ("门票为{}", "80 块", "80 RMB", "81 元"),
    ("门票为{}", "50块一个月", "50元/月", "51元/月"),
    ("门票为{}", "$80", "80美元", "€80"),
    ("门票为{}", "$80", "USD 80", "USD 99"),
    ("门票为{}", "USD 80", "$80", "80 EUR"),
    ("门票为{}", "80 USD", "80美元", "99 USD"),
    ("门票为{}", "CNY 80", "¥80", "RMB 99"),
    ("门票为{}", "80元", "80 RMB", "JPY 80"),
    ("门票为{}", "80 €", "80 EUR", "EUR 99"),
    ("门票为{}", "£80", "GBP 80", "GBP 99"),
    ("门票为{}", "80日元", "80 JPY", "CNY 80"),
    ("门票为{}", "HK$80", "80 HKD", "USD 80"),
    ("门票为{}", "＄８０．５０", "80.5美元", "＄９９．５０"),
    ("门票为{}", "$1,٢٣٤", "1234美元", "$1,٢٩٩"),
    ("定于{}举行", "2026年11月", "二〇二六年十一月", "2026年12月"),
    ("定于{}举行", "2026年11月12日", "2026年11月", "2026年12月"),
    ("定于{}举行", "2026-11", "2026年11月", "2026年12月"),
    ("定于{}举行", "2026年11月", "2026-11", "2026-12"),
    ("定于{}举行", "2026/11", "2026年11月", "2026/12"),
    ("定于{}举行", "2026-11-12", "2026/11", "2026年11月13日"),
], ids=["dollar", "yuan", "euro", "pound", "chinese-currency", "dao", "spaced-dao", "meidao", "to-meidao",
        "dao-plan", "dao-credit", "kuaiqian", "spaced-kuai", "kuai-monthly", "changed-currency", "usd-prefix",
        "usd-to-symbol", "usd-suffix", "cny", "rmb", "eur", "gbp", "jpy", "hkd", "fullwidth-decimal",
        "grouped-decimals", "year-month", "less-precise-date", "hyphen-to-chinese", "chinese-to-hyphen",
        "slash-to-chinese", "full-date-to-month"])
def test_analysis_checks_currency_amounts_and_year_month(online, item, fact, original, equivalent, changed):
    rows = [{**item, "content": f"设备展确认{fact.format(original)}。观众需提前在线预约。"}]
    title = "设备展预约安排"
    summary = f"设备展{fact.format(equivalent)}。"
    send = Mock(side_effect=[_answer(title, summary), _answer(title, f"设备展{fact.format(changed)}。")])
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send)

    result = analyzer.analyze(rows)
    assert result.summary == summary and result.score == 0.81
    assert analyzer.analyze(rows) == _local_analyze(rows)


@pytest.mark.parametrize(("original", "converted"), [("备有200刀片", "售价200美元"), ("备有200块硬盘", "售价200元")])
def test_grounding_does_not_treat_object_counts_as_currency(original, converted):
    evidence = f"设备组统计库存，确认{original}。"
    issue, _ = check_grounding(evidence, "设备组统计库存", [f"设备组确认库存中的设备{converted}。"], [])
    assert issue == "summary unsupported date or measurement"


@pytest.mark.parametrize(("summary", "issue"), [
    ("新版固件修复待机耗电。测试报告已确认修复。", None),
    ("新版固件修复待机耗电。值得进一步关注。", "summary lacks overlap with current material"),
    ("整体来看，这为后续选型提供了参考。新版固件修复待机耗电。", "summary lacks overlap with current material"),
    ("值得进一步关注。", "summary lacks overlap with current material"),
    ("值得进一步关注。后续仍有待观察。", "summary lacks overlap with current material"),
    ("新版固件修复待机耗电。总部停运。", "summary lacks overlap with current material"),
    ("新版固件修复待机耗电。建议在11月12日关注。", "summary unsupported date or measurement"),
    ("新版固件修复待机耗电。门票仅需200刀。", "summary unsupported date or measurement"),
    ("新版固件修复待机耗电。可关注字幕。", "summary unsupported video terminology"),
    ("新版固件修复待机耗电。可关注 BV1aa411A7Bz。", "summary unsupported video ID"),
])
def test_multisentence_summary_requires_grounding_for_each_sentence_by_default(summary, issue):
    evidence = "测试报告确认新版固件修复待机耗电。"
    assert check_grounding(evidence, "新版固件修复待机耗电", [summary], []) == (issue, [])


@pytest.mark.parametrize("version", ["v2026-11", "2026.11", "2026-11.1", "2026-11-rc1", "2026-11+build.1"])
def test_version_numbers_do_not_support_calendar_months(version):
    evidence = f"新版固件 {version} 正式发布。"
    issue, _ = check_grounding(evidence, "新版固件发布", ["新版固件于2026年11月正式发布。"], [])

    assert issue == "summary unsupported date or measurement"


@pytest.mark.parametrize(("body", "title", "summary"), [
    ("会议推迟，另行通知。", "会议推迟", "具体时间待定。"),
    ("Firmware release delayed.", "Firmware release", "The launch has been pushed back."),
    ("丝之歌情报于11月27号晚上11点发布。", "丝之歌情报发布", "丝之歌将于11月27日23:00发布情报。"),
    ("1550收了个最低配15 Pro。", "最低配15 Pro", "以1550元入手最低配15 Pro。"),
], ids=["chinese-deferment", "english-deferment", "equivalent-time", "price-shorthand"])
def test_analysis_keeps_normal_paraphrases_with_indirect_wording(online, item, body, title, summary):
    rows = [{**item, "content": body}]
    answer = _answer(title, summary)
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert (result.title, result.summary, result.score) == (title, summary, 0.81)


def test_non_bilibili_ocr_cover_text_is_grounded(online, item):
    rows = [{**item, "source": "xiaohongshu", "content": "",
             "ocr_text": "样机完成振动测试。\n封面印有双频无线通信设计。"}]
    summary = "封面文字写有双频无线通信设计。"
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])),
                      Mock(return_value=_answer("双频无线通信设计", summary))).analyze(rows)

    assert result.summary == summary and result.score == 0.81


@pytest.mark.parametrize(("source_id", "output_id", "accepted"), [
    ("", "BV1ab4y1X7ef", False),
    ("BV1ab4y1X7ef", "BV1ab4y1X7ef", True),
    ("BV1ab4y1X7ef", "BV1aB4y1X7ef", False),
    ("BV1ab4y1X7ef", "bv1ab4y1X7ef", False),
    ("ＢＶ１ａｂ４ｙ１Ｘ７ｅｆ", "BV1ab4y1X7ef", True),
], ids=["invented", "in-current-material", "changed-body-case", "changed-prefix-case", "nfkc-equivalent"])
def test_grounding_checks_video_id_next_to_chinese_case_sensitively(online, item, source_id, output_id, accepted):
    article = "新版固件已修复待机耗电"
    rows = [{**item, "content": f"{article}，详见{source_id}视频。" if source_id else article}]
    summary = f"{article}，详见{output_id}视频。"
    answer = _answer("新版固件修复待机耗电", summary)
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    if accepted:
        assert result.summary == summary and result.score == 0.81
    else:
        assert result == _local_analyze(rows)


@pytest.mark.parametrize(("extra", "attribution"), [
    ({"bvid": "BV1ab4y1X7ef", "hot_comments": [{"text": "新版固件已修复待机耗电"}]}, "字幕称"),
    ({"bvid": "BV1ab4y1X7ef", "subtitle_text": "新版固件已修复待机耗电"}, "热门评论确认"),
    ({"bvid": "BV1ab4y1X7ef", "cover_ocr": "新版固件已修复待机耗电"}, "封面画面显示"),
    ({"bvid": "BV1ab4y1X7ef", "hot_comments": [{"text": " "}]}, "热门评论确认"),
    ({"image_notes": [{"ocr_text": "新版固件已修复待机耗电"}]}, "B站视频的弹幕称"),
], ids=["missing-subtitles", "missing-comments", "missing-cover-vision", "empty-comments", "image-dynamic"])
def test_bilibili_analysis_checks_each_supplied_video_feature(online, item, extra, attribution):
    raw = "新版固件已修复待机耗电。"
    rows = [{**item, "source": "bilibili", "content": raw, "extra": extra},
            {**item, "source": "wechat_mp", "content": "新版固件发布，待机续航改善。"}]
    answer = _answer("新版固件修复待机耗电", f"{attribution}{raw}")
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer))

    assert analyzer.analyze(rows) == _local_analyze(rows)


def test_bilibili_analysis_accepts_supplied_subtitles_and_hot_comments(online, item):
    rows = [{**item, "source": "bilibili", "content": "新版固件已发布。",
             "extra": {"subtitle_text": "新版固件已修复待机耗电", "hot_comments": [{"text": "蓝牙续航有改善"}]}}]
    summary = "字幕提到新版固件修复待机耗电。热门评论称蓝牙续航有改善。"
    answer = _answer("新版固件修复待机耗电", summary)
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result.summary == summary and result.score == 0.81


@pytest.mark.parametrize("material", [
    {"ocr_text": "双频无线通信设计"},
    {"extra": {"image_notes": [{"ocr_text": "双频无线通信设计"}]}},
    {"extra": {"image_notes": [{"ocr_text": "双频无线通信设计", "vision_text": "样机设计图"}]}},
], ids=["standalone-ocr", "image-note-ocr", "image-note-with-vision"])
def test_bilibili_image_dynamic_accepts_cover_text_supported_by_ocr(online, item, material):
    rows = [{**item, "source": "bilibili", "channel_id": "dynamic", "content": "样机测试见图。", **material}]
    summary = "B站动态封面文字写有双频无线通信设计。"
    answer = _answer("双频无线通信设计", summary)
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result.summary == summary and result.score == 0.81


def test_bilibili_subtitle_chronicle_cannot_support_cover_text(online, item):
    text = "样机采用双频无线通信设计。"
    rows = [{**item, "source": "bilibili", "content": "样机测试", "ocr_text": text,
             "extra": {"subtitle_text": text}}]
    answer = _answer("双频无线通信设计", "封面文字写有双频无线通信设计。")
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert result == _local_analyze(rows)


def test_grounded_entities_preserve_technical_punctuation():
    assert grounded_entities(("C#", "C++", "C", ".NET", "NET", "ASP.NET"), "项目采用 C# 与 .NET。") == ("C#", ".NET")
    assert grounded_entities(("C++", "C#"), "资料列出了 C++ 编译选项。") == ("C++",)


def test_grounded_entities_check_video_id_case():
    assert grounded_entities(("BV1ab4y1X7ef", "BV1aB4y1X7ef"), "链接为BV1ab4y1X7ef。") == ("BV1ab4y1X7ef",)


@pytest.mark.parametrize("separator", ["\n", "。", ".", "！", "？", "；", "; ", "，", ", "])
def test_grounded_entities_do_not_join_across_sentences(separator):
    source = f"Apple{separator}Microsoft"
    assert grounded_entities(("Apple Microsoft", "Apple", "Microsoft"), source) == ("Apple", "Microsoft")
    assert grounded_entities(("Apple Microsoft",), "Apple Microsoft") == ("Apple Microsoft",)


@pytest.mark.parametrize(("vision", "reading"), [
    ("两列合作方标识", "两列合作方标识（图内文字：Apple；Microsoft）"),
    ("Apple\n\nMicrosoft", "Apple；Microsoft"),
], ids=["ocr-lines", "vision-lines"])
def test_analysis_does_not_join_entities_across_image_lines(online, item, vision, reading):
    ocr = "Apple\nMicrosoft"
    rows = [{**item, "content": "兼容性测试已结束。", "ocr_text": ocr,
             "extra": {"image_notes": [{"ocr_text": ocr, "vision_text": vision}]}}]
    answer = _answer("兼容性测试", "兼容性测试已结束。", entities=("Apple Microsoft", "Apple", "Microsoft"))
    result = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer)).analyze(rows)

    assert f"配图解读：{reading}" in llm_content(rows[0])
    assert result.score == 0.81 and result.entities == ("Apple", "Microsoft")


def test_chat_map_rejects_feedback_title_attached_to_a_valid_item(online, item):
    old_title = "安塔利亚未通过两份气候草案"
    constitution = f"# 偏好\n关注固件实测\n\n## 最近反馈整理\n\n- 多关注 · {old_title}\n"
    rows = [{**item, "source": "qq_group", "memory_id": "release", "content": "新版固件修复了待机耗电。"}]
    valid = {"source": "qq_group", "channel_id": item["channel_id"], "item_refs": ["I1"],
             "title": "新版固件修复待机耗电", "summary": rows[0]["content"], "score": 0.8,
             "key_points": ["修复了待机耗电"], "entities": ["新版固件"]}

    def send(body):
        system, user = (message["content"] for message in body["messages"])
        assert system == CHAT_MAP_SYSTEM
        payload = json.loads(user)
        assert old_title in payload["preferences"] and old_title not in payload["chat"]
        assert old_title not in payload["constitution"] and "[I1]" in payload["chat"]
        topics = [{**valid, "title": old_title, "score": 0.99}, valid]
        return {"finish_reason": "stop", "message": {"content": json.dumps({"topics": topics})}}

    mapped = map_chat_batches(Analyzer(online, Mock(), send), build_map_batches(rows, online), constitution)

    assert mapped.reviewed_ids == {"release"}
    [topic] = mapped.topics
    assert topic.item_ids == ("release",)
    assert topic.analysis == Analysis(valid["title"], valid["summary"], 0.8, ("新版固件",), ("修复了待机耗电",))


@pytest.mark.parametrize(("field", "claim", "kept"), [
    ("summary", "新版固件修复了待机耗电。\n安塔利亚未通过两份气候草案。", True),
    ("summary", "安塔利亚未通过两份气候草案。总部停运。", False),
    ("key_points", ["修复了待机耗电\n安塔利亚未通过两份气候草案。"], True),
    ("entities", ["新版固件", "安塔利亚"], True),
    ("summary", "新版固件修复了待机耗电。字幕称安塔利亚未通过两份气候草案。", False),
], ids=["summary-tail", "ungrounded-summary", "key-point", "entity", "video-feature"])
def test_chat_map_requires_claims_to_be_grounded_in_cited_items(online, item, field, claim, kept):
    rows = [{**item, "source": "qq_group", "memory_id": "1-release", "content": "新版固件修复了待机耗电。"},
            {**item, "source": "qq_group", "memory_id": "2-other", "content": "字幕称安塔利亚未通过两份气候草案。"}]
    topic = {"source": "qq_group", "channel_id": item["channel_id"], "item_refs": ["I1"],
             "title": "新版固件修复待机耗电", "summary": rows[0]["content"], "score": 0.8, field: claim}
    send = Mock(return_value={"finish_reason": "stop", "message": {"content": json.dumps({"topics": [topic]})}})

    mapped = map_chat_batches(Analyzer(online, Mock(), send), build_map_batches(rows, online), "")

    assert mapped.reviewed_ids == {"1-release", "2-other"}
    if not kept:
        assert mapped.topics == []
        return
    [mapped_topic] = mapped.topics
    assert mapped_topic.analysis.summary == rows[0]["content"]
    if field == "key_points":
        assert mapped_topic.analysis.key_points == ()
    if field == "entities":
        assert mapped_topic.analysis.entities == ("新版固件",)


@pytest.mark.parametrize("field", ["summary", "title"])
def test_chat_map_to_reduce_does_not_join_entities_across_image_lines(online, item, field):
    names = "Apple\nMicrosoft"
    rows = [{**item, "source": "qq_group", "memory_id": "chart", "content": "兼容性测试结果见图。",
             "extra": {"image_notes": [{"vision_text": names}]}}]
    topic = {"source": "qq_group", "channel_id": item["channel_id"], "item_refs": ["I1"],
             "title": "兼容性测试", "summary": rows[0]["content"], "score": 0.8, field: names}
    event = {"topic_ids": ["T1"], "title": topic["title"], "summary": topic["summary"], "score": 0.9,
             "entities": ["Apple Microsoft", "Apple", "Microsoft"]}
    send = Mock(side_effect=[
        {"finish_reason": "stop", "message": {"content": json.dumps({"topics": [topic]})}},
        {"finish_reason": "stop", "message": {"content": json.dumps({"events": [event]})}},
    ])
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send)

    mapped = map_chat_batches(analyzer, build_map_batches(rows, online), "")
    [reduced], _ = reduce_chat_topics(analyzer, mapped.topics, "", scanned_channels=1)

    assert reduced.item_ids == ("chart",) and reduced.analysis.score == 0.9
    assert reduced.analysis.entities == ("Apple", "Microsoft")


@pytest.mark.parametrize("cited_refs", [["T1"], ["T1", "T2"]], ids=["single-citation", "mixed-citations"])
@pytest.mark.parametrize("valid_event", [False, True], ids=["full-fallback", "partial-fallback"])
def test_chat_reduce_rejects_topic_mismatch_and_preserves_original_map_topic(online, valid_event, cited_refs):
    fees = Analysis("指数基金管理费率下调", "指数基金宣布下调管理费率。", 0.61, ("指数基金",),
                    ("基金费率采用新的收费标准",))
    rover = Analysis("月球车完成低温测试", "月球车在低温环境运行两小时。", 0.7, ("月球车",),
                     ("月球车完成低温测试",))
    topics = [ChatTopic("qq_group", "fees", rover.title, fees, ("fee-item",)),
              ChatTopic("wechat_group", "rover", "航天群", rover, ("rover-item",))]
    events = [{"topic_ids": cited_refs, "title": rover.title, "summary": rover.summary,
               "key_points": rover.key_points, "entities": rover.entities, "score": 0.99}]
    if valid_event:
        events.append({"topic_ids": ["T2"], "title": "低温环境下的月球车测试", "summary": rover.summary,
                       "key_points": (*rover.key_points, fees.title), "entities": ("月球车", "指数基金"), "score": 0.91})
    answer = {"finish_reason": "stop", "message": {"content": json.dumps({"events": events})}}
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=answer))

    reduced, note = reduce_chat_topics(analyzer, topics, "", scanned_channels=2)

    assert note == "已扫描 2 个群聊、提炼 2 项高价值话题"
    assert [event.item_ids for event in reduced] == [("rover-item",), ("fee-item",)]
    assert reduced[1].analysis == fees
    assert reduced[0].analysis == (replace(rover, title="低温环境下的月球车测试", score=0.91) if valid_event else rover)


@pytest.mark.parametrize("image_field", ["ocr_text", "vision_text"], ids=["ocr-lines", "vision-lines"])
def test_chat_reduce_checks_each_summary_sentence_with_referenced_image_evidence(online, image_field):
    topic = ChatTopic("qq_group", "test", "测试群", Analysis("显卡实测", "群友上传了显卡测量图。", 0.73), ("chart",))
    wrong = {"topic_ids": ["T1"], "title": "显卡节能模式实测", "score": 0.99,
             "summary": "图表显示 A100 启用节能模式。安塔利亚未通过两份气候草案。"}
    correct = {**wrong, "summary": "图表显示 A100 启用节能模式。", "score": 0.9,
               "entities": ["A100", "Apple Microsoft", "Apple", "Microsoft"],
               "key_points": ["启用节能模式", "图表显示 A100 启用节能模式\n安塔利亚未通过两份气候草案。"]}
    reply = {"finish_reason": "stop", "message": {"content": json.dumps({"events": [wrong, correct]})}}
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), Mock(return_value=reply))
    vision = [{"memory_id": "chart", "vision_text": "图表显示 A100 启用节能模式",
               "extra": {"image_notes": [{image_field: "Apple\nMicrosoft"}]}}]

    [event], _ = reduce_chat_topics(analyzer, [topic], "", scanned_channels=1, vision_rows=vision)

    assert event.item_ids == ("chart",)
    assert event.analysis == Analysis(correct["title"], correct["summary"], 0.9,
                                      ("A100", "Apple", "Microsoft"), ("启用节能模式",))


def test_constitution_feedback_is_supplied_only_as_scoring_preferences(online, item):
    history = "安塔利亚未通过两份气候草案"
    beyond_limit = "旧月球车任务改期"
    constitution = (f"# 偏好\n关注固件实测\n\n## 最近反馈整理\n\n- 多关注 · {history}\n"
                    f"- 多关注 · {'长反馈' * 550}{beyond_limit}\n")
    rows = [{**item, "source": "qq_group", "memory_id": "release", "content": "新版固件修复了待机耗电。"}]
    unsupported = _answer(history, f"{history}。")
    send = Mock(side_effect=[unsupported, {"finish_reason": "stop", "message": {"content": '{"topics":[]}'}},
                             {"finish_reason": "stop", "message": {"content": '{"events":[]}'}}])
    analyzer = Analyzer(online, Mock(retrieve=Mock(return_value=[])), send)
    topic = ChatTopic("qq_group", "testing", "验收", Analysis("新版固件发布", "修复待机耗电。", 0.7), ("release",))

    assert analyzer.analyze(rows, constitution) == _local_analyze(rows)
    map_chat_batches(analyzer, build_map_batches(rows, online), constitution)
    reduce_chat_topics(analyzer, [topic], constitution, scanned_channels=1)

    assert send.call_count == 3
    for request in send.call_args_list:
        system, user = [message["content"] for message in request.args[0]["messages"]]
        payload = json.loads(user)
        assert "历史事件标题" in system and "当前素材事实" in system
        assert beyond_limit not in user
        assert len(payload.get("constitution", "")) + len(payload["preferences"]) <= 1500
        assert [field for field, value in payload.items() if history in json.dumps(value, ensure_ascii=False)] == [
            "preferences",
        ]


@pytest.mark.parametrize("reference", ["# 偏好\n关注固件实测\n\n", "# 偏好\n" + "关注固件实测" * 300 + "\n\n"],
                         ids=["feedback-within-budget", "feedback-beyond-budget"])
def test_report_synthesis_only_receives_current_events_and_reference(online, reference):
    old_title = "安塔利亚未通过两份气候草案"
    constitution = f"{reference}## 最近反馈整理\n\n- 多关注 · {old_title}\n"
    event = {"title": "新版固件发布", "summary": "修复了待机耗电。", "key_points": ["恢复低功耗模式"]}

    def send(body):
        system, user = (message["content"] for message in body["messages"])
        assert system == REPORT_SYSTEM
        assert old_title not in user and "最近反馈整理" not in user
        payload = json.loads(user)
        assert set(payload) == {"constitution", "by_source"}
        assert payload["constitution"] == reference[:1500]
        assert payload["by_source"][0]["events"] == [event]
        result = {"highlights": [event["summary"]], "by_source": [{"source": "qq_group", "summary": event["summary"]}]}
        return {"finish_reason": "stop", "message": {"content": json.dumps(result)}}

    overview = Analyzer(online, Mock(), send).summarize_report({"qq_group": [event]}, constitution)

    assert overview["highlights"] == [event["summary"]]
    assert overview["by_source"][0]["summary"] == event["summary"]


def test_report_synthesis_removes_the_full_feedback_section_after_truncating(online):
    reference = "# 偏好\n关注固件实测\n\n"
    feedback = ("## 最近反馈整理\n\n- 多关注 · 旧版固件记录\n\n- 降低频率 · 气候谈判旧记录\n"
                "### 补充说明\n旧记录背景\n\n")
    next_section = "## 长期偏好\n关注低功耗设备\n\n"
    padding = "甲" * (1500 - len(reference + feedback + next_section))
    constitution = reference + feedback + next_section + padding + "边界之外的旧标题"
    event = {"title": "新版固件发布", "summary": "修复了待机耗电。"}
    send = Mock(return_value={"finish_reason": "stop", "message": {"content": '{"highlights":[]}'}})

    Analyzer(online, Mock(), send).summarize_report({"qq_group": [event]}, constitution)

    payload = json.loads(send.call_args.args[0]["messages"][1]["content"])
    assert payload["constitution"] == reference + next_section + padding
