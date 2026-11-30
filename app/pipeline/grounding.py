from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence, Set
from decimal import Decimal

from .sanitize import IMAGE_OCR_LIMIT, json_value, merge_ocr_text, redact

_VIDEO_FEATURES = {name: re.compile(pattern) for name, pattern in {
    "bilibili": r"b\s*站|(?<![a-z0-9])bilibili(?![a-z0-9])|哔哩哔哩",
    "cover_ocr": r"封面(?:的)?(?:文字|识别)|\bcover (?:text|ocr)\b",
    "cover_vision": r"封面(?:的)?(?:画面|为|是)|\bcover (?:art|image)\b",
    "subtitle_text": r"字幕|\bsubtitles?\b",
    "hot_comments": r"热门评论|热评|观众评论|\b(?:top|popular|viewer) comments?\b",
    "danmaku": r"弹幕|\bdanmaku\b",
}.items()}
_VIDEO_FIELDS = {
    "cover_ocr": "封面文字", "cover_vision": "封面画面", "subtitle_text": "字幕摘录",
    "hot_comments": "热门评论", "danmaku": "弹幕",
}
_VIDEO_ID = re.compile(r"(?<![A-Za-z0-9])[Bb][Vv][A-Za-z0-9]{10}(?![A-Za-z0-9])")
_WORDS = re.compile(r"[a-z0-9]+|[\u3400-\u9fff]+")
_ENTITY_WORDS = re.compile(r"\.?[a-z0-9]+(?:\.[a-z0-9]+)*[+#]*|[\u3400-\u9fff]+")
_ENTITY_JOIN = r"(?:[^\w\r\n\v\f\x85\u2028\u2029。.!?;,、:…+#]|_)*"
_SENTENCE_CLOSE = r"""”’」』）》】"'"""
SENTENCE_BREAK = re.compile(
    rf"\n+|(?<=[。．！？!?；;])(?!(?<=\d．)\d|[。．！？!?；;{_SENTENCE_CLOSE}])[ \t]*"
    rf"|(?<=[。．！？!?；;.][{_SENTENCE_CLOSE}])(?=[ \t]*[^\s，,、：:。．！？!?；;{_SENTENCE_CLOSE}])[ \t]*"
    r"|(?<=\.)(?:[ \t]+(?=[^\s\d])|(?=[\u3400-\u9fff]))"
)

_CHINESE_DIGITS = dict(zip("零〇一二两三四五六七八九", (0, 0, 1, 2, 2, 3, 4, 5, 6, 7, 8, 9), strict=True))
_CHINESE_UNITS = {"十": 10, "百": 100, "千": 1000, "万": 10_000, "亿": 100_000_000}
_CHINESE_NUMBER = rf"[{''.join(_CHINESE_DIGITS)}十百千万亿]+"
_INTEGER = rf"(?:[0-9]+|{_CHINESE_NUMBER})"
_CALENDAR_YEAR = rf"(?:[0-9]{{4}}|[{''.join(_CHINESE_DIGITS)}]{{4}})"
_CALENDAR_NUMBER = rf"(?:[0-9]{{1,2}}|[{''.join(_CHINESE_DIGITS)}十]{{1,3}})"
_NUMBER = rf"(?:[+-]?[0-9]+(?:,\d{{3}})*(?:\.\d+)?[万亿]?|负?{_CHINESE_NUMBER}(?:点[零〇一二三四五六七八九]+)?)"
_MONTH_NAMES = "january february march april may june july august september october november december".split()
_MONTHS = {alias: number for number, month in enumerate(_MONTH_NAMES, 1) for alias in (month, month[:3])}
_DATE_FORMATS = (
    re.compile(rf"(?<![0-9])(?:(?P<year>{_CALENDAR_YEAR})[ \t]*年[ \t]*)?"
               rf"(?P<month>{_CALENDAR_NUMBER})[ \t]*月[ \t]*(?P<day>{_CALENDAR_NUMBER})[ \t]*[日号]"),
    re.compile(rf"(?<![0-9])(?P<year>{_CALENDAR_YEAR})[ \t]*年[ \t]*(?P<month>{_CALENDAR_NUMBER})[ \t]*月"),
    re.compile(r"(?<![a-z0-9./-])(?P<year>\d{4})(?P<sep>[-/.])(?P<month>\d{1,2})(?P=sep)"
               r"(?P<day>\d{1,2})(?![a-z0-9]|[-/.]\d)"),
    re.compile(r"(?<![a-z0-9_./+-])(?P<year>[0-9]{4})[-/](?P<month>0[1-9]|1[0-2])"
               r"(?![a-z0-9_]|[-/.+][a-z0-9_])"),
    re.compile(r"(?<![a-z0-9./-])(?P<month>1[0-2]|0?[1-9])[-/]"
               r"(?P<day>3[01]|[12]\d|0?[1-9])(?![a-z0-9]|[-/.]\d)"),
    re.compile(rf"(?<![a-z])(?P<month>{'|'.join(_MONTHS)})\.?[ \t]+(?P<day>[0-9]{{1,2}})"
               r"(?:st|nd|rd|th)?(?:,?[ \t]+(?P<year>[0-9]{4}))?(?![a-z0-9])"),
)
_CURRENCY_CODES = {"usd": "美元", "cny": "元", "rmb": "元", "eur": "欧元", "gbp": "英镑", "jpy": "日元", "hkd": "港元"}
_CURRENCY_SYMBOLS = {"us$": "美元", "hk$": "港元", "jp¥": "日元", "$": "美元", "¥": "元", "€": "欧元", "£": "英镑"}
_CURRENCY_ALIASES = _CURRENCY_CODES | _CURRENCY_SYMBOLS | {
    "人民币": "元", "块钱": "元", "块": "元", "美刀": "美元", "刀": "美元", "港币": "港元", "円": "日元",
}
_CURRENCY_CODE = rf"(?:{'|'.join(_CURRENCY_CODES)})"
_CURRENCY_SYMBOL = rf"(?:{'|'.join(map(re.escape, _CURRENCY_SYMBOLS))})"
# Colloquial prices can be followed by a product or billing period. Exclude common non-currency uses.
_YUAN_UNIT = (r"元(?!素|组|件|宇宙)|块钱|"
              r"块(?!链|状|头|根|板|地|砖|肉|糖|冰|饼|表|硬|磁|电|屏|膜|卡|石|木|铁|布|玉|金|银|铜)")
_DOLLAR_UNIT = r"美元|美刀|刀(?!片|口|锋|法|疤|剑|子|叉|客|枪|柄|背|尖|刃)"
_MEASUREMENTS = re.compile(
    rf"(?<![0-9.])(?P<left>\d{{1,3}})[ \t]*:[ \t]*(?P<right>\d{{1,2}})(?![0-9]|\.[0-9])"
    rf"|(?P<currency>人民币|{_CURRENCY_SYMBOL}|(?<![a-z0-9_]){_CURRENCY_CODE})"
    rf"[ \t]*(?P<price>{_NUMBER})[ \t]*(?:{_YUAN_UNIT})?"
    rf"|(?<![0-9.])(?P<paid>{_NUMBER})(?=[ \t]*(?:收了|买到|买下|入手|到手|购入|成交))"
    rf"|百分之[ \t]*(?P<percent>{_NUMBER})"
    rf"|(?<![0-9.])(?P<value>{_NUMBER})[ \t]*"
    rf"(?P<unit>%|percent(?![a-z])|{_YUAN_UNIT}|人民币|{_DOLLAR_UNIT}|欧元|英镑|日元|港元|港币|円|"
    rf"{_CURRENCY_CODE}(?![a-z0-9_])|{_CURRENCY_SYMBOL}(?![ \t]*[+-]?\d)|倍|分钟|小时|"
    r"成(?!功|本|长|绩|分|交|员|为|熟|色|型))"
)
_CHINESE_RATIO = re.compile(rf"(?P<left>{_INTEGER})[ \t]*比[ \t]*(?P<right>{_INTEGER})(?!分之)")
_CHINESE_TIME = re.compile(
    rf"(?:(?P<period>凌晨|早上|上午|中午|下午|傍晚|晚上)[ \t]*|(?<=于)|"
    rf"(?={_CALENDAR_NUMBER}点(?:半|整|{_CALENDAR_NUMBER}分)))(?P<hour>{_CALENDAR_NUMBER})点"
    rf"(?:(?P<minute>{_CALENDAR_NUMBER})分|(?P<half>半)|整)?(?!钟|多|几|\d)"
)
_CJK_DURATION = re.compile(
    rf"(?<![0-9.])(?P<value>[0-9]{{1,3}}|{_CHINESE_NUMBER})[ \t]*(?P<unit>天(?!气|空|下)|年(?!级|代|龄|度))"
)
_COMMON = frozenset("""
    about after also an and are been being by could during for from had has have how into is its more only over said says
    some than that the their them these they this those through was were when where which while will with would
    video article group content share
    他们 其中 内容 介绍 以及 相关 讨论 表示 提到 提供 分享 视频 文章 话题 用户 进行 这个 这些 可以 目前
    通过 根据 一些 更多 不同 来自 本次 如何 没有 已经 使用 主要 包括 情况 继续 需要 可能 认为 公众号 公众 众号
    公告 发布 宣布 报道 信息 消息 提醒 说明 通知
""".split())
_PARAPHRASES = tuple((re.compile(pattern), replacement) for pattern, replacement in (
    (r"推迟|推后|延后", "延期"),
    (r"(延期[。,\s]*)另行通知(?=[\s,.。!?;]|$)|(?:具体)?(?:时间|日期)(?:[仍尚]?待定|另行通知)", r"\1时间待定"),
    (r"还要验证|仍待确认", "待确认"),
    (r"开幕|举行", "举办"),
    (r"(?<!\w)不赖(?!\w)|(?:用户|群友)(?:对此)?表示认可", "认可"),
    (r"\b(?:pushed back|delayed|postponed)\b", " postponed "),
    (r"\b(?:release[sd]?|launch(?:ed|es)?)\b", "release"),
    (r"\b(?:rejections?|reject(?:ed|s)?)\b", "rejection"),
    (r"\bmandatory\b", "required"),
    (r"查询中|正在(?:查询|调查|排查)", " investigation "),
))
_NO_OVERLAP = "lacks overlap with current material"


def _normalized(text: str) -> str:
    return unicodedata.normalize("NFKC", text).casefold()


def _video_ids(text: str) -> set[str]:
    return set(_VIDEO_ID.findall(unicodedata.normalize("NFKC", text)))


def _number(text: str) -> Decimal:
    if text.startswith("负"):
        return -_number(text[1:])
    if text[0].isdecimal() or text[0] in "+-":
        if text[-1] in ("万", "亿"):
            return _number(text[:-1]) * _CHINESE_UNITS[text[-1]]
        return Decimal(text.replace(",", ""))
    integer, _, fraction = text.partition("点")
    if any(char in _CHINESE_UNITS for char in integer):
        total = section = 0
        digit = None
        for char in integer:
            if char in _CHINESE_DIGITS:
                digit = _CHINESE_DIGITS[char]
            elif (unit := _CHINESE_UNITS[char]) < 10_000:
                section += (1 if digit is None else digit) * unit
                digit = None
            else:
                subtotal = section + (digit or 0)
                if unit == 100_000_000:
                    total = (total + subtotal or 1) * unit
                else:
                    total += (subtotal or 1) * unit
                section = 0
                digit = None
        whole = str(total + section + (digit or 0))
    else:
        whole = "".join(str(_CHINESE_DIGITS[char]) for char in integer)
    return Decimal(whole + "." + "".join(str(_CHINESE_DIGITS[char]) for char in fraction))


def _measurements(text: str) -> set[tuple]:
    values = set()

    def collect_date(match: re.Match[str]) -> str:
        fields = match.groupdict()
        month, year, day = fields["month"], fields.get("year"), fields.get("day")
        month_number = _MONTHS[month] if month in _MONTHS else int(_number(month))
        values.add(("date", int(_number(year)) if year else None, month_number, int(_number(day)) if day else None))
        return " "

    for pattern in _DATE_FORMATS:
        text = pattern.sub(collect_date, text)
    for match in _MEASUREMENTS.finditer(text):
        if match["left"]:
            values.add(("ratio_or_time", int(match["left"]), int(match["right"])))
        elif price := match["price"] or match["paid"]:
            values.add((_CURRENCY_ALIASES.get(match["currency"], "元"), _number(price)))
        elif match["percent"]:
            values.add(("%", _number(match["percent"])))
        else:
            unit, value = match["unit"], _number(match["value"])
            if unit == "成":
                unit, value = "%", value * 10
            elif unit == "percent":
                unit = "%"
            values.add((_CURRENCY_ALIASES.get(unit, unit), value))
    for match in _CHINESE_RATIO.finditer(text):
        values.add(("ratio_or_time", int(_number(match["left"])), int(_number(match["right"]))))
    for match in _CHINESE_TIME.finditer(text):
        hour = int(_number(match["hour"]))
        minute = 30 if match["half"] else 0
        if minute_text := match["minute"]:
            minute = int(_number(minute_text))
        if 0 <= hour < 24 and 0 <= minute < 60:
            if hour < 12 and match["period"] in ("下午", "傍晚", "晚上"):
                hour += 12
            values.add(("ratio_or_time", hour, minute))
    values.update((match["unit"], _number(match["value"])) for match in _CJK_DURATION.finditer(text))
    return values


def _paraphrased(text: str) -> str:
    for pattern, replacement in _PARAPHRASES:
        text = pattern.sub(replacement, text)
    return text


def _terms(text: str) -> set[str]:
    for pattern in (*_DATE_FORMATS, _MEASUREMENTS, _CHINESE_RATIO, _CHINESE_TIME, _CJK_DURATION, *_VIDEO_FEATURES.values()):
        text = pattern.sub(" ", text)
    terms = set()
    for word in _WORDS.findall(text):
        if word.isascii():
            if len(word) >= 2 and not word.isdecimal():
                terms.add(word)
        else:
            terms.update(word[index:index + 2] for index in range(len(word) - 1))
    return terms - _COMMON


def _overlaps(text: str, source: str, source_terms: set[str], measurements: int) -> bool:
    text = _paraphrased(text).strip(" \t。.!?;\"'“”《》")
    if len(text) >= 2 and text in source:
        before = r"(?<![a-z0-9])" if text[0].isascii() and text[0].isalnum() else ""
        after = r"(?![a-z0-9])" if text[-1].isascii() and text[-1].isalnum() else ""
        if re.search(before + re.escape(text) + after, source):
            return True
    terms = _terms(text)
    shared = terms & source_terms
    if len(shared) + measurements < 2:
        return False
    anchors = {term for term in shared if term.isascii()}
    for word in _WORDS.findall(text):
        if word.isascii():
            continue
        index = 0
        while index + 1 < len(word):
            bigram = word[index:index + 2]
            if bigram in shared and bigram not in anchors:
                anchors.add(bigram)
                index += 1  # Adjacent bigrams cannot count the same character twice.
            index += 1
    # Each English word is one token, while neighboring CJK bigrams overlap.
    # Require proportionally more support when the claim only has two distinct anchors.
    anchor_count = len(anchors) + measurements
    matched_weight = len(shared) + sum(term.isascii() for term in shared) + measurements
    total_weight = len(terms) + sum(term.isascii() for term in terms) + measurements
    return anchor_count >= 2 and matched_weight * (5 if anchor_count == 2 else 9) >= total_weight


def _mentioned_video_features(text: str) -> set[str]:
    return {feature for feature, pattern in _VIDEO_FEATURES.items() if pattern.search(text)}


def source_video_features(evidence: str, *, bilibili_extra: dict | None = None, url: str = "",
                          ocr_text: str = "") -> set[str]:
    source = _normalized(evidence)
    if bilibili_extra is None:
        features = _mentioned_video_features(source)
        if "封面" in source or re.search(r"\bcover (?:reads|shows|says)\b", source):
            features.add("cover_ocr")
        return features

    # Only fields with actual material in this request can support video attributions.
    features = {field for field, label in _VIDEO_FIELDS.items() if bilibili_extra.get(field)
                and re.search(rf"(?m)^{label}:[^\S\n]*\S", source)}
    if "cover_ocr" not in features:
        notes = [note for note in json_value(bilibili_extra.get("image_notes"), []) if isinstance(note, dict)]
        # The legacy OCR field can also carry the video's subtitles or image descriptions.
        non_ocr = merge_ocr_text(bilibili_extra.get("subtitle_text"), bilibili_extra.get("cover_vision"),
                                 *(note.get("vision_text") for note in notes))
        ocr_lines = set(merge_ocr_text(ocr_text).splitlines()) - set(non_ocr.splitlines())
        image_ocr = merge_ocr_text(*(note.get("ocr_text") for note in notes))
        ocr_lines.update(" ".join(line.split())[:IMAGE_OCR_LIMIT] for line in image_ocr.splitlines())
        if any(_normalized(redact(line)) in source for line in ocr_lines):
            features.add("cover_ocr")
    if features or any(_video_ids(value) for value in (
        bilibili_extra.get("bvid"), bilibili_extra.get("video_url"), url,
    ) if isinstance(value, str)):
        features.add("bilibili")
    return features


def has_content_overlap(evidence: str, values: Sequence[str]) -> bool:
    source = _paraphrased(_normalized(evidence))
    terms = _terms(source)
    return any(_overlaps(_normalized(sentence), source, terms, 0)
               for value in values for sentence in SENTENCE_BREAK.split(value))


def _check_grounding(evidence: str, title: str, summaries: Sequence[str], points: Sequence[str], *,
                     video_features: Set[str] | None = None, allow_summary_title: bool = False,
                     trim_summary: bool = False) -> tuple[str | None, list[str], list[str]]:
    source = _normalized(evidence)
    features = source_video_features(evidence) if video_features is None else video_features
    source_ids = _video_ids(evidence)
    source_measures = _measurements(source)
    dates = [parts for parts in source_measures if parts[0] == "date"]
    source_measures.update(("date", None, month, day) for _, _, month, day in dates if day is not None)
    source_measures.update(("date", year, month, None) for _, year, month, _ in dates if year is not None)
    source = _paraphrased(source)
    source_terms = _terms(source)

    def issue(value: str, supporting_summary: str = "") -> str | None:
        text = _normalized(value)
        if _mentioned_video_features(text) - features:
            return "unsupported video terminology"
        if _video_ids(value) - source_ids:
            return "unsupported video ID"
        measures = _measurements(text)
        if measures - source_measures:
            return "unsupported date or measurement"
        if _overlaps(text, source, source_terms, len(measures)):
            return None
        if supporting_summary and _overlaps(text, supporting_summary, _terms(supporting_summary), 0):
            return None
        return _NO_OVERLAP

    def first_issue(value: str, supporting_summary: str = "") -> str | None:
        for sentence in SENTENCE_BREAK.split(value):
            if sentence.strip() and (reason := issue(sentence, supporting_summary)):
                return reason
        return None

    grounded_sentences, checked_summaries = [], []
    for summary in summaries:
        sentences = [sentence for sentence in SENTENCE_BREAK.split(summary) if sentence.strip()]
        grounded = []
        for sentence in sentences:
            reason = issue(sentence)
            if reason is None:
                grounded.append(sentence)
            elif reason != _NO_OVERLAP:
                return f"summary {reason}", [], []
        if len(grounded) != len(sentences):
            if not trim_summary:
                return f"summary {_NO_OVERLAP}", [], []
            summary = "\n".join(grounded)
        checked_summaries.append(summary)
        grounded_sentences.extend(grounded)
    if trim_summary and not grounded_sentences:
        return f"summary {_NO_OVERLAP}", [], []

    # An analysis headline can reuse terms from sentences already checked against the material.
    supporting_summary = _paraphrased(_normalized("\n".join(grounded_sentences))) if allow_summary_title else ""
    if reason := first_issue(title, supporting_summary):
        return f"title {reason}", [], []
    return None, checked_summaries, [point for point in points if first_issue(point) is None]


def check_grounding(evidence: str, title: str, summaries: Sequence[str], points: Sequence[str], *,
                    video_features: Set[str] | None = None,
                    allow_summary_title: bool = False) -> tuple[str | None, list[str]]:
    issue, _, grounded_points = _check_grounding(
        evidence, title, summaries, points, video_features=video_features, allow_summary_title=allow_summary_title,
    )
    return issue, grounded_points


def filter_grounded_summary(
    evidence: str, title: str, summary: str, points: Sequence[str],
) -> tuple[str | None, str, list[str]]:
    """Check Chat Map claims and trim summary sentences that only lack overlap."""
    issue, summaries, grounded_points = _check_grounding(
        evidence, title, [summary], points, allow_summary_title=True, trim_summary=True,
    )
    return issue, summaries[0] if summaries else "", grounded_points


def grounded_entities(entities: Sequence[str], evidence: str) -> tuple[str, ...]:
    source = _normalized(evidence)
    source_ids = _video_ids(evidence)
    supported = []
    for entity in entities:
        if _video_ids(entity) - source_ids:
            continue
        words = _ENTITY_WORDS.findall(_normalized(entity))
        if not words:
            continue
        pattern = _ENTITY_JOIN.join(re.escape(word) for word in words)
        if words[0].isascii():
            pattern = r"(?<![a-z0-9+#])" + pattern
            if not words[0].startswith("."):
                # A leading technical dot is part of the name, including in .NET.
                pattern = r"(?<!^\.)(?<![^a-z0-9]\.)" + pattern
        if words[-1].isascii():
            pattern += r"(?![a-z0-9+#])"
        if re.search(pattern, source):
            supported.append(entity)
    return tuple(supported)
