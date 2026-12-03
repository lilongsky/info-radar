from __future__ import annotations

import json
import re
from collections.abc import Iterator
from datetime import datetime
from email.utils import parseaddr
from zoneinfo import ZoneInfo

CHAT_GROUP_SOURCES = frozenset({"qq_group", "wechat_group"})
CHAT_SPEAKER = r"\[\d{1,2}:\d{2}[ \t]+[^\]\r\n]+\]"
CHAT_SPEAKER_PREFIX = re.compile(rf"^[ \t]*{CHAT_SPEAKER}(?:[ \t]*\([^\r\n]*?\))?[ \t]*[:：][ \t]*", re.MULTILINE)
LABELS = {
    "tg_group": "TG", "qq_group": "QQ", "wechat_group": "微信",
    "bilibili": "B站", "xiaoheihe": "小黑盒", "coolapk": "酷安",
    "wechat_mp": "公众号", "email": "邮件", "xiaohongshu": "小红书", "manual": "我的投喂",
}
PHONE = re.compile(r"(?<!\d)(?:\+?86[ -]?)?1[3-9]\d(?:[ -]?\d){8}(?!\d)")
QQ = re.compile(
    r"(?i)(?P<prefix>(?:(?<![a-z0-9_])qq|扣扣|企鹅|群号?|加群|联系(?:群|方式)?)[\s:：#\-]{0,6})"
    r"[1-9]\d{5,11}(?!\d)"
)
# Avoid retrying the match inside a long uninterrupted run of non-email text.
EMAIL = re.compile(r"(?<![\w.+-])[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}")
SOURCE_PREFIX = re.compile(r"(?m)^\s*\[[^\[\]\n]+[·・][^\[\]\n]+\s+\d{1,2}-\d{1,2}\s+\d{1,2}:\d{2}\][ \t]*")
VISION_PREFIX = "[画面解读] "
IMAGE_OCR_LIMIT = 400
SHORTCUT_URL = re.compile(r"https?://[^\s<>\"'{}|\\^`【】「」『』《》〈〉，。；！、（）]+", re.I)
_SHORTCUT_LINK = re.compile(r"\[([^\[\]\n]+)\]\((https?://[^\s)]+)\)|(" + SHORTCUT_URL.pattern + r")", re.I)
_TRAILING_URL_PUNCT = "】》）」』”’.,;:!?)]}，。；：！？、"
_SHORTCUT_CLIPBOARD = re.compile(
    r"(?im)^\s*Clipboard\s+\d{4}年\d{1,2}月\d{1,2}日\s+\d{1,2}[.:：]\d{2}(?:[.:：]\d{2})?[ \t]*"
)
_SHORTCUT_PROMO = re.compile(
    r"【小红书】上有超棒的笔记[，,]?[ \t]*快来瞧瞧[！!。]?"
    r"|前往[【\[「]?小红书[】\]」]?\s*一探究竟吧[！!。]?"
    r"|复制(?:这段文字|本条信息|此消息|这条消息)[，,\s]*打开[【\[「]?(?:小红书|抖音|微博|哔哩哔哩|B站)[】\]」]?"
    r"\s*(?:App\s*)?(?:一键直达(?:笔记|视频)|查看(?:精彩)?内容|观看(?:精彩)?视频)[。！!]?"
    r"|(?:打开|使用)[【\[「]?(?:小红书|抖音|哔哩哔哩|B站)[】\]」]?\s*(?:App\s*)?"
    r"(?:查看(?:精彩)?内容|观看(?:精彩)?视频)[。！!]?"
    r"|^(?:[\d.]+\s+)?复制打开抖音[，,]\s*看看(?:【[^】\n]{1,100}的作品】)?\s*"
    r"|[-—]\s*哔哩哔哩(?=】\s*(?:https?://|$))|^\s*(?:微信扫一扫[，,]阅读原文|查看 X 上的帖子)[。！!]?\s*$"
    r"|(?:[，。, \t]|^)复制后打开[。！!]?\s*$"
    r"|(?:[，。, \t]|^)(?:长按|点击)?复制(?:此|该)?(?:分享)?口令[。！!]?\s*$",
    re.I | re.M,
)
_SHARE_CODE = re.compile(r"(?:[￥¥$][A-Za-z0-9/]{4,32}[￥¥$]|([😆😄😊🔑])\s*[A-Za-z0-9]{6,32}\s*\1)")
_LONE_SHARE_CODE = re.compile(r"(?im)(?:\n|^)(?:分享口令[：:]\s*)?(?=[a-z0-9]*\d)(?=[a-z0-9]*[a-z])[a-z0-9]{9,24}\s*\Z")
SHORTCUT_UNAVAILABLE = "链接解析受限，正文暂不可用。"


def is_shortcut_url(row: dict) -> bool:
    if row.get("source") != "manual" or not row.get("url"):
        return False
    return row.get("channel_id") == "shortcut" or "url_parse" in json_value(row.get("extra_json", row.get("extra")), {})


def shortcut_share_urls(row: dict) -> set[str]:
    if not is_shortcut_url(row):
        return set()
    extra = json_value(row.get("extra_json", row.get("extra")), {})
    if json_value(extra.get("url_parse"), {}).get("status") in {"parsed", "partial"}:
        return set()
    return {url for url in (row["url"], extra.get("original_url"), *json_value(extra.get("urls"), []))
            if isinstance(url, str) and url}


def strip_url_trailing(url: str) -> str:
    while url and url[-1] in _TRAILING_URL_PUNCT:
        if url[-1] == ")" and url.count("(") >= url.count(")"):
            break
        if url[-1] == "]" and url.count("[") >= url.count("]"):
            break
        url = url[:-1]
    return url


def clean_shortcut_promo(value: str) -> str:
    return clean_lines(_SHORTCUT_PROMO.sub("", value))


def clean_shortcut_share_text(value: str, *, urls: set[str] | None = None) -> str:
    text = _SHORTCUT_PROMO.sub("", _SHORTCUT_CLIPBOARD.sub("", value))

    def remove_share_link(match: re.Match) -> str:
        link = match[2] or match[3]
        if urls is None or link in urls or strip_url_trailing(link) in urls:
            return match[1] or ""
        return match[0]

    without_links = _SHORTCUT_LINK.sub(remove_share_link, text)
    if urls is not None and without_links == value:
        return clean_lines(value)
    cleaned = _SHARE_CODE.sub("", without_links)
    if without_links != text:
        cleaned = _LONE_SHARE_CODE.sub("", cleaned)
    return clean_lines("\n".join(
        re.sub(r"[ \t]{2,}", " ", line).strip(" \t,，、|↗🔗\ufeff")
        if any(char.isalnum() for char in line) else ""
        for line in cleaned.splitlines()
    ))


def is_chat_group(row: dict) -> bool:
    source = row.get("source")
    if source in CHAT_GROUP_SOURCES:
        return True
    if source != "tg_group":
        return False
    kind = json_value(row.get("extra_json", row.get("extra")), {}).get("tg_kind")
    if kind == "channel" or kind == "group":
        return kind == "group"
    return bool(CHAT_SPEAKER_PREFIX.search(strip_source_prefix(row.get("content") or "")))


def is_tg_broadcast_item(row: dict) -> bool:
    return row.get("source") == "tg_group" and not is_chat_group(row)

_MEDIA_PLAYER_STRONG_CONTROLS = {
    "已关注", "重播", "退出全屏", "切换到竖屏全屏", "切换到横屏全屏", "倍速",
    "0.5倍", "0.75倍", "1.0倍", "1.25倍", "1.5倍", "2.0倍",
}
_MEDIA_PLAYER_CONTROLS = _MEDIA_PLAYER_STRONG_CONTROLS | {
    "关注", "分享", "赞", "关闭", "更多", "切换到横屏", "全屏", "超清", "高清", "流畅", "继续观看",
}
_MEDIA_PLAYER_CONTROL_TOKENS = _MEDIA_PLAYER_CONTROLS | {
    "分享视频", "切换到横屏模式", "继续播放", "播放", "倍速播放中", "点赞", "推荐", "在看",
}
_MEDIA_PLAYER_MARKER = re.compile(r"重播 ?分享 ?赞|观看更多|您的浏览器不支持 ?video ?标签[。.]?", re.I)
_MEDIA_PLAYER_CLOCK = r"(?:\d{1,2}:)?\d{1,2}:[0-5]\d"
_MEDIA_PLAYER_TIME = re.compile(
    rf"{_MEDIA_PLAYER_CLOCK}(?: ?[/／] ?{_MEDIA_PLAYER_CLOCK})?|[，,]? ?时长 ?[:：]? ?{_MEDIA_PLAYER_CLOCK}"
)
_MEDIA_PLAYER_CARD_PROGRESS = re.compile(r"进度条[，,] ?百分之\d+|0 ?[/／] ?0|[/／]")
_MEDIA_PLAYER_SOURCE = re.compile(r"以下(?:视频|音频)来源于[ :：]*")
_MEDIA_PLAYER_ACCOUNT = re.compile(r"[^。！？!?，,；;…]+[，,]?")
_MEDIA_PLAYER_CARD_OPENING = {"切换到竖屏全屏", "切换到横屏全屏"}
_MEDIA_PLAYER_CARD_COMMENT = "已同步到看一看 写下你的评论"
_MEDIA_PLAYER_CARD_DETAILS = "视频详情"
_MEDIA_PLAYER_CARD_ECHOES = {"转载", ",", "，"}


def redact(text: str) -> str:
    text = EMAIL.sub("[邮箱]", text)
    text = PHONE.sub("[手机号]", text)
    return QQ.sub(r"\g<prefix>[号码]", text)


def clean_lines(text: str) -> str:
    lines = "\n".join(line.strip() for line in text.splitlines())
    return re.sub(r"\n{3,}", "\n\n", lines).strip()


def strip_source_prefix(text: str) -> str:
    return SOURCE_PREFIX.sub("", text)


def item_body_text(row: dict) -> str:
    content = row.get("content")
    if not isinstance(content, str):
        return ""
    text = strip_source_prefix(content)
    if not is_shortcut_url(row):
        return text
    return clean_shortcut_share_text(text) if shortcut_share_urls(row) else clean_shortcut_promo(text)


def _is_media_player_card_control(label: str) -> bool:
    if (_MEDIA_PLAYER_CONTROL_TOKENS.issuperset(label.split())
            or _MEDIA_PLAYER_TIME.fullmatch(label) or _MEDIA_PLAYER_CARD_PROGRESS.fullmatch(label)
            or _MEDIA_PLAYER_MARKER.fullmatch(label)):
        return True
    followed = " 已关注"
    return label.endswith(followed) and bool(_MEDIA_PLAYER_ACCOUNT.fullmatch(label.removesuffix(followed)))


def _media_player_source_start(nonblank: list[tuple[int, str]], start: int, lower_bound: int) -> int:
    if start == lower_bound:
        return start
    preceding = nonblank[start - 1][1]
    if source := _MEDIA_PLAYER_SOURCE.match(preceding):
        account = preceding[source.end():]
        if not account or _MEDIA_PLAYER_ACCOUNT.fullmatch(account):
            return start - 1
    elif (start >= lower_bound + 2 and _MEDIA_PLAYER_SOURCE.fullmatch(nonblank[start - 2][1])
          and _MEDIA_PLAYER_ACCOUNT.fullmatch(preceding)):
        return start - 2
    return start


def _media_player_card_end(nonblank: list[tuple[int, str]], start: int) -> int | None:
    title = None
    repeated_title = False
    for index in range(start, len(nonblank)):
        label = nonblank[index][1]
        if label in _MEDIA_PLAYER_CARD_ECHOES:
            continue
        if title is not None and not repeated_title:
            if label != title:
                return None
            repeated_title = True
            continue
        if label in (_MEDIA_PLAYER_CARD_COMMENT, _MEDIA_PLAYER_CARD_DETAILS):
            end = index + 1
            if (label == _MEDIA_PLAYER_CARD_COMMENT and end < len(nonblank)
                    and nonblank[end][1] == _MEDIA_PLAYER_CARD_DETAILS):
                end += 1
            return end
        if _is_media_player_card_control(label):
            continue
        # WeChat echoes the title twice with optional reprint labels between the copies.
        if title is not None or len(label) > 80:
            return None
        title = label
    return None


def _media_player_cards(nonblank: list[tuple[int, str]]) -> Iterator[tuple[int, int]]:
    lower_bound = index = 0
    while index < len(nonblank):
        start = index
        card_start = None
        while index < len(nonblank):
            label = nonblank[index][1]
            if not _is_media_player_card_control(label):
                break
            if card_start is None and _MEDIA_PLAYER_CARD_OPENING.intersection(label.split()):
                card_start = index
            index += 1
        if index == start:
            index += 1
            continue
        source_start = _media_player_source_start(nonblank, start, lower_bound)
        if source_start < start:
            card_start = source_start
        if card_start is not None and (card_end := _media_player_card_end(nonblank, index)) is not None:
            yield card_start, card_end
            lower_bound = index = card_end


def _media_player_control_runs(
    nonblank: list[tuple[int, str]], lower_bound: int, upper_bound: int,
) -> Iterator[tuple[int, int]]:
    index = lower_bound
    while index < upper_bound:
        start = index
        block_starts = [start]
        has_marker = False
        while index < upper_bound:
            line_number, label = nonblank[index]
            if _MEDIA_PLAYER_MARKER.fullmatch(label):
                has_marker = True
            elif label not in _MEDIA_PLAYER_CONTROLS and not _MEDIA_PLAYER_TIME.fullmatch(label):
                break
            if index > start and line_number > nonblank[index - 1][0] + 1:
                block_starts.append(index)
            index += 1
        if index == start:
            index += 1
            continue

        first = _media_player_source_start(nonblank, start, lower_bound)
        if has_marker or first < start:
            yield first, index
        else:
            for block_start, block_end in zip(block_starts, block_starts[1:] + [index]):
                controls = {label for _, label in nonblank[block_start:block_end] if label in _MEDIA_PLAYER_CONTROLS}
                if len(controls) >= 3 and controls & _MEDIA_PLAYER_STRONG_CONTROLS:
                    yield block_start, block_end


def strip_media_player_noise(text: str) -> str:
    lines = text.splitlines(keepends=True)
    # Explicit player anchors can link controls separated by HTML block breaks.
    nonblank = [(i, " ".join(line.split())) for i, line in enumerate(lines) if line.strip()]
    removals = []
    first = 0
    for start, end in _media_player_cards(nonblank):
        removals.extend(_media_player_control_runs(nonblank, first, start))
        removals.append((start, end))
        first = end
    removals.extend(_media_player_control_runs(nonblank, first, len(nonblank)))

    kept = []
    kept_from = 0
    for start, end in removals:
        kept.extend(lines[kept_from:nonblank[start][0]])
        kept_from = nonblank[end - 1][0] + 1
    kept.extend(lines[kept_from:])
    return "".join(kept)


def json_value[T: (dict, list)](value: object, default: T) -> T:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return default
    return value if isinstance(value, type(default)) else default


def telegram_deferred_ids(row: dict) -> tuple[int, ...]:
    if row.get("source") != "tg_group":
        return ()
    extra = json_value(row.get("extra_json", row.get("extra")), {})
    return tuple(dict.fromkeys(
        message_id for pointer in json_value(extra.get("tg_deferred_media"), [])
        if isinstance(pointer, dict) and type(message_id := pointer.get("message_id")) is int
        and 0 < message_id < 2**31
    ))


def merge_ocr_text(*blocks: object) -> str:
    lines = (line.strip() for block in blocks if isinstance(block, str) for line in block.splitlines())
    return "\n".join(dict.fromkeys(line for line in lines if line))


def merge_image_entries(previous: list, readings: list) -> list[dict]:
    entries = {entry["media_id"]: dict(entry) for entry in previous
               if isinstance(entry, dict) and isinstance(entry.get("media_id"), str)}
    for reading in readings:
        if isinstance(reading, dict) and isinstance(media_id := reading.get("media_id"), str):
            entry = entries.setdefault(media_id, {})
            entry.update({key: value for key, value in reading.items() if value or key not in entry})
    return list(entries.values())


def source_display_label(source: str) -> str:
    return LABELS.get(source, source or "其他来源")


def source_label(row: dict) -> str:
    stamp = datetime.fromisoformat(row["timestamp"]).astimezone(ZoneInfo("Asia/Singapore"))
    platform = source_display_label(row["source"])
    channel = redact(row["channel_name"]).replace("]", "").replace("\n", " ")
    return f"[{platform}·{channel} {stamp:%m-%d %H:%M}]"


def email_sender_info(author: object, extra: dict | None = None) -> tuple[str, str]:
    info = extra if isinstance(extra, dict) else {}
    sender_name = str(info.get("sender_name") or "").strip()
    sender_domain = str(info.get("sender_domain") or "").strip().casefold()
    if isinstance(author, str) and author.strip() and (not sender_name or not sender_domain):
        parsed_name, parsed_addr = parseaddr(author.strip())
        if not sender_name and parsed_name:
            sender_name = parsed_name.strip()
        if not sender_domain and "@" in parsed_addr:
            sender_domain = parsed_addr.partition("@")[2].strip().casefold()
    return sender_name[:120], sender_domain[:120]


def email_header_signals(extra: dict | None) -> list[str]:
    if not isinstance(extra, dict):
        return []
    signals: list[str] = []
    if extra.get("has_list_unsubscribe"):
        signals.append("含退订/列表头")
    if extra.get("is_reply_or_thread"):
        signals.append("回复/转发往来")
    if isinstance(auto := extra.get("auto_submitted"), str) and auto.strip():
        signals.append(f"自动发送头({auto.strip()[:40]})")
    if isinstance(precedence := extra.get("precedence"), str) and precedence.strip():
        signals.append(f"Precedence({precedence.strip()[:30]})")
    if type(count := extra.get("recipient_count")) is int and count > 0:
        signals.append(f"收件人 {count} 人")
    if isinstance(folder := extra.get("mail_folder"), str) and folder.strip():
        signals.append(f"文件夹({folder.strip()[:40]})")
    if extra.get("in_junk"):
        signals.append("系统垃圾箱(待LLM复核防误杀)")
    return signals


def llm_content(row: dict) -> str:
    parts = [item_body_text(row)]
    share_urls = shortcut_share_urls(row)
    extra = json_value(row.get("extra_json", row.get("extra")), {})
    ocr = row.get("ocr_text") or ""
    if (row.get("source") == "bilibili" and extra) or (is_shortcut_url(row) and extra.get("video_meta")):
        fields = (("cover_ocr", "封面文字", 1000), ("cover_vision", "封面画面", 600),
                  ("ai_conclusion", "B站 AI 总结", 1000), ("subtitle_text", "字幕摘录", 2400))
        for key, label, limit in fields:
            if isinstance(value := extra.get(key), str) and value.strip():
                parts.append(f"{label}：{value[:limit]}")
        comments = [comment.get("text") for comment in json_value(extra.get("hot_comments"), [])[:6]
                    if isinstance(comment, dict)]
        for label, values, limit in (("视频标签", extra.get("tags"), 80), ("热门评论", comments, 220),
                                     ("弹幕", extra.get("danmaku"), 100)):
            snippets = [value[:limit] for value in json_value(values, [])[:12]
                        if isinstance(value, str) and value.strip()]
            if snippets:
                parts.append(f"{label}：" + " / ".join(snippets))
        if ocr == "\n".join(value for key in ("cover_ocr", "subtitle_text")
                            if isinstance(value := extra.get(key), str) and value):
            ocr = ""
    elif row.get("source") == "email":
        sender_name, sender_domain = email_sender_info(row.get("author"), extra)
        if sender_name:
            parts.append(f"发件人显示名：{sender_name}")
        if sender_domain:
            parts.append(f"发件域名：{sender_domain}")
        if signals := email_header_signals(extra):
            parts.append("邮件头参考信号：" + "，".join(signals))
        attachments = [name[:120] for name in json_value(extra.get("attachments"), [])
                       if isinstance(name, str) and name.strip()][:10]
        if attachments:
            parts.append("附件：" + "、".join(attachments))
    note_lines = set()
    for note in json_value(extra.get("image_notes"), []):
        if not isinstance(note, dict):
            continue
        image_ocr, vision = (clean_lines(value) if isinstance(value := note.get(key), str) else ""
                             for key in ("ocr_text", "vision_text"))
        note_lines.update(image_ocr.splitlines())
        if vision_lines := vision.splitlines():
            note_lines.update(vision_lines)
            note_lines.add(VISION_PREFIX + vision_lines[0])
        description = "；".join(" ".join(line.split()) for line in vision_lines if line)[:600]
        lines = (" ".join(line.split()) for line in image_ocr.splitlines())
        distinct_ocr = "；".join(line for line in lines if line and line not in description)[:IMAGE_OCR_LIMIT]
        if description and distinct_ocr:
            description += f"（图内文字：{distinct_ocr}）"
        if reading := description or distinct_ocr:
            parts.append(f"配图解读：{reading}")
    if extra:
        if isinstance(shared_app := extra.get("shared_app"), str) and shared_app.strip():
            parts.append(f"分享来源App：{shared_app.strip()[:60]}")
        if isinstance(user_note := extra.get("user_note"), str) and user_note.strip():
            note = clean_shortcut_promo(user_note) if is_shortcut_url(row) else user_note.strip()
            if note:
                parts.append(f"用户批注：{note[:1000]}")
    if note_lines:
        ocr = "\n".join(line for line in ocr.splitlines() if line.strip() not in note_lines)
    parts.append(clean_shortcut_share_text(ocr, urls=share_urls) if share_urls else ocr)
    return redact(clean_lines("\n".join(parts)))


def llm_text(row: dict) -> str:
    return f"{source_label(row)} {llm_content(row)}"


BVID = re.compile(r"(?<![0-9A-Za-z])BV[0-9A-Za-z]{10}(?![0-9A-Za-z])")
STAT_KEYS = ("view", "like", "coin", "favorite", "danmaku", "reply")


def extract_bvid(*values: object) -> str:
    for value in values:
        if isinstance(value, str) and (match := BVID.search(value)):
            return match[0]
    return ""


def video_url(bvid: str) -> str:
    return f"https://www.bilibili.com/video/{bvid}/"


def _clean_text(value: object, limit: int) -> str:
    return clean_lines(value)[:limit] if isinstance(value, str) else ""


def _nonneg_int(value: object) -> int:
    return value if type(value) is int and value >= 0 else 0


def normalize_hot_comments(value: object) -> list[dict]:
    comments = []
    for row in json_value(value, []):
        if isinstance(row, dict) and (text := _clean_text(row.get("text"), 600)):
            comments.append({
                "text": text,
                "author": _clean_text(row.get("author"), 250),
                "likes": _nonneg_int(row.get("likes", row.get("like"))),
            })
    return comments


def normalize_video_extra(extra: dict, *, url: str | None, author: str) -> dict:
    bvid = extract_bvid(extra.get("bvid"), extra.get("video_url"), url)
    if not bvid:
        return extra
    owner = extra.get("owner")
    owner_name = owner.get("name") if isinstance(owner, dict) else owner
    subtitle = _clean_text(extra.get("subtitle_text"), 6000)
    status = extra.get("subtitle_status")
    return {
        **extra,
        "bvid": bvid,
        "duration": _nonneg_int(extra.get("duration")),
        "tname": _clean_text(extra.get("tname"), 100),
        "author": _clean_text(extra.get("author"), 250) or _clean_text(owner_name, 250) or author,
        "stat": json_value(extra.get("stat"), {}),
        "cover_ocr": _clean_text(extra.get("cover_ocr"), 6000),
        "cover_vision": _clean_text(extra.get("cover_vision"), 600),
        "ai_conclusion": _clean_text(extra.get("ai_conclusion"), 4000),
        "subtitle_text": subtitle,
        "subtitle_status": "ok" if subtitle else status if status in ("ok", "needs_cookie", "unavailable") else "none",
        "hot_comments": normalize_hot_comments(extra.get("hot_comments")),
        **{key: [text for text in json_value(extra.get(key), []) if isinstance(text, str) and text.strip()]
           for key in ("tags", "danmaku")},
    }
