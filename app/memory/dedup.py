from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

TRACKING = {"spm_id_from", "from", "source", "share_source", "share_medium"}


def canonical_url(url: str) -> str:
    data = urlsplit(url)
    query = [(key, val) for key, val in parse_qsl(data.query)
             if key not in TRACKING and not key.startswith("utm_")]
    return urlunsplit((data.scheme.lower(), data.netloc.lower(), data.path.rstrip("/"),
                       urlencode(sorted(query)), ""))


def wechat_mp_article_key(url: str | None) -> str:
    if not url:
        return ""
    url = url.strip()
    if any(char.isspace() or ord(char) < 32 for char in url):
        return ""
    try:
        data = urlsplit(url)
        host, port = data.hostname, data.port
    except ValueError:
        return ""
    if data.scheme not in {"http", "https"} or not host or port == 0:
        return ""
    if host == "mp.weixin.qq.com":
        path = data.path.rstrip("/")
        short = re.fullmatch(r"/s/([^/]+)", path)
        if path == "/s" or short:
            query = dict(parse_qsl(data.query, keep_blank_values=True))
            biz, mid = query.get("__biz"), query.get("mid")
            if biz and mid:
                return f"mp:{biz}:{mid}:{query.get('idx') or '1'}"
            if short and "__biz" not in query:
                return f"mp_short:{short[1]}"
    return canonical_url(url)


def normalized_title(row: dict) -> str:
    raw_text = row["content"].strip() or (row.get("ocr_text") or "").strip()
    title = raw_text.split("\n", 1)[0]
    return re.sub(r"[\W_]+", "", title.casefold())[:150]


def conflicting_wechat_mp_keys(keys: set[str]) -> bool:
    return any(sum(key.startswith(prefix) for key in keys) > 1 for prefix in ("mp:", "mp_short:"))


@dataclass(eq=False)
class _DedupGroup:
    rows: list[dict]
    keys: set[tuple[str, str]]
    mp_keys: set[str]


def groups(rows: list[dict]) -> list[list[dict]]:
    groups_by_key: dict[tuple[str, str], dict[_DedupGroup, None]] = defaultdict(dict)
    entries = []
    mp_keys_by_title: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        title = normalized_title(row)
        is_mp = row.get("source") == "wechat_mp"
        mp_key = wechat_mp_article_key(row.get("url")) if is_mp else ""
        if title and mp_key:
            mp_keys_by_title[title].add(mp_key)
        entries.append((row, title, is_mp, mp_key))
    ambiguous_mp_titles = {title for title, keys in mp_keys_by_title.items() if conflicting_wechat_mp_keys(keys)}
    for row, title, is_mp, mp_key in entries:
        candidates = []
        mp_keys = {mp_key} if mp_key else set()
        if len(title) >= 10 and (not is_mp or title not in ambiguous_mp_titles):
            candidates.append(("title", title))
            if mp_key.startswith("mp_short:"):
                # The title can identify a resolved article even when its short alias arrived first.
                mp_keys.update(key for key in mp_keys_by_title[title] if key.startswith("mp:"))
        url = row.get("url")
        if url and (not is_mp or mp_key):
            candidates.append(("url", canonical_url(url.strip() if is_mp else url)))
        if mp_key:
            candidates.append(("mp_key", mp_key))
        matches = dict.fromkeys(group for key in candidates for group in groups_by_key.get(key, ()))
        group = None
        for linked in matches:
            if conflicting_wechat_mp_keys(mp_keys | linked.mp_keys):
                continue
            mp_keys.update(linked.mp_keys)
            if group is None:
                group = linked
                continue
            group.rows.extend(linked.rows)
            group.keys.update(linked.keys)
            for key in linked.keys:
                del groups_by_key[key][linked]
                groups_by_key[key][group] = None
        if group is None:
            group = _DedupGroup([], set(), set())
        group.rows.append(row)
        group.mp_keys = mp_keys
        for key in candidates or [("id", row["memory_id"])]:
            group.keys.add(key)
            groups_by_key[key][group] = None
    return [group.rows for group in dict.fromkeys(group for owners in groups_by_key.values() for group in owners)]
