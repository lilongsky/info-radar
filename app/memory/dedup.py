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


def normalized_title(row: dict) -> str:
    raw_text = row["content"].strip() or (row.get("ocr_text") or "").strip()
    title = raw_text.split("\n", 1)[0]
    return re.sub(r"[\W_]+", "", title.casefold())[:150]


@dataclass(eq=False)
class _DedupGroup:
    rows: list[dict]
    keys: set[tuple[str, str]]


def groups(rows: list[dict]) -> list[list[dict]]:
    groups_by_key: dict[tuple[str, str], dict[_DedupGroup, None]] = defaultdict(dict)
    for row in rows:
        title = normalized_title(row)
        candidates = []
        if len(title) >= 10:
            candidates.append(("title", title))
        url = row.get("url")
        if url:
            candidates.append(("url", canonical_url(url)))
        matches = dict.fromkeys(group for key in candidates for group in groups_by_key.get(key, ()))
        group = None
        for linked in matches:
            if group is None:
                group = linked
                continue
            group.rows.extend(linked.rows)
            group.keys.update(linked.keys)
            for key in linked.keys:
                del groups_by_key[key][linked]
                groups_by_key[key][group] = None
        if group is None:
            group = _DedupGroup([], set())
        group.rows.append(row)
        for key in candidates or [("id", row["memory_id"])]:
            group.keys.add(key)
            groups_by_key[key][group] = None
    return [group.rows for group in dict.fromkeys(group for owners in groups_by_key.values() for group in owners)]
