from __future__ import annotations

import json
import re
from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta, timezone
from itertools import combinations, islice
from sqlite3 import Connection, Row

from ..db import Database, parse_utc
from ..pipeline.sanitize import CHAT_SPEAKER_PREFIX, json_value, merge_ocr_text, strip_media_player_noise, strip_source_prefix
from ..schemas import CHANNEL_TIER_SOURCES
from .web import (
    _URL_APOSTROPHE,
    _URL_END_PUNCT,
    _URL_UNIT,
    ProbeEvidence,
    clean_text,
    http_url,
    strip_evidence_parameters,
    unescape_html_entities,
)

_QUERY_FILLER = {
    "latest", "news", "update", "updates", "the", "and", "for",
    "in", "on", "to", "of", "is", "at", "by", "or", "an", "as", "be", "do", "it", "if", "no", "so", "up",
    "we", "he", "me", "my", "us",
}
_CJK_FILLER = re.compile(r"最新(?:进展|消息|动态)?|进展|消息|报道")
_SUBJECT_TOKEN = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]{2,}|[a-z0-9]{2,}")
_EXCERPT_BOUNDARY = re.compile(r"\s|[^\x00-\x7f]")
_URL_PART = rf"(?:{_URL_UNIT}|{_URL_APOSTROPHE})"
_URL_RUN = re.compile(rf"{_URL_PART}*")
_URL_SCHEME = r"[A-Za-z][A-Za-z0-9+.-]*"
_URL_DOMAIN = r"(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}"
_URL_IPV4 = r"(?:[0-9]{1,3}\.){3}[0-9]{1,3}"
_URL_IPV6 = r"\[[0-9A-Fa-f:.]+(?:%[A-Za-z0-9_.~-]+)?\]"
_BARE_URL = re.compile(
    rf"(?<![A-Za-z0-9+.-]){_URL_SCHEME}://(?:{_URL_IPV6}|{_URL_PART}){_URL_PART}*"
    rf"|(?<![A-Za-z0-9:/])//(?:{_URL_DOMAIN}|{_URL_IPV4}|{_URL_IPV6}){_URL_PART}*"
    rf"|(?<![A-Za-z0-9_.@-])(?:(?i:www\.){_URL_PART}+|{_URL_DOMAIN}(?::[0-9]+)?/{_URL_PART}*)"
)
_NOT_BLOCKED = """NOT EXISTS (
    SELECT 1 FROM channel_blacklist b WHERE b.source=r.source
        AND (b.channel_id=r.channel_id OR (r.source='xiaohongshu' AND casefold(b.channel_id)=casefold(r.channel_id)))
)"""


def _meaningful_terms(query: str) -> list[str]:
    subjects = _SUBJECT_TOKEN.findall(_CJK_FILLER.sub(" ", query).casefold())
    return list(dict.fromkeys(term for term in subjects if term not in _QUERY_FILLER))[:12]


def _subject_pattern(term: str) -> re.Pattern[str]:
    if term.isascii():
        return re.compile(rf"(?<![A-Za-z0-9])({term})(?![A-Za-z0-9])", re.I | re.ASCII)
    # A CJK term can occur at overlapping positions.
    return re.compile(rf"(?=({term}))")


def _has_subject_overlap(row: Row, subjects: Sequence[re.Pattern[str]]) -> bool:
    text = row["content"] + "\n" + row["ocr_text"]
    if len(subjects) == 1:
        return subjects[0].search(text) is not None
    # A pair can be disjoint only if one term's earliest end is before the other's latest start.
    spans = []
    for subject in subjects:
        matches = subject.finditer(text)
        if first := next(matches, None):
            last_start = max((match.start(1) for match in matches), default=first.start(1))
            spans.append((first.end(1), last_start))
    return any(end <= other_start or other_end <= start
               for (end, start), (other_end, other_start) in combinations(spans, 2))


def _ranked_hits(conn: Connection, terms: list[str], cutoff: str, excluded: str, limit: int) -> list[Row]:
    phrases = [f'"{term}"' for term in terms if len(term) >= 3]
    # The trigram index cannot find two-character words, which still count toward the required overlap.
    indexed_needed = min(2, len(terms)) - (len(terms) - len(phrases))
    if indexed_needed > 0:
        index_join = "JOIN raw_items_fts ON raw_items_fts.rowid=r.rowid"
        match = "raw_items_fts MATCH :query"
        relevance = "bm25(raw_items_fts),"
        indexed_query = " OR ".join(f"({' AND '.join(group)})" for group in combinations(phrases, indexed_needed))
        query = "{content ocr_text} : (" + indexed_query + ")"
    else:
        index_join = ""
        match = """EXISTS (
            SELECT 1 FROM json_each(:query) WHERE instr(lower(r.content || ' ' || r.ocr_text), value) > 0
        )"""
        query = json.dumps(terms)
        relevance = ""
    rows = conn.execute(f"""
        SELECT r.*, coalesce(t.tier, 'normal') AS channel_tier,
            CASE WHEN r.source NOT IN (SELECT value FROM json_each(:chat_sources)) THEN 1
                 WHEN t.tier='high' THEN 3 ELSE 2 END AS priority
        FROM raw_items r {index_join}
        LEFT JOIN channel_tiers t ON t.source=r.source AND t.channel_id=r.channel_id
        WHERE {match} AND r.status='active' AND r.source != 'email' AND julianday(r.timestamp) >= julianday(:cutoff)
            AND {_NOT_BLOCKED} AND r.memory_id NOT IN (SELECT value FROM json_each(:excluded))
            AND (r.content != '' OR r.ocr_text != '')
            AND (r.source IN (SELECT value FROM json_each(:chat_sources)) OR NOT EXISTS (
                SELECT 1 FROM event_items ei JOIN report_events re ON re.event_id=ei.event_id
                WHERE ei.item_id=r.memory_id
                UNION ALL
                SELECT 1 FROM event_items ei
                JOIN events absorbed ON absorbed.merged_into=ei.event_id
                JOIN report_events re ON re.event_id=absorbed.memory_id
                JOIN json_each(CASE WHEN json_valid(absorbed.sources) THEN absorbed.sources ELSE '[]' END) saved
                WHERE ei.item_id=r.memory_id
                    AND r.memory_id=CASE WHEN saved.type='object' THEN json_extract(saved.value, '$.item_id') END
            ))
        ORDER BY priority DESC, {relevance} julianday(r.timestamp) DESC, r.rowid DESC
        """, dict(query=query, cutoff=cutoff, excluded=excluded, chat_sources=json.dumps(CHANNEL_TIER_SOURCES)))
    subjects = [_subject_pattern(term) for term in terms]
    return list(islice((row for row in rows if _has_subject_overlap(row, subjects)), limit))


def _chat_neighbors(conn: Connection, anchor: Row, moment: datetime, excluded: str,
                    *, minutes: int, limit: int) -> tuple[list[Row], list[Row]]:
    window = timedelta(minutes=minutes)
    args = (anchor["source"], anchor["channel_id"], (moment - window).isoformat(),
            (moment + window).isoformat(), excluded, anchor["timestamp"], anchor["rowid"], limit)
    before, after = (
        conn.execute(f"""
            SELECT r.content,r.ocr_text,r.author,r.timestamp FROM raw_items r
            WHERE r.source=? AND r.channel_id=? AND r.status='active'
                AND julianday(r.timestamp) BETWEEN julianday(?) AND julianday(?)
                AND r.memory_id NOT IN (SELECT value FROM json_each(?)) AND {_NOT_BLOCKED}
                AND (julianday(r.timestamp),r.rowid) {side} (julianday(?),?)
            ORDER BY julianday(r.timestamp) {order},r.rowid {order} LIMIT ?
            """, args).fetchall()
        for side, order in (("<", "DESC"), (">", "ASC"))
    )
    return before[::-1], after


def _word_end(text: str, start: int, end: int) -> int:
    if end < len(text) and not _EXCERPT_BOUNDARY.match(text, end):
        while end > start and not _EXCERPT_BOUNDARY.match(text, end - 1):
            end -= 1
    return end


def _strip_url_closing_quote(url: str) -> str:
    before_punctuation = url.rstrip(_URL_END_PUNCT)
    return before_punctuation.rstrip("'") if before_punctuation.endswith("'") else url


def _url_end(text: str, start: int, end: int) -> int:
    # Consume inline parentheses and leave closing punctuation that wraps the URL.
    depth = 0
    while end < len(text):
        if text[end] == "(":
            depth += 1
        elif text[end] == ")" and depth:
            depth -= 1
        else:
            break
        end = _URL_RUN.match(text, end + 1).end()

    return start + len(_strip_url_closing_quote(text[start:end]))


def _without_links_or_credentials(text: str) -> str:
    # Quoted values can outlast a URL match, so remove parameters first.
    text = strip_evidence_parameters(text)
    parts = []
    end = 0
    while match := _BARE_URL.search(text, end):
        parts.append(text[end:match.start()])
        end = _url_end(text, match.start(), match.end())
    parts.append(text[end:])
    return "".join(parts)


def _redact_evidence_text(text: str) -> str:
    text = _without_links_or_credentials(unescape_html_entities(text))
    return _without_links_or_credentials(clean_text(text)).strip()


def _excerpt(row: Row, limit: int, terms: Sequence[str] = ()) -> str:
    body = strip_media_player_noise(strip_source_prefix(row["content"]))
    text = _redact_evidence_text(merge_ocr_text(body, row["ocr_text"]))
    if len(text) <= limit:
        return text
    positions = [match.start() for term in terms if (match := _subject_pattern(term).search(text))]
    start = max(0, min(positions, default=0) - limit // 4)
    end = min(start + limit, len(text))
    # Non-ASCII text can provide a word boundary in unspaced CJK lines.
    if start and not _EXCERPT_BOUNDARY.match(text, start - 1):
        boundary = _EXCERPT_BOUNDARY.search(text, start, end)
        start = boundary.start() if boundary else end
    end = _word_end(text, start, end)
    excerpt = text[start:end].strip()
    if not excerpt:
        return ""
    return ("…" if start else "") + excerpt + ("…" if end < len(text) else "")


def _tg_line(row: Row, text: str) -> str:
    body = " ".join(text.split())
    if not body or CHAT_SPEAKER_PREFIX.match(body):
        return body
    moment = parse_utc(row["timestamp"])
    author = " ".join(clean_text(row["author"]).split())[:60]
    label = " ".join(part for part in (moment.strftime("%H:%M") if moment else "", author) if part)
    return f"[{label}] {body}" if label else body


def _local_hit(conn: Connection, row: Row, terms: Sequence[str], excluded: str) -> ProbeEvidence | None:
    is_chat = row["source"] in CHANNEL_TIER_SOURCES
    is_telegram = row["source"] == "tg_group"
    anchor = _excerpt(row, 320 if is_telegram else 1000, terms)
    if not anchor:
        return None
    moment = parse_utc(row["timestamp"])
    snippet = anchor
    if is_chat and moment:
        before, after = _chat_neighbors(conn, row, moment, excluded, minutes=10 if is_telegram else 30,
                                        limit=6 if is_telegram else 1)
        messages = [*before, row, *after]
        neighbor_limit = 120 if is_telegram else 450
        excerpts = [anchor if item is row else _excerpt(item, neighbor_limit) for item in messages]
        if is_telegram:
            excerpts = [_tg_line(item, content) for item, content in zip(messages, excerpts, strict=True)]
        snippet = ("\n" if is_telegram else "\n\n").join(filter(None, excerpts))
    first_line = anchor.splitlines()[0]
    title_end = _word_end(first_line, 0, min(250, len(first_line)))
    title = first_line[:title_end].rstrip()
    return ProbeEvidence(
        kind="local_chat" if is_chat else "local_archive", source=row["source"], channel_id=row["channel_id"],
        channel_name=clean_text(row["channel_name"])[:250], channel_tier=row["channel_tier"],
        title=title, snippet=snippet, url=http_url(row["url"]),
        timestamp=moment.isoformat() if moment else row["timestamp"], item_id=row["memory_id"],
        priority=row["priority"],
    )


def salvage_local_evidence(db: Database, queries: Iterable[str], *, exclude_item_ids: Iterable[str] = (),
                           days: int = 14, limit: int = 8) -> list[ProbeEvidence]:
    """Search active raw material, including items from earlier review passes."""
    if limit <= 0:
        return []
    planned = dict.fromkeys(" ".join(clean_text(query).split()) for query in queries)
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    excluded = json.dumps(list(exclude_item_ids))
    candidate_limit = max(limit * 4, 32)
    hits = {}
    with db.connect() as conn:
        conn.create_function("casefold", 1, str.casefold, deterministic=True)
        if not conn.in_transaction:
            conn.execute("BEGIN")
        for query in filter(None, planned):
            if not (terms := _meaningful_terms(query)):
                continue
            for index, row in enumerate(_ranked_hits(conn, terms, cutoff, excluded, candidate_limit)):
                rank = (-row["priority"], index)
                item_id = row["memory_id"]
                if item_id not in hits or rank < hits[item_id][0]:
                    hits[item_id] = (rank, row, terms)
        evidence = []
        for _, row, terms in sorted(hits.values(), key=lambda hit: hit[0]):
            if item := _local_hit(conn, row, terms, excluded):
                evidence.append(item)
                if len(evidence) == limit:
                    break
    return evidence
