from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from html import unescape
from html.entities import html5
from unicodedata import category
from urllib.parse import urlsplit

import httpx

from ..collectors.rss import plain_text
from ..config import Settings
from ..memory.dedup import canonical_url
from ..pipeline.sanitize import clean_lines, json_value, redact

BRAVE_URL = "https://api.search.brave.com/res/v1/web/search"
TAVILY_URL = "https://api.tavily.com/search"
_SEARCH_ERRORS = (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError, RecursionError)
_HTML_ENTITY = re.compile(r"&(?:#[0-9]+|#[xX][0-9a-fA-F]+|[A-Za-z][A-Za-z0-9]+);")

# NUL bounds the approved link placeholders used in summary grounding.
_URL_CHAR = r"""[^\s\x00。！？，、；：（）【】《》“”‘’'"<>()\[\]]"""
# Search text may already contain a redaction placeholder inside a link.
_URL_UNIT = rf"(?:\[(?:邮箱|手机号|号码)\]|{_URL_CHAR})"
_URL_APOSTROPHE = r"'(?=[A-Za-z0-9\u00C0-\u024F\u0370-\u052F\u1E00-\u1EFF._~/%#?&=+-])"
_URL_END_PUNCT = ".,;:!?}"

_CREDENTIAL_KEYS = (
    "xsec_token|token|access_token|refresh_token|api_key|apikey|secret|sig|signature|auth|"
    "password|passwd|cookie|session_id|sessionid|sid|sessdata|bili_jct|ticket"
)
_AUTH_HEADER_KEYS = (
    "authorization|proxy-authorization|x-api-key|x-api-token|x-auth-token|"
    "x-access-token|x-subscription-token|api-key"
)
_PARAMETER_SPACE = r"[\s\u00ad\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]*"
_INLINE_SPACE = r"[ \t\u00ad\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]*"
_UNCLOSED_QUOTED_VALUE = r"""["'](?=[A-Za-z0-9_.~/%#?&=+\\-])(?:\\[^\r\n]|[^"'\\\r\n<>，。！？；：）】》])+"""
# Match complete quoted values first, then the visible tail of a truncated value.
_CSV_QUOTED_VALUE = r'""(?:(?=\S)[^"\r\n]+""|[ \t]+[^"\r\n]+""(?="))'
_QUOTED_VALUE = (
    rf"{_CSV_QUOTED_VALUE}|"
    r'''"(?:[^"\\\r\n]|\\[^\r\n])*"|'(?:[^'\\\r\n]|\\[^\r\n])*'|“[^”\r\n]*”|‘[^’\r\n]*’'''
    rf"|{_UNCLOSED_QUOTED_VALUE}"
)
# A quote followed by prose can close a URL with an empty query value.
_QUERY_QUOTED_VALUE = (
    rf"{_CSV_QUOTED_VALUE}|"
    r'''""|''|"(?=\S)(?:[^"\\\r\n]|\\[^\r\n])*"|'(?=\S)(?:[^'\\\r\n]|\\[^\r\n])*'|“[^”\r\n]*”|‘[^’\r\n]*’'''
    rf"|{_UNCLOSED_QUOTED_VALUE}"
)
_QUERY_PARAMETER = rf"[?&][A-Za-z0-9_.-]+{_PARAMETER_SPACE}="
_COMMA_CREDENTIAL_START = (
    rf",(?:(?ai:{_AUTH_HEADER_KEYS}|set-cookie|cookie){_INLINE_SPACE}:|(?ai:{_CREDENTIAL_KEYS}){_PARAMETER_SPACE}=)"
)
# End unquoted values before the next query parameter, comma-delimited credential, or closing single quote.
# Consecutive commas can mark a CSV field emptied by earlier credential removal.
_PARAMETER_PART = (
    rf"(?!{_QUERY_PARAMETER}|{_COMMA_CREDENTIAL_START}|,,)"
    rf"(?:{_URL_UNIT}|{_URL_APOSTROPHE}(?=[{_URL_END_PUNCT}]*(?![{_URL_END_PUNCT}]){_URL_UNIT}))"
)
_UNQUOTED_PART = rf"(?:(?![,;]){_PARAMETER_PART})"
_QUERY_UNQUOTED_PART = rf"(?:(?![;]|{_COMMA_CREDENTIAL_START}|,(?![A-Za-z0-9_.~/%#?&=+-])){_PARAMETER_PART})"
_SEMICOLON_ITEM = (
    rf";(?:[A-Za-z0-9_.-]+{_PARAMETER_SPACE}={_PARAMETER_SPACE}(?:{_QUOTED_VALUE}|{_UNQUOTED_PART}*)"
    rf"|[A-Za-z0-9_.~/%#?&=+-]{_UNQUOTED_PART}*)"
)
_QUERY_SEMICOLON_ITEM = (
    rf";(?:[A-Za-z0-9_.-]+{_PARAMETER_SPACE}={_PARAMETER_SPACE}(?:{_QUERY_QUOTED_VALUE}|{_QUERY_UNQUOTED_PART}*)"
    rf"|[A-Za-z0-9_.~/%#?&=+-]{_QUERY_UNQUOTED_PART}*)"
)
_BARE_CREDENTIAL = re.compile(
    rf"[?&](?ai:{_CREDENTIAL_KEYS}){_PARAMETER_SPACE}={_PARAMETER_SPACE}"
    rf"(?:{_QUERY_QUOTED_VALUE}|{_QUERY_UNQUOTED_PART}*(?:{_QUERY_SEMICOLON_ITEM})*)"
    rf"|(?<![?&A-Za-z0-9_])(?ai:{_CREDENTIAL_KEYS}){_PARAMETER_SPACE}={_PARAMETER_SPACE}"
    rf"(?:{_QUOTED_VALUE}|{_UNQUOTED_PART}*(?:{_SEMICOLON_ITEM})*)"
)
_AUTH_SCHEMES = "bearer|basic|token|apikey|oauth|digest|negotiate|mutual|hoba|aws4-hmac-sha256"
_COOKIE_PAIR = rf"[A-Za-z0-9_.-]+{_INLINE_SPACE}={_INLINE_SPACE}(?:{_QUOTED_VALUE}|{_UNQUOTED_PART}*)"
_COOKIE_HEADER_ITEM = rf";{_INLINE_SPACE}(?:{_COOKIE_PAIR}|(?i:httponly|secure|partitioned))"
_AUTH_PARAM = rf"[A-Za-z0-9_.-]+{_INLINE_SPACE}={_INLINE_SPACE}(?:{_QUOTED_VALUE}|[^\s,\"'<>，。！？；：）】》]+)"
_CREDENTIAL_HEADER = re.compile(
    rf"(?<![A-Za-z0-9_-])(?ai:{_AUTH_HEADER_KEYS}){_INLINE_SPACE}:{_INLINE_SPACE}"
    rf"(?:(?ai:{_AUTH_SCHEMES})[ \t]+)?(?:{_AUTH_PARAM}|{_QUOTED_VALUE}|[^\s,\"'<>，。！？；：）】》]+)"
    rf"(?:{_INLINE_SPACE},{_INLINE_SPACE}{_AUTH_PARAM})*"
    rf"|(?<![A-Za-z0-9_-])(?ai:set-cookie|cookie){_INLINE_SPACE}:{_INLINE_SPACE}"
    rf"{_COOKIE_PAIR}(?:{_COOKIE_HEADER_ITEM})*"
)
_CREDENTIAL_OR_HEADER = re.compile(rf"{_CREDENTIAL_HEADER.pattern}|{_BARE_CREDENTIAL.pattern}")
_EVIDENCE_PARAMETER = re.compile(
    rf"{_CREDENTIAL_HEADER.pattern}|{_BARE_CREDENTIAL.pattern}"
    rf"|{_QUERY_PARAMETER}{_PARAMETER_SPACE}(?:{_QUERY_QUOTED_VALUE}|(?:{_PARAMETER_PART})*)"
)


@dataclass(frozen=True)
class ProbeEvidence:
    kind: str
    source: str
    channel_id: str = ""
    channel_name: str = ""
    channel_tier: str = "normal"
    title: str = ""
    snippet: str = ""
    url: str = ""
    timestamp: str = ""
    item_id: str = ""
    priority: int = 0
    contributors: tuple[dict, ...] = ()


def clean_text(value: object) -> str:
    if not isinstance(value, str):
        return ""
    text = "".join(char for char in value if char in "\r\n\t" or category(char) not in {"Cc", "Cf", "Cs"})
    return redact(clean_lines(text))


def unescape_html_entities(text: str) -> str:
    """Decode up to two layers of semicolon-terminated HTML entities."""
    def decode(match: re.Match[str]) -> str:
        reference = match[0]
        if reference.startswith("&#"):
            return unescape(reference)
        return html5.get(reference[1:], reference)

    decoded = _HTML_ENTITY.sub(decode, text)
    return _HTML_ENTITY.sub(decode, decoded) if decoded != text else decoded


def _strip_credentials(text: str) -> str:
    return _CREDENTIAL_OR_HEADER.sub("", text)


def clean_search_text(value: object) -> str:
    if not isinstance(value, str):
        return ""
    # Protect literal ampersands from the HTML parser's semicolon-less decoding.
    text = unescape_html_entities(plain_text(value.replace("&", "&amp;")))
    # Match credentials before normalization and again after it removes format characters inside keys.
    text = _strip_credentials(text)
    return " ".join(_strip_credentials(clean_text(text)).split())


def strip_evidence_parameters(text: str) -> str:
    return _EVIDENCE_PARAMETER.sub("", text)


def http_url(value: object) -> str:
    if not isinstance(value, str):
        return ""
    url = value.strip()
    if not url.lower().startswith(("http://", "https://")) or any(
        char.isspace() or char in '\\<>"' or category(char) in {"Cc", "Cf", "Cs"} for char in url
    ):
        return ""
    try:
        target = urlsplit(url)
        if target.hostname and target.port != 0 and target.username is None:
            return url
    except ValueError:
        pass
    return ""


def _web_hits(rows: object, provider: str, snippet_field: str, limit: int) -> list[ProbeEvidence]:
    hits = []
    for row in json_value(rows, []):
        if not isinstance(row, dict) or not (url := http_url(row.get("url"))):
            continue
        title = clean_search_text(row.get("title"))[:250]
        snippet = clean_search_text(row.get(snippet_field))[:900]
        if title or snippet:
            hits.append(ProbeEvidence(f"web_{provider}", provider, title=title or urlsplit(url).netloc or url,
                                      snippet=snippet, url=url,
                                      timestamp=clean_text(row.get("page_age") or row.get("published_date"))[:60]))
            if len(hits) == limit:
                break
    return hits


def search_brave(settings: Settings, query: str, *, count: int = 5, freshness: str = "pw") -> list[ProbeEvidence]:
    key = settings.get("BRAVE_API_KEY").strip()
    if not key or count <= 0:
        return []
    try:
        with settings.http(BRAVE_URL, timeout=15) as client:
            response = client.get(BRAVE_URL, headers={"Accept": "application/json", "X-Subscription-Token": key},
                                  params={"q": query, "count": count, "freshness": freshness})
            response.raise_for_status()
            payload = json_value(response.json(), {})
        return _web_hits(json_value(payload.get("web"), {}).get("results"), "brave", "description", count)
    except _SEARCH_ERRORS:
        return []


def search_tavily(settings: Settings, query: str, *, max_results: int = 4, topic: str = "news",
                  days: int = 7) -> list[ProbeEvidence]:
    key = settings.get("TAVILY_API_KEY").strip()
    if not key or max_results <= 0:
        return []
    try:
        with settings.http(TAVILY_URL, timeout=20) as client:
            response = client.post(TAVILY_URL, json={
                "api_key": key, "query": query, "search_depth": "basic", "topic": topic, "days": days,
                "max_results": max_results, "include_raw_content": False,
            })
            response.raise_for_status()
            payload = json_value(response.json(), {})
        return _web_hits(payload.get("results"), "tavily", "content", max_results)
    except _SEARCH_ERRORS:
        return []


class WebSearchRouter:
    def __init__(self, settings: Settings):
        self.settings = settings

    def search(self, queries: Iterable[str], *, deep: bool = False, max_results: int = 6) -> list[ProbeEvidence]:
        planned = list(dict.fromkeys(query.strip() for query in queries if query.strip()))[:2]
        if not planned or max_results <= 0:
            return []

        seen: set[str] = set()

        def unique(hits: list[ProbeEvidence]) -> list[ProbeEvidence]:
            fresh = []
            for hit in hits:
                key = canonical_url(hit.url)
                if key and key not in seen:
                    seen.add(key)
                    fresh.append(hit)
            return fresh

        brave = []
        for query in planned:
            brave.extend(unique(search_brave(self.settings, query)))
            if not deep and len(brave) >= max_results:
                break
        tavily = []
        if deep or not brave:
            for query in planned:
                tavily = unique(search_tavily(self.settings, query))
                if tavily:
                    break
        if tavily and max_results > 1:
            # Keep room for a distinct Tavily result on a deep search.
            brave = brave[:max_results - 1]
        return (brave + tavily)[:max_results]
