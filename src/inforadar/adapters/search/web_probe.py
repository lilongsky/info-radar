"""Public web search adapter (Brave + Tavily) with strict URL validation and graceful degradation."""

from __future__ import annotations

import os
import re
from collections.abc import Sequence
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx

_BRAVE_URL = "https://api.search.brave.com/res/v1/web/search"
_TAVILY_URL = "https://api.tavily.com/search"
_FORBIDDEN_URL_CHARS = re.compile(r'[\s\x00-\x1f\x7f<>"\\]')
_TAG_RE = re.compile(r"<[^>]+>")


def _is_valid_http_url(raw: str) -> bool:
    if not raw or _FORBIDDEN_URL_CHARS.search(raw):
        return False
    try:
        parsed = urlsplit(raw)
        port = parsed.port
    except ValueError:
        return False
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        return False
    if port is not None and not (1 <= port <= 65535):
        return False
    return True


def _canonical_url(raw: str) -> str:
    parsed = urlsplit(raw)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    is_default = port is None or (scheme == "http" and port == 80) or (scheme == "https" and port == 443)
    host_fmt = f"[{host}]" if ":" in host and not host.startswith("[") else host
    netloc = host_fmt if is_default else f"{host_fmt}:{port}"
    path = parsed.path or "/"
    if len(path) > 1:
        path = path.rstrip("/")
    return urlunsplit((scheme, netloc, path, parsed.query, ""))


def _clean_text(value: Any, max_len: int) -> str:
    if not isinstance(value, str):
        return ""
    text = _TAG_RE.sub("", value)
    text = " ".join(text.split())
    return text[:max_len]


class PublicWebSearchAdapter:
    """Read-only public web search across Brave Search and Tavily News APIs."""

    def __init__(
        self,
        *,
        brave_api_key: str | None = None,
        tavily_api_key: str | None = None,
        timeout: float = 10.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._brave_key = (
            os.environ.get("BRAVE_API_KEY", "").strip()
            if brave_api_key is None
            else brave_api_key.strip()
        )
        self._tavily_key = (
            os.environ.get("TAVILY_API_KEY", "").strip()
            if tavily_api_key is None
            else tavily_api_key.strip()
        )
        self._timeout = max(1.0, float(timeout))
        self._client = client

    def is_configured(self) -> bool:
        """Return True when at least one search provider API key is available."""
        return bool(self._brave_key or self._tavily_key)

    def _query_brave(self, client: httpx.Client, query: str, count: int) -> list[dict[str, str]]:
        if not self._brave_key:
            return []
        try:
            resp = client.get(
                _BRAVE_URL,
                headers={
                    "Accept": "application/json",
                    "X-Subscription-Token": self._brave_key,
                },
                params={"q": query, "count": count},
                timeout=self._timeout,
                follow_redirects=False,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
        except (httpx.HTTPError, ValueError, TypeError):
            return []
        web = data.get("web") if isinstance(data, dict) else None
        raw_results = web.get("results") if isinstance(web, dict) else None
        if not isinstance(raw_results, list):
            return []
        items: list[dict[str, str]] = []
        for entry in raw_results:
            if not isinstance(entry, dict):
                continue
            url = str(entry.get("url") or "").strip()
            if not _is_valid_http_url(url):
                continue
            items.append({
                "title": _clean_text(entry.get("title"), 240) or url,
                "url": url,
                "snippet": _clean_text(entry.get("description"), 400),
                "provider": "brave",
            })
        return items

    def _query_tavily(self, client: httpx.Client, query: str, count: int) -> list[dict[str, str]]:
        if not self._tavily_key:
            return []
        try:
            resp = client.post(
                _TAVILY_URL,
                json={
                    "api_key": self._tavily_key,
                    "query": query,
                    "max_results": count,
                    "topic": "news",
                },
                timeout=self._timeout,
                follow_redirects=False,
            )
            if resp.status_code != 200:
                return []
            data = resp.json()
        except (httpx.HTTPError, ValueError, TypeError):
            return []
        raw_results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(raw_results, list):
            return []
        items: list[dict[str, str]] = []
        for entry in raw_results:
            if not isinstance(entry, dict):
                continue
            url = str(entry.get("url") or "").strip()
            if not _is_valid_http_url(url):
                continue
            items.append({
                "title": _clean_text(entry.get("title"), 240) or url,
                "url": url,
                "snippet": _clean_text(entry.get("content"), 400),
                "provider": "tavily",
            })
        return items

    def search(self, queries: Sequence[str], *, limit: int = 6) -> tuple[dict[str, str], ...]:
        """Search public web sources, validating URLs and deduplicating canonically."""
        if not self.is_configured():
            return ()
        cleaned_queries: list[str] = []
        seen_q: set[str] = set()
        for q in queries:
            norm = " ".join(str(q).split())[:240]
            if norm and norm.lower() not in seen_q:
                seen_q.add(norm.lower())
                cleaned_queries.append(norm)
        if not cleaned_queries:
            return ()

        bounded_limit = max(1, min(int(limit), 20))
        results: list[dict[str, str]] = []
        seen_urls: set[str] = set()

        def _run_with(client: httpx.Client) -> None:
            for query in cleaned_queries[:3]:
                if len(results) >= bounded_limit:
                    break
                remaining = bounded_limit - len(results)
                per_provider = max(2, min(remaining, 10))
                candidates = self._query_brave(client, query, per_provider)
                candidates.extend(self._query_tavily(client, query, per_provider))
                for item in candidates:
                    canon = _canonical_url(item["url"])
                    if canon in seen_urls:
                        continue
                    seen_urls.add(canon)
                    results.append(item)
                    if len(results) >= bounded_limit:
                        break

        if self._client is not None:
            _run_with(self._client)
        else:
            with httpx.Client(
                timeout=self._timeout,
                trust_env=False,
                follow_redirects=False,
            ) as client:
                _run_with(client)
        return tuple(results)
