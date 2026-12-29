"""Read-only Xiaohongshu HTTP MCP client, screening logger, and V2 artifact collector."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.sources import XhsScreenLogRecord
from inforadar.ports.source_config import SourceConfigStorePort

XHS_SOURCE = "xiaohongshu"
CONFIG_KV_KEY = "xiaohongshu:config"
KEYWORD_CURSOR_KEY = "xiaohongshu:keyword_cursor"
DEFAULT_BLOCKED_TOPICS = ("娱乐八卦", "明星动态", "情感吐槽", "纯自拍颜值", "带货硬广", "低质段子")
_READ_ONLY_ROUTES = frozenset({
    ("GET", "/health"), ("GET", "/api/v1/login/status"), ("GET", "/api/v1/login/qrcode"),
    ("DELETE", "/api/v1/login/cookies"), ("GET", "/api/v1/feeds/list"),
    ("POST", "/api/v1/feeds/search"), ("POST", "/api/v1/feeds/detail"), ("POST", "/api/v1/user/profile"),
})
_AD_FUNNEL_RE = re.compile(
    r"一对一.*咨询|私信领|加微|(?<![a-z0-9])vx(?![a-z0-9])|接商单|副业.*变现|卖课|带货"
    r"|(?:私信|后台|评论区?|回复)[^。\n]{0,8}领\s*取?资料",
    re.IGNORECASE,
)


class XhsError(RuntimeError):
    """Xiaohongshu MCP operation failed."""


class XhsUnavailableError(XhsError):
    """Xiaohongshu MCP sidecar could not be reached or rejected auth."""


class XhsLoginRequiredError(XhsError):
    """Xiaohongshu account requires QR re-login."""


@dataclass(frozen=True, slots=True)
class XhsCollectResult:
    """CollectResult-compatible outcome with deferred cursor updates."""

    source: str = XHS_SOURCE
    artifacts: tuple[ArtifactEnvelope, ...] = ()
    fetched_count: int = 0
    errors: tuple[str, ...] = ()
    meta: dict[str, Any] = field(default_factory=dict)
    cursor_updates: dict[str, str] = field(default_factory=dict)


class XhsConfig(BaseModel):
    """Validated Xiaohongshu collector configuration stored in collector_kv."""

    model_config = ConfigDict(extra="forbid", strict=True)

    enabled: bool = True
    collect_home_feed: bool = True
    keywords: tuple[str, ...] = ()
    keywords_per_run: int = Field(default=1, ge=1, le=10)
    max_details_per_run: int = Field(default=6, ge=1, le=20)
    pre_click_screening_enabled: bool = True
    interest_slots: int = Field(default=4, ge=0, le=20)
    explore_slots: int = Field(default=2, ge=0, le=20)
    min_click_score: float = Field(default=0.55, ge=0.0, le=1.0)
    blocked_topics: tuple[str, ...] = DEFAULT_BLOCKED_TOPICS


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _now_ms() -> int:
    return int(time.time() * 1000)


def _artifact_uid(channel: str, native_id: str, title: str, text: str) -> str:
    raw = json.dumps({"title": title, "text": text}, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return hashlib.sha256(f"{XHS_SOURCE}\0{channel}\0{native_id}\0{digest}".encode("utf-8")).hexdigest()[:32]


def _validate_qr_data_uri(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 1_500_000:
        raise XhsError("Invalid XHS QR image payload")
    raw = value.strip()
    if raw.startswith(("data:image/png;base64,", "data:image/svg+xml;base64,")):
        prefix, _, b64 = raw.partition(",")
        try:
            base64.b64decode(b64, validate=True)
        except ValueError:
            raise XhsError("Invalid XHS QR base64 data") from None
        return f"{prefix},{b64}"
    try:
        decoded = base64.b64decode(raw, validate=True)
    except ValueError:
        raise XhsError("Invalid XHS QR base64 payload") from None
    if decoded.startswith(b"\x89PNG"):
        return f"data:image/png;base64,{raw}"
    raise XhsError("Unsupported XHS QR image format")


def import_cookies_from_file(cookie_path: Path) -> list[dict[str, Any]]:
    """Explicitly load XHS cookies from a user-provided JSON path (never reads V1 automatically)."""
    path = Path(cookie_path)
    if not path.is_file():
        raise FileNotFoundError(f"Cookie file not found: {path}")
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw, list):
        return [c for c in raw if isinstance(c, dict)]
    if isinstance(raw, dict) and isinstance(raw.get("cookies"), list):
        return [c for c in raw["cookies"] if isinstance(c, dict)]
    raise ValueError("Unsupported cookie JSON format")


class XhsMcpClient:
    """Strict loopback-only HTTP client for `com.inforadar.xiaohongshu_mcp`."""

    def __init__(
        self, base_url: str | None = None, *, token: str | None = None,
        timeout: float = 30.0, http_factory: Callable[[], httpx.Client] | None = None,
    ) -> None:
        self.base_url = (base_url or os.environ.get("XHS_MCP_BASE_URL") or "http://127.0.0.1:18060").strip().rstrip("/")
        self.token = (token if token is not None else os.environ.get("XHS_MCP_TOKEN", "")).strip()
        self._timeout = timeout
        self._http_factory = http_factory or (lambda: httpx.Client(timeout=self._timeout, follow_redirects=False, trust_env=False))

    def _validate_base_url(self) -> None:
        p = urlsplit(self.base_url)
        if p.scheme != "http" or p.hostname not in {"127.0.0.1", "::1", "localhost"} or p.username is not None or p.port is None or p.path or p.query or p.fragment:
            raise XhsUnavailableError("XHS_MCP_BASE_URL must be a loopback http://host:port URL")

    def _request(self, method: str, path: str, body: Mapping[str, Any] | None = None) -> dict[str, Any]:
        if (method, path) not in _READ_ONLY_ROUTES:
            raise ValueError(f"Unsupported XHS MCP route: {method} {path}")
        self._validate_base_url()
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        try:
            with self._http_factory() as client:
                resp = client.request(method, f"{self.base_url}{path}", json=dict(body) if body is not None else None, headers=headers, follow_redirects=False)
            payload = resp.json()
        except (httpx.HTTPError, OSError, ValueError):
            raise XhsUnavailableError("Xiaohongshu MCP sidecar unreachable") from None
        if not isinstance(payload, dict):
            raise XhsUnavailableError("Invalid Xiaohongshu MCP response")
        if resp.is_success and payload.get("success") is True and isinstance(payload.get("data"), dict):
            return payload["data"]
        details = str(payload.get("details") or payload.get("message") or "").lower()
        if payload.get("code") in {"LOGIN_REQUIRED", "AUTH_REQUIRED", "NOT_LOGGED_IN"} or any(
            phrase in details for phrase in ("请先登录", "未登录", "登录已失效", "login required", "not logged in")
        ):
            raise XhsLoginRequiredError("Xiaohongshu login required")
        if resp.status_code in {401, 403, 502, 503, 504}:
            raise XhsUnavailableError("Xiaohongshu MCP sidecar unavailable or unauthorized")
        raise XhsError("Xiaohongshu MCP operation failed")

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def login_status(self) -> dict[str, Any]:
        data = self._request("GET", "/api/v1/login/status")
        if not isinstance(data.get("is_logged_in"), bool):
            raise XhsUnavailableError("Invalid login status response")
        return {"is_logged_in": data["is_logged_in"], "username": str(data.get("username") or "")}

    def login_qrcode(self) -> dict[str, Any]:
        data = self._request("GET", "/api/v1/login/qrcode")
        if data.get("is_logged_in") is True:
            return {"status": "confirmed", "qr_data_uri": None, "timeout": 0}
        return {"status": "pending", "qr_data_uri": _validate_qr_data_uri(data.get("img")), "timeout": str(data.get("timeout") or "120s")}

    def logout(self) -> None:
        self._request("DELETE", "/api/v1/login/cookies")

    def list_feeds(self) -> list[dict[str, Any]]:
        return [f for f in (self._request("GET", "/api/v1/feeds/list").get("feeds") or []) if isinstance(f, dict)]

    def search(self, keyword: str) -> list[dict[str, Any]]:
        return [f for f in (self._request("POST", "/api/v1/feeds/search", {"keyword": keyword}).get("feeds") or []) if isinstance(f, dict)]

    def detail(self, feed_id: str, xsec_token: str) -> dict[str, Any]:
        data = self._request("POST", "/api/v1/feeds/detail", {"feed_id": feed_id, "xsec_token": xsec_token, "load_all_comments": False})
        inner = data.get("data") if isinstance(data.get("data"), dict) else data
        return inner if isinstance(inner, dict) else {}


def _screen_candidate(title: str, cover_text: str, config: XhsConfig) -> tuple[str, float, float, float, str, str]:
    combined = f"{title}\n{cover_text}".strip()
    if not combined:
        return "reject", 0.1, 0.0, 0.05, "unclear", "标题和封面均无有效信息"
    for blocked in config.blocked_topics:
        if blocked and blocked in combined:
            return "reject", 0.2, 0.0, 0.1, "low_value_ent", f"命中屏蔽话题：{blocked}"
    if _AD_FUNNEL_RE.search(combined):
        return "reject", 0.15, 0.0, 0.08, "ad_funnel", "疑似引流/广告内容"
    quality = min(0.9, 0.45 + min(len(combined), 90) / 200.0)
    relevance = 0.65 if any(kw in combined for kw in config.keywords if kw) else 0.45
    score = round(0.55 * quality + 0.45 * relevance, 3)
    if score >= config.min_click_score and relevance >= 0.6:
        return "interest", round(quality, 3), round(relevance, 3), score, "experience", "命中关注关键词且信息密度较高"
    if score >= config.min_click_score:
        return "explore", round(quality, 3), round(relevance, 3), score, "insight", "具备具体信息值得探索"
    return "reject", round(quality, 3), round(relevance, 3), score, "unclear", "低于点击阈值"


class XhsCollector:
    """Read-only Xiaohongshu collector with screening logs and graceful degradation."""

    source_name = XHS_SOURCE

    def __init__(self, store: SourceConfigStorePort, *, client: XhsMcpClient | None = None, base_url: str | None = None, token: str | None = None) -> None:
        self._store = store
        self._client = client or XhsMcpClient(base_url=base_url, token=token)

    def get_config(self) -> XhsConfig:
        raw = self._store.get_collector_kv(CONFIG_KV_KEY)
        if not raw:
            return XhsConfig()
        try:
            data = json.loads(raw)
            for k in ("keywords", "blocked_topics"):
                if isinstance(data.get(k), list):
                    data[k] = tuple(data[k])
            return XhsConfig.model_validate(data)
        except Exception:
            return XhsConfig()

    def save_config(self, config: XhsConfig | Mapping[str, Any]) -> XhsConfig:
        incoming = dict(config) if isinstance(config, Mapping) else config.model_dump()
        merged = {**self.get_config().model_dump(), **incoming}
        for k in ("keywords", "blocked_topics"):
            if isinstance(merged.get(k), list):
                merged[k] = tuple(str(v).strip() for v in merged[k] if str(v).strip())
        validated = XhsConfig.model_validate(merged)
        self._store.set_collector_kv(CONFIG_KV_KEY, validated.model_dump_json(), updated_at=_now_iso())
        return validated

    def _next_keywords_plan(self, config: XhsConfig) -> tuple[list[str], int | None]:
        if not config.keywords:
            return [], None
        raw = self._store.get_collector_kv(KEYWORD_CURSOR_KEY)
        start = int(raw) % len(config.keywords) if raw and raw.isdigit() else 0
        count = min(config.keywords_per_run, len(config.keywords))
        return [config.keywords[(start + i) % len(config.keywords)] for i in range(count)], (start + count) % len(config.keywords)

    def collect(self, *, run_kind: str = "scheduled", limit: int | None = None) -> XhsCollectResult:
        """Run one read-only collection pass returning CollectResult with deferred cursors."""
        config = self.get_config()
        if not config.enabled:
            return XhsCollectResult(source=XHS_SOURCE)
        cursors: dict[str, str] = {}
        errors: list[str] = []
        sources: list[tuple[str, str, list[dict[str, Any]]]] = []
        try:
            if config.collect_home_feed and not self._store.is_channel_blacklisted(XHS_SOURCE, "home_feed"):
                sources.append(("home_feed", "小红书推荐", self._client.list_feeds()))
            keywords, next_kw_idx = self._next_keywords_plan(config)
            if next_kw_idx is not None:
                cursors[KEYWORD_CURSOR_KEY] = str(next_kw_idx)
            for kw in keywords:
                if not self._store.is_channel_blacklisted(XHS_SOURCE, f"search:{kw}"):
                    sources.append((f"search:{kw}", f"小红书搜索 · {kw}", self._client.search(kw)))
        except XhsError as exc:
            errors.append(type(exc).__name__)
            return XhsCollectResult(source=XHS_SOURCE, errors=tuple(errors))

        max_clicks = config.max_details_per_run if limit is None else max(1, min(limit, config.max_details_per_run))
        clicked_count, known_ms, run_at, artifacts = 0, _now_ms(), _now_iso(), []
        for cid, cname, feeds in sources:
            for card in feeds:
                feed_id = str(card.get("id") or card.get("feed_id") or "").strip()
                if not feed_id:
                    continue
                nc = card.get("noteCard") if isinstance(card.get("noteCard"), Mapping) else card
                title = str(nc.get("displayTitle") or nc.get("title") or "").strip()
                user = nc.get("user") if isinstance(nc.get("user"), Mapping) else {}
                author = str(user.get("nickname") or user.get("nickName") or "").strip()
                xsec = str(card.get("xsecToken") or card.get("xsec_token") or "").strip()
                bucket, qual, rel, score, kind, reason = _screen_candidate(title, "", config)
                should_click = (not config.pre_click_screening_enabled or bucket in {"interest", "explore"}) and clicked_count < max_clicks
                desc = ""
                if should_click and xsec:
                    try:
                        detail = self._client.detail(feed_id, xsec)
                        note = detail.get("note") if isinstance(detail.get("note"), Mapping) else {}
                        desc, title = str(note.get("desc") or "").strip(), str(note.get("title") or title).strip()
                    except XhsError as exc:
                        errors.append(f"detail:{feed_id}:{type(exc).__name__}")
                        should_click = False
                self._store.append_xhs_screen_log(XhsScreenLogRecord(
                    run_at=run_at, run_kind=run_kind, channel_id=cid, channel_name=cname, lane="regular",
                    feed_id=feed_id, title=title, author=author, bucket=bucket, quality=qual,
                    relevance=rel, score=score, content_kind=kind, reason=reason, clicked=should_click,
                ))
                if not should_click:
                    continue
                clicked_count += 1
                text, url = "\n".join(p for p in (title, desc) if p), f"https://www.xiaohongshu.com/explore/{feed_id}"
                artifacts.append(ArtifactEnvelope(
                    uid=_artifact_uid(cid, feed_id, title, text), source=XHS_SOURCE, channel=cid,
                    native_id=feed_id, rev=1, posted_ms=None, received_ms=known_ms, known_ms=known_ms,
                    scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, fmt=1,
                    body=ArtifactBody(title=title or None, text=text, author=author or None, url=url, canonical_url=url),
                ))
        return XhsCollectResult(
            source=XHS_SOURCE, artifacts=tuple(artifacts), fetched_count=len(artifacts),
            errors=tuple(errors), cursor_updates=cursors,
        )
