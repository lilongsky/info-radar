"""Read-only Bilibili follows sync, discovery/search, dynamic feed, and subtitles collector."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx

from inforadar.adapters.sources.bilibili_auth import DEFAULT_UA, extract_bvid, load_cookies, mixin_key, sign_wbi
from inforadar.adapters.sources.bilibili_config import BilibiliDiscoveryConfig, load_discovery_config, pick_round_robin_keywords, save_discovery_config
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.sources import BilibiliFollowRecord, BilibiliTier
from inforadar.ports.source_config import SourceConfigStorePort

BILI_API_BASE = "https://api.bilibili.com"
_CDN_SUFFIXES = ("bilibili.com", "hdslb.com", "bilivideo.com", "bilivideo.cn", "biliapi.net", "biliapi.com", "biliimg.com")
_CORE_GROUP_TOKENS = ("特别关注", "核心", "重点", "必看", "core", "vip")
_MUTED_GROUP_TOKENS = ("屏蔽", "静音", "忽略", "抽奖", "muted", "mute", "ignore")
_LOTTERY_KEYWORDS = ("转发抽奖", "抽奖详情", "预约抽奖")
_CURSOR_DYNAMIC = "bilibili:dynamic:cursor"
_CURSOR_POPULAR = "bilibili:popular:last_run_at"
_CURSOR_SEARCH = "bilibili:search:cursor"


@dataclass(frozen=True, slots=True)
class BilibiliCollectResult:
    """CollectResult-compatible outcome with deferred cursor updates."""
    source: str = "bilibili"
    artifacts: tuple[ArtifactEnvelope, ...] = ()
    fetched_count: int = 0
    errors: tuple[str, ...] = ()
    meta: dict[str, Any] = field(default_factory=dict)
    cursor_updates: dict[str, str] = field(default_factory=dict)


def _now_iso() -> str: return datetime.now(timezone.utc).isoformat()
def _now_ms() -> int: return int(time.time() * 1000)
def _id_key(item_id: str) -> tuple[int, int, str]: return (0, int(item_id), "") if item_id.isdigit() else (1, 0, item_id)


def _allowed_cdn_url(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        return ""
    raw = f"https:{value}" if value.startswith("//") else value.strip()
    try:
        p = urlsplit(raw)
        host = (p.hostname or "").lower().rstrip(".")
        if p.scheme not in {"http", "https"} or p.username is not None or p.password is not None:
            return ""
        return urlunsplit(("https", host, p.path, p.query, "")) if any(host == s or host.endswith(f".{s}") for s in _CDN_SUFFIXES) else ""
    except ValueError:
        return ""


def map_group_to_tier(
    group_names: Sequence[str], *, special: bool = False, overrides: Mapping[str, BilibiliTier] | None = None,
) -> BilibiliTier:
    """Map Bilibili follow group labels to V2 tier (`core` / `normal` / `muted`)."""
    if special:
        return "core"
    if overrides:
        for name in group_names:
            if name in overrides:
                return overrides[name]
    lowered = [g.strip().casefold() for g in group_names if isinstance(g, str) and g.strip()]
    if any(any(tok in g for tok in _MUTED_GROUP_TOKENS) for g in lowered):
        return "muted"
    if any(any(tok in g for tok in _CORE_GROUP_TOKENS) for g in lowered):
        return "core"
    return "normal"


def _make_envelope(
    *, channel: str, native_id: str, title: str, text: str, author: str,
    url: str, posted_ms: int | None, known_ms: int, subtitles: tuple[str, ...] = (),
) -> ArtifactEnvelope:
    body = ArtifactBody(
        title=title or None, text=text, author=author or None,
        url=url or None, canonical_url=url or None, subtitles=subtitles,
    )
    payload = {
        "title": body.title or "", "text": body.text, "author": body.author or "",
        "url": body.url or "", "canonical_url": body.canonical_url or "",
        "quote_text": body.quote_text or "", "subtitles": list(body.subtitles),
        "hot_comments": [], "danmaku": [], "ocr_texts": [],
    }
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    uid = hashlib.sha256(f"bilibili\0{channel}\0{native_id}\0{digest}".encode("utf-8")).hexdigest()[:32]
    return ArtifactEnvelope(
        uid=uid, source="bilibili", channel=channel, native_id=native_id, rev=1,
        posted_ms=posted_ms, received_ms=known_ms, known_ms=known_ms,
        scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, fmt=1, body=body,
    )


def _extract_dynamic_fields(node: Mapping[str, Any]) -> tuple[str, str, str, str, int | None, int | None]:
    mods = node.get("modules") if isinstance(node.get("modules"), Mapping) else {}
    author_mod = mods.get("module_author") if isinstance(mods.get("module_author"), Mapping) else {}
    dyn = mods.get("module_dynamic") if isinstance(mods.get("module_dynamic"), Mapping) else {}
    major = dyn.get("major") if isinstance(dyn.get("major"), Mapping) else {}
    archive = major.get("archive") if isinstance(major.get("archive"), Mapping) else {}
    opus = major.get("opus") if isinstance(major.get("opus"), Mapping) else {}
    article = major.get("article") if isinstance(major.get("article"), Mapping) else {}
    desc = dyn.get("desc") if isinstance(dyn.get("desc"), Mapping) else {}
    summary = opus.get("summary") if isinstance(opus.get("summary"), Mapping) else {}
    title = next((v.strip() for v in (archive.get("title"), opus.get("title"), article.get("title")) if isinstance(v, str) and v.strip()), "")
    post_text = next((v.strip() for v in (desc.get("text"), summary.get("text")) if isinstance(v, str) and v.strip()), "")
    card_desc = next((v.strip() for v in (archive.get("desc"), article.get("desc")) if isinstance(v, str) and v.strip()), "")
    body = "\n".join(dict.fromkeys(p for p in (post_text, card_desc) if p))
    bvid = extract_bvid(archive.get("bvid"), major.get("bvid"), archive.get("jump_url"), title, body)
    up_name = str(author_mod.get("name") or "").strip()[:250]
    up_mid = author_mod["mid"] if type(author_mod.get("mid")) is int else None
    raw_ts = author_mod.get("pub_ts")
    posted_ms = int(float(raw_ts) * 1000) if isinstance(raw_ts, (int, float)) else None
    return title, body, bvid, up_name, up_mid, posted_ms


class BilibiliCollector:
    """Read-only Bilibili collector emitting V2 ArtifactEnvelopes and deferred cursors."""

    source_name = "bilibili"

    def __init__(
        self, store: SourceConfigStorePort, *, data_dir: Any,
        http_factory: Callable[[], httpx.Client] | None = None,
        timeout: float = 15.0, fetch_subtitles: bool = True,
        group_tier_overrides: Mapping[str, BilibiliTier] | None = None,
    ) -> None:
        self._store, self._data_dir, self._timeout = store, data_dir, timeout
        self._http_factory = http_factory or (lambda: httpx.Client(timeout=self._timeout, follow_redirects=False, headers={"User-Agent": DEFAULT_UA, "Referer": "https://www.bilibili.com/"}))
        self._fetch_subtitles, self._group_tier_overrides = fetch_subtitles, dict(group_tier_overrides or {})
        self._cached_wbi_key: str | None = None

    def _feed_disabled(self, *keys: str) -> bool:
        list_feeds = getattr(self._store, "list_source_feeds", None)
        if not callable(list_feeds):
            return False
        wanted = {k.lower() for k in keys}
        return any(
            (getattr(f, "feed_key", "").lower() in wanted or getattr(f, "id", "").lower() in wanted) and not getattr(f, "enabled", True)
            for f in (list_feeds(source="bilibili", enabled_only=False) or ())
        )

    def _get_json(self, url: str, *, params: Mapping[str, Any] | None = None, cookies: Mapping[str, str] | None = None, signed: bool = False) -> dict[str, Any]:
        target_url, req_params = url, (dict(params) if params else None)
        if signed and req_params is not None:
            if not (key := self._get_wbi_key(cookies)):
                return {}
            target_url, req_params = f"{url}?{sign_wbi(req_params, key)}", None
        with self._http_factory() as client:
            for name, val in (cookies or {}).items():
                if val:
                    client.cookies.set(name, val, domain="api.bilibili.com")
            resp = client.get(target_url, params=req_params, follow_redirects=False)
            resp.raise_for_status()
            payload = resp.json()
            return payload if isinstance(payload, dict) else {}

    def _get_wbi_key(self, cookies: Mapping[str, str] | None = None) -> str:
        if self._cached_wbi_key is not None:
            return self._cached_wbi_key
        try:
            payload = self._get_json(f"{BILI_API_BASE}/x/web-interface/nav", cookies=cookies)
            wbi = (payload.get("data") or {}).get("wbi_img") or {}
            key = mixin_key(str(wbi.get("img_url") or ""), str(wbi.get("sub_url") or ""))
        except (httpx.HTTPError, ValueError, KeyError, AttributeError):
            key = ""
        self._cached_wbi_key = key
        return key

    def sync_follows(self, cookies: Mapping[str, str] | None = None) -> list[BilibiliFollowRecord]:
        """Sync Bilibili follows and tag groups into `bilibili_follow`."""
        active = dict(cookies) if cookies is not None else load_cookies(self._data_dir)
        if not active.get("SESSDATA"):
            return []
        data = (self._get_json(f"{BILI_API_BASE}/x/web-interface/nav", cookies=active)).get("data")
        if not isinstance(data, Mapping) or not data.get("isLogin") or type(data.get("mid")) is not int:
            return []
        vmid, tag_map = data["mid"], {}
        try:
            for tag in self._get_json(f"{BILI_API_BASE}/x/relation/tags", cookies=active).get("data") or []:
                if isinstance(tag, Mapping) and type(tag.get("tagid")) is int and isinstance(tag.get("name"), str) and (clean := tag["name"].strip()[:100]):
                    tag_map[tag["tagid"]] = clean
        except (httpx.HTTPError, ValueError):
            pass
        stamp, saved = _now_iso(), []
        for page in range(1, 21):
            payload = self._get_json(f"{BILI_API_BASE}/x/relation/followings", params={"vmid": vmid, "pn": page, "ps": 50}, cookies=active)
            if payload.get("code") != 0:
                break
            pdata = payload.get("data") if isinstance(payload.get("data"), Mapping) else {}
            rows = pdata.get("list") or []
            if not isinstance(rows, list) or not rows:
                break
            for row in rows:
                if not isinstance(row, Mapping) or type(row.get("mid")) is not int:
                    continue
                special = row.get("special") == 1
                groups = ["特别关注"] if special else []
                for tid in row.get("tag") or []:
                    if type(tid) is int and (lbl := tag_map.get(tid)) and lbl not in groups:
                        groups.append(lbl)
                groups = groups or ["默认分组"]
                saved.append(self._store.upsert_bilibili_follow(BilibiliFollowRecord(
                    mid=row["mid"], uname=str(row.get("uname") or row["mid"]).strip()[:250],
                    sign=str(row.get("sign") or "").strip()[:500], group_names=tuple(groups),
                    special=special, tier=map_group_to_tier(groups, special=special, overrides=self._group_tier_overrides),
                    imported_at=stamp, updated_at=stamp,
                )))
            total = pdata.get("total")
            if len(rows) < 50 or (type(total) is int and page * 50 >= total):
                break
        return saved

    def fetch_subtitle_text(self, bvid: str, cid: int, cookies: Mapping[str, str] | None = None) -> str:
        """Fetch Chinese CC/AI subtitle text for a video (read-only, best-effort)."""
        if not bvid or cid <= 0:
            return ""
        langs = {"ai-zh": 0, "zh-cn": 1, "zh-hans": 2}
        for path, signed in (("/x/player/wbi/v2", True), ("/x/player/v2", False)):
            try:
                payload = self._get_json(f"{BILI_API_BASE}{path}", params={"bvid": bvid, "cid": cid}, cookies=cookies, signed=signed)
            except (httpx.HTTPError, ValueError):
                continue
            tracks = ((payload.get("data") or {}).get("subtitle") or {}).get("subtitles") or []
            choices = sorted((t for t in tracks if isinstance(t, Mapping) and _allowed_cdn_url(t.get("subtitle_url"))), key=lambda t: langs.get(str(t.get("lan") or "").lower(), len(langs)))
            for track in choices:
                try:
                    sub_json = self._get_json(_allowed_cdn_url(track["subtitle_url"]), cookies=cookies)
                except (httpx.HTTPError, ValueError):
                    continue
                lines = [str(i.get("content") or "").strip() for i in (sub_json.get("body") or []) if isinstance(i, Mapping) and str(i.get("content") or "").strip()]
                if lines:
                    return "\n".join(lines)[:6000].rstrip()
        return ""

    def search_videos(self, keyword: str, *, limit: int = 10, cookies: Mapping[str, str] | None = None, cursor_updates: dict[str, str] | None = None) -> list[ArtifactEnvelope]:
        kw = keyword.strip()
        if not kw or self._store.is_channel_blacklisted("bilibili", f"search:{kw}"):
            return []
        known_ms = _now_ms()
        payload = self._get_json(f"{BILI_API_BASE}/x/web-interface/wbi/search/type", params={"search_type": "video", "keyword": kw, "page": 1, "page_size": max(1, min(limit, 20))}, cookies=cookies, signed=True)
        out: list[ArtifactEnvelope] = []
        for row in ((payload.get("data") or {}).get("result") or [])[:limit]:
            if not isinstance(row, Mapping) or not (bvid := extract_bvid(row.get("bvid"), row.get("arcurl"))):
                continue
            title, desc = str(row.get("title") or "").strip(), str(row.get("description") or "").strip()
            pub = row.get("pubdate")
            out.append(_make_envelope(channel=f"search:{kw}", native_id=bvid, title=title, text="\n".join(p for p in (title, desc) if p), author=str(row.get("author") or "").strip(), url=f"https://www.bilibili.com/video/{bvid}/", posted_ms=int(pub * 1000) if type(pub) is int and pub > 0 else None, known_ms=known_ms))
        if cursor_updates is not None:
            cursor_updates[_CURSOR_SEARCH] = f"{kw}@{known_ms}"
        return out

    def fetch_popular(self, *, limit: int = 20, cookies: Mapping[str, str] | None = None, cursor_updates: dict[str, str] | None = None, fetch_subtitles: bool | None = None) -> list[ArtifactEnvelope]:
        if self._store.is_channel_blacklisted("bilibili", "bilibili_popular") or self._feed_disabled("bilibili_popular", "popular"):
            return []
        known_ms, want_subs = _now_ms(), (self._fetch_subtitles if fetch_subtitles is None else fetch_subtitles)
        payload = self._get_json(f"{BILI_API_BASE}/x/web-interface/popular", params={"pn": 1, "ps": max(1, min(limit, 50))}, cookies=cookies)
        if payload.get("code") != 0:
            return []
        out: list[ArtifactEnvelope] = []
        for row in ((payload.get("data") or {}).get("list") or [])[:limit]:
            if not isinstance(row, Mapping) or not (bvid := extract_bvid(row.get("bvid"))):
                continue
            title, desc = str(row.get("title") or "").strip(), str(row.get("desc") or "").strip()
            owner = row.get("owner") if isinstance(row.get("owner"), Mapping) else {}
            pub, cid = row.get("pubdate"), row.get("cid") if type(row.get("cid")) is int else 0
            sub = self.fetch_subtitle_text(bvid, cid, cookies=cookies) if (want_subs and cid > 0) else ""
            out.append(_make_envelope(channel="bilibili_popular", native_id=bvid, title=title, text="\n".join(p for p in (title, desc) if p), author=str(owner.get("name") or "").strip(), url=f"https://www.bilibili.com/video/{bvid}/", posted_ms=int(pub * 1000) if type(pub) is int and pub > 0 else None, known_ms=known_ms, subtitles=(sub,) if sub else ()))
        if cursor_updates is not None:
            cursor_updates[_CURSOR_POPULAR] = _now_iso()
        return out

    def fetch_dynamic(self, *, limit: int = 20, cookies: Mapping[str, str] | None = None, cursor_updates: dict[str, str] | None = None) -> list[ArtifactEnvelope]:
        """Fetch Bilibili dynamic feed oldest-first with deferred numeric cursor advancement."""
        if self._store.is_channel_blacklisted("bilibili", "dynamic") or self._feed_disabled("dynamic", "bilibili_dynamic"):
            return []
        active = dict(cookies) if cookies is not None else load_cookies(self._data_dir)
        if not active.get("SESSDATA"):
            return []
        muted = {f.mid for f in self._store.list_bilibili_follows(tier="muted", limit=1000)}
        last_cursor = self._store.get_collector_kv(_CURSOR_DYNAMIC) or ""
        known_ms = _now_ms()
        payload = self._get_json(f"{BILI_API_BASE}/x/polymer/web-dynamic/v1/feed/all", params={"type": "all", "features": "itemOpusStyle"}, cookies=active)
        if payload.get("code") != 0:
            return []
        candidates = [
            (str(n.get("id_str") or "").strip(), n)
            for n in ((payload.get("data") or {}).get("items") or [])
            if isinstance(n, Mapping) and str(n.get("id_str") or "").strip()
        ]
        # Sort oldest-first so backlog items past `limit` are never skipped by cursor advancement.
        candidates.sort(key=lambda pair: _id_key(pair[0]))
        out, newest_id = [], last_cursor
        for item_id, node in candidates:
            if last_cursor and _id_key(item_id) <= _id_key(last_cursor):
                continue
            if len(out) >= limit:
                break
            if node.get("type") == "DYNAMIC_TYPE_LIVE_RCMD":
                newest_id = item_id
                continue
            title, body, bvid, up_name, up_mid, posted_ms = _extract_dynamic_fields(node)
            content = "\n".join(p for p in (title, body) if p)
            if up_mid in muted or not content or (not bvid and any(k in content for k in _LOTTERY_KEYWORDS)):
                newest_id = item_id
                continue
            out.append(_make_envelope(channel="dynamic", native_id=item_id, title=title, text=content, author=up_name, url=f"https://www.bilibili.com/video/{bvid}/" if bvid else f"https://t.bilibili.com/{item_id}", posted_ms=posted_ms, known_ms=known_ms))
            newest_id = item_id
        if cursor_updates is not None and newest_id and newest_id != last_cursor:
            cursor_updates[_CURSOR_DYNAMIC] = newest_id
        return out

    def get_discovery_config(self) -> BilibiliDiscoveryConfig:
        return load_discovery_config(self._store, default_fetch_subtitles=self._fetch_subtitles)

    def save_discovery_config(self, cfg: Mapping[str, Any] | BilibiliDiscoveryConfig) -> BilibiliDiscoveryConfig:
        return save_discovery_config(self._store, cfg)

    def collect(self, *, limit: int = 200) -> BilibiliCollectResult:
        """Collect dynamic + popular + round-robin discovery keywords with deferred cursors."""
        items, errors, cursors, cfg = [], [], {}, self.get_discovery_config()
        try: items.extend(self.fetch_dynamic(limit=max(1, min(limit, 50)), cursor_updates=cursors))
        except Exception as exc: errors.append(f"dynamic:{type(exc).__name__}")
        if cfg.popular_enabled and (rem := max(0, limit - len(items))) > 0:
            try: items.extend(self.fetch_popular(limit=min(rem, cfg.popular_limit), cursor_updates=cursors, fetch_subtitles=cfg.fetch_subtitles))
            except Exception as exc: errors.append(f"popular:{type(exc).__name__}")
        for kw in pick_round_robin_keywords(cfg, self._store.get_collector_kv(_CURSOR_SEARCH)):
            if (rem := max(0, limit - len(items))) <= 0: break
            try: items.extend(self.search_videos(kw, limit=min(rem, 10), cursor_updates=cursors))
            except Exception as exc: errors.append(f"search:{type(exc).__name__}")
        return BilibiliCollectResult(source="bilibili", artifacts=tuple(items[:limit]), fetched_count=len(items), errors=tuple(errors), cursor_updates=cursors)
