from __future__ import annotations

import argparse
import fcntl
import json
import logging
import time
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Container, Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from itertools import chain, islice

from .. import media_cache
from ..config import Settings
from ..db import (UNBLOCKED_RAW_SQL, Database, _blacklist_key, _norm_channel_name, _norm_tier_id,
                  blocked_channel_matcher, collect_attribution_item_ids, deep_merge_meta, event_corroboration,
                  event_sources, filter_blocked_attribution, filter_blocked_probe, has_attributable_survival, now,
                  parse_utc, source_channels, stable_id)
from ..memory.dedup import conflicting_wechat_mp_keys, groups, normalized_title, wechat_mp_article_key
from ..memory.entities import update_entities
from ..memory.markdown_store import MarkdownStore, atomic_text
from ..memory.reflect import LOCAL_ZONE, constitution
from ..memory.reflect import weekly_reflection as weekly_reflection
from ..memory.retriever import MemoryRetriever
from ..memory.source_profiles import ensure_source_profiles
from ..memory.topics import link_events_to_topics
from ..pipeline.analyze import Analyzer, _local_analyze, _text_key, local_report_overview
from ..pipeline.chat_distill import (_tg_broadcast_fingerprint, build_map_batches, dedup_tg_broadcast_rows,
                                     map_chat_batches, order_chat_event_members, order_chat_perspectives,
                                     reduce_chat_topics, screen_wechat_mp_groups, select_vision_rows)
from ..pipeline.consolidate import consolidate_events, extract_consolidation_blocks, prune_blocked_consolidation
from ..pipeline.email_triage import triage_and_evaluate_emails
from ..pipeline.image_reader import image_budget_for_item, inline_image_refs
from ..pipeline.ocr import COVER_VISION_PROMPT, OCR, OCRUnavailable, VISION_PROMPT, describe_image_vision
from ..pipeline.sanitize import (CHAT_GROUP_SOURCES, SHORTCUT_UNAVAILABLE, STAT_KEYS, clean_lines,
                                 clean_shortcut_share_text, extract_bvid, is_shortcut_url, is_tg_broadcast_item,
                                 json_value, merge_ocr_text, normalize_hot_comments, shortcut_share_urls,
                                 source_display_label, strip_source_prefix, video_url)
from ..pipeline.shortcut_url import enrich_shortcut_url, needs_url_enrichment
from ..pipeline.undercurrent import run_undercurrent_pipeline
from ..push.webpush import notify
from ..schemas import CHANNEL_TIER_SOURCES, OFFLINE_SYNC_CHANNEL_ID, CollectedItem
from ..search.probe import probe_digest_events
from ..vector_store import VectorStore

log = logging.getLogger(__name__)
SOURCE_FIELDS = ("source", "channel_id", "channel_name", "author", "timestamp")
CHAT_RETRY_STATE = "digest_chat_retry_ids"
CHAT_RETRY_COUNTS = "digest_chat_retry_counts"
CHAT_DEDUP_GROUPS_STATE = "digest_chat_dedup_groups"
EMAIL_RETRY_STATE = "digest_email_retry_ids"
UNBLOCKED = UNBLOCKED_RAW_SQL
UNREVIEWED = """NOT EXISTS (SELECT 1 FROM event_items ei WHERE ei.item_id=r.memory_id)
   AND NOT EXISTS (SELECT 1 FROM reviewed_items ri WHERE ri.item_id=r.memory_id)"""


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _url(value: object) -> str | None:
    url = _text(value).strip()
    return url if url.lower().startswith(("https://", "http://")) else None


def _count(value: object) -> int:
    return value if type(value) is int and value >= 0 else 0


def _video_meta(source: str, url: str | None, item: dict, saved: dict) -> dict | None:
    extra = json_value(item.get("extra"), {})
    shortcut_video = json_value(extra.get("video_meta"), {}) if is_shortcut_url(item) else {}
    if source != "bilibili" and not shortcut_video:
        return None
    saved = {**saved, **shortcut_video}
    bvid = extract_bvid(extra.get("bvid"), saved.get("bvid"), extra.get("video_url"), item.get("url"), url)
    if not bvid:
        return None
    cover = next((image for image in item.get("images", []) if image.get("role") == "cover"), {})
    stat = {**json_value(saved.get("stat"), {}), **json_value(extra.get("stat"), {})}
    status = extra.get("subtitle_status") or saved.get("subtitle_status")
    has_subtitles = bool(_text(extra.get("subtitle_text")).strip()) or status == "ok"
    if not status and saved.get("has_subtitles") is True:
        has_subtitles = True
    return {
        "bvid": bvid,
        "duration": _count(extra.get("duration", saved.get("duration"))),
        "tname": _text(extra.get("tname") or saved.get("tname")),
        "stat": {key: _count(stat.get(key)) for key in STAT_KEYS},
        "tags": [tag for tag in json_value(extra.get("tags", saved.get("tags")), []) if isinstance(tag, str)],
        "cover_ocr": _text(extra.get("cover_ocr") or cover.get("ocr_text") or saved.get("cover_ocr")),
        "cover_vision": _text(extra.get("cover_vision") or cover.get("vision_text") or saved.get("cover_vision")),
        "subtitle_status": "ok" if has_subtitles else "needs_cookie" if status == "needs_cookie" else "none",
        "has_subtitles": has_subtitles,
        "hot_comments_count": (len(normalize_hot_comments(extra["hot_comments"])) if "hot_comments" in extra
                               else _count(saved.get("hot_comments_count"))),
        "danmaku_count": (sum(1 for text in json_value(extra["danmaku"], []) if isinstance(text, str) and text.strip())
                          if "danmaku" in extra
                          else _count(saved.get("danmaku_count"))),
    }


def _resolved_channel_tier(
    source: str,
    channel_id: str,
    channel_tiers: Mapping[tuple[str, str], str],
    snapshot_tier: object = None,
) -> str:
    key = (source, _norm_tier_id(source, channel_id))
    if key in channel_tiers:
        return channel_tiers[key]
    return "high" if snapshot_tier == "high" else "normal"


def _source_identity_key(entry: Mapping[str, object]) -> tuple[str, str, str] | None:
    src = _text(entry.get("source")).strip()
    cid = _text(entry.get("channel_id")).strip()
    cname = _norm_channel_name(entry.get("channel_name"))
    if not src or (not cid and not cname):
        return None
    norm_cid = _blacklist_key(src, cid)[1] if cid else ""
    return (src, norm_cid, "" if cid else cname)


def _build_source_former_names(
    active_sources: Iterable[Mapping[str, object]],
    perspectives: Iterable[Mapping[str, object]] = (),
) -> list[dict]:
    persp_by_item: dict[str, list[dict]] = {}
    for persp in perspectives:
        if not isinstance(persp, Mapping):
            continue
        src = _text(persp.get("source")).strip()
        cid = _text(persp.get("channel_id")).strip()
        if not (src and cid):
            continue
        for iid in json_value(persp.get("item_ids"), []):
            if isinstance(iid, str) and iid:
                persp_by_item.setdefault(iid, []).append(dict(persp))
    records = []
    seen: set[tuple[str, str, str, str]] = set()
    for row in active_sources:
        if not isinstance(row, Mapping):
            continue
        src = _text(row.get("source"))
        cid = _text(row.get("channel_id"))
        cname = _text(row.get("channel_name"))
        iid = row.get("item_id")
        fns = [fn for fn in json_value(row.get("former_names"), []) if isinstance(fn, str) and fn.strip()]
        if fns:
            key = (src, cid.strip(), iid if isinstance(iid, str) else "", "")
            if key not in seen:
                seen.add(key)
                records.append({
                    "source": src,
                    "channel_id": cid,
                    "channel_name": cname,
                    "former_names": fns,
                    **({"item_id": iid} if isinstance(iid, str) and iid else {}),
                })
        if not cid.strip() and isinstance(iid, str) and iid in persp_by_item:
            for persp in persp_by_item[iid]:
                p_src = _text(persp.get("source")).strip()
                p_cid = _text(persp.get("channel_id")).strip()
                p_cname = _text(persp.get("channel_name")).strip()
                if p_src != src:
                    continue
                extra_fns = [cname] if cname and _norm_channel_name(cname) != _norm_channel_name(p_cname) else []
                key = (p_src, p_cid, iid, "persp")
                if key not in seen:
                    seen.add(key)
                    records.append({
                        "source": p_src,
                        "channel_id": p_cid,
                        "channel_name": p_cname,
                        "former_names": extra_fns,
                        **({"url": u} if isinstance(u := row.get("url"), str) and u.strip() else {}),
                        **({"timestamp": t} if isinstance(t := row.get("timestamp"), str) and t.strip() else {}),
                        "item_id": iid,
                    })
    return records


def _build_source_deduped_items(
    active_sources: Iterable[Mapping[str, object]],
    deduped_item_ids: Container[str],
) -> list[dict]:
    if not deduped_item_ids:
        return []
    records = []
    for row in active_sources:
        iid = row.get("item_id") or row.get("memory_id")
        if isinstance(iid, str) and iid and iid in deduped_item_ids:
            records.append({
                "source": _text(row.get("source")),
                "channel_id": _text(row.get("channel_id")),
                "channel_name": _text(row.get("channel_name")),
                "item_id": iid,
            })
    return records


def _retain_snapshot_source_records(
    saved_records: object,
    active_sources: Iterable[Mapping[str, object]],
    blocked_channels: Callable[[Mapping[str, object]], bool] | None,
) -> list[dict]:
    if not isinstance(saved_records, list):
        return []
    active_list = [row for row in active_sources if isinstance(row, Mapping)]
    active_keys = {key for row in active_list if (key := _source_identity_key(row)) is not None}
    active_urls = {
        (_text(row.get("source")).strip(), _text(row.get("url")).strip())
        for row in active_list
        if _text(row.get("source")).strip() and _text(row.get("url")).strip()
    }
    kept = []
    for entry in saved_records:
        if not isinstance(entry, dict):
            continue
        if blocked_channels is not None and blocked_channels(entry):
            continue
        key = _source_identity_key(entry)
        src = _text(entry.get("source")).strip()
        url = _text(entry.get("url")).strip()
        former_keys = {
            (src, "", _norm_channel_name(fn))
            for fn in json_value(entry.get("former_names"), [])
            if isinstance(fn, str) and fn.strip() and src
        }
        if (key is not None and key in active_keys) or (former_keys & active_keys) or (url and (src, url) in active_urls):
            kept.append(entry)
    return kept


def _source_summary(
    event: dict,
    sources: list[dict],
    source: str,
    meta: dict,
    *,
    perspectives: Iterable[dict] = (),
    chat_channels: Iterable[dict] = (),
    has_attribution: bool = False,
    allow_fallback: bool = True,
    bonus_override: float | None = None,
) -> dict:
    saved = json_value(event.get("source_summary"), {})
    consolidation = json_value(meta.get("consolidation"), {})
    attributed_perspectives = [
        entry for entry in perspectives
        if isinstance(entry, dict) and isinstance(entry.get("source"), str) and entry.get("source")
    ]
    attributed_chats = [
        entry for entry in chat_channels
        if isinstance(entry, dict) and isinstance(entry.get("source"), str) and entry.get("source")
    ]
    coverage_entries = [*sources, *attributed_perspectives, *attributed_chats]
    if not coverage_entries and allow_fallback and source:
        coverage_entries = [{"source": source, "channel_id": event.get("channel_id")}]
    channels = source_channels(coverage_entries, use_channel_names=True)
    if has_attribution:
        platforms = list(channels)
        channel_count = sum(map(len, channels.values()))
        platform_count = len(platforms)
    else:
        platforms = list(dict.fromkeys([
            *channels, *(platform for platform in json_value(saved.get("platforms"), [])
                        if isinstance(platform, str) and platform),
        ]))
        channel_count = max(sum(map(len, channels.values())), _count(saved.get("channel_count")))
        platform_count = max(len(platforms), _count(saved.get("platform_count")))
    merged_ids = consolidation.get("merged_event_ids")
    merged_count = (len({eid for eid in merged_ids if isinstance(eid, str) and eid})
                    if isinstance(merged_ids, list) else _count(saved.get("merged_count")))
    bonus = (
        bonus_override
        if bonus_override is not None
        else consolidation.get("corroboration_bonus", saved.get("corroboration_bonus"))
    )
    return {
        **saved,
        "channel_count": channel_count,
        "platform_count": platform_count,
        "platforms": platforms,
        "merged_count": merged_count,
        "corroboration_bonus": float(bonus) if type(bonus) in (int, float) and 0 <= bonus <= 1 else 0.0,
        "spectrum": meta.get("spectrum", saved.get("spectrum")),
    }


def _is_tg_broadcast_only(
    source: str,
    sources: list[dict],
    items: list[dict],
    meta: dict,
    source_summary: dict,
    chat_fields: dict,
    channel_tiers: Mapping[tuple[str, str], str],
    fallback: object = None,
    *,
    perspectives: Iterable[dict] | None = None,
    chat_channels: Iterable[dict] = (),
) -> bool:
    if source != "tg_group":
        return False
    if chat_fields.get("channel_tier") == "high":
        return False
    if source_summary.get("platform_count", 1) > 1:
        return False
    eligible_perspectives = extract_consolidation_blocks(meta)["perspectives"] if perspectives is None else perspectives
    for entry in chain(sources, items, eligible_perspectives, chat_channels):
        if not isinstance(entry, dict):
            continue
        entry_source = entry.get("source")
        if isinstance(entry_source, str) and entry_source and entry_source != "tg_group":
            return False
        if entry_source == "tg_group" and _resolved_channel_tier(
            "tg_group", _text(entry.get("channel_id")).strip(), channel_tiers, entry.get("tier"),
        ) == "high":
            return False
    tg_items = [item for item in items if item.get("source") == "tg_group"]
    if tg_items:
        return all(is_tg_broadcast_item(item) for item in tg_items)
    if isinstance(fallback, bool):
        return fallback
    return True


def _report_chat_fields(
    event: dict,
    metadata: dict,
    sources: list[dict],
    meta: dict,
    channel_tiers: Mapping[tuple[str, str], str],
    *,
    perspectives: Iterable[dict] | None = None,
    chat_channels: Iterable[dict] = (),
    blocked_channels: Callable[[Mapping[str, object]], bool] | None = None,
    include_event: bool = True,
) -> dict:
    consolidation = json_value(meta.get("consolidation"), {})
    eligible_perspectives = (
        json_value(consolidation.get("perspectives"), []) if perspectives is None else perspectives
    )
    saved_cids: dict[tuple[str, str], str] = {}
    for s_entry in json_value(event.get("sources"), []):
        if (
            isinstance(s_entry, dict)
            and isinstance(s_src := s_entry.get("source"), str) and s_src
            and isinstance(s_iid := s_entry.get("item_id") or s_entry.get("memory_id"), str) and s_iid
            and isinstance(s_cid := s_entry.get("channel_id"), str) and s_cid.strip()
        ):
            saved_cids[(s_src, s_iid)] = s_cid.strip()
    channels: dict[tuple[str, str, str], dict] = {}
    identified_names: set[tuple[str, str]] = set()
    has_chat = False
    base_entries = (metadata, event) if include_event else (metadata,)
    for entry in chain(base_entries, sources, eligible_perspectives, chat_channels):
        if not isinstance(entry, dict) or (source := entry.get("source")) not in CHANNEL_TIER_SOURCES:
            continue
        raw_cid = _text(entry.get("channel_id")).strip()
        channel_id = raw_cid
        if not channel_id and isinstance(eid := entry.get("item_id") or entry.get("memory_id"), str):
            channel_id = saved_cids.get((source, eid), "")
        if blocked_channels is not None and blocked_channels(
            {**entry, "channel_id": channel_id} if channel_id and not raw_cid else entry
        ):
            continue
        has_chat = True
        channel_name = _text(entry.get("channel_name")).strip()
        if channel_id == OFFLINE_SYNC_CHANNEL_ID or (not channel_id and not channel_name):
            continue
        norm_name = _norm_channel_name(channel_name)
        if channel_id:
            key = (source, channel_id, "")
            if norm_name:
                identified_names.add((source, norm_name))
            resolved_tier = _resolved_channel_tier(source, channel_id, channel_tiers, entry.get("tier"))
            live_key: tuple[str, str] | None = (source, channel_id)
        else:
            key = (source, "", norm_name)
            resolved_tier = "high" if entry.get("tier") == "high" else "normal"
            live_key = None
        channel = channels.setdefault(
            key, {"source": source, "channel_id": channel_id, "channel_name": channel_name, "tier": resolved_tier},
        )
        if live_key not in channel_tiers and resolved_tier == "high":
            channel["tier"] = "high"
        channel["channel_name"] = channel["channel_name"] or channel_name
    if not has_chat:
        return {}
    deduped_channels = [
        ch for (src, cid, norm_n), ch in channels.items()
        if cid or (src, norm_n) not in identified_names
    ]
    high = any(channel["tier"] == "high" for channel in deduped_channels)
    return {"channel_tier": "high" if high else "normal", "chat_channels": deduped_channels,
            "normal_breakout": not high and bool(event.get("normal_breakout"))}


def _report_analysis_fields(meta: dict) -> dict:
    blocks = extract_consolidation_blocks(meta)
    story_link = json_value(meta.get("story_link"), {})
    probe = json_value(meta.get("probe"), {})
    story_fields = {}
    if story_link:
        for key in ("topic_id", "topic_slug", "topic_title", "prev_context", "delta", "shift"):
            value = story_link.get(key)
            story_fields[key] = value.strip() if isinstance(value, str) else None
    verification = blocks["verification"]
    return {
        "story_link": story_fields if any(story_fields.values()) else None,
        "has_verification": bool(verification),
        "has_comparison": bool(blocks["comparison"]),
        "conflict_count": len(json_value((verification or {}).get("conflicts"), [])),
        "perspectives_count": len(blocks["perspectives"]),
        "has_probe": bool(probe.get("probed_at")),
        "probe_counts": json_value(probe.get("counts"), {}),
        "probe_summary": _text(probe.get("summary")).strip(),
    }


def all_attribution_blocked(
    event: Mapping[str, object],
    items: list[dict],
    blocked_channels: Callable[[Mapping[str, object]], bool] | None,
    *,
    meta: Mapping[str, object] | None = None,
) -> bool:
    if blocked_channels is None:
        return False
    saved_sources = json_value(event.get("sources"), [])
    raw_sources = event_sources(saved_sources, items)
    merged_meta = (
        dict(meta)
        if meta is not None
        else deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {}))
    )
    raw_perspectives = [
        entry for entry in extract_consolidation_blocks(merged_meta)["perspectives"]
        if entry.get("source")
    ]
    saved_former = [e for e in json_value(merged_meta.get("source_former_names"), []) if isinstance(e, dict)]
    raw_chat_channels = [
        entry for entry in (*json_value(event.get("chat_channels"), []), *json_value(merged_meta.get("chat_channels"), []))
        if isinstance(entry, dict) and entry.get("source")
    ]
    if not (raw_sources or items or raw_perspectives or raw_chat_channels):
        return bool(event.get("source")) and blocked_channels(event)
    elig_s, elig_i, elig_p, elig_c, blocked_entries = filter_blocked_attribution(
        raw_sources, items, raw_perspectives, blocked_channels,
        chat_channels=raw_chat_channels, saved_sources=[*saved_sources, *saved_former],
    )
    return bool(blocked_entries) and not has_attributable_survival(elig_s, elig_i, elig_p, elig_c)


def hydrate_report_event(event: dict, items: list[dict], *, has_full_content: bool = True,
                         channel_tiers: Mapping[tuple[str, str], str] | None = None,
                         blocked_channels: Callable[[Mapping[str, object]], bool] | None = None,
                         deduped_item_ids: Container[str] = (),
                         extra_blocked_probe_urls: Iterable[str] = ()) -> dict:
    saved_sources = json_value(event.get("sources"), [])
    sources = event_sources(saved_sources, items)
    meta = deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {}))
    tiers = channel_tiers or {}
    raw_perspectives = extract_consolidation_blocks(meta)["perspectives"]
    raw_chat_channels = [
        entry for entry in (*json_value(event.get("chat_channels"), []), *json_value(meta.get("chat_channels"), []))
        if isinstance(entry, dict)
    ]
    top_level_blocked = (
        blocked_channels is not None
        and not (sources or items or raw_perspectives or raw_chat_channels)
        and bool(event.get("source"))
        and blocked_channels(event)
    )
    if blocked_channels is not None:
        saved_former = [e for e in json_value(meta.get("source_former_names"), []) if isinstance(e, dict)]
        eligible_sources, eligible_items, eligible_perspectives, eligible_chat_channels, blocked_entries = filter_blocked_attribution(
            sources, items, raw_perspectives, blocked_channels,
            chat_channels=raw_chat_channels, saved_sources=[*saved_sources, *saved_former],
        )
        if top_level_blocked:
            blocked_entries = [*blocked_entries, event]
        had_blocked = bool(blocked_entries)
        if had_blocked:
            if isinstance(meta.get("chat_channels"), list):
                meta = {**meta, "chat_channels": eligible_chat_channels}
            consolidation_copy = dict(json_value(meta.get("consolidation"), {}))
            if raw_perspectives:
                consolidation_copy["perspectives"] = eligible_perspectives
            has_live_source_ids = bool(items) or any(
                isinstance(r, dict) and (r.get("item_id") or r.get("memory_id")) for r in saved_sources
            )
            saved_deduped = (
                [] if has_live_source_ids
                else _retain_snapshot_source_records(meta.get("source_deduped_items"), eligible_sources, blocked_channels)
            )
            if consolidation_copy:
                meta = prune_blocked_consolidation(
                    {**meta, "consolidation": consolidation_copy},
                    blocked_entries,
                    [*eligible_sources, *eligible_items, *eligible_perspectives, *eligible_chat_channels, *saved_deduped],
                    deduped_item_ids=deduped_item_ids,
                )
        if isinstance(meta.get("probe"), dict):
            filtered_probe = filter_blocked_probe(
                meta["probe"], blocked_channels, extra_blocked_urls=extra_blocked_probe_urls,
            )
            if filtered_probe != meta["probe"]:
                meta = {**meta, "probe": filtered_probe}
    else:
        eligible_sources, eligible_items, eligible_perspectives, eligible_chat_channels = (
            sources, items, raw_perspectives, raw_chat_channels,
        )
        blocked_entries = []
        had_blocked = False

    active_sources = eligible_sources if blocked_channels is not None else sources
    active_items = eligible_items if blocked_channels is not None else items
    primary = next((entry for entry in active_sources if entry.get("source")), None)
    if primary is None:
        primary = next((entry for entry in eligible_perspectives if entry.get("source")), None)
    if primary is None:
        primary = next((entry for entry in eligible_chat_channels if entry.get("source")), {})
    source = _text(primary.get("source")) or (
        "" if blocked_channels is not None and (sources or items or raw_perspectives or raw_chat_channels or top_level_blocked)
        else _text(event.get("source"))
    )
    primary_item = next((item for item in active_items if item["memory_id"] == primary.get("item_id")), None)
    if primary_item is None:
        primary_item = next((item for item in active_items if item["source"] == source), {})
    ordered_items = [primary_item, *(item for item in active_items if item is not primary_item)] if primary_item else active_items
    same_top_identity = (
        bool(primary)
        and (blocked_channels is None or not blocked_channels(event))
        and _text(event.get("source")) == _text(primary.get("source"))
        and (
            _text(event.get("channel_id")) == _text(primary.get("channel_id"))
            if (_text(event.get("channel_id")) or _text(primary.get("channel_id")))
            else _text(event.get("channel_name")) == _text(primary.get("channel_name"))
        )
    )
    top_attributed = bool(_text(event.get("source")) or _text(event.get("channel_id")) or _text(event.get("channel_name")))
    allow_top_fallback = (not had_blocked and (not primary or not top_attributed)) or same_top_identity
    safe_top_cache = allow_top_fallback and not had_blocked
    metadata = {key: _text(primary.get(key) or primary_item.get(key) or (event.get(key) if allow_top_fallback else ""))
                for key in SOURCE_FIELDS}
    metadata["timestamp"] = metadata["timestamp"] or _text(event.get("created_at"))
    primary_extra = json_value(primary_item.get("extra"), {})
    discovery_bucket = _text(primary_extra.get("discovery_bucket") or (event.get("discovery_bucket") if safe_top_cache else ""))
    discovery_reason = _text(primary_extra.get("discovery_reason") or (event.get("discovery_reason") if safe_top_cache else ""))
    mid = primary_extra.get("up_mid", event.get("up_mid") if safe_top_cache else None)
    up_mid = mid if type(mid) is int else None
    up_name = _text(primary_extra.get("up_name") or (event.get("up_name") if safe_top_cache else "") or metadata.get("author"))

    item_images = (image for item in ordered_items for image in item.get("images", []))
    cached_images = json_value(event.get("images"), []) if (not items and safe_top_cache) else []
    images: dict[str, dict] = {}
    for image in chain(item_images, cached_images):
        if not isinstance(image, dict) or not (media_id := _text(image.get("media_id"))):
            continue
        preview = images.setdefault(media_id, {
            "media_id": media_id,
            "proxy_url": f"/api/media/{media_id}",
            "role": "cover" if image.get("role") == "cover" else "inline",
            "caption": _text(image.get("caption")),
            "ocr_text": _text(image.get("ocr_text")),
            "vision_text": _text(image.get("vision_text")),
        })
        width, height = image.get("width"), image.get("height")
        if type(width) is int and width > 0 and type(height) is int and height > 0 and "width" not in preview:
            preview.update(width=width, height=height)

    shortcut = is_shortcut_url(primary_item)
    primary_urls = (
        (event.get("primary_url"), primary.get("url"), primary_item.get("url"))
        if safe_top_cache else (primary.get("url"), primary_item.get("url"))
    )
    if shortcut:
        primary_urls = (primary_extra.get("canonical_url"), primary_item.get("url"), *primary_urls)
    source_urls = (row.get("url") for row in active_sources)
    primary_url = next((url for value in chain(primary_urls, source_urls) if (url := _url(value))), None)
    saved_video_meta = json_value(event.get("video_meta"), {}) if safe_top_cache else {}
    video = _video_meta(source, primary_url, primary_item, saved_video_meta)
    if video is not None:
        primary_url = video_url(video["bvid"])
        if up_mid is not None:
            video["up_mid"] = up_mid
    title = clean_lines(strip_source_prefix(_text(event.get("title"))))
    summary = clean_lines(strip_source_prefix(_text(event.get("summary"))))
    key_points = [cleaned for point in json_value(event.get("key_points"), [])
                  if isinstance(point, str) and (cleaned := clean_lines(strip_source_prefix(point)))]
    if share_urls := {url for item in active_items for url in shortcut_share_urls(item)}:
        title = clean_shortcut_share_text(title, urls=share_urls)
        summary = clean_shortcut_share_text(summary, urls=share_urls)
        key_points = [cleaned for point in key_points if (cleaned := clean_shortcut_share_text(point, urls=share_urls))]
    if (shortcut and json_value(primary_extra.get("url_parse"), {}).get("status") in {"parsed", "partial"}
            and any(SHORTCUT_UNAVAILABLE in text for text in (summary, *key_points))):
        local = _local_analyze(ordered_items)
        title, summary, key_points = local.title, local.summary, list(local.key_points)
    if ordered_items and (not title or not summary or not key_points):
        local = _local_analyze(ordered_items)
        title = title or local.title
        summary = summary or local.summary
        key_points = key_points or list(local.key_points)
    has_blocked_manual = any(
        isinstance(entry, dict) and entry.get("source") == "manual" for entry in blocked_entries
    ) or (
        had_blocked
        and not any(
            isinstance(entry, dict) and entry.get("source") == "manual"
            for entry in (*eligible_sources, *eligible_perspectives)
        )
    )
    if blocked_channels is not None and (items or has_blocked_manual):
        user_note = next(
            (text for item in ordered_items
             if (text := _text(json_value(item.get("extra"), {}).get("user_note"))).strip()),
            "",
        )
        shared_app = next(
            (text for item in ordered_items
             if (text := _text(json_value(item.get("extra"), {}).get("shared_app")).strip())),
            "",
        )
    else:
        user_note = _text(event.get("user_note")) or next(
            (text for item in ordered_items
             if (text := _text(json_value(item.get("extra"), {}).get("user_note"))).strip()),
            "",
        )
        shared_app = _text(event.get("shared_app")) or next(
            (text for item in ordered_items
             if (text := _text(json_value(item.get("extra"), {}).get("shared_app")).strip())),
            "",
        )
    if shortcut:
        shared_app = _text(primary_extra.get("shared_app")) or shared_app
    if blocked_channels is not None and items:
        highlighted = any(item.get("highlighted") for item in active_items)
    elif had_blocked and not safe_top_cache:
        highlighted = False
    else:
        highlighted = bool(
            event.get("highlighted")
            or event.get("is_highlighted")
            or any(item.get("highlighted") for item in active_items)
        )
    score = event.get("score")
    score_val = float(score) if type(score) in (int, float) and 0 <= score <= 1 else 0.5
    bonus_override: float | None = None
    if blocked_channels is not None:
        consolidation = json_value(meta.get("consolidation"), {})
        base_score = consolidation.get("base_score")
        has_corroboration_snapshot = any(
            key in consolidation for key in ("corroboration_bonus", "distinct_channels", "distinct_sources")
        )
        stale_counts = bool(consolidation.get("distinct_channels")) or bool(consolidation.get("distinct_sources"))
        if type(base_score) in (int, float) and 0 <= base_score <= 1 and (
            sources or raw_perspectives or raw_chat_channels
            or (has_corroboration_snapshot and (
                score_val != float(base_score) or bool(consolidation.get("corroboration_bonus")) or stale_counts
            ))
        ):
            attributed_perspectives = [
                entry for entry in eligible_perspectives
                if isinstance(entry.get("source"), str) and entry.get("source")
            ]
            attributed_chats = [
                entry for entry in eligible_chat_channels
                if isinstance(entry.get("source"), str) and entry.get("source")
            ]
            score_val, patch = event_corroboration(
                [*eligible_sources, *attributed_perspectives, *attributed_chats], float(base_score),
            )
            bonus_override = patch["corroboration_bonus"]
            meta = {**meta, "consolidation": {**consolidation, **patch}}

    has_attribution = bool(sources or raw_perspectives or raw_chat_channels)
    allow_fallback = not sources and not raw_perspectives and not raw_chat_channels and (
        blocked_channels is None or (not top_level_blocked and not blocked_channels(metadata) and not blocked_channels(event))
    )
    source_summary = _source_summary(
        event, eligible_sources, source, meta,
        perspectives=eligible_perspectives, chat_channels=eligible_chat_channels,
        has_attribution=has_attribution, allow_fallback=allow_fallback, bonus_override=bonus_override,
    )
    chat_fields = _report_chat_fields(
        event, metadata, eligible_sources, meta, tiers,
        perspectives=eligible_perspectives, chat_channels=eligible_chat_channels,
        blocked_channels=blocked_channels, include_event=safe_top_cache,
    )
    former_records = _build_source_former_names(active_sources, eligible_perspectives)
    if not former_records and not items and not any(
        isinstance(r, dict) and r.get("former_names") for r in saved_sources
    ):
        former_records = _retain_snapshot_source_records(
            meta.get("source_former_names"), active_sources, blocked_channels,
        )
    if former_records:
        meta = {**meta, "source_former_names": former_records}
    elif "source_former_names" in meta and blocked_channels is not None:
        meta = {key: value for key, value in meta.items() if key != "source_former_names"}

    deduped_records = _build_source_deduped_items(active_sources, deduped_item_ids)
    if not deduped_records and not items and not any(
        isinstance(r, dict) and (r.get("item_id") or r.get("memory_id")) for r in saved_sources
    ):
        deduped_records = _retain_snapshot_source_records(
            meta.get("source_deduped_items"), active_sources, blocked_channels,
        )
    if deduped_records:
        meta = {**meta, "source_deduped_items": deduped_records}
    elif "source_deduped_items" in meta and blocked_channels is not None:
        meta = {key: value for key, value in meta.items() if key != "source_deduped_items"}
    return {
        "memory_id": event["memory_id"],
        "title": title,
        "summary": summary,
        "key_points": key_points,
        "score": score_val,
        **metadata,
        "source_label": (_text(event.get("source_label")) if safe_top_cache else "") or source_display_label(source),
        "primary_url": primary_url,
        "sources": [{**{key: _text(row.get(key)) for key in SOURCE_FIELDS}, "url": _url(row.get("url"))}
                    for row in active_sources],
        "images": list(images.values()),
        "video_meta": video,
        "discovery_bucket": discovery_bucket,
        "discovery_reason": discovery_reason,
        "up_mid": up_mid,
        "up_name": up_name,
        "highlighted": highlighted,
        "user_note": user_note,
        "shared_app": shared_app,
        "has_full_content": has_full_content,
        "vote": event.get("vote"),
        "note": event.get("note"),
        "meta": meta,
        "email_meta": json_value(meta.get("email"), {}) or None,
        "source_summary": source_summary,
        "tg_broadcast_only": _is_tg_broadcast_only(
            source, eligible_sources, eligible_items, meta, source_summary, chat_fields,
            tiers, None if had_blocked else event.get("tg_broadcast_only"),
            perspectives=eligible_perspectives, chat_channels=eligible_chat_channels,
        ),
        "classification": meta.get("classification", event.get("classification")),
        **_report_analysis_fields(meta),
        **chat_fields,
    }


def _chat_report_rank(event: dict) -> tuple[float, float, bool]:
    score = event["score"]
    high = event.get("channel_tier") == "high"
    # Cap the high-tier boost so scores at or above 0.65 keep their full selection priority.
    priority = min(0.65, score + 0.08) if high and score < 0.65 else score
    return priority, score, high


_CORE_PROTECTED_SOURCES = frozenset({"qq_group", "wechat_group", "wechat_mp", "xiaohongshu"})


def _select_report_events(events: list[dict], settings: Settings, db: Database,
                          channel_tiers: Mapping[tuple[str, str], str]) -> list[dict]:
    try:
        max_events = max(0, settings.integer("DIGEST_MAX_EVENTS", 60))
    except ValueError:
        max_events = 60
    try:
        tg_max_events = max(0, settings.integer("TG_REPORT_MAX_EVENTS", 8))
    except ValueError:
        tg_max_events = 8
    try:
        tg_broadcast_max = settings.integer("TG_BROADCAST_REPORT_MAX_EVENTS", 5)
    except ValueError:
        tg_broadcast_max = 5
    tg_broadcast_max = max(0, min(tg_max_events, tg_broadcast_max))
    default_normal_min_score = 0.55
    try:
        normal_min_score = float(settings.get("NORMAL_CHAT_MIN_SCORE", str(default_normal_min_score)))
    except ValueError:
        normal_min_score = default_normal_min_score
    if not 0 <= normal_min_score <= 1:
        normal_min_score = default_normal_min_score

    tiered_sources = {source for (source, _), tier in channel_tiers.items() if tier == "high"}
    highlighted, regular = [], []
    by_source: dict[str, list[dict]] = {}
    for event in events:
        source = event["source"]
        if source in tiered_sources and event.get("channel_tier") == "normal":
            coverage = event["source_summary"]
            if source == "tg_group":
                cross_source = coverage["platform_count"] > 1 or (
                    not event.get("tg_broadcast_only")
                    and max(coverage["channel_count"], len(event.get("chat_channels", ()))) > 1
                )
            else:
                cross_source = max(
                    coverage["channel_count"], coverage["platform_count"], len(event.get("chat_channels", ())),
                ) > 1
            breakout = event["score"] >= normal_min_score or cross_source
            if not breakout and not event["highlighted"]:
                continue
            event = {**event, "normal_breakout": breakout}
        if event["highlighted"]:
            highlighted.append(event)
        else:
            regular.append(event)
            by_source.setdefault(source, []).append(event)

    selected_ids: set[str] = set()
    selected_by_source: dict[str, deque[dict]] = {}
    queues = {}
    tg_pool: list[dict] = []
    for source, candidates in by_source.items():
        if source == "tg_group":
            candidates.sort(
                key=lambda event: (
                    *_chat_report_rank(event),
                    not event.get("tg_broadcast_only"),
                ) if source in tiered_sources else (
                    event["score"],
                    not event.get("tg_broadcast_only"),
                ),
                reverse=True,
            )
            tg_pool = candidates
        else:
            if source in tiered_sources:
                candidates.sort(key=_chat_report_rank, reverse=True)
            else:
                candidates.sort(
                    key=lambda event: (event["score"], event.get("timestamp") or "", event["memory_id"]),
                    reverse=True,
                )
            if candidates:
                queues[source] = deque(candidates)

    def _competition_score(source: str, event: dict) -> float:
        base = _chat_report_rank(event)[0] if source in tiered_sources else event["score"]
        if source == "tg_group" and event.get("tg_broadcast_only") and event.get("channel_tier") != "high":
            return max(0.0, round(base - 0.08, 4))
        return base

    tg_broadcast_used = 0

    def _pick_tg_index() -> int | None:
        taken = len(selected_by_source.get("tg_group", ()))
        if taken >= tg_max_events or not tg_pool:
            return None
        eligible = [
            idx for idx, candidate in enumerate(tg_pool)
            if not (candidate.get("tg_broadcast_only") and tg_broadcast_used >= tg_broadcast_max)
        ]
        if not eligible:
            return None
        if taken < 2:
            return eligible[0]
        return max(eligible, key=lambda idx: (_competition_score("tg_group", tg_pool[idx]), -idx))

    def _pick_source_index(source: str) -> int | None:
        if source == "tg_group":
            return _pick_tg_index()
        queue = queues.get(source)
        if not queue:
            return None
        taken = len(selected_by_source.get(source, ()))
        source_cap = 18 if source in CHANNEL_TIER_SOURCES else (15 if source in ("wechat_mp", "email") else 12)
        if taken >= source_cap:
            return None
        if source in _CORE_PROTECTED_SOURCES and taken < 4 and queue[0]["score"] < 0.35:
            for idx, candidate in enumerate(queue):
                if candidate["score"] >= 0.35:
                    return idx
        return 0

    # Give each source up to 2 coverage slots, protect core non-TG ecosystems up to 4 when score >= 0.35,
    # then fill remaining budget by competition score without mutating displayed event["score"].
    order = {event["memory_id"]: index for index, event in enumerate(regular)}

    def _queue_key(key: str, picked_idx: int) -> tuple:
        head = tg_pool[picked_idx] if key == "tg_group" else queues[key][picked_idx]
        taken = len(selected_by_source.get(key, ()))
        base_floor = max(0, 2 - taken)
        core_floor = max(0, 4 - taken) if key in _CORE_PROTECTED_SOURCES and head["score"] >= 0.35 else 0
        return (
            int(base_floor > 0),
            base_floor,
            int(core_floor > 0),
            core_floor,
            _competition_score(key, head),
            -order[head["memory_id"]],
        )

    while len(selected_ids) < max_events:
        picked: dict[str, int] = {}
        for source in (*queues, "tg_group"):
            if (idx := _pick_source_index(source)) is not None:
                picked[source] = idx
        if not picked:
            break
        source = max(picked, key=lambda key: _queue_key(key, picked[key]))
        idx = picked[source]
        if source == "tg_group":
            event = tg_pool.pop(idx)
            if event.get("tg_broadcast_only"):
                tg_broadcast_used += 1
        else:
            queue = queues[source]
            event = queue.popleft() if idx == 0 else queue[idx]
            if idx != 0:
                del queue[idx]
            if not queue:
                del queues[source]
        selected_by_source.setdefault(source, deque()).append(event)
        selected_ids.add(event["memory_id"])

    # Keep the report's cross-source ordering while applying the chosen rank within each source.
    return highlighted + [selected_by_source[event["source"]].popleft()
                          for event in regular if event["memory_id"] in selected_ids]


def group_report_events(events: list[dict]) -> dict[str, list[dict]]:
    highlighted = [event for event in events if event.get("highlighted")]
    grouped: dict[str, list[dict]] = {"manual": highlighted} if highlighted else {}
    for event in events:
        if not event.get("highlighted"):
            grouped.setdefault(event["source"], []).append(event)
    return grouped


def _report_markdown(date: str, headline: str, overview: dict, grouped_events: dict[str, list[dict]]) -> str:
    parts = [f"# {date} {headline}", "", "## 本期要点总览", ""]
    parts.extend([f"- {point}" for point in overview["highlights"]] or ["暂无新条目。"])
    if note := overview.get("chat_digest_note"):
        parts.extend(["", note])
    if email_note := overview.get("email_digest_note"):
        parts.extend(["", email_note])
    parts.extend(["", "## 分来源摘要", ""])
    for source in overview["by_source"]:
        parts.extend([f"### {source['label']}（{source['count']} 条）", "", source["summary"], ""])
        for event in grouped_events[source["source"]]:
            parts.extend(["#### " + event["title"], "", event["summary"], ""])
            story_link = event.get("story_link") or {}
            if topic_title := story_link.get("topic_title"):
                parts.extend([f"> 专题跟进：{topic_title}", ""])
                delta = " ".join(_text(story_link.get("delta")).split())
                delta_key = _text_key(delta)
                summary_key = _text_key(" ".join(event["summary"].split()))
                clipped_summary = delta.endswith("…") and summary_key.startswith(delta_key)
                if delta_key and delta_key != summary_key and not clipped_summary:
                    parts.extend([f"> 今日增量：{delta}", ""])
            if shift := story_link.get("shift"):
                parts.extend([f"> 风向变化：{shift}", ""])
            if (conflict_count := event.get("conflict_count", 0)) > 0:
                parts.extend([f"> 交叉核验：存在 {conflict_count} 处信源表述分歧（详见 Web 端多源研判）", ""])
            if probe_summary := " ".join(_text(event.get("probe_summary")).split()):
                parts.extend([f"> 主动深挖补充：{probe_summary}", ""])
            if event.get("channel_tier") == "high":
                parts.extend(["> ★ 高价值群", ""])
            elif event.get("normal_breakout"):
                parts.extend(["> 普通群精选", ""])
            source_summary = event.get("source_summary", {})
            channel_count = source_summary.get("channel_count", 1)
            platform_count = source_summary.get("platform_count", 1)
            if channel_count > 1:
                meta_obj = json_value(event.get("meta"), {})
                perspectives = [
                    entry for entry in extract_consolidation_blocks(meta_obj)["perspectives"]
                    if isinstance(entry, dict) and isinstance(entry.get("source"), str) and entry.get("source")
                ]
                chat_entries = [
                    entry for entry in (*json_value(event.get("chat_channels"), []), *json_value(meta_obj.get("chat_channels"), []))
                    if isinstance(entry, dict) and isinstance(entry.get("source"), str) and entry.get("source")
                ]
                per_platform = source_channels(
                    chain(event.get("sources", []), perspectives, chat_entries), use_channel_names=True,
                )
                allowed_platforms = set(source_summary.get("platforms") or ())
                if allowed_platforms:
                    per_platform = {p: c for p, c in per_platform.items() if p in allowed_platforms}
                coverage = "、".join(
                    f"{source_display_label(platform)}（{len(channels)} 个频道）"
                    for platform, channels in per_platform.items()
                )
                label = "跨平台整合" if platform_count > 1 else "同源多频道折叠"
                parts.extend([f"> {label}：{coverage or f'{channel_count} 个来源'}", ""])
            if event.get("user_note"):
                parts.extend([f"> 批注：{event['user_note']}", ""])
            if event["key_points"]:
                parts.extend(f"- {point}" for point in event["key_points"])
                parts.append("")
    return "\n".join(parts)


def _email_actions_markdown(date: str, headline: str, events: list[dict]) -> str:
    parts = [f"# {date} {headline} · 事务邮件清单", "", f"共 {len(events)} 封 A 类事务邮件。", ""]
    for event in events:
        email_meta = event.get("email_meta") or json_value(event.get("meta"), {}).get("email") or {}
        urgency = email_meta.get("urgency") or "normal"
        tag = "需处理" if email_meta.get("action_required") or urgency == "urgent" else "事务通知"
        parts.extend([f"## [{tag}] {event['title']}", ""])
        meta_bits = [part for part in (event.get("channel_name"), event.get("author"), event.get("timestamp")) if part]
        if meta_bits:
            parts.extend([f"- 来源：{' · '.join(meta_bits)}", ""])
        deadline = email_meta.get("deadline") or ""
        hint = email_meta.get("action_hint") or ""
        if deadline or hint:
            prefix = f"事务提示（截止：{deadline}）" if deadline else "事务提示"
            parts.extend([f"> {prefix}：{hint}" if hint else f"> {prefix}", ""])
        parts.extend([event["summary"], ""])
        if event["key_points"]:
            parts.extend(f"- {point}" for point in event["key_points"])
            parts.append("")
    return "\n".join(parts)


def _recent_analysis_groups(db: Database, selected: list[dict]) -> Iterator[tuple[list[dict], list[dict], str | None]]:
    if not selected:
        return
    selected_ids = list(dict.fromkeys(row["memory_id"] for row in selected))
    links = db.rows("""
        SELECT ei.event_id
        FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
        JOIN events e ON e.memory_id=ei.event_id
        WHERE e.status='active' AND r.status='active'
            AND ei.event_id IN (SELECT event_id FROM event_items WHERE item_id IN (SELECT value FROM json_each(?)))
        ORDER BY r.highlighted DESC,r.timestamp DESC,r.memory_id
        """, (json.dumps(selected_ids),))
    existing = list(dict.fromkeys(row["event_id"] for row in links))
    event_rows_map = {
        row["memory_id"]: row
        for row in db.rows(
            "SELECT memory_id, sources, meta_json FROM events WHERE memory_id IN (SELECT value FROM json_each(?))",
            (json.dumps(existing),),
        )
    } if existing else {}
    items = db.event_items(existing, full=True)
    all_item_ids = sorted({item["memory_id"] for rows in items.values() for item in rows})
    deduped_ids = {
        row["item_id"]
        for row in db.rows(
            "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
            (json.dumps(all_item_ids),),
        )
    } if all_item_ids else set()

    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    tg_tiers = db.channel_tier_map(["tg_group"])
    assigned: set[str] = set()
    for event_id in existing:
        if raw_members := items.get(event_id, []):
            ev_row = event_rows_map.get(event_id, {})
            saved_src = json_value(ev_row.get("sources"), [])
            saved_meta = json_value(ev_row.get("meta_json"), {})
            saved_persp = extract_consolidation_blocks(saved_meta)["perspectives"]
            saved_chats = [e for e in json_value(saved_meta.get("chat_channels"), []) if isinstance(e, dict)]
            source_pos = {
                src["item_id"]: idx
                for idx, src in enumerate(saved_src)
                if isinstance(src, dict) and isinstance(src.get("item_id"), str)
            }
            members = sorted(
                raw_members,
                key=lambda item: (
                    not item["highlighted"],
                    item["memory_id"] in deduped_ids and is_tg_broadcast_item(item),
                    source_pos.get(item["memory_id"], len(source_pos)),
                ),
            )
            assigned.update(item["memory_id"] for item in members)
            _, unblocked, _, _, _ = filter_blocked_attribution(
                event_sources(saved_src, members), members, saved_persp, blocked,
                chat_channels=saved_chats, saved_sources=saved_src,
            )
            live_tg = [item for item in unblocked if is_tg_broadcast_item(item)]
            if any(item["memory_id"] in deduped_ids for item in live_tg):
                live_non_deduped = {item["memory_id"] for item in live_tg if item["memory_id"] not in deduped_ids}
                kept_tg, folded_tg = dedup_tg_broadcast_rows(
                    live_tg, channel_tiers=tg_tiers, preferred_rep_ids=live_non_deduped, min_norm_len=1,
                )
                kept_tg_ids = {item["memory_id"] for item in kept_tg}
                tg_by_id = {item["memory_id"]: item for item in live_tg}
                superseded_ids = {
                    cid
                    for rep_id, cids in folded_tg.items()
                    for cid in cids
                    if rep_id in deduped_ids
                    or cid in deduped_ids
                    or len(_tg_broadcast_fingerprint(tg_by_id[cid], high=False).norm_text) >= 24
                }
                evidence = [
                    item for item in unblocked
                    if not is_tg_broadcast_item(item)
                    or (
                        item["memory_id"] not in superseded_ids
                        and (item["memory_id"] in kept_tg_ids or item["memory_id"] not in deduped_ids)
                    )
                ] or unblocked
            else:
                evidence = unblocked
            if evidence:
                yield evidence, members, event_id
    for group in groups([row for row in selected if row["memory_id"] not in assigned]):
        yield group, group, None


def _shortcut_analysis_versions(rows: list[dict]) -> dict[str, int]:
    versions = {}
    for row in rows:
        if is_shortcut_url(row):
            extra = json_value(row.get("extra_json", row.get("extra")), {})
            state = json_value(extra.get("url_parse"), {})
            attempts = state.get("attempts")
            if state.get("status") in {"parsed", "partial", "failed"} and type(attempts) is int:
                versions[row["memory_id"]] = attempts
    return versions


def _linked_shortcuts(db: Database, cutoff: str, until: str) -> list[dict]:
    extra = "CASE WHEN json_valid(r.extra_json) THEN r.extra_json END"
    status = f"json_extract({extra},'$.url_parse.status')"
    versions = "CASE WHEN json_valid(e.meta_json) THEN e.meta_json END"
    return db.rows(f"""
        SELECT DISTINCT r.* FROM raw_items r JOIN event_items ei ON ei.item_id=r.memory_id
        JOIN events e ON e.memory_id=ei.event_id AND e.status='active'
        WHERE r.status='active' AND r.source='manual' AND r.url<>'' AND {UNBLOCKED}
            AND r.timestamp BETWEEN ? AND ? AND (r.channel_id='shortcut' OR {status} IS NOT NULL)
            AND ({status} IS NULL OR {status}='pending' OR json_extract({extra},'$.url_parse.retryable') IS 1
                OR json_extract({extra},'$.url_parse.attempts') > coalesce(
                    json_extract({versions},'$.shortcut_url_analysis."' || r.memory_id || '"'),0))
        ORDER BY r.highlighted DESC,r.timestamp DESC,r.memory_id LIMIT 24
        """, (cutoff, until))


def _reanalyze_groups(db: Database, analyzer: Analyzer, reference: str,
                      recent: list[tuple[list[dict], list[dict], str | None]], *,
                      reset_analysis_metadata: bool = False) -> list[str]:
    results = analyzer.analyze_batch([evidence for evidence, _, _ in recent], reference)
    blocked = blocked_channel_matcher(db.list_blacklisted_channels())
    updated_ids = []
    for (evidence, members, event_id), result in zip(recent, results, strict=True):
        clean_evidence = evidence if event_id is not None else [item for item in evidence if not blocked(item)]
        if event_id is not None:
            if rows := db.rows("SELECT sources,meta_json FROM events WHERE memory_id=? AND status='active'", (event_id,)):
                saved_src = json_value(rows[0]["sources"], [])
                saved_meta = json_value(rows[0]["meta_json"], {})
                saved_persp = extract_consolidation_blocks(saved_meta)["perspectives"]
                saved_chats = [e for e in json_value(saved_meta.get("chat_channels"), []) if isinstance(e, dict)]
                live_items = db.event_items([event_id], full=False).get(event_id, [])
                _, unblocked_items, _, _, _ = filter_blocked_attribution(
                    event_sources(saved_src, live_items), live_items, saved_persp, blocked,
                    chat_channels=saved_chats, saved_sources=saved_src,
                )
                unblocked_ids = {item["memory_id"] for item in unblocked_items}
                clean_evidence = [item for item in clean_evidence if item["memory_id"] in unblocked_ids]
        if len(clean_evidence) != len(evidence):
            if not clean_evidence:
                continue
            result = analyzer.analyze(clean_evidence, reference)
            revisions = _shortcut_analysis_versions(clean_evidence)
        else:
            revisions = _shortcut_analysis_versions(evidence)
        meta = {"shortcut_url_analysis": revisions} if revisions else None
        clean_ev_ids = {item["memory_id"] for item in clean_evidence}
        with db.transaction():
            tx_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
            if event_id is None and any(tx_blocked(item) for item in clean_evidence):
                continue
            target_id = event_id
            update_members = members
            if event_id is not None:
                if rows := db.rows("SELECT sources,meta_json FROM events WHERE memory_id=? AND status='active'", (event_id,)):
                    saved_src = json_value(rows[0]["sources"], [])
                    saved_meta = json_value(rows[0]["meta_json"], {})
                    saved_persp = extract_consolidation_blocks(saved_meta)["perspectives"]
                    saved_chats = [e for e in json_value(saved_meta.get("chat_channels"), []) if isinstance(e, dict)]
                    live_items = db.event_items([event_id], full=False).get(event_id, [])
                    _, unblocked_items, _, _, _ = filter_blocked_attribution(
                        event_sources(saved_src, live_items), live_items, saved_persp, tx_blocked,
                        chat_channels=saved_chats, saved_sources=saved_src,
                    )
                    unblocked_ids = {item["memory_id"] for item in unblocked_items}
                    if any(eid not in unblocked_ids for eid in clean_ev_ids):
                        continue
                    if reset_analysis_metadata:
                        # Detach all blocked items and stale blocked snapshots before clearing metadata;
                        # also prune raw items that are only blocked via saved snapshots/perspectives.
                        blocked_item_ids = {
                            item["memory_id"]
                            for item in live_items
                            if item["memory_id"] not in unblocked_ids
                        }
                        hidden_blocked_ids = {
                            item["memory_id"]
                            for item in live_items
                            if item["memory_id"] in blocked_item_ids and not tx_blocked(item)
                        }
                        if blocked_item_ids:
                            update_members = [m for m in members if m["memory_id"] in unblocked_ids]
                            db.execute(
                                "DELETE FROM event_items WHERE event_id=? AND item_id IN (SELECT value FROM json_each(?))",
                                (event_id, json.dumps(sorted(blocked_item_ids))),
                            )
                        if hidden_blocked_ids:
                            db.execute(
                                "UPDATE raw_items SET status='pruned', content='', ocr_text='' WHERE memory_id IN (SELECT value FROM json_each(?))",
                                (json.dumps(sorted(hidden_blocked_ids)),),
                            )
                        clean_saved_src, _, _, _, saved_blk = filter_blocked_attribution(
                            saved_src, live_items, saved_persp, tx_blocked,
                            chat_channels=saved_chats, saved_sources=saved_src,
                        )
                        if saved_blk:
                            db.execute(
                                "UPDATE events SET sources=? WHERE memory_id=?",
                                (json.dumps(clean_saved_src, ensure_ascii=False), event_id),
                            )
            if event_id is None:
                clean_members = [m for m in members if not tx_blocked(m)]
                if not clean_members:
                    continue
                # add_event can return a merge survivor whose analysis was not updated.
                target_id = stable_id("event", *sorted({item["memory_id"] for item in clean_members}))
                event_id = db.add_event(result.title, result.summary, result.score, clean_members,
                                        key_points=result.key_points, meta=meta)
            else:
                db.update_event(event_id, result.title, result.summary, result.score, update_members,
                                key_points=result.key_points, meta=meta)
            if reset_analysis_metadata and event_id == target_id:
                # Reset the corroboration bonus along with the analysis that produced it.
                db.execute("""
                    UPDATE events
                    SET score=?,meta_json=json_remove(meta_json, '$.story_link', '$.consolidation', '$.probe')
                    WHERE memory_id=? AND status='active'
                    """, (result.score, event_id))
            update_entities(db, result.entities, result.summary, event_id=event_id)
        updated_ids.append(event_id)
    return updated_ids


@dataclass(frozen=True)
class _VisionRequest:
    data: bytes
    mime_type: str
    prompt: str


def _pending_cover_id(db: Database, media: list[dict], extra: dict) -> str:
    for ref in media:
        if (ref.get("role") == "cover" and (media_id := _text(ref.get("media_id")))
                and db.get_media(media_id)):
            return media_id
    if url := _text(extra.get("cover_url")):
        assets = db.rows("SELECT media_id FROM media_assets WHERE url=? ORDER BY role='cover' DESC, media_id LIMIT 1",
                         (url,))
        if assets:
            return assets[0]["media_id"]
    return ""


def _sync_pending_vision(db: Database, row: dict, cover: dict, notes: list[dict]) -> None:
    identity = row["source"], row["channel_id"], row["message_id"]
    if notes:
        image_text = merge_ocr_text(*(note.get(key) for note in notes for key in ("ocr_text", "vision_text")))
        db.upsert_item_enrichment(*identity, extra_json=json.dumps({"image_notes": notes}, ensure_ascii=False),
                                  ocr_text=image_text, merge_images=True)
    # Collection may have refreshed the item while the Vision requests were in flight.
    current = db.rows("SELECT extra_json,ocr_text FROM raw_items WHERE source=? AND channel_id=? AND message_id=?",
                      identity)
    if not current:
        return
    stored = current[0]
    item = CollectedItem.model_construct(extra=json_value(stored["extra_json"], {}), ocr_text=stored["ocr_text"])
    if cover.get("vision_text"):
        if not item.extra.get("cover_vision"):
            item.extra["cover_vision"] = cover["vision_text"][:600]
        if not item.extra.get("cover_ocr") and cover["ocr_text"]:
            item.extra["cover_ocr"] = cover["ocr_text"][:6000]
        item.ocr_text = merge_ocr_text(item.ocr_text, item.extra.get("cover_ocr"), item.extra.get("subtitle_text"))
    extra_json = json.dumps(item.extra, ensure_ascii=False)
    if item.extra != json_value(stored["extra_json"], {}) or item.ocr_text != stored["ocr_text"]:
        db.upsert_item_enrichment(*identity, extra_json=extra_json, ocr_text=item.ocr_text)
    row.update(extra_json=extra_json, ocr_text=item.ocr_text)


def backfill_pending_vision(settings: Settings, db: Database, pending: list[dict], *,
                            max_workers: int | None = None, required_media_ids: set[str] | None = None) -> int:
    """Fill the pending rows and return the number of media assets that gained a description."""
    if not pending or not (settings.get("MAGPIE_API_KEY").strip() and settings.get("MAGPIE_BASE_URL").strip()):
        return 0
    try:
        limit = max(0, settings.integer("IMAGE_READ_MAX_PER_DIGEST", 32))
    except ValueError:
        limit = 32
    candidates: dict[str, bool] = {}
    email_media: set[str] = set()
    selected = []
    for row in pending:
        extra = json_value(row.get("extra_json"), {})
        media = [ref for ref in json_value(row.get("media_json"), []) if isinstance(ref, dict)]
        if row["source"] == "bilibili":
            if extra.get("bvid") and not extra.get("cover_vision") and (media_id := _pending_cover_id(db, media, extra)):
                candidates[media_id] = True
                selected.append((row, media_id, {}))
            continue
        item = CollectedItem.model_construct(source=row["source"], content=row["content"], extra=extra, media=media)
        budget = image_budget_for_item(settings, item, _text(extra.get("title")))
        if inline := dict(islice(inline_image_refs(media).items(), budget)):
            selected.append((row, "", inline))
            if row["source"] == "email":
                email_media.update(inline)
            for media_id in inline:
                candidates.setdefault(media_id, False)

    ocr = OCR(settings, db)
    required = required_media_ids if required_media_ids and settings.flag("OCR_VISION_FALLBACK_ENABLED", True) else set()
    assets = {}
    updates = {}
    requests: dict[str, _VisionRequest] = {}
    for media_id, is_cover in candidates.items():
        asset = db.get_media(media_id)
        if not asset:
            continue
        assets[media_id] = asset
        if asset["vision_text"].strip() or len(requests) >= limit:
            continue
        try:
            if not (cached := media_cache.ensure_cached(settings, db, media_id)):
                continue
            path, mime_type = cached
            if not (data := path.read_bytes()):
                continue
        except (OSError, ValueError):
            continue
        try:
            ocr_options = {"minimum_dimension": 40} if media_id in email_media else {}
            text, cached_vision, confidence = ocr.analyze_image(data, allow_vision=False, **ocr_options)
        except (OCRUnavailable, ValueError):
            if not is_cover and media_id not in required:
                continue
            text, cached_vision, confidence = "", "", 0.0
        # Covers use their own prompt. Inline images can reuse a prior OCR fallback.
        vision = "" if is_cover else clean_lines(cached_vision)
        updates[media_id] = (str(path), mime_type, clean_lines(text), vision)
        if is_cover or (not vision and (media_id in required or (
                ocr.needs_vision_fallback(text, confidence)
                and (text or confidence or ocr.cached_analysis(data) is not None)
        ))):
            requests[media_id] = _VisionRequest(data, mime_type, COVER_VISION_PROMPT if is_cover else VISION_PROMPT)

    descriptions = {}
    if requests:
        workers = settings.llm_concurrency("LLM_VISION_CONCURRENCY", max_workers)

        def describe(request: _VisionRequest) -> str:
            return describe_image_vision(settings, request.data, request.mime_type, prompt=request.prompt)

        with ThreadPoolExecutor(max_workers=workers) as executor:
            descriptions = dict(zip(requests, executor.map(describe, requests.values()), strict=True))

    filled = 0
    for media_id, (path, mime_type, text, vision) in updates.items():
        asset = db.get_media(media_id)
        if not asset:
            continue
        assets[media_id] = asset
        if description := clean_lines(descriptions.get(media_id, "")):
            vision = description[:600] if candidates[media_id] else description
            ocr.cache_vision(requests[media_id].data, asset["vision_text"].strip() or vision)
        text = text if not asset["ocr_text"].strip() else ""
        vision = vision if not asset["vision_text"].strip() else ""
        if text or vision:
            db.update_media_cache(media_id, path, mime_type, asset["width"], asset["height"],
                                  ocr_text=text or None, vision_text=vision or None)
            asset.update(ocr_text=text or asset["ocr_text"], vision_text=vision or asset["vision_text"])
            filled += bool(vision)

    for row, cover_id, inline in selected:
        cover = assets.get(cover_id, {})
        notes = [{"media_id": media_id, "caption": ref.get("caption") or asset["caption"],
                  "ocr_text": clean_lines(asset["ocr_text"]), "vision_text": clean_lines(asset["vision_text"])}
                 for media_id, ref in inline.items() if (asset := assets.get(media_id))
                 and (asset["ocr_text"].strip() or asset["vision_text"].strip())]
        if cover.get("vision_text", "").strip() or notes:
            _sync_pending_vision(db, row, cover, notes)
    return filled


def _highlighted_pending(db: Database, cutoff: str, until: str, reanalyze_recent: bool) -> list[dict]:
    return db.rows(f"""
        SELECT r.* FROM raw_items r WHERE r.status='active' AND r.highlighted=1
        AND r.timestamp BETWEEN ? AND ? AND (? OR ({UNREVIEWED})) AND {UNBLOCKED}
        ORDER BY r.timestamp DESC,r.memory_id
        """, (cutoff, until, reanalyze_recent))


def _sampled_pending(db: Database, cutoff: str, until: str, reanalyze_recent: bool,
                     excluded_sources: list[str],
                     excluded_item_ids: Sequence[str] = ()) -> list[dict]:
    return db.rows(f"""
        WITH channel_ranked AS (
            SELECT r.*, row_number() OVER (
                PARTITION BY r.source,r.channel_id ORDER BY r.highlighted DESC,r.timestamp DESC,r.memory_id
            ) AS channel_rank
            FROM raw_items r WHERE r.status='active' AND r.timestamp BETWEEN ? AND ?
            AND (? OR ({UNREVIEWED})) AND {UNBLOCKED}
            AND r.source NOT IN (SELECT value FROM json_each(?))
            AND r.memory_id NOT IN (SELECT value FROM json_each(?))
        ), ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY source ORDER BY channel_rank,highlighted DESC,timestamp DESC,memory_id
            ) AS source_rank FROM channel_ranked
        )
        SELECT * FROM (
            SELECT * FROM ranked WHERE source_rank<=15
            ORDER BY source_rank,highlighted DESC,timestamp DESC,memory_id LIMIT 90
        ) ORDER BY highlighted DESC,timestamp DESC,memory_id
        """, (cutoff, until, reanalyze_recent, json.dumps(excluded_sources), json.dumps(list(excluded_item_ids))))


def _full_pending(db: Database, cutoff: str, until: str, sources: list[str], *, retry_ids: str = "[]") -> list[dict]:
    return db.rows(f"""
        SELECT r.* FROM raw_items r WHERE r.status='active' AND r.timestamp<=?
        AND (r.timestamp>=? OR r.memory_id IN (SELECT value FROM json_each(?)))
        AND r.source IN (SELECT value FROM json_each(?)) AND {UNREVIEWED} AND {UNBLOCKED}
        ORDER BY r.timestamp DESC,r.memory_id
        """, (until, cutoff, retry_ids, json.dumps(sources)))


def _remember_chat_retries(
    db: Database,
    item_ids: Iterable[str],
    counts: dict[str, int],
    dedup_groups: Mapping[str, Sequence[str]] | None = None,
) -> None:
    queued = list(dict.fromkeys(item_ids))
    queued_set = set(queued)
    filtered_groups = {
        rep_id: [dup_id for dup_id in dict.fromkeys(dup_ids) if dup_id in queued_set]
        for rep_id, dup_ids in (dedup_groups or {}).items()
        if rep_id in queued_set and rep_id in counts
    }
    filtered_groups = {rep_id: dup_ids for rep_id, dup_ids in filtered_groups.items() if dup_ids}
    with db.connect() as conn:
        conn.executemany("""
            INSERT INTO job_state(name,value) VALUES (?,?)
            ON CONFLICT(name) DO UPDATE SET value=excluded.value
            """, (
            (CHAT_RETRY_STATE, json.dumps(queued)),
            (CHAT_RETRY_COUNTS, json.dumps({item_id: counts[item_id] for item_id in queued if item_id in counts})),
            (CHAT_DEDUP_GROUPS_STATE, json.dumps(filtered_groups)),
        ))


def _pending_chat_retries(
    db: Database,
    cutoff: str,
    moment: datetime,
    sources: list[str],
    highlighted_ids: set[str],
    max_retries: int,
) -> tuple[list[dict], list[str], dict[str, int], dict[str, list[str]]]:
    previous = {row["name"]: row["value"] for row in db.rows(
        "SELECT name,value FROM job_state WHERE name IN (?,?,?)",
        (CHAT_RETRY_STATE, CHAT_RETRY_COUNTS, CHAT_DEDUP_GROUPS_STATE),
    )}
    queued = dict.fromkeys(item_id for item_id in json_value(previous.get(CHAT_RETRY_STATE), [])
                           if isinstance(item_id, str) and item_id)
    counts = {item_id: count for item_id, count in json_value(previous.get(CHAT_RETRY_COUNTS), {}).items()
              if item_id in queued and type(count) is int and count > 0}
    raw_groups = json_value(previous.get(CHAT_DEDUP_GROUPS_STATE), {})
    saved_groups = {
        rep_id: [dup_id for dup_id in dup_ids if isinstance(dup_id, str) and dup_id in queued]
        for rep_id, dup_ids in raw_groups.items()
        if isinstance(rep_id, str) and rep_id in counts and isinstance(dup_ids, list)
    }

    retry_ids = json.dumps(list(queued))
    parked = {row["memory_id"] for row in db.rows("""
        SELECT memory_id FROM raw_items WHERE memory_id IN (SELECT value FROM json_each(?))
        AND source NOT IN (SELECT value FROM json_each(?))
        """, (retry_ids, json.dumps(sources)))} if queued else set()
    parked_ids = [item_id for item_id in queued if item_id in parked]

    full_rows = _full_pending(db, cutoff, moment.isoformat(timespec="seconds"), sources, retry_ids=retry_ids)
    full_by_id = {row["memory_id"]: row for row in full_rows}
    eligible_ids = {row["memory_id"] for row in full_rows if row["memory_id"] not in highlighted_ids}
    oldest = moment - timedelta(hours=72)

    def _unexpired_for_promotion(item_id: str, rep_failures: int) -> bool:
        if rep_failures > max_retries or counts.get(item_id, 0) > max_retries:
            return False
        row = full_by_id.get(item_id)
        stamp = parse_utc(row["timestamp"]) if row else None
        return stamp is None or stamp >= oldest

    # If a failed representative disappeared (e.g. blacklisted/pruned), promote its first unexpired surviving copy.
    for rep_id in list(saved_groups):
        if rep_id in eligible_ids or rep_id in parked:
            continue
        surviving = [dup_id for dup_id in saved_groups.pop(rep_id) if dup_id in eligible_ids]
        rep_count = counts.pop(rep_id, 0)
        if surviving:
            ordered = (
                [dup_id for dup_id in surviving if _unexpired_for_promotion(dup_id, rep_count)]
                + [dup_id for dup_id in surviving if not _unexpired_for_promotion(dup_id, rep_count)]
            )
            new_rep = ordered[0]
            if rep_count > 0:
                counts[new_rep] = max(counts.get(new_rep, 0), rep_count)
            if ordered[1:]:
                saved_groups[new_rep] = ordered[1:]

    dup_to_rep = {dup_id: rep_id for rep_id, dup_ids in saved_groups.items() for dup_id in dup_ids}

    expired_ids: list[str] = []
    expired_reps: set[str] = set()
    active_retry_reps: set[str] = set()
    candidate_rows: list[dict] = []
    for row in full_rows:
        item_id = row["memory_id"]
        if item_id in highlighted_ids:
            continue
        linked_rep = dup_to_rep.get(item_id)
        if linked_rep is not None:
            candidate_rows.append(row)
            continue
        stamp = parse_utc(row["timestamp"])
        if item_id in queued and ((stamp is not None and stamp < oldest) or counts.get(item_id, 0) > max_retries):
            expired_ids.append(item_id)
            expired_reps.add(item_id)
            log.warning("Chat Map retry expired for item %s (%d failed rounds, timestamp %s)",
                        item_id, counts.get(item_id, 0), row["timestamp"])
        else:
            if item_id in counts:
                active_retry_reps.add(item_id)
            candidate_rows.append(row)

    pending: list[dict] = []
    for row in candidate_rows:
        item_id = row["memory_id"]
        linked_rep = dup_to_rep.get(item_id)
        if linked_rep in expired_reps:
            expired_ids.append(item_id)
        elif row["source"] != "tg_group" or row["timestamp"] >= cutoff or item_id in counts or linked_rep in active_retry_reps:
            # Keep Telegram's normal window for rows that were never attempted, while preserving
            # folded duplicates attached to an active failed representative.
            pending.append(row)

    if pending or previous:
        with db.transaction():
            db.mark_reviewed(expired_ids, "filtered")
            _remember_chat_retries(
                db, chain(parked_ids, (row["memory_id"] for row in pending)), counts, saved_groups,
            )
    return pending, parked_ids, counts, saved_groups


def _remember_email_retries(db: Database, item_ids: list[str]) -> None:
    db.execute("""
        INSERT INTO job_state(name,value) VALUES (?,?)
        ON CONFLICT(name) DO UPDATE SET value=excluded.value
        """, (EMAIL_RETRY_STATE, json.dumps(list(dict.fromkeys(item_ids)))))


def backfill_shortcut_urls(settings: Settings, db: Database, selected: list[dict]) -> None:
    ids = list(dict.fromkeys(row["memory_id"] for row in selected if needs_url_enrichment(row)))
    if not ids:
        return
    try:
        limit = max(0, min(20, settings.integer("SHORTCUT_URL_DIGEST_MAX_ITEMS", 6)))
        seconds = max(0, min(60, settings.integer("SHORTCUT_URL_DIGEST_SECONDS", 26)))
    except ValueError:
        limit, seconds = 6, 26
    if not limit or not seconds:
        return

    deadline = time.monotonic() + seconds
    for item_id in ids[:limit]:
        if time.monotonic() >= deadline:
            break
        try:
            enrich_shortcut_url(settings, db, item_id, deadline=deadline, allow_vision=False)
        except Exception as error:
            log.warning("Digest shortcut enrichment deferred (%s)", type(error).__name__)

    # The API worker may have finished a row it owned while the digest was backfilling.
    current = {row["memory_id"]: row for row in db.rows("""
        SELECT * FROM raw_items WHERE memory_id IN (SELECT value FROM json_each(?))
        """, (json.dumps(ids),))}
    for row in selected:
        if updated := current.get(row["memory_id"]):
            row.update(updated)


def _longest_first(rows: list[dict]) -> list[dict]:
    return sorted(rows, key=lambda row: len(row["content"]), reverse=True)


def _fresh_mp_rows(db: Database, item_ids: Iterable[str]) -> dict[str, dict]:
    ids = [iid for iid in dict.fromkeys(item_ids) if isinstance(iid, str) and iid]
    if not ids:
        return {}
    rows = db.rows(
        "SELECT memory_id,source,channel_id,channel_name,message_id,author,timestamp,content,url,ocr_text,highlighted,media_json,extra_json "
        "FROM raw_items WHERE memory_id IN (SELECT value FROM json_each(?)) AND status='active'",
        (json.dumps(ids),),
    )
    by_id: dict[str, dict] = {}
    for row in rows:
        row["media"] = [ref for ref in json_value(row.pop("media_json"), [])
                        if isinstance(ref, dict) and isinstance(ref.get("media_id"), str)]
        row["extra"] = json_value(row.pop("extra_json"), {})
        by_id[row["memory_id"]] = row
    return by_id


def _group_still_matches_history(grp: Sequence[dict], old_rows: Sequence[dict]) -> bool:
    if not grp or not old_rows:
        return False
    new_keys = {key for row in grp if (key := wechat_mp_article_key(row.get("url")))}
    old_keys = {key for row in old_rows if (key := wechat_mp_article_key(row.get("url")))}
    if conflicting_wechat_mp_keys(new_keys | old_keys):
        return False
    seed_titles = {t for row in old_rows if (t := normalized_title(row))}
    for row in grp:
        if (k := wechat_mp_article_key(row.get("url"))) and k in old_keys:
            if t := normalized_title(row):
                seed_titles.add(t)
    for row in grp:
        row_key = wechat_mp_article_key(row.get("url"))
        row_title = normalized_title(row)
        if not ((row_key and row_key in old_keys) or (row_title and row_title in seed_titles)):
            return False
    return True


@dataclass(frozen=True)
class _MPUpgrade:
    event_id: str
    evidence: list[dict]
    new_ids: list[str]
    matched_old_ids: tuple[str, ...] = ()


def _prepare_wechat_mp(db: Database, pending: list[dict], since: str) -> tuple[list[list[dict]], list[_MPUpgrade]]:
    if not pending:
        return [], []
    history = db.rows("""
        SELECT e.memory_id AS event_id, e.sources AS event_sources_json, e.meta_json AS event_meta_json, r.*
        FROM events e
        JOIN event_items ei ON ei.event_id=e.memory_id JOIN raw_items r ON r.memory_id=ei.item_id
        WHERE e.status='active' AND e.created_at>=? AND r.status='active' AND r.source='wechat_mp'
        ORDER BY length(r.content) DESC,e.created_at DESC,e.memory_id,r.memory_id
        """, (since,))
    blacklisted = blocked_channel_matcher(db.list_blacklisted_channels())
    event_records: dict[str, tuple[str, str, list[dict]]] = {}
    for row in history:
        event_id = row.pop("event_id")
        ev_src_json = row.pop("event_sources_json")
        ev_meta_json = row.pop("event_meta_json")
        rec = event_records.setdefault(event_id, (ev_src_json, ev_meta_json, []))
        rec[2].append(row)
    existing_by_key: dict[str, dict[str, set[str]]] = {}
    existing_by_title: dict[str, dict[str, set[str]]] = {}
    existing_rows: dict[str, list[dict]] = {}
    existing_keys: dict[str, set[str]] = {}
    for event_id, (ev_src_json, ev_meta_json, ev_rows) in event_records.items():
        saved_src = json_value(ev_src_json, [])
        ev_meta = json_value(ev_meta_json, {})
        saved_persp = extract_consolidation_blocks(ev_meta)["perspectives"]
        saved_chats = [e for e in json_value(ev_meta.get("chat_channels"), []) if isinstance(e, dict)]
        elig_src, elig_items, elig_persp, elig_chats, _ = filter_blocked_attribution(
            event_sources(saved_src, ev_rows), ev_rows, saved_persp, blacklisted,
            chat_channels=saved_chats, saved_sources=saved_src,
        )
        if (saved_src or ev_rows or saved_persp or saved_chats) and (
            not elig_items
            or not has_attributable_survival(elig_src, elig_items, elig_persp, elig_chats)
        ):
            continue
        existing_rows[event_id] = elig_items
        for row in elig_items:
            rid = row["memory_id"]
            if key := wechat_mp_article_key(row.get("url")):
                existing_by_key.setdefault(key, {}).setdefault(event_id, set()).add(rid)
                existing_keys.setdefault(event_id, set()).add(key)
            if title := normalized_title(row):
                existing_by_title.setdefault(title, {}).setdefault(event_id, set()).add(rid)

    new_groups = []
    matched: dict[str, list[tuple[list[dict], set[str]]]] = {}
    for group in groups(pending):
        group = _longest_first(group)
        keys = dict.fromkeys(key for row in group if (key := wechat_mp_article_key(row.get("url"))))
        exact_keys = [key for key in keys if not key.startswith("mp_short:")]
        short_keys = [key for key in keys if key.startswith("mp_short:")]
        event_id = next((candidate for key in exact_keys for candidate in existing_by_key.get(key, ())
                         if not conflicting_wechat_mp_keys(existing_keys[candidate].union(keys))), None)
        short_candidates: dict[str, None] = {}
        if event_id is None and short_keys:
            for key in short_keys:
                for candidate in existing_by_key.get(key, ()):
                    if not conflicting_wechat_mp_keys(existing_keys[candidate].union(keys)):
                        short_candidates[candidate] = None
            if len(short_candidates) == 1:
                event_id = next(iter(short_candidates))
            elif len(short_candidates) > 1:
                title_matches = set().union(*(existing_by_title.get(normalized_title(row), ()) for row in group))
                narrowed = title_matches & set(short_candidates)
                if len(narrowed) == 1:
                    event_id = narrowed.pop()
        if event_id is None and not short_candidates:
            title_matches = set().union(*(existing_by_title.get(normalized_title(row), ()) for row in group))
            if len(title_matches) == 1:
                title_match = title_matches.pop()
                if not conflicting_wechat_mp_keys(set(keys).union(existing_keys.get(title_match, ()))):
                    event_id = title_match
        if event_id is None:
            new_groups.append(group)
        else:
            existing_keys.setdefault(event_id, set()).update(keys)
            src_ids: set[str] = set()
            for key in keys:
                src_ids.update(existing_by_key.get(key, {}).get(event_id, ()))
            for row in group:
                if t := normalized_title(row):
                    src_ids.update(existing_by_title.get(t, {}).get(event_id, ()))
            matched.setdefault(event_id, []).append((group, src_ids))

    pending_upgrades: list[tuple[str, list[tuple[list[dict], set[str]]], list[dict]]] = []
    for event_id, group_entries in matched.items():
        old_rows = existing_rows[event_id]
        all_new_rows = [row for grp, _ in group_entries for row in grp]
        if len(old_rows[0]["content"]) < 400 and max(len(row["content"]) for row in all_new_rows) >= 800:
            pending_upgrades.append((event_id, group_entries, old_rows))
        else:
            with db.transaction():
                tx_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
                fresh_in = _fresh_mp_rows(db, (row["memory_id"] for grp, _ in group_entries for row in grp))
                live_ev = db.rows(
                    "SELECT sources, meta_json FROM events WHERE memory_id=? AND status='active'",
                    (event_id,),
                )
                if not live_ev:
                    for grp, _ in group_entries:
                        fresh_grp = [fresh_in[r["memory_id"]] for r in grp if r["memory_id"] in fresh_in]
                        if surviving := [row for row in fresh_grp if not tx_blocked(row)]:
                            new_groups.append(surviving)
                    continue
                live_items = db.event_items([event_id], full=False).get(event_id, [])
                saved_src = json_value(live_ev[0]["sources"], [])
                live_meta = json_value(live_ev[0]["meta_json"], {})
                saved_persp = extract_consolidation_blocks(live_meta)["perspectives"]
                saved_chats = [e for e in json_value(live_meta.get("chat_channels"), []) if isinstance(e, dict)]
                elig_src, elig_live, elig_persp, elig_chats, _ = filter_blocked_attribution(
                    event_sources(saved_src, live_items), live_items, saved_persp, tx_blocked,
                    chat_channels=saved_chats, saved_sources=saved_src,
                )
                elig_live_by_id = {r["memory_id"]: r for r in elig_live}
                has_records = bool(saved_src or live_items or saved_persp or saved_chats)
                attr_alive = has_attributable_survival(elig_src, elig_live, elig_persp, elig_chats)
                link_ids: list[str] = []
                for grp, group_old_ids in group_entries:
                    fresh_grp = [fresh_in[r["memory_id"]] for r in grp if r["memory_id"] in fresh_in]
                    surviving_incoming = [row for row in fresh_grp if not tx_blocked(row)]
                    req_old_ids = group_old_ids or {row["memory_id"] for row in old_rows}
                    matched_old_live = [elig_live_by_id[mid] for mid in req_old_ids if mid in elig_live_by_id]
                    if (
                        len(fresh_grp) != len(grp)
                        or len(surviving_incoming) != len(fresh_grp)
                        or (has_records and (not attr_alive or not matched_old_live))
                        or conflicting_wechat_mp_keys(
                            {k for r in (*surviving_incoming, *elig_live) if (k := wechat_mp_article_key(r.get("url")))}
                        )
                        or not _group_still_matches_history(surviving_incoming, matched_old_live)
                    ):
                        if surviving_incoming:
                            new_groups.extend(_longest_first(sub) for sub in groups(surviving_incoming))
                        continue
                    link_ids.extend(row["memory_id"] for row in fresh_grp)
                if link_ids:
                    db.link_event_items(event_id, link_ids)
                    db.mark_reviewed(link_ids, "deduped")
    upgrades = []
    if pending_upgrades:
        upgrade_ids = [event_id for event_id, *_ in pending_upgrades]
        full_items = db.event_items(upgrade_ids, full=True)
        fresh_pending_in = _fresh_mp_rows(
            db,
            (row["memory_id"] for _, group_entries, _ in pending_upgrades for grp, _ in group_entries for row in grp),
        )
        upgrade_rows = {
            row["memory_id"]: row
            for row in db.rows(
                "SELECT memory_id, sources, meta_json FROM events WHERE memory_id IN (SELECT value FROM json_each(?)) AND status='active'",
                (json.dumps(upgrade_ids),),
            )
        }
        blacklisted = blocked_channel_matcher(db.list_blacklisted_channels())
        for event_id, group_entries, old_rows in pending_upgrades:
            live_ev = upgrade_rows.get(event_id)
            if live_ev is None:
                for grp, _ in group_entries:
                    fresh_grp = [fresh_pending_in[r["memory_id"]] for r in grp if r["memory_id"] in fresh_pending_in]
                    if surviving := [row for row in fresh_grp if not blacklisted(row)]:
                        new_groups.append(surviving)
                continue
            saved_src = json_value(live_ev.get("sources"), [])
            saved_meta = json_value(live_ev.get("meta_json"), {})
            saved_persp = extract_consolidation_blocks(saved_meta)["perspectives"]
            saved_chats = [e for e in json_value(saved_meta.get("chat_channels"), []) if isinstance(e, dict)]
            base_rows = full_items.get(event_id, old_rows)
            group_new_rows = [
                fresh_pending_in[row["memory_id"]]
                for grp, _ in group_entries for row in grp if row["memory_id"] in fresh_pending_in
            ]
            seen_ids = {row["memory_id"] for row in group_new_rows}
            combined_candidates = list(group_new_rows) + [row for row in base_rows if row["memory_id"] not in seen_ids]
            elig_src, elig_rows, elig_persp, elig_chats, _ = filter_blocked_attribution(
                event_sources(saved_src, combined_candidates), combined_candidates, saved_persp, blacklisted,
                chat_channels=saved_chats, saved_sources=saved_src,
            )
            elig_by_id = {row["memory_id"]: row for row in elig_rows}
            elig_ids = set(elig_by_id)
            attr_alive = has_attributable_survival(elig_src, elig_rows, elig_persp, elig_chats)
            survived_rows: list[dict] = []
            survived_new_ids: list[str] = []
            req_old_union: set[str] = set()
            fallback_old_ids = {row["memory_id"] for row in old_rows}
            for grp, group_old_ids in group_entries:
                req_old_ids = group_old_ids or fallback_old_ids
                fresh_grp = [fresh_pending_in[row["memory_id"]] for row in grp if row["memory_id"] in fresh_pending_in]
                surviving_grp = [row for row in fresh_grp if row["memory_id"] in elig_ids]
                matched_old_live = [elig_by_id[mid] for mid in req_old_ids if mid in elig_by_id]
                if (
                    len(fresh_grp) != len(grp)
                    or len(surviving_grp) != len(fresh_grp)
                    or not attr_alive
                    or not matched_old_live
                    or not _group_still_matches_history(surviving_grp, matched_old_live)
                ):
                    if surviving_grp:
                        new_groups.extend(_longest_first(sub) for sub in groups(surviving_grp))
                    continue
                survived_rows.extend(surviving_grp)
                survived_new_ids.extend(row["memory_id"] for row in surviving_grp)
                req_old_union.update(req_old_ids & elig_ids)
            if not survived_rows:
                continue
            combined = list(survived_rows)
            seen_combined = set(survived_new_ids)
            for row in base_rows:
                if row["memory_id"] not in seen_combined and row["memory_id"] in elig_ids:
                    seen_combined.add(row["memory_id"])
                    combined.append(row)
            if max(len(row["content"]) for row in survived_rows) < 800:
                db.link_event_items(event_id, survived_new_ids)
                db.mark_reviewed(survived_new_ids, "deduped")
                continue
            if combined:
                upgrades.append(_MPUpgrade(
                    event_id, _longest_first(combined),
                    survived_new_ids,
                    matched_old_ids=tuple(req_old_union),
                ))
    return new_groups, upgrades


def _analyze_pending(settings: Settings, db: Database, analyzer: Analyzer, reference: str,
                     moment: datetime, reanalyze_recent: bool) -> tuple[list[str], str, str]:
    cutoff = (moment - timedelta(hours=36)).isoformat(timespec="seconds")
    until = moment.isoformat(timespec="seconds")
    mp_full = not reanalyze_recent and bool(settings.get("MAGPIE_API_KEY").strip())
    email_full = mp_full and settings.flag("EMAIL_TRIAGE_ENABLED", True)
    chat_enabled = mp_full and settings.flag("CHAT_DISTILL_ENABLED", True)
    tg_enabled = mp_full and settings.flag("TG_DISTILL_ENABLED", True)
    chat_sources = sorted(CHAT_GROUP_SOURCES) if chat_enabled else []
    if tg_enabled:
        chat_sources.append("tg_group")
    excluded = (["wechat_mp"] if mp_full else []) + (["email"] if email_full else []) + chat_sources
    excluded_parked_ids: list[str] = []
    if not reanalyze_recent and not (chat_enabled and tg_enabled):
        parked_state = {
            row["name"]: row["value"]
            for row in db.rows(
                "SELECT name, value FROM job_state WHERE name IN (?,?)",
                (CHAT_RETRY_STATE, CHAT_DEDUP_GROUPS_STATE),
            )
        }
        parked_candidates = dict.fromkeys(
            item_id for item_id in json_value(parked_state.get(CHAT_RETRY_STATE), [])
            if isinstance(item_id, str) and item_id
        )
        for rep_id, dup_ids in json_value(parked_state.get(CHAT_DEDUP_GROUPS_STATE), {}).items():
            if isinstance(rep_id, str) and rep_id:
                parked_candidates[rep_id] = None
            if isinstance(dup_ids, list):
                for dup_id in dup_ids:
                    if isinstance(dup_id, str) and dup_id:
                        parked_candidates[dup_id] = None
        if parked_candidates:
            excluded_parked_ids = [
                row["memory_id"]
                for row in db.rows(
                    """SELECT memory_id FROM raw_items WHERE memory_id IN (SELECT value FROM json_each(?))
                       AND source NOT IN (SELECT value FROM json_each(?))""",
                    (json.dumps(list(parked_candidates)), json.dumps(chat_sources)),
                )
            ]
    sampled = _sampled_pending(db, cutoff, until, reanalyze_recent, excluded, excluded_parked_ids)
    highlighted = _highlighted_pending(db, cutoff, until, reanalyze_recent)
    highlighted_ids = {row["memory_id"] for row in highlighted}
    linked = _linked_shortcuts(db, cutoff, until) if not reanalyze_recent else []
    backfill_shortcut_urls(settings, db, highlighted + linked + sampled)

    if reanalyze_recent:
        selected = list({row["memory_id"]: row for row in chain(highlighted, sampled)}.values())
        backfill_pending_vision(settings, db, selected)
        recent = list(_recent_analysis_groups(db, selected))
        return _reanalyze_groups(db, analyzer, reference, recent, reset_analysis_metadata=True), "", ""

    mp_pending = [
        row for row in (
            _full_pending(db, cutoff, until, ["wechat_mp"]) if mp_full
            else [row for row in sampled if row["source"] == "wechat_mp"]
        )
        if row["memory_id"] not in highlighted_ids
    ]
    mp_since = (moment - timedelta(days=14)).isoformat(timespec="seconds")
    mp_groups, upgrades = _prepare_wechat_mp(db, mp_pending, mp_since)
    mp_filtered = []
    if mp_full and len(mp_groups) > 15:
        mp_groups, mp_filtered = screen_wechat_mp_groups(analyzer, mp_groups, reference)

    chat_pending = []
    map_input = []
    tg_folded: dict[str, list[str]] = {}
    chat_tiers: dict[tuple[str, str], str] = {}
    saved_dedup_groups: dict[str, list[str]] = {}
    mapped = None
    if chat_sources:
        try:
            max_retries = max(0, settings.integer("CHAT_MAP_MAX_RETRIES", 3))
        except ValueError:
            max_retries = 3
        chat_pending, parked_ids, retry_counts, saved_dedup_groups = _pending_chat_retries(
            db, cutoff, moment, chat_sources, highlighted_ids, max_retries,
        )
        if chat_pending:
            chat_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
            chat_pending = [row for row in chat_pending if not chat_blocked(row)]
        if chat_pending:
            chat_tiers = db.channel_tier_map(chat_sources)
            if settings.flag("TG_BROADCAST_DEDUP_ENABLED", True):
                map_input, tg_folded = dedup_tg_broadcast_rows(
                    chat_pending, channel_tiers=chat_tiers, preferred_rep_ids=set(saved_dedup_groups),
                )
                for rep_id, dup_ids in tg_folded.items():
                    max_fail = max([retry_counts.get(rep_id, 0), *(retry_counts.get(d, 0) for d in dup_ids)])
                    if max_fail > 0:
                        retry_counts[rep_id] = max_fail
            else:
                map_input = chat_pending
            batches = build_map_batches(map_input, settings, channel_tiers=chat_tiers)
            mapped = map_chat_batches(analyzer, batches, reference)
    chat_vision = select_vision_rows(map_input, mapped.topics) if mapped else []

    email_pending = []
    if email_full:
        previous_email = db.rows("SELECT value FROM job_state WHERE name=?", (EMAIL_RETRY_STATE,))
        email_retry_ids = previous_email[0]["value"] if previous_email else "[]"
        email_pending = [
            row for row in _full_pending(db, cutoff, until, ["email"], retry_ids=email_retry_ids)
            if row["memory_id"] not in highlighted_ids
        ]
        if email_pending or previous_email:
            _remember_email_retries(db, [row["memory_id"] for row in email_pending])

    regular = list({
        row["memory_id"]: row
        for row in chain(highlighted, (row for row in sampled if row["source"] != "wechat_mp"))
    }.values())
    vision = {row["memory_id"]: row for row in chain(
        chat_vision, regular, email_pending,
        chain.from_iterable(mp_groups), chain.from_iterable(upgrade.evidence for upgrade in upgrades)
    )}
    backfill_pending_vision(settings, db, list(vision.values()))

    analysis_groups = groups(regular) + mp_groups
    analyses = analyzer.analyze_batch(analysis_groups, reference)
    for members, result in zip(analysis_groups, analyses, strict=True):
        revisions = _shortcut_analysis_versions(members)
        with db.transaction():
            tx_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
            if any(tx_blocked(row) for row in members):
                continue
            event_id = db.add_event(result.title, result.summary, result.score, members, key_points=result.key_points,
                                    meta={"shortcut_url_analysis": revisions} if revisions else None)
            if members[0]["source"] == "wechat_mp" or any(row.get("highlighted") for row in members):
                db.mark_reviewed((row["memory_id"] for row in members), "event")
            update_entities(db, result.entities, result.summary, event_id=event_id)
    db.mark_reviewed((row["memory_id"] for row in chain.from_iterable(mp_filtered)), "filtered")

    revisits = []
    for evidence, members, event_id in _recent_analysis_groups(db, linked):
        if event_id is not None and (versions := _shortcut_analysis_versions(evidence)):
            saved = db.rows("SELECT meta_json FROM events WHERE memory_id=?", (event_id,))
            applied = json_value(json_value(saved[0]["meta_json"], {}).get("shortcut_url_analysis"), {}) if saved else {}
            if any(version != applied.get(item_id) for item_id, version in versions.items()):
                revisits.append((evidence, members, event_id))
    updated_ids = _reanalyze_groups(db, analyzer, reference, revisits) if revisits else []
    for upgrade in upgrades:
        result = analyzer.analyze(upgrade.evidence, reference)
        ev_ids_used = [row["memory_id"] for row in upgrade.evidence]
        ev_id_set = set(ev_ids_used)
        new_id_set = set(upgrade.new_ids)
        # Commit the new links with the upgraded summary so an interrupted analysis stays retryable.
        with db.transaction():
            tx_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
            live_rows = db.rows("SELECT sources, meta_json FROM events WHERE memory_id=? AND status='active'", (upgrade.event_id,))
            if not live_rows:
                continue
            saved_src = json_value(live_rows[0]["sources"], [])
            saved_meta = json_value(live_rows[0]["meta_json"], {})
            saved_persp = extract_consolidation_blocks(saved_meta)["perspectives"]
            saved_chats = [e for e in json_value(saved_meta.get("chat_channels"), []) if isinstance(e, dict)]
            live_items_full = db.event_items([upgrade.event_id], full=True).get(upgrade.event_id, [])
            linked_live_by_id = {row["memory_id"]: row for row in live_items_full}
            old_ev_ids = ev_id_set - new_id_set
            if not old_ev_ids.issubset(linked_live_by_id):
                continue
            fresh_new_by_id = _fresh_mp_rows(db, upgrade.new_ids)
            if not new_id_set.issubset(fresh_new_by_id):
                continue
            fresh_by_id = {**linked_live_by_id, **fresh_new_by_id}
            if any(
                (fresh_row := fresh_by_id.get(orig["memory_id"])) is None
                or (fresh_row["content"], fresh_row["ocr_text"], fresh_row.get("url") or "")
                != (orig["content"], orig["ocr_text"], orig.get("url") or "")
                for orig in upgrade.evidence
            ):
                continue
            fresh_evidence = [fresh_by_id[mid] for mid in ev_ids_used]
            all_up_rows = [*fresh_evidence, *(r for r in live_items_full if r["memory_id"] not in ev_id_set)]
            if conflicting_wechat_mp_keys(
                {key for row in all_up_rows if (key := wechat_mp_article_key(row.get("url")))}
            ):
                continue
            _, elig_rows, _, _, _ = filter_blocked_attribution(
                event_sources(saved_src, all_up_rows), all_up_rows, saved_persp, tx_blocked,
                chat_channels=saved_chats, saved_sources=saved_src,
            )
            elig_id_set = {row["memory_id"] for row in elig_rows}
            if not ev_id_set.issubset(elig_id_set) or (
                upgrade.matched_old_ids and not any(mid in elig_id_set for mid in upgrade.matched_old_ids)
            ):
                continue
            db.update_event(upgrade.event_id, result.title, result.summary, result.score, fresh_evidence,
                            key_points=result.key_points)
            db.mark_reviewed(upgrade.new_ids, "upgraded")
            update_entities(db, result.entities, result.summary, event_id=upgrade.event_id)
        updated_ids.append(upgrade.event_id)

    email_note = ""
    if email_pending:
        email_result = triage_and_evaluate_emails(settings, analyzer, email_pending, reference, db=db)
        email_note = email_result.digest_note
        by_disposition: dict[str, list[str]] = {}
        with db.transaction():
            for judgment in email_result.judgments:
                if judgment.keep and judgment.analysis is not None:
                    result = judgment.analysis
                    event_id = db.add_event(
                        result.title, result.summary, result.score, [judgment.row],
                        key_points=result.key_points, meta={"email": judgment.meta},
                    )
                    update_entities(db, result.entities, result.summary, event_id=event_id)
                by_disposition.setdefault(judgment.disposition, []).append(judgment.row["memory_id"])
            for disposition, item_ids in by_disposition.items():
                db.mark_reviewed(item_ids, disposition)
            _remember_email_retries(db, email_result.retry_ids)

    if mapped is None:
        return updated_ids, "", email_note
    events, chat_note = reduce_chat_topics(analyzer, mapped.topics, reference,
                                           scanned_channels=len(mapped.scanned_channels),
                                           telegram_channels=sum(source == "tg_group" for source, _ in mapped.scanned_channels),
                                           vision_rows=chat_vision)
    chat_by_id = {row["memory_id"]: row for row in chat_pending}
    high_channels = {key for key, tier in chat_tiers.items() if tier == "high"}
    event_item_ids = set()
    title_occurrences: Counter[tuple[tuple[str, ...], str]] = Counter()
    deferred_ids: set[str] = set()
    deferred_rep_groups: dict[str, list[str]] = {}
    deferred_promoted_reps: list[str] = []
    with db.transaction():
        tx_blocked = blocked_channel_matcher(db.list_blacklisted_channels())
        for event in events:
            result = event.analysis
            expanded_ids = tuple(dict.fromkeys(
                member_id
                for item_id in event.item_ids
                for member_id in (item_id, *tg_folded.get(item_id, ()))
                if member_id in chat_by_id
            ))
            members = order_chat_event_members(
                [chat_by_id[item_id] for item_id in expanded_ids if not tx_blocked(chat_by_id[item_id])],
                high_channels,
            )
            if not members:
                continue
            member_ids = {item["memory_id"] for item in members}
            clean_rep_ids = tuple(item_id for item_id in event.item_ids if item_id in member_ids)
            rep_lost_all = any(
                item_id in chat_by_id
                and item_id not in member_ids
                and not any(dup_id in member_ids for dup_id in tg_folded.get(item_id, ()))
                for item_id in event.item_ids
            )
            persp_blocked = any(
                tx_blocked(entry)
                or (
                    entry.get("item_ids")
                    and not any(iid in member_ids for iid in entry.get("item_ids", ()))
                )
                for entry in event.perspectives
            )
            # Defer if any original rep or perspective became blocked (avoid attributing blocked rep's unique prose).
            if not clean_rep_ids or len(clean_rep_ids) != len(event.item_ids) or rep_lost_all or persp_blocked:
                for orig_rep in event.item_ids:
                    surviving_dups = [dup_id for dup_id in tg_folded.get(orig_rep, ()) if dup_id in member_ids]
                    if orig_rep in member_ids:
                        deferred_ids.add(orig_rep)
                        if surviving_dups:
                            deferred_rep_groups[orig_rep] = surviving_dups
                    elif surviving_dups:
                        deferred_ids.add(surviving_dups[0])
                        deferred_promoted_reps.append(surviving_dups[0])
                        if surviving_dups[1:]:
                            deferred_rep_groups[surviving_dups[0]] = surviving_dups[1:]
                deferred_ids.update(member_ids)
                continue
            signature = tuple(sorted(clean_rep_ids)), result.title.casefold()
            title_occurrences[signature] += 1
            event_key = stable_id("chat-topic", signature[1], str(title_occurrences[signature]))
            perspectives = order_chat_perspectives([
                {
                    **entry,
                    "url": next(
                        (chat_by_id[item_id].get("url") for item_id in entry["item_ids"]
                         if item_id in member_ids and chat_by_id[item_id].get("url")),
                        None,
                    ),
                }
                for entry in event.perspectives
                if not tx_blocked(entry)
                and any(item_id in member_ids for item_id in entry.get("item_ids", ()))
            ], chat_by_id, high_channels)
            clean_perspectives = [
                {
                    **entry,
                    "item_ids": [item_id for item_id in entry.get("item_ids", ()) if item_id in member_ids],
                }
                for entry in perspectives
            ]
            if clean_perspectives:
                event_score, patch = event_corroboration(members, result.score)
                meta = {"consolidation": {**patch, "perspectives": clean_perspectives}}
            else:
                event_score, meta = result.score, None
            event_id = db.add_event(result.title, result.summary, event_score, members,
                                    key_points=result.key_points, event_key=event_key, meta=meta)
            update_entities(db, result.entities, result.summary, event_id=event_id)
            event_item_ids.update(clean_rep_ids)
        db.mark_reviewed(event_item_ids, "event")
        filtered_reps = mapped.reviewed_ids - event_item_ids - deferred_ids
        db.mark_reviewed(filtered_reps, "filtered")
        retained_folded_ids = {
            dup_id
            for rep_id in event_item_ids
            for dup_id in tg_folded.get(rep_id, ())
            if not (dup_id in chat_by_id and tx_blocked(chat_by_id[dup_id]))
        } - event_item_ids
        filtered_folded_ids = {
            dup_id
            for rep_id in filtered_reps
            for dup_id in tg_folded.get(rep_id, ())
        } - retained_folded_ids - event_item_ids - deferred_ids
        db.mark_reviewed(retained_folded_ids, "deduped")
        db.mark_reviewed(filtered_folded_ids, "filtered")
        exhausted = set()
        for item_id in mapped.failed_ids:
            failures = retry_counts.get(item_id, 0) + 1
            retry_counts[item_id] = failures
            if failures > max_retries:
                exhausted.add(item_id)
                exhausted.update(tg_folded.get(item_id, ()))
                log.warning("Chat Map retry limit reached for item %s after %d failed rounds", item_id, failures)
        db.mark_reviewed(exhausted, "filtered")
        remaining_reps = list(dict.fromkeys([
            *(row["memory_id"] for row in map_input
              if (row["memory_id"] not in mapped.reviewed_ids or row["memory_id"] in deferred_ids)
              and row["memory_id"] not in exhausted),
            *(did for did in (*deferred_promoted_reps, *deferred_rep_groups) if did not in exhausted),
        ]))
        for did in remaining_reps:
            if did in deferred_ids:
                retry_counts.setdefault(did, 1)
        deferred_dups = (
            dup_id
            for rep_id in remaining_reps
            for dup_id in (*tg_folded.get(rep_id, ()), *deferred_rep_groups.get(rep_id, ()))
        )
        parked_set = set(parked_ids)
        retry_dedup_groups = {
            rep_id: dup_ids
            for rep_id, dup_ids in saved_dedup_groups.items()
            if rep_id in parked_set
        }
        for rep_id in remaining_reps:
            if rep_id in deferred_rep_groups:
                retry_dedup_groups[rep_id] = deferred_rep_groups[rep_id]
            elif rep_id in retry_counts and rep_id in tg_folded:
                retry_dedup_groups[rep_id] = tg_folded[rep_id]
        _remember_chat_retries(
            db, chain(parked_ids, remaining_reps, deferred_dups), retry_counts, retry_dedup_groups,
        )
    return updated_ids, chat_note, email_note


def run(settings: Settings, edition: str | None = None, reanalyze_recent: bool = False) -> dict:
    moment = datetime.now(LOCAL_ZONE)
    edition = edition or ("am" if moment.hour < 15 else "pm")
    db = Database(settings.data / "radar.db")
    db.initialize()
    with (settings.data / ".digest.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"busy": True}
        return _digest(settings, db, moment, edition, reanalyze_recent)


def _refresh_report_analysis(
    db: Database,
    reports: list[dict],
    blocked_channels: Callable[[Mapping[str, object]], bool] | None = None,
) -> None:
    report_ids = json.dumps([event["memory_id"] for event in reports])
    report_rows = {
        row["memory_id"]: row
        for row in db.rows(
            "SELECT memory_id, score, sources, meta_json FROM events WHERE memory_id IN (SELECT value FROM json_each(?))",
            (report_ids,),
        )
    }
    raw_items_by_event: dict[str, list[dict]] = defaultdict(list)
    all_item_ids: set[str] = set()
    if blocked_channels is not None and report_rows:
        for row in db.rows("""
            SELECT ei.event_id, ei.item_id, r.memory_id, r.source, r.channel_id, r.channel_name, r.url, r.timestamp
            FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
            WHERE ei.event_id IN (SELECT value FROM json_each(?)) AND r.status='active'
            """, (report_ids,)):
            raw_items_by_event[row["event_id"]].append(row)
            all_item_ids.add(row["memory_id"])
    for eid, row in report_rows.items():
        saved_src = json_value(row["sources"], [])
        saved_persp = extract_consolidation_blocks(json_value(row["meta_json"], {}))["perspectives"]
        all_item_ids.update(collect_attribution_item_ids(raw_items_by_event.get(eid, ()), saved_src, saved_persp))
    deduped_item_ids = {
        row["item_id"]
        for row in db.rows(
            "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(all_item_ids)),),
        )
    } if all_item_ids else set()
    for event in reports:
        eid = event["memory_id"]
        if (row := report_rows.get(eid)) is None:
            continue
        meta = json_value(row["meta_json"], {})
        if isinstance(meta.get("story_link"), dict) and meta["story_link"].get("related_event_ids"):
            sanitized_link = db.sanitize_story_link(meta["story_link"])
            if sanitized_link != meta["story_link"]:
                meta = {**meta, "story_link": sanitized_link}
        refreshed_score: float | None = None
        refreshed_bonus: float | None = None
        if blocked_channels is not None:
            raw_items = raw_items_by_event.get(eid, [])
            saved_sources = json_value(row["sources"], [])
            raw_sources = event_sources(saved_sources, raw_items)
            raw_perspectives = extract_consolidation_blocks(meta)["perspectives"]
            raw_chat_channels = [
                entry for entry in (*json_value(event.get("chat_channels"), []), *json_value(meta.get("chat_channels"), []))
                if isinstance(entry, dict)
            ]
            eligible_sources, eligible_items, filtered_perspectives, eligible_chats, blocked_entries = filter_blocked_attribution(
                raw_sources, raw_items, raw_perspectives, blocked_channels,
                chat_channels=raw_chat_channels, saved_sources=saved_sources,
            )
            if blocked_entries:
                if isinstance(meta.get("chat_channels"), list):
                    meta = {**meta, "chat_channels": eligible_chats}
                consolidation_copy = dict(json_value(meta.get("consolidation"), {}))
                if raw_perspectives:
                    consolidation_copy["perspectives"] = filtered_perspectives
                if consolidation_copy:
                    meta = prune_blocked_consolidation(
                        {**meta, "consolidation": consolidation_copy},
                        blocked_entries,
                        [*eligible_sources, *eligible_items, *filtered_perspectives, *eligible_chats],
                        deduped_item_ids=deduped_item_ids,
                    )
            consolidation = json_value(meta.get("consolidation"), {})
            base_score = consolidation.get("base_score") if isinstance(consolidation, dict) else None
            ev_score = event.get("score")
            row_score = row["score"]
            has_corroboration_snapshot = isinstance(consolidation, dict) and any(
                key in consolidation for key in ("corroboration_bonus", "distinct_channels", "distinct_sources")
            )
            stale_counts = isinstance(consolidation, dict) and (
                bool(consolidation.get("distinct_channels")) or bool(consolidation.get("distinct_sources"))
            )
            if type(base_score) in (int, float) and 0 <= base_score <= 1 and (
                raw_sources or raw_perspectives or raw_chat_channels
                or (has_corroboration_snapshot and (
                    (type(ev_score) in (int, float) and float(ev_score) != float(base_score))
                    or (type(row_score) in (int, float) and float(row_score) != float(base_score))
                    or bool(consolidation.get("corroboration_bonus"))
                    or stale_counts
                ))
            ):
                attributed_perspectives = [
                    entry for entry in filtered_perspectives
                    if isinstance(entry.get("source"), str) and entry.get("source")
                ]
                attributed_chats = [
                    entry for entry in eligible_chats
                    if isinstance(entry.get("source"), str) and entry.get("source")
                ]
                refreshed_score, patch = event_corroboration(
                    [*eligible_sources, *attributed_perspectives, *attributed_chats], float(base_score),
                )
                refreshed_bonus = patch["corroboration_bonus"]
                meta = {**meta, "consolidation": {**consolidation, **patch}}
        if blocked_channels is not None and isinstance(meta.get("probe"), dict):
            filtered_probe = filter_blocked_probe(
                meta["probe"], blocked_channels, extra_blocked_urls=db.blocked_raw_probe_urls(meta["probe"]),
            )
            if filtered_probe != meta["probe"]:
                meta = {**meta, "probe": filtered_probe}
        active_src = eligible_sources if blocked_channels is not None else event_sources(
            json_value(row["sources"], []), raw_items_by_event.get(eid, []),
        )
        prior_meta = json_value(event.get("meta"), {})
        saved_row_sources = json_value(row["sources"], [])
        live_ev_items = raw_items_by_event.get(eid, [])
        former_persp = (
            filtered_perspectives if blocked_channels is not None
            else extract_consolidation_blocks(meta)["perspectives"]
        )
        former_records = _build_source_former_names(active_src, former_persp)
        if not former_records and not live_ev_items and not any(
            isinstance(r, dict) and r.get("former_names") for r in saved_row_sources
        ):
            former_records = _retain_snapshot_source_records(
                prior_meta.get("source_former_names"), active_src, blocked_channels,
            )
        if former_records:
            meta = {**meta, "source_former_names": former_records}
        elif "source_former_names" in meta and blocked_channels is not None:
            meta = {key: value for key, value in meta.items() if key != "source_former_names"}

        deduped_records = _build_source_deduped_items(active_src, deduped_item_ids)
        if not deduped_records and not live_ev_items and not any(
            isinstance(r, dict) and (r.get("item_id") or r.get("memory_id")) for r in saved_row_sources
        ):
            deduped_records = _retain_snapshot_source_records(
                prior_meta.get("source_deduped_items"), active_src, blocked_channels,
            )
        if deduped_records:
            meta = {**meta, "source_deduped_items": deduped_records}
        elif "source_deduped_items" in meta and blocked_channels is not None:
            meta = {key: value for key, value in meta.items() if key != "source_deduped_items"}
        updates = {"meta": meta, **_report_analysis_fields(meta)}
        if refreshed_score is not None:
            updates["score"] = refreshed_score
        if refreshed_bonus is not None and isinstance(event.get("source_summary"), dict):
            updates["source_summary"] = {**event["source_summary"], "corroboration_bonus": refreshed_bonus}
        event.update(updates)


def _with_sanitized_story_link(db: Database, row: dict) -> dict:
    meta = json_value(row.get("meta_json"), {})
    if isinstance(meta.get("story_link"), dict) and meta["story_link"].get("related_event_ids"):
        sanitized = db.sanitize_story_link(meta["story_link"])
        if sanitized != meta["story_link"]:
            return {**row, "meta_json": json.dumps({**meta, "story_link": sanitized}, ensure_ascii=False)}
    return row


def _refresh_reports_for_blacklist(
    settings: Settings,
    db: Database,
    reports: list[dict],
    channel_tiers: Mapping[tuple[str, str], str],
    latest_blacklist: list[dict],
    *,
    pool: list[dict] | None = None,
) -> list[dict]:
    source_pool = reports if pool is None else pool
    if not source_pool:
        return []
    blocked_channels = blocked_channel_matcher(latest_blacklist)
    report_ids = [event["memory_id"] for event in source_pool if event.get("memory_id")]
    live_events = {
        row["memory_id"]: row
        for row in db.rows(
            "SELECT * FROM events WHERE status='active' AND memory_id IN (SELECT value FROM json_each(?))",
            (json.dumps(report_ids),),
        )
    } if report_ids else {}
    live_items_map = db.event_items(list(live_events), full=False)
    live_item_ids = sorted({
        iid
        for eid, row in live_events.items()
        for iid in collect_attribution_item_ids(
            live_items_map.get(eid, ()),
            json_value(row.get("sources"), []),
            extract_consolidation_blocks(json_value(row.get("meta_json"), {}))["perspectives"],
        )
    })
    live_deduped_ids = {
        r["item_id"]
        for r in db.rows(
            "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
            (json.dumps(live_item_ids),),
        )
    } if live_item_ids else set()
    refreshed_reports = []
    for prev_card in source_pool:
        eid = prev_card.get("memory_id")
        live_row = live_events.get(eid)
        if live_row is None:
            continue
        live_items = live_items_map.get(eid, [])
        if all_attribution_blocked(live_row, live_items, blocked_channels):
            continue
        live_probe = json_value(live_row.get("meta_json"), {}).get("probe")
        card = hydrate_report_event(
            _with_sanitized_story_link(db, live_row), live_items,
            channel_tiers=channel_tiers, blocked_channels=blocked_channels,
            deduped_item_ids=live_deduped_ids,
            extra_blocked_probe_urls=db.blocked_raw_probe_urls(live_probe) if isinstance(live_probe, dict) else (),
        )
        if prev_card.get("normal_breakout") and card.get("channel_tier") != "high":
            card["normal_breakout"] = True
        refreshed_reports.append(card)
    return _select_report_events(refreshed_reports, settings, db, channel_tiers)


def _digest(settings: Settings, db: Database, moment: datetime, edition: str,
            reanalyze_recent: bool = False) -> dict:
    date = str(moment.date())
    headline = "早报" if edition == "am" else "晚报"
    report_id = stable_id("report", date, edition)
    moment_utc = moment.astimezone(timezone.utc)
    notes = MarkdownStore(settings.memory, db)
    vectors = None
    retrieval_settings = settings
    if settings.flag("MEMORY_VECTOR_ENABLED", True):
        try:
            vectors = VectorStore(settings)
        except Exception as error:
            log.warning("Digest vector store unavailable (%s)", type(error).__name__)
            retrieval_settings = replace(settings, values={**settings.values, "MEMORY_VECTOR_ENABLED": "false"})
    analyzer = Analyzer(settings, MemoryRetriever(retrieval_settings, db, notes, vectors=vectors))
    reference = constitution(settings)
    updated_ids, chat_note, email_note = _analyze_pending(
        settings, db, analyzer, reference, moment_utc, reanalyze_recent,
    )
    undercurrent_summary: dict = {}
    if not reanalyze_recent and settings.flag("UNDERCURRENT_ENABLED", True):
        try:
            undercurrent_summary = run_undercurrent_pipeline(
                settings, db, analyzer, reference,
                moment_utc=moment_utc,
                vision_backfill=lambda rows, req_ids: backfill_pending_vision(
                    settings, db, rows, required_media_ids=req_ids,
                ),
            )
        except Exception as exc:
            log.warning("Digest undercurrent pass deferred (%s)", type(exc).__name__)
            undercurrent_summary = {"error": type(exc).__name__}

    cutoff = (moment_utc - timedelta(hours=15)).isoformat(timespec="seconds")
    until, updated_json = now(), json.dumps(updated_ids)
    window = (cutoff, until, updated_json)
    window_query = """
        SELECT * FROM events WHERE status='active' AND (
            created_at BETWEEN ? AND ? OR memory_id IN (SELECT value FROM json_each(?))
        )
        """
    window_events = db.rows(window_query, window)
    if settings.flag("CONSOLIDATE_ENABLED", True):
        consolidate_events(settings, db, analyzer, window_events, reference)
    candidates = db.rows(f"""
        SELECT e.*,
            EXISTS (
                SELECT 1 FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
                WHERE ei.event_id=e.memory_id AND r.status='active' AND r.highlighted=1
                  AND {UNBLOCKED_RAW_SQL}
            ) AS is_highlighted
        FROM events e WHERE e.status='active' AND (
            (e.created_at BETWEEN ? AND ? AND (? OR NOT EXISTS (
                SELECT 1 FROM report_events re WHERE re.event_id=e.memory_id AND re.report_id != ?
            ))) OR e.memory_id IN (SELECT value FROM json_each(?))
        ) AND coalesce(
            json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{{}}' END, '$.email.category'),
            ''
        ) != 'A'
        ORDER BY is_highlighted DESC,e.score DESC,e.created_at DESC,e.memory_id
        """, (cutoff, until, reanalyze_recent, report_id, updated_json))
    items = db.event_items([event["memory_id"] for event in candidates], full=False)
    all_item_ids = sorted({
        iid
        for event in candidates
        for iid in collect_attribution_item_ids(
            items.get(event["memory_id"], ()),
            json_value(event.get("sources"), []),
            extract_consolidation_blocks(json_value(event.get("meta_json"), {}))["perspectives"],
        )
    })
    deduped_item_ids = {
        row["item_id"]
        for row in db.rows(
            "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
            (json.dumps(all_item_ids),),
        )
    } if all_item_ids else set()
    channel_tiers = db.channel_tier_map()
    initial_blacklist = db.list_blacklisted_channels()
    blocked_channels = blocked_channel_matcher(initial_blacklist)
    hydrated = []
    for event in candidates:
        event_items = items.get(event["memory_id"], [])
        if all_attribution_blocked(event, event_items, blocked_channels):
            continue
        ev_probe = json_value(event.get("meta_json"), {}).get("probe")
        card = hydrate_report_event(
            _with_sanitized_story_link(db, event), event_items,
            channel_tiers=channel_tiers, blocked_channels=blocked_channels,
            deduped_item_ids=deduped_item_ids,
            extra_blocked_probe_urls=db.blocked_raw_probe_urls(ev_probe) if isinstance(ev_probe, dict) else (),
        )
        hydrated.append(card)
    reports = _select_report_events(hydrated, settings, db, channel_tiers)
    try:
        ensure_source_profiles(db, (
            source for event in chain(window_events, reports) for source in json_value(event.get("sources"), [])
            if isinstance(source, dict)
        ))
    except Exception as exc:
        log.warning("Digest source profile refresh deferred (%s)", type(exc).__name__)
    if settings.flag("TOPIC_LINK_ENABLED", True) and not reanalyze_recent and reports:
        try:
            link_events_to_topics(settings, db, notes, analyzer, reports, reference,
                                  vector_store=vectors, moment=moment_utc)
        except Exception as error:
            log.warning("Digest topic linking deferred (%s)", type(error).__name__)
        # Topic linking may have updated story links after report selection, even if a later link failed.
        blocked_channels = blocked_channel_matcher(db.list_blacklisted_channels())
        _refresh_report_analysis(db, reports, blocked_channels)
    if settings.flag("ACTIVE_SEARCH_ENABLED", True) and not reanalyze_recent and reports:
        try:
            probe_digest_events(settings, db, notes, analyzer, reports, constitution=reference)
        except Exception as error:
            log.warning("Digest active search deferred (%s)", type(error).__name__)
        blocked_channels = blocked_channel_matcher(db.list_blacklisted_channels())
        try:
            _refresh_report_analysis(db, reports, blocked_channels)
        except Exception as error:
            log.warning("Digest probe metadata refresh deferred (%s)", type(error).__name__)
    checked_blacklist = initial_blacklist
    latest_blacklist = db.list_blacklisted_channels()
    if latest_blacklist != checked_blacklist and (hydrated or reports):
        channel_tiers = db.channel_tier_map()
        reports = _refresh_reports_for_blacklist(settings, db, reports, channel_tiers, latest_blacklist, pool=hydrated)
        checked_blacklist = latest_blacklist

    grouped_events = group_report_events(reports)
    overview = analyzer.summarize_report(grouped_events, reference)
    with db.transaction(), db.connect() as conn:
        final_blacklist = db.list_blacklisted_channels()
        if final_blacklist != checked_blacklist and (hydrated or reports):
            reports = _refresh_reports_for_blacklist(settings, db, reports, db.channel_tier_map(), final_blacklist, pool=hydrated)
            grouped_events = group_report_events(reports)
            overview = local_report_overview(grouped_events)
        if chat_note:
            overview["chat_digest_note"] = chat_note
        if email_note:
            overview["email_digest_note"] = email_note
        contents = {"headline": headline, "llm_enabled": bool(settings.get("MAGPIE_API_KEY")),
                    "overview": overview, "events": reports}
        exists = bool(conn.execute("SELECT 1 FROM reports WHERE memory_id=?", (report_id,)).fetchone())
        stamp = now()
        conn.execute("""
            INSERT INTO reports VALUES (?,?,?,?,?) ON CONFLICT(day,edition) DO UPDATE SET
            created_at=excluded.created_at,content=excluded.content
            """, (report_id, date, edition, stamp, json.dumps(contents, ensure_ascii=False)))
        conn.execute("DELETE FROM report_events WHERE report_id=?", (report_id,))
        conn.executemany("INSERT INTO report_events VALUES (?,?,?)",
                         ((report_id, event["memory_id"], stamp) for event in reports))
    if undercurrent_selected := undercurrent_summary.get("selected_ids"):
        try:
            db.record_undercurrent_deliveries(report_id, undercurrent_selected)
        except Exception as exc:
            log.warning("Undercurrent deliveries commit deferred (%s)", type(exc).__name__)
    atomic_text(settings.data / "reports" / f"{date}_{edition}.md",
                _report_markdown(date, headline, overview, grouped_events))
    with db.connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        email_action_rows = [dict(row) for row in conn.execute("""
            SELECT e.* FROM events e WHERE e.status='active' AND (
                e.created_at BETWEEN ? AND ? OR e.memory_id IN (SELECT value FROM json_each(?))
            ) AND json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.category') = 'A'
            ORDER BY
                CASE json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.urgency')
                    WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 ELSE 2 END ASC,
                coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.action_required'), 0) DESC,
                e.score DESC, e.created_at DESC, e.memory_id
            """, window)]
        final_blacklist = [
            dict(row) for row in conn.execute(
                "SELECT source, channel_id, channel_name, reason, created_at "
                "FROM channel_blacklist ORDER BY created_at DESC, source, channel_name"
            )
        ]
        action_items = (
            db._event_items(conn, [event["memory_id"] for event in email_action_rows], full=False)
            if email_action_rows else {}
        )
    final_blocked = blocked_channel_matcher(final_blacklist)
    eligible_email_actions = [
        event for event in email_action_rows
        if not all_attribution_blocked(event, action_items.get(event["memory_id"], []), final_blocked)
    ]
    new_email_actions = len(eligible_email_actions)
    actions_path = settings.data / "reports" / f"{date}_{edition}_email_actions.md"
    if eligible_email_actions:
        hydrated_actions = [
            hydrate_report_event(
                event, action_items.get(event["memory_id"], []), blocked_channels=final_blocked,
                extra_blocked_probe_urls=(
                    db.blocked_raw_probe_urls(ev_probe)
                    if isinstance(ev_probe := json_value(event.get("meta_json"), {}).get("probe"), dict)
                    else ()
                ),
            )
            for event in eligible_email_actions
        ]
        atomic_text(actions_path, _email_actions_markdown(date, headline, hydrated_actions))
    else:
        actions_path.unlink(missing_ok=True)
    if not exists and (reports or new_email_actions):
        try:
            if reports and new_email_actions:
                notify(settings, db, f"信息雷达{headline}",
                       f"已整理 {len(reports)} 条日报资讯，另有 {new_email_actions} 封事务邮件待查看。")
            elif reports:
                notify(settings, db, f"信息雷达{headline}", f"已整理 {len(reports)} 条信息。")
            else:
                notify(settings, db, "信息雷达 · 事务邮件", f"发现 {new_email_actions} 封需关注的事务邮件。")
        except Exception as error:
            log.warning("Report notification failed (%s)", type(error).__name__)
    if vectors is not None:
        try:
            vectors.ensure()
            if db.rows("""
                SELECT 1 FROM vector_updates q JOIN raw_items r ON r.memory_id=q.memory_id
                WHERE q.kind='items' AND r.source='manual' AND
                    json_extract(CASE WHEN json_valid(r.extra_json) THEN r.extra_json END,'$.url_parse.status')
                    IN ('parsed','partial','failed') LIMIT 1
                """):
                try:
                    vectors.index_new_items(db)
                except Exception as error:
                    log.warning("Digest shortcut vector indexing deferred (%s)", type(error).__name__)
            vectors.index_new_events(db)
            vectors.index_changed_memory(db, notes)
        except Exception as error:
            log.warning("Event vector indexing deferred (%s)", type(error).__name__)
    result = {"report_id": report_id, "events": len(reports)}
    if new_email_actions:
        result["email_actions"] = new_email_actions
    if undercurrent_summary:
        if "error" in undercurrent_summary:
            result["undercurrent"] = {"error": undercurrent_summary["error"]}
        else:
            result["undercurrent"] = {
                "scanned": int(undercurrent_summary.get("scanned", 0)),
                "prefiltered": int(undercurrent_summary.get("prefiltered", 0)),
                "blacklisted": int(undercurrent_summary.get("blacklisted", 0)),
                "findings": int(undercurrent_summary.get("findings", 0)),
                "selected": len(undercurrent_summary.get("selected_ids") or ()),
                "budget_skipped": int(undercurrent_summary.get("budget_skipped", 0)),
                "failed": int(undercurrent_summary.get("failed", 0)),
            }
    return result


def main() -> None:
    cli = argparse.ArgumentParser(description="Build the morning or evening digest")
    cli.add_argument("--dry-run", action="store_true")
    cli.add_argument("--edition", choices=("am", "pm"))
    cli.add_argument("--reanalyze-recent", action="store_true", help="Re-analyze active items from the last 36 hours")
    args = cli.parse_args()
    settings = Settings.load()
    if args.dry_run:
        print(json.dumps({"dry_run": True, "edition": args.edition or "auto",
                          "magpie_configured": bool(settings.get("MAGPIE_API_KEY"))}))
        return
    print(json.dumps(run(settings, args.edition, reanalyze_recent=args.reanalyze_recent)))


if __name__ == "__main__":
    main()
