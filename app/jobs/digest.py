from __future__ import annotations

import argparse
import fcntl
import json
import logging
import time
from collections import Counter, deque
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from itertools import chain, islice

from .. import media_cache
from ..config import Settings
from ..db import Database, deep_merge_meta, event_sources, now, parse_utc, source_channels, stable_id
from ..memory.dedup import conflicting_wechat_mp_keys, groups, normalized_title, wechat_mp_article_key
from ..memory.entities import update_entities
from ..memory.markdown_store import MarkdownStore, atomic_text
from ..memory.reflect import LOCAL_ZONE, constitution
from ..memory.reflect import weekly_reflection as weekly_reflection
from ..memory.retriever import MemoryRetriever
from ..memory.source_profiles import ensure_source_profiles
from ..memory.topics import link_events_to_topics
from ..pipeline.analyze import Analyzer, _local_analyze, _text_key
from ..pipeline.chat_distill import (build_map_batches, map_chat_batches, reduce_chat_topics,
                                     screen_wechat_mp_groups, select_vision_rows)
from ..pipeline.consolidate import consolidate_events, extract_consolidation_blocks
from ..pipeline.email_triage import triage_and_evaluate_emails
from ..pipeline.image_reader import image_budget_for_item, inline_image_refs
from ..pipeline.ocr import COVER_VISION_PROMPT, OCR, OCRUnavailable, VISION_PROMPT, describe_image_vision
from ..pipeline.sanitize import (CHAT_GROUP_SOURCES, SHORTCUT_UNAVAILABLE, STAT_KEYS, clean_lines,
                                 clean_shortcut_share_text, extract_bvid, is_shortcut_url, json_value, merge_ocr_text,
                                 normalize_hot_comments, shortcut_share_urls, source_display_label, strip_source_prefix,
                                 video_url)
from ..pipeline.shortcut_url import enrich_shortcut_url, needs_url_enrichment
from ..push.webpush import notify
from ..schemas import CHANNEL_TIER_SOURCES, OFFLINE_SYNC_CHANNEL_ID, CollectedItem
from ..search.probe import probe_digest_events
from ..vector_store import VectorStore

log = logging.getLogger(__name__)
SOURCE_FIELDS = ("source", "channel_id", "channel_name", "author", "timestamp")
CHAT_RETRY_STATE = "digest_chat_retry_ids"
CHAT_RETRY_COUNTS = "digest_chat_retry_counts"
EMAIL_RETRY_STATE = "digest_email_retry_ids"
UNBLOCKED = """NOT EXISTS (
    SELECT 1 FROM channel_blacklist b WHERE b.source=r.source AND b.channel_id=r.channel_id
)"""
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


def _source_summary(event: dict, sources: list[dict], source: str, meta: dict) -> dict:
    saved = json_value(event.get("source_summary"), {})
    consolidation = json_value(meta.get("consolidation"), {})
    channels = source_channels(sources, use_channel_names=True) or source_channels(
        [{"source": source, "channel_id": event.get("channel_id")}],
    )
    platforms = list(dict.fromkeys([
        *channels, *(platform for platform in json_value(saved.get("platforms"), [])
                    if isinstance(platform, str) and platform),
    ]))
    merged_ids = consolidation.get("merged_event_ids")
    merged_count = (len({eid for eid in merged_ids if isinstance(eid, str) and eid})
                    if isinstance(merged_ids, list) else _count(saved.get("merged_count")))
    bonus = consolidation.get("corroboration_bonus", saved.get("corroboration_bonus"))
    return {
        **saved,
        "channel_count": max(sum(map(len, channels.values())), _count(saved.get("channel_count"))),
        "platform_count": max(len(platforms), _count(saved.get("platform_count"))),
        "platforms": platforms,
        "merged_count": merged_count,
        "corroboration_bonus": float(bonus) if type(bonus) in (int, float) and 0 <= bonus <= 1 else 0.0,
        "spectrum": meta.get("spectrum", saved.get("spectrum")),
    }


def _report_chat_fields(event: dict, metadata: dict, sources: list[dict], meta: dict,
                        channel_tiers: Mapping[tuple[str, str], str]) -> dict:
    consolidation = json_value(meta.get("consolidation"), {})
    perspectives = json_value(consolidation.get("perspectives"), [])
    channels: dict[tuple[str, str], dict] = {}
    has_chat = False
    for entry in chain((metadata, event), sources, perspectives):
        if not isinstance(entry, dict) or (source := entry.get("source")) not in CHANNEL_TIER_SOURCES:
            continue
        has_chat = True
        channel_id = _text(entry.get("channel_id"))
        if not channel_id or channel_id == OFFLINE_SYNC_CHANNEL_ID:
            continue
        key = source, channel_id
        channel = channels.setdefault(key, {"source": source, "channel_id": channel_id, "channel_name": "",
                                            "tier": channel_tiers.get(key, "normal")})
        channel["channel_name"] = channel["channel_name"] or _text(entry.get("channel_name"))
    if not has_chat:
        return {}
    high = any(channel["tier"] == "high" for channel in channels.values())
    return {"channel_tier": "high" if high else "normal", "chat_channels": list(channels.values()),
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


def hydrate_report_event(event: dict, items: list[dict], *, has_full_content: bool = True,
                         channel_tiers: Mapping[tuple[str, str], str] | None = None) -> dict:
    sources = event_sources(event.get("sources"), items)
    primary = next((entry for entry in sources if entry.get("source")), {})
    source = _text(primary.get("source")) or _text(event.get("source"))
    primary_item = next((item for item in items if item["memory_id"] == primary.get("item_id")), None)
    if primary_item is None:
        primary_item = next((item for item in items if item["source"] == source), {})
    ordered_items = [primary_item, *(item for item in items if item is not primary_item)] if primary_item else items
    metadata = {key: _text(primary.get(key) or primary_item.get(key) or event.get(key)) for key in SOURCE_FIELDS}
    metadata["timestamp"] = metadata["timestamp"] or _text(event.get("created_at"))
    primary_extra = json_value(primary_item.get("extra"), {})
    discovery_bucket = _text(primary_extra.get("discovery_bucket") or event.get("discovery_bucket"))
    discovery_reason = _text(primary_extra.get("discovery_reason") or event.get("discovery_reason"))
    mid = primary_extra.get("up_mid", event.get("up_mid"))
    up_mid = mid if type(mid) is int else None
    up_name = _text(primary_extra.get("up_name") or event.get("up_name") or metadata.get("author"))

    item_images = (image for item in ordered_items for image in item.get("images", []))
    images: dict[str, dict] = {}
    for image in chain(item_images, json_value(event.get("images"), [])):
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
    primary_urls = (event.get("primary_url"), primary.get("url"), primary_item.get("url"))
    if shortcut:
        primary_urls = (primary_extra.get("canonical_url"), primary_item.get("url"), *primary_urls)
    source_urls = (row.get("url") for row in sources)
    primary_url = next((url for value in chain(primary_urls, source_urls) if (url := _url(value))), None)
    video = _video_meta(source, primary_url, primary_item, json_value(event.get("video_meta"), {}))
    if video is not None:
        primary_url = video_url(video["bvid"])
        if up_mid is not None:
            video["up_mid"] = up_mid
    title = clean_lines(strip_source_prefix(_text(event.get("title"))))
    summary = clean_lines(strip_source_prefix(_text(event.get("summary"))))
    key_points = [cleaned for point in json_value(event.get("key_points"), [])
                  if isinstance(point, str) and (cleaned := clean_lines(strip_source_prefix(point)))]
    if share_urls := {url for item in items for url in shortcut_share_urls(item)}:
        title = clean_shortcut_share_text(title, urls=share_urls)
        summary = clean_shortcut_share_text(summary, urls=share_urls)
        key_points = [cleaned for point in key_points if (cleaned := clean_shortcut_share_text(point, urls=share_urls))]
    if (shortcut and json_value(primary_extra.get("url_parse"), {}).get("status") in {"parsed", "partial"}
            and any(SHORTCUT_UNAVAILABLE in text for text in (summary, *key_points))):
        local = _local_analyze(ordered_items)
        title, summary, key_points = local.title, local.summary, list(local.key_points)
    if items and (not title or not summary or not key_points):
        local = _local_analyze(ordered_items)
        title = title or local.title
        summary = summary or local.summary
        key_points = key_points or list(local.key_points)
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
    highlighted = bool(
        event.get("highlighted")
        or event.get("is_highlighted")
        or any(item.get("highlighted") for item in items)
    )
    score = event.get("score")
    meta = deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {}))
    return {
        "memory_id": event["memory_id"],
        "title": title,
        "summary": summary,
        "key_points": key_points,
        "score": score if type(score) in (int, float) and 0 <= score <= 1 else 0.5,
        **metadata,
        "source_label": _text(event.get("source_label")) or source_display_label(source),
        "primary_url": primary_url,
        "sources": [{**{key: _text(row.get(key)) for key in SOURCE_FIELDS}, "url": _url(row.get("url"))}
                    for row in sources],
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
        "source_summary": _source_summary(event, sources, source, meta),
        "classification": meta.get("classification", event.get("classification")),
        **_report_analysis_fields(meta),
        **_report_chat_fields(event, metadata, sources, meta, channel_tiers or {}),
    }


def _chat_report_rank(event: dict) -> tuple[float, float, bool]:
    score = event["score"]
    high = event["channel_tier"] == "high"
    # Cap the high-tier boost so scores at or above 0.65 keep their full selection priority.
    priority = min(0.65, score + 0.08) if high and score < 0.65 else score
    return priority, score, high


def _select_report_events(events: list[dict], settings: Settings,
                          channel_tiers: Mapping[tuple[str, str], str]) -> list[dict]:
    try:
        max_events = max(0, settings.integer("DIGEST_MAX_EVENTS", 60))
    except ValueError:
        max_events = 60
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
            cross_source = max(coverage["channel_count"], coverage["platform_count"], len(event["chat_channels"])) > 1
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
    for source, candidates in by_source.items():
        if source in tiered_sources:
            candidates.sort(key=_chat_report_rank, reverse=True)
        if source in CHANNEL_TIER_SOURCES:
            limit = 12 if source == "tg_group" else 18
            candidates = candidates[:limit]
        queues[source] = deque(candidates)

    # Give each source up to two places for coverage, then fill the remaining budget by score.
    order = {event["memory_id"]: index for index, event in enumerate(regular)}
    while queues and len(selected_ids) < max_events:
        source = max(queues, key=lambda key: (
            max(0, 2 - len(selected_by_source.get(key, ()))),
            _chat_report_rank(queues[key][0])[0] if key in tiered_sources else queues[key][0]["score"],
            -order[queues[key][0]["memory_id"]],
        ))
        event = queues[source].popleft()
        selected_by_source.setdefault(source, deque()).append(event)
        selected_ids.add(event["memory_id"])
        if not queues[source]:
            del queues[source]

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
            channel_count = event.get("source_summary", {}).get("channel_count", 1)
            if channel_count > 1:
                coverage = "、".join(
                    f"{source_display_label(platform)}（{len(channels)} 个频道）"
                    for platform, channels in source_channels(event.get("sources", []), use_channel_names=True).items()
                )
                parts.extend([f"> 跨源整合：{coverage or f'{channel_count} 个来源'}", ""])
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
    existing = dict.fromkeys(row["event_id"] for row in links)
    items = db.event_items(list(existing), full=True)

    blacklisted = db.blacklisted_channels()
    assigned: set[str] = set()
    for event_id in existing:
        # Stable sort keeps the timestamp and memory ID order from event_items within each tier.
        if members := sorted(items.get(event_id, []), key=lambda item: item["highlighted"], reverse=True):
            assigned.update(item["memory_id"] for item in members)
            if evidence := [item for item in members if (item["source"], item["channel_id"]) not in blacklisted]:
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
    updated_ids = []
    for (evidence, members, event_id), result in zip(recent, results, strict=True):
        revisions = _shortcut_analysis_versions(evidence)
        meta = {"shortcut_url_analysis": revisions} if revisions else None
        with db.transaction():
            target_id = event_id
            if event_id is None:
                # add_event can return a merge survivor whose analysis was not updated.
                target_id = stable_id("event", *sorted({item["memory_id"] for item in members}))
                event_id = db.add_event(result.title, result.summary, result.score, members,
                                        key_points=result.key_points, meta=meta)
            else:
                db.update_event(event_id, result.title, result.summary, result.score, members,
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
                     excluded_sources: list[str]) -> list[dict]:
    return db.rows(f"""
        WITH channel_ranked AS (
            SELECT r.*, row_number() OVER (
                PARTITION BY r.source,r.channel_id ORDER BY r.highlighted DESC,r.timestamp DESC,r.memory_id
            ) AS channel_rank
            FROM raw_items r WHERE r.status='active' AND r.timestamp BETWEEN ? AND ?
            AND (? OR ({UNREVIEWED})) AND {UNBLOCKED}
            AND r.source NOT IN (SELECT value FROM json_each(?))
        ), ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY source ORDER BY channel_rank,highlighted DESC,timestamp DESC,memory_id
            ) AS source_rank FROM channel_ranked
        )
        SELECT * FROM (
            SELECT * FROM ranked WHERE source_rank<=15
            ORDER BY source_rank,highlighted DESC,timestamp DESC,memory_id LIMIT 90
        ) ORDER BY highlighted DESC,timestamp DESC,memory_id
        """, (cutoff, until, reanalyze_recent, json.dumps(excluded_sources)))


def _full_pending(db: Database, cutoff: str, until: str, sources: list[str], *, retry_ids: str = "[]") -> list[dict]:
    return db.rows(f"""
        SELECT r.* FROM raw_items r WHERE r.status='active' AND r.timestamp<=?
        AND (r.timestamp>=? OR r.memory_id IN (SELECT value FROM json_each(?)))
        AND r.source IN (SELECT value FROM json_each(?)) AND {UNREVIEWED} AND {UNBLOCKED}
        ORDER BY r.timestamp DESC,r.memory_id
        """, (until, cutoff, retry_ids, json.dumps(sources)))


def _remember_chat_retries(db: Database, item_ids: Iterable[str], counts: dict[str, int]) -> None:
    queued = list(dict.fromkeys(item_ids))
    with db.connect() as conn:
        conn.executemany("""
            INSERT INTO job_state(name,value) VALUES (?,?)
            ON CONFLICT(name) DO UPDATE SET value=excluded.value
            """, ((CHAT_RETRY_STATE, json.dumps(queued)), (CHAT_RETRY_COUNTS, json.dumps(
                {item_id: counts[item_id] for item_id in queued if item_id in counts},
            ))))


def _pending_chat_retries(db: Database, cutoff: str, moment: datetime, sources: list[str],
                          highlighted_ids: set[str], max_retries: int) -> tuple[list[dict], list[str], dict[str, int]]:
    previous = {row["name"]: row["value"] for row in db.rows(
        "SELECT name,value FROM job_state WHERE name IN (?,?)", (CHAT_RETRY_STATE, CHAT_RETRY_COUNTS),
    )}
    queued = dict.fromkeys(item_id for item_id in json_value(previous.get(CHAT_RETRY_STATE), [])
                           if isinstance(item_id, str) and item_id)
    counts = {item_id: count for item_id, count in json_value(previous.get(CHAT_RETRY_COUNTS), {}).items()
              if item_id in queued and type(count) is int and count > 0}
    retry_ids = json.dumps(list(queued))
    parked = {row["memory_id"] for row in db.rows("""
        SELECT memory_id FROM raw_items WHERE memory_id IN (SELECT value FROM json_each(?))
        AND source NOT IN (SELECT value FROM json_each(?))
        """, (retry_ids, json.dumps(sources)))} if queued else set()
    parked_ids = [item_id for item_id in queued if item_id in parked]

    pending, expired_ids = [], []
    oldest = moment - timedelta(hours=72)
    for row in _full_pending(db, cutoff, moment.isoformat(timespec="seconds"), sources, retry_ids=retry_ids):
        item_id = row["memory_id"]
        if item_id in highlighted_ids:
            continue
        stamp = parse_utc(row["timestamp"])
        if item_id in queued and ((stamp is not None and stamp < oldest) or counts.get(item_id, 0) > max_retries):
            expired_ids.append(item_id)
            log.warning("Chat Map retry expired for item %s (%d failed rounds, timestamp %s)",
                        item_id, counts.get(item_id, 0), row["timestamp"])
        elif row["source"] != "tg_group" or row["timestamp"] >= cutoff or item_id in counts:
            # Keep Telegram's normal window for rows that were never attempted.
            pending.append(row)

    if pending or previous:
        with db.transaction():
            db.mark_reviewed(expired_ids, "filtered")
            _remember_chat_retries(db, chain(parked_ids, (row["memory_id"] for row in pending)), counts)
    return pending, parked_ids, counts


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


@dataclass(frozen=True)
class _MPUpgrade:
    event_id: str
    evidence: list[dict]
    new_ids: list[str]


def _prepare_wechat_mp(db: Database, pending: list[dict], since: str) -> tuple[list[list[dict]], list[_MPUpgrade]]:
    if not pending:
        return [], []
    history = db.rows("""
        SELECT e.memory_id AS event_id,r.* FROM events e
        JOIN event_items ei ON ei.event_id=e.memory_id JOIN raw_items r ON r.memory_id=ei.item_id
        WHERE e.status='active' AND e.created_at>=? AND r.status='active' AND r.source='wechat_mp'
        ORDER BY length(r.content) DESC,e.created_at DESC,e.memory_id,r.memory_id
        """, (since,))
    existing_by_key: dict[str, dict[str, None]] = {}
    existing_by_title: dict[str, set[str]] = {}
    existing_rows: dict[str, list[dict]] = {}
    existing_keys: dict[str, set[str]] = {}
    for row in history:
        event_id = row.pop("event_id")
        existing_rows.setdefault(event_id, []).append(row)
        if key := wechat_mp_article_key(row.get("url")):
            existing_by_key.setdefault(key, {})[event_id] = None
            existing_keys.setdefault(event_id, set()).add(key)
        if title := normalized_title(row):
            existing_by_title.setdefault(title, set()).add(event_id)

    new_groups = []
    matched: dict[str, list[dict]] = {}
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
            matched.setdefault(event_id, []).extend(group)

    pending_upgrades: list[tuple[str, list[dict], list[dict], list[str]]] = []
    for event_id, new_rows in matched.items():
        old_rows = existing_rows[event_id]
        new_ids = [row["memory_id"] for row in new_rows]
        if len(old_rows[0]["content"]) < 400 and max(len(row["content"]) for row in new_rows) >= 800:
            pending_upgrades.append((event_id, new_rows, old_rows, new_ids))
        else:
            with db.transaction():
                db.link_event_items(event_id, new_ids)
                db.mark_reviewed(new_ids, "deduped")
    upgrades = []
    if pending_upgrades:
        full_items = db.event_items([event_id for event_id, *_ in pending_upgrades], full=True)
        blacklisted = db.blacklisted_channels()
        for event_id, new_rows, old_rows, new_ids in pending_upgrades:
            combined = list(new_rows)
            seen_ids = set(new_ids)
            for row in full_items.get(event_id, old_rows):
                if row["memory_id"] not in seen_ids and (row["source"], row["channel_id"]) not in blacklisted:
                    seen_ids.add(row["memory_id"])
                    combined.append(row)
            upgrades.append(_MPUpgrade(event_id, _longest_first(combined), new_ids))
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
    sampled = _sampled_pending(db, cutoff, until, reanalyze_recent, excluded)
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
    mapped = None
    if chat_sources:
        try:
            max_retries = max(0, settings.integer("CHAT_MAP_MAX_RETRIES", 3))
        except ValueError:
            max_retries = 3
        chat_pending, parked_ids, retry_counts = _pending_chat_retries(
            db, cutoff, moment, chat_sources, highlighted_ids, max_retries,
        )
        if chat_pending:
            batches = build_map_batches(chat_pending, settings, channel_tiers=db.channel_tier_map(chat_sources))
            mapped = map_chat_batches(analyzer, batches, reference)
    chat_vision = select_vision_rows(chat_pending, mapped.topics) if mapped else []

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
        # Commit the new links with the upgraded summary so an interrupted analysis stays retryable.
        with db.transaction():
            db.update_event(upgrade.event_id, result.title, result.summary, result.score, upgrade.evidence,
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
    event_item_ids = set()
    title_occurrences: Counter[tuple[tuple[str, ...], str]] = Counter()
    with db.transaction():
        for event in events:
            result = event.analysis
            members = [chat_by_id[item_id] for item_id in event.item_ids]
            signature = tuple(sorted(event.item_ids)), result.title.casefold()
            title_occurrences[signature] += 1
            event_key = stable_id("chat-topic", signature[1], str(title_occurrences[signature]))
            perspectives = [
                {
                    **entry,
                    "url": next(
                        (chat_by_id[item_id].get("url") for item_id in entry["item_ids"]
                         if item_id in chat_by_id and chat_by_id[item_id].get("url")),
                        None,
                    ),
                }
                for entry in event.perspectives
            ]
            meta = {"consolidation": {"base_score": result.score, "perspectives": perspectives}} if perspectives else None
            event_id = db.add_event(result.title, result.summary, result.score, members,
                                    key_points=result.key_points, event_key=event_key, meta=meta)
            update_entities(db, result.entities, result.summary, event_id=event_id)
            event_item_ids.update(event.item_ids)
        db.mark_reviewed(event_item_ids, "event")
        db.mark_reviewed(mapped.reviewed_ids - event_item_ids, "filtered")
        exhausted = set()
        for item_id in mapped.failed_ids:
            failures = retry_counts.get(item_id, 0) + 1
            retry_counts[item_id] = failures
            if failures > max_retries:
                exhausted.add(item_id)
                log.warning("Chat Map retry limit reached for item %s after %d failed rounds", item_id, failures)
        db.mark_reviewed(exhausted, "filtered")
        _remember_chat_retries(db, chain(parked_ids, (item_id for item_id in chat_by_id
                                                    if item_id not in mapped.reviewed_ids and item_id not in exhausted)),
                               retry_counts)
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


def _refresh_report_analysis(db: Database, reports: list[dict]) -> None:
    report_ids = json.dumps([event["memory_id"] for event in reports])
    report_meta = {row["memory_id"]: json_value(row["meta_json"], {}) for row in db.rows("""
        SELECT memory_id,meta_json FROM events WHERE memory_id IN (SELECT value FROM json_each(?))
        """, (report_ids,))}
    for event in reports:
        if (meta := report_meta.get(event["memory_id"])) is not None:
            event.update(meta=meta, **_report_analysis_fields(meta))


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
    candidates = db.rows("""
        WITH candidates AS (
            SELECT e.*, coalesce(
                nullif(json_extract(CASE WHEN json_valid(e.sources) THEN e.sources ELSE '[]' END, '$[0].source'), ''),
                (SELECT r.source FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
                 WHERE ei.event_id=e.memory_id AND r.status='active' ORDER BY r.timestamp DESC,r.memory_id LIMIT 1),
                ''
            ) AS primary_source,
            EXISTS (
                SELECT 1 FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
                WHERE ei.event_id=e.memory_id AND r.status='active' AND r.highlighted=1
            ) AS is_highlighted
            FROM events e WHERE e.status='active' AND (
                (e.created_at BETWEEN ? AND ? AND (? OR NOT EXISTS (
                    SELECT 1 FROM report_events re WHERE re.event_id=e.memory_id AND re.report_id != ?
                ))) OR e.memory_id IN (SELECT value FROM json_each(?))
            ) AND coalesce(
                json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.category'),
                ''
            ) != 'A'
        ), ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY primary_source ORDER BY is_highlighted DESC,score DESC,created_at DESC,memory_id
            ) AS source_rank FROM candidates
        )
        SELECT * FROM ranked WHERE is_highlighted=1 OR primary_source IN ('qq_group','wechat_group','tg_group')
          OR source_rank<=CASE
            WHEN primary_source IN ('wechat_mp','email') THEN 15 ELSE 12 END
        ORDER BY is_highlighted DESC,score DESC,created_at DESC,memory_id
        """, (cutoff, until, reanalyze_recent, report_id, updated_json))
    items = db.event_items([event["memory_id"] for event in candidates], full=False)
    channel_tiers = db.channel_tier_map()
    hydrated = [hydrate_report_event(event, items.get(event["memory_id"], []), channel_tiers=channel_tiers)
                for event in candidates]
    reports = _select_report_events(hydrated, settings, channel_tiers)
    try:
        ensure_source_profiles(db, (
            source for event in chain(window_events, reports) for source in json_value(event.get("sources"), [])
            if isinstance(source, dict)
        ))
    except Exception as error:
        log.warning("Digest source profile refresh deferred (%s)", type(error).__name__)
    if settings.flag("TOPIC_LINK_ENABLED", True) and not reanalyze_recent:
        try:
            updated_window_events = db.rows(window_query, window)
            link_events_to_topics(settings, db, notes, analyzer, updated_window_events, reference,
                                  vector_store=vectors, moment=moment_utc)
        except Exception as error:
            log.warning("Digest topic linking deferred (%s)", type(error).__name__)
        if reports:
            # Earlier links may have persisted even if a later link failed.
            _refresh_report_analysis(db, reports)
    if settings.flag("ACTIVE_SEARCH_ENABLED", True) and not reanalyze_recent and reports:
        try:
            probe_digest_events(settings, db, notes, analyzer, reports, constitution=reference)
        except Exception as error:
            log.warning("Digest active search deferred (%s)", type(error).__name__)
        try:
            _refresh_report_analysis(db, reports)
        except Exception as error:
            log.warning("Digest probe metadata refresh deferred (%s)", type(error).__name__)

    email_action_rows = db.rows("""
        SELECT e.* FROM events e WHERE e.status='active' AND (
            e.created_at BETWEEN ? AND ? OR e.memory_id IN (SELECT value FROM json_each(?))
        ) AND json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.category') = 'A'
        ORDER BY
            CASE json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.urgency')
                WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 ELSE 2 END ASC,
            coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.action_required'), 0) DESC,
            e.score DESC, e.created_at DESC, e.memory_id
        """, window)
    new_email_actions = len(email_action_rows)

    grouped_events = group_report_events(reports)
    overview = analyzer.summarize_report(grouped_events, reference)
    if chat_note:
        overview["chat_digest_note"] = chat_note
    if email_note:
        overview["email_digest_note"] = email_note
    contents = {"headline": headline, "llm_enabled": bool(settings.get("MAGPIE_API_KEY")),
                "overview": overview, "events": reports}
    exists = bool(db.rows("SELECT 1 FROM reports WHERE memory_id=?", (report_id,)))
    stamp = now()
    with db.connect() as conn:
        conn.execute("""
            INSERT INTO reports VALUES (?,?,?,?,?) ON CONFLICT(day,edition) DO UPDATE SET
            created_at=excluded.created_at,content=excluded.content
            """, (report_id, date, edition, stamp, json.dumps(contents, ensure_ascii=False)))
        conn.execute("DELETE FROM report_events WHERE report_id=?", (report_id,))
        conn.executemany("INSERT INTO report_events VALUES (?,?,?)",
                         ((report_id, event["memory_id"], stamp) for event in reports))
    atomic_text(settings.data / "reports" / f"{date}_{edition}.md",
                _report_markdown(date, headline, overview, grouped_events))
    if email_action_rows:
        action_items = db.event_items([event["memory_id"] for event in email_action_rows], full=False)
        hydrated_actions = [hydrate_report_event(event, action_items.get(event["memory_id"], []))
                            for event in email_action_rows]
        atomic_text(settings.data / "reports" / f"{date}_{edition}_email_actions.md",
                    _email_actions_markdown(date, headline, hydrated_actions))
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
