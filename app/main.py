from __future__ import annotations

import json
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from itertools import chain
from pathlib import Path
from threading import Lock
from typing import Literal
from weakref import WeakValueDictionary

import logging

from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, ValidationError, field_validator
from starlette.middleware.gzip import GZipMiddleware

from . import media_cache
from .config import Settings
from .db import (Database, _norm_channel_name, _norm_tier_id, blocked_channel_matcher, collect_attribution_item_ids,
                  deep_merge_meta, event_corroboration, event_sources, filter_blocked_attribution, filter_blocked_probe,
                  has_attributable_survival, now, parse_utc, stable_id)
from .jobs import collect, digest
from .jobs.digest import all_attribution_blocked, group_report_events, hydrate_report_event
from .memory.markdown_store import MarkdownStore, MemoryNote, MemoryNoteTooLarge, split_topic_manual, topic_manual_markdown
from .memory.reflect import constitution, replace_constitution
from .memory.retriever import MemoryRetriever
from .pipeline.analyze import Analyzer, local_report_overview
from .pipeline.consolidate import extract_consolidation_blocks, prune_blocked_consolidation
from .pipeline.ingest import MAX_BODY, ingest, parse_items
from .pipeline.ocr import OCRUnavailable
from .pipeline.sanitize import json_value, normalize_video_extra, source_display_label
from .pipeline.shortcut_ingest import ingest_shortcut, parse_shortcut_payload
from .pipeline.shortcut_url import enrich_shortcut_url
from .push.fallback_alert import overdue_sources
from .push.webpush import notify, validate_subscription
from .schemas import (CHANNEL_TIER_SOURCES, OFFLINE_SYNC_CHANNEL_ID, WECHAT_MP_ACTIVE_FEED_ID,
                      ChannelTierSource, FeedbackInput, Source, is_offline_channel_watermark)
from .search.probe import probe_event
from .security import (SESSION_SECONDS, SIGNED_COOKIE, MediaRejected, _matches, identity, require_ingest,
                       require_pwa, session_value)
from .vector_store import VectorStore

WEB = Path(__file__).parent / "web"
_log = logging.getLogger(__name__)


def _index_shortcut_vectors(settings: Settings, db: Database) -> None:
    if not settings.flag("MEMORY_VECTOR_ENABLED", True):
        return
    try:
        vectors = VectorStore(settings)
        vectors.ensure()
        vectors.index_new_items(db)
    except Exception as error:
        _log.warning("Shortcut vector indexing deferred (%s)", type(error).__name__)


def _enrich_and_index_shortcut(settings: Settings, db: Database, item_id: str) -> None:
    try:
        state = enrich_shortcut_url(settings, db, item_id)
    except Exception as error:
        _log.warning("Shortcut enrichment deferred (%s)", type(error).__name__)
        return
    if state and state["status"] != "pending":
        _index_shortcut_vectors(settings, db)


class Login(BaseModel):
    token: str = Field(min_length=1, max_length=512)


class ConstitutionEdit(BaseModel):
    text: str = Field(max_length=40_000)


class MarkdownEdit(BaseModel):
    text: str = Field(max_length=160_000)
    manual_only: bool = False


class TopicPinInput(BaseModel):
    pinned: bool


class EmailActionResolveInput(BaseModel):
    resolved: bool = True


class UndercurrentFeedbackInput(BaseModel):
    vote: Literal[-1, 1]
    note: str = Field(default="", max_length=500)


class UndercurrentGuidanceEdit(BaseModel):
    text: str = Field(default="", max_length=2000)


class ChannelBlacklistInput(BaseModel):
    source: Source
    channel_id: str = Field(min_length=1, max_length=250)
    channel_name: str = Field(default="", max_length=250)
    reason: str = Field(default="", max_length=500)

    @field_validator("channel_id")
    @classmethod
    def require_non_blank_channel_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("channel_id must not be blank")
        return cleaned


class ChannelTierInput(BaseModel):
    source: ChannelTierSource
    channel_id: str = Field(min_length=1, max_length=250)
    channel_name: str = Field(default="", max_length=250)
    tier: Literal["high", "normal"]


def _report_overview(
    value: object,
    events: list[dict],
    *,
    recompute: bool = False,
    dropped_sources: set[str] | None = None,
) -> dict:
    saved = json_value(value, {})
    overview = local_report_overview(group_report_events(events))
    if recompute:
        blocked_srcs = dropped_sources or set()
        if isinstance(note := saved.get("chat_digest_note"), str) and note.strip() and not (
            blocked_srcs & {"tg_group", "qq_group", "wechat_group"}
        ):
            overview["chat_digest_note"] = note
        if isinstance(email_note := saved.get("email_digest_note"), str) and email_note.strip() and "email" not in blocked_srcs:
            overview["email_digest_note"] = email_note
        return overview
    highlights = [text for text in json_value(saved.get("highlights"), []) if isinstance(text, str) and text.strip()]
    if highlights:
        overview["highlights"] = highlights
    if isinstance(note := saved.get("chat_digest_note"), str) and note.strip():
        overview["chat_digest_note"] = note
    if isinstance(email_note := saved.get("email_digest_note"), str) and email_note.strip():
        overview["email_digest_note"] = email_note
    saved_sources = {entry["source"]: entry for entry in json_value(saved.get("by_source"), [])
                     if isinstance(entry, dict) and isinstance(entry.get("source"), str)}
    for source in overview["by_source"]:
        entry = saved_sources.get(source["source"], {})
        summary = entry.get("summary")
        if isinstance(summary, str) and summary.strip():
            source["summary"] = summary
        titles = [title for title in json_value(entry.get("top_titles"), []) if isinstance(title, str) and title.strip()]
        if titles:
            source["top_titles"] = titles
    return overview


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.load()
    db = Database(settings.data / "radar.db")
    notes = MarkdownStore(settings.memory, db)
    # Requests hold a reference while waiting or running, so idle event locks can be released.
    probe_locks: WeakValueDictionary[str, Lock] = WeakValueDictionary()
    probe_locks_guard = Lock()

    @asynccontextmanager
    async def ready(_app: FastAPI):
        db.initialize()
        yield

    app = FastAPI(title="信息雷达", version="0.1.0", lifespan=ready, docs_url=None,
                  redoc_url=None, openapi_url=None)
    tailnet_auth = settings.flag("PWA_TAILSCALE_AUTH")

    app.add_middleware(GZipMiddleware, minimum_size=500, compresslevel=5)

    @app.middleware("http")
    async def response_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; base-uri 'self'; frame-ancestors 'none'; form-action 'self'"
        )
        if request.url.path.startswith("/api/"):
            response.headers.setdefault("Cache-Control", "no-store")
            if tailnet_auth:
                response.headers["X-Radar-Auth"] = "tailnet"
        return response

    def user(request: Request) -> str:
        return require_pwa(request, settings)

    def action_user(request: Request) -> str:
        return require_pwa(request, settings, action_header="X-Radar-Request")

    @app.get("/health")
    def health():
        db.rows("SELECT 1 AS ready")
        return {"status": "ok"}

    @app.post("/api/auth/login")
    def login(body: Login, request: Request, response: Response):
        actor = identity(request, settings)
        token = settings.get("PWA_ACCESS_TOKEN")
        if not _matches(body.token, token):
            raise HTTPException(401, "Invalid access token")
        response.set_cookie(SIGNED_COOKIE, session_value(actor, token), secure=True,
                            httponly=True, samesite="strict", max_age=SESSION_SECONDS)
        return {"ok": True}

    @app.post("/api/auth/logout")
    def logout(response: Response, _actor=Depends(user)):
        response.delete_cookie(SIGNED_COOKIE, secure=True, httponly=True, samesite="strict")
        return {"ok": True}

    @app.post("/api/collect/refresh")
    async def collect_refresh(_actor=Depends(user)):
        collected = await run_in_threadpool(collect.run, settings, allow_vision=True)
        if collected.get("busy"):
            return collected
        return await run_in_threadpool(digest.run, settings, reanalyze_recent=True)

    @app.post("/api/ingest")
    async def upload(request: Request):
        require_ingest(request, settings)
        body = bytearray()
        async for piece in request.stream():
            if len(body) + len(piece) > MAX_BODY:
                raise HTTPException(413, "Ingest request exceeds size limit")
            body.extend(piece)
        try:
            items = await run_in_threadpool(parse_items, bytes(body))
            blocked = await run_in_threadpool(db.blacklisted_channels)
            ignored = sum(1 for item in items if (item.source, item.channel_id) in blocked)
            ids = await run_in_threadpool(ingest, items, settings, db, allow_vision=True, strict_media=True)
        except (UnicodeError, ValidationError, ValueError) as error:
            detail = str(error) if isinstance(error, MediaRejected) else "Invalid ingest data"
            raise HTTPException(422, detail) from error
        except OCRUnavailable as error:
            raise HTTPException(503, "OCR backend unavailable") from error
        return {"accepted": len(ids), "duplicates": max(0, len(items) - ignored - len(ids)),
                "ignored": ignored, "ids": ids}

    @app.post("/api/ingest/shortcut")
    async def upload_shortcut(request: Request, background_tasks: BackgroundTasks):
        require_ingest(request, settings)
        body = bytearray()
        async for piece in request.stream():
            if len(body) + len(piece) > MAX_BODY:
                raise HTTPException(413, "Ingest request exceeds size limit")
            body.extend(piece)
        try:
            parsed = await parse_shortcut_payload(request.headers, bytes(body))
            result = await run_in_threadpool(ingest_shortcut, parsed, settings, db)
        except (UnicodeError, ValidationError, ValueError) as error:
            detail = str(error) if isinstance(error, MediaRejected) else (str(error) or "Invalid shortcut data")
            raise HTTPException(422, detail) from error
        except OCRUnavailable as error:
            raise HTTPException(503, "OCR backend unavailable") from error
        if result["accepted"] > 0:
            if result["url"]:
                background_tasks.add_task(_enrich_and_index_shortcut, settings, db, result["ids"][0])
            elif settings.flag("MEMORY_VECTOR_ENABLED", True):
                background_tasks.add_task(_index_shortcut_vectors, settings, db)
        return result

    def _format_report_stub(row: dict) -> dict:
        raw_content = json_value(row["content"], {})
        raw_events = [
            event for event in json_value(raw_content.get("events"), [])
            if isinstance(event, dict) and isinstance(event.get("memory_id"), str)
        ]
        llm_enabled = raw_content.get("llm_enabled")
        headline = raw_content.get("headline")
        return {
            **row,
            "summary_only": True,
            "event_count": len(raw_events),
            "content": {
                "headline": headline if isinstance(headline, str) and headline.strip()
                else ("早报" if row["edition"] == "am" else "晚报"),
                "llm_enabled": llm_enabled if isinstance(llm_enabled, bool) else bool(settings.get("MAGPIE_API_KEY")),
                "overview": {},
                "events": [],
            },
        }

    def format_reports(rows: list[dict], actor: str, *, full_limit: int | None = None) -> list[dict]:
        full_rows = rows if full_limit is None else rows[:full_limit]
        stub_rows = [] if full_limit is None else rows[full_limit:]
        reports = [{**row, "content": json_value(row["content"], {})} for row in full_rows]
        ids = set()
        for report in reports:
            content = report["content"]
            content["events"] = [event for event in json_value(content.get("events"), [])
                                 if isinstance(event, dict) and isinstance(event.get("memory_id"), str)]
            ids.update(event["memory_id"] for event in content["events"])

        saved = {}
        if ids:
            marks = ",".join("?" for _ in ids)
            events = db.rows(f"""
                SELECT e.*, f.vote, f.note FROM events e
                LEFT JOIN feedbacks f ON f.event_id=e.memory_id AND f.actor=? AND f.status='active'
                WHERE e.memory_id IN ({marks})
                """, (actor, *ids))
            saved = {event["memory_id"]: event for event in events}
        items = db.event_items(list(ids), full=False)
        all_item_ids_set: set[str] = set()
        for report in reports:
            for event in report["content"]["events"]:
                eid = event["memory_id"]
                stored = saved.get(eid, {})
                stored_meta = json_value(stored.get("meta_json"), {})
                snap_meta = deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {}))
                combined_meta = deep_merge_meta(snap_meta, stored_meta)
                all_item_ids_set.update(collect_attribution_item_ids(
                    items.get(eid, ()),
                    [
                        *json_value(stored.get("sources"), []),
                        *json_value(event.get("sources"), []),
                        *json_value(combined_meta.get("source_deduped_items"), []),
                    ],
                    extract_consolidation_blocks(combined_meta)["perspectives"],
                ))
        all_item_ids = sorted(all_item_ids_set)
        deduped_item_ids = {
            row["item_id"]
            for row in db.rows(
                "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
                (json.dumps(all_item_ids),),
            )
        } if all_item_ids else set()
        channel_tiers = db.channel_tier_map() if ids else {}
        blocked_channels = blocked_channel_matcher(db.list_blacklisted_channels()) if ids else None

        for report in reports:
            content = report["content"]
            hydrated = []
            dropped_any = False
            stripped_any = False
            dropped_sources: set[str] = set()
            for event in content["events"]:
                event_id = event["memory_id"]
                stored = saved.get(event_id, {})
                snapshot_fields = {key: value for key, value in event.items() if value is not None and value != ""}
                snapshot_meta = deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {}))
                raw_snap_meta = dict(snapshot_meta)
                stored_meta = json_value(stored.get("meta_json"), {})
                event_items = items.get(event_id, [])
                stored_sources = json_value(stored.get("sources"), [])
                stored_has_attr = bool(
                    stored_sources
                    or event_items
                    or extract_consolidation_blocks(stored_meta)["perspectives"]
                    or json_value(stored_meta.get("chat_channels"), [])
                )
                if stored:
                    if blocked_channels is not None and (
                        event.get("source") or event.get("channel_id") or event.get("channel_name")
                    ):
                        snap_top_blocked = blocked_channels(event)
                        if not snap_top_blocked and stored_has_attr:
                            eligible_stored, eligible_ev_items, _, _, _ = filter_blocked_attribution(
                                stored_sources, event_items, (), blocked_channels,
                            )
                            snap_src = str(event.get("source") or "")
                            snap_cid = str(event.get("channel_id") or "").strip()
                            snap_cname = _norm_channel_name(event.get("channel_name"))
                            matches_live = any(
                                str(e.get("source") or "") == snap_src and (
                                    str(e.get("channel_id") or "").strip() == snap_cid
                                    if snap_cid
                                    else (not snap_cname or _norm_channel_name(e.get("channel_name")) == snap_cname)
                                )
                                for e in chain(eligible_stored, eligible_ev_items)
                            )
                            snap_top_blocked = not matches_live
                        if snap_top_blocked:
                            snapshot_fields.pop("images", None)
                    for key in ("story_link", "consolidation", "probe", "chat_channels"):
                        snapshot_meta.pop(key, None)
                    # Recompute attribution from the live sources and linked items.
                    for key in (
                        *digest.SOURCE_FIELDS, "source_label", "primary_url", "url",
                        "video_meta", "up_mid", "up_name", "discovery_bucket", "discovery_reason", "recommendation_reason",
                        "source_summary", "corroboration_bonus", "merged_count", "platform_count",
                        "distinct_channels", "sources_count", "extra_channels",
                        "chat_channels", "channel_tier", "tg_broadcast_only",
                    ):
                        snapshot_fields.pop(key, None)
                fields = {**stored, **snapshot_fields}
                meta = deep_merge_meta(snapshot_meta, stored_meta)
                fields.update(
                    sources=stored_sources if stored else event.get("sources"),
                    key_points=json_value(event.get("key_points"), []) or stored.get("key_points"),
                    created_at=fields.get("created_at") or report["created_at"],
                    vote=stored.get("vote"),
                    note=stored.get("note"),
                    meta_json=stored.get("meta_json"),
                    meta=meta,
                )
                if all_attribution_blocked(fields, event_items, blocked_channels, meta=meta) or (
                    stored and not stored_has_attr and all_attribution_blocked(
                        event, [], blocked_channels,
                        meta=deep_merge_meta(json_value(event.get("meta_json"), {}), json_value(event.get("meta"), {})),
                    )
                ):
                    dropped_any = True
                    for entry in chain(
                        (fields, event),
                        json_value(fields.get("sources"), []),
                        json_value(event.get("sources"), []),
                        event_items,
                        extract_consolidation_blocks(meta)["perspectives"],
                        json_value(fields.get("chat_channels"), []),
                        json_value(meta.get("chat_channels"), []),
                    ):
                        if isinstance(entry, dict) and isinstance(s := entry.get("source"), str) and s:
                            dropped_sources.add(s)
                    continue
                if blocked_channels is not None:
                    f_sources = json_value(fields.get("sources"), [])
                    _, _, _, _, card_blk = filter_blocked_attribution(
                        event_sources(f_sources, event_items),
                        event_items,
                        extract_consolidation_blocks(meta)["perspectives"],
                        blocked_channels,
                        chat_channels=[
                            e for e in (*json_value(fields.get("chat_channels"), []), *json_value(meta.get("chat_channels"), []))
                            if isinstance(e, dict)
                        ],
                        saved_sources=f_sources,
                    )
                    snap_sources = json_value(event.get("sources"), [])
                    snap_chats = [
                        e for e in (*json_value(event.get("chat_channels"), []), *json_value(raw_snap_meta.get("chat_channels"), []))
                        if isinstance(e, dict)
                    ]
                    snap_former = [
                        e for e in json_value(raw_snap_meta.get("source_former_names"), [])
                        if isinstance(e, dict)
                    ]
                    _, _, _, _, snap_blk = filter_blocked_attribution(
                        snap_sources,
                        [],
                        extract_consolidation_blocks(raw_snap_meta)["perspectives"],
                        blocked_channels,
                        chat_channels=snap_chats,
                        saved_sources=[*snap_sources, *snap_former],
                    )
                    if card_blk or blocked_channels(event) or snap_blk:
                        stripped_any = True
                        if stored and stored.get("status") == "active":
                            fields["title"] = stored["title"]
                            fields["summary"] = stored["summary"]
                            fields["key_points"] = json_value(stored.get("key_points"), [])
                            fields["score"] = stored["score"]
                        card_dropped_sources: set[str] = set()
                        for entry in chain(card_blk, snap_blk, (event,) if blocked_channels(event) else ()):
                            if isinstance(entry, dict) and isinstance(s := entry.get("source"), str) and s:
                                card_dropped_sources.add(s)
                        dropped_sources.update(card_dropped_sources)
                        if not event_items:
                            fields.pop("images", None)
                            if "manual" in card_dropped_sources:
                                fields.pop("user_note", None)
                                fields.pop("shared_app", None)
                if isinstance(fields["meta"].get("story_link"), dict) and fields["meta"]["story_link"].get("related_event_ids"):
                    fields["meta"] = {**fields["meta"], "story_link": db.sanitize_story_link(fields["meta"]["story_link"])}
                if isinstance(fields.get("story_link"), dict) and fields["story_link"].get("related_event_ids"):
                    fields["story_link"] = db.sanitize_story_link(fields["story_link"])
                ev_probe = fields["meta"].get("probe")
                card = hydrate_report_event(
                    fields, event_items, has_full_content=stored.get("status") == "active",
                    channel_tiers=channel_tiers, blocked_channels=blocked_channels,
                    deduped_item_ids=deduped_item_ids,
                    extra_blocked_probe_urls=db.blocked_raw_probe_urls(ev_probe) if isinstance(ev_probe, dict) else (),
                )
                if stored and json_value(stored_meta.get("consolidation"), {}):
                    # Keep snapshot extensions and use live values for recomputed coverage.
                    card["source_summary"] = {**json_value(event.get("source_summary"), {}), **card["source_summary"]}
                hydrated.append(card)
            llm_enabled = content.get("llm_enabled")
            headline = content.get("headline")
            report["content"] = {
                "headline": headline if isinstance(headline, str) and headline.strip()
                else ("早报" if report["edition"] == "am" else "晚报"),
                "llm_enabled": llm_enabled if isinstance(llm_enabled, bool) else bool(settings.get("MAGPIE_API_KEY")),
                "overview": _report_overview(
                    content.get("overview"), hydrated, recompute=dropped_any or stripped_any, dropped_sources=dropped_sources,
                ),
                "events": hydrated,
            }
        return reports + [_format_report_stub(row) for row in stub_rows]

    @app.get("/api/reports/latest")
    def latest(full_limit: int | None = Query(default=None, ge=1, le=8), actor=Depends(user)):
        return format_reports(
            db.rows("SELECT * FROM reports ORDER BY created_at DESC LIMIT 8"),
            actor,
            full_limit=full_limit,
        )

    @app.get("/api/reports/{report_id}")
    def report(report_id: str, actor=Depends(user)):
        rows = db.rows("SELECT * FROM reports WHERE memory_id=?", (report_id,))
        if not rows:
            raise HTTPException(404, "Report does not exist")
        return format_reports(rows, actor)[0]

    def _sanitize_email_action_row(row: dict) -> dict:
        meta = json_value(row.get("meta_json"), {})
        if isinstance(meta.get("story_link"), dict) and meta["story_link"].get("related_event_ids"):
            sanitized = db.sanitize_story_link(meta["story_link"])
            if sanitized != meta["story_link"]:
                return {**row, "meta_json": json.dumps({**meta, "story_link": sanitized}, ensure_ascii=False)}
        return row

    @app.get("/api/email/actions")
    def email_actions(
        include_resolved: bool = False,
        limit: int = Query(default=50, ge=1, le=200),
        actor=Depends(user),
    ):
        blacklist = db.list_blacklisted_channels()
        if not blacklist:
            counts = db.rows("""
                SELECT
                    coalesce(sum(CASE WHEN coalesce(json_extract(
                        CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.email.resolved'
                    ), 0) = 1 THEN 0 ELSE 1 END), 0) AS pending_count,
                    coalesce(sum(CASE WHEN coalesce(json_extract(
                        CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.email.resolved'
                    ), 0) = 1 THEN 1 ELSE 0 END), 0) AS resolved_count
                FROM events
                WHERE status='active'
                  AND json_extract(CASE WHEN json_valid(meta_json) THEN meta_json ELSE '{}' END, '$.email.category') = 'A'
                """)[0]
            rows = db.rows("""
                SELECT e.*, f.vote, f.note FROM events e
                LEFT JOIN feedbacks f ON f.event_id=e.memory_id AND f.actor=? AND f.status='active'
                WHERE e.status='active'
                  AND json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.category') = 'A'
                  AND (? OR coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.resolved'), 0) != 1)
                ORDER BY
                    coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.resolved'), 0) ASC,
                    CASE json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.urgency')
                        WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 ELSE 2 END ASC,
                    coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.action_required'), 0) DESC,
                    e.score DESC, e.created_at DESC, e.memory_id
                LIMIT ?
                """, (actor, include_resolved, limit))
            items_map = db.event_items([row["memory_id"] for row in rows], full=False)
            hydrated = [
                hydrate_report_event(_sanitize_email_action_row(row), items_map.get(row["memory_id"], []))
                for row in rows
            ]
            return {
                "items": hydrated,
                "pending_count": int(counts["pending_count"]),
                "resolved_count": int(counts["resolved_count"]),
            }

        blocked = blocked_channel_matcher(blacklist)
        rows = db.rows("""
            SELECT e.*, f.vote, f.note FROM events e
            LEFT JOIN feedbacks f ON f.event_id=e.memory_id AND f.actor=? AND f.status='active'
            WHERE e.status='active'
              AND json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.category') = 'A'
            ORDER BY
                coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.resolved'), 0) ASC,
                CASE json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.urgency')
                    WHEN 'urgent' THEN 0 WHEN 'high' THEN 1 ELSE 2 END ASC,
                coalesce(json_extract(CASE WHEN json_valid(e.meta_json) THEN e.meta_json ELSE '{}' END, '$.email.action_required'), 0) DESC,
                e.score DESC, e.created_at DESC, e.memory_id
            """, (actor,))
        attr_items: dict[str, list[dict]] = {}
        if rows:
            for item_row in db.rows("""
                SELECT ei.event_id, r.memory_id, r.source, r.channel_id, r.channel_name, r.url, r.timestamp
                FROM event_items ei JOIN raw_items r ON r.memory_id=ei.item_id
                WHERE r.status='active' AND ei.event_id IN (SELECT value FROM json_each(?))
                """, (json.dumps([row["memory_id"] for row in rows]),)):
                attr_items.setdefault(item_row["event_id"], []).append(item_row)
        eligible_rows = [
            row for row in rows
            if not all_attribution_blocked(row, attr_items.get(row["memory_id"], []), blocked)
        ]
        pending_count = sum(
            1 for row in eligible_rows
            if json_value(row.get("meta_json"), {}).get("email", {}).get("resolved") not in (True, 1)
        )
        resolved_count = len(eligible_rows) - pending_count
        visible_rows = (
            eligible_rows if include_resolved
            else [
                row for row in eligible_rows
                if json_value(row.get("meta_json"), {}).get("email", {}).get("resolved") not in (True, 1)
            ]
        )[:limit]
        items_map = db.event_items([row["memory_id"] for row in visible_rows], full=False) if visible_rows else {}
        hydrated = [
            hydrate_report_event(
                _sanitize_email_action_row(row),
                items_map.get(row["memory_id"], []),
                blocked_channels=blocked,
                extra_blocked_probe_urls=(
                    db.blocked_raw_probe_urls(ev_probe)
                    if isinstance(ev_probe := json_value(row.get("meta_json"), {}).get("probe"), dict)
                    else ()
                ),
            )
            for row in visible_rows
        ]
        return {
            "items": hydrated,
            "pending_count": pending_count,
            "resolved_count": resolved_count,
        }

    @app.post("/api/email/actions/{event_id}/resolve")
    def resolve_email_action(event_id: str, body: EmailActionResolveInput, _actor=Depends(user)):
        with db.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT memory_id, meta_json FROM events WHERE memory_id=? AND status='active'",
                (event_id,),
            ).fetchone()
            if row is None:
                raise HTTPException(404, "Email action event does not exist")
            meta = json_value(row["meta_json"], {})
            email_meta = json_value(meta.get("email"), {})
            if email_meta.get("category") != "A":
                raise HTTPException(404, "Email action event does not exist")
            updated = deep_merge_meta(meta, {
                "email": {"resolved": body.resolved, "resolved_at": now() if body.resolved else ""},
            })
            conn.execute(
                "UPDATE events SET meta_json=? WHERE memory_id=?",
                (json.dumps(updated, ensure_ascii=False), event_id),
            )
        return {"ok": True, "event_id": event_id, "resolved": body.resolved}

    @app.get("/api/undercurrent")
    def undercurrent_list(limit: int = Query(default=40, ge=1, le=100), actor=Depends(user)):
        all_findings = db.list_undercurrent_findings(actor, limit=100)
        guidance_text = db.get_undercurrent_guidance()
        drift_rows = db.rows("SELECT value FROM job_state WHERE name='undercurrent.drift_frozen'")
        drift_frozen = bool(drift_rows and drift_rows[0]["value"] == "1")
        return {
            "findings": all_findings[:limit],
            "count": len(all_findings),
            "guidance_text": guidance_text,
            "drift_frozen": drift_frozen,
        }

    @app.get("/api/undercurrent/guidance")
    def read_undercurrent_guidance(_actor=Depends(user)):
        return {"text": db.get_undercurrent_guidance()}

    @app.put("/api/undercurrent/guidance")
    def write_undercurrent_guidance(body: UndercurrentGuidanceEdit, _actor=Depends(user)):
        saved = db.save_undercurrent_guidance(body.text)
        return {"ok": True, "text": saved}

    @app.get("/api/undercurrent/{finding_id}")
    def undercurrent_detail(finding_id: str, actor=Depends(user)):
        detail = db.get_undercurrent_finding_detail(finding_id, actor)
        if detail is None:
            raise HTTPException(404, "Undercurrent finding does not exist")
        return detail

    @app.post("/api/undercurrent/{finding_id}/feedback")
    def undercurrent_feedback(finding_id: str, body: UndercurrentFeedbackInput, actor=Depends(user)):
        saved = db.save_undercurrent_feedback(finding_id, actor, body.vote, body.note)
        if saved is None:
            raise HTTPException(404, "Undercurrent finding does not exist")
        return {"ok": True, **saved}

    @app.get("/api/events")
    def events(actor=Depends(user)):
        blacklist = db.list_blacklisted_channels()
        blocked = blocked_channel_matcher(blacklist)
        result: list[dict] = []
        cursor_ts = ""
        cursor_id = ""
        page_size = 200
        while len(result) < 50:
            rows = db.rows("""
                SELECT e.*,f.vote,f.note FROM events e
                LEFT JOIN feedbacks f ON f.event_id=e.memory_id AND f.actor=? AND f.status='active'
                WHERE e.status='active'
                    AND (? = '' OR e.created_at < ? OR (e.created_at = ? AND e.memory_id < ?))
                ORDER BY e.created_at DESC, e.memory_id DESC LIMIT ?
                """, (actor, cursor_ts, cursor_ts, cursor_ts, cursor_id, page_size))
            if not rows:
                break
            items_by_event = db.event_items([row["memory_id"] for row in rows], full=False)
            deduped_item_ids: set[str] = set()
            if blacklist:
                all_item_ids: list[str] = []
                for row in rows:
                    saved_sources = json_value(row["sources"], [])
                    meta = json_value(row.get("meta_json"), {})
                    raw_persp = extract_consolidation_blocks(meta)["perspectives"]
                    all_item_ids.extend(
                        collect_attribution_item_ids(items_by_event.get(row["memory_id"], []), saved_sources, raw_persp)
                    )
                if all_item_ids:
                    deduped_item_ids = {
                        r["item_id"]
                        for r in db.rows(
                            "SELECT item_id FROM reviewed_items WHERE disposition='deduped' AND item_id IN (SELECT value FROM json_each(?))",
                            (json.dumps(sorted(set(all_item_ids))),),
                        )
                    }
            for row in rows:
                saved_sources = json_value(row["sources"], [])
                items = items_by_event.get(row["memory_id"], [])
                sources = event_sources(saved_sources, items)
                meta = json_value(row.get("meta_json"), {})
                raw_persp = extract_consolidation_blocks(meta)["perspectives"]
                raw_chats = [entry for entry in json_value(meta.get("chat_channels"), []) if isinstance(entry, dict)]
                elig_src, elig_items, elig_persp, elig_chats, blocked_entries = filter_blocked_attribution(
                    sources, items, raw_persp, blocked, chat_channels=raw_chats, saved_sources=saved_sources,
                )
                attr_persp = [e for e in elig_persp if isinstance(e.get("source"), str) and e.get("source")]
                attr_chats = [e for e in elig_chats if isinstance(e.get("source"), str) and e.get("source")]
                if (sources or items or raw_persp or raw_chats) and not has_attributable_survival(
                    elig_src, elig_items, elig_persp, elig_chats,
                ):
                    continue
                updated = dict(row)
                if raw_chats and len(elig_chats) != len(raw_chats):
                    meta = {**meta, "chat_channels": elig_chats}
                if blocked_entries:
                    consolidation_copy = dict(json_value(meta.get("consolidation"), {}))
                    if raw_persp:
                        consolidation_copy["perspectives"] = elig_persp
                    if consolidation_copy:
                        meta = prune_blocked_consolidation(
                            {**meta, "consolidation": consolidation_copy},
                            blocked_entries,
                            [*elig_src, *elig_items, *elig_persp, *elig_chats],
                            deduped_item_ids=deduped_item_ids,
                        )
                if isinstance(meta.get("probe"), dict):
                    filtered_probe = filter_blocked_probe(
                        meta["probe"], blocked, extra_blocked_urls=db.blocked_raw_probe_urls(meta["probe"]),
                    )
                    if filtered_probe != meta["probe"]:
                        meta = {**meta, "probe": filtered_probe}
                if isinstance(meta.get("story_link"), dict) and meta["story_link"].get("related_event_ids"):
                    sanitized_link = db.sanitize_story_link(meta["story_link"])
                    if sanitized_link != meta["story_link"]:
                        meta = {**meta, "story_link": sanitized_link}
                consolidation = json_value(meta.get("consolidation"), {})
                base_score = consolidation.get("base_score") if isinstance(consolidation, dict) else None
                if type(base_score) in (int, float) and 0 <= base_score <= 1:
                    score, patch = event_corroboration([*elig_src, *attr_persp, *attr_chats], base_score)
                    updated["score"] = score
                    meta = {**meta, "consolidation": {**consolidation, **patch}}
                updated["sources"] = elig_src
                updated["meta_json"] = json.dumps(meta, ensure_ascii=False)
                result.append(updated)
                if len(result) == 50:
                    break
            if len(rows) < page_size:
                break
            cursor_ts = rows[-1]["created_at"]
            cursor_id = rows[-1]["memory_id"]
        return result

    def load_event_detail(event_id: str, actor: str) -> dict:
        event = db.get_event_detail(event_id, actor)
        if event is None:
            raise HTTPException(404, "Event does not exist")
        event["probe"] = json_value(event["meta"].get("probe"), {}) or None
        for item in event["items"]:
            item["source_label"] = source_display_label(item["source"])
            if item["source"] == "bilibili":
                item["extra"] = normalize_video_extra(item["extra"], url=item["url"], author=item["author"])
        return event

    @app.get("/api/events/{event_id}")
    def event_detail(event_id: str, actor=Depends(user)):
        return load_event_detail(event_id, actor)

    def require_active_event(event_id: str) -> None:
        if not db.rows("SELECT 1 FROM events WHERE memory_id=? AND status='active'", (event_id,)):
            raise HTTPException(404, "Event does not exist")

    @app.post("/api/events/{event_id}/probe")
    def event_probe(event_id: str, actor=Depends(action_user)):
        require_active_event(event_id)
        with probe_locks_guard:
            lock = probe_locks.setdefault(event_id, Lock())
        with lock:
            require_active_event(event_id)
            analyzer = Analyzer(settings, MemoryRetriever(settings, db, notes))
            committed_probe = probe_event(settings, db, notes, analyzer, event_id, trigger="manual",
                                          constitution=constitution(settings))
            detail = load_event_detail(event_id, actor)
            probe = detail["probe"]
            response = {"ok": True, "event_id": event_id, "probe": probe, "detail": detail}
            if committed_probe is None or committed_probe != probe:
                response["stale"] = True
            return response

    def resolve_topic(topic_id: str) -> tuple[MemoryNote, dict]:
        entry = notes.get_entry(topic_id)
        if entry is None:
            entries = chain(notes.active_topics(), notes._entries("topics"))
            entry = next((item for item in entries if item[1].get("slug") == topic_id), None)
        if entry is None or entry[0].type != "topics":
            raise HTTPException(404, "Topic does not exist")
        return entry

    @app.get("/api/topics/{topic_id}")
    def topic_detail(topic_id: str, _actor=Depends(user)):
        note, meta = resolve_topic(topic_id)
        timeline = db.get_topic_events(note.memory_id, slug=meta.get("slug"), source_ids=note.source_ids)
        eligible_sources = db.filter_eligible_event_ids(note.source_ids)
        if note.source_ids and not eligible_sources and not timeline:
            raise HTTPException(404, "Topic does not exist")
        blocked_only_wiki = bool(note.source_ids and not eligible_sources)
        if note.source_ids and len(eligible_sources) != len(note.source_ids):
            event_count = len(eligible_sources)
        else:
            event_count = int(meta.get("event_count") or len(timeline))
        return {
            "memory_id": note.memory_id, "slug": meta.get("slug") or note.memory_id, "title": note.title,
            "description": "" if blocked_only_wiki else note.description,
            "text": (topic_manual_markdown(note.text) or "") if blocked_only_wiki else note.text,
            "status": note.status, "pinned": bool(meta.get("pinned")),
            "last_event_at": meta.get("last_event_at") or "", "event_count": event_count,
            "updated_at": note.updated_at, "source_ids": eligible_sources, "events": timeline,
        }

    @app.put("/api/topics/{topic_id}/pin")
    def pin_topic(topic_id: str, body: TopicPinInput, _actor=Depends(action_user)):
        note, _meta = resolve_topic(topic_id)
        try:
            updated = notes.set_topic_pinned(note.memory_id, body.pinned)
        except MemoryNoteTooLarge as error:
            raise HTTPException(413, str(error)) from error
        if updated is None:
            raise HTTPException(404, "Topic does not exist")
        return {"ok": True, "memory_id": note.memory_id, "pinned": body.pinned}

    @app.get("/api/media/{media_id}")
    def media(media_id: str, w: int | None = Query(default=None, ge=120, le=2400),
              retry: int | None = Query(default=None, ge=0, le=5), _actor=Depends(user)):
        cached = media_cache.ensure_cached(settings, db, media_id, max_width=w)
        if cached is None:
            raise HTTPException(404, "Media does not exist")
        path, mime_type = cached
        return FileResponse(path, media_type=mime_type, headers={"Cache-Control": "private, max-age=604800, immutable"})

    @app.post("/api/feedback")
    def feedback(body: FeedbackInput, actor=Depends(user)):
        with db.connect() as conn:
            saved = conn.execute("""
                INSERT INTO feedbacks(memory_id,event_id,actor,vote,note,created_at)
                SELECT ?,memory_id,?,?,?,? FROM events WHERE memory_id=? AND status='active'
                ON CONFLICT(event_id,actor) DO UPDATE SET vote=excluded.vote,note=excluded.note,
                    created_at=excluded.created_at,status='active'
                RETURNING memory_id
                """, (stable_id("feedback", body.event_id, actor), actor, body.vote, body.note, now(), body.event_id)
            ).fetchone()
            if saved is None:
                raise HTTPException(404, "Event does not exist")
            value = saved["memory_id"]
            title = conn.execute("SELECT title FROM events WHERE memory_id=?", (body.event_id,)).fetchone()["title"]
        label = "多关注" if body.vote == 1 else "降低频率"
        notes.write(value, "feedbacks", title, label, f"{label}\n\n{body.note}", (body.event_id,))
        return {"memory_id": value, "vote": body.vote}

    @app.get("/api/constitution")
    def read_constitution(_actor=Depends(user)):
        return {"text": constitution(settings)}

    @app.put("/api/constitution")
    def save_constitution(body: ConstitutionEdit, _actor=Depends(user)):
        replace_constitution(settings, body.text)
        return {"ok": True}

    def _topic_is_hidden(note: MemoryNote) -> bool:
        if note.type != "topics" or not note.source_ids or db.filter_eligible_event_ids(note.source_ids):
            return False
        entry = notes.get_entry(note.memory_id)
        slug = entry[1].get("slug") if entry else None
        return not db.get_topic_events(note.memory_id, slug=slug, source_ids=note.source_ids, limit=1)

    @app.get("/api/memory/index")
    def memory_index(_actor=Depends(user)):
        indexed_notes = notes.indexed()
        topic_source_ids = [
            sid for note in indexed_notes if note.type == "topics" for sid in note.source_ids
        ]
        resolved_topic_sources = db.resolve_event_ids(topic_source_ids) if topic_source_ids else {}
        eligible_topic_sources = (
            set(db.filter_eligible_event_ids(resolved_topic_sources.values())) if resolved_topic_sources else set()
        )
        items = []
        for note in indexed_notes:
            if _topic_is_hidden(note):
                continue
            blocked_only_topic = (
                note.type == "topics"
                and bool(note.source_ids)
                and not any(resolved_topic_sources.get(sid, sid) in eligible_topic_sources for sid in note.source_ids)
            )
            items.append({
                "memory_id": note.memory_id,
                "type": note.type,
                "title": note.title,
                "description": "" if blocked_only_topic else note.description,
            })
        return {"notes": items}

    def note_payload(note: MemoryNote) -> dict:
        payload = asdict(note)
        if note.type == "topics":
            eligible_sources = db.filter_eligible_event_ids(note.source_ids) if note.source_ids else []
            if note.source_ids:
                payload["source_ids"] = eligible_sources
            wiki_text, manual_note = split_topic_manual(note.text)
            if note.source_ids and not eligible_sources:
                payload["description"] = ""
                payload["wiki_text"] = ""
                payload["text"] = topic_manual_markdown(note.text) or ""
            else:
                payload["wiki_text"] = wiki_text
            payload["manual_note"] = manual_note
        return payload

    @app.get("/api/memory/notes/{memory_id}")
    def read_note(memory_id: str, _actor=Depends(user)):
        note = notes.get(memory_id)
        if not note or _topic_is_hidden(note):
            raise HTTPException(404, "Memory note does not exist")
        return note_payload(note)

    @app.put("/api/memory/notes/{memory_id}")
    def save_note(memory_id: str, body: MarkdownEdit, _actor=Depends(user)):
        existing = notes.get(memory_id)
        if not existing or _topic_is_hidden(existing):
            raise HTTPException(404, "Memory note does not exist")
        try:
            updated = notes.edit_body(memory_id, body.text, manual_only=body.manual_only)
        except MemoryNoteTooLarge as error:
            raise HTTPException(413, str(error)) from error
        if updated is None:
            raise HTTPException(404, "Memory note does not exist")
        return note_payload(updated)

    @app.get("/api/watermarks")
    def watermarks(_actor=Depends(user)):
        moment = datetime.now(timezone.utc)
        cutoff = moment - timedelta(hours=24)
        # Allow a full day for UTC offsets when prefiltering extended calendar dates.
        earliest_date = (cutoff - timedelta(days=1)).date().isoformat()
        receipts = db.rows("""
            SELECT source, channel_id, received_at FROM raw_items
            WHERE received_at >= ? OR received_at NOT GLOB '????-??-??*'
            """, (earliest_date,))
        counts = Counter()
        for receipt in receipts:
            received_at = parse_utc(receipt["received_at"])
            if received_at is not None and cutoff <= received_at <= moment:
                counts[receipt["source"], receipt["channel_id"]] += 1
        rows = overdue_sources(db)
        channel_tiers = db.channel_tier_map()
        for row in rows:
            source, channel_id = row["source"], row["channel_id"]
            row.pop("cursor", None)
            row["source_label"] = source_display_label(source)
            row["tier"] = channel_tiers.get((source, _norm_tier_id(source, channel_id)), "normal")
            row["recent_24h_count"] = counts[source, channel_id]
            row["is_sync_heartbeat"] = channel_id == OFFLINE_SYNC_CHANNEL_ID
            row["is_passive_channel"] = is_offline_channel_watermark(source, channel_id)
            row["is_active_feed"] = source == "wechat_mp" and channel_id == WECHAT_MP_ACTIVE_FEED_ID
        return rows

    @app.get("/api/channels/tiers")
    def channel_tiers(_actor=Depends(user)):
        items = db.list_channel_tiers()
        configured = db.channel_tier_map()
        moment = datetime.now(timezone.utc)
        activity = db.recent_channel_activity((moment - timedelta(days=7)).isoformat(timespec="seconds"),
                                              moment.isoformat(timespec="seconds"))
        by_source = {source: {"active": 0, "configured": 0, "high": 0, "normal": 0}
                     for source in CHANNEL_TIER_SOURCES}
        tiers = configured.copy()
        for source, _ in configured:
            by_source[source]["configured"] += 1
        for row in activity:
            key = row["source"], _norm_tier_id(row["source"], row["channel_id"])
            row["tier"] = tiers.setdefault(key, "normal")
            by_source[row["source"]]["active"] += 1
        for (source, _), tier in tiers.items():
            by_source[source][tier] += 1
        return {"items": items, "by_source": by_source, "active_channels": activity, "window_days": 7}

    @app.put("/api/channels/tiers")
    def update_channel_tier(body: ChannelTierInput, _actor=Depends(user)):
        try:
            return db.set_channel_tier(body.source, body.channel_id, body.tier, body.channel_name)
        except ValueError as error:
            raise HTTPException(422, str(error)) from error

    @app.get("/api/channels/blacklist")
    def list_channel_blacklist(_actor=Depends(user)):
        return {"items": [{**row, "source_label": source_display_label(row["source"])}
                          for row in db.list_blacklisted_channels()]}

    @app.post("/api/channels/blacklist")
    def add_channel_blacklist(body: ChannelBlacklistInput, _actor=Depends(user)):
        try:
            entry = db.blacklist_channel(body.source, body.channel_id, body.channel_name, body.reason)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error
        return {**entry, "source_label": source_display_label(entry["source"])}

    @app.delete("/api/channels/blacklist")
    def remove_channel_blacklist(source: Source, channel_id: str = Query(min_length=1, max_length=250),
                                 _actor=Depends(user)):
        cleaned_id = channel_id.strip()
        if not cleaned_id:
            raise HTTPException(422, "channel_id must not be blank")
        removed = db.unblacklist_channel(source, cleaned_id)
        return {"removed": removed, "source": source, "channel_id": cleaned_id}

    @app.get("/api/push/vapid-public-key")
    def push_key(_actor=Depends(user)):
        return {"key": settings.get("VAPID_PUBLIC_KEY").strip()}

    @app.post("/api/push/subscribe")
    def subscribe(body: dict, actor=Depends(user)):
        try:
            sub = validate_subscription(body)
        except (ValueError, TypeError, AttributeError, KeyError) as error:
            raise HTTPException(422, "Invalid push subscription") from error
        db.execute("""
            INSERT INTO push_subscriptions VALUES (?,?,?,?)
            ON CONFLICT(endpoint) DO UPDATE SET subscription=excluded.subscription,actor=excluded.actor
            """, (sub["endpoint"], json.dumps(sub), now(), actor))
        return {"ok": True}

    @app.post("/api/push/test")
    def test_push(actor=Depends(user)):
        return {"delivered": notify(settings, db, "信息雷达", "这是一条测试通知。", actor)}

    def _static_asset_response(request: Request, path: Path, *, no_cache: bool) -> Response:
        st = path.stat()
        etag = f'W/"{st.st_size:x}-{st.st_mtime_ns:x}"'
        headers = {
            "Cache-Control": "no-cache" if no_cache else "public, max-age=86400",
            "ETag": etag,
        }
        if_none_match = request.headers.get("if-none-match", "")
        if if_none_match:
            etag_opaque = etag[2:] if etag.startswith("W/") else etag
            for raw_tag in if_none_match.split(","):
                candidate = raw_tag.strip()
                if not candidate:
                    continue
                candidate_opaque = candidate[2:] if candidate.startswith("W/") else candidate
                if candidate == "*" or candidate_opaque == etag_opaque:
                    return Response(status_code=304, headers=headers)
        return FileResponse(path, headers=headers)

    @app.get("/")
    def index(request: Request):
        return _static_asset_response(request, WEB / "index.html", no_cache=True)

    @app.get("/{name}")
    def asset(name: str, request: Request):
        if name not in {"manifest.json", "sw.js", "app.js", "styles.css", "icon-192.png", "icon-512.png"}:
            raise HTTPException(404, "Resource does not exist")
        return _static_asset_response(
            request,
            WEB / name,
            no_cache=name in {"manifest.json", "sw.js", "app.js", "styles.css"},
        )

    return app


app = create_app()
