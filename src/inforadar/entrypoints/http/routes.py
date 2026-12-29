"""JSON API router for InfoRadar2 Web UI (read-only on ledger except Watch POST)."""

from __future__ import annotations

import gzip
import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote

from inforadar.contracts.artifact import StorageTier
from inforadar.contracts.intent import IntentKind
from inforadar.entrypoints.http.channel_labels import ChannelLabelResolver, clean_channel_id, handle_hindsight_request
from inforadar.entrypoints.http.dossiers_routes import dispatch_dossiers_route
from inforadar.entrypoints.http.dream_routes import dispatch_dream_route
from inforadar.entrypoints.http.platform_config_routes import dispatch_platform_config_route
from inforadar.entrypoints.http.platform_routes import dispatch_platform_route
from inforadar.entrypoints.http.settings_routes import count_issues, count_vector_shards, daily_spend_micro, dispatch_settings_route, handle_card_probe, resolve_ask_options
from inforadar.entrypoints.http.sources_routes import dispatch_sources_route
from inforadar.entrypoints.jobs import AppRuntime, create_watch_intent
from inforadar.entrypoints.jobs_ops import get_sync_state
from inforadar.usecases.ask import ask_radar
from inforadar.usecases.compose_overview import build_issue_overview_payload, compute_card_rumor_status, compute_length_drift_notice
from inforadar.usecases.probe import load_issue_probes


def _parse_span(span: str) -> tuple[int, int] | None:
    parts = span.replace("..", ":").split(":")
    try:
        return (int(parts[0]), int(parts[1])) if len(parts) == 2 else None
    except ValueError:
        return None


def _body_dict_to_text(body: dict[str, Any]) -> str:
    parts = [str(body[k]) for k in ("title", "text", "quote_text") if body.get(k)]
    parts.extend(str(x) for x in (body.get("subtitles") or ()) if x)
    for c in (body.get("hot_comments") or ()):
        if isinstance(c, dict) and c.get("text"):
            parts.append(str(c["text"]))
    return "\n".join(parts)


def _load_cold_archive_text(rt: AppRuntime, archive_ref: str) -> str:
    root = Path(rt.data_root).resolve()
    target = (root / archive_ref).resolve()
    if not target.is_relative_to(root) or not target.is_file():
        return ""
    try:
        if target.suffix == ".gz":
            with gzip.open(target, "rt", encoding="utf-8") as fh:
                raw = json.load(fh)
        else:
            raw = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ""
    return _body_dict_to_text(raw) if isinstance(raw, dict) else ""


def _join_segments_by_span(segs: list[Any]) -> str:
    ordered = sorted(segs, key=lambda s: (s.span_start, s.span_end))
    out: list[str] = []
    prev_end = 0
    for idx, seg in enumerate(ordered):
        if idx > 0 and seg.span_start > prev_end:
            out.append("\n")
        out.append(seg.text)
        prev_end = max(prev_end, seg.span_end)
    return "".join(out)


def _artifact_display_text(rt: AppRuntime, art_a: int) -> tuple[str, dict[str, Any]]:
    art = rt.radar_store.get_artifact(art_a)
    if art is None:
        return "", {}
    segs = rt.derived_store.get_segments_for_artifact(art_a)
    if segs:
        text = _join_segments_by_span(list(segs))
    elif art.body is not None:
        parts = [p for p in (art.body.title, art.body.text, art.body.quote_text) if p]
        parts.extend(art.body.subtitles)
        parts.extend(c.text for c in art.body.hot_comments)
        text = "\n".join(parts)
    elif art.storage == StorageTier.COLD and art.archive_ref:
        text = _load_cold_archive_text(rt, art.archive_ref)
    else:
        text = ""
    return text, {
        "source": art.source, "channel": art.channel, "scope": art.scope.value,
        "posted_ms": art.posted_ms, "storage": art.storage.value,
    }


def _issue_summary_dict(issue: Any) -> dict[str, Any]:
    if hasattr(issue, "card_count"):
        return {
            "id": issue.id, "slot": issue.slot, "kind": issue.kind.value if hasattr(issue.kind, "value") else str(issue.kind),
            "mode": issue.mode.value if hasattr(issue.mode, "value") else str(issue.mode), "at_ms": issue.at_ms, "card_count": int(issue.card_count), "digest": issue.digest,
        }
    return {"id": issue.id, "slot": issue.slot, "kind": issue.kind.value, "mode": issue.recipe.mode.value, "at_ms": issue.at_ms, "card_count": len(issue.cards), "digest": issue.digest}


def _issue_detail_dict(issue: Any, rt: AppRuntime) -> dict[str, Any]:
    raw = json.loads(issue.model_dump_json())
    raw["mode"] = issue.recipe.mode.value
    probes = load_issue_probes(rt.data_root, issue.id)
    tz_offset_ms = int(getattr(rt.config, "tz_offset_hours", 0)) * 3_600_000
    resolver, art_cache = ChannelLabelResolver(rt), {}
    for card in raw.get("cards", []):
        hc = card.get("headcount_contrast") or ""
        if hc:
            card["minority_headcount"] = hc
        if (cid := card.get("card_id")) in probes:
            card["probe"] = probes[cid]
        days_seen: set[str] = set()
        for stmt in card.get("statements", []):
            for cit in stmt.get("citations", []):
                art_a = cit.get("a")
                if not isinstance(art_a, int) or art_a <= 0:
                    continue
                if art_a not in art_cache:
                    try: art_cache[art_a] = rt.radar_store.get_artifact(art_a)
                    except Exception: art_cache[art_a] = None
                art = art_cache[art_a]
                if art is None:
                    continue
                cit["source"], cit["channel"] = art.source, clean_channel_id(art.channel)
                tag0 = art.body.tags[0] if (art.body is not None and art.body.tags) else ""
                cit["channel_name"] = resolver.resolve(art.source, art.channel, sample_tag=tag0)
                if getattr(art, "posted_ms", None) is not None:
                    t = time.gmtime((int(art.posted_ms) + tz_offset_ms) / 1000.0)
                    days_seen.add(f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}")
        if len(days_seen) >= 2:
            card["is_cross_day"] = True
        if (rs := compute_card_rumor_status(str(card.get("tid") or ""), rt.derived_store)) is not None:
            card["rumor_status"] = rs
    try:
        prior = [i for i in rt.radar_store.list_issues(limit=40) if getattr(i, "id", None) != issue.id]
        drift_notice = compute_length_drift_notice(prior, raw.get("cards", ()), raw["mode"], rt.config, rt.clock.now_ms())
    except Exception:
        drift_notice = ""
    raw["overview"] = build_issue_overview_payload(raw, length_drift_notice=drift_notice)
    return raw


def _handle_citations(rt: AppRuntime, path: str) -> tuple[int, dict[str, Any]]:
    rest = [unquote(p) for p in path[len("/api/citations/") :].strip("/").split("/")]
    if len(rest) != 2:
        return 400, {"error": "expected /api/citations/<issue_id>/<card_id>"}
    issue_id, card_id = rest
    cits = rt.radar_store.list_citations(issue_id, card_id=card_id)
    issue = rt.radar_store.get_issue(issue_id)
    quote_by_key: dict[tuple[str, int, str], dict[str, str]] = {}
    if issue is not None:
        for card in issue.cards:
            if card.card_id != card_id:
                continue
            for stmt in card.statements:
                for c in stmt.citations:
                    quote_by_key[(c.sid, c.a, c.span)] = {
                        "quote": c.quote, "speaker_role": c.speaker_role, "provenance": c.provenance,
                    }
    enriched, resolver = [], ChannelLabelResolver(rt)
    for cit in cits:
        text, meta = _artifact_display_text(rt, cit.a)
        extra = quote_by_key.get((cit.sid, cit.a, cit.span), {})
        parsed = _parse_span(cit.span)
        quote = cit.quote or extra.get("quote", "")
        span_start, span_end = (parsed[0], parsed[1]) if parsed else (0, len(text))
        if quote and quote in text:
            idx = text.find(quote)
            span_start, span_end = idx, idx + len(quote)
        src = cit.source or meta.get("source", "")
        ch_raw = cit.channel or meta.get("channel", "")
        enriched.append({
            "sid": cit.sid, "tid": cit.tid, "a": cit.a, "span": cit.span, "span_start": span_start, "span_end": span_end,
            "quote": quote, "text": text or quote, "source": src, "channel": clean_channel_id(ch_raw),
            "channel_name": resolver.resolve(src, ch_raw), "scope": meta.get("scope", ""), "posted_ms": meta.get("posted_ms"),
            "speaker_role": cit.speaker_role or extra.get("speaker_role", ""), "provenance": cit.provenance or extra.get("provenance", ""),
        })
    return 200, {"issue_id": issue_id, "card_id": card_id, "citations": enriched}


def _handle_ask(rt: AppRuntime, body_bytes: bytes) -> tuple[int, dict[str, Any]]:
    try:
        payload = json.loads(body_bytes.decode("utf-8") or "{}")
    except json.JSONDecodeError as exc:
        return 400, {"error": f"invalid JSON: {exc}"}
    query = str(payload.get("query") or "").strip()
    try:
        limit = int(payload.get("limit", 10))
    except (TypeError, ValueError):
        return 400, {"error": "limit must be an integer"}
    raw_effort = payload.get("reasoning_effort")
    effort_mode = str(raw_effort if raw_effort not in (None, "") else (payload.get("effort_mode") or "auto")).strip().lower() or "auto"
    ans = ask_radar(
        query=query, radar_store=rt.radar_store, derived_store=rt.derived_store,
        hybrid_search=rt.hybrid_search, synthesizer=rt.synthesizer,
        limit=limit, now_ms=rt.clock.now_ms(), effort_mode=effort_mode,
    )
    resolver = ChannelLabelResolver(rt)
    return 200, {
        "query": ans.query, "answer": ans.answer, "degraded": ans.degraded, "used_llm": ans.used_llm, "effort_used": ans.effort_used,
        "vector_enabled": ans.vector_enabled, "local_evidence_protected": ans.local_evidence_protected, "suggested_watch_query": ans.suggested_watch_query,
        "hits": [{"kind": h.kind, "ref_id": h.ref_id, "source": h.source, "channel": clean_channel_id(h.channel), "channel_name": resolver.resolve(h.source, h.channel), "scope": h.scope, "posted_ms": h.posted_ms, "snippet": h.snippet, "score": h.score, "artifact_a": h.artifact_a, "issue_id": h.issue_id, "card_id": h.card_id} for h in ans.hits],
    }


def _list_summaries(rt: AppRuntime, *, limit: int = 100, mode: str | None = None) -> list[dict[str, Any]]:
    summary_fn = getattr(rt.radar_store, "list_issue_summaries", None)
    if callable(summary_fn):
        return [_issue_summary_dict(s) for s in summary_fn(limit=limit, mode=mode)]
    issues = rt.radar_store.list_issues(limit=limit)
    if mode:
        issues = [i for i in issues if i.recipe.mode.value == mode]
    return [_issue_summary_dict(i) for i in issues]


def _status_dict(rt: AppRuntime) -> dict[str, Any]:
    a_max, i_max = rt.radar_store.max_watermarks()
    latest, now_ms = _list_summaries(rt, limit=1), rt.clock.now_ms()
    intents = rt.radar_store.load_active_intents("user", now_ms)
    raw_budget = getattr(rt.config, "daily_budget_usd_micro", None)
    return {
        "status": "ok", "env": rt.env,
        "counts": {"a_max": a_max, "i_max": i_max, "issues": count_issues(rt), "active_watches": sum(1 for r in intents if r.kind == IntentKind.WATCH), "active_intents": len(intents)},
        "latest_issue": latest[0] if latest else None, "vector_shards": count_vector_shards(rt),
        "daily_spend_usd_micro": daily_spend_micro(rt, now_ms), "daily_budget_usd_micro": None if raw_budget is None else int(raw_budget),
    }


def _handle_bootstrap(rt: AppRuntime, qs: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    modes = [str(m) for m in (rt.config.cadence_modes or ("mode_a",))]
    primary = str(getattr(rt.config, "primary_cadence_mode", "") or modes[0])
    req_mode = ((qs.get("mode") or [None])[0] or "").strip()
    mode = req_mode if req_mode in modes else (primary if primary in modes else modes[0])
    summaries = _list_summaries(rt, limit=100, mode=mode)
    req_id = ((qs.get("issue_id") or [None])[0] or "").strip()
    active_summary = next((s for s in summaries if s["id"] == req_id), None) or (summaries[0] if summaries else None)
    active_issue = rt.radar_store.get_issue(active_summary["id"]) if active_summary else None
    return 200, {
        "status": _status_dict(rt), "mode": mode, "modes_available": modes, "primary_cadence_mode": primary,
        "issues": summaries, "active_issue": _issue_detail_dict(active_issue, rt) if active_issue is not None else None,
        "sync": get_sync_state(rt),
    }


def handle_api_request(
    method: str, path: str, query_string: str, body_bytes: bytes, rt: AppRuntime,
    headers: Mapping[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Dispatch `/api/*` request and return (http_status, json_payload)."""
    qs, upper_method = parse_qs(query_string), method.upper()
    for d in (dispatch_settings_route(upper_method, path, query_string, body_bytes, rt), dispatch_sources_route(upper_method, path, query_string, body_bytes, rt, headers=headers), dispatch_dossiers_route(upper_method, path, query_string, body_bytes, rt), dispatch_dream_route(upper_method, path, query_string, body_bytes, rt), dispatch_platform_config_route(upper_method, path, query_string, body_bytes, rt), dispatch_platform_route(upper_method, path, query_string, body_bytes, rt)):
        if d is not None:
            return d
    if upper_method == "GET" and path == "/api/bootstrap":
        return _handle_bootstrap(rt, qs)
    if upper_method == "GET" and path == "/api/health":
        a_max, i_max = rt.radar_store.max_watermarks()
        return 200, {"status": "ok", "env": rt.env, "db_ok": True, "counts": {"a_max": a_max, "i_max": i_max, "issues": count_issues(rt)}}
    if upper_method == "GET" and path == "/api/status":
        return 200, _status_dict(rt)
    if upper_method == "GET" and path == "/api/ask/options":
        return 200, resolve_ask_options(rt)
    if upper_method == "GET" and path.startswith("/api/artifacts/"):
        raw_id = unquote(path[len("/api/artifacts/") :].strip("/"))
        try:
            art_a = int(raw_id)
        except ValueError:
            return 400, {"error": f"invalid artifact id: {raw_id}"}
        if art_a <= 0:
            return 400, {"error": f"invalid artifact id: {raw_id}"}
        art = rt.radar_store.get_artifact(art_a)
        if art is None:
            return 404, {"error": f"artifact not found: {art_a}"}
        text, meta = _artifact_display_text(rt, art_a)
        segs = rt.derived_store.get_segments_for_artifact(art_a)
        obs_list = rt.derived_store.list_observations_for_segments([s.segment_id for s in segs])
        src = meta.get("source", art.source)
        ch_raw = meta.get("channel", art.channel)
        tag0 = art.body.tags[0] if (art.body is not None and art.body.tags) else ""
        return 200, {
            "a": art.a, "uid": art.uid, "source": src, "channel": clean_channel_id(ch_raw),
            "channel_name": ChannelLabelResolver(rt).resolve(src, ch_raw, sample_tag=tag0), "scope": meta.get("scope", art.scope.value),
            "storage": meta.get("storage", art.storage.value), "posted_ms": meta.get("posted_ms", art.posted_ms),
            "text": text, "segments": [s.model_dump(mode="json") for s in segs], "observations": [o.model_dump(mode="json") for o in obs_list],
        }

    if upper_method == "GET" and path == "/api/issues":
        mode_filter = (qs.get("mode") or [None])[0]
        return 200, {"issues": _list_summaries(rt, limit=100, mode=mode_filter), "modes_available": list(rt.config.cadence_modes)}
    if upper_method == "POST" and path.startswith("/api/issues/") and path.endswith("/probe"):
        parts = path[len("/api/issues/") : -len("/probe")].strip("/").split("/")
        if len(parts) == 3 and parts[1] == "cards":
            return handle_card_probe(rt, unquote(parts[0]), unquote(parts[2]))
        return 400, {"error": "expected /api/issues/<issue_id>/cards/<card_id>/probe"}
    if upper_method == "GET" and path.startswith("/api/issues/"):
        issue_id = unquote(path[len("/api/issues/") :].strip("/"))
        issue = rt.radar_store.get_issue(issue_id)
        if issue is None:
            return 404, {"error": f"issue not found: {issue_id}"}
        return 200, _issue_detail_dict(issue, rt)
    if upper_method == "GET" and path.startswith("/api/citations/"):
        return _handle_citations(rt, path)
    if upper_method == "GET" and path == "/api/watches":
        intents = rt.radar_store.load_active_intents("user", rt.clock.now_ms())
        watches = []
        for rec in intents:
            if rec.kind != IntentKind.WATCH:
                continue
            try:
                val = json.loads(rec.value) if rec.value else {}
            except json.JSONDecodeError:
                val = {"query": rec.value}
            match_fn = getattr(rt.derived_store, "list_matches_for_target", None)
            matches = list(match_fn(rec.target, limit=20)) if callable(match_fn) else []
            recent = [{"match_id": m.match_id, "obs_id": m.obs_id, "segment_id": m.segment_id, "score": m.score, "rationale": m.rationale, "matched_terms": list(m.matched_terms), "created_ms": m.created_ms} for m in matches[:5]]
            watches.append({"i": rec.i, "target": rec.target, "at_ms": rec.at_ms, "expires_ms": rec.expires_ms, "value": val, "match_count": len(matches), "recent_matches": recent})
        return 200, {"watches": watches}

    if upper_method == "POST" and path == "/api/watches":
        try:
            payload = json.loads(body_bytes.decode("utf-8") or "{}")
        except json.JSONDecodeError as exc:
            return 400, {"error": f"invalid JSON: {exc}"}
        target = str(payload.get("target") or "").strip()
        query = str(payload.get("query") or "").strip()
        if not target or not query:
            return 400, {"error": "target and query are required"}
        return 201, create_watch_intent(rt, target=target, query=query, expires_days=int(payload.get("expires_days", 7)))

    if upper_method == "POST" and path == "/api/ask":
        return _handle_ask(rt, body_bytes)
    if upper_method == "GET" and path == "/api/hindsight":
        latest = _list_summaries(rt, limit=1)
        return handle_hindsight_request(rt, qs, int(latest[0]["at_ms"]) if latest else 0, count_issues(rt))
    return 404, {"error": f"unknown endpoint: {method} {path}"}
