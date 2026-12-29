"""Usecase: read-only isolated V1 topic dossier import, V2 card linking, and filtering."""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any

from inforadar.contracts.intent import IntentKind
from inforadar.domain.preference import resolve_active_intents
from inforadar.usecases.constitution_sync import _parse_frontmatter

DOSSIERS_DIRNAME = "dossiers"
DOSSIERS_FILENAME = "v1_topics.json"
_VALID_FILTERS = frozenset({"featured", "linked", "dense", "recent", "all"})
_NEGATIVE_PREFIXES = ("demote:", "exclude:", "block:", "neg:", "negative:")
_MIN_MATCH_LEN = 2


def _default_v1_memory_dir() -> Path:
    default_db = str(Path.home() / "info-radar" / "data" / "radar.db")
    return Path(os.environ.get("INFORADAR_V1_DB", default_db)).parent / "memory"


def _dossiers_path(data_root: Path | str) -> Path:
    return Path(data_root) / DOSSIERS_DIRNAME / DOSSIERS_FILENAME


def _atomic_write_json_0600(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _scalar_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value.isoformat()) if hasattr(value, "isoformat") else str(value).strip()


def _parse_topic_sections(body: str) -> tuple[str, list[str]]:
    status_lines: list[str] = []
    timeline: list[str] = []
    section = ""
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if line.startswith("## "):
            section = line[3:].strip()
            continue
        if not line:
            continue
        if section == "现状与定性":
            status_lines.append(line)
        elif section == "关键时间线":
            timeline.append(line[2:].strip() if line.startswith(("- ", "* ")) else line)
    return "\n".join(status_lines).strip(), timeline


def _parse_topic_file(path: Path) -> dict[str, Any] | None:
    meta, body = _parse_frontmatter(path.read_text(encoding="utf-8", errors="replace"))
    if _scalar_str(meta.get("status")).lower() != "active":
        return None
    title = _scalar_str(meta.get("title"))
    if not title:
        return None
    try:
        event_count = max(0, int(meta.get("event_count", 0)))
    except (TypeError, ValueError):
        event_count = 0
    raw_entities = meta.get("entity_names")
    entities = [e for e in (_scalar_str(x) for x in raw_entities) if e] if isinstance(raw_entities, list) else []
    updated_at = _scalar_str(meta.get("updated_at"))
    status_summary, timeline = _parse_topic_sections(body)
    return {
        "id": _scalar_str(meta.get("memory_id")) or path.stem,
        "title": title,
        "description": _scalar_str(meta.get("description")),
        "updated_at": updated_at,
        "last_event_at": _scalar_str(meta.get("last_event_at")) or updated_at,
        "event_count": event_count,
        "entity_names": entities,
        "slug": _scalar_str(meta.get("slug")),
        "pinned": bool(meta.get("pinned", False)),
        "status_summary": status_summary,
        "timeline": timeline,
    }


def import_v1_topic_dossiers(data_root: Path, v1_memory_dir: Path | None = None) -> dict[str, Any]:
    """Read active V1 data/memory/topics/*.md read-only and save isolated JSON."""
    topics_dir = (v1_memory_dir if v1_memory_dir is not None else _default_v1_memory_dir()) / "topics"
    items: list[dict[str, Any]] = []
    if topics_dir.is_dir():
        for md_path in sorted(topics_dir.glob("*.md")):
            if md_path.is_file() and (parsed := _parse_topic_file(md_path)) is not None:
                items.append(parsed)
    items.sort(key=lambda d: (d["last_event_at"], d["event_count"], d["id"]), reverse=True)
    target = _dossiers_path(data_root)
    payload = {"version": 1, "count": len(items), "source_dir": str(topics_dir), "dossiers": items}
    _atomic_write_json_0600(target, payload)
    return {"imported": len(items), "path": str(target)}


def _load_dossiers(rt: Any) -> list[dict[str, Any]]:
    data_root = Path(rt.data_root)
    target = _dossiers_path(data_root)
    if not target.is_file() and (_default_v1_memory_dir() / "topics").is_dir():
        import_v1_topic_dossiers(data_root)
    if not target.is_file():
        return []
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    raw_list = payload.get("dossiers") if isinstance(payload, dict) else None
    return [dict(x) for x in raw_list if isinstance(x, dict)] if isinstance(raw_list, list) else []


def _extract_intent_keywords(rt: Any) -> tuple[list[str], list[str]]:
    radar_store, clock = getattr(rt, "radar_store", None), getattr(rt, "clock", None)
    if radar_store is None or clock is None:
        return [], []
    now_ms = int(clock.now_ms())
    try:
        raw_intents = radar_store.load_active_intents("user", now_ms)
    except Exception:
        return [], []
    pos_kws: dict[str, None] = {}
    neg_kws: dict[str, None] = {}
    for rec in resolve_active_intents(raw_intents, now_ms):
        if rec.kind == IntentKind.WATCH or not rec.value:
            continue
        try:
            obj = json.loads(rec.value)
        except json.JSONDecodeError:
            obj = {"keywords": [rec.value]}
        raw_kws = obj.get("keywords", ()) if isinstance(obj, dict) else ()
        bucket = neg_kws if (rec.kind == IntentKind.BOUNDARY or rec.target.lower().startswith(_NEGATIVE_PREFIXES)) else pos_kws
        for kw in raw_kws:
            k_low = str(kw).strip().lower()
            if len(k_low) >= _MIN_MATCH_LEN:
                bucket.setdefault(k_low, None)
    return list(pos_kws), list(neg_kws)


def _collect_v2_cards(rt: Any) -> list[tuple[str, dict[str, Any]]]:
    list_issues = getattr(getattr(rt, "radar_store", None), "list_issues", None)
    if not callable(list_issues):
        return []
    cards: list[tuple[str, dict[str, Any]]] = []
    for issue in list_issues(limit=30):
        for card in getattr(issue, "cards", ()):
            title, summary = str(getattr(card, "title", "")), str(getattr(card, "summary", ""))
            tier_obj = getattr(card, "tier", "")
            tier = tier_obj.value if hasattr(tier_obj, "value") else str(tier_obj)
            cards.append((f"{title}\n{summary}".lower(), {
                "issue_id": issue.id, "slot": issue.slot, "at_ms": issue.at_ms,
                "card_id": card.card_id, "title": title, "tier": tier, "summary": summary,
            }))
    return cards


def _enrich_dossier(
    item: dict[str, Any],
    card_index: list[tuple[str, dict[str, Any]]],
    pos_kws: list[str],
    neg_kws: list[str],
) -> dict[str, Any]:
    title, desc = str(item.get("title") or ""), str(item.get("description") or "")
    entities = [str(e) for e in (item.get("entity_names") or ()) if e]
    title_low = title.lower()
    ents_low = [e.lower() for e in entities if len(e) >= _MIN_MATCH_LEN]
    linked: list[dict[str, Any]] = []
    for blob, meta in card_index:
        if (len(title_low) >= _MIN_MATCH_LEN and title_low in blob) or sum(1 for e in ents_low if e in blob) >= 2:
            linked.append(meta)

    pos_blob = f"{title}\n{desc}\n{' '.join(entities)}".lower()
    neg_blob = f"{title}\n{desc}".lower()
    pos_hits = sum(1 for kw in pos_kws if kw in pos_blob)
    neg_hit = any(kw in neg_blob for kw in neg_kws)
    event_count = int(item.get("event_count") or 0)
    pinned, v2_card_count = bool(item.get("pinned", False)), len(linked)
    is_featured = bool(
        pinned or v2_card_count > 0
        or (pos_hits > 0 and event_count >= 2 and not neg_hit)
        or (event_count >= 4 and not neg_hit)
    )
    enriched = dict(item)
    enriched.update({
        "v2_card_count": v2_card_count, "v2_cards": linked,
        "pos_intent_hits": pos_hits, "neg_intent_hit": neg_hit, "is_featured": is_featured,
    })
    return enriched


def _matches_query(item: dict[str, Any], q_low: str) -> bool:
    if not q_low:
        return True
    blob = "\n".join((
        str(item.get("title") or ""), str(item.get("description") or ""),
        " ".join(str(e) for e in (item.get("entity_names") or ())),
        str(item.get("status_summary") or ""),
        "\n".join(str(t) for t in (item.get("timeline") or ())),
    )).lower()
    return q_low in blob


def list_topic_dossiers(
    rt: Any,
    *,
    query: str = "",
    filter_kind: str = "featured",
    limit: int = 120,
) -> dict[str, Any]:
    """List isolated V1 topic dossiers with V2 card links and intent noise reduction."""
    raw_items = _load_dossiers(rt)
    card_index, (pos_kws, neg_kws) = _collect_v2_cards(rt), _extract_intent_keywords(rt)
    enriched = [_enrich_dossier(it, card_index, pos_kws, neg_kws) for it in raw_items]
    featured_cnt = sum(1 for d in enriched if d["is_featured"])
    linked_cnt = sum(1 for d in enriched if d["v2_card_count"] > 0)
    eff_filter = (filter_kind or "featured").strip().lower()
    if eff_filter not in _VALID_FILTERS:
        eff_filter = "featured"

    q_low = (query or "").strip().lower()
    filtered = [d for d in enriched if _matches_query(d, q_low)]
    if eff_filter == "featured":
        filtered = [d for d in filtered if d["is_featured"]]
    elif eff_filter == "linked":
        filtered = [d for d in filtered if d["v2_card_count"] > 0]
    elif eff_filter == "dense":
        filtered = [d for d in filtered if int(d.get("event_count") or 0) >= 3]

    if eff_filter == "recent":
        filtered.sort(key=lambda d: (str(d.get("last_event_at") or d.get("updated_at") or ""), int(d.get("event_count") or 0)), reverse=True)
    else:
        filtered.sort(key=lambda d: (
            d["v2_card_count"] > 0, bool(d.get("pinned", False)), d["pos_intent_hits"] > 0,
            int(d.get("event_count") or 0), str(d.get("last_event_at") or ""),
        ), reverse=True)

    return {
        "total": len(enriched), "featured_count": featured_cnt, "linked_count": linked_cnt,
        "matched": len(filtered), "filter": eff_filter, "dossiers": filtered[: max(1, min(600, int(limit)))],
    }


def get_topic_dossier(rt: Any, dossier_id: str) -> dict[str, Any] | None:
    """Return full detail for one isolated topic dossier including timeline and V2 cards."""
    target_id = (dossier_id or "").strip()
    if not target_id:
        return None
    match = next((it for it in _load_dossiers(rt) if str(it.get("id") or "") == target_id), None)
    if match is None:
        return None
    return _enrich_dossier(match, _collect_v2_cards(rt), *_extract_intent_keywords(rt))
