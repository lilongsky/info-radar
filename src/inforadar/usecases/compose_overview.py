"""Usecase helpers for issue overview bullets, source rollup, and PM digest slot guards."""

from __future__ import annotations

import statistics
import time
from collections.abc import Mapping, Sequence
from typing import Any

from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.issue import Card
from inforadar.contracts.observation import Provenance
from inforadar.domain.synthesis import check_median_length_drift

_LOCAL_NOTICE_TEMPLATE = "• [本地私密] 另有 {n} 张本地作用域卡片仅在端侧展示，未参与云端总览合成。"
_MS_PER_DAY = 86_400_000


def is_local_card(card: Card) -> bool:
    """Return True if card carries local-scope cloud-isolation markers."""
    return card.card_id.startswith("card-local-") or "local_scope_cloud_blocked" in card.unknowns


def _is_local_card_dict(card: Mapping[str, Any]) -> bool:
    cid = str(card.get("card_id") or "")
    unknowns = card.get("unknowns") or ()
    return cid.startswith("card-local-") or "local_scope_cloud_blocked" in unknowns


def _one_line(text: str, limit: int) -> str:
    compact = " ".join(str(text or "").split())
    return compact[:limit]


def _deterministic_bullets_from_cards(cards: Sequence[Card], max_items: int = 5) -> list[str]:
    bullets: list[str] = []
    for card in cards:
        if is_local_card(card):
            continue
        title = _one_line(card.title, 48) or "未命名议题"
        summary = _one_line(card.summary, 110)
        bullets.append(f"• 【{title}】{summary}" if summary else f"• 【{title}】")
        if len(bullets) >= max_items:
            break
    return bullets


def build_issue_digest_text(
    cards: Sequence[Card],
    fallback_header: str,
    slot: str,
    coverage: CoverageSnapshot,
    synthesizer: Any = None,
    deterministic_only: bool = False,
) -> str:
    """Build multi-bullet issue digest via LLM synthesizer (non-local only) or deterministic fallback."""
    non_local = [c for c in cards if not is_local_card(c)]
    local_count = len(cards) - len(non_local)
    body = ""
    if not deterministic_only and synthesizer is not None and non_local:
        synth_fn = getattr(synthesizer, "synthesize_issue_digest", None)
        if callable(synth_fn):
            try:
                candidate = synth_fn(non_local, slot, coverage)
                if isinstance(candidate, str) and candidate.strip():
                    body = candidate.strip()
            except Exception:
                body = ""
    if not body:
        bullets = _deterministic_bullets_from_cards(non_local, max_items=5)
        body = "\n".join(bullets) if bullets else fallback_header
    if local_count > 0:
        notice = _LOCAL_NOTICE_TEMPLATE.format(n=local_count)
        if "[本地私密]" not in body:
            body = f"{body}\n{notice}" if body else notice
    return body


def _card_sources(card: Mapping[str, Any]) -> list[str]:
    seen: list[str] = []
    for stmt in card.get("statements") or ():
        if not isinstance(stmt, Mapping):
            continue
        for cit in stmt.get("citations") or ():
            if not isinstance(cit, Mapping):
                continue
            src = str(cit.get("source") or "").strip()
            if src and src not in seen:
                seen.append(src)
    if not seen:
        for comm in card.get("community_perspectives") or ():
            raw = str(comm or "").strip()
            if not raw:
                continue
            prefix = raw.split("/", 1)[0].split(":", 1)[0].strip()
            if prefix and prefix not in seen:
                seen.append(prefix)
    return seen


def build_issue_overview_payload(
    issue_raw: Mapping[str, Any],
    *,
    length_drift_notice: str = "",
) -> dict[str, Any]:
    """Derive structured overview (headline, highlights, by_source, optional length_drift_notice)."""
    digest = str(issue_raw.get("digest") or "").strip()
    raw_cards = [c for c in (issue_raw.get("cards") or ()) if isinstance(c, Mapping)]
    bullet_lines: list[str] = []
    non_bullet_lines: list[str] = []
    for line in digest.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith(("•", "-")):
            cleaned = stripped.lstrip("•-* ").strip()
            if cleaned:
                bullet_lines.append(cleaned)
        else:
            non_bullet_lines.append(stripped)

    if not bullet_lines:
        for card in raw_cards:
            if _is_local_card_dict(card):
                continue
            title = _one_line(str(card.get("title") or ""), 48) or "未命名议题"
            summary = _one_line(str(card.get("summary") or ""), 110)
            bullet_lines.append(f"【{title}】{summary}" if summary else f"【{title}】")
            if len(bullet_lines) >= 5:
                break

    if non_bullet_lines:
        headline = non_bullet_lines[0]
    elif raw_cards:
        headline = f"本期汇总（{len(raw_cards)} 张卡片）"
    else:
        headline = ""

    source_titles: dict[str, list[str]] = {}
    for card in raw_cards:
        title = _one_line(str(card.get("title") or ""), 60) or "未命名议题"
        for src in _card_sources(card):
            source_titles.setdefault(src, []).append(title)

    by_source = [{"source": src, "count": len(titles), "summary": "；".join(titles[:3]), "titles": titles[:5]} for src, titles in sorted(source_titles.items(), key=lambda kv: (-len(kv[1]), kv[0]))]
    out: dict[str, Any] = {"headline": headline, "highlights": bullet_lines, "by_source": by_source}
    if (notice := str(length_drift_notice or "").strip()):
        out["length_drift_notice"] = notice
    return out


def _card_char_len(card: Any) -> int:
    raw_cc = card.get("char_count") if isinstance(card, Mapping) else getattr(card, "char_count", 0)
    if isinstance(raw_cc, int) and raw_cc > 0:
        return raw_cc
    return len(str((card.get("summary") if isinstance(card, Mapping) else getattr(card, "summary", "")) or ""))


def _issue_mode_str(issue: Any) -> str:
    recipe = getattr(issue, "recipe", None)
    if recipe is not None and getattr(recipe, "mode", None) is not None:
        return str(recipe.mode.value if hasattr(recipe.mode, "value") else recipe.mode)
    return str(issue.get("mode") or "") if isinstance(issue, Mapping) else str(getattr(issue, "mode", "") or "")


def compute_length_drift_notice(prior_issues: Sequence[Any], current_cards: Sequence[Any], mode_value: str, config: Any, now_ms: int) -> str:
    """Compute end-of-issue median length drift notice via check_median_length_drift."""
    cutoff_28d, older_lens, recent_lens = int(now_ms) - 28 * _MS_PER_DAY, [], []
    for iss in prior_issues:
        kind = getattr(iss, "kind", None)
        kind_val = str(kind.value if hasattr(kind, "value") else (kind or (iss.get("kind") if isinstance(iss, Mapping) else "")))
        if _issue_mode_str(iss) != mode_value or kind_val.lower() == "alert":
            continue
        cards = iss.get("cards") if isinstance(iss, Mapping) else getattr(iss, "cards", None)
        if not (lens := [n for c in (cards or ()) if (n := _card_char_len(c)) > 0]):
            continue
        at_ms = int((iss.get("at_ms") or 0) if isinstance(iss, Mapping) else getattr(iss, "at_ms", 0))
        (older_lens if at_ms < cutoff_28d else recent_lens).extend(lens)
    if not (cur_lens := [n for c in current_cards if (n := _card_char_len(c)) > 0]):
        return ""
    if older_lens:
        base_med, rec_med = float(statistics.median(older_lens)), float(statistics.median(recent_lens + cur_lens))
    elif len(recent_lens) >= 2:
        base_med, rec_med = float(statistics.median(recent_lens)), float(statistics.median(cur_lens))
    else:
        return ""
    drifted, notice = check_median_length_drift(rec_med, base_med, warn_ratio=float(getattr(config, "median_drift_warn_ratio", 1.25)))
    return notice if drifted else ""


def compute_card_rumor_status(card_tid: str, derived_store: Any) -> str | None:
    """Return rumor verification status for a card topic, or None if no rumor observation."""
    if not card_tid or derived_store is None or not callable(getattr(derived_store, "get_topic_observations", None)):
        return None
    pairs = derived_store.get_topic_observations(card_tid)
    if not pairs or not any(obs.rumor is not None and obs.rumor.is_rumor for _seg, obs in pairs):
        return None
    verified_sources = {
        src for seg, obs in pairs if (src := (seg.source or "").strip().lower()) and (
            any(f.provenance != Provenance.REPOST for f in obs.facts)
            or any(v.provenance != Provenance.REPOST for v in obs.voices)
            or (obs.rumor is not None and not obs.rumor.single_source)
        )
    }
    return "verified_multi_source" if len(verified_sources) >= 2 else "single_source_unverified"


def _next_free_slot(prefix: str, existing_ids: set[str]) -> str:
    if prefix not in existing_ids:
        return prefix
    idx = 2
    while f"{prefix}-{idx}" in existing_ids:
        idx += 1
    return f"{prefix}-{idx}"


def resolve_pm_digest_slot(
    day_label: str,
    mode_value: str,
    now_ms: int,
    tz_offset_hours: int,
    pm_hour: int,
    existing_ids: set[str],
    *,
    force_publish: bool,
    allowed_digest_slots: set[str] | None,
) -> str | None:
    """Resolve PM digest slot id, ensuring daytime manual runs never steal the canonical -pm slot."""
    t = time.gmtime((now_ms + tz_offset_hours * 3_600_000) / 1000.0)
    current_day = f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"
    local_hour, local_min = t.tm_hour, t.tm_min
    base = f"{day_label}-{mode_value}-pm"
    if not force_publish:
        if base not in existing_ids and (allowed_digest_slots is None or base in allowed_digest_slots):
            return base
        return None
    if day_label == current_day and local_hour < pm_hour:
        return _next_free_slot(f"{day_label}-{mode_value}-manual-{local_hour:02d}{local_min:02d}", existing_ids)
    if base not in existing_ids:
        return base
    return _next_free_slot(f"{base}-plus", existing_ids)
