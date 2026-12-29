"""Pure-domain topic selection, diversity quotas, and V1 constitution parsing."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.config import RuntimeConfig
from inforadar.contracts.intent import IntentKind, IntentMatch, IntentRecord

_NEGATIVE_TARGET_TOKENS = ("exclude", "block", "demote", "neg:", "negative:", "排除", "降频", "负向", "屏蔽")
_QUOTED_OR_SPLIT_RE = re.compile(r"[；;、,，/]+")
_SUB_KW_SPLIT_RE = re.compile(r"[：:——（()）与和及]+")
_LEADING_NOISE_RE = re.compile(r"^(?:手动高亮强正向[：:]|note[：:]|不要|仅过滤|仅针对)+", re.IGNORECASE)
_TRAILING_NOISE_RE = re.compile(
    r"(?:属明确负向|属强正向|属正向|属关注|相关正向|自身故障不进日报|不进入日报|不进日报)+$"
)
_TRIM_WRAP_CHARS = " \t\r\n*“”\"'‘’。；;、,，"
_FILLER_TOKENS = frozenset({"相关", "内容", "讨论", "问题"})


def _clean_keyword_phrase(raw: str) -> str:
    text = raw.strip(_TRIM_WRAP_CHARS)
    while text:
        prev = text
        text = _LEADING_NOISE_RE.sub("", text).strip(_TRIM_WRAP_CHARS)
        text = _TRAILING_NOISE_RE.sub("", text).strip(_TRIM_WRAP_CHARS)
        if text == prev:
            break
    return text


def _extract_constitution_keywords(body: str) -> list[str]:
    """Keep original split phrases and append cleaned atomic sub-keywords."""
    keywords: list[str] = []
    seen: set[str] = set()

    def _add(tok: str) -> None:
        if tok and tok not in seen:
            seen.add(tok)
            keywords.append(tok)

    raw_phrases = [p.strip() for p in _QUOTED_OR_SPLIT_RE.split(body) if p.strip()]
    for phrase in raw_phrases:
        _add(phrase)
        cleaned = _clean_keyword_phrase(phrase)
        if len(cleaned) >= 2 and cleaned not in _FILLER_TOKENS:
            _add(cleaned)
        for sub in _SUB_KW_SPLIT_RE.split(cleaned or phrase):
            sub_clean = _clean_keyword_phrase(sub)
            if len(sub_clean) >= 2 and sub_clean not in _FILLER_TOKENS:
                _add(sub_clean)
    return keywords


@dataclass(frozen=True)
class TopicSelectionCandidate:
    """Pure scoring snapshot for a topic before card synthesis."""

    tid: str
    sources: tuple[str, ...]
    channels: tuple[str, ...]
    community_count: int
    obs_count: int
    has_alert: bool = False
    alert_severity: str = "high"
    has_rumor: bool = False
    has_watch_match: bool = False
    positive_match_score: float = 0.0
    negative_match_score: float = 0.0
    dispute_count: int = 0
    has_required_counterclaim: bool = False
    latest_ms: int = 0


def is_critical_alert(c: TopicSelectionCandidate) -> bool:
    """Return True only for high/critical alerts eligible for quota bypass."""
    return c.has_alert and c.alert_severity.strip().lower() in {"high", "critical"}


def is_negative_intent_match(match: IntentMatch) -> bool:
    """Return True if an IntentMatch represents an exclusion/demotion signal."""
    if match.kind == IntentKind.BOUNDARY:
        return True
    target_low = match.target.lower()
    return any(tok in target_low for tok in _NEGATIVE_TARGET_TOKENS)


def score_topic_candidate(c: TopicSelectionCandidate) -> float:
    """Score a topic candidate while enforcing Invariant #5 (alert/watch immunity)."""
    score = 0.0
    if c.has_watch_match:
        score += 100.0
    if is_critical_alert(c):
        score += 80.0
    elif c.has_alert:
        score += 35.0
    if c.positive_match_score > 0.0:
        score += 45.0 * min(2.0, c.positive_match_score)

    distinct_sources = len(set(s for s in c.sources if s))
    if distinct_sources >= 3:
        score += 40.0
    elif distinct_sources == 2:
        score += 25.0

    if c.dispute_count > 0 or c.has_required_counterclaim:
        score += 18.0
    if c.has_rumor:
        score += 10.0

    score += min(12.0, math.log1p(max(0, c.obs_count)) * 4.0)

    if c.negative_match_score > 0.0 and not c.has_alert and not c.has_watch_match:
        score -= 35.0 * min(1.5, c.negative_match_score)
    return score


def select_topics_for_issue(
    candidates: Sequence[TopicSelectionCandidate],
    config: RuntimeConfig,
) -> tuple[str, ...]:
    """Pick and rank topic IDs by priority score with source/channel diversity quotas.

    Invariant #1: only ranks whole topics; never strips voices inside a topic.
    Invariant #5: alert and watch topics are immune to negative suppression and caps.
    """
    if not candidates:
        return ()

    max_cards = max(1, int(config.max_cards_per_issue))
    score_key = lambda c: (-score_topic_candidate(c), -c.latest_ms, c.tid)
    scored = sorted(candidates, key=score_key)
    mandatory_key = lambda c: (not c.has_watch_match, c.alert_severity.strip().lower() != "critical", -score_topic_candidate(c), -c.latest_ms, c.tid)
    mandatory = sorted((c for c in scored if is_critical_alert(c) or c.has_watch_match), key=mandatory_key)
    ordinary = [c for c in scored if not (is_critical_alert(c) or c.has_watch_match)]
    remaining_slots = max(0, max_cards - len(mandatory))
    if remaining_slots == 0 or not ordinary:
        return tuple(c.tid for c in mandatory)

    all_sources = {s for c in scored for s in c.sources if s}
    apply_quotas = len(all_sources) >= 2 and max_cards >= 6
    if not apply_quotas:
        combined = sorted(mandatory + ordinary[:remaining_slots], key=score_key)
        return tuple(c.tid for c in combined)

    src_cap = max(1, int(max_cards * config.max_source_share))
    ch_cap = max(1, int(config.max_channel_cards))
    src_counts: dict[str, int] = {}
    ch_counts: dict[str, int] = {}
    for c in mandatory:
        if c.sources and c.sources[0]:
            src_counts[c.sources[0]] = src_counts.get(c.sources[0], 0) + 1
        if c.channels and c.channels[0]:
            ch_counts[c.channels[0]] = ch_counts.get(c.channels[0], 0) + 1

    selected_ord: list[TopicSelectionCandidate] = []
    deferred: list[TopicSelectionCandidate] = []
    for c in ordinary:
        if len(selected_ord) >= remaining_slots:
            break
        primary_src = c.sources[0] if c.sources else ""
        primary_ch = c.channels[0] if c.channels else ""
        if (primary_src and src_counts.get(primary_src, 0) >= src_cap) or (
            primary_ch and ch_counts.get(primary_ch, 0) >= ch_cap
        ):
            deferred.append(c)
            continue
        selected_ord.append(c)
        if primary_src:
            src_counts[primary_src] = src_counts.get(primary_src, 0) + 1
        if primary_ch:
            ch_counts[primary_ch] = ch_counts.get(primary_ch, 0) + 1

    if len(selected_ord) < remaining_slots and deferred:
        selected_ord.extend(deferred[: remaining_slots - len(selected_ord)])

    combined = sorted(mandatory + selected_ord, key=score_key)
    return tuple(c.tid for c in combined)


def filter_active_matches(
    matches: Sequence[IntentMatch],
    active_intents: Sequence[IntentRecord],
) -> tuple[IntentMatch, ...]:
    """Drop matches whose underlying rule/watch is expired or superseded."""
    active_rule_ids = {r.i for r in active_intents if r.kind != IntentKind.WATCH and r.i is not None}
    active_watch_targets = {r.target for r in active_intents if r.kind == IntentKind.WATCH}
    return tuple(
        m for m in matches
        if (m.target in active_watch_targets if m.kind == IntentKind.WATCH else (m.intent_i is not None and m.intent_i in active_rule_ids))
    )


def aggregate_match_signals(
    obs_ids: Sequence[str],
    matches_by_obs: dict[str, list[IntentMatch]],
) -> tuple[bool, float, float]:
    """Aggregate (has_watch_match, positive_score, negative_score) for a topic's obs_ids."""
    has_watch = False
    pos_score = 0.0
    neg_score = 0.0
    for oid in obs_ids:
        for m in matches_by_obs.get(oid, ()):
            if not m.matched:
                continue
            if m.kind == IntentKind.WATCH:
                has_watch = True
            elif is_negative_intent_match(m):
                neg_score += m.score
            else:
                pos_score += m.score
    return has_watch, pos_score, neg_score


def parse_v1_constitution_to_intents(
    markdown_text: str,
    *,
    now_ms: int,
    owner: str = "user",
) -> tuple[IntentRecord, ...]:
    """Parse V1 constitution markdown into polarity-isolated, stable-ID IntentRecords."""
    pos_clauses: list[str] = []
    neg_clauses: list[str] = []
    custom_bullets: list[tuple[IntentKind, str, str]] = []
    section = ""
    _neg_markers = ("负向", "排除", "不进日报", "降频", "广告")
    for raw_line in markdown_text.splitlines():
        line = raw_line.strip()
        if line.startswith("## "):
            section = line[3:].strip()
            continue
        if not (line.startswith("- ") or line.startswith("* ")):
            continue
        body = line[2:].strip()
        if not body:
            continue
        if section == "优先收录":
            pos_clauses.append(body)
            custom_bullets.append((IntentKind.RULE, "positive:custom_", body))
        elif section == "排除":
            neg_clauses.append(body)
            custom_bullets.append((IntentKind.BOUNDARY, "exclude:custom_", body))
        elif section == "降低频率":
            neg_clauses.append(body)
            custom_bullets.append((IntentKind.RULE, "demote:custom_", body))
        elif section == "最近反馈整理":
            if "非硬规则" in body or "统计倾向" in body:
                continue
            for clause in re.split(r"[；;。]+", body):
                c = clause.strip()
                if not c:
                    continue
                if any(m in c for m in _neg_markers):
                    neg_clauses.append(c)
                    custom_bullets.append((IntentKind.BOUNDARY, "exclude:custom_", c))
                else:
                    pos_clauses.append(c)
                    custom_bullets.append((IntentKind.RULE, "positive:custom_", c))

    records: list[IntentRecord] = []
    seen_targets: set[str] = set()
    for kind, prefix, body in custom_bullets:
        kws = _extract_constitution_keywords(body)
        if not kws:
            continue
        norm = " ".join(body.lower().split())
        digest = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:8]
        target = f"{prefix}{digest}"
        if target in seen_targets:
            continue
        seen_targets.add(target)
        value = json.dumps({"keywords": kws}, ensure_ascii=False, separators=(",", ":"))
        records.append(IntentRecord(owner=owner, target=target, kind=kind, at_ms=now_ms, value=value))

    return tuple(records)
