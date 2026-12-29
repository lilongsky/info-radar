"""Usecase: read-only V1 preference merge and declarative constitution-to-intent sync."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from inforadar.contracts.intent import IntentRecord
from inforadar.domain.preference import resolve_active_intents
from inforadar.domain.selection import parse_v1_constitution_to_intents
from inforadar.usecases.match import match_observations

_SECTION_PRIORITY = "优先收录"
_SECTION_DEMOTE = "降低频率"
_SECTION_EXCLUDE = "排除"
_SECTION_RECENT = "最近反馈整理"
_KNOWN_SECTIONS = (_SECTION_PRIORITY, _SECTION_DEMOTE, _SECTION_EXCLUDE, _SECTION_RECENT)

_CONSTITUTION_TARGET_RE = re.compile(r"^(?:positive|exclude|demote):custom_[0-9a-f]{8}$")
_DEMOTE_HINTS = ("降频", "降低频率", "降低权重", "少看", "弱化")
_EXCLUDE_HINTS = ("排除", "不进日报", "不进入日报", "仅过滤", "仅针对", "明确负向", "屏蔽")
_CAVEAT_SPLIT_RE = re.compile(r"[；;。]+")
_CAVEAT_SKIP_TOKENS = ("不扩展为", "不据此", "仍可正常收录", "非硬规则")

_KNOWN_PREFERENCE_RULES: dict[str, tuple[str, str]] = {
    "ai-frontier-breakthroughs": (_SECTION_PRIORITY, "AI 前沿突破；大模型；第三方模型评估；安全评估；密码学；后量子；机器人操控"),
    "llm-dev-workflow-practice": (_SECTION_PRIORITY, "大模型开发实践；多模型协作；Agent；提示词；上下文传递；CLI；额度实测"),
    "hardware-hands-on": (_SECTION_PRIORITY, "硬件实测；iPhone；iOS；刷机；Root；模块；HyperOS；路由器；酷安主题"),
    "macro-finance-explainer": (_SECTION_PRIORITY, "宏观金融；银行理财；净值回撤；R1；R2；存款利率；债市；体制内；投资经验"),
    "knowledge-property-career": (_SECTION_PRIORITY, "专利代理师；专利审查；专利复审；知识产权"),
    "gaming-news-deprioritize": (_SECTION_DEMOTE, "游戏新闻；联动皮肤；赛事八卦；游戏流水；二游爆料"),
    "transit-api-outage-exclusion": (_SECTION_EXCLUDE, "packyAPI；packyCode"),
    "narrow-noise-filter": (_SECTION_EXCLUDE, "限时大促；加量不加价；这是广告；无文字壁纸；二手机出售；泛体检；体检发现；保险续保"),
    "medical-common-sense-filter": (_SECTION_EXCLUDE, "泛体检；体检发现；体检某指标异常别慌"),
}


def _parse_frontmatter(raw_text: str) -> tuple[dict[str, Any], str]:
    normalized = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    if not normalized.startswith("---\n"):
        return {}, normalized.strip()
    end_idx = normalized.find("\n---", 4)
    if end_idx == -1:
        return {}, normalized.strip()
    fm_text = normalized[4:end_idx]
    body_start = normalized.find("\n", end_idx + 4)
    body = normalized[body_start + 1 :].strip() if body_start != -1 else ""
    try:
        loaded = yaml.safe_load(fm_text)
    except yaml.YAMLError:
        loaded = None
    return (loaded if isinstance(loaded, dict) else {}), body


def _parse_constitution_sections(markdown_text: str) -> dict[str, list[str]]:
    sections: dict[str, list[str]] = {name: [] for name in _KNOWN_SECTIONS}
    current = ""
    for raw_line in markdown_text.splitlines():
        line = raw_line.strip()
        if line.startswith("## "):
            header = line[3:].strip()
            current = header if header in sections else ""
            continue
        if current and (line.startswith("- ") or line.startswith("* ")):
            bullet = line[2:].strip()
            if bullet:
                sections[current].append(bullet)
    return sections


def _append_unique(items: list[str], bullet: str) -> None:
    norm = " ".join(bullet.lower().split())
    if not norm:
        return
    if any(" ".join(existing.lower().split()) == norm for existing in items):
        return
    items.append(bullet)


def _infer_unknown_section(title: str, description: str, body: str) -> str:
    head = f"{title}\n{description}"
    if any(tok in head for tok in _EXCLUDE_HINTS):
        return _SECTION_EXCLUDE
    if any(tok in head for tok in _DEMOTE_HINTS):
        return _SECTION_DEMOTE
    if any(tok in body[:200] for tok in _EXCLUDE_HINTS):
        return _SECTION_EXCLUDE
    if any(tok in body[:200] for tok in _DEMOTE_HINTS):
        return _SECTION_DEMOTE
    return _SECTION_PRIORITY


def _format_unknown_bullet(title: str, description: str) -> str:
    parts: list[str] = []
    if title:
        parts.append(title.strip())
    if description:
        for clause in _CAVEAT_SPLIT_RE.split(description):
            c = clause.strip()
            if not c or any(tok in c for tok in _CAVEAT_SKIP_TOKENS):
                continue
            if c != title.strip():
                parts.append(c)
            if len(parts) >= 3:
                break
    return "；".join(parts)


def merge_v1_preferences_into_constitution(
    v1_constitution_path: Path,
    v1_memory_dir: Path | None = None,
) -> str:
    """Read V1 constitution.md and active memory/preferences/*.md read-only and merge."""
    base_text = ""
    if v1_constitution_path.is_file():
        base_text = v1_constitution_path.read_text(encoding="utf-8", errors="replace")

    mem_root = v1_memory_dir if v1_memory_dir is not None else (v1_constitution_path.parent / "memory")
    prefs_dir = mem_root / "preferences"
    if not prefs_dir.is_dir():
        return base_text

    active_prefs: list[tuple[dict[str, Any], str]] = []
    for md_path in sorted(prefs_dir.glob("*.md")):
        if not md_path.is_file():
            continue
        meta, body = _parse_frontmatter(md_path.read_text(encoding="utf-8", errors="replace"))
        status = str(meta.get("status") or "").strip().lower()
        if status != "active":
            continue
        active_prefs.append((meta, body))

    if not active_prefs:
        return base_text

    sections = _parse_constitution_sections(base_text)
    for meta, body in active_prefs:
        slug = str(meta.get("slug") or "").strip().lower()
        if slug in _KNOWN_PREFERENCE_RULES:
            sec_name, bullet = _KNOWN_PREFERENCE_RULES[slug]
            _append_unique(sections[sec_name], bullet)
            continue
        title = str(meta.get("title") or "").strip()
        description = str(meta.get("description") or "").strip()
        sec_name = _infer_unknown_section(title, description, body)
        bullet = _format_unknown_bullet(title, description)
        if bullet:
            _append_unique(sections[sec_name], bullet)

    out = [
        "# 个人兴趣宪法",
        "",
        "记录你希望日报优先收录、降低频率或排除的内容。",
        "",
    ]
    for sec_name in _KNOWN_SECTIONS:
        out.append(f"## {sec_name}")
        out.append("")
        for bullet in sections[sec_name]:
            out.append(f"- {bullet}")
        if sections[sec_name]:
            out.append("")
    return "\n".join(out).rstrip() + "\n"


def sync_constitution_to_intents(
    radar_store: Any,
    derived_store: Any,
    clock: Any,
    markdown_text: str,
    owner: str = "user",
) -> dict[str, int | bool]:
    """Declaratively sync constitution markdown into custom_* IntentRecords."""
    now_ms = int(clock.now_ms())
    parsed = parse_v1_constitution_to_intents(markdown_text, now_ms=now_ms, owner=owner)
    raw_active = radar_store.load_active_intents(owner, now_ms)
    active = resolve_active_intents(raw_active, now_ms)

    active_custom = [r for r in active if _CONSTITUTION_TARGET_RE.fullmatch(r.target)]
    parsed_keys = {(r.kind, r.target, r.value) for r in parsed}
    active_keys = {(r.kind, r.target, r.value) for r in active_custom}

    retired = 0
    for old in active_custom:
        if (old.kind, old.target, old.value) in parsed_keys:
            continue
        radar_store.append_intent(IntentRecord(
            owner=owner, target=old.target, kind=old.kind,
            at_ms=max(now_ms, old.at_ms), supersedes=old.i, value=None,
        ))
        retired += 1

    imported = 0
    skipped = 0
    for rec in parsed:
        if (rec.kind, rec.target, rec.value) in active_keys:
            skipped += 1
            continue
        radar_store.append_intent(rec)
        imported += 1

    matches_recorded = 0
    if derived_store is not None:
        rep = match_observations(radar_store, derived_store, clock, owner=owner)
        matches_recorded = int(rep.matches_recorded)

    return {
        "imported": imported,
        "retired": retired,
        "skipped": skipped,
        "total_parsed": len(parsed),
        "matches_recorded": matches_recorded,
        "triggered_reread": False,
    }
