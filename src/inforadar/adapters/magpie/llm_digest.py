"""Real LLM Issue Digest synthesizer via MagpieClient with Gate-5 local-card isolation."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

import httpx

from inforadar.adapters.magpie.client import (
    LocalScopeCloudLeakError,
    MagpieBudgetError,
    MagpieClient,
    MagpieQuarantinedError,
    MagpieTruncationError,
)
from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.issue import Card

_RECOVERABLE_ERRORS = (
    MagpieBudgetError,
    MagpieQuarantinedError,
    MagpieTruncationError,
    httpx.HTTPError,
    ValueError,
    KeyError,
    TypeError,
    RuntimeError,
    json.JSONDecodeError,
)

_DIGEST_SYSTEM_PROMPT = (
    "你是个人信息雷达的编辑总监。请基于提供的本期非本地卡片摘要，提炼 4 到 6 条高密度中文总览要点。\n"
    "要求：\n"
    "1. 每条要点必须基于卡片中给出的事实，保留关键数字、版本号、主体名称与跨社区分歧/少数派证据。\n"
    "2. 禁止空话套话（如“本期内容丰富”“值得关注”），禁止编造卡片之外的信息。\n"
    "3. 每条控制在 40-90 个汉字以内，直接给结论与依据。\n"
    '4. 严格返回 JSON 对象：{"highlights": ["要点1", "要点2", ...]}。'
)


def _is_local_card(card: Card) -> bool:
    return card.card_id.startswith("card-local-") or "local_scope_cloud_blocked" in card.unknowns


def _clean_bullet(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    text = raw.strip().lstrip("•-*· ").strip()
    return " ".join(text.split())


def llm_synthesize_issue_digest(
    client: MagpieClient,
    cards: Sequence[Card],
    slot_label: str,
    coverage: CoverageSnapshot,
) -> str | None:
    """Synthesize 4-6 factual Chinese overview bullets from non-local cards only."""
    safe_cards = [c for c in cards if not _is_local_card(c)]
    if not safe_cards:
        return None
    payload = {
        "slot": slot_label,
        "coverage_status": coverage.overall_status.value,
        "coverage_note": coverage.receipt_line,
        "total_non_local_cards": len(safe_cards),
        "cards": [
            {
                "title": c.title,
                "tier": c.tier.value,
                "summary": c.summary[:220],
                "headcount_contrast": c.headcount_contrast,
            }
            for c in safe_cards[:25]
        ],
    }
    try:
        resp = client.complete_json(
            _DIGEST_SYSTEM_PROMPT,
            payload,
            quarantine_key=f"digest:{slot_label}",
            max_tokens=2048,
            reasoning_effort=client.resolve_effort("low"),
        )
    except LocalScopeCloudLeakError:
        raise
    except _RECOVERABLE_ERRORS:
        return None

    raw_highlights = resp.get("highlights")
    if not isinstance(raw_highlights, list):
        return None
    bullets = [b for b in (_clean_bullet(item) for item in raw_highlights) if b][:6]
    if not bullets:
        return None
    return "\n".join(f"• {b}" for b in bullets)
