"""Pure-domain dynamic reasoning effort selection policies (stdlib only)."""

from __future__ import annotations

from collections.abc import Sequence

EFFORT_LADDER: tuple[str, ...] = ("none", "low", "medium", "high", "max")
_EFFORT_RANK: dict[str, int] = {lvl: idx for idx, lvl in enumerate(EFFORT_LADDER)}

_DEBATE_CUES: tuple[str, ...] = (
    "反方", "但是", "然而", "争议", "辟谣", "谣言", "反转", "不同意",
    "打脸", "假消息", "误传", "质疑", "驳斥", "相反", "实测对比", " vs ",
)

_ASK_DEEP_KEYWORDS: tuple[str, ...] = (
    "对比", "分析", "原因", "风险", "分歧", "总结", "区别", "怎么看",
    "值不值", "趋势", "评估", "为什么", "差异", "争议", "compare", "why",
)


def clamp_effort(target: str, available_levels: Sequence[str] = ()) -> str:
    """Return target effort, clamping to the nearest supported level when provided."""
    norm = (target or "low").strip().lower()
    if not available_levels:
        return norm
    avail = [str(lvl).strip().lower() for lvl in available_levels if str(lvl).strip()]
    if not avail:
        return norm
    if norm in avail:
        return norm
    target_rank = _EFFORT_RANK.get(norm, 1)
    return min(avail, key=lambda lv: (abs(_EFFORT_RANK.get(lv, 1) - target_rank), _EFFORT_RANK.get(lv, 1)))


def has_debate_cues(texts: Sequence[str]) -> bool:
    """Detect objective textual cues indicating contradiction, dispute, or rebuttal."""
    for text in texts:
        low = text.lower()
        if any(cue in low for cue in _DEBATE_CUES):
            return True
    return False


def choose_read_effort(
    segments_char_total: int,
    max_seg_chars: int,
    distinct_roles: int,
    has_debate_cues: bool,
) -> str:
    """Choose BlindRead reasoning effort based on objective content complexity."""
    if (
        max_seg_chars >= 2400
        or segments_char_total >= 8000
        or (distinct_roles >= 3 and has_debate_cues)
    ):
        return "low"
    return "none"


def choose_discover_effort(pass_num: int, topic_count: int = 0) -> str:
    """Choose Topic Discovery effort: Pass 1 low, Pass 2 cross-shard merge high."""
    _ = topic_count
    return "high" if pass_num >= 2 else "low"


def choose_synthesize_effort(
    tier: str,
    dispute_count: int,
    has_counterclaim: bool,
    community_count: int,
) -> str:
    """Choose card synthesis effort based on card tier and multi-community dispute load."""
    t_low = (tier or "brief").strip().lower()
    if t_low in {"panorama", "correction"}:
        return "high"
    if community_count >= 2 and (dispute_count >= 1 or has_counterclaim):
        return "high"
    if t_low == "integrated":
        return "medium"
    return "low"


def choose_ask_effort(
    query: str,
    hit_count: int,
    distinct_sources: int,
    has_dispute: bool,
    requested_effort: str = "auto",
    available_levels: Sequence[str] = (),
) -> str:
    """Choose Ask Radar effort honoring explicit Magpie levels or dynamic auto mode."""
    req = (requested_effort or "auto").strip().lower()
    if req not in {"", "auto"}:
        if req == "fast":
            return clamp_effort("low", available_levels)
        if req == "deep":
            return clamp_effort("high", available_levels)
        return clamp_effort(req, available_levels)

    q_low = (query or "").lower()
    needs_deep = (
        distinct_sources >= 3
        or hit_count >= 12
        or has_dispute
        or any(kw in q_low for kw in _ASK_DEEP_KEYWORDS)
    )
    return clamp_effort("high" if needs_deep else "low", available_levels)
