"""Helpers for identity derivation and semantic 1->N splitting of over-adsorbed topics."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence

from inforadar.contracts.observation import Observation
from inforadar.contracts.topic import Topic, TopicIdentity
from inforadar.domain.lifecycle import is_substantive_observation, split_topic

_GENERIC_SUBJECTS = frozenset({"", "未命名议题", "general", "综合"})


def derive_obs_identity(obs: Observation) -> TopicIdentity:
    """Derive a normalized 5-tuple TopicIdentity from an Observation."""
    subject = ""
    event = ""
    question = ""
    dispute_hint = next((v.dispute.strip() for v in obs.voices if v.dispute.strip()), "")
    for f in obs.facts:
        if f.subject.strip():
            subject = f.subject.strip()
        if f.claim.strip():
            event = (dispute_hint or f.claim.strip())[:48]
            question = f"{subject or event} 的核心实测事实与边界条件是什么？"
            break
    if not subject and obs.voices:
        v = obs.voices[0]
        subject = (v.dispute or v.position).strip()[:32]
        event = (dispute_hint or v.position.strip())[:48]
        question = f"关于 {subject}：{v.dispute or v.position} 存在哪些实质分歧？"
    if not subject and obs.alert and obs.alert.subject:
        subject = obs.alert.subject.strip()
        event = obs.alert.reason.strip()[:48] or obs.alert.category
        question = f"{subject} 风险事件的影响范围与处置方案是什么？"
    if not subject and obs.rumor and obs.rumor.claim:
        subject = obs.rumor.claim.strip()[:24]
        event = "单源初报待核实"
        question = f"{subject} 是否能被多源独立复现？"
    return TopicIdentity(
        subject=subject or "未命名议题",
        event=event or "最新进展",
        version="",
        phase="initial",
        central_question=question or "该议题的核心事实与各社区判断是什么？",
    )


def _norm_subject(subject: str) -> str:
    return " ".join(subject.strip().lower().split())


def try_split_over_adsorbed_topic(
    topic: Topic,
    observations: Sequence[Observation],
    now_ms: int,
) -> tuple[tuple[Topic, ...], dict[str, str]] | None:
    """Split an over-adsorbed topic 1->N when >=2 distinct subjects each have >=2 substantive obs."""
    sub_groups: dict[str, list[tuple[Observation, TopicIdentity]]] = defaultdict(list)
    for obs in observations:
        if not is_substantive_observation(obs):
            continue
        ident = derive_obs_identity(obs)
        norm = _norm_subject(ident.subject)
        if norm in _GENERIC_SUBJECTS:
            continue
        sub_groups[norm].append((obs, ident))

    qualifying = [
        (norm, items)
        for norm, items in sorted(sub_groups.items(), key=lambda kv: (-len(kv[1]), kv[0]))
        if len(items) >= 2
    ]
    if len(qualifying) < 2:
        return None

    sub_identities = [items[0][1] for _norm, items in qualifying]
    children = split_topic(topic, sub_identities, now_ms)
    norm_to_tid = {norm: child.tid for (norm, _items), child in zip(qualifying, children)}

    obs_to_child: dict[str, str] = {}
    for obs in observations:
        norm = _norm_subject(derive_obs_identity(obs).subject)
        if norm in norm_to_tid:
            obs_to_child[obs.obs_id] = norm_to_tid[norm]
    return children, obs_to_child
