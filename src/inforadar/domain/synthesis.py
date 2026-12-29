"""Dispute x Community matrix, bidirectional counterclaims, adaptive tiers, compression."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Mapping, Sequence

from inforadar.contracts.evidence import Counterclaim, DisputeEntry, EvidenceCitation, Statement
from inforadar.contracts.issue import Card, CardTier
from inforadar.contracts.observation import EvidenceKind, Observation, Provenance, SpeakerRole, Voice
from inforadar.domain.provenance import quote_bigram_similarity

_SUBSTANTIATED_KINDS = frozenset(
    {
        EvidenceKind.BENCHMARK,
        EvidenceKind.MEASUREMENT,
        EvidenceKind.REPRO,
        EvidenceKind.METHODOLOGY,
    }
)
_NUMBER_TOKEN_RE = re.compile(r"\d+(?:\.\d+)?(?:\s*(?:%|°C|℃|W|V|A|G|GB|TB|ms|s|x|倍|万x|dBA|Hz|Mbps|Gbps|小时|分钟|元|人))?")
_FILLER_CLAUSES_RE = re.compile(r"(?:众所周知|值得一提的是|总而言之|从某种意义上来说|总体来看)[，,、]?\s*")
_TOKEN_ALNUM_RE = re.compile(r"[a-z0-9]{2,}")
_TOKEN_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]{2,}")


def _position_tokens(text: str) -> set[str]:
    low = text.lower()
    tokens: set[str] = set(_TOKEN_ALNUM_RE.findall(low))
    for run in _TOKEN_CJK_RE.findall(low):
        tokens.update(run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def _is_substantiated(voice: Voice) -> bool:
    if voice.provenance == Provenance.REPOST:
        return False
    if voice.evidence_kind in _SUBSTANTIATED_KINDS:
        return bool(voice.rationale.strip() or voice.quote.strip())
    if voice.evidence_kind == EvidenceKind.ANECDOTE and voice.provenance == Provenance.FIRSTHAND:
        return bool(voice.rationale.strip() and voice.quote.strip())
    return False


def _deduplicate_voices(voices: Sequence[Voice]) -> list[Voice]:
    """Drop same-origin reposts so copied screenshots never inflate supporter counts."""
    kept: list[Voice] = []
    seen_origins: set[str] = set()
    for v in voices:
        if v.provenance == Provenance.REPOST:
            continue
        if v.canonical_origin:
            if v.canonical_origin in seen_origins:
                continue
            seen_origins.add(v.canonical_origin)
        if v.quote and any(
            k.quote and quote_bigram_similarity(v.quote, k.quote) >= 0.90 for k in kept
        ):
            continue
        kept.append(v)
    return kept


def build_dispute_matrix(
    observations: Sequence[Observation],
    segment_to_community: Mapping[str, str] | None = None,
    segment_to_artifact: Mapping[str, int] | None = None,
    tid: str = "topic",
) -> tuple[DisputeEntry, ...]:
    """Aggregate deduplicated Voices into a Dispute x Community matrix with counterclaims."""
    by_dispute: dict[str, list[tuple[Observation, Voice]]] = defaultdict(list)
    unkeyed_clusters: list[tuple[set[str], str, list[tuple[Observation, Voice]]]] = []
    for obs in observations:
        for voice in obs.voices:
            raw_key = voice.dispute.strip()
            if raw_key:
                by_dispute[raw_key].append((obs, voice))
                continue
            toks = _position_tokens(voice.position)
            placed = False
            if toks:
                for cluster_toks, _ckey, cluster_items in unkeyed_clusters:
                    if len(toks & cluster_toks) >= 2:
                        cluster_toks.update(toks)
                        cluster_items.append((obs, voice))
                        placed = True
                        break
            if not placed:
                unkeyed_clusters.append((set(toks), f"stance:{len(unkeyed_clusters) + 1}", [(obs, voice)]))
    for _toks, ckey, citems in unkeyed_clusters:
        by_dispute["stance" if len(unkeyed_clusters) == 1 else ckey].extend(citems)

    entries: list[DisputeEntry] = []
    for dispute_idx, (dispute_key, items) in enumerate(by_dispute.items()):
        deduped_voices = _deduplicate_voices([v for _, v in items])
        if not deduped_voices:
            continue

        pos_groups: dict[str, list[Voice]] = defaultdict(list)
        comm_counts: dict[str, int] = defaultdict(int)
        settings: set[str] = set()

        voice_to_obs = {id(v): obs for obs, v in items}
        for v in deduped_voices:
            pos_groups[v.position.strip() or "neutral"].append(v)
            if v.setting:
                settings.add(v.setting.strip())
            obs = voice_to_obs.get(id(v))
            if obs and segment_to_community and obs.segment_id in segment_to_community:
                comm_counts[segment_to_community[obs.segment_id]] += 1
            else:
                comm_counts[v.speaker_role.value] += 1

        ranked = sorted(pos_groups.items(), key=lambda kv: (-len(kv[1]), kv[0]))
        maj_pos, maj_voices = ranked[0]
        maj_count = len(maj_voices)

        min_pos: str | None = None
        min_count = 0
        counterclaims: list[Counterclaim] = []

        if len(ranked) >= 2:
            min_pos, min_voices = ranked[1]
            min_count = len(min_voices)
            for pos_name, group_voices in ranked[1:]:
                sub_voices = [v for v in group_voices if _is_substantiated(v)]
                if not sub_voices:
                    continue
                rep = sub_voices[0]
                obs = voice_to_obs.get(id(rep))
                art_a = (
                    segment_to_artifact.get(obs.segment_id, 0)
                    if obs and segment_to_artifact
                    else 0
                )
                cc_id = f"cc-{dispute_idx + 1}-{len(counterclaims) + 1}"
                cit = EvidenceCitation(
                    sid=f"s-{cc_id}",
                    tid=tid,
                    a=art_a,
                    span=rep.span or "0:1",
                    quote=rep.quote or rep.rationale,
                    speaker_role=rep.speaker_role.value,
                    provenance=rep.provenance.value,
                )
                counterclaims.append(
                    Counterclaim(
                        id=cc_id,
                        dispute=dispute_key,
                        position=pos_name,
                        rationale=rep.rationale or rep.quote,
                        evidence_kind=rep.evidence_kind.value,
                        supporter_count=max(1, len(group_voices)),
                        majority_count=max(1, maj_count),
                        citations=(cit,),
                    )
                )

        setting_diff = " vs ".join(sorted(settings)) if len(settings) >= 2 else None
        breakdown = tuple(f"{k}:{v}" for k, v in sorted(comm_counts.items()))
        entries.append(
            DisputeEntry(
                dispute=dispute_key,
                majority_position=maj_pos,
                majority_count=maj_count,
                minority_position=min_pos,
                minority_count=min_count,
                setting_difference=setting_diff,
                community_breakdown=breakdown,
                counterclaims=tuple(counterclaims),
            )
        )
    return tuple(entries)


def extract_required_counterclaims(
    disputes: Sequence[DisputeEntry],
) -> tuple[Counterclaim, ...]:
    """Symmetrically extract all substantiated minority counterclaims (praise or criticize)."""
    out: list[Counterclaim] = []
    seen_ids: set[str] = set()
    for d in disputes:
        for cc in d.counterclaims:
            if cc.id not in seen_ids:
                seen_ids.add(cc.id)
                out.append(cc)
    return tuple(out)


def _has_intra_source_debate(observations: Sequence[Observation]) -> bool:
    """True for intra-video author-vs-commenters or intra-group multi-role substantiated debate."""
    roles_with_sub: set[SpeakerRole] = set()
    group_speakers: set[str] = set()
    positions: set[str] = set()
    for obs in observations:
        for v in obs.voices:
            if not _is_substantiated(v):
                continue
            roles_with_sub.add(v.speaker_role)
            positions.add(v.position.strip().lower())
            if v.speaker_role == SpeakerRole.GROUP_MEMBER and v.speaker_id:
                group_speakers.add(v.speaker_id)
    if len(positions) < 2:
        return False
    if SpeakerRole.AUTHOR in roles_with_sub and (
        SpeakerRole.HOT_COMMENT in roles_with_sub or SpeakerRole.REPLY in roles_with_sub
    ):
        return True
    if len(group_speakers) >= 2 or len(roles_with_sub) >= 2:
        return True
    return False


def select_card_tier(
    disputes: Sequence[DisputeEntry],
    required_counterclaims: Sequence[Counterclaim],
    observations: Sequence[Observation],
    is_cross_day: bool = False,
    correction_triggered: bool = False,
) -> CardTier:
    """Select adaptive CardTier enforcing: counterclaims => minimum INTEGRATED (never FLASH)."""
    if correction_triggered:
        return CardTier.CORRECTION
    if (
        len(disputes) >= 2
        or _has_intra_source_debate(observations)
        or (is_cross_day and (len(disputes) >= 1 or len(observations) >= 2))
        or any(d.setting_difference for d in disputes)
    ):
        return CardTier.PANORAMA
    if required_counterclaims:
        return CardTier.INTEGRATED
    if len(observations) >= 2 or len(disputes) >= 1:
        return CardTier.INTEGRATED
    fact_count = sum(len(o.facts) for o in observations)
    if fact_count >= 2:
        return CardTier.BRIEF
    return CardTier.FLASH


def needs_compression(
    char_count: int,
    target_chars: int,
    trigger_ratio: float = 1.25,
) -> bool:
    """Return True only when card length exceeds target_chars * trigger_ratio (125%)."""
    return target_chars > 0 and char_count > target_chars * trigger_ratio


def _extract_protected_tokens(card: Card) -> set[str]:
    tokens = set(_NUMBER_TOKEN_RE.findall(card.summary))
    for d in card.disputes:
        if d.setting_difference:
            tokens.add(d.setting_difference)
    for cc in card.required_counterclaims:
        tokens.add(f"{cc.majority_count} 人 vs {cc.supporter_count} 人")
    return {t.strip() for t in tokens if t.strip()}


def validate_single_pass_compression(
    original: Card,
    compressed: Card,
    pass_count: int,
    target_chars: int,
) -> tuple[bool, tuple[str, ...]]:
    """Verify <=1 compression pass and zero loss of numbers, settings, or counterclaims."""
    errors: list[str] = []
    if pass_count > 1:
        errors.append(f"compression exceeded max 1 pass (pass_count={pass_count})")
    orig_cc_ids = {cc.id for cc in original.required_counterclaims}
    comp_cc_ids = {cc.id for cc in compressed.required_counterclaims}
    if not orig_cc_ids.issubset(comp_cc_ids):
        errors.append("compression dropped required_counterclaims")
    rep_ids = {s.represents_counterclaim_id for s in compressed.statements if s.represents_counterclaim_id}
    if not orig_cc_ids.issubset(rep_ids):
        errors.append("compression dropped statement representing required_counterclaim")
    if original.headcount_contrast and original.headcount_contrast not in (
        compressed.headcount_contrast + " " + compressed.summary
    ):
        errors.append("compression dropped headcount_contrast")
    for tok in _extract_protected_tokens(original):
        if tok not in compressed.summary and tok not in " ".join(s.text for s in compressed.statements):
            errors.append(f"compression dropped protected number/setting token: {tok!r}")
    if target_chars > 0 and compressed.char_count > len(original.summary) and len(original.summary) > target_chars:
        errors.append("compressed summary grew longer than original")
    return not errors, tuple(errors)


def compress_card_deterministic(
    card: Card,
    target_chars: int,
    trigger_ratio: float = 1.25,
) -> Card:
    """Perform at most 1 conservative compression pass without dropping facts/counterclaims."""
    if not needs_compression(len(card.summary), target_chars, trigger_ratio):
        return card
    trimmed = _FILLER_CLAUSES_RE.sub("", card.summary).strip()
    trimmed = re.sub(r"\s{2,}", " ", trimmed)
    candidate = card.model_copy(update={"summary": trimmed, "char_count": len(trimmed)})
    ok, _ = validate_single_pass_compression(card, candidate, pass_count=1, target_chars=target_chars)
    return candidate if ok else card


def check_median_length_drift(
    recent_median_chars: float,
    baseline_median_chars: float,
    warn_ratio: float = 1.25,
) -> tuple[bool, str]:
    """Emit end-of-issue notice when 28-day median length drifts > +25% (never truncates)."""
    if baseline_median_chars <= 0:
        return False, ""
    ratio = recent_median_chars / baseline_median_chars
    if ratio > warn_ratio:
        pct = (ratio - 1.0) * 100.0
        return (
            True,
            f"近28天刊物篇幅中位数较基线漂移 +{pct:.1f}%（{recent_median_chars:.0f} vs {baseline_median_chars:.0f} 字），建议检查合成冗长度。",
        )
    return False, ""
