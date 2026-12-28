"""Provenance deduplication, denominator/setting separation, and role attribution."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.observation import Fact, Provenance, SpeakerRole, Voice

_SPACE_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class ProvenanceRecord:
    """Normalized item used for same-origin repost deduplication vs independent counting."""

    artifact_a: int
    channel: str
    provenance: Provenance = Provenance.FIRSTHAND
    canonical_url: str | None = None
    media_sha256: str | None = None
    phash: str | None = None
    quote: str = ""
    canonical_origin: str | None = None


@dataclass(frozen=True)
class DeduplicationReport:
    """Result of separating independent reproductions from same-source reposts."""

    independent_repro_count: int
    repost_count: int
    cluster_ids: tuple[str, ...]
    artifact_to_cluster: dict[int, str]


def phash_hamming_distance(a: str | None, b: str | None) -> int | None:
    """Compute Hamming distance between two hex pHashes, or None if incomparable."""
    if not a or not b or len(a) != len(b):
        return None
    try:
        va = int(a, 16)
        vb = int(b, 16)
    except ValueError:
        return None
    return (va ^ vb).bit_count()


def quote_bigram_similarity(a: str, b: str) -> float:
    """Compute deterministic character-bigram Jaccard similarity between two quotes."""
    na = _SPACE_RE.sub("", a).lower()
    nb = _SPACE_RE.sub("", b).lower()
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    if len(na) < 2 or len(nb) < 2:
        return 0.0
    grams_a = {na[i : i + 2] for i in range(len(na) - 1)}
    grams_b = {nb[i : i + 2] for i in range(len(nb) - 1)}
    union = grams_a | grams_b
    return len(grams_a & grams_b) / len(union) if union else 0.0


def _same_origin(
    item: ProvenanceRecord,
    anchor: ProvenanceRecord,
    phash_max_hamming: int,
    quote_sim_threshold: float,
) -> bool:
    if item.canonical_url and anchor.canonical_url and item.canonical_url == anchor.canonical_url:
        return True
    if item.media_sha256 and anchor.media_sha256 and item.media_sha256 == anchor.media_sha256:
        return True
    if item.canonical_origin and anchor.canonical_origin:
        if item.canonical_origin == anchor.canonical_origin:
            return True
    dist = phash_hamming_distance(item.phash, anchor.phash)
    if dist is not None and dist <= phash_max_hamming:
        return True
    if len(item.quote.strip()) >= 10 and len(anchor.quote.strip()) >= 10:
        if quote_bigram_similarity(item.quote, anchor.quote) >= quote_sim_threshold:
            return True
    return False


def deduplicate_reproductions(
    items: Sequence[ProvenanceRecord],
    phash_max_hamming: int = 4,
    quote_sim_threshold: float = 0.85,
) -> DeduplicationReport:
    """Cluster reposts by URL/SHA256/pHash/quote similarity and count independent repros."""
    clusters: list[list[ProvenanceRecord]] = []
    for item in items:
        matched_cluster: list[ProvenanceRecord] | None = None
        for cluster in clusters:
            if any(
                _same_origin(item, anchor, phash_max_hamming, quote_sim_threshold)
                for anchor in cluster
            ):
                matched_cluster = cluster
                break
        if matched_cluster is not None:
            matched_cluster.append(item)
        else:
            clusters.append([item])

    independent_count = 0
    repost_count = 0
    cluster_ids: list[str] = []
    artifact_to_cluster: dict[int, str] = {}

    for idx, cluster in enumerate(clusters):
        cid = f"origin-{idx + 1}"
        cluster_ids.append(cid)
        has_primary = any(rec.provenance != Provenance.REPOST for rec in cluster)
        if has_primary:
            independent_count += 1
            repost_count += len(cluster) - 1
        else:
            repost_count += len(cluster)
        for rec in cluster:
            artifact_to_cluster[rec.artifact_a] = cid

    return DeduplicationReport(
        independent_repro_count=independent_count,
        repost_count=repost_count,
        cluster_ids=tuple(cluster_ids),
        artifact_to_cluster=artifact_to_cluster,
    )


def denominator_bucket_key(fact: Fact) -> str:
    """Build a canonical denominator/setting key preventing incomparable metric merging."""
    setting = _SPACE_RE.sub(" ", (fact.setting or "unspecified")).strip().lower()
    unit = _SPACE_RE.sub(" ", (fact.unit or "")).strip().lower()
    subject = _SPACE_RE.sub(" ", fact.subject).strip().lower()
    return f"{subject}|{unit}|{setting}"


def are_facts_comparable(a: Fact, b: Fact) -> bool:
    """Return True only if two Facts share denominator/setting/unit conditions."""
    set_a = (a.setting or "").strip().lower()
    set_b = (b.setting or "").strip().lower()
    if set_a != set_b:
        return False
    unit_a = (a.unit or "").strip().lower()
    unit_b = (b.unit or "").strip().lower()
    if unit_a != unit_b:
        return False
    return True


def group_facts_by_denominator(facts: Sequence[Fact]) -> dict[str, tuple[Fact, ...]]:
    """Partition Facts into non-mergeable denominator/setting groups."""
    grouped: dict[str, list[Fact]] = defaultdict(list)
    for fact in facts:
        grouped[denominator_bucket_key(fact)].append(fact)
    return {key: tuple(vals) for key, vals in grouped.items()}


def group_voices_by_speaker_role(
    voices: Sequence[Voice],
) -> dict[SpeakerRole, tuple[Voice, ...]]:
    """Group voices strictly by their SpeakerRole without cross-role leakage."""
    grouped: dict[SpeakerRole, list[Voice]] = defaultdict(list)
    for voice in voices:
        grouped[voice.speaker_role].append(voice)
    return {role: tuple(vals) for role, vals in grouped.items()}


def has_role_misattribution(
    attributed_role: SpeakerRole | str,
    actual_segment_roles: Sequence[str],
) -> bool:
    """Detect whether an attributed speaker role contradicts actual segment speaker roles."""
    if not actual_segment_roles:
        return False
    role_val = attributed_role.value if isinstance(attributed_role, SpeakerRole) else attributed_role
    return role_val not in set(actual_segment_roles)
