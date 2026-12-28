"""Immutable blind-read observation contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class SpeakerRole(StrEnum):
    """Role of the speaker within a source artifact or segment."""

    AUTHOR = "author"
    SUBTITLE_QUOTE = "subtitle_quote"
    HOT_COMMENT = "hot_comment"
    REPLY = "reply"
    DANMAKU = "danmaku"
    GROUP_MEMBER = "group_member"
    OFFICIAL = "official"


class EvidenceKind(StrEnum):
    """Epistemic basis of a voice or claim."""

    BENCHMARK = "benchmark"
    MEASUREMENT = "measurement"
    REPRO = "repro"
    METHODOLOGY = "methodology"
    ANECDOTE = "anecdote"
    OPINION = "opinion"


class Provenance(StrEnum):
    """Directness of the claim relative to primary experience."""

    FIRSTHAND = "firsthand"
    SECONDHAND = "secondhand"
    OFFICIAL = "official"
    REPOST = "repost"


class Fact(BaseModel):
    """Structured objective claim extracted during preference-blind read."""

    model_config = STRICT_FROZEN

    claim: str
    subject: str = ""
    value: str | None = None
    unit: str | None = None
    setting: str | None = None
    provenance: Provenance = Provenance.SECONDHAND
    speaker_role: SpeakerRole = SpeakerRole.AUTHOR
    span: str = ""
    quote: str = ""


class Voice(BaseModel):
    """Attributed position and rationale from a specific community/speaker role."""

    model_config = STRICT_FROZEN

    speaker_id: str = ""
    speaker_role: SpeakerRole
    position: str
    rationale: str
    dispute: str = ""
    evidence_kind: EvidenceKind
    provenance: Provenance
    setting: str | None = None
    span: str = ""
    quote: str = ""
    canonical_origin: str | None = None


class AlertSignal(BaseModel):
    """Consequence-gate alert signal independent of negative user filters."""

    model_config = STRICT_FROZEN

    triggered: bool = False
    category: str = ""
    severity: str = "medium"
    reason: str = ""
    subject: str = ""


class RumorSignal(BaseModel):
    """Unverified single-source initial report signal."""

    model_config = STRICT_FROZEN

    is_rumor: bool = False
    claim: str = ""
    single_source: bool = True
    verification_needed: str = ""


class Observation(BaseModel):
    """Versioned, cache-honest output of preference-blind segment reading."""

    model_config = STRICT_FROZEN

    obs_id: str
    segment_id: str
    segment_digest: str
    cache_key: str
    reader_model: str
    prompt_ver: str
    glossary_ver: str
    facts: tuple[Fact, ...] = ()
    voices: tuple[Voice, ...] = ()
    unknowns: tuple[str, ...] = ()
    alert: AlertSignal | None = None
    rumor: RumorSignal | None = None
    created_ms: int = Field(ge=0)
