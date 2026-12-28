"""Immutable dispute, counterclaim, statement, and citation contracts."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class EvidenceCitation(BaseModel):
    """Exact artifact-backed citation pin (cannot point to stubbed artifacts)."""

    model_config = STRICT_FROZEN

    sid: str
    tid: str
    a: int
    span: str
    quote: str
    speaker_role: str = ""
    source: str = ""
    channel: str = ""
    provenance: str = ""


class Statement(BaseModel):
    """Visible statement in a published card backed by groundable citations."""

    model_config = STRICT_FROZEN

    sid: str
    text: str
    represents_counterclaim_id: str | None = None
    citations: tuple[EvidenceCitation, ...] = ()


class Counterclaim(BaseModel):
    """Substantiated minority claim protected symmetrically by the grounding gate."""

    model_config = STRICT_FROZEN

    id: str
    dispute: str
    position: str
    rationale: str
    evidence_kind: str
    supporter_count: int = Field(ge=1)
    majority_count: int = Field(ge=1)
    citations: tuple[EvidenceCitation, ...] = ()


class DisputeEntry(BaseModel):
    """Aggregated dispute matrix entry across communities and measurement settings."""

    model_config = STRICT_FROZEN

    dispute: str
    majority_position: str
    majority_count: int = Field(ge=0)
    minority_position: str | None = None
    minority_count: int = Field(ge=0)
    setting_difference: str | None = None
    community_breakdown: tuple[str, ...] = ()
    counterclaims: tuple[Counterclaim, ...] = ()
