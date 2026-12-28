"""Immutable card and published issue contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.evidence import Counterclaim, DisputeEntry, Statement

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class CardTier(StrEnum):
    """Adaptive card tier determined by information density and dispute structure."""

    FLASH = "flash"
    BRIEF = "brief"
    INTEGRATED = "integrated"
    PANORAMA = "panorama"
    CORRECTION = "correction"


class IssueKind(StrEnum):
    """Published issue category."""

    DIGEST = "digest"
    ALERT = "alert"
    ANSWER = "answer"
    PROPOSAL = "proposal"


class CadenceMode(StrEnum):
    """Issue composition cadence mode (Mode A vs Mode B)."""

    MODE_A = "mode_a"
    MODE_B = "mode_b"


class IssueRecipe(BaseModel):
    """Reproducible composition metadata for an Issue."""

    model_config = STRICT_FROZEN

    mode: CadenceMode = CadenceMode.MODE_A
    degradation: str = "full"
    window_start_ms: int = Field(default=0, ge=0)
    window_end_ms: int = Field(default=0, ge=0)
    notes: str = ""


class Card(BaseModel):
    """Immutable card entry inside a published Issue."""

    model_config = STRICT_FROZEN

    card_id: str
    tid: str
    tier: CardTier
    title: str
    summary: str
    statements: tuple[Statement, ...] = ()
    disputes: tuple[DisputeEntry, ...] = ()
    required_counterclaims: tuple[Counterclaim, ...] = ()
    headcount_contrast: str = ""
    community_perspectives: tuple[str, ...] = ()
    unknowns: tuple[str, ...] = ()
    coverage_note: str = ""
    char_count: int = Field(default=0, ge=0)


class IssueSummary(BaseModel):
    """Lightweight issue metadata projection without deserializing full Card arrays."""

    model_config = STRICT_FROZEN

    id: str
    slot: str
    kind: IssueKind
    mode: CadenceMode = CadenceMode.MODE_A
    at_ms: int = Field(ge=0)
    card_count: int = Field(default=0, ge=0)
    digest: str = ""


class Issue(BaseModel):
    """Immutable published issue snapshot (append-only once committed)."""

    model_config = STRICT_FROZEN

    id: str
    slot: str
    kind: IssueKind
    at_ms: int = Field(ge=0)
    a_max: int = Field(ge=0)
    i_max: int = Field(ge=0)
    fmt: int = 1
    recipe: IssueRecipe
    coverage: CoverageSnapshot
    cards: tuple[Card, ...] = ()
    digest: str
