"""Immutable user intent, watch task, match, and dreaming proposal contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class IntentKind(StrEnum):
    """Append-only user intent record kinds."""

    RULE = "rule"
    WATCH = "watch"
    VOTE = "vote"
    NOTE = "note"
    SAVE = "save"
    BOUNDARY = "boundary"


class IntentRecord(BaseModel):
    """Append-only user preference/watch/boundary record."""

    model_config = STRICT_FROZEN

    i: int | None = None
    owner: str = "user"
    target: str
    kind: IntentKind
    at_ms: int = Field(ge=0)
    expires_ms: int | None = None
    supersedes: int | None = None
    fmt: int = 1
    value: str | None = None

    @model_validator(mode="after")
    def _validate_expiry(self) -> IntentRecord:
        if self.expires_ms is not None and self.expires_ms <= self.at_ms:
            raise ValueError("expires_ms must be > at_ms")
        if self.kind == IntentKind.WATCH and self.value is not None and self.expires_ms is None:
            raise ValueError("active watch intent with value requires expires_ms")
        return self


class WatchSpec(BaseModel):
    """Short-term TTL watch task parsed from an active watch intent."""

    model_config = STRICT_FROZEN

    target: str
    query: str
    required_terms: tuple[str, ...] = ()
    required_specs: tuple[str, ...] = ()
    forbidden_terms: tuple[str, ...] = ()
    expires_ms: int = Field(gt=0)
    created_ms: int = Field(ge=0)
    backfill_days: int = Field(default=7, ge=0)


class IntentMatch(BaseModel):
    """Lightweight match output between an Observation and active intents/watches."""

    model_config = STRICT_FROZEN

    match_id: str
    segment_id: str
    obs_id: str
    intent_i: int | None = None
    target: str
    kind: IntentKind
    matched: bool
    score: float = Field(ge=0.0, le=1.0)
    matched_terms: tuple[str, ...] = ()
    unknown_specs: tuple[str, ...] = ()
    rationale: str = ""
    created_ms: int = Field(ge=0)


class DreamingProposal(BaseModel):
    """Non-binding Dreaming proposal requiring explicit user confirmation."""

    model_config = STRICT_FROZEN

    proposal_id: str
    target: str
    kind: IntentKind
    proposed_value: str
    counterfactual_summary: str
    expires_ms: int = Field(gt=0)
    created_ms: int = Field(ge=0)
    confirmed: bool = False
