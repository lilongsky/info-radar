"""Immutable open-world topic identity and lifecycle contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class TopicState(StrEnum):
    """Lifecycle status of an open-world topic."""

    OPEN = "open"
    QUIET_CLOSED = "quiet_closed"
    PHASE_ROLLED = "phase_rolled"
    SPLIT = "split"


class TopicIdentity(BaseModel):
    """5-tuple topic identity required before merging or opening a topic."""

    model_config = STRICT_FROZEN

    subject: str
    event: str
    version: str = ""
    phase: str = "initial"
    central_question: str


class Topic(BaseModel):
    """Zero-summary topic ledger entry (never carries mutable snowball summaries)."""

    model_config = STRICT_FROZEN

    tid: str
    subject: str
    episode: str
    opened_ms: int = Field(ge=0)
    continues: str | None = None
    supersedes: str | None = None
    identity: TopicIdentity | None = None

    @model_validator(mode="after")
    def _validate_links(self) -> Topic:
        if self.continues is not None and self.continues == self.tid:
            raise ValueError("continues cannot self-reference tid")
        if self.supersedes is not None and self.supersedes == self.tid:
            raise ValueError("supersedes cannot self-reference tid")
        return self


class TopicStatus(BaseModel):
    """Computed lifecycle evaluation for a topic at a given timestamp."""

    model_config = STRICT_FROZEN

    tid: str
    state: TopicState
    last_substantive_ms: int = Field(ge=0)
    age_days: float = Field(ge=0.0)
    speaker_count: int = Field(default=0, ge=0)
    dispute_count: int = Field(default=0, ge=0)
    daily_share: float = Field(default=0.0, ge=0.0, le=1.0)
    needs_phase_reeval: bool = False
    needs_split_review: bool = False
    reason: str = ""
