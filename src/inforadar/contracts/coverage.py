"""Immutable source coverage, quarantine, and degradation sentinel contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class CoverageStatus(StrEnum):
    """Honest per-source or overall collection completeness."""

    COMPLETE = "complete"
    PARTIAL = "partial"
    DEGRADED = "degraded"
    UNAVAILABLE = "unavailable"


class SourceCoverage(BaseModel):
    """Observed collection completeness and structural health for one source."""

    model_config = STRICT_FROZEN

    source: str
    channel: str = "*"
    status: CoverageStatus
    collected_count: int = Field(ge=0)
    expected_median: float = Field(default=0.0, ge=0.0)
    comment_nonempty_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    subtitle_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    ocr_nonempty_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    note: str = ""
    recorded_ms: int | None = Field(default=None, ge=0)


class CoverageSnapshot(BaseModel):
    """Frozen coverage metadata embedded into every published Issue."""

    model_config = STRICT_FROZEN

    captured_ms: int = Field(ge=0)
    overall_status: CoverageStatus
    sources: tuple[SourceCoverage, ...] = ()
    receipt_line: str = ""


class QuarantineState(BaseModel):
    """Three-strike quarantine state for failing inputs or streams."""

    model_config = STRICT_FROZEN

    key: str
    strikes: int = Field(ge=0)
    last_error: str = ""
    quarantined_ms: int | None = None
    is_quarantined: bool = False


class SentinelSnapshot(BaseModel):
    """Model behavior sentinel metric snapshot for silent degradation alerts."""

    model_config = STRICT_FROZEN

    window_day: str
    source_type: str
    voices_per_1k_segments: float = Field(ge=0.0)
    rebuttal_ratio: float = Field(ge=0.0, le=1.0)
    multi_speaker_retention: float = Field(ge=0.0, le=1.0)
    unknown_ratio: float = Field(ge=0.0, le=1.0)
    drift_detected: bool = False
    reason: str = ""
