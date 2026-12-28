"""Immutable artifact and segment contracts."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

STRICT_FROZEN = ConfigDict(strict=True, frozen=True, extra="forbid")


class ArtifactScope(StrEnum):
    """Privacy boundary for an ingested artifact."""

    PUBLIC = "public"
    PRIVATE = "private"
    LOCAL = "local"


class StorageTier(StrEnum):
    """Lifecycle storage tier of an artifact row."""

    HOT = "hot"
    COLD = "cold"
    STUB = "stub"


class MediaAttachment(BaseModel):
    """Content-addressed media attachment metadata."""

    model_config = STRICT_FROZEN

    sha256: str
    mime_type: str = "image/jpeg"
    phash: str | None = None
    ocr_text: str | None = None
    width: int | None = None
    height: int | None = None
    object_ref: str | None = None


class CommentItem(BaseModel):
    """Structured comment or reply attached to an artifact."""

    model_config = STRICT_FROZEN

    comment_id: str
    author: str = ""
    speaker_role: str = "hot_comment"
    text: str
    posted_ms: int | None = None
    likes: int = 0
    parent_comment_id: str | None = None


class ArtifactBody(BaseModel):
    """Structured JSON payload stored when artifact.storage == 'hot'."""

    model_config = STRICT_FROZEN

    title: str | None = None
    text: str = ""
    author: str | None = None
    url: str | None = None
    canonical_url: str | None = None
    reply_to_native_id: str | None = None
    quote_text: str | None = None
    subtitles: tuple[str, ...] = ()
    hot_comments: tuple[CommentItem, ...] = ()
    danmaku: tuple[str, ...] = ()
    media: tuple[MediaAttachment, ...] = ()
    ocr_texts: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    channel_kind: str | None = None


class ArtifactEnvelope(BaseModel):
    """Canonical immutable representation of an ingested source item revision."""

    model_config = STRICT_FROZEN

    a: int | None = None
    uid: str
    source: str
    channel: str
    native_id: str
    rev: int = Field(default=1, gt=0)
    posted_ms: int | None = None
    received_ms: int
    known_ms: int
    scope: ArtifactScope
    storage: StorageTier = StorageTier.HOT
    fmt: int = 1
    body: ArtifactBody | None = None
    archive_ref: str | None = None

    @model_validator(mode="after")
    def _validate_storage_tier(self) -> ArtifactEnvelope:
        if self.storage == StorageTier.HOT:
            if self.body is None or self.archive_ref is not None:
                raise ValueError("hot storage requires body != None and archive_ref is None")
        elif self.storage == StorageTier.COLD:
            if self.body is not None or self.archive_ref is None:
                raise ValueError("cold storage requires body is None and archive_ref != None")
        elif self.storage == StorageTier.STUB:
            if self.body is not None or self.archive_ref is not None:
                raise ValueError("stub storage requires body is None and archive_ref is None")
        return self


class Segment(BaseModel):
    """Deterministic text slice of an artifact with Unicode codepoint offsets."""

    model_config = STRICT_FROZEN

    segment_id: str
    artifact_a: int | None = None
    artifact_uid: str
    source: str
    channel: str
    scope: ArtifactScope
    posted_ms: int | None = None
    text: str
    speaker_roles: tuple[str, ...] = ()
    span_start: int = Field(ge=0)
    span_end: int = Field(ge=0)
    digest: str

    @model_validator(mode="after")
    def _validate_span(self) -> Segment:
        if self.span_end < self.span_start:
            raise ValueError("span_end must be >= span_start")
        return self
