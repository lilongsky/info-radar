"""Artifact ingestion source and V1 read-only inspection ports."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from inforadar.contracts.artifact import ArtifactEnvelope


class ArtifactSourcePort(Protocol):
    """Source adapter producing immutable ArtifactEnvelope batches."""

    def fetch_batch(
        self,
        cursor: str | None,
        limit: int = 200,
    ) -> tuple[Sequence[ArtifactEnvelope], str | None]: ...

    def sweep_revisions(
        self,
        since_ms: int,
        limit: int = 500,
    ) -> Sequence[ArtifactEnvelope]: ...


class V1InspectionPort(Protocol):
    """Read-only inspection port for cross-generation V1 hindsight evaluation."""

    def fetch_v1_hindsight_records(
        self,
        since_ms: int,
        limit: int = 1000,
    ) -> Sequence[Mapping[str, object]]: ...
