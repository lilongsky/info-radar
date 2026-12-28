"""Source adapter registry enforcing single-owner stream invariants."""

from __future__ import annotations

from inforadar.ports.source import ArtifactSourcePort


class DuplicateSourceOwnerError(ValueError):
    """Raised when two adapters attempt to own the same active source stream."""


class SourceRegistry:
    """Registry mapping stream names to single-owner ArtifactSourcePort instances."""

    def __init__(self) -> None:
        self._sources: dict[str, ArtifactSourcePort] = {}

    def register(self, stream: str, adapter: ArtifactSourcePort) -> None:
        """Register a stream owner, rejecting duplicate active ownership."""
        if stream in self._sources:
            raise DuplicateSourceOwnerError(
                f"Stream {stream!r} already has an active owner; single-owner rule violated"
            )
        self._sources[stream] = adapter

    def get(self, stream: str) -> ArtifactSourcePort | None:
        """Look up the registered ArtifactSourcePort for a stream."""
        return self._sources.get(stream)

    def streams(self) -> tuple[str, ...]:
        """Return registered stream names in insertion order."""
        return tuple(self._sources.keys())
