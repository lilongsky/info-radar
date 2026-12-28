"""Issue delivery and shadow isolation port."""

from __future__ import annotations

from typing import Protocol

from inforadar.contracts.issue import Issue


class DeliveryPort(Protocol):
    """Idempotent notification delivery sink."""

    def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]: ...
