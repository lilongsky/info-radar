"""Shadow delivery sink that logs locally and physically blocks external notifications."""

from __future__ import annotations

import json
from pathlib import Path

from inforadar.contracts.issue import Issue


class ShadowBlockedExternalError(RuntimeError):
    """Raised if external notification delivery is attempted while in shadow mode."""


class ShadowSink:
    """DeliveryPort implementation for shadow mode (local JSONL log, zero external push)."""

    is_shadow_sink: bool = True

    def __init__(self, log_path: str | Path) -> None:
        self.log_path = Path(log_path)

    def send_issue(self, issue: Issue, dest: str) -> tuple[bool, str]:
        """Record issue delivery locally without ever making external network requests."""
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        entry = {
            "issue_id": issue.id,
            "slot": issue.slot,
            "kind": issue.kind.value,
            "dest": dest,
            "at_ms": issue.at_ms,
            "card_count": len(issue.cards),
            "digest": issue.digest,
            "external_blocked": True,
        }
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            fh.flush()
        return True, f"shadow-logged:{issue.id}:{dest}"

    def read_entries(self) -> list[dict[str, object]]:
        """Read logged shadow delivery entries."""
        if not self.log_path.is_file():
            return []
        return [
            json.loads(line)
            for line in self.log_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
