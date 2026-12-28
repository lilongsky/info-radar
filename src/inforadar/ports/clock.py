"""Deterministic clock port."""

from __future__ import annotations

from typing import Protocol


class ClockPort(Protocol):
    """Provides current epoch time in milliseconds (injected for replay/testing)."""

    def now_ms(self) -> int: ...
