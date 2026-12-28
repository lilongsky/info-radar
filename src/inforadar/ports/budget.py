"""Budget reservation and quarantine circuit-breaker port."""

from __future__ import annotations

from typing import Protocol

from inforadar.contracts.config import BudgetDecision
from inforadar.contracts.coverage import QuarantineState


class BudgetPort(Protocol):
    """Pre-call micro-USD budget reservation and 3-strike quarantine gate."""

    def current_day(self) -> str: ...

    def check_budget(
        self,
        estimated_usd_micro: int,
        for_backfill: bool = False,
    ) -> BudgetDecision: ...

    def reserve(
        self,
        spend_id: str,
        model: str,
        held_usd_micro: int,
    ) -> bool: ...

    def settle(self, spend_id: str, paid_usd_micro: int) -> None: ...

    def record_failure(self, key: str, error: str) -> QuarantineState: ...

    def is_quarantined(self, key: str) -> bool: ...
