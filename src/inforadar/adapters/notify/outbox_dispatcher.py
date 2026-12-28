"""Idempotent outbox dispatcher managing pending -> sending -> sent | uncertain."""

from __future__ import annotations

from dataclasses import dataclass

from inforadar.ports.delivery import DeliveryPort
from inforadar.ports.store import RadarStorePort


@dataclass(frozen=True)
class DispatchSummary:
    """Result counts for one outbox dispatch pass."""

    attempted: int
    sent: int
    uncertain: int
    skipped: int


class OutboxDispatcher:
    """Drives idempotent outbox state transitions against RadarStorePort and DeliveryPort."""

    def __init__(
        self,
        radar_store: RadarStorePort,
        delivery: DeliveryPort,
        *,
        env: str = "shadow",
    ) -> None:
        self._radar = radar_store
        self._delivery = delivery
        self._env = env

    def dispatch_pending(self, limit: int = 100) -> DispatchSummary:
        """Process pending outbox entries idempotently (pending -> sending -> sent|uncertain)."""
        if self._env == "shadow" and not getattr(self._delivery, "is_shadow_sink", False):
            raise RuntimeError("Shadow environment forbids non-ShadowSink delivery adapters")

        rows = self._radar.list_outbox_pending(limit=limit)
        attempted = sent = uncertain = skipped = 0

        for issue_id, dest, status in rows:
            if status != "pending":
                skipped += 1
                continue
            issue = self._radar.get_issue(issue_id)
            if issue is None:
                self._radar.update_outbox_status(issue_id, dest, "uncertain", "issue not found")
                uncertain += 1
                continue

            attempted += 1
            self._radar.update_outbox_status(issue_id, dest, "sending")
            try:
                ok, receipt = self._delivery.send_issue(issue, dest)
            except Exception as exc:
                self._radar.update_outbox_status(issue_id, dest, "uncertain", str(exc))
                uncertain += 1
                continue

            if ok:
                self._radar.update_outbox_status(issue_id, dest, "sent", receipt)
                sent += 1
            else:
                self._radar.update_outbox_status(issue_id, dest, "uncertain", receipt)
                uncertain += 1

        return DispatchSummary(
            attempted=attempted,
            sent=sent,
            uncertain=uncertain,
            skipped=skipped,
        )
