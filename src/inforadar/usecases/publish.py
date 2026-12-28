"""Usecase: atomic issue publishing, degradation ladder, and idempotent outbox dispatch."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus
from inforadar.contracts.evidence import EvidenceCitation
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.topic import Topic
from inforadar.ports.clock import ClockPort
from inforadar.ports.delivery import DeliveryPort
from inforadar.ports.store import RadarStorePort


@dataclass(frozen=True)
class DispatchResult:
    """Summary of an outbox delivery pass."""

    attempted: int
    sent: int
    uncertain: int


def collect_issue_citations(issue: Issue) -> list[EvidenceCitation]:
    """Flatten unique EvidenceCitation rows from every statement in an Issue."""
    seen: set[tuple[str, str, int, str]] = set()
    out: list[EvidenceCitation] = []
    for card in issue.cards:
        for stmt in card.statements:
            for cit in stmt.citations:
                key = (card.card_id, cit.sid, cit.a, cit.span)
                if key not in seen:
                    seen.add(key)
                    out.append(cit)
    return out


def build_one_line_receipt_issue(
    slot: str,
    now_ms: int,
    a_max: int,
    i_max: int,
    coverage: CoverageSnapshot,
    failure_reason: str,
    mode: CadenceMode = CadenceMode.MODE_A,
    topic_tid: str = "system-receipt",
) -> tuple[list[Topic], Issue]:
    """Construct the lowest-tier graceful degradation receipt (never silent failure)."""
    receipt_topic = Topic(
        tid=topic_tid,
        subject="系统出刊回执",
        episode="degraded-receipt",
        opened_ms=now_ms,
    )
    receipt_card = Card(
        card_id=f"{slot}-receipt",
        tid=topic_tid,
        tier=CardTier.FLASH,
        title="本期降级出刊回执",
        summary=f"本期未能完成常规生成（原因：{failure_reason}）；已保留既有台账与未推进游标。",
        coverage_note=coverage.receipt_line or failure_reason,
        char_count=48,
    )
    issue = Issue(
        id=slot,
        slot=slot,
        kind=IssueKind.DIGEST,
        at_ms=now_ms,
        a_max=a_max,
        i_max=i_max,
        fmt=1,
        recipe=IssueRecipe(
            mode=mode,
            degradation="one_line_receipt",
            window_start_ms=0,
            window_end_ms=now_ms,
            notes=failure_reason,
        ),
        coverage=CoverageSnapshot(
            captured_ms=coverage.captured_ms,
            overall_status=CoverageStatus.DEGRADED,
            sources=coverage.sources,
            receipt_line=f"降级回执：{failure_reason}",
        ),
        cards=(receipt_card,),
        digest=f"降级出刊回执：{failure_reason}",
    )
    return [receipt_topic], issue


def publish_issue_atomic(
    radar_store: RadarStorePort,
    topics: Sequence[Topic],
    issue: Issue,
    outbox_dests: Sequence[str] = ("local_web",),
) -> Issue:
    """Commit topics + issue + citations + outbox in one radar.sqlite transaction."""
    existing = radar_store.get_issue(issue.id)
    if existing is not None:
        return existing
    citations = collect_issue_citations(issue)
    return radar_store.publish_issue_bundle(
        topics=topics,
        issue=issue,
        citations=citations,
        outbox_dests=outbox_dests,
    )


def dispatch_outbox(
    radar_store: RadarStorePort,
    delivery: DeliveryPort,
    clock: ClockPort,
    limit: int = 100,
    env: str = "main",
) -> DispatchResult:
    """Idempotently deliver pending outbox items without double-sending (shadow-safe)."""
    if env == "shadow" and not bool(getattr(delivery, "is_shadow_sink", False)):
        raise RuntimeError("shadow env refuses external non-ShadowSink delivery adapter")
    pending = radar_store.list_outbox_pending(limit=limit)
    attempted = 0
    sent = 0
    uncertain = 0
    for issue_id, dest, status in pending:
        if status == "sent":
            continue
        issue = radar_store.get_issue(issue_id)
        if issue is None:
            continue
        attempted += 1
        radar_store.update_outbox_status(issue_id, dest, "sending", None)
        try:
            ok, receipt = delivery.send_issue(issue, dest)
        except Exception as exc:
            radar_store.update_outbox_status(issue_id, dest, "uncertain", str(exc)[:200])
            uncertain += 1
            continue
        if ok:
            radar_store.update_outbox_status(issue_id, dest, "sent", receipt or f"ok@{clock.now_ms()}")
            sent += 1
        else:
            radar_store.update_outbox_status(issue_id, dest, "uncertain", receipt or "delivery_failed")
            uncertain += 1
    return DispatchResult(attempted=attempted, sent=sent, uncertain=uncertain)
