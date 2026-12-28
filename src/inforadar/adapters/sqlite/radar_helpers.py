"""Row mappers and JSON adapters for SqliteRadarStore."""

from __future__ import annotations

import sqlite3

from pydantic import TypeAdapter

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, Issue, IssueKind, IssueRecipe, IssueSummary
from inforadar.contracts.topic import Topic

CARDS_ADAPTER = TypeAdapter(tuple[Card, ...])


def row_to_artifact(row: sqlite3.Row) -> ArtifactEnvelope:
    body = ArtifactBody.model_validate_json(row["body"]) if row["body"] is not None else None
    return ArtifactEnvelope(
        a=int(row["a"]), uid=str(row["uid"]), source=str(row["source"]),
        channel=str(row["channel"]), native_id=str(row["native_id"]), rev=int(row["rev"]),
        posted_ms=int(row["posted_ms"]) if row["posted_ms"] is not None else None,
        received_ms=int(row["received_ms"]), known_ms=int(row["known_ms"]),
        scope=ArtifactScope(str(row["scope"])), storage=StorageTier(str(row["storage"])),
        fmt=int(row["fmt"]), body=body,
        archive_ref=str(row["archive_ref"]) if row["archive_ref"] is not None else None,
    )


def row_to_intent(row: sqlite3.Row) -> IntentRecord:
    return IntentRecord(
        i=int(row["i"]), owner=str(row["owner"]), target=str(row["target"]),
        kind=IntentKind(str(row["kind"])), at_ms=int(row["at_ms"]),
        expires_ms=int(row["expires_ms"]) if row["expires_ms"] is not None else None,
        supersedes=int(row["supersedes"]) if row["supersedes"] is not None else None,
        fmt=int(row["fmt"]), value=str(row["value"]) if row["value"] is not None else None,
    )


def row_to_topic(row: sqlite3.Row) -> Topic:
    return Topic(
        tid=str(row["tid"]), subject=str(row["subject"]), episode=str(row["episode"]),
        opened_ms=int(row["opened_ms"]),
        continues=str(row["continues"]) if row["continues"] is not None else None,
        supersedes=str(row["supersedes"]) if row["supersedes"] is not None else None,
    )


def row_to_issue(row: sqlite3.Row) -> Issue:
    return Issue(
        id=str(row["id"]), slot=str(row["slot"]), kind=IssueKind(str(row["kind"])),
        at_ms=int(row["at_ms"]), a_max=int(row["a_max"]), i_max=int(row["i_max"]),
        fmt=int(row["fmt"]), recipe=IssueRecipe.model_validate_json(row["recipe"]),
        coverage=CoverageSnapshot.model_validate_json(row["coverage"]),
        cards=CARDS_ADAPTER.validate_json(row["cards"]), digest=str(row["digest"]),
    )


def row_to_issue_summary(row: sqlite3.Row) -> IssueSummary:
    raw_mode = row["mode"]
    try:
        mode = CadenceMode(str(raw_mode)) if raw_mode else CadenceMode.MODE_A
    except ValueError:
        mode = CadenceMode.MODE_A
    return IssueSummary(
        id=str(row["id"]),
        slot=str(row["slot"]),
        kind=IssueKind(str(row["kind"])),
        mode=mode,
        at_ms=int(row["at_ms"]),
        card_count=int(row["card_count"] or 0),
        digest=str(row["digest"] or ""),
    )
