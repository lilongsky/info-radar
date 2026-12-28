"""Explicit human-owner `radar erase` workflow with audit logging and pin protection."""

from __future__ import annotations

import dataclasses
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path

from inforadar.adapters.sqlite.connection import transaction
from inforadar.adapters.sqlite.radar_store import SqliteRadarStore
from inforadar.contracts.artifact import StorageTier
from inforadar.ports.store import ObjectStorePort


class EraseConfirmationError(ValueError):
    """Raised when explicit human confirmation token or metadata is missing/invalid."""


class EraseBlockedError(RuntimeError):
    """Raised when artifact is pinned by a published issue citation."""


@dataclasses.dataclass(frozen=True)
class EraseResult:
    artifact_a: int
    artifact_uid: str
    scrubbed_media: tuple[str, ...]
    archive_removed: bool
    audit_id: int


def expected_confirmation_token(artifact_a: int, artifact_uid: str) -> str:
    """Return the deterministic confirmation string required for explicit erasure."""
    return f"ERASE-{artifact_a}-{artifact_uid[:12]}"


def erase_artifact(
    radar_conn: sqlite3.Connection,
    ops_conn: sqlite3.Connection,
    *,
    artifact_a: int,
    confirmation: str,
    actor: str,
    reason: str,
    now_ms: int,
    data_root: Path | None = None,
    object_store: ObjectStorePort | None = None,
    is_media_referenced: Callable[[str], bool] | None = None,
) -> EraseResult:
    """Scrub a targeted artifact to `stub`, clean unreferenced media, and record audit.

    Refuses to proceed without an exact confirmation token, non-empty actor/reason,
    or if the artifact is pinned by any historical citation (`pin_keep` invariant).
    """
    if not actor.strip():
        raise EraseConfirmationError("actor must be non-empty")
    if not reason.strip():
        raise EraseConfirmationError("reason must be non-empty")

    radar_store = SqliteRadarStore(radar_conn)
    artifact = radar_store.get_artifact(artifact_a)
    if artifact is None:
        raise FileNotFoundError(f"artifact not found: a={artifact_a}")

    expected = expected_confirmation_token(artifact_a, artifact.uid)
    if confirmation != expected:
        raise EraseConfirmationError(f"confirmation mismatch: expected '{expected}'")

    if radar_store.is_artifact_cited(artifact_a):
        raise EraseBlockedError(f"artifact a={artifact_a} is cited by a published issue (pin_keep)")

    media_hashes: list[str] = []
    if artifact.body is not None:
        media_hashes = [m.sha256 for m in artifact.body.media]
    archive_ref = artifact.archive_ref

    if artifact.storage != StorageTier.STUB:
        radar_store.transition_artifact_storage(artifact_a, StorageTier.STUB)

    scrubbed: list[str] = []
    if object_store is not None and media_hashes:
        ref_check = is_media_referenced or (lambda _sha: False)
        for sha256 in dict.fromkeys(media_hashes):
            if object_store.delete_unreferenced(sha256, ref_check):
                scrubbed.append(sha256)

    archive_removed = False
    if archive_ref and data_root is not None:
        archive_root = (Path(data_root) / "archive").resolve()
        candidate = (Path(data_root) / archive_ref).resolve()
        if candidate.is_file() and str(candidate).startswith(str(archive_root) + "/"):
            candidate.unlink()
            archive_removed = True

    with transaction(ops_conn):
        cur = ops_conn.execute(
            """
            INSERT INTO erase_audit(
                artifact_a, artifact_uid, actor, reason, confirmation_token, media_scrubbed_json, erased_ms
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            RETURNING id;
            """,
            (
                artifact_a,
                artifact.uid,
                actor.strip(),
                reason.strip(),
                confirmation,
                json.dumps(scrubbed),
                now_ms,
            ),
        )
        audit_id = int(cur.fetchone()["id"])

    return EraseResult(
        artifact_a=artifact_a,
        artifact_uid=artifact.uid,
        scrubbed_media=tuple(scrubbed),
        archive_removed=archive_removed,
        audit_id=audit_id,
    )
