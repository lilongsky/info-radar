"""Contract tests for SQLite invariants, triggers, pin locks, intent resolution, and erase."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from inforadar.adapters.sqlite import (
    EraseBlockedError,
    EraseConfirmationError,
    SqliteDerivedStore,
    SqliteOpsStore,
    SqliteRadarStore,
    erase_artifact,
    expected_confirmation_token,
    init_databases,
    open_sqlite,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, ArtifactScope, MediaAttachment, StorageTier
from inforadar.contracts.coverage import CoverageSnapshot, CoverageStatus, SourceCoverage
from inforadar.contracts.evidence import EvidenceCitation, Statement
from inforadar.contracts.intent import IntentKind, IntentRecord
from inforadar.contracts.issue import CadenceMode, Card, CardTier, Issue, IssueKind, IssueRecipe
from inforadar.contracts.topic import Topic


class _FakeObjectStore:
    def __init__(self, initial: dict[str, bytes]) -> None:
        self.blobs = dict(initial)

    def put_bytes(self, data: bytes) -> str:
        raise NotImplementedError

    def get_bytes(self, sha256: str) -> bytes | None:
        return self.blobs.get(sha256)

    def exists(self, sha256: str) -> bool:
        return sha256 in self.blobs

    def delete_unreferenced(self, sha256: str, is_referenced) -> bool:
        if is_referenced(sha256) or sha256 not in self.blobs:
            return False
        del self.blobs[sha256]
        return True


def _sample_artifact(uid: str = "uid-1", native_id: str = "n1", sha: str = "aa" * 32) -> ArtifactEnvelope:
    return ArtifactEnvelope(
        uid=uid,
        source="bilibili",
        channel="tech",
        native_id=native_id,
        rev=1,
        posted_ms=1000,
        received_ms=1100,
        known_ms=1200,
        scope=ArtifactScope.PUBLIC,
        storage=StorageTier.HOT,
        body=ArtifactBody(
            title="M4 Pro test",
            text="69x vs 351万x benchmark comparison",
            media=(MediaAttachment(sha256=sha),),
        ),
    )


def _sample_issue(issue_id: str, tid: str, a: int) -> tuple[Topic, Issue, tuple[EvidenceCitation, ...]]:
    topic = Topic(tid=tid, subject="M4 Pro", episode="launch", opened_ms=1000)
    cit = EvidenceCitation(sid="s1", tid=tid, a=a, span="0:10", quote="69x vs 351", source="bilibili", channel="tech")
    card = Card(
        card_id="c1",
        tid=tid,
        tier=CardTier.INTEGRATED,
        title="M4 Pro",
        summary="Summary",
        statements=(Statement(sid="s1", text="Statement", citations=(cit,)),),
    )
    issue = Issue(
        id=issue_id,
        slot=f"slot-{issue_id}",
        kind=IssueKind.DIGEST,
        at_ms=2000,
        a_max=a,
        i_max=0,
        recipe=IssueRecipe(mode=CadenceMode.MODE_A),
        coverage=CoverageSnapshot(
            captured_ms=2000,
            overall_status=CoverageStatus.COMPLETE,
            sources=(SourceCoverage(source="bilibili", status=CoverageStatus.COMPLETE, collected_count=1),),
            receipt_line="ok",
        ),
        cards=(card,),
        digest="digest-1",
    )
    return topic, issue, (cit,)


def test_recursive_triggers_and_append_only_locks(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn = open_sqlite(data_root / "radar.sqlite")
    try:
        assert conn.execute("PRAGMA foreign_keys;").fetchone()[0] == 1
        assert conn.execute("PRAGMA recursive_triggers;").fetchone()[0] == 1
        store = SqliteRadarStore(conn)
        persisted = store.ingest_batch_with_checkpoint([_sample_artifact()], "v1", "c1", 1200)
        a = persisted[0].a
        assert a is not None

        # artifact_no_delete blocks DELETE and recursive_triggers blocks INSERT OR REPLACE
        with pytest.raises(sqlite3.DatabaseError, match="cannot be deleted"):
            conn.execute("DELETE FROM artifact WHERE a = ?;", (a,))
        with pytest.raises(sqlite3.DatabaseError, match="cannot be deleted"):
            conn.execute(
                """
                INSERT OR REPLACE INTO artifact(
                    a, uid, source, channel, native_id, rev, posted_ms,
                    received_ms, known_ms, scope, storage, fmt, body, archive_ref
                ) VALUES (?, 'uid-1', 'bilibili', 'tech', 'n1', 1, 1000, 1100, 1200, 'public', 'stub', 1, NULL, NULL);
                """,
                (a,),
            )

        # intent_no_edit / intent_no_delete
        intent = store.append_intent(IntentRecord(target="w1", kind=IntentKind.RULE, at_ms=100, value='{"q":"m4"}'))
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("UPDATE intent SET value = NULL WHERE i = ?;", (intent.i,))
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("DELETE FROM intent WHERE i = ?;", (intent.i,))

        # issue + citation immutability & pin_keep
        topic, issue, cits = _sample_issue("iss-1", "t-1", a)
        store.publish_issue_bundle([topic], issue, cits, ["local"])
        assert store.is_artifact_cited(a) is True

        with pytest.raises(sqlite3.DatabaseError, match="immutable"):
            conn.execute("UPDATE issue SET digest = 'hack' WHERE id = 'iss-1';")
        with pytest.raises(sqlite3.DatabaseError, match="cannot be deleted"):
            conn.execute("DELETE FROM issue WHERE id = 'iss-1';")
        with pytest.raises(sqlite3.DatabaseError, match="immutable"):
            conn.execute("UPDATE citation SET span = '1:2' WHERE issue_id = 'iss-1';")
        with pytest.raises(sqlite3.DatabaseError, match="immutable"):
            conn.execute("DELETE FROM citation WHERE issue_id = 'iss-1';")

        # pin_keep prevents transitioning cited artifact to stub
        with pytest.raises(sqlite3.DatabaseError, match="pinned evidence"):
            store.transition_artifact_storage(a, StorageTier.STUB)
        # Transitioning cited artifact to cold IS allowed
        store.transition_artifact_storage(a, StorageTier.COLD, "archive/2026-12/1.json.gz")
        assert store.get_artifact(a).storage == StorageTier.COLD  # type: ignore[union-attr]

        # pin_insert prevents citing a stubbed artifact
        uncited = store.ingest_batch_with_checkpoint([_sample_artifact("uid-2", "n2")], "v1", "c2", 1300)[0]
        assert uncited.a is not None
        store.transition_artifact_storage(uncited.a, StorageTier.STUB)
        topic2, issue2, cits2 = _sample_issue("iss-2", "t-2", uncited.a)
        with pytest.raises(sqlite3.DatabaseError, match="cannot cite stubbed artifact"):
            store.publish_issue_bundle([topic2], issue2, cits2, ["local"])
        # Atomic rollback: iss-2 and t-2 must NOT exist
        assert store.get_issue("iss-2") is None
        assert all(t.tid != "t-2" for t in store.list_topics())
    finally:
        conn.close()


def test_load_active_intents_prevents_superseded_resurrection(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    conn = open_sqlite(data_root / "radar.sqlite")
    try:
        store = SqliteRadarStore(conn)
        first = store.append_intent(
            IntentRecord(target="mac-mini", kind=IntentKind.WATCH, at_ms=100, expires_ms=5000, value='{"q":"m4"}')
        )
        # Supersede with shorter expiry (expires at 1000)
        store.append_intent(
            IntentRecord(
                target="mac-mini",
                kind=IntentKind.WATCH,
                at_ms=200,
                expires_ms=1000,
                supersedes=first.i,
                value='{"q":"m4"}',
            )
        )
        assert len(store.load_active_intents("user", now_ms=900)) == 1
        # At now_ms=1500, latest is expired -> MUST NOT resurrect first (expires_ms=5000)!
        assert store.load_active_intents("user", now_ms=1500) == ()

        # Rule superseded by value=None tombstone MUST NOT resurrect older rule
        r1 = store.append_intent(IntentRecord(target="gpu", kind=IntentKind.RULE, at_ms=100, value='{"allow":true}'))
        store.append_intent(IntentRecord(target="gpu", kind=IntentKind.RULE, at_ms=200, supersedes=r1.i, value=None))
        active_300 = store.load_active_intents("user", now_ms=300)
        assert [rec.target for rec in active_300] == ["mac-mini"]
        assert store.load_active_intents("user", now_ms=1500) == ()
    finally:
        conn.close()


def test_atomic_ingest_ops_store_and_explicit_erase(tmp_path: Path) -> None:
    data_root = tmp_path / "data"
    init_databases(data_root)
    radar_conn = open_sqlite(data_root / "radar.sqlite")
    ops_conn = open_sqlite(data_root / "ops.sqlite")
    try:
        radar = SqliteRadarStore(radar_conn)
        ops = SqliteOpsStore(ops_conn)

        sha_cited = "11" * 32
        sha_uncited = "22" * 32
        a_cited = radar.ingest_batch_with_checkpoint(
            [_sample_artifact("u-cited", "nc", sha_cited)], "s", "cur1", 1000
        )[0]
        a_uncited = radar.ingest_batch_with_checkpoint(
            [_sample_artifact("u-uncited", "nu", sha_uncited)], "s", "cur2", 2000
        )[0]
        assert a_cited.a is not None and a_uncited.a is not None
        assert radar.get_checkpoint("s") == ("cur2", 2000)

        topic, issue, cits = _sample_issue("iss-c", "t-c", a_cited.a)
        radar.publish_issue_bundle([topic], issue, cits, ["telegram"])
        assert len(radar.list_outbox_pending()) == 1
        radar.update_outbox_status("iss-c", "telegram", "sent", "msg-42")
        assert radar.list_outbox_pending() == ()

        # Ops spend + quarantine
        ops.hold_spend("sp-1", "2026-12-16", "shadow", "sonnet", 5000, 1000)
        assert ops.get_daily_spend_usd_micro("2026-12-16") == 5000
        ops.settle_spend("sp-1", 3200, 1100)
        assert ops.get_daily_spend_usd_micro("2026-12-16") == 3200
        assert radar.max_watermarks() == (a_uncited.a, 0)

        # Atomic ingest rollback: invalid artifact after valid one leaves checkpoint unchanged
        bad_env = ArtifactEnvelope.model_construct(
            a=None, uid="u-bad", source="s", channel="c", native_id="bad", rev=1,
            posted_ms=1000, received_ms=1000, known_ms=1000,
            scope=ArtifactScope.PUBLIC, storage=StorageTier.HOT, fmt=1, body=None, archive_ref=None,
        )
        with pytest.raises(sqlite3.IntegrityError):
            radar.ingest_batch_with_checkpoint([_sample_artifact("u-ok", "nok"), bad_env], "s", "cur-bad", 9999)
        assert radar.get_checkpoint("s") == ("cur2", 2000)
        assert radar.get_artifact_by_uid("u-ok") is None

        # Source health, sentinel, and alert_state round-trips
        cov = SourceCoverage(source="bilibili", status=CoverageStatus.PARTIAL, collected_count=12, expected_median=30.0)
        ops.record_source_health(cov, 2500)
        assert ops.list_source_health("bilibili", 2000) == (cov.model_copy(update={"recorded_ms": 2500}),)
        ops.set_alert_state("disk_lost", "firing", 2600)
        assert ops.get_alert_state("disk_lost") == ("firing", 2600)

        for idx in range(3):
            q = ops.record_quarantine_strike("bad-input", f"err-{idx}", 1000 + idx, max_strikes=3)
        assert q.is_quarantined is True and ops.is_quarantined("bad-input") is True

        # Erase confirmation & pin checks
        obj_store = _FakeObjectStore({sha_cited: b"keep", sha_uncited: b"scrub"})
        with pytest.raises(EraseConfirmationError):
            erase_artifact(
                radar_conn, ops_conn, artifact_a=a_uncited.a,
                confirmation="WRONG", actor="owner", reason="privacy", now_ms=3000,
            )
        with pytest.raises(EraseBlockedError):
            erase_artifact(
                radar_conn, ops_conn, artifact_a=a_cited.a,
                confirmation=expected_confirmation_token(a_cited.a, a_cited.uid),
                actor="owner", reason="privacy", now_ms=3000,
            )

        res = erase_artifact(
            radar_conn, ops_conn, artifact_a=a_uncited.a,
            confirmation=expected_confirmation_token(a_uncited.a, a_uncited.uid),
            actor="owner", reason="user-requested", now_ms=3000,
            data_root=data_root, object_store=obj_store,
        )
        assert res.scrubbed_media == (sha_uncited,)
        assert radar.get_artifact(a_uncited.a).storage == StorageTier.STUB  # type: ignore[union-attr]
        assert not obj_store.exists(sha_uncited)
        assert obj_store.exists(sha_cited)
        audit_rows = ops_conn.execute("SELECT * FROM erase_audit WHERE id = ?;", (res.audit_id,)).fetchall()
        assert len(audit_rows) == 1
    finally:
        radar_conn.close()
        ops_conn.close()
