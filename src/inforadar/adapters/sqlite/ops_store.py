"""SQLite implementation of OpsStorePort backed by `ops.sqlite`."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence

from inforadar.adapters.sqlite.connection import transaction
from inforadar.contracts.coverage import (
    CoverageStatus,
    QuarantineState,
    SentinelSnapshot,
    SourceCoverage,
)


class SqliteOpsStore:
    """OpsStorePort backed by high-frequency `ops.sqlite`."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def hold_spend(
        self,
        spend_id: str,
        day: str,
        env: str,
        model: str,
        held_usd_micro: int,
        created_ms: int,
    ) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO spend(id, day, env, model, held_usd_micro, paid_usd_micro, status, created_ms, settled_ms)
                VALUES (?, ?, ?, ?, ?, NULL, 'held', ?, NULL);
                """,
                (spend_id, day, env, model, held_usd_micro, created_ms),
            )

    def reserve_spend_if_allowed(
        self,
        spend_id: str,
        day: str,
        env: str,
        model: str,
        held_usd_micro: int,
        daily_limit_usd_micro: int,
        created_ms: int,
    ) -> bool:
        """Atomically check daily spend and insert a hold inside BEGIN IMMEDIATE."""
        with transaction(self._conn):
            row = self._conn.execute(
                """
                SELECT COALESCE(SUM(COALESCE(paid_usd_micro, held_usd_micro)), 0)
                FROM spend
                WHERE day = ? AND status IN ('held', 'settled', 'uncertain');
                """,
                (day,),
            ).fetchone()
            spent = int(row[0]) if row is not None else 0
            if spent + held_usd_micro > daily_limit_usd_micro:
                return False
            self._conn.execute(
                """
                INSERT INTO spend(id, day, env, model, held_usd_micro, paid_usd_micro, status, created_ms, settled_ms)
                VALUES (?, ?, ?, ?, ?, NULL, 'held', ?, NULL);
                """,
                (spend_id, day, env, model, held_usd_micro, created_ms),
            )
            return True

    def settle_spend(
        self,
        spend_id: str,
        paid_usd_micro: int,
        settled_ms: int,
    ) -> None:
        with transaction(self._conn):
            cur = self._conn.execute(
                """
                UPDATE spend
                SET paid_usd_micro = ?, status = 'settled', settled_ms = ?
                WHERE id = ?;
                """,
                (paid_usd_micro, settled_ms, spend_id),
            )
            if cur.rowcount == 0:
                raise KeyError(f"spend reservation not found: {spend_id}")

    def get_daily_spend_usd_micro(self, day: str) -> int:
        row = self._conn.execute(
            """
            SELECT COALESCE(SUM(COALESCE(paid_usd_micro, held_usd_micro)), 0)
            FROM spend
            WHERE day = ? AND status IN ('held', 'settled', 'uncertain');
            """,
            (day,),
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def record_source_health(
        self,
        snapshot: SourceCoverage,
        recorded_ms: int,
    ) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO source_health(
                    source, channel, status, collected_count, expected_median,
                    comment_nonempty_rate, subtitle_rate, ocr_nonempty_rate, note, recorded_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    snapshot.source,
                    snapshot.channel,
                    snapshot.status.value,
                    snapshot.collected_count,
                    snapshot.expected_median,
                    snapshot.comment_nonempty_rate,
                    snapshot.subtitle_rate,
                    snapshot.ocr_nonempty_rate,
                    snapshot.note,
                    recorded_ms,
                ),
            )

    def list_source_health(
        self,
        source: str,
        since_ms: int,
    ) -> Sequence[SourceCoverage]:
        rows = self._conn.execute(
            """
            SELECT * FROM source_health
            WHERE source = ? AND recorded_ms >= ?
            ORDER BY recorded_ms ASC, id ASC;
            """,
            (source, since_ms),
        ).fetchall()
        return tuple(
            SourceCoverage(
                source=str(r["source"]),
                channel=str(r["channel"]),
                status=CoverageStatus(str(r["status"])),
                collected_count=int(r["collected_count"]),
                expected_median=float(r["expected_median"]),
                comment_nonempty_rate=float(r["comment_nonempty_rate"])
                if r["comment_nonempty_rate"] is not None
                else None,
                subtitle_rate=float(r["subtitle_rate"]) if r["subtitle_rate"] is not None else None,
                ocr_nonempty_rate=float(r["ocr_nonempty_rate"])
                if r["ocr_nonempty_rate"] is not None
                else None,
                note=str(r["note"]),
                recorded_ms=int(r["recorded_ms"]) if r["recorded_ms"] is not None else None,
            )
            for r in rows
        )

    def record_quarantine_strike(
        self,
        key: str,
        error: str,
        now_ms: int,
        max_strikes: int = 3,
    ) -> QuarantineState:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO quarantine(key, strikes, last_error, quarantined_ms)
                VALUES (?, 1, ?, CASE WHEN 1 >= ? THEN ? ELSE NULL END)
                ON CONFLICT(key) DO UPDATE SET
                    strikes = quarantine.strikes + 1,
                    last_error = excluded.last_error,
                    quarantined_ms = CASE
                        WHEN quarantine.strikes + 1 >= ? THEN COALESCE(quarantine.quarantined_ms, ?)
                        ELSE quarantine.quarantined_ms
                    END;
                """,
                (key, error, max_strikes, now_ms, max_strikes, now_ms),
            )
            row = self._conn.execute("SELECT * FROM quarantine WHERE key = ?;", (key,)).fetchone()
        q_ms = int(row["quarantined_ms"]) if row["quarantined_ms"] is not None else None
        return QuarantineState(
            key=str(row["key"]),
            strikes=int(row["strikes"]),
            last_error=str(row["last_error"] or ""),
            quarantined_ms=q_ms,
            is_quarantined=q_ms is not None,
        )

    def is_quarantined(self, key: str) -> bool:
        row = self._conn.execute(
            "SELECT quarantined_ms IS NOT NULL FROM quarantine WHERE key = ?;",
            (key,),
        ).fetchone()
        return bool(row[0]) if row is not None else False

    def record_sentinel_metric(self, snapshot: SentinelSnapshot) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO sentinel_metrics(
                    window_day, source_type, voices_per_1k_segments, rebuttal_ratio,
                    multi_speaker_retention, unknown_ratio, drift_detected, reason
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    snapshot.window_day,
                    snapshot.source_type,
                    snapshot.voices_per_1k_segments,
                    snapshot.rebuttal_ratio,
                    snapshot.multi_speaker_retention,
                    snapshot.unknown_ratio,
                    1 if snapshot.drift_detected else 0,
                    snapshot.reason,
                ),
            )

    def get_alert_state(self, alert_key: str) -> tuple[str, int] | None:
        row = self._conn.execute(
            "SELECT state, updated_ms FROM alert_state WHERE alert_key = ?;",
            (alert_key,),
        ).fetchone()
        return (str(row["state"]), int(row["updated_ms"])) if row is not None else None

    def set_alert_state(
        self,
        alert_key: str,
        state: str,
        updated_ms: int,
    ) -> None:
        with transaction(self._conn):
            self._conn.execute(
                """
                INSERT INTO alert_state(alert_key, state, updated_ms)
                VALUES (?, ?, ?)
                ON CONFLICT(alert_key) DO UPDATE SET
                    state = excluded.state,
                    updated_ms = excluded.updated_ms;
                """,
                (alert_key, state, updated_ms),
            )

    def list_sentinel_metrics(
        self, source_type: str | None = None, limit: int = 30,
    ) -> Sequence[SentinelSnapshot]:
        cap = max(1, int(limit))
        if source_type is not None:
            rows = self._conn.execute(
                "SELECT * FROM sentinel_metrics WHERE source_type = ? ORDER BY window_day DESC, id DESC LIMIT ?;",
                (source_type, cap),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM sentinel_metrics ORDER BY window_day DESC, id DESC LIMIT ?;",
                (cap,),
            ).fetchall()
        return tuple(
            SentinelSnapshot(
                window_day=str(r["window_day"]),
                source_type=str(r["source_type"]),
                voices_per_1k_segments=float(r["voices_per_1k_segments"]),
                rebuttal_ratio=float(r["rebuttal_ratio"]),
                multi_speaker_retention=float(r["multi_speaker_retention"]),
                unknown_ratio=float(r["unknown_ratio"]),
                drift_detected=bool(r["drift_detected"]),
                reason=str(r["reason"] or ""),
            )
            for r in rows
        )

    def list_alert_states(self) -> Sequence[tuple[str, str, int]]:
        rows = self._conn.execute(
            "SELECT alert_key, state, updated_ms FROM alert_state ORDER BY alert_key ASC;",
        ).fetchall()
        return tuple((str(r["alert_key"]), str(r["state"]), int(r["updated_ms"])) for r in rows)

    def release_stale_held_spends(self, older_than_ms: int, settled_ms: int) -> int:
        with transaction(self._conn):
            cur = self._conn.execute(
                "UPDATE spend SET paid_usd_micro = 0, status = 'settled', settled_ms = ? WHERE status = 'held' AND created_ms < ?;",
                (int(settled_ms), int(older_than_ms)),
            )
            return int(cur.rowcount)

    def count_quarantined(self) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) FROM quarantine WHERE quarantined_ms IS NOT NULL;",
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def clear_stale_quarantine(
        self, prefix: str | None = None, older_than_ms: int | None = None,
    ) -> int:
        clauses: list[str] = []
        params: list[object] = []
        if prefix:
            clauses.append("substr(key, 1, ?) = ?")
            params.extend((len(prefix), prefix))
        if older_than_ms is not None:
            clauses.append("quarantined_ms IS NOT NULL AND quarantined_ms < ?")
            params.append(int(older_than_ms))
        if not clauses:
            clauses.append("quarantined_ms IS NOT NULL")
        with transaction(self._conn):
            cur = self._conn.execute(
                f"DELETE FROM quarantine WHERE {' AND '.join(clauses)};",
                tuple(params),
            )
            return int(cur.rowcount)
