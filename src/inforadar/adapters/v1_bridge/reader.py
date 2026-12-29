"""Read-only SQLite bridge for V1 raw_items and hindsight inspection."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from inforadar.adapters.v1_bridge.mapper import (
    compute_artifact_uid,
    compute_canonical_digest,
    map_v1_row_to_envelope,
    ms_to_iso_utc,
)
from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, StorageTier
from inforadar.ports.clock import ClockPort
from inforadar.ports.store import RadarStorePort

_RAW_COLS = (
    "rowid, memory_id, source, channel_id, channel_name, message_id, author, "
    "timestamp, content, url, ocr_text, status, received_at, highlighted, "
    "media_json, extra_json"
)
_TG_NEWS_MARKERS = ("✖️", "【", "📰", "⚡", "网友投稿")


def _open_v1_readonly(db_path: str | Path) -> sqlite3.Connection:
    resolved = Path(db_path).resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"V1 database not found: {resolved}")
    conn = sqlite3.connect(f"file:{resolved}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON;")
    return conn


def _parse_cursor(cursor: str | None) -> tuple[str, str] | None:
    if not cursor:
        return None
    try:
        data = json.loads(cursor)
        if isinstance(data, dict) and "received_at" in data and "memory_id" in data:
            return str(data["received_at"]), str(data["memory_id"])
    except json.JSONDecodeError:
        pass
    if "|" in cursor:
        ra, mid = cursor.split("|", 1)
        return ra, mid
    return None


def _encode_cursor(received_at: str, memory_id: str) -> str:
    return json.dumps({"received_at": received_at, "memory_id": memory_id}, separators=(",", ":"))


class V1BridgeSource:
    """ArtifactSourcePort reading V1 radar.db strictly in read-only mode."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: ClockPort | None = None,
        radar_store: RadarStorePort | None = None,
        initial_since_ms: int | None = None,
        until_ms: int | None = None,
        tg_burst_window_ms: int = 0,
        tg_burst_max_chars: int = 1200,
        tg_burst_max_item_chars: int = 160,
        max_subtitle_chars: int = 0,
    ) -> None:
        self._db_path, self._clock, self._radar_store = Path(db_path), clock, radar_store
        self._initial_since_ms, self._until_ms = initial_since_ms, until_ms
        self._tg_burst_window_ms = max(0, int(tg_burst_window_ms))
        self._tg_burst_max_chars = max(1, int(tg_burst_max_chars))
        self._tg_burst_max_item_chars = max(1, int(tg_burst_max_item_chars))
        self._max_subtitle_chars = max(0, int(max_subtitle_chars))
        self.last_raw_row_count: int = 0
        self._seen_revs: dict[tuple[str, str, str], tuple[str, int]] = {}

    def _register_envelope(self, env: ArtifactEnvelope) -> ArtifactEnvelope | None:
        key = (env.source, env.channel, env.native_id)
        if self._radar_store is not None:
            latest = self._radar_store.get_latest_artifact(env.source, env.channel, env.native_id)
            if latest is not None:
                if latest.uid == env.uid:
                    self._seen_revs[key] = (latest.uid, latest.rev)
                    return None
                env = env.model_copy(update={"rev": latest.rev + 1})
        elif key in self._seen_revs:
            prev_uid, prev_rev = self._seen_revs[key]
            if prev_uid == env.uid:
                return None
            env = env.model_copy(update={"rev": prev_rev + 1})
        self._seen_revs[key] = (env.uid, env.rev)
        return env

    @staticmethod
    def _format_tg_line(env: ArtifactEnvelope) -> str:
        if env.posted_ms is not None:
            stamp = datetime.fromtimestamp(env.posted_ms / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M")
        else:
            stamp = "--:--"
        author = (env.body.author if env.body and env.body.author else "anon").strip()
        return f"[{stamp} {author}] {(env.body.text if env.body else '').strip()}"

    @staticmethod
    def _merge_tg_burst(group: Sequence[ArtifactEnvelope], known_ms: int) -> ArtifactEnvelope:
        if len(group) == 1:
            return group[0]
        first, last = group[0], group[-1]
        posted = [item.posted_ms for item in group if item.posted_ms is not None]
        native_id = f"burst:{first.channel}:{first.native_id}:{last.native_id}"
        body = ArtifactBody(
            text="\n".join(V1BridgeSource._format_tg_line(item) for item in group),
            url=first.body.url if first.body else None,
            ocr_texts=tuple(dict.fromkeys(t for i in group if i.body for t in i.body.ocr_texts)),
            tags=tuple(dict.fromkeys(t for i in group if i.body for t in i.body.tags)),
            media=tuple(m for i in group if i.body for m in i.body.media),
            channel_kind=first.body.channel_kind if first.body else None,
        )
        uid = compute_artifact_uid(first.source, first.channel, native_id, compute_canonical_digest(body))
        return ArtifactEnvelope(
            uid=uid, source=first.source, channel=first.channel, native_id=native_id, rev=1,
            posted_ms=min(posted) if posted else None, received_ms=max(i.received_ms for i in group),
            known_ms=known_ms, scope=first.scope, storage=StorageTier.HOT, fmt=1, body=body,
        )

    def _is_tg_burst_candidate(self, env: ArtifactEnvelope) -> bool:
        body = env.body
        if body is None or (body.channel_kind or "").strip().lower() in {"channel", "broadcast"}:
            return False
        text = (body.text or "").strip()
        if not text or len(text) > self._tg_burst_max_item_chars or "\n\n" in text or text.count("\n") > 1:
            return False
        lower = text.lower()
        return "http://" not in lower and "https://" not in lower and not any(m in text for m in _TG_NEWS_MARKERS)

    def _compact_tg_bursts(self, raw_envs: Sequence[ArtifactEnvelope], known_ms: int) -> list[ArtifactEnvelope]:
        if self._tg_burst_window_ms <= 0:
            return list(raw_envs)
        slots: list[list[ArtifactEnvelope] | ArtifactEnvelope] = []
        active: dict[tuple[str, str, str], tuple[list[ArtifactEnvelope], int, int]] = {}
        for env in raw_envs:
            if env.source != "tg_group":
                slots.append(env)
                continue
            key = (env.source, env.channel, env.scope.value)
            if env.posted_ms is None or not self._is_tg_burst_candidate(env):
                active.pop(key, None)
                slots.append(env)
                continue
            ts, line_len = env.posted_ms, len(self._format_tg_line(env))
            state = active.get(key)
            if state is None or abs(ts - state[1]) > self._tg_burst_window_ms or state[2] + 1 + line_len > self._tg_burst_max_chars:
                group = [env]
                slots.append(group)
                active[key] = (group, ts, line_len)
            else:
                group, _prev_ms, chars = state
                group.append(env)
                active[key] = (group, ts, chars + 1 + line_len)
        return [self._merge_tg_burst(s, known_ms) if isinstance(s, list) else s for s in slots]

    def _now_ms(self) -> int:
        return self._clock.now_ms() if self._clock is not None else int(time.time() * 1000)

    def fetch_batch(
        self,
        cursor: str | None,
        limit: int = 200,
    ) -> tuple[Sequence[ArtifactEnvelope], str | None]:
        """Fetch the next incremental (received_at, memory_id) batch from V1."""
        parsed = _parse_cursor(cursor)
        now_ms = self._now_ms()
        clauses = ["status = 'active'"]
        params: list[Any] = []
        if parsed is not None:
            last_ra, last_mid = parsed
            clauses.append("(received_at > ? OR (received_at = ? AND memory_id > ?))")
            params.extend([last_ra, last_ra, last_mid])
        elif self._initial_since_ms is not None and self._initial_since_ms > 0:
            clauses.append("received_at >= ?")
            params.append(ms_to_iso_utc(self._initial_since_ms))
        if self._until_ms is not None and self._until_ms > 0:
            clauses.append("received_at < ?")
            params.append(ms_to_iso_utc(self._until_ms))
        sql = f"SELECT {_RAW_COLS} FROM raw_items WHERE {' AND '.join(clauses)} ORDER BY received_at ASC, memory_id ASC LIMIT ?"
        params.append(max(1, int(limit)))
        with contextlib.closing(_open_v1_readonly(self._db_path)) as conn:
            rows = conn.execute(sql, params).fetchall()
        self.last_raw_row_count = len(rows)
        if not rows:
            return (), cursor
        envelopes: list[ArtifactEnvelope] = []
        last_ra_out, last_mid_out = str(rows[-1]["received_at"]), str(rows[-1]["memory_id"])
        raw_envs = [
            map_v1_row_to_envelope(dict(row), known_ms=now_ms, rev=1, max_subtitle_chars=self._max_subtitle_chars)
            for row in rows
        ]
        for env in self._compact_tg_bursts(raw_envs, now_ms):
            reg = self._register_envelope(env)
            if reg is not None:
                envelopes.append(reg)
        return tuple(envelopes), _encode_cursor(last_ra_out, last_mid_out)

    def sweep_revisions(
        self,
        since_ms: int,
        limit: int = 500,
    ) -> Sequence[ArtifactEnvelope]:
        """Re-scan recent V1 rows for updated ocr_text/content/extra_json and emit rev+1."""
        now_ms = self._now_ms()
        since_iso = ms_to_iso_utc(max(0, since_ms))
        sql = (
            f"SELECT {_RAW_COLS} FROM raw_items "
            "WHERE status = 'active' AND received_at >= ? "
            "ORDER BY received_at DESC, memory_id DESC LIMIT ?"
        )
        with contextlib.closing(_open_v1_readonly(self._db_path)) as conn:
            rows = conn.execute(sql, (since_iso, max(1, int(limit)))).fetchall()

        revisions: list[ArtifactEnvelope] = []
        for row in rows:
            env = map_v1_row_to_envelope(
                dict(row), known_ms=now_ms, rev=1, max_subtitle_chars=self._max_subtitle_chars
            )
            key = (env.source, env.channel, env.native_id)
            if self._radar_store is not None:
                latest = self._radar_store.get_latest_artifact(
                    env.source, env.channel, env.native_id
                )
                if latest is None or latest.uid == env.uid:
                    continue
                updated = env.model_copy(update={"rev": latest.rev + 1})
                self._seen_revs[key] = (updated.uid, updated.rev)
                revisions.append(updated)
            elif key in self._seen_revs:
                prev_uid, prev_rev = self._seen_revs[key]
                if prev_uid != env.uid:
                    updated = env.model_copy(update={"rev": prev_rev + 1})
                    self._seen_revs[key] = (updated.uid, updated.rev)
                    revisions.append(updated)
        return tuple(revisions)


class V1HindsightInspectionAdapter:
    """V1InspectionPort returning sanitized 7-stage funnel records without private text."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)

    def fetch_v1_hindsight_records(
        self,
        since_ms: int,
        limit: int = 1000,
        until_ms: int | None = None,
    ) -> Sequence[Mapping[str, object]]:
        """Query V1 raw_items/reviewed_items/events/reports in strict read-only mode."""
        since_iso = ms_to_iso_utc(max(0, since_ms))
        clauses = ["received_at >= ?"]
        params: list[Any] = [since_iso]
        if until_ms is not None and until_ms > 0:
            clauses.append("received_at < ?")
            params.append(ms_to_iso_utc(until_ms))
        order_sql = "ORDER BY received_at ASC, memory_id ASC" if since_ms > 0 else "ORDER BY received_at DESC, memory_id DESC"
        params.append(max(1, int(limit)))
        with contextlib.closing(_open_v1_readonly(self._db_path)) as conn:
            raw_rows = conn.execute(
                "SELECT memory_id, source, channel_id, timestamp, received_at, "
                "length(content) AS content_len, length(ocr_text) AS ocr_len, highlighted "
                f"FROM raw_items WHERE {' AND '.join(clauses)} "
                f"{order_sql} LIMIT ?",
                params,
            ).fetchall()
            if not raw_rows:
                return ()

            mids = [str(r["memory_id"]) for r in raw_rows]
            placeholders = ",".join("?" for _ in mids)

            reviewed = {
                str(r["item_id"])
                for r in conn.execute(
                    f"SELECT item_id FROM reviewed_items WHERE item_id IN ({placeholders})",
                    mids,
                ).fetchall()
            }

            ev_rows = conn.execute(
                "SELECT ei.item_id, ei.event_id, e.status, e.title "
                "FROM event_items ei "
                "JOIN events e ON e.memory_id = ei.event_id "
                f"WHERE ei.item_id IN ({placeholders})",
                mids,
            ).fetchall()

            events_by_item: dict[str, list[str]] = {}
            active_events_by_item: dict[str, list[str]] = {}
            titles_by_item: dict[str, str] = {}
            all_event_ids: set[str] = set()
            for r in ev_rows:
                iid = str(r["item_id"])
                eid = str(r["event_id"])
                all_event_ids.add(eid)
                events_by_item.setdefault(iid, []).append(eid)
                if str(r["status"]) == "active":
                    active_events_by_item.setdefault(iid, []).append(eid)
                if iid not in titles_by_item and r["title"]:
                    titles_by_item[iid] = str(r["title"])

            reports_by_event: dict[str, list[str]] = {}
            if all_event_ids:
                ev_list = sorted(all_event_ids)
                ev_ph = ",".join("?" for _ in ev_list)
                rep_rows = conn.execute(
                    "SELECT re.event_id, re.report_id "
                    "FROM report_events re "
                    "JOIN reports rp ON rp.memory_id = re.report_id "
                    f"WHERE re.event_id IN ({ev_ph})",
                    ev_list,
                ).fetchall()
                for r in rep_rows:
                    reports_by_event.setdefault(str(r["event_id"]), []).append(
                        str(r["report_id"])
                    )

        records: list[dict[str, object]] = []
        for r in raw_rows:
            mid = str(r["memory_id"])
            ev_ids = events_by_item.get(mid, [])
            rep_ids: list[str] = []
            for eid in ev_ids:
                rep_ids.extend(reports_by_event.get(eid, []))
            records.append({
                "memory_id": mid, "source": str(r["source"]), "channel_id": str(r["channel_id"]),
                "timestamp": str(r["timestamp"]), "received_at": str(r["received_at"]),
                "content_len": int(r["content_len"] or 0), "ocr_len": int(r["ocr_len"] or 0),
                "highlighted": int(r["highlighted"] or 0), "reviewed": mid in reviewed,
                "event_ids": ev_ids, "active_event_ids": active_events_by_item.get(mid, []),
                "report_ids": list(dict.fromkeys(rep_ids)), "topic_hint": titles_by_item.get(mid, ""),
            })
        return tuple(records)
