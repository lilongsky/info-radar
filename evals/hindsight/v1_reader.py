"""Read-only V1 hindsight record normalization and stage attribution (zero SQL)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from inforadar.ports.source import V1InspectionPort


@dataclass(frozen=True)
class V1HindsightRecord:
    """Normalized read-only projection of a V1 raw item and its downstream trace."""

    memory_id: str
    source: str
    channel_id: str
    timestamp_ms: int
    received_ms: int
    content_len: int
    ocr_len: int
    highlighted: bool
    reviewed: bool
    event_ids: tuple[str, ...]
    active_event_ids: tuple[str, ...]
    report_ids: tuple[str, ...]
    topic_hint: str


def parse_ts_ms(raw: object) -> int:
    """Convert an integer epoch ms or ISO-8601 timestamp string into epoch ms."""
    if isinstance(raw, bool):
        return 0
    if isinstance(raw, (int, float)):
        val = int(raw)
        return val * 1000 if 0 < val < 10_000_000_000 else val
    if isinstance(raw, str) and raw.strip():
        text = raw.strip()
        if text.isdigit():
            val = int(text)
            return val * 1000 if 0 < val < 10_000_000_000 else val
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return int(dt.timestamp() * 1000)
        except ValueError:
            return 0
    return 0


def _to_str_tuple(raw: object) -> tuple[str, ...]:
    if isinstance(raw, (list, tuple)):
        return tuple(str(x) for x in raw if x is not None and str(x) != "")
    if isinstance(raw, str) and raw.strip():
        return tuple(part.strip() for part in raw.split(",") if part.strip())
    return ()


def normalize_v1_record(row: Mapping[str, object]) -> V1HindsightRecord:
    """Normalize a V1 inspection dictionary into an immutable V1HindsightRecord."""
    content_raw = row.get("content")
    ocr_raw = row.get("ocr_text")
    content_len = int(row["content_len"]) if "content_len" in row and isinstance(row["content_len"], int) else (
        len(content_raw) if isinstance(content_raw, str) else 0
    )
    ocr_len = int(row["ocr_len"]) if "ocr_len" in row and isinstance(row["ocr_len"], int) else (
        len(ocr_raw) if isinstance(ocr_raw, str) else 0
    )
    ts_ms = parse_ts_ms(row.get("timestamp_ms", row.get("timestamp", 0)))
    rx_ms = parse_ts_ms(row.get("received_ms", row.get("received_at", ts_ms)))
    event_ids = _to_str_tuple(row.get("event_ids"))
    active_raw = row.get("active_event_ids")
    active_event_ids = _to_str_tuple(active_raw) if active_raw is not None else event_ids
    report_ids = _to_str_tuple(row.get("report_ids"))

    return V1HindsightRecord(
        memory_id=str(row.get("memory_id", "")),
        source=str(row.get("source", "unknown")),
        channel_id=str(row.get("channel_id", "")),
        timestamp_ms=ts_ms,
        received_ms=rx_ms,
        content_len=max(0, content_len),
        ocr_len=max(0, ocr_len),
        highlighted=bool(row.get("highlighted", False)),
        reviewed=bool(row.get("reviewed", False)),
        event_ids=event_ids,
        active_event_ids=active_event_ids,
        report_ids=report_ids,
        topic_hint=str(row.get("topic_hint", "")),
    )


def load_v1_hindsight_records(
    v1_port: V1InspectionPort,
    since_ms: int = 0,
    limit: int = 1000,
) -> list[V1HindsightRecord]:
    """Fetch and normalize V1 records via the injected read-only V1InspectionPort."""
    rows: Sequence[Mapping[str, object]] = v1_port.fetch_v1_hindsight_records(
        since_ms=since_ms,
        limit=limit,
    )
    return [normalize_v1_record(row) for row in rows]


def attribute_v1_record(rec: V1HindsightRecord) -> dict[str, bool]:
    """Map one V1 item's raw/event/report linkage to the 7-stage survival boolean flags."""
    raw_present = bool(rec.memory_id)
    segmented = raw_present and (rec.content_len > 0 or rec.ocr_len > 0)
    observed = segmented and (rec.reviewed or rec.highlighted or bool(rec.event_ids))
    topic_assigned = observed and bool(rec.event_ids)
    selected = topic_assigned and (bool(rec.active_event_ids) or bool(rec.report_ids))
    synthesized = selected and bool(rec.report_ids)
    published = synthesized and bool(rec.report_ids)
    return {
        "raw_present": raw_present,
        "segmented": segmented,
        "observed": observed,
        "topic_assigned": topic_assigned,
        "selected": selected,
        "synthesized": synthesized,
        "published": published,
    }
