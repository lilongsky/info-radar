from __future__ import annotations

from ..db import Database, now, stable_id

MAX_SUMMARY_LINES = 4
MAX_SUMMARY_CHARS = 1200


def _merge_summary(existing: str | None, incoming: str) -> str:
    clean_incoming = " ".join(incoming.split()).strip()
    lines: list[str] = []
    if clean_incoming:
        lines.append(clean_incoming)
    if existing:
        for raw_line in existing.splitlines():
            line = " ".join(raw_line.split()).strip()
            if line and line not in lines:
                lines.append(line)
                if len(lines) >= MAX_SUMMARY_LINES:
                    break
    merged = "\n".join(lines[:MAX_SUMMARY_LINES])
    if len(merged) > MAX_SUMMARY_CHARS:
        merged = merged[: MAX_SUMMARY_CHARS - 1].rstrip() + "…"
    return merged


def update_entities(db: Database, names: tuple[str, ...], summary: str, *, event_id: str | None = None) -> None:
    stamp = now()
    with db.connect() as connection:
        for name in names:
            name = name.strip()
            if not name:
                continue
            entity_id = stable_id("entity", name.casefold())
            row = connection.execute(
                "SELECT summary FROM entities WHERE memory_id=?",
                (entity_id,),
            ).fetchone()
            merged = _merge_summary(row["summary"] if row else None, summary)
            connection.execute("""
                INSERT INTO entities(memory_id,name,summary,updated_at) VALUES (?,?,?,?)
                ON CONFLICT(memory_id) DO UPDATE SET name=excluded.name,
                    summary=excluded.summary,updated_at=excluded.updated_at
                """, (entity_id, name, merged, stamp))
            if event_id:
                connection.execute("""
                    INSERT OR IGNORE INTO event_entities(event_id, entity_id, created_at)
                    VALUES (?, ?, ?)
                    """, (event_id, entity_id, stamp))
