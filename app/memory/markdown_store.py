from __future__ import annotations

import fcntl
import os
import re
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

import yaml

from ..db import Database, now

_CATEGORY_PRIORITY = {"preferences": 0, "topics": 1, "entities": 2, "feedbacks": 3}
CATEGORIES = set(_CATEGORY_PRIORITY)
INDEX_LIMIT = 9000
_FEEDBACK_INDEX_LIMIT = 12
INDEX_LINK = re.compile(r"^-\s+\[[^]\n]+\]\(([\w-]+/[\w-]+\.md)\)", re.M)


def atomic_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as out:
        temp = Path(out.name)
        try:
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


@dataclass(frozen=True)
class MemoryNote:
    memory_id: str
    type: str
    title: str
    description: str
    text: str
    updated_at: str
    status: str
    source_ids: tuple[str, ...]
    relative_path: str


class MarkdownStore:
    def __init__(self, root: Path, db: Database):
        self.root = root.resolve()
        self.db = db

    def index(self) -> str:
        index = self.root / "MEMORY.md"
        if index.is_file():
            with index.open(encoding="utf-8") as stream:
                return stream.read(INDEX_LIMIT)
        return "# 记忆索引\n"

    def _read_entry(self, path: Path) -> tuple[MemoryNote, dict] | None:
        try:
            resolved = path.resolve(strict=True)
            rel = resolved.relative_to(self.root)
            if len(rel.parts) != 2 or rel.parts[0] not in CATEGORIES or resolved.stat().st_size > 128_000:
                return None
            content = resolved.read_text(encoding="utf-8")
            if not content.startswith("---\n"):
                return None
            header, body = content[4:].split("\n---\n", 1)
            meta = yaml.safe_load(header)
            if not isinstance(meta, dict):
                return None
            memory_id = str(uuid.UUID(str(meta["memory_id"])))
            if memory_id != rel.stem or meta["type"] != rel.parts[0]:
                return None
            raw_sources = meta.get("source_ids")
            source_ids = tuple(map(str, raw_sources)) if isinstance(raw_sources, list) else ()
            note = MemoryNote(memory_id, meta["type"], str(meta["title"]), str(meta["description"]),
                              body.strip(), str(meta["updated_at"]), str(meta.get("status") or "active"),
                              source_ids, rel.as_posix())
            return note, meta
        except (OSError, KeyError, TypeError, UnicodeError, ValueError, yaml.YAMLError):
            return None

    def _read(self, path: Path) -> MemoryNote | None:
        entry = self._read_entry(path)
        return entry[0] if entry else None

    def all(self) -> list[MemoryNote]:
        return [note for group in sorted(CATEGORIES) for path in sorted((self.root / group).glob("*.md"))
                if (note := self._read(path)) is not None]

    def indexed(self) -> list[MemoryNote]:
        return [note for rel in dict.fromkeys(INDEX_LINK.findall(self.index()))
                if (note := self._read(self.root / rel)) is not None and note.status == "active"]

    def _lookup(self, memory_id: str) -> tuple[MemoryNote, dict] | None:
        try:
            memory_id = str(uuid.UUID(memory_id))
        except ValueError:
            return None
        for category in sorted(CATEGORIES):
            if entry := self._read_entry(self.root / category / f"{memory_id}.md"):
                return entry
        return None

    def get(self, memory_id: str) -> MemoryNote | None:
        entry = self._lookup(memory_id)
        return entry[0] if entry else None

    def active_preferences(self) -> list[tuple[MemoryNote, str | None]]:
        preferences = []
        for path in sorted((self.root / "preferences").glob("*.md")):
            if entry := self._read_entry(path):
                note, meta = entry
                if note.type == "preferences" and note.status == "active":
                    slug = meta.get("slug")
                    preferences.append((note, slug if isinstance(slug, str) else None))
        return preferences

    def write(self, memory_id: str, category: str, title: str, description: str, body: str,
              source_ids: tuple[str, ...] = (), status: str = "active", *, slug: str | None = None) -> MemoryNote:
        memory_id = str(uuid.UUID(memory_id))
        if category not in CATEGORIES or status not in {"active", "superseded", "archived"}:
            raise ValueError("Invalid memory category or status")
        self.root.mkdir(parents=True, exist_ok=True)
        rel = f"{category}/{memory_id}.md"
        meta = dict(memory_id=memory_id, type=category, title=title[:250], description=description[:500],
                    updated_at=now(), status=status, source_ids=list(source_ids))
        with (self.root / ".write.lock").open("a") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            current = self._lookup(memory_id)
            if current and current[0].type != category:
                raise ValueError("Existing memory category cannot change")
            if slug is None and current:
                slug = current[1].get("slug")
            if category == "preferences" and isinstance(slug, str):
                meta["slug"] = slug
            atomic_text(self.root / rel, "---\n" + yaml.safe_dump(meta, allow_unicode=True,
                        sort_keys=False) + "---\n\n" + body.strip() + "\n")
            notes = sorted((note for note in self.all() if note.status == "active"),
                           key=lambda note: (-_CATEGORY_PRIORITY[note.type], note.updated_at), reverse=True)
            index = "# 记忆索引\n\n"
            feedbacks = 0
            for note in notes:
                if note.type == "feedbacks":
                    if feedbacks == _FEEDBACK_INDEX_LIMIT:
                        break
                    feedbacks += 1
                title_text = " ".join(note.title.replace("]", "").replace("[", "").split()) or note.memory_id
                line = f"- [{title_text}]({note.relative_path}) — {' '.join(note.description.split())}\n"
                if len(index) + len(line) > INDEX_LIMIT:
                    break
                index += line
            atomic_text(self.root / "MEMORY.md", index)
            self.db.execute("""
                INSERT INTO memory_notes VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(memory_id) DO UPDATE SET title=excluded.title,
                    description=excluded.description,updated_at=excluded.updated_at,status=excluded.status
                """, (memory_id, category, meta["title"], meta["description"], rel,
                      meta["updated_at"], status))
        note = self.get(memory_id)
        if note is None:
            raise RuntimeError("Could not read updated memory")
        return note
