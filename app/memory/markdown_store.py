from __future__ import annotations

import fcntl
import os
import re
import tempfile
import uuid
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import yaml

from ..db import Database, now, parse_utc

_CATEGORY_PRIORITY = {"preferences": 0, "topics": 1, "entities": 2, "feedbacks": 3}
CATEGORIES = set(_CATEGORY_PRIORITY)
INDEX_LIMIT = 9000
_NOTE_BYTES_LIMIT = 128_000
_AUTO_WRITE_HEADROOM = 64
_TOPIC_SOURCE_LIMIT = 150
_TOPIC_INDEX_LIMIT = 15
_FEEDBACK_INDEX_LIMIT = 12
INDEX_LINK = re.compile(r"^-\s+\[[^]\n]+\]\(([\w-]+/[\w-]+\.md)\)", re.M)
_MANUAL_HEADING = "手动备注"
_TIMELINE_HEADING = "关键时间线"
_WIKI_HEADINGS = {"现状与定性", _TIMELINE_HEADING, "分歧与风向变化"}
_MARKDOWN_LINE = re.compile(r"[^\r\n]*(?:\r\n?|\n)|[^\r\n]+$")
_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)")
_HEADING = re.compile(r" {0,3}(#{1,2})(?:[ \t]+(.*))?")
_TIMELINE_ITEM = re.compile(r"-[ \t]+(\d{4}-\d{2}-\d{2})[：:]")
_LIST_ITEM = re.compile(r"[-+*][ \t]")
_EARLIEST = datetime.min.replace(tzinfo=timezone.utc)


class MemoryNoteTooLarge(ValueError):
    """The content required for a note exceeds the storage limit."""


def bounded_topic_sources(source_ids: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(source_ids))[-_TOPIC_SOURCE_LIMIT:]


def _markdown_lines(body: str) -> Iterator[tuple[int, str, str, str]]:
    """Yield the offset, original line, and fence markers before and after it."""
    fence = ""
    for line_match in _MARKDOWN_LINE.finditer(body):
        line = line_match[0]
        previous = fence
        if match := _FENCE.fullmatch(line.rstrip("\r\n")):
            marker, rest = match.groups()
            if fence:
                if marker.startswith(fence.lstrip(" ")) and not rest.strip(" \t"):
                    fence = ""
            elif marker[0] == "~" or "`" not in rest:
                fence = line[:match.end(1)]
        yield line_match.start(), line, previous, fence


def _unfenced_lines(body: str) -> Iterator[tuple[int, str]]:
    return ((offset, line) for offset, line, before, after in _markdown_lines(body) if not before and not after)


def _last_open_fence(text: str) -> tuple[int, str]:
    opening, fence = 0, ""
    for offset, _, before, fence in _markdown_lines(text):
        if fence and not before:
            opening = offset
    return opening, fence


def close_open_fences(text: str) -> str:
    """Close a trailing Markdown code fence with its original marker."""
    _, fence = _last_open_fence(text)
    if not fence:
        return text
    if text.endswith(("\r", "\n")):
        newline = "\r\n" if text.endswith("\r\n") else text[-1]
        return text + fence + newline
    return text + "\n" + fence


@dataclass(frozen=True)
class _Section:
    name: str
    heading: str
    content: str

    @property
    def text(self) -> str:
        return self.heading + self.content


def _section_name(heading: re.Match[str]) -> str:
    return re.sub(r"[ \t]+#+[ \t]*$", "", heading[2] or "").strip() if heading[1] == "##" else ""


def _sections(body: str) -> Iterator[_Section]:
    name, heading, start = "", "", 0
    for offset, line in _unfenced_lines(body):
        if match := _HEADING.fullmatch(line.rstrip("\r\n")):
            yield _Section(name, heading, body[start:offset])
            name, heading, start = _section_name(match), line, offset + len(line)
    yield _Section(name, heading, body[start:])


def _wiki_in_open_manual_fence(content: str) -> int | None:
    """Recover a legacy Wiki section swallowed by an unfinished manual fence."""
    boundary = None
    for offset, line, before, after in _markdown_lines(content):
        if not before or not after:
            boundary = None
        elif boundary is None and (heading := _HEADING.fullmatch(line.rstrip("\r\n"))):
            if _section_name(heading) in _WIKI_HEADINGS:
                boundary = offset
    return boundary


def _topic_parts(body: str, *, manual_to_end: bool = False) -> tuple[str, _Section]:
    """Separate remarks, allowing standard Wiki sections to resume in legacy notes."""
    wiki, remarks = [], []
    manual_heading = ""
    in_manual = False
    for section in _sections(body):
        if in_manual and manual_to_end:
            remarks.append(section.text)
        elif section.name == _MANUAL_HEADING:
            manual_heading = manual_heading or section.heading
            remarks.append(section.content)
            in_manual = True
        elif in_manual and section.name not in _WIKI_HEADINGS:
            remarks.append(section.text)
        else:
            wiki.append(section.text)
            in_manual = False
    content = "".join(remarks)
    if in_manual and not manual_to_end and (boundary := _wiki_in_open_manual_fence(content)) is not None:
        wiki.append(content[boundary:])
        content = content[:boundary]
    return "".join(wiki), _Section(_MANUAL_HEADING, manual_heading, content)


def _with_topic_manual(wiki: str, manual: _Section) -> str:
    wiki = close_open_fences(wiki)
    if not manual.heading:
        return wiki
    # Escape document-level headings in authored remarks while preserving fenced examples.
    content = "".join(
        line.replace("#", r"\#", 1) if not before and not after and _HEADING.fullmatch(line.rstrip("\r\n")) else line
        for _, line, before, after in _markdown_lines(close_open_fences(manual.content))
    )
    if wiki.strip() and not wiki.endswith(("\n\n", "\r\n\r\n")):
        wiki += "\n" if wiki.endswith("\n") else "\n\n"
    return wiki + manual.heading + content


def split_topic_manual(body: str) -> tuple[str, str]:
    """Return the Wiki and the manual remarks without their section heading."""
    wiki, manual = _topic_parts(body)
    return wiki.strip(), manual.content.strip()


def topic_manual_markdown(body: str) -> str:
    """Return the manual section ready to append to a Wiki."""
    return _with_topic_manual("", _topic_parts(body)[1])


def _edit_topic_manual(body: str, edited: str, *, manual_only: bool = False) -> str:
    wiki, previous_manual = _topic_parts(body)
    if manual_only:
        content = edited.strip()
        first = next(iter(content.splitlines(keepends=True)), "")
        if (heading := _HEADING.fullmatch(first.rstrip("\r\n"))) and _section_name(heading) == _MANUAL_HEADING:
            content = content[len(first):].strip()
        if not content:
            return wiki
        manual = _Section(_MANUAL_HEADING, f"## {_MANUAL_HEADING}\n", f"\n{content}\n")
    else:
        if not edited.endswith("\n"):
            edited += "\n"
        # A full edit of a normalized note sends the manual section as its final block.
        _, manual = _topic_parts(edited, manual_to_end=body.endswith(previous_manual.text))
    return _with_topic_manual(wiki, manual)


def _timeline_lines(body: str) -> Iterator[tuple[int, str, str]]:
    for offset, line in _unfenced_lines(body):
        if match := _TIMELINE_ITEM.match(line):
            yield offset, match[1], line


def topic_timeline_entries(body: str) -> Iterator[str]:
    """Yield real dated list lines in the first topic timeline section."""
    for section in _sections(body):
        if section.name == _TIMELINE_HEADING:
            yield from (line for _, _, line in _timeline_lines(section.content))
            break


def _split_at(body: str, offsets: Iterable[int]) -> list[str]:
    start, items = 0, []
    for end in offsets:
        items.append(body[start:end])
        start = end
    return [*items, body[start:]]


def _truncate_block(block: str, budget: int) -> str:
    newline = ""
    if block.endswith(("\r", "\n")):
        newline = "\r\n" if block.endswith("\r\n") else block[-1]
    if len(newline) > budget:
        return ""
    prefix = block.encode("utf-8")[:budget - len(newline)].decode("utf-8", errors="ignore")
    opening, fence = _last_open_fence(prefix)
    if not fence:
        return prefix + newline

    # Close a truncated fence so later sections keep their Markdown structure.
    leading = prefix[:opening]
    closing = (newline or "\n") + fence + newline
    remaining = budget - len(leading.encode("utf-8")) - len(closing)
    fenced = prefix[opening:].encode("utf-8")[:max(0, remaining)].decode("utf-8", errors="ignore")
    if "\n" not in fenced and "\r" not in fenced:
        return leading
    return leading + fenced.rstrip("\r\n") + closing


def _drop_items(items: list[str], order: Iterable[int], excess: int, *, keep_prefix_of: int | None = None) -> int:
    for index in order:
        size = len(items[index].encode("utf-8"))
        if index == keep_prefix_of and size > excess:
            items[index] = _truncate_block(items[index], size - excess)
            return 0
        excess -= size
        items[index] = ""
        if excess <= 0:
            break
    return excess


def _trim_body(body: str, budget: int, *, headroom: int = 0) -> str:
    body_bytes = len(body.encode("utf-8"))
    if body_bytes <= budget - headroom:
        return body

    sections = list(_sections(body))
    required = sum(len(section.text.encode("utf-8")) for section in sections if section.name == _MANUAL_HEADING)
    if required > budget:
        raise MemoryNoteTooLarge("Memory note frontmatter and manual remarks exceed 128,000 bytes")
    excess = body_bytes - max(budget - headroom, required)
    if excess <= 0:
        return body
    leading_newlines = len(body) - len(body.lstrip("\r\n"))
    if excess <= leading_newlines:
        return body[excess:]

    # A metadata toggle on a full note can usually be accommodated by a short tail cut.
    if not headroom and excess <= _AUTO_WRITE_HEADROOM:
        for index in range(len(sections) - 1, -1, -1):
            section = sections[index]
            if section.name == _MANUAL_HEADING:
                continue
            text = section.text
            room = len(text.encode("utf-8")) - excess
            if room >= 0:
                prefix = _truncate_block(text, room)
                return "".join(prefix if item == index else entry.text for item, entry in enumerate(sections))

    for index, section in enumerate(sections):
        if section.name != _TIMELINE_HEADING:
            continue
        dates = list(_timeline_lines(section.content))
        # Keep the newest dated item for the block pass if complete older items are insufficient.
        if len(dates) > 1:
            items = _split_at(section.content, (offset for offset, _, _ in dates))
            oldest_first = sorted(range(1, len(items)), key=lambda item: dates[item - 1][1])
            excess = _drop_items(items, oldest_first[:-1], excess)
            sections[index] = _Section(section.name, section.heading, "".join(items))
            if excess <= 0:
                return "".join(entry.text for entry in sections)
        break

    # Leave the separator after frontmatter until the rest of the body has been considered.
    order = list(range(len(sections)))
    if not sections[0].content.strip():
        order.append(order.pop(0))
    editable = [index for index in order if sections[index].name != _MANUAL_HEADING]
    last_content = next((index for index in reversed(editable) if sections[index].content.strip()), None)
    if last_content is None:
        last_content = next((index for index in reversed(editable) if sections[index].heading), None)
    rendered = [section.text for section in sections]
    for index in editable:
        section = sections[index]
        offsets = (offset for offset, line in _unfenced_lines(section.content)
                   if offset and (not line.strip() or _LIST_ITEM.match(line)))
        items = [section.heading, *_split_at(section.content, offsets)]
        keep = None
        if index == last_content:
            keep = next(item for item in range(len(items) - 1, -1, -1) if items[item].strip())
        excess = _drop_items(items, [*range(1, len(items)), 0], excess, keep_prefix_of=keep)
        rendered[index] = "".join(items)
        if excess <= 0:
            break
    return "".join(rendered)


def _normalize_topic_meta(meta: dict) -> None:
    if not isinstance(meta.get("slug"), str):
        meta.pop("slug", None)
    pinned = meta.get("pinned")
    meta["pinned"] = pinned is True or (isinstance(pinned, str) and pinned.strip().lower() == "true")
    stamp = meta.get("last_event_at")
    if isinstance(stamp, date):
        stamp = stamp.isoformat()
    meta["last_event_at"] = stamp if isinstance(stamp, str) else ""
    try:
        meta["event_count"] = max(0, int(meta.get("event_count", 0)))
    except (TypeError, ValueError, OverflowError):
        meta["event_count"] = 0
    names = meta.get("entity_names")
    meta["entity_names"] = [name for name in names if isinstance(name, str)] if isinstance(names, (list, tuple)) else []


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
            if len(rel.parts) != 2 or rel.parts[0] not in CATEGORIES or resolved.stat().st_size > _NOTE_BYTES_LIMIT:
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
            if note.type == "topics":
                _normalize_topic_meta(meta)
            return note, meta
        except (OSError, KeyError, TypeError, UnicodeError, ValueError, yaml.YAMLError):
            return None

    def _read(self, path: Path) -> MemoryNote | None:
        entry = self._read_entry(path)
        return entry[0] if entry else None

    def read_body(self, note: MemoryNote) -> str:
        """Read the stored body with its original Markdown whitespace."""
        with (self.root / note.relative_path).open(encoding="utf-8", newline="") as stream:
            return re.split(r"\r?\n---\r?\n", stream.read(), maxsplit=1)[1]

    def all(self) -> list[MemoryNote]:
        return [note for group in sorted(CATEGORIES) for path in sorted((self.root / group).glob("*.md"))
                if (note := self._read(path)) is not None]

    def indexed(self) -> list[MemoryNote]:
        return [note for rel in dict.fromkeys(INDEX_LINK.findall(self.index()))
                if (note := self._read(self.root / rel)) is not None and note.status == "active"]

    def get_entry(self, memory_id: str) -> tuple[MemoryNote, dict] | None:
        try:
            memory_id = str(uuid.UUID(memory_id))
        except ValueError:
            return None
        for category in sorted(CATEGORIES):
            if entry := self._read_entry(self.root / category / f"{memory_id}.md"):
                return entry
        return None

    def get(self, memory_id: str) -> MemoryNote | None:
        entry = self.get_entry(memory_id)
        return entry[0] if entry else None

    def _entries(self, category: str) -> Iterator[tuple[MemoryNote, dict]]:
        for path in sorted((self.root / category).glob("*.md")):
            if (entry := self._read_entry(path)) and entry[0].type == category:
                yield entry

    def _active_entries(self, category: str) -> Iterator[tuple[MemoryNote, dict]]:
        return (entry for entry in self._entries(category) if entry[0].status == "active")

    def active_preferences(self) -> list[tuple[MemoryNote, str | None]]:
        return [(note, slug if isinstance(slug := meta.get("slug"), str) else None)
                for note, meta in self._active_entries("preferences")]

    def active_topics(self) -> list[tuple[MemoryNote, dict]]:
        def rank(entry: tuple[MemoryNote, dict]) -> tuple[bool, datetime]:
            note, meta = entry
            stamp = parse_utc(meta["last_event_at"]) or parse_utc(note.updated_at) or _EARLIEST
            return meta["pinned"], stamp

        return sorted(self._active_entries("topics"), key=rank, reverse=True)

    @contextmanager
    def _write_lock(self) -> Iterator[None]:
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / ".write.lock").open("a") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            yield

    def set_topic_pinned(self, memory_id: str, pinned: bool) -> tuple[MemoryNote, dict] | None:
        with self._write_lock():
            entry = self.get_entry(memory_id)
            if entry is None or entry[0].type != "topics":
                return None
            note, meta = entry
            meta["pinned"] = pinned
            if pinned and note.status == "archived":
                meta["status"] = "active"
            body = self.read_body(note)
            try:
                self._save_entry(note.relative_path, meta, body, trim=False)
            except MemoryNoteTooLarge:
                self._save_entry(note.relative_path, meta, body, headroom=0)
            return self.get_entry(memory_id)

    def edit_body(self, memory_id: str, text: str, *, manual_only: bool = False) -> MemoryNote | None:
        """Save an edited note or update the manual remarks in a topic."""
        with self._write_lock():
            entry = self.get_entry(memory_id)
            if entry is None:
                return None
            note, meta = entry
            if note.type != "topics":
                updated, _ = self._write_locked(note.memory_id, note.type, note.title, note.description, text,
                                                note.source_ids, note.status, current=entry, trim=False)
                return updated
            body = _edit_topic_manual(self.read_body(note), text, manual_only=manual_only)
            meta["updated_at"] = now()
            self._save_entry(note.relative_path, meta, body, trim=False)
            return self.get(memory_id)

    def write(self, memory_id: str, category: str, title: str, description: str, body: str | None,
              source_ids: tuple[str, ...] = (), status: str = "active", *, slug: str | None = None,
              extra_meta: dict | None = None) -> MemoryNote:
        """Write a note. A None body updates an existing note's frontmatter only."""
        memory_id = str(uuid.UUID(memory_id))
        with self._write_lock():
            note, _ = self._write_locked(memory_id, category, title, description, body, source_ids, status,
                                         current=self.get_entry(memory_id), slug=slug, extra_meta=extra_meta)
            return note

    def _write_locked(self, memory_id: str, category: str, title: str, description: str, body: str | None,
                      source_ids: tuple[str, ...], status: str = "active", *,
                      current: tuple[MemoryNote, dict] | None, slug: str | None = None,
                      extra_meta: dict | None = None, trim: bool = True) -> tuple[MemoryNote, dict]:
        """Write using the entry read while holding _write_lock."""
        if category not in CATEGORIES or status not in {"active", "superseded", "archived"}:
            raise ValueError("Invalid memory category or status")
        if current and current[0].type != category:
            raise ValueError("Existing memory category cannot change")
        rel = f"{category}/{memory_id}.md"
        meta = dict(memory_id=memory_id, type=category, title=title[:250], description=description[:500],
                    updated_at=now(), status=status, source_ids=list(source_ids))
        custom = {**(current[1] if current else {}), **(extra_meta or {})}
        meta.update({key: value for key, value in custom.items() if key not in meta})
        if category in {"preferences", "topics"} and isinstance(slug, str):
            meta["slug"] = slug
        if category == "preferences" and not isinstance(meta.get("slug"), str):
            meta.pop("slug", None)

        if category == "topics":
            _normalize_topic_meta(meta)

        if body is None:
            if current is None:
                raise ValueError("A new memory note requires a body")
            rendered = self.read_body(current[0])
        elif category == "topics":
            rendered = "\n" + body.lstrip("\r\n")
            if not rendered.endswith("\n"):
                rendered += "\n"
        else:
            rendered = f"\n{body.strip()}\n"
        self._save_entry(rel, meta, rendered, trim=trim)
        entry = self.get_entry(memory_id)
        if entry is None:
            raise RuntimeError("Could not read updated memory")
        return entry

    def _save_entry(self, rel: str, meta: dict, body: str, *, trim: bool = True,
                    headroom: int = _AUTO_WRITE_HEADROOM) -> None:
        is_topic = meta["type"] == "topics"
        if is_topic:
            sources = meta.get("source_ids")
            meta["source_ids"] = list(bounded_topic_sources(map(str, sources))) if isinstance(sources, list) else []
            body = _with_topic_manual(*_topic_parts(body))
        header = "---\n" + yaml.safe_dump(meta, allow_unicode=True, sort_keys=False) + "---\n"
        budget = _NOTE_BYTES_LIMIT - len(header.encode("utf-8"))
        # YAML uses one more byte for `false` when a topic is unpinned.
        if is_topic and meta["pinned"] is True:
            budget -= 1
        if trim:
            body = _trim_body(body, budget, headroom=headroom)
        elif len(body.encode("utf-8")) > budget:
            raise MemoryNoteTooLarge("Memory note exceeds the 128,000-byte limit")
        atomic_text(self.root / rel, header + body)
        self._refresh_index()
        self.db.execute("""
            INSERT INTO memory_notes VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(memory_id) DO UPDATE SET title=excluded.title,
                description=excluded.description,updated_at=excluded.updated_at,status=excluded.status
            """, (meta["memory_id"], meta["type"], meta["title"], meta["description"], rel,
                  meta["updated_at"], meta.get("status") or "active"))

    def _refresh_index(self) -> None:
        notes = []
        for category in sorted(_CATEGORY_PRIORITY, key=_CATEGORY_PRIORITY.__getitem__):
            if category == "topics":
                notes.extend(note for note, _ in self.active_topics()[:_TOPIC_INDEX_LIMIT])
                continue
            ranked = sorted((note for note, _ in self._active_entries(category)),
                            key=lambda note: note.updated_at, reverse=True)
            notes.extend(ranked[:_FEEDBACK_INDEX_LIMIT] if category == "feedbacks" else ranked)

        index = "# 记忆索引\n\n"
        for note in notes:
            title_text = " ".join(note.title.replace("]", "").replace("[", "").split()) or note.memory_id
            line = f"- [{title_text}]({note.relative_path}) — {' '.join(note.description.split())}\n"
            if len(index) + len(line) > INDEX_LIMIT:
                break
            index += line
        atomic_text(self.root / "MEMORY.md", index)
