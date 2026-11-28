from __future__ import annotations

import fcntl
import re
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ..config import Settings
from ..db import Database, stable_id
from .markdown_store import MarkdownStore, atomic_text

LOCAL_ZONE = ZoneInfo("Asia/Singapore")
CONSTITUTION_PROMPT_LIMIT = 1500
_FEEDBACK_BLOCK = re.compile(
    r"^##[ \t]+最近反馈整理[ \t]*(?:\r?\n|\Z)(?P<body>.*?)(?=^##\s|\Z)",
    re.MULTILINE | re.DOTALL,
)
_FEEDBACK_ENTRIES = re.compile(r"\A(?:(?:[ \t]*\r?\n)*- (?:多关注|降低频率) · [^\n]*(?:\n|\Z))+")


def constitution(settings: Settings) -> str:
    file = settings.data / "constitution.md"
    if file.is_file():
        return file.read_text(encoding="utf-8")
    return "# 个人兴趣宪法\n"


def split_constitution_feedback(text: str) -> tuple[str, str]:
    """Keep the generated feedback section available as scoring preferences."""
    feedback = (match[0] for match in _FEEDBACK_BLOCK.finditer(text))
    return _FEEDBACK_BLOCK.sub("", text), "".join(feedback)


def replace_constitution(settings: Settings, text: str) -> None:
    _update_constitution(settings, lambda _current: text)


def _update_constitution(settings: Settings, update: Callable[[str], str]) -> None:
    settings.data.mkdir(parents=True, exist_ok=True)
    with (settings.data / ".constitution.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        original = constitution(settings)
        text = update(original)
        if original == text:
            return
        stamp = datetime.now(LOCAL_ZONE).strftime("%Y-%m-%d-%H%M%S-%f")
        atomic_text(settings.data / "constitution_history" / f"{stamp}.md", original)
        atomic_text(settings.data / "constitution.md", text)


def weekly_reflection(settings: Settings, db: Database, notes: MarkdownStore, moment: datetime) -> bool:
    if moment.weekday() != 6:
        return False
    monday = (moment - timedelta(days=6)).date()
    memory_id = stable_id("weekly-feedback", str(monday))
    if notes.get(memory_id) and db.rows("SELECT 1 FROM memory_notes WHERE memory_id=?", (memory_id,)):
        return False
    feedback = db.rows("""
        SELECT f.memory_id,e.title,f.vote,f.note FROM feedbacks f JOIN events e ON e.memory_id=f.event_id
        WHERE f.status='active' AND f.created_at>=? ORDER BY f.created_at DESC LIMIT 30
        """, ((moment.astimezone(timezone.utc) - timedelta(days=14)).isoformat(),))
    if not feedback:
        return False
    lines = []
    for item in feedback:
        signal = "多关注" if item["vote"] > 0 else "降低频率"
        title = " ".join(item["title"].splitlines())
        comment = " ".join(item["note"].split())
        lines.append(f"- {signal} · {title} {comment}".rstrip())
    section = "## 最近反馈整理\n\n" + "\n".join(lines[:12]) + "\n"

    def update(current: str) -> str:
        # Preserve handwritten text that follows the generated entries in this section.
        updated, count = _FEEDBACK_BLOCK.subn(
            lambda match: section + _FEEDBACK_ENTRIES.sub("", match["body"]), current, count=1,
        )
        if count:
            return updated
        return current.rstrip("\n") + "\n\n" + section

    _update_constitution(settings, update)
    # Presence of this note marks the week complete on subsequent runs.
    notes.write(memory_id, "feedbacks", f"{monday} 一周反馈", "最近 14 天的日报反馈",
                "\n".join(lines), tuple(item["memory_id"] for item in feedback))
    return True
