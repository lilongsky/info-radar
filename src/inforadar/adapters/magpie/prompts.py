"""Prompt template loader for versioned InfoRadar2 prompts."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

PROMPTS_DIR = Path(__file__).resolve().parents[4] / "prompts"


@lru_cache(maxsize=16)
def load_prompt(name: str, fallback: str = "") -> str:
    """Load a versioned Markdown prompt template from the repository prompts/ directory."""
    path = PROMPTS_DIR / f"{name}.md"
    if not path.is_file():
        return fallback
    text = path.read_text(encoding="utf-8").strip()
    return text or fallback
