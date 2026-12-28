"""Single-file line limit CI gate (ARCHITECTURE.md §2.3: warn >350, fail >500)."""

from __future__ import annotations

import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOFT_WARN_LINES = 350
HARD_FAIL_LINES = 500
TARGET_DIRS = (
    (ROOT / "src", (".py",)),
    (ROOT / "web", (".js", ".css")),
    (ROOT / "ops", (".py",)),
    (ROOT / "evals" / "scorers", (".py",)),
    (ROOT / "evals" / "hindsight", (".py",)),
)


def test_file_line_limits() -> None:
    failures: list[str] = []
    for directory, suffixes in TARGET_DIRS:
        if not directory.exists():
            continue
        for file_path in sorted(directory.rglob("*")):
            if not file_path.is_file() or file_path.suffix not in suffixes:
                continue
            line_count = len(file_path.read_text(encoding="utf-8").splitlines())
            if line_count > HARD_FAIL_LINES:
                failures.append(f"{file_path}: {line_count} lines (limit {HARD_FAIL_LINES})")
            elif line_count > SOFT_WARN_LINES:
                warnings.warn(
                    f"{file_path}: {line_count} lines exceeds soft target {SOFT_WARN_LINES}",
                    stacklevel=1,
                )

    assert not failures, "Line limit violations:\n" + "\n".join(failures)
