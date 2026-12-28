"""SQL boundary and static OR REPLACE prohibition tests (ARCHITECTURE.md §2.3 & §4.2)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC_INFORADAR = ROOT / "src" / "inforadar"
EVALS_DIR = ROOT / "evals"
MIGRATIONS_DIR = ROOT / "migrations"
OPS_DIR = ROOT / "ops"

SQL_STATEMENT_RE = re.compile(
    r"\b(?:SELECT\s+.+?\s+FROM|INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|CREATE\s+TABLE|ALTER\s+TABLE|DROP\s+TABLE|PRAGMA\s+\w+)\b",
    re.IGNORECASE | re.DOTALL,
)
MUTATING_SQL_RE = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|REPLACE)\b",
    re.IGNORECASE,
)
OR_REPLACE_RE = re.compile(r"\bOR\s+REPLACE\b", re.IGNORECASE)


def _is_sqlite_adapter(path: Path) -> bool:
    rel = path.relative_to(SRC_INFORADAR).parts
    return len(rel) >= 2 and rel[0] == "adapters" and rel[1] == "sqlite"


def _is_v1_bridge(path: Path) -> bool:
    rel = path.relative_to(SRC_INFORADAR).parts
    return len(rel) >= 2 and rel[0] == "adapters" and rel[1] == "v1_bridge"


def _extract_string_literals(source: str, path: Path) -> list[tuple[int, str]]:
    tree = ast.parse(source, filename=str(path))
    out: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            out.append((node.lineno, node.value))
    return out


def test_sql_only_inside_sqlite_adapter() -> None:
    violations: list[str] = []
    for py_file in sorted(SRC_INFORADAR.rglob("*.py")):
        if _is_sqlite_adapter(py_file):
            continue
        source = py_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(py_file))

        if _is_v1_bridge(py_file):
            # v1_bridge is narrowly allowlisted for read-only mode=ro SELECT queries only.
            uses_sqlite = any(
                (isinstance(n, ast.Import) and any(a.name == "sqlite3" for a in n.names))
                or (isinstance(n, ast.ImportFrom) and n.module == "sqlite3")
                for n in ast.walk(tree)
            )
            if uses_sqlite and ("mode=ro" not in source or "query_only" not in source):
                violations.append(f"{py_file}: v1_bridge sqlite3 access must enforce mode=ro and query_only")
            for lineno, text in _extract_string_literals(source, py_file):
                if SQL_STATEMENT_RE.search(text) and MUTATING_SQL_RE.search(text):
                    violations.append(f"{py_file}:{lineno}: v1_bridge allows read-only SELECT only")
            continue

        for node in ast.walk(tree):
            if isinstance(node, ast.Import) and any(a.name == "sqlite3" for a in node.names):
                violations.append(f"{py_file}:{node.lineno}: sqlite3 import forbidden outside adapters/sqlite")
            if isinstance(node, ast.ImportFrom) and node.module == "sqlite3":
                violations.append(f"{py_file}:{node.lineno}: sqlite3 import forbidden outside adapters/sqlite")
        for lineno, text in _extract_string_literals(source, py_file):
            if SQL_STATEMENT_RE.search(text):
                violations.append(f"{py_file}:{lineno}: SQL literal forbidden outside adapters/sqlite")

    if EVALS_DIR.exists():
        for py_file in sorted(EVALS_DIR.rglob("*.py")):
            source = py_file.read_text(encoding="utf-8")
            for lineno, text in _extract_string_literals(source, py_file):
                if SQL_STATEMENT_RE.search(text):
                    violations.append(f"{py_file}:{lineno}: SQL literal forbidden inside evals/")

    assert not violations, "SQL boundary violations:\n" + "\n".join(violations)


def test_no_or_replace_anywhere() -> None:
    violations: list[str] = []
    for base, pattern in [(SRC_INFORADAR, "*.py"), (MIGRATIONS_DIR, "*.sql"), (OPS_DIR, "*.py")]:
        if not base.exists():
            continue
        for file_path in sorted(base.rglob(pattern)):
            content = file_path.read_text(encoding="utf-8")
            for idx, line in enumerate(content.splitlines(), start=1):
                if OR_REPLACE_RE.search(line):
                    violations.append(f"{file_path}:{idx}: forbidden 'OR REPLACE'")
    assert not violations, "OR REPLACE violations:\n" + "\n".join(violations)
