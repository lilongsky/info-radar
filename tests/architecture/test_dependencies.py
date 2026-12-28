"""AST-enforced unidirectional dependency and blind-read signature tests (ARCHITECTURE.md §2.3)."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC_INFORADAR = ROOT / "src" / "inforadar"
EVALS_DIR = ROOT / "evals"

FORBIDDEN_DOMAIN_MODULES = frozenset({
    "sqlite3", "httpx", "requests", "urllib", "socket",
    "subprocess", "shutil", "tempfile", "os", "pathlib", "time",
})
FORBIDDEN_WALL_CLOCK_CALLS = frozenset({
    "now", "utcnow", "today", "time", "monotonic", "perf_counter",
})
FORBIDDEN_BLIND_READ_PARAM_TOKENS = (
    "intent", "interest", "watch", "preference", "pref",
)
FORBIDDEN_NON_BOOTSTRAP_EXTERNAL = frozenset({"sqlite3", "httpx"})


def _module_parts_for(path: Path, base: Path) -> list[str]:
    rel = path.relative_to(base)
    parts = list(rel.with_suffix("").parts)
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return parts


def _layer_of(path: Path) -> tuple[str, str | None]:
    rel = path.relative_to(SRC_INFORADAR).parts
    top = rel[0]
    if top == "bootstrap.py":
        return ("bootstrap", None)
    if top == "__init__.py":
        return ("root", None)
    if top == "adapters":
        sub = rel[1] if len(rel) > 2 else "__init__"
        return ("adapters", sub)
    return (top, None)


def _resolve_import_targets(
    node: ast.AST,
    pkg_parts: list[str],
) -> list[str]:
    targets: list[str] = []
    if isinstance(node, ast.Import):
        for alias in node.names:
            targets.append(alias.name)
    elif isinstance(node, ast.ImportFrom):
        if node.level == 0:
            base = node.module or ""
            if base:
                targets.append(base)
                for alias in node.names:
                    targets.append(f"{base}.{alias.name}")
        else:
            climb = node.level - 1
            anchor = pkg_parts[: len(pkg_parts) - climb] if climb <= len(pkg_parts) else []
            mod_parts = node.module.split(".") if node.module else []
            resolved_base = ".".join(anchor + mod_parts)
            if resolved_base:
                targets.append(resolved_base)
            for alias in node.names:
                full = ".".join(anchor + mod_parts + [alias.name])
                if full:
                    targets.append(full)
    elif isinstance(node, ast.Call):
        func = node.func
        is_import_call = (
            (isinstance(func, ast.Name) and func.id in {"import_module", "__import__"})
            or (
                isinstance(func, ast.Attribute)
                and func.attr == "import_module"
            )
        )
        if is_import_call and node.args:
            arg0 = node.args[0]
            if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
                targets.append(arg0.value)
    return targets


def _check_domain_purity(tree: ast.AST, path: Path) -> list[str]:
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "open":
                violations.append(f"{path}:{node.lineno}: domain must not call open()")
            elif isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_WALL_CLOCK_CALLS:
                val = node.func.value
                owner = (
                    val.id
                    if isinstance(val, ast.Name)
                    else (val.attr if isinstance(val, ast.Attribute) else "")
                )
                if owner in {"datetime", "date", "time"}:
                    violations.append(
                        f"{path}:{node.lineno}: domain must not call {owner}.{node.func.attr}()"
                    )
    return violations


def scan_source_dependencies(
    source: str,
    file_path: Path,
    src_root: Path = ROOT / "src",
) -> list[str]:
    tree = ast.parse(source, filename=str(file_path))
    parts = _module_parts_for(file_path, src_root)
    is_init = file_path.name == "__init__.py"
    pkg_parts = parts if is_init else parts[:-1]
    layer, subpkg = _layer_of(file_path)

    violations: list[str] = []
    if layer == "domain":
        violations.extend(_check_domain_purity(tree, file_path))

    for node in ast.walk(tree):
        for target in _resolve_import_targets(node, pkg_parts):
            top_ext = target.split(".")[0]
            lineno = getattr(node, "lineno", 0)

            if layer == "domain" and top_ext in FORBIDDEN_DOMAIN_MODULES:
                violations.append(f"{file_path}:{lineno}: domain forbids '{target}'")
            if layer in {"contracts", "ports", "usecases", "entrypoints"} and top_ext in FORBIDDEN_NON_BOOTSTRAP_EXTERNAL:
                violations.append(f"{file_path}:{lineno}: {layer} forbids '{target}'")
            if layer == "contracts" and top_ext in {"numpy", "yaml"}:
                violations.append(f"{file_path}:{lineno}: contracts forbids '{target}'")

            if not target.startswith("inforadar"):
                continue
            tparts = target.split(".")
            if len(tparts) < 2:
                continue
            tlayer = tparts[1]
            if tlayer == "bootstrap" and layer != "bootstrap":
                violations.append(f"{file_path}:{lineno}: '{layer}' must not import bootstrap")
                continue

            if layer == "contracts" and tlayer != "contracts":
                violations.append(f"{file_path}:{lineno}: contracts forbids '{target}'")
            elif layer == "domain" and tlayer not in {"contracts", "domain"}:
                violations.append(f"{file_path}:{lineno}: domain forbids '{target}'")
            elif layer == "ports" and tlayer not in {"contracts", "ports"}:
                violations.append(f"{file_path}:{lineno}: ports forbids '{target}'")
            elif layer == "usecases" and tlayer not in {"contracts", "domain", "ports", "usecases"}:
                violations.append(f"{file_path}:{lineno}: usecases forbids '{target}'")
            elif layer == "adapters":
                if tlayer not in {"contracts", "ports", "adapters"}:
                    violations.append(f"{file_path}:{lineno}: adapters forbids '{target}'")
                elif tlayer == "adapters" and len(tparts) >= 3 and subpkg != "__init__" and tparts[2] != subpkg:
                    violations.append(
                        f"{file_path}:{lineno}: cross-adapter import '{subpkg}' -> '{tparts[2]}'"
                    )
            elif layer == "entrypoints" and tlayer not in {"contracts", "usecases", "entrypoints"}:
                violations.append(f"{file_path}:{lineno}: entrypoints forbids '{target}'")

    return violations


def scan_blind_read_signatures(source: str, file_path: Path) -> list[str]:
    tree = ast.parse(source, filename=str(file_path))
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "read":
            all_args = (
                list(node.args.posonlyargs)
                + list(node.args.args)
                + list(node.args.kwonlyargs)
            )
            param_names = [a.arg for a in all_args]
            for name in param_names:
                lower = name.lower()
                if any(tok in lower for tok in FORBIDDEN_BLIND_READ_PARAM_TOKENS):
                    violations.append(
                        f"{file_path}:{node.lineno}: Blind read() must not take '{name}'"
                    )
            if file_path.name == "reader.py" and "ports" in file_path.parts:
                if param_names != ["self", "segments", "glossary"]:
                    violations.append(
                        f"{file_path}:{node.lineno}: BlindReaderPort.read signature mismatch: {param_names}"
                    )
    return violations


def test_unidirectional_dependencies() -> None:
    violations: list[str] = []
    for py_file in sorted(SRC_INFORADAR.rglob("*.py")):
        source = py_file.read_text(encoding="utf-8")
        violations.extend(scan_source_dependencies(source, py_file))
        violations.extend(scan_blind_read_signatures(source, py_file))

    if EVALS_DIR.exists():
        for py_file in sorted(EVALS_DIR.rglob("*.py")):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                for target in _resolve_import_targets(node, []):
                    if target.startswith("sqlite3") or target.startswith("inforadar.bootstrap"):
                        violations.append(f"{py_file}:{getattr(node, 'lineno', 0)}: evals forbids '{target}'")

    assert not violations, "Architecture dependency violations:\n" + "\n".join(violations)


def test_negative_self_test_catches_domain_to_adapters_and_biased_read() -> None:
    synthetic_domain = SRC_INFORADAR / "domain" / "_synthetic_probe.py"
    samples = [
        "from inforadar.adapters.sqlite import connection\n",
        "from ..adapters import magpie\n",
        "def late():\n    import inforadar.adapters.sqlite.radar_store\n",
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from inforadar.adapters.magpie import client\n",
        "import importlib\nmod = importlib.import_module('inforadar.adapters.sqlite')\n",
        "import datetime\nx = datetime.datetime.now()\n",
    ]
    for code in samples:
        found = scan_source_dependencies(code, synthetic_domain)
        assert found, f"Scanner failed to catch synthetic violation: {code!r}"

    biased_read = "class FakeReader:\n    def read(self, segments, glossary, user_intents):\n        return []\n"
    assert scan_blind_read_signatures(biased_read, SRC_INFORADAR / "adapters" / "magpie" / "_probe.py")
