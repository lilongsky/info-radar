"""Golden set & thresholds SHA-256 integrity guard (ARCHITECTURE.md §0 #10)."""

from __future__ import annotations

import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = ROOT / "evals" / "golden"
MANIFEST_PATH = GOLDEN_DIR / "manifest.sha256"
THRESHOLDS_PATH = ROOT / "evals" / "policies" / "thresholds.json"


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_golden_manifest_matches_all_files() -> None:
    assert MANIFEST_PATH.exists(), f"Missing golden manifest: {MANIFEST_PATH}"
    assert THRESHOLDS_PATH.exists(), f"Missing thresholds file: {THRESHOLDS_PATH}"

    recorded: dict[str, str] = {}
    for raw_line in MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split(maxsplit=1)
        assert len(parts) == 2, f"Malformed manifest line: {raw_line!r}"
        digest = parts[0]
        rel_path = parts[1].lstrip("*").lstrip("./")
        recorded[rel_path] = digest

    expected_files: list[Path] = [
        p for p in sorted(GOLDEN_DIR.rglob("*"))
        if p.is_file() and p.name != "manifest.sha256"
    ]
    expected_files.append(THRESHOLDS_PATH)
    assert expected_files, "No golden files found to guard"

    evals_root = ROOT / "evals"
    for file_path in expected_files:
        rel_from_root = file_path.relative_to(ROOT).as_posix()
        candidates = [rel_from_root]
        if file_path.is_relative_to(evals_root):
            candidates.append(file_path.relative_to(evals_root).as_posix())
        if file_path.is_relative_to(GOLDEN_DIR):
            candidates.append(file_path.relative_to(GOLDEN_DIR).as_posix())
        matched_key = next((c for c in candidates if c in recorded), None)
        assert matched_key is not None, f"Unlisted golden/policy file: {rel_from_root}"
        actual = _sha256_file(file_path)
        assert actual == recorded[matched_key], (
            f"SHA-256 mismatch for {rel_from_root}: expected {recorded[matched_key]}, got {actual}"
        )
