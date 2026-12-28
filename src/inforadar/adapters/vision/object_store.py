"""Content-addressed object store under objects/sha256/<ab>/<cd>/<sha256>."""

from __future__ import annotations

import hashlib
import os
import re
import tempfile
from collections.abc import Callable
from pathlib import Path

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


def _validate_sha256(sha256: str) -> str:
    norm = sha256.strip().lower()
    if not _HEX64.match(norm):
        raise ValueError(f"Invalid sha256 digest: {sha256!r}")
    return norm


class ContentAddressedObjectStore:
    """Immutable SHA-256 object store with reference-checked garbage collection."""

    def __init__(self, objects_root: str | Path) -> None:
        self.root = Path(objects_root) / "sha256"

    def path_for(self, sha256: str) -> Path:
        """Return the sharded filesystem path objects/sha256/<ab>/<cd>/<sha256>."""
        digest = _validate_sha256(sha256)
        return self.root / digest[:2] / digest[2:4] / digest

    def put_bytes(self, data: bytes) -> str:
        """Store bytes atomically by SHA-256 and return the digest."""
        digest = hashlib.sha256(data).hexdigest()
        target = self.path_for(digest)
        if target.is_file():
            return digest
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{digest}.", dir=str(target.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise
        return digest

    def get_bytes(self, sha256: str) -> bytes | None:
        """Retrieve object bytes by SHA-256 or None if absent."""
        target = self.path_for(sha256)
        if not target.is_file():
            return None
        return target.read_bytes()

    def exists(self, sha256: str) -> bool:
        """Return True if the SHA-256 object exists on disk."""
        return self.path_for(sha256).is_file()

    def delete_unreferenced(
        self,
        sha256: str,
        is_referenced: Callable[[str], bool],
    ) -> bool:
        """Delete an object ONLY if is_referenced(sha256) returns False."""
        digest = _validate_sha256(sha256)
        if is_referenced(digest):
            return False
        target = self.path_for(digest)
        if not target.is_file():
            return False
        target.unlink()
        return True

    def gc_unreferenced(
        self,
        is_referenced: Callable[[str], bool],
        limit: int = 500,
    ) -> int:
        """Scan up to `limit` objects and delete only those confirmed unreferenced."""
        if not self.root.is_dir():
            return 0
        removed = 0
        scanned = 0
        for path in sorted(self.root.rglob("*")):
            if not path.is_file() or path.name.startswith("."):
                continue
            if scanned >= limit:
                break
            scanned += 1
            if _HEX64.match(path.name) and not is_referenced(path.name):
                path.unlink(missing_ok=True)
                removed += 1
        return removed
