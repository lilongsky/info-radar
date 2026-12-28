"""Deterministic record/replay fixture wrapper for Magpie cloud responses."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal


class RecorderMissError(KeyError):
    """Raised in strict replay mode when a fixture entry is missing."""


def compute_request_key(stage: str, model: str, payload: Mapping[str, Any]) -> str:
    """Compute a deterministic SHA-256 fixture lookup key."""
    canonical = json.dumps(
        {"stage": stage, "model": model, "payload": payload},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


class MagpieRecorder:
    """Reads and writes deterministic JSON fixtures for `radar replay --offline`."""

    def __init__(
        self,
        fixture_path: str | Path,
        *,
        mode: Literal["replay", "record", "passthrough"] = "replay",
    ) -> None:
        self.path = Path(fixture_path)
        self.mode = mode
        self._lock = threading.Lock()
        self._entries: dict[str, dict[str, Any]] = self._load()

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self.path.is_file():
            return {}
        raw = json.loads(self.path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return {str(k): dict(v) for k, v in raw.items() if isinstance(v, Mapping)}
        if isinstance(raw, list):
            out: dict[str, dict[str, Any]] = {}
            for item in raw:
                if isinstance(item, Mapping) and "key" in item and isinstance(item.get("response"), Mapping):
                    out[str(item["key"])] = dict(item["response"])
            return out
        return {}

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(self._entries, indent=2, sort_keys=True, ensure_ascii=False)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", dir=str(self.path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(encoded + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise

    def has(self, key: str) -> bool:
        """Return True if a recorded response exists for `key`."""
        with self._lock:
            return key in self._entries

    def get_or_record(
        self,
        *,
        stage: str,
        model: str,
        payload: Mapping[str, Any],
        live_fn: Callable[[], Mapping[str, Any]] | None = None,
        explicit_key: str | None = None,
    ) -> dict[str, Any]:
        """Replay recorded JSON or invoke `live_fn` (outside lock) and persist atomically."""
        key = explicit_key or compute_request_key(stage, model, payload)
        if self.mode == "replay":
            with self._lock:
                if key not in self._entries:
                    raise RecorderMissError(f"No recorded Magpie fixture for key={key} stage={stage}")
                return dict(self._entries[key])

        if self.mode == "record":
            with self._lock:
                if key in self._entries:
                    return dict(self._entries[key])

        if live_fn is None:
            raise RecorderMissError(f"Live function required in mode={self.mode} for key={key}")
        response = dict(live_fn())
        if self.mode == "record":
            with self._lock:
                if key not in self._entries:
                    self._entries[key] = response
                    self._save()
                return dict(self._entries[key])
        return response
