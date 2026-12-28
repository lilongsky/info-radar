"""Local Ollama bge-m3 embedding adapter with Mac mini GPU flock, keep_alive, unload, and 413 split."""

from __future__ import annotations

import fcntl
import os
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

import httpx

_DEFAULT_GPU_LOCK_FILE = "/tmp/macmini_heavy_gpu.lock"
_DEFAULT_GPU_WAIT_SEC = 10.0


class EmbedderUnavailableError(RuntimeError):
    """Raised when the local Ollama embedding endpoint is unreachable, busy, or unhealthy."""


@contextmanager
def _gpu_lock(lock_path: str | Path, wait_seconds: float) -> Iterator[None]:
    """Acquire shared Mac mini heavy GPU flock without blocking past `wait_seconds`."""
    path = Path(lock_path)
    try:
        fd = os.open(str(path), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o666)
    except OSError as exc:
        raise EmbedderUnavailableError(f"GPU lock unavailable: {exc}") from exc

    deadline = time.monotonic() + max(0.0, float(wait_seconds))
    acquired = False
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise EmbedderUnavailableError("GPU lock busy") from exc
                time.sleep(min(0.1, remaining))
        yield
    finally:
        if acquired:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(fd)


class OllamaEmbedder:
    """Local Ollama embedding client with pooled HTTP, GPU lock guard, and clean unload."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        model: str = "bge-m3",
        model_ver: str = "bge-m3-v1",
        timeout: float = 15.0,
        client: httpx.Client | None = None,
        lock_file: str | Path | None = None,
        gpu_wait_seconds: float | None = None,
        keep_alive: str | int | None = None,
    ) -> None:
        raw_url = (
            base_url
            or os.environ.get("OLLAMA_BASE_URL")
            or "http://127.0.0.1:11434/api/embed"
        ).strip()
        self.embed_url = raw_url.rstrip("/")
        if self.embed_url.endswith("/api"):
            self.embed_url = f"{self.embed_url}/embed"
        elif not self.embed_url.endswith("/api/embed"):
            self.embed_url = f"{self.embed_url}/api/embed"
        base_root = self.embed_url.rsplit("/api/embed", 1)[0]
        self.tags_url = f"{base_root}/api/tags"
        self.ps_url = f"{base_root}/api/ps"
        self.generate_url = f"{base_root}/api/generate"
        self._model = model
        self._model_ver = model_ver
        self._timeout = timeout
        self._client = client
        self._owned_client: httpx.Client | None = None
        self._lock_file = Path(lock_file) if lock_file is not None else None
        if gpu_wait_seconds is not None:
            self._gpu_wait_seconds = max(0.0, float(gpu_wait_seconds))
        else:
            raw_wait = os.environ.get("GPU_LOCK_WAIT_SEC", "").strip()
            try:
                self._gpu_wait_seconds = max(0.0, float(raw_wait)) if raw_wait else _DEFAULT_GPU_WAIT_SEC
            except ValueError:
                self._gpu_wait_seconds = _DEFAULT_GPU_WAIT_SEC
        if keep_alive is not None:
            self._keep_alive: str | int | None = keep_alive
        else:
            env_ka = os.environ.get("INFORADAR_OLLAMA_KEEP_ALIVE", "").strip()
            self._keep_alive = env_ka if env_ka else "60s"

    def _effective_lock_path(self) -> Path | None:
        if self._lock_file is not None:
            return self._lock_file
        if self._client is not None:
            return None
        return Path(os.environ.get("HEAVY_GPU_LOCK_FILE", "").strip() or _DEFAULT_GPU_LOCK_FILE)

    def model_version(self) -> str:
        """Return version tag used to partition vector shard directories."""
        return self._model_ver

    def _get_client(self) -> httpx.Client:
        if self._client is not None:
            return self._client
        if self._owned_client is None:
            self._owned_client = httpx.Client(
                timeout=self._timeout,
                trust_env=False,
                limits=httpx.Limits(max_connections=4, max_keepalive_connections=2),
            )
        return self._owned_client

    def close(self) -> None:
        """Close owned persistent HTTP client if created."""
        if self._owned_client is not None:
            try:
                self._owned_client.close()
            finally:
                self._owned_client = None

    def is_available(self) -> bool:
        """Probe Ollama service health without raising on connection failures."""
        try:
            resp = self._get_client().get(self.tags_url, timeout=min(self._timeout, 3.0))
            return resp.status_code == 200
        except httpx.HTTPError:
            return False

    def is_model_loaded(self) -> bool:
        """Return True if this embedder's model is currently resident in Ollama /api/ps."""
        try:
            resp = self._get_client().get(self.ps_url, timeout=min(self._timeout, 3.0))
            if resp.status_code != 200:
                return False
            data = resp.json()
        except (httpx.HTTPError, ValueError):
            return False
        models = data.get("models") if isinstance(data, dict) else None
        if not isinstance(models, list):
            return False
        target = self._model.strip().lower()
        target_base = target.split(":", 1)[0]
        for entry in models:
            if not isinstance(entry, dict):
                continue
            name = str(entry.get("name") or entry.get("model") or "").strip().lower()
            if name == target or name == f"{target}:latest" or (name and name.split(":", 1)[0] == target_base):
                return True
        return False

    def _do_unload(self, poll_seconds: float) -> bool:
        client = self._get_client()
        try:
            resp = client.post(
                self.embed_url,
                json={"model": self._model, "input": [], "keep_alive": 0},
                timeout=min(self._timeout, 5.0),
            )
            if resp.status_code in {400, 404, 405}:
                resp = client.post(
                    self.generate_url,
                    json={"model": self._model, "keep_alive": 0},
                    timeout=min(self._timeout, 5.0),
                )
            if resp.status_code >= 400:
                return False
        except httpx.HTTPError:
            return False
        deadline = time.monotonic() + max(0.0, float(poll_seconds))
        while time.monotonic() < deadline:
            if not self.is_model_loaded():
                return True
            time.sleep(0.15)
        return not self.is_model_loaded()

    def unload(self, *, poll_seconds: float = 2.0) -> bool:
        """Best-effort unload (`keep_alive: 0`) under non-blocking GPU lock."""
        lock_path = self._effective_lock_path()
        if lock_path is not None:
            try:
                with _gpu_lock(lock_path, wait_seconds=0.0):
                    return self._do_unload(poll_seconds)
            except EmbedderUnavailableError:
                return False
        return self._do_unload(poll_seconds)

    def _embed_batch(self, client: httpx.Client, items: list[str]) -> list[tuple[float, ...]]:
        body: dict[str, object] = {"model": self._model, "input": items, "truncate": True}
        if self._keep_alive is not None:
            body["keep_alive"] = self._keep_alive
        try:
            resp = client.post(self.embed_url, json=body, timeout=self._timeout)
            if resp.status_code == 413 and len(items) > 1:
                mid = len(items) // 2
                return self._embed_batch(client, items[:mid]) + self._embed_batch(client, items[mid:])
            resp.raise_for_status()
            payload = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise EmbedderUnavailableError(f"Ollama embed failed: {exc}") from exc

        vectors = payload.get("embeddings")
        if not isinstance(vectors, list) or len(vectors) != len(items):
            raise EmbedderUnavailableError("Ollama returned invalid embeddings payload")
        return [tuple(float(x) for x in vec) for vec in vectors]

    def embed(self, texts: Sequence[str]) -> Sequence[tuple[float, ...]]:
        """Embed a batch of texts via Ollama /api/embed under the shared Mac mini GPU lock."""
        items = list(texts)
        if not items:
            return ()
        client = self._get_client()
        lock_path = self._effective_lock_path()
        if lock_path is not None:
            with _gpu_lock(lock_path, self._gpu_wait_seconds):
                return tuple(self._embed_batch(client, items))
        return tuple(self._embed_batch(client, items))
