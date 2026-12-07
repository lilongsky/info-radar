from __future__ import annotations

import fcntl
import logging
import os
import time
from contextlib import contextmanager

from ..config import Settings

log = logging.getLogger(__name__)


def _ollama_batch(client, url: str, model: str, texts: list[str]) -> list[list[float]]:
    response = client.post(url, json={"model": model, "input": texts, "truncate": True})
    if response.status_code == 413:
        if len(texts) > 1:
            mid = len(texts) // 2
            return _ollama_batch(client, url, model, texts[:mid]) + _ollama_batch(client, url, model, texts[mid:])
        if len(texts[0]) > 1:
            prefix = texts[0][:len(texts[0]) // 2]
            log.warning("Ollama context limit: retrying one embedding with %d characters", len(prefix))
            return _ollama_batch(client, url, model, [prefix])
    response.raise_for_status()
    vectors = response.json()["embeddings"]
    if not isinstance(vectors, list) or len(vectors) != len(texts):
        raise ValueError("Ollama returned an unexpected number of embeddings")
    return vectors


@contextmanager
def gpu_slot(settings: Settings, wait_seconds: float = 0.0, *, shared: bool = False):
    path = settings.path("HEAVY_GPU_LOCK_FILE", "/tmp/macmini_heavy_gpu.lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    mode = (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB
    with os.fdopen(fd, "w") as lock:
        deadline = time.monotonic() + max(0.0, wait_seconds)
        while True:
            try:
                fcntl.flock(lock, mode)
                break
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(0.1, remaining))
        yield


class Embedder:
    def __init__(self, settings: Settings):
        self.settings = settings

    def embed(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        backend = self.settings.get("EMBEDDING_BACKEND", "ollama")
        if backend == "ollama":
            base = self.settings.get("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
            url = base.rstrip("/") + "/api/embed"
            model = self.settings.get("OLLAMA_EMBED_MODEL", "bge-m3")
            wait = max(0, self.settings.integer("GPU_LOCK_WAIT_SEC", 10))
            with gpu_slot(self.settings, wait_seconds=wait), self.settings.http(url, timeout=80) as client:
                vectors = _ollama_batch(client, url, model, texts)
        elif backend == "magpie":
            from .sanitize import redact

            key = self.settings.get("MAGPIE_API_KEY")
            if not key:
                raise ValueError("Magpie embedding key is missing")
            url = self.settings.get("MAGPIE_BASE_URL").rstrip("/") + "/embeddings"
            body = {"model": self.settings.get("MAGPIE_EMBED_MODEL", "bge-m3"),
                    "input": [redact(text) for text in texts]}
            with self.settings.http(url, timeout=80) as client:
                response = client.post(url, headers={"Authorization": f"Bearer {key}"}, json=body)
                response.raise_for_status()
                rows = response.json()["data"]
                if not isinstance(rows, list) or any(not isinstance(row, dict) or type(row.get("index")) is not int
                                                     for row in rows):
                    raise ValueError("Magpie embedding response requires integer input indices")
                rows.sort(key=lambda row: row["index"])
                if [row["index"] for row in rows] != list(range(len(texts))):
                    raise ValueError("Magpie embedding indices do not match the input batch")
                vectors = [row["embedding"] for row in rows]
        else:
            raise ValueError("Unsupported embedding backend")
        dim = self.settings.integer("EMBEDDING_DIM", 1024)
        if len(vectors) != len(texts) or any(len(vector) != dim for vector in vectors):
            raise ValueError("Embedding dimensions differ from the configured Qdrant schema")
        return vectors
