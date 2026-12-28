"""Daily NumPy vector shards with streaming readinto(), single-alloc compaction, and top-K heap."""

from __future__ import annotations

import ast
import heapq
import json
import os
import struct
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import BinaryIO, Literal

import numpy as np
from numpy.lib import format as npy_format


@dataclass(frozen=True, slots=True)
class VectorMeta:
    """Metadata row aligned 1:1 with a row in a .npy shard."""

    artifact_a: int
    obs_id: str
    created_ms: int


def _normalize(vec: np.ndarray) -> np.ndarray:
    arr = np.asarray(vec, dtype=np.float32)
    if arr.ndim == 1:
        norm = float(np.linalg.norm(arr))
        return arr / norm if norm > 0.0 else arr
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    return arr / np.where(norms > 0.0, norms, 1.0)


def _write_temp_file(target: Path, writer) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", dir=str(target.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            writer(handle)
            handle.flush()
            os.fsync(handle.fileno())
        return tmp_path
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

def _atomic_write_bytes(target: Path, writer) -> None:
    tmp_path = _write_temp_file(target, writer)
    try:
        os.replace(tmp_path, target)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _save_npy_atomic(path: Path, arr: np.ndarray) -> None:
    _atomic_write_bytes(path, lambda fh: np.save(fh, arr, allow_pickle=False))


def _write_meta_stream(fh: BinaryIO, meta: Sequence[VectorMeta]) -> None:
    fh.write(b"[")
    for idx, m in enumerate(meta):
        if idx:
            fh.write(b",")
        fh.write(json.dumps({"a": m.artifact_a, "obs_id": m.obs_id, "created_ms": m.created_ms}, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    fh.write(b"]")

def _save_meta_atomic(path: Path, meta: Sequence[VectorMeta]) -> None:
    _atomic_write_bytes(path, lambda fh: _write_meta_stream(fh, meta))


def _load_meta(path: Path) -> list[VectorMeta]:
    if not path.is_file():
        return []
    raw = json.loads(path.read_text(encoding="utf-8"))
    return [VectorMeta(artifact_a=int(it["a"]), obs_id=str(it["obs_id"]), created_ms=int(it["created_ms"])) for it in raw]


def _read_npy_header(fh: BinaryIO) -> tuple[tuple[int, ...], bool, np.dtype]:
    major, minor = npy_format.read_magic(fh)
    if (major, minor) == (1, 0):
        shape, fortran_order, dtype = npy_format.read_array_header_1_0(fh)
    elif (major, minor) == (2, 0):
        shape, fortran_order, dtype = npy_format.read_array_header_2_0(fh)
    elif (major, minor) == (3, 0):
        raw_len = fh.read(4)
        if len(raw_len) != 4:
            raise ValueError("truncated .npy v3 header length")
        header_len = struct.unpack("<I", raw_len)[0]
        if header_len > 65536:
            raise ValueError(f".npy v3 header too large: {header_len}")
        try:
            header = ast.literal_eval(fh.read(header_len).decode("utf-8"))
            shape, fortran_order = tuple(int(x) for x in header["shape"]), bool(header["fortran_order"])
            dtype = npy_format.descr_to_dtype(header["descr"])
        except (SyntaxError, KeyError, TypeError, UnicodeDecodeError) as exc:
            raise ValueError(f"malformed .npy v3 header: {exc}") from exc
    else:
        raise ValueError(f"unsupported .npy format version {(major, minor)}")
    if dtype.hasobject:
        raise ValueError("pickle object arrays are disallowed")
    return tuple(int(x) for x in shape), bool(fortran_order), np.dtype(dtype)


def _read_chunk_into(fh: BinaryIO, buf: np.ndarray, rows: int) -> int:
    view = memoryview(buf)[:rows].cast("B")
    read_total = 0
    while read_total < len(view):
        n = fh.readinto(view[read_total:])
        if not n:
            break
        read_total += n
    row_bytes = buf.strides[0]
    return read_total // row_bytes if row_bytes > 0 else 0


class DailyVectorStore:
    """Manages daily FP16/FP32 .npy vector shards under vectors/<embed_model_ver>/."""

    def __init__(
        self,
        root_dir: str | Path,
        embed_model_ver: str = "bge-m3-v1",
        *,
        hot_window_days: int = 30,
        precision: Literal["float32", "float16"] = "float16",
        chunk_rows: int = 1024,
        max_cached_mb: int = 64,
    ) -> None:
        self.base_dir = Path(root_dir) / embed_model_ver
        self.embed_model_ver = embed_model_ver
        self.hot_window_days = max(1, int(hot_window_days))
        self.precision = precision
        self.chunk_rows = max(64, int(chunk_rows))
        self._deprecated_max_cached_mb = max_cached_mb

    @staticmethod
    def day_for_ms(created_ms: int) -> str:
        """Convert epoch ms to UTC YYYY-MM-DD shard key."""
        return datetime.fromtimestamp(created_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")

    def _base_paths(self, day: str) -> tuple[Path, Path]:
        return self.base_dir / f"{day}.npy", self.base_dir / f"{day}.meta.json"

    def append_delta(
        self,
        day: str,
        vectors: Sequence[Sequence[float]] | np.ndarray,
        metas: Sequence[VectorMeta],
    ) -> Path | None:
        """Append a small delta shard for the given day without rewriting the full day."""
        if not metas:
            return None
        arr = _normalize(np.asarray(vectors, dtype=np.float32))
        if arr.ndim == 1:
            arr = arr.reshape(1, -1)
        if arr.shape[0] != len(metas):
            raise ValueError("vectors row count must match metas length")
        if self.precision == "float16":
            arr = arr.astype(np.float16)

        self.base_dir.mkdir(parents=True, exist_ok=True)
        stamp = int(time.time() * 1_000_000)
        seq = len(list(self.base_dir.glob(f"{day}.delta-*.npy")))
        npy_path = self.base_dir / f"{day}.delta-{stamp}-{seq:04d}.npy"
        meta_path = self.base_dir / f"{day}.delta-{stamp}-{seq:04d}.meta.json"
        _save_meta_atomic(meta_path, metas)
        _save_npy_atomic(npy_path, arr)
        return npy_path

    def compact_day(self, day: str) -> bool:
        """Atomically merge base + delta shards using a single pre-allocated output array."""
        if not self.base_dir.is_dir():
            return False
        base_npy, base_meta = self._base_paths(day)
        delta_npys = sorted(self.base_dir.glob(f"{day}.delta-*.npy"))
        if not delta_npys:
            return False

        sources: list[tuple[Path, Path, tuple[int, ...], bool, np.dtype]] = []
        delta_cleanup: list[Path] = []
        if base_npy.is_file() and base_meta.is_file():
            with base_npy.open("rb") as fh:
                shape, fortran, dtype = _read_npy_header(fh)
            if len(shape) == 2 and shape[0] > 0:
                sources.append((base_npy, base_meta, shape, fortran, dtype))

        for dn in delta_npys:
            dm = dn.with_name(dn.name.replace(".npy", ".meta.json"))
            if not dm.is_file():
                continue
            with dn.open("rb") as fh:
                shape, fortran, dtype = _read_npy_header(fh)
            if len(shape) == 2 and shape[0] > 0:
                sources.append((dn, dm, shape, fortran, dtype))
            delta_cleanup.extend((dn, dm))

        if not sources:
            return False
        dims = sources[0][2][1]
        if any(s[2][1] != dims for s in sources):
            raise ValueError(f"mismatched vector dimensions while compacting day={day}")

        total_rows = sum(s[2][0] for s in sources)
        target_dtype = np.dtype(np.float16 if self.precision == "float16" else np.float32)
        merged = np.empty((total_rows, dims), dtype=target_dtype)
        metas: list[VectorMeta] = []
        offset = 0
        for npy_p, meta_p, (rows, _d), fortran, dtype in sources:
            shard_meta = _load_meta(meta_p)
            if len(shard_meta) != rows:
                raise ValueError(f"metadata/row count mismatch in {npy_p.name}: {len(shard_meta)} != {rows}")
            metas.extend(shard_meta)
            if fortran:
                np.copyto(merged[offset : offset + rows], np.load(npy_p, allow_pickle=False), casting="unsafe")
            else:
                with npy_p.open("rb") as fh:
                    _read_npy_header(fh)
                    step = min(self.chunk_rows, rows)
                    in_buf, pos = np.empty((step, dims), dtype=dtype), 0
                    while pos < rows and (got := _read_chunk_into(fh, in_buf, min(step, rows - pos))) > 0:
                        np.copyto(merged[offset + pos : offset + pos + got], in_buf[:got], casting="unsafe")
                        pos += got
                    if pos != rows:
                        raise ValueError(f"truncated matrix in {npy_p.name}: {pos} != {rows}")
            offset += rows
        tmp_meta = _write_temp_file(base_meta, lambda fh: _write_meta_stream(fh, metas))
        try:
            tmp_npy = _write_temp_file(base_npy, lambda fh: np.save(fh, merged, allow_pickle=False))
        except Exception:
            tmp_meta.unlink(missing_ok=True)
            raise
        os.replace(tmp_meta, base_meta)
        os.replace(tmp_npy, base_npy)
        for p in delta_cleanup:
            p.unlink(missing_ok=True)
        return True

    def compact_all_deltas(self) -> int:
        """Compact every day that currently has delta shards."""
        if not self.base_dir.is_dir():
            return 0
        days = sorted({p.name.split(".delta-", 1)[0] for p in self.base_dir.glob("*.delta-*.npy")})
        return sum(1 for d in days if self.compact_day(d))

    def _iter_day_shard_paths(self, day: str) -> list[tuple[Path, Path]]:
        paths: list[tuple[Path, Path]] = []
        base_npy, base_meta = self._base_paths(day)
        if base_npy.is_file() and base_meta.is_file():
            paths.append((base_npy, base_meta))
        for dn in sorted(self.base_dir.glob(f"{day}.delta-*.npy")):
            dm = dn.with_name(dn.name.replace(".npy", ".meta.json"))
            if dm.is_file():
                paths.append((dn, dm))
        return paths

    def _list_days(self) -> list[str]:
        if not self.base_dir.is_dir():
            return []
        days = set()
        for path in self.base_dir.glob("*.npy"):
            stem = path.name.split(".", 1)[0]
            if len(stem) == 10 and stem[4] == "-" and stem[7] == "-":
                days.add(stem)
        return sorted(days)

    def _scan_shard_into(
        self, npy_path: Path, meta_path: Path, q: np.ndarray,
        best_by_artifact: dict[int, tuple[str, float]], raw_bufs: dict[np.dtype, np.ndarray], f32_buf: np.ndarray,
    ) -> None:
        try:
            metas = _load_meta(meta_path)
            with npy_path.open("rb") as fh:
                shape, fortran, dtype = _read_npy_header(fh)
                if len(shape) != 2 or shape[0] == 0 or shape[1] != q.shape[0]:
                    return
                rows, dims = shape
                if fortran:
                    scores = np.asarray(np.load(npy_path, allow_pickle=False), dtype=np.float32) @ q
                    for idx in range(min(len(metas), rows)):
                        m, sc = metas[idx], float(scores[idx])
                        prev = best_by_artifact.get(m.artifact_a)
                        if prev is None or sc > prev[1]:
                            best_by_artifact[m.artifact_a] = (m.obs_id, sc)
                    return
                in_buf = raw_bufs.get(dtype)
                if in_buf is None or in_buf.shape[1] != dims:
                    in_buf = raw_bufs[dtype] = np.empty((self.chunk_rows, dims), dtype=dtype)
                row_offset = 0
                while row_offset < rows and row_offset < len(metas):
                    got = _read_chunk_into(fh, in_buf, min(self.chunk_rows, rows - row_offset))
                    if got <= 0:
                        break
                    np.copyto(f32_buf[:got], in_buf[:got], casting="unsafe")
                    scores = f32_buf[:got] @ q
                    for idx in range(min(got, len(metas) - row_offset)):
                        m, sc = metas[row_offset + idx], float(scores[idx])
                        prev = best_by_artifact.get(m.artifact_a)
                        if prev is None or sc > prev[1]:
                            best_by_artifact[m.artifact_a] = (m.obs_id, sc)
                    row_offset += got
        except (OSError, ValueError, json.JSONDecodeError):
            return

    def search(
        self,
        query_vec: Sequence[float] | np.ndarray,
        *,
        limit: int = 30,
        now_ms: int | None = None,
        include_historical: bool = False,
    ) -> list[tuple[int, str, float]]:
        """Stream daily shards via readinto() without mmap SIGBUS or stale cache risk."""
        days = self._list_days()
        if not days:
            return []
        q = _normalize(np.asarray(query_vec, dtype=np.float32)).reshape(-1)
        ref_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        cutoff_day = (
            datetime.fromtimestamp(ref_ms / 1000.0, tz=timezone.utc)
            - timedelta(days=self.hot_window_days)
        ).strftime("%Y-%m-%d")

        best_by_artifact: dict[int, tuple[str, float]] = {}
        raw_bufs: dict[np.dtype, np.ndarray] = {}
        f32_buf = np.empty((self.chunk_rows, q.shape[0]), dtype=np.float32)
        for day in days:
            if day < cutoff_day and not include_historical:
                continue
            for npy_p, meta_p in self._iter_day_shard_paths(day):
                self._scan_shard_into(npy_p, meta_p, q, best_by_artifact, raw_bufs, f32_buf)

        top = heapq.nlargest(
            max(1, int(limit)),
            ((score, a, obs_id) for a, (obs_id, score) in best_by_artifact.items()),
            key=lambda item: item[0],
        )
        return [(a, obs_id, score) for score, a, obs_id in top]
