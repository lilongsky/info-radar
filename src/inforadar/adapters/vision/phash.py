"""Deterministic perceptual hashing (dHash and pHash) using NumPy (optional PIL)."""

from __future__ import annotations

import math
import struct
import zlib
from collections.abc import Sequence

import numpy as np


def _to_grayscale_array(image: bytes | np.ndarray) -> np.ndarray:
    if isinstance(image, np.ndarray):
        arr = np.asarray(image, dtype=np.float32)
        if arr.ndim == 2:
            return arr
        if arr.ndim == 3 and arr.shape[2] >= 3:
            return 0.299 * arr[:, :, 0] + 0.587 * arr[:, :, 1] + 0.114 * arr[:, :, 2]
        if arr.ndim == 3 and arr.shape[2] == 1:
            return arr[:, :, 0]
        raise ValueError(f"Unsupported image ndarray shape: {arr.shape}")

    if not isinstance(image, (bytes, bytearray, memoryview)):
        raise TypeError("image must be bytes or numpy.ndarray")
    raw = bytes(image)
    if not raw:
        raise ValueError("image bytes cannot be empty")

    try:
        from PIL import Image  # type: ignore[import-not-found]
        import io

        with Image.open(io.BytesIO(raw)) as img:
            return np.asarray(img.convert("L"), dtype=np.float32)
    except Exception:
        pass

    # Lightweight pure-Python PNG grayscale/RGB decoder for common uncompressed/zlib PNGs
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        decoded = _try_decode_png(raw)
        if decoded is not None:
            return decoded

    # Deterministic byte-grid fallback when no image codec is installed
    side = max(32, int(math.ceil(math.sqrt(len(raw)))))
    padded = np.zeros(side * side, dtype=np.float32)
    arr = np.frombuffer(raw, dtype=np.uint8).astype(np.float32)
    padded[: min(len(arr), padded.size)] = arr[: padded.size]
    return padded.reshape(side, side)


def _try_decode_png(raw: bytes) -> np.ndarray | None:
    pos = 8
    width = height = bit_depth = color_type = 0
    idat = bytearray()
    while pos + 8 <= len(raw):
        length = struct.unpack(">I", raw[pos : pos + 4])[0]
        ctype = raw[pos + 4 : pos + 8]
        data = raw[pos + 8 : pos + 8 + length]
        pos += 12 + length
        if ctype == b"IHDR" and len(data) >= 13:
            width, height, bit_depth, color_type = struct.unpack(">IIBB", data[:10])
        elif ctype == b"IDAT":
            idat.extend(data)
        elif ctype == b"IEND":
            break
    if width <= 0 or height <= 0 or bit_depth != 8 or color_type not in (0, 2, 6):
        return None
    try:
        decomp = zlib.decompress(bytes(idat))
    except zlib.error:
        return None
    bpp = {0: 1, 2: 3, 6: 4}[color_type]
    stride = width * bpp
    if len(decomp) < height * (stride + 1):
        return None
    out = np.zeros((height, width, bpp), dtype=np.uint8)
    prev = np.zeros(stride, dtype=np.uint8)
    idx = 0
    for y in range(height):
        flt = decomp[idx]
        idx += 1
        row = np.frombuffer(decomp[idx : idx + stride], dtype=np.uint8).copy()
        idx += stride
        if flt == 1:
            for i in range(bpp, stride):
                row[i] = (int(row[i]) + int(row[i - bpp])) & 0xFF
        elif flt == 2:
            row = ((row.astype(np.int16) + prev.astype(np.int16)) & 0xFF).astype(np.uint8)
        elif flt != 0:
            return None
        out[y] = row.reshape(width, bpp)
        prev = row
    f = out.astype(np.float32)
    if bpp == 1:
        return f[:, :, 0]
    return 0.299 * f[:, :, 0] + 0.587 * f[:, :, 1] + 0.114 * f[:, :, 2]


def _resize_bilinear(gray: np.ndarray, out_h: int, out_w: int) -> np.ndarray:
    in_h, in_w = gray.shape
    if in_h == out_h and in_w == out_w:
        return gray.astype(np.float32)
    ys = np.linspace(0, max(0, in_h - 1), out_h)
    xs = np.linspace(0, max(0, in_w - 1), out_w)
    y0 = np.floor(ys).astype(int)
    x0 = np.floor(xs).astype(int)
    y1 = np.minimum(y0 + 1, in_h - 1)
    x1 = np.minimum(x0 + 1, in_w - 1)
    wy = (ys - y0)[:, None]
    wx = (xs - x0)[None, :]
    top = gray[np.ix_(y0, x0)] * (1.0 - wx) + gray[np.ix_(y0, x1)] * wx
    bot = gray[np.ix_(y1, x0)] * (1.0 - wx) + gray[np.ix_(y1, x1)] * wx
    return (top * (1.0 - wy) + bot * wy).astype(np.float32)


def _bits_to_hex(bits: Sequence[bool] | np.ndarray) -> str:
    flat = [bool(b) for b in np.asarray(bits).ravel()]
    val = 0
    for bit in flat:
        val = (val << 1) | (1 if bit else 0)
    hex_len = max(1, (len(flat) + 3) // 4)
    return f"{val:0{hex_len}x}"


def compute_dhash(image: bytes | np.ndarray, hash_size: int = 8) -> str:
    """Compute a deterministic horizontal difference hash (dHash) hex string."""
    gray = _to_grayscale_array(image)
    small = _resize_bilinear(gray, hash_size, hash_size + 1)
    diff = small[:, 1:] > small[:, :-1]
    return _bits_to_hex(diff)


def _dct_matrix(n: int) -> np.ndarray:
    k = np.arange(n, dtype=np.float32)[:, None]
    i = np.arange(n, dtype=np.float32)[None, :]
    mat = np.cos(math.pi * (2.0 * i + 1.0) * k / (2.0 * n))
    mat[0, :] *= 1.0 / math.sqrt(n)
    mat[1:, :] *= math.sqrt(2.0 / n)
    return mat


def compute_phash(
    image: bytes | np.ndarray,
    hash_size: int = 8,
    highfreq_factor: int = 4,
) -> str:
    """Compute a deterministic 2D-DCT perceptual hash (pHash) hex string."""
    gray = _to_grayscale_array(image)
    size = hash_size * highfreq_factor
    small = _resize_bilinear(gray, size, size)
    small = small - float(np.mean(small))
    dct_mat = _dct_matrix(size)
    dct = dct_mat @ small @ dct_mat.T
    dct = np.where(np.abs(dct) < 1e-4, 0.0, dct)
    low = dct[:hash_size, :hash_size]
    ac = low.ravel()[1:]
    med = float(np.median(ac)) if ac.size else 0.0
    bits = low > med
    return _bits_to_hex(bits)


def hamming_distance(hash_a: str, hash_b: str) -> int:
    """Return Hamming distance between two hex perceptual hashes."""
    if len(hash_a) != len(hash_b):
        raise ValueError("Hashes must have equal hex length")
    return (int(hash_a, 16) ^ int(hash_b, 16)).bit_count()
