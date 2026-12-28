"""Local vision adapters: SHA-256 object store, deterministic pHash/dHash, Apple Vision OCR."""

from inforadar.adapters.vision.object_store import ContentAddressedObjectStore
from inforadar.adapters.vision.ocr import (
    AppleVisionOCR,
    OCRResult,
    is_apple_vision_available,
)
from inforadar.adapters.vision.phash import compute_dhash, compute_phash, hamming_distance

__all__ = [
    "AppleVisionOCR",
    "ContentAddressedObjectStore",
    "OCRResult",
    "compute_dhash",
    "compute_phash",
    "hamming_distance",
    "is_apple_vision_available",
]
