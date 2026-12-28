"""Apple Vision OCR adapter with safe fallback when PyObjC/Vision is unavailable."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class OCRResult:
    """Structured OCR output with backend availability status."""

    text: str
    avg_confidence: float
    available: bool
    lines: tuple[tuple[str, float], ...] = ()
    error: str = ""


def _apple_vision_recognize(
    image_bytes: bytes,
    languages: Sequence[str],
) -> list[tuple[str, float]]:
    import Quartz  # type: ignore[import-not-found]
    import Vision  # type: ignore[import-not-found]
    from Foundation import NSData  # type: ignore[import-not-found]

    ns_data = NSData.dataWithBytes_length_(image_bytes, len(image_bytes))
    source = Quartz.CGImageSourceCreateWithData(ns_data, None)
    if source is None:
        raise ValueError("Unable to decode image bytes via CGImageSource")
    cg_image = Quartz.CGImageSourceCreateImageAtIndex(source, 0, None)
    if cg_image is None:
        raise ValueError("Unable to extract CGImage from image bytes")

    request = Vision.VNRecognizeTextRequest.alloc().init()
    request.setRecognitionLevel_(Vision.VNRequestTextRecognitionLevelAccurate)
    request.setRecognitionLanguages_(list(languages))
    request.setUsesLanguageCorrection_(True)

    handler = Vision.VNImageRequestHandler.alloc().initWithCGImage_options_(cg_image, None)
    ok, err = handler.performRequests_error_([request], None)
    if not ok:
        raise RuntimeError(f"Apple Vision OCR failed: {err}")

    lines: list[tuple[str, float]] = []
    for obs in request.results() or []:
        cands = obs.topCandidates_(1)
        if cands:
            cand = cands[0]
            lines.append((str(cand.string()), float(cand.confidence())))
    return lines


def is_apple_vision_available() -> bool:
    """Return True if macOS PyObjC Vision/Quartz frameworks are importable."""
    try:
        import Quartz  # type: ignore[import-not-found] # noqa: F401
        import Vision  # type: ignore[import-not-found] # noqa: F401
        from Foundation import NSData  # type: ignore[import-not-found] # noqa: F401
        return True
    except ImportError:
        return False


class AppleVisionOCR:
    """Wrapper around macOS Apple Vision OCR with graceful unavailable fallback."""

    def __init__(
        self,
        *,
        recognize_fn: Callable[[bytes, Sequence[str]], Sequence[tuple[str, float]]] | None = None,
        languages: Sequence[str] = ("zh-Hans", "en-US"),
    ) -> None:
        self._recognize_fn = recognize_fn
        self._languages = tuple(languages)

    def is_available(self) -> bool:
        """Return True if a recognition backend is available."""
        return self._recognize_fn is not None or is_apple_vision_available()

    def recognize_bytes(self, image_bytes: bytes) -> OCRResult:
        """Run OCR on raw image bytes, returning a safe fallback if Vision is unavailable."""
        if not image_bytes:
            return OCRResult(text="", avg_confidence=0.0, available=self.is_available(), error="empty")

        fn = self._recognize_fn or _apple_vision_recognize
        try:
            raw_lines = list(fn(image_bytes, self._languages))
        except ImportError as exc:
            return OCRResult(
                text="",
                avg_confidence=0.0,
                available=False,
                error=f"Apple Vision unavailable: {exc}",
            )
        except Exception as exc:
            return OCRResult(
                text="",
                avg_confidence=0.0,
                available=self.is_available(),
                error=str(exc),
            )

        cleaned = [(txt.strip(), float(conf)) for txt, conf in raw_lines if txt and txt.strip()]
        if not cleaned:
            return OCRResult(text="", avg_confidence=0.0, available=True, lines=())
        text = "\n".join(txt for txt, _conf in cleaned)
        avg_conf = sum(conf for _txt, conf in cleaned) / len(cleaned)
        return OCRResult(
            text=text,
            avg_confidence=avg_conf,
            available=True,
            lines=tuple(cleaned),
        )
