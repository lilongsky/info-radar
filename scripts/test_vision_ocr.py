import time, sys
from pathlib import Path
import Quartz
import Vision
from Foundation import NSURL

def apple_vision_ocr(image_path: str):
    t0 = time.perf_counter()
    url = NSURL.fileURLWithPath_(str(Path(image_path).resolve()))
    src = Quartz.CGImageSourceCreateWithURL(url, None)
    if not src:
        raise ValueError(f"无法读取图片: {image_path}")
    cg_img = Quartz.CGImageSourceCreateImageAtIndex(src, 0, None)

    results = []
    def handler(request, error):
        if error:
            raise RuntimeError(str(error))
        for obs in request.results() or []:
            cand = obs.topCandidates_(1)[0]
            results.append((cand.string(), float(cand.confidence())))

    req = Vision.VNRecognizeTextRequest.alloc().initWithCompletionHandler_(handler)
    req.setRecognitionLevel_(Vision.VNRequestTextRecognitionLevelAccurate)
    req.setRecognitionLanguages_(["zh-Hans", "en-US"])
    req.setUsesLanguageCorrection_(True)

    vn_handler = Vision.VNImageRequestHandler.alloc().initWithCGImage_options_(cg_img, None)
    ok, err = vn_handler.performRequests_error_([req], None)
    if not ok:
        raise RuntimeError(str(err))
    elapsed = time.perf_counter() - t0
    return results, elapsed

if __name__ == "__main__":
    img = sys.argv[1]
    lines, dt = apple_vision_ocr(img)
    print(f"识别完成，耗时 {dt:.3f}s，共 {len(lines)} 行：")
    for text, conf in lines[:15]:
        print(f"  [{conf:.3f}] {text}")
