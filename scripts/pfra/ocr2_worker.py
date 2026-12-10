"""PFRA second OCR engine PILOT (pfra_ocr2.yml): the same shard of single-page PDFs, rendered exactly like
words_worker.py (300 dpi, rotation from the manifest), read by a DIFFERENT engine - RapidOCR (PP-OCR DBNet detection +
recognition on onnxruntime; its models ship inside the pip wheel, so the job downloads no weights).

Purpose: ONE adopt-or-drop measurement. Tesseract is the only engine behind ~107k typed scanned pages (36k stat pages:
22% of typed columns miss their printed total; 71k play-by-play pages: 49% of play lines unparsed). An independent engine
is either a better primary read or a genuinely independent second read - or it is dropped.

Two passes per page, like the Tesseract sweep's A / B (a value counts only where two reads print the same literal):
  D  the page as scanned
  E  the page lightly blurred then eroded (an independent second read of the same glyphs by the same engine: the pilot
     showed D parses many cells Tesseract never read, so those cells need their own second read)
Output, same schema as the words sweep so the same fold and the same parsers consume it:
    <out>/words.parquet  key, pass ('D' | 'E'), block, par, line, word, x0, y0, x1, y1, text, conf   (pixel coords at 300 dpi)
    <out>/pages.parquet  key, w, h, n_words_a, n_words_b, sec, error      (n_words_a = pass D words, n_words_b = pass E words)
The engine returns text SEGMENTS (a run of characters between wide gaps); a segment holding several tokens is split on
whitespace and each token gets its share of the segment's width by character position (typed sheets are close to
monospaced). `line` = segment number on the page, `word` = token number inside the segment.

    python scripts/pfra/ocr2_worker.py --pages shard_000.tar --out out [--limit 5]
"""
from __future__ import annotations

import argparse
import json
import tarfile
import time
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

DPI = 300
ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}
COLS = ["key", "pass", "block", "par", "line", "word", "x0", "y0", "x1", "y1", "text", "conf"]
_ENGINE = None


def render(pdf: bytes, rot: int) -> np.ndarray:
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(DPI / 72, DPI / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def engine():
    global _ENGINE
    if _ENGINE is None:
        from rapidocr_onnxruntime import RapidOCR
        try:                         # keep low-confidence text too: the consumers decide (two reads, printed totals)
            _ENGINE = RapidOCR(text_score=0.05)
        except TypeError:
            _ENGINE = RapidOCR()
    return _ENGINE


def split_tokens(box, text: str, score: float) -> list[tuple]:
    """one segment -> [(x0, y0, x1, y1, token, conf)]: tokens by whitespace, x by character share of the segment."""
    xs = [float(p[0]) for p in box]; ys = [float(p[1]) for p in box]
    x0, x1, y0, y1 = min(xs), max(xs), min(ys), max(ys)
    text = (text or "").strip()
    if not text:
        return []
    n = len(text); cw = (x1 - x0) / max(n, 1)
    out, i = [], 0
    for tok in text.split():
        j = text.index(tok, i)
        out.append((round(x0 + j * cw, 1), round(y0, 1), round(x0 + (j + len(tok)) * cw, 1), round(y1, 1), tok, round(float(score) * 100, 1)))
        i = j + len(tok)
    return out


def variant_b(img: np.ndarray) -> np.ndarray:
    b = cv2.GaussianBlur(img, (3, 3), 0)
    return cv2.erode(b, np.ones((2, 2), np.uint8))


def words(img: np.ndarray, key: str, tag: str = "D") -> list[tuple]:
    eng = engine()
    bgr = cv2.cvtColor(img, cv2.COLOR_GRAY2BGR)
    try:
        res = eng(bgr, use_cls=False)            # pages are upright after the manifest rotation
    except TypeError:
        res = eng(bgr)
    res = res[0] if isinstance(res, tuple) else res
    rows = []
    segs = sorted(res or [], key=lambda r: (min(p[1] for p in r[0]), min(p[0] for p in r[0])))
    for li, seg in enumerate(segs):
        box, text, score = seg[0], seg[1], seg[2]
        for wi, (x0, y0, x1, y1, tok, conf) in enumerate(split_tokens(box, text, score)):
            rows.append((key, tag, 0, 0, li, wi, x0, y0, x1, y1, tok, conf))
    return rows


def _one(job):
    k, rot, pdf = job
    t = time.time()
    try:
        g = render(pdf, rot)
        w = words(g, k, "D"); w2 = words(variant_b(g), k, "E")
        return k, w + w2, dict(key=k, w=g.shape[1], h=g.shape[0], n_words_a=len(w), n_words_b=len(w2), sec=round(time.time() - t, 1), error="")
    except Exception as e:  # noqa: BLE001 - one bad page never sinks the shard
        return k, [], dict(key=k, w=0, h=0, n_words_a=0, n_words_b=0, sec=round(time.time() - t, 1), error=repr(e)[:200])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--limit", type=int, default=0); ap.add_argument("--workers", type=int, default=2)
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        keys = sorted(meta)[: a.limit or None]
        jobs = [(k, int(meta[k].get("rot") or 0), tf.extractfile(f"{k}.pdf").read()) for k in keys]
    from concurrent.futures import ProcessPoolExecutor
    W, P, t0 = [], [], time.time()
    with ProcessPoolExecutor(a.workers) as ex:
        for n, (k, ws, pg) in enumerate(ex.map(_one, jobs), 1):
            W += ws; P.append(pg)
            if n % 10 == 0 or n == len(jobs):
                print(n, len(jobs), f"{time.time() - t0:.0f}s", "words", len(W), flush=True)
    pd.DataFrame(W, columns=COLS).to_parquet(out / "words.parquet", index=False)
    pd.DataFrame(P).to_parquet(out / "pages.parquet", index=False)
    errs = [p for p in P if p.get("error")]
    json.dump(dict(pages=len(P), errors=len(errs), first_errors=[p["error"] for p in errs[:3]], words=len(W),
                   sec=round(time.time() - t0)), open(out / "report.json", "w"), indent=1)
    print(open(out / "report.json").read())
    return 0 if len(errs) < max(1, len(P)) else 1        # every page failing = a broken engine, fail the job loudly


if __name__ == "__main__":
    raise SystemExit(main())
