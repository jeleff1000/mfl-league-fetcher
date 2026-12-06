"""PFRA words-once sweep (pfra_words.yml): every scanned page's words WITH positions, read once, so every table
reader afterwards parses stored words locally (no re-render, no re-upload).

Per page (single-page PDF from the shard, rendered at 300 dpi, rotation from the manifest), two Tesseract passes:
  A  the page as scanned                       (psm 6: a uniform block of text = table rows)
  B  the page lightly blurred then eroded      (an independent second read of the same glyphs: a typed cell lands only
                                                where A and B print the same literal - the typed_fis rule)
Output: <out>/words.parquet  key, pass, block, par, line, word, x0, y0, x1, y1, text, conf   (pixel coords at 300 dpi)
        <out>/pages.parquet  key, w, h, n_words_a, n_words_b, sec, error
Text-layer (born-digital) pages never come here: the private bundler stores their words while cutting the shard.

    python scripts/pfra/words_worker.py --pages shard_00.tar --out out
"""
from __future__ import annotations

import argparse
import io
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


def render(pdf: bytes, rot: int) -> np.ndarray:
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(DPI / 72, DPI / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def words(img: np.ndarray, key: str, tag: str) -> list[tuple]:
    import pytesseract
    d = pytesseract.image_to_data(img, config="--psm 6", output_type=pytesseract.Output.DICT, timeout=180)
    out = []
    for i, t in enumerate(d["text"]):
        t = (t or "").strip()
        if not t:
            continue
        x, y, w, h = d["left"][i], d["top"][i], d["width"][i], d["height"][i]
        out.append((key, tag, d["block_num"][i], d["par_num"][i], d["line_num"][i], d["word_num"][i], x, y, x + w, y + h, t,
                    float(d["conf"][i])))
    return out


def variant_b(img: np.ndarray) -> np.ndarray:
    b = cv2.GaussianBlur(img, (3, 3), 0)
    return cv2.erode(b, np.ones((2, 2), np.uint8))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--limit", type=int, default=0); ap.add_argument("--workers", type=int, default=4)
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
            if n % 20 == 0 or n == len(jobs):
                print(n, len(jobs), f"{time.time() - t0:.0f}s", flush=True)
    pd.DataFrame(W, columns=COLS).to_parquet(out / "words.parquet", index=False)
    pd.DataFrame(P).to_parquet(out / "pages.parquet", index=False)
    json.dump(dict(pages=len(P), errors=sum(1 for p in P if p.get("error")), sec=round(time.time() - t0)),
              open(out / "report.json", "w"), indent=1)
    return 0


def _one(job):
    k, rot, pdf = job
    t = time.time()
    try:
        g = render(pdf, rot)
        wa = words(g, k, "A"); wb = words(variant_b(g), k, "B")
        return k, wa + wb, dict(key=k, w=g.shape[1], h=g.shape[0], n_words_a=len(wa), n_words_b=len(wb), sec=round(time.time() - t, 1), error="")
    except Exception as e:  # noqa: BLE001 - one bad page never sinks the shard
        return k, [], dict(key=k, w=0, h=0, n_words_a=0, n_words_b=0, sec=round(time.time() - t, 1), error=repr(e)[:200])


if __name__ == "__main__":
    raise SystemExit(main())
