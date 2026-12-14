"""FORM HEADINGS pass (fleet: scripts/pfra/heads_worker.py is a verbatim copy, workflow pfra_heads_pages.yml): every
word the second OCR engine (RapidOCR: detection + recognition) reads on a page at 0 deg AND rotated 90 deg, with its
box in the page frame. 12-13: most 1960s-70s defensive and individual forms print their column headings VERTICALLY in
tiny type; the census's Tesseract pass reads horizontal text only and loses them, so pages of one form could not be
matched by their printed parts. On 20 pilot pages (the 1968 season x Raiders games 1960-77) this pass read the column
schema of the 1971-73 league defensive form identically on five teams' pages (TK AS FUM REC PASS DEF ...), the 1968
Dolphins / Colts shared list, and the Raiders' 1968 tally form codes (UT AT KB PB DP FR PI TTL); Tesseract read 0-2.
Input: shard_NN.tar (<key>.pdf + pages.json {key: {rot, ...}}). Output: <shard>_heads.parquet
(key, orient h|v, text, score, x0, y0, x1, y1 in the page frame 0..1).

    python heads_worker.py --pages shard_00.tar --out out/ [--threads N]
"""
try:
    import rapidocr_onnxruntime  # noqa: F401,I001 - before cv2 / fitz (Windows DLL order)
except ImportError:
    pass
import argparse
import json
import os
import tarfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}
_ENG = None


def render(pdf: bytes, rot: int = 0, dpi: int = 300):
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(dpi / 72, dpi / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def words(img):
    """[(orient, text, score, x0, y0, x1, y1)] page frame; 'v' = read on the page rotated 90 deg clockwise"""
    global _ENG
    if _ENG is None:
        from rapidocr_onnxruntime import RapidOCR
        _ENG = RapidOCR()
    H, W = img.shape
    out = []
    for tag, im in (("h", img), ("v", cv2.rotate(img, cv2.ROTATE_90_CLOCKWISE))):
        res, _ = _ENG(cv2.cvtColor(im, cv2.COLOR_GRAY2BGR))
        h, w = im.shape
        for box, text, score in (res or []):
            b = np.array(box, float)
            xs, ys = b[:, 0] / w, b[:, 1] / h
            if tag == "v":                 # rotated frame (clockwise) -> page frame: page x = y_r, page y = 1 - x_r
                px, py = ys, 1 - xs
            else:
                px, py = xs, ys
            out.append((tag, str(text), float(score), float(px.min()), float(py.min()), float(px.max()), float(py.max())))
    return out


def _one(args):
    key, pdf, rot = args
    t0 = time.time()
    try:
        return key, words(render(pdf, rot)), round(time.time() - t0, 2), None
    except Exception as e:    # a bad page never stops the shard
        return key, [], round(time.time() - t0, 2), repr(e)[:300]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    a = ap.parse_args()
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        jobs = [(m.name[:-4], tf.extractfile(m).read(), int((meta.get(m.name[:-4]) or {}).get("rot", 0) or 0))
                for m in tf.getmembers() if m.name.endswith(".pdf")]
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    stem = Path(a.pages).stem
    rows, pages = [], []
    t0 = time.time()
    with ProcessPoolExecutor(max_workers=a.threads) as ex:
        for i, (key, ws, secs, err) in enumerate(ex.map(_one, jobs, chunksize=1)):
            rows += [(key,) + w for w in ws]
            pages.append((key, len(ws), secs, err))
            if (i + 1) % 10 == 0:
                print(f"  {i + 1}/{len(jobs)} pages {time.time() - t0:.0f}s", flush=True)
    pd.DataFrame(rows, columns=["key", "orient", "text", "score", "x0", "y0", "x1", "y1"]).to_parquet(
        out / f"{stem}_heads.parquet", index=False)
    pd.DataFrame(pages, columns=["key", "n_words", "secs", "error"]).to_parquet(out / f"{stem}_heads_pages.parquet", index=False)
    print(f"{stem}: pages {len(pages)} words {len(rows)} errors {sum(p[3] is not None for p in pages)} in {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
