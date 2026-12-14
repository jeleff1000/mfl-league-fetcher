"""FORM HEADINGS pass (fleet: scripts/pfra/heads_worker.py is a verbatim copy, workflow pfra_heads_pages.yml): every
word the second OCR engine (RapidOCR: detection + recognition) reads on a page at 0 deg AND rotated 90 deg, with its
box in the page frame. 12-13: most 1960s-70s defensive and individual forms print their column headings VERTICALLY in
tiny type; the census's Tesseract pass reads horizontal text only and loses them, so pages of one form could not be
matched by their printed parts. On 20 pilot pages (the 1968 season x Raiders games 1960-77) this pass read the column
schema of the 1971-73 league defensive form identically on five teams' pages (TK AS FUM REC PASS DEF ...), the 1968
Dolphins / Colts shared list, and the Raiders' 1968 tally form codes (UT AT KB PB DP FR PI TTL); Tesseract read 0-2.
Input: shard_NN.tar (<key>.pdf + pages.json {key: {rot, ...}}). Output: <shard>_heads.parquet
(key, orient h|v, text, score, x0, y0, x1, y1 in the page frame 0..1), <shard>_heads_pages.parquet, and
<shard>_heads_profiles.parquet (key, table band, column / row RULE EVIDENCE profiles - profiles() below).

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


COL_BINS, ROW_BINS = 1000, 1400


def profiles(img):
    """RULE EVIDENCE profiles (12-13): adaptive binarisation keeps faint rules; a short opening along each axis keeps
    broken rule fragments and drops most text; column profile = share of the table band's height each x is ruled (rows:
    share of its width). On 15 gold ruled pages single-page peaks gave 6 / 15 column counts exact (off-the-shelf Table
    Transformer and Docling: 2 / 15); summed over a form's aligned copies they gave every copy the same lattice (a
    faint copy with 6 rules found got all 18). -> (y0, y1, x0, x1 band; colprof float16[1000]; rowprof float16[1400])"""
    H, W = img.shape
    bw = cv2.adaptiveThreshold(img, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 31, 12)
    v = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((max(15, H // 120), 1), np.uint8))
    h = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, max(25, W // 40)), np.uint8))
    rows = np.where((h.sum(1) > 0.15 * W) | (v.sum(1) > 0.02 * W))[0]
    y0, y1 = (int(np.percentile(rows, 2)), int(np.percentile(rows, 98))) if len(rows) >= 10 else (0, H)
    cols = np.where((v.sum(0) > 0.02 * H) | (h.sum(0) > 0.15 * H))[0]
    x0, x1 = (int(np.percentile(cols, 2)), int(np.percentile(cols, 98))) if len(cols) >= 10 else (0, W)
    cp = v[y0:y1].sum(0).astype(float) / max(1, y1 - y0)
    rp = h[:, x0:x1].sum(1).astype(float) / max(1, x1 - x0)
    cp = np.interp(np.linspace(0, W - 1, COL_BINS), np.arange(W), cp).astype(np.float16)
    rp = np.interp(np.linspace(0, H - 1, ROW_BINS), np.arange(H), rp).astype(np.float16)
    return y0 / H, y1 / H, x0 / W, x1 / W, cp.tolist(), rp.tolist()


def _one(args):
    key, pdf, rot = args
    t0 = time.time()
    try:
        img = render(pdf, rot)
        return key, words(img), profiles(img), round(time.time() - t0, 2), None
    except Exception as e:    # a bad page never stops the shard
        return key, [], None, round(time.time() - t0, 2), repr(e)[:300]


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
    rows, pages, profs = [], [], []
    t0 = time.time()
    with ProcessPoolExecutor(max_workers=a.threads) as ex:
        for i, (key, ws, pr, secs, err) in enumerate(ex.map(_one, jobs, chunksize=1)):
            rows += [(key,) + w for w in ws]
            pages.append((key, len(ws), secs, err))
            if pr is not None:
                profs.append((key,) + pr)
            if (i + 1) % 10 == 0:
                print(f"  {i + 1}/{len(jobs)} pages {time.time() - t0:.0f}s", flush=True)
    pd.DataFrame(rows, columns=["key", "orient", "text", "score", "x0", "y0", "x1", "y1"]).to_parquet(
        out / f"{stem}_heads.parquet", index=False)
    pd.DataFrame(pages, columns=["key", "n_words", "secs", "error"]).to_parquet(out / f"{stem}_heads_pages.parquet", index=False)
    pd.DataFrame(profs, columns=["key", "y0", "y1", "x0", "x1", "colprof", "rowprof"]).to_parquet(
        out / f"{stem}_heads_profiles.parquet", index=False)
    print(f"{stem}: pages {len(pages)} words {len(rows)} errors {sum(p[3] is not None for p in pages)} in {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
