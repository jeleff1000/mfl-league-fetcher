"""FORM CENSUS - per-page worker (local and fleet: scripts/pfra/census_worker.py is a verbatim copy, workflow
pfra_census_pages.yml). The raw material of the form TEMPLATE registry: what a page PRINTS, measured once.

Per page of a shard (shard_NN.tar = <occ16>pNNN.pdf + pages.json {key: {rot, season, game}}):
  render    300 dpi gray (the readers' render), the manifest's rotation applied
  lines     every printed horizontal / vertical line SEGMENT (morphological open, >= 3% of the page side), positions
            relative to the page (0..1): the form's lattice
  words     every word Tesseract reads on the whole page (--psm 3), with its confidence and box (0..1): printed headers
            and labels read with high confidence; handwriting reads as low-confidence junk, kept and flagged by conf
Templates are built LOCALLY from these (cluster -> family -> edition -> lineage); nothing here decides a template.
Output (one set per shard): <shard>_pages.parquet, <shard>_lines.parquet, <shard>_words.parquet.

    python census_worker.py --pages shard_00.tar --out out/ [--threads N]
"""
import argparse
import io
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
TESSERACT = os.environ.get("TESSERACT_CMD")      # set on Windows; on the runner tesseract is on PATH
# one Tesseract per process, one thread each: Tesseract's OpenMP threads x one process per core oversubscribe the CPU
# (12-13 mini pilot: > 55 s a page on the runner, ~7 s locally)
os.environ.setdefault("OMP_THREAD_LIMIT", "1")


def render(pdf: bytes, rot: int = 0, dpi: int = 300):
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(dpi / 72, dpi / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def lines(img):
    """printed line segments: (orient, pos, a, b, thick) normalised to the page; h: pos = y, a..b = x span"""
    H, W = img.shape
    bw = (img < 160).astype(np.uint8)
    out = []
    for o, k in (("h", np.ones((1, max(20, W // 33)), np.uint8)), ("v", np.ones((max(20, H // 33), 1), np.uint8))):
        m = cv2.morphologyEx(bw, cv2.MORPH_OPEN, k)
        n, _, st, _ = cv2.connectedComponentsWithStats(m, 8)
        for x, y, w, h, area in st[1:]:
            if o == "h":
                out.append(("h", (y + h / 2) / H, x / W, (x + w) / W, h / H))
            else:
                out.append(("v", (x + w / 2) / W, y / H, (y + h) / H, w / W))
    return out


def words(img):
    import pytesseract
    if TESSERACT:
        pytesseract.pytesseract.tesseract_cmd = TESSERACT
    H, W = img.shape
    d = pytesseract.image_to_data(img, output_type=pytesseract.Output.DICT, config="--psm 3")
    out = []
    for t, c, x, y, w, h, b, ln in zip(d["text"], d["conf"], d["left"], d["top"], d["width"], d["height"],
                                       d["block_num"], d["line_num"]):
        t = (t or "").strip()
        if t:
            out.append((t, float(c), x / W, y / H, (x + w) / W, (y + h) / H, int(b), int(ln)))
    return out


def _page(args):
    key, pdf, rot = args
    t = time.time()
    try:
        img = render(pdf, rot)
        ls, ws = lines(img), words(img)
        return key, dict(key=key, w=img.shape[1], h=img.shape[0], rot=rot, n_lines=len(ls), n_words=len(ws),
                         secs=round(time.time() - t, 2), error=None), ls, ws
    except Exception as e:  # noqa: BLE001
        return key, dict(key=key, error=repr(e)[:200], secs=round(time.time() - t, 2)), [], []


def run(shard: Path, out: Path, threads: int = 1):
    tf = tarfile.open(shard)
    meta = json.load(tf.extractfile("pages.json"))
    jobs = [(m.name[:-4], tf.extractfile(m).read(), int(meta.get(m.name[:-4], {}).get("rot", 0)))
            for m in tf.getmembers() if m.name.endswith(".pdf")]
    pages, L, Wd = [], [], []
    with ProcessPoolExecutor(max_workers=max(1, threads)) as ex:
        for i, (key, p, ls, ws) in enumerate(ex.map(_page, jobs, chunksize=1), 1):
            p.update(season=meta.get(key, {}).get("season"), game=meta.get(key, {}).get("game"))
            print(f"{i}/{len(jobs)} {key} {p['secs']}s lines {len(ls)} words {len(ws)}"
                  + (f" ERROR {p['error']}" if p.get("error") else ""), flush=True)       # progress, page by page
            pages.append(p)
            L += [(key, *x) for x in ls]
            Wd += [(key, *x) for x in ws]
    bad = [p for p in pages if p.get("error")]
    if pages and len(bad) == len(pages):
        # 12-14: six shards shipped 120 "tesseract is not installed" rows as if read - a shard where nothing read fails
        raise SystemExit(f"every page failed ({len(bad)}): {bad[0]['error']}")
    out.mkdir(parents=True, exist_ok=True)
    stem = shard.stem
    # error typed as text even when every value is null (an all-null column lands as INTEGER and the next real error
    # string cannot be inserted next to it)
    pd.DataFrame(pages).astype({"error": "string"}).to_parquet(out / f"{stem}_pages.parquet", index=False)
    pd.DataFrame(L, columns=["key", "orient", "pos", "a", "b", "thick"]).to_parquet(out / f"{stem}_lines.parquet", index=False)
    pd.DataFrame(Wd, columns=["key", "text", "conf", "x0", "y0", "x1", "y1", "block", "line"]).to_parquet(
        out / f"{stem}_words.parquet", index=False)
    print("pages", len(pages), "errors", sum(1 for p in pages if p.get("error")), "lines", len(L), "words", len(Wd),
          "mean secs", round(float(np.mean([p["secs"] for p in pages])) if pages else 0, 2), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=1)
    a = ap.parse_args()
    run(Path(a.pages), Path(a.out), a.threads)


if __name__ == "__main__":
    main()
