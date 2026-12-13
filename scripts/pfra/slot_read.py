"""SLOT READER (fleet: scripts/pfra/slot_read.py is a verbatim copy, workflow pfra_slot_pages.yml): every template SLOT of
every registered page read twice. The templates (template_build.py) say WHERE a form expects an entry and what it is
(typed row label x column header); this reads what is written there.

Per page of a census shard (shard_NN.tar = <key>.pdf + pages.json) that page_fit.parquet registers to an edition with
slots in template_cells.parquet:
  locate   each slot mapped from the edition frame to the page through the page's fit (page = (template - b) / s)
  clean    every long horizontal rule erased (a handwritten entry sits ON its underline)
  read A   the team-sheet digit CRNN (crnn_team_r1.pt, vocab 0-9 . - /) at three paddings, majority literal
  read B   the second OCR engine's recogniser (RapidOCR, no detection) on the slot's ink box at two scales, agreed or '?'
Nothing here decides a value: the fold checks the two reads against each other and against the form's own arithmetic.
12-13 pilot (the 1968 league team form, 33 pages, 5 stats with v26 sums as labels): read A equal 196 / 330, read B
162 / 330 (the team grid reader 88 on the same pages); where rush + net pass = total offense holds under one reading
(34 of 66 page sides) 100 of its 102 values equal v26 - the other 2 are a 6-yard rush / pass split v26 records otherwise.
Output: <shard>_slots.parquet (key, family, edition, cell, a, a_votes, b, tver = the templates release).

    python slot_read.py --pages shard_00.tar --templates <dir: template_cells.parquet, page_fit.parquet>
                        --model crnn_team_r1.pt --out out/ [--threads N]
"""
try:        # before cv2 / torch: on Windows onnxruntime's DLLs fail to load after them
    import rapidocr_onnxruntime  # noqa: F401,I001
except ImportError:     # a process that loaded them first (a test session): read B needs a fresh process
    pass
import argparse
import json
import os
import sys
import tarfile
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent / "fis_grid"))
from crnn import CH, CW, CRNN, decode, to_tensor  # noqa: E402

ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}
VPADS = (0.15, 0.30, 0.45)
_NET, _ENG = None, None


def render(pdf: bytes, rot: int = 0, dpi: int = 300):
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(dpi / 72, dpi / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def clean(img):
    """long horizontal rules erased (dotted / broken underlines closed first) - the team grid reader's cleaning"""
    bw = (img < 185).astype(np.uint8)
    hor = cv2.morphologyEx(cv2.morphologyEx(bw, cv2.MORPH_CLOSE, np.ones((1, 9), np.uint8)), cv2.MORPH_OPEN,
                           np.ones((1, 70), np.uint8))
    hor = cv2.dilate(hor, np.ones((5, 1), np.uint8))
    c = img.copy(); c[hor > 0] = 255
    return c


def stretch(c):
    """faint pencil -> dark ink: the crop's darkest 1% to 0, paper (median) to 255 (a blank crop is left alone)"""
    if c.size == 0:
        return c
    lo, hi = np.percentile(c, 1), np.median(c)
    if hi - lo < 40:
        return c
    return np.clip((c.astype(np.float32) - lo) * 255.0 / (hi - lo), 0, 255).astype(np.uint8)


def trim(c, vpad=0.30, hpad=0.20):
    """crop to the ink of real strokes (components > 20 px), padded in proportion to the ink height; None = no ink"""
    ink = (c < 130).astype(np.uint8)
    if ink.sum() < 25:
        return None
    k, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    keep = [i for i in range(1, k) if st[i, cv2.CC_STAT_AREA] > 20]
    if not keep:
        return None
    x0 = min(st[i, 0] for i in keep); y0 = min(st[i, 1] for i in keep)
    x1 = max(st[i, 0] + st[i, 2] for i in keep); y1 = max(st[i, 1] + st[i, 3] for i in keep)
    h = y1 - y0; pv, ph = int(vpad * h) + 2, int(hpad * h) + 2
    c = c.copy(); c[(lab > 0) & ~np.isin(lab, keep)] = 255
    out = np.full((h + 2 * pv, (x1 - x0) + 2 * ph), 255, np.uint8)
    out[pv:pv + h, ph:ph + x1 - x0] = c[y0:y1, x0:x1]
    return out


def norm_img(c):
    h, w = c.shape
    s = CH / h; c = cv2.resize(c, (max(1, int(w * s)), CH), interpolation=cv2.INTER_AREA)
    if c.shape[1] > CW:
        c = cv2.resize(c, (CW, CH), interpolation=cv2.INTER_AREA)
    o = np.full((CH, CW), 255, np.uint8); xo = (CW - c.shape[1]) // 2; o[:, xo:xo + c.shape[1]] = c
    return o


def rec(img):
    """the second OCR engine's recogniser on one crop (no detection) -> text"""
    global _ENG
    if _ENG is None:
        from rapidocr_onnxruntime import RapidOCR
        _ENG = RapidOCR()
    r, _ = _ENG(cv2.cvtColor(img, cv2.COLOR_GRAY2BGR), use_det=False, use_cls=False)
    t = r[0][0] if r else ""
    return t.replace("O", "0").replace("o", "0").replace("I", "1").replace("l", "1").strip(" ._—")


def read_b(img, x0, y0, x1, y1):
    """read B on the slot's ink box (rules erased in `img`), two scales: agreed literal, '?a|b', or None (no ink)"""
    c = img[max(0, y0):y1, max(0, x0):x1]
    t = trim(c, vpad=0.0, hpad=0.0)
    if t is None:
        return None
    t = cv2.copyMakeBorder(t, 12, 12, 12, 12, cv2.BORDER_CONSTANT, value=255)
    r1, r2 = rec(t), rec(cv2.resize(t, None, fx=2, fy=2, interpolation=cv2.INTER_CUBIC))
    return r1 if r1 and r1 == r2 else f"?{r1}|{r2}"


def page_slots(img, fit, S):
    """-> [(cell, a, a_votes, b)] for every slot of the page's edition"""
    import torch
    H, W = img.shape
    cl = clean(img)
    crops, meta, out = [], [], []
    for s in S.itertuples():
        x0, x1 = int((s.x0 - fit["bx"]) / fit["sx"] * W) + 2, int((s.x1 - fit["bx"]) / fit["sx"] * W) + 2
        y0, y1 = int((s.y0 - fit["by"]) / fit["sy"] * H) + 4, int((s.y1 - fit["by"]) / fit["sy"] * H) + 4
        c = stretch(cl[max(0, y0):y1, max(0, x0):x1])
        ims = [trim(c, vpad=v, hpad=v * 0.67) for v in VPADS]
        b = read_b(cl, x0, y0, x1, y1)
        if any(i is None for i in ims):
            out.append((int(s.cell), None, 0, b)); continue
        meta.append((int(s.cell), b)); crops += [norm_img(i) for i in ims]
    if crops:
        with torch.no_grad():
            lits = [x.strip("-") for x in decode(_NET(to_tensor(crops)).log_softmax(-1))]
        for j, (cell, b) in enumerate(meta):
            v, n = Counter(lits[3 * j:3 * j + 3]).most_common(1)[0]
            out.append((cell, v if n >= 2 else "?" + "|".join(lits[3 * j:3 * j + 3]), n, b))
    return out


def _init(model, job):
    """per worker process: the CRNN and the shard's fits + slot tables (spawned workers share no globals)"""
    global _NET
    import torch
    _JOB.update(job)
    torch.set_num_threads(1)
    _NET = CRNN(); _NET.load_state_dict(torch.load(model, map_location="cpu")); _NET.eval()


_JOB = {}


def _one(args):
    key, pdf, rot = args
    fit, fam, ed = _JOB["fit"][key]
    S = _JOB["slots"][(fam, ed)]
    t0 = time.time()
    try:
        rows = page_slots(render(pdf, rot), fit, S)
        return key, fam, ed, rows, round(time.time() - t0, 2), None
    except Exception as e:      # one bad page never stops the shard; it is recorded
        return key, fam, ed, [], round(time.time() - t0, 2), repr(e)[:300]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--templates", required=True)
    ap.add_argument("--model", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    a = ap.parse_args()
    T = Path(a.templates)
    # the templates release a read was made against (family / edition numbers are per reduce): version.txt in the tar
    tver = (T / "version.txt").read_text().strip() if (T / "version.txt").exists() else None
    C = pd.read_parquet(T / "template_cells.parquet")
    C = C[C.kind == "SLOT"]
    F = pd.read_parquet(T / "page_fit.parquet")
    slots = {k: g for k, g in C.groupby(["family", "edition"])}
    F = F[[(f, e) in slots for f, e in zip(F.family, F.edition)]]
    fits = {r.key: ({"sx": r.sx, "bx": r.bx, "sy": r.sy, "by": r.by}, r.family, r.edition) for r in F.itertuples()}
    jobs = []
    with tarfile.open(a.pages) as t:
        names = {m.name: m for m in t.getmembers()}
        pj = json.load(t.extractfile(names["pages.json"])) if "pages.json" in names else {}
        for k in sorted(fits):
            if f"{k}.pdf" in names:
                jobs.append((k, t.extractfile(names[f"{k}.pdf"]).read(), int((pj.get(k) or {}).get("rot", 0) or 0)))
    fits = {k: fits[k] for k, _, _ in jobs}
    job = {"fit": fits, "slots": {fe: slots[fe] for fe in {(f, e) for _, f, e in fits.values()}}}
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    stem = Path(a.pages).stem
    print(f"{stem}: {len(jobs)} registered pages with slots", flush=True)
    rows, pages = [], []
    t0 = time.time()
    if jobs:
        with ProcessPoolExecutor(max_workers=a.threads, initializer=_init, initargs=(a.model, job)) as ex:
            for i, (key, fam, ed, rs, secs, err) in enumerate(ex.map(_one, jobs, chunksize=1)):
                rows += [{"key": key, "family": fam, "edition": ed, "cell": c, "a": x, "a_votes": n, "b": b,
                          "tver": tver} for c, x, n, b in rs]
                pages.append({"key": key, "family": fam, "edition": ed, "slots": len(rs), "secs": secs, "error": err})
                if (i + 1) % 10 == 0:
                    print(f"  {i + 1}/{len(jobs)} pages {time.time() - t0:.0f}s", flush=True)
    pd.DataFrame(rows, columns=["key", "family", "edition", "cell", "a", "a_votes", "b", "tver"]).to_parquet(
        out / f"{stem}_slots.parquet", index=False)
    pd.DataFrame(pages, columns=["key", "family", "edition", "slots", "secs", "error"]).to_parquet(
        out / f"{stem}_slot_pages.parquet", index=False)
    print(f"{stem}: pages {len(pages)} slots {len(rows)} read A {sum(r['a'] is not None for r in rows)} "
          f"errors {sum(p['error'] is not None for p in pages)} in {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
