"""FORM TEMPLATES - build (fleet: scripts/pfra/template_build.py is a verbatim copy, run by pfra_census_reduce.yml right
after the reduce). From the census (what each page PRINTS) and the reduce (family + edition per page), every edition's
TEMPLATE: the printed words it always carries, its ruling, its cells - and for every page, which cells hold something.

  register  each page of an edition is fitted to the edition (per-axis scale + shift) on the printed words that page
            and the edition both print ONCE (a repeated word - 'YDS' over five columns - cannot anchor a fit); pass 1
            fits to the edition's richest page, pass 2 to the median of the pass-1 positions (one page's OCR noise is
            not the frame)
  words     a printed word instance is TEMPLATE text when >= 60% of the edition's registered pages print it at that
            place (typed names print on a few pages - they are content, not template)
  ruling    every registered page's line segments are drawn into one raster in the edition frame; a pixel is ruling
            when >= 50% of the pages draw it there; segments are read back off that raster
  cells     the ruling's closed boxes; a cell holding template text is a LABEL, every other cell is a SLOT (a place
            the form expects an entry); a slot is named by the nearest label left of it in its row and the nearest
            label above it in its column (the form's typed row labels and column headers)
  fill      every census word of a page (any confidence: handwriting reads as low-confidence junk, but it is ink at a
            place) mapped into the edition frame and dropped into its slot; a slot with a word is FILLED. A lower bound:
            handwriting Tesseract skips entirely leaves no word.
Outputs: templates.parquet (edition: pages, registered, words, ruling, cells, slots), template_words.parquet,
template_cells.parquet, page_fit.parquet, page_slots.parquet (one row per filled slot: text, confidence),
page_fill.parquet (per page: slots expected, slots filled), png/ (the largest editions drawn: ruling grey, labels
blue, slots green).

    python template_build.py --census <census shard dirs> --reduce <dir with page_family.parquet> --out <dir>
"""
import argparse
import glob
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

from census_reduce import load, printed, snap_map

MIN_PAGES, WORD_SUP, LINE_SUP = 5, 0.6, 0.5
GW, GH = 1000, 1400                      # the edition raster (page coordinates are 0..1 on both axes)
MIN_CELL_W, MIN_CELL_H = 0.012, 0.007    # a closed box smaller than this is ruling noise, not a cell
PNG_TOP = 40


def fit(src, dst):
    """per-axis scale + shift src -> dst, one robust refit; (coef (sx, bx, sy, by), median residual, n used)"""
    keep = np.ones(len(src), bool)
    coef = None
    for _ in range(2):
        cs = []
        for ax in (0, 1):
            X = np.c_[src[keep, ax], np.ones(keep.sum())]
            c, *_ = np.linalg.lstsq(X, dst[keep, ax], rcond=None)
            cs.append(c)
        coef = (cs[0][0], cs[0][1], cs[1][0], cs[1][1])
        r = np.abs(np.c_[src[:, 0] * coef[0] + coef[1] - dst[:, 0], src[:, 1] * coef[2] + coef[3] - dst[:, 1]]).max(1)
        new = r < max(0.01, 3 * float(np.median(r)))
        if new.sum() < 5 or (new == keep).all():
            break
        keep = new
    return coef, float(np.median(r[keep])), int(keep.sum())


def apply(coef, x, y):
    return x * coef[0] + coef[1], y * coef[2] + coef[3]


def register(keys, U):
    """U: unique printed words indexed (key, v) -> cx, cy. Returns {key: (coef, res, n)} in the edition frame."""
    have = [k for k in keys if k in U.index.get_level_values(0)]
    if not have:
        return {}
    lead = max(have, key=lambda k: len(U.loc[k]))
    ref = U.loc[lead]
    fits = {}
    for p in range(2):
        for k in have:
            pk = U.loc[k]
            c = pk.index.intersection(ref.index)
            if len(c) < 5:
                continue
            fits[k] = fit(pk.loc[c].values, ref.loc[c].values)
        if p == 0:      # pass 2 frame: median of every registered page's pass-1 positions
            pts = []
            for k, (coef, _, _) in fits.items():
                pk = U.loc[k]
                x, y = apply(coef, pk.cx.values, pk.cy.values)
                pts.append(pd.DataFrame({"v": pk.index, "cx": x, "cy": y}))
            if not pts:
                return {}
            A = pd.concat(pts)
            sup = A.groupby("v").size()
            ref = A[A.v.isin(sup[sup >= max(2, 0.5 * len(fits))].index)].groupby("v")[["cx", "cy"]].median()
            if len(ref) < 5:
                return fits
            fits = {}
    return fits


def template_words(fits, Wp):
    """printed instances in the edition frame, clustered per word by place; template = >= WORD_SUP of the pages"""
    rows = []
    for k, (coef, _, _) in fits.items():
        w = Wp.loc[[k]] if k in Wp.index else None
        if w is None or not len(w):
            continue
        x0, y0 = apply(coef, w.x0.values, w.y0.values)
        x1, y1 = apply(coef, w.x1.values, w.y1.values)
        rows.append(pd.DataFrame({"key": k, "v": w.v.values, "x0": x0, "y0": y0, "x1": x1, "y1": y1}))
    if not rows:
        return pd.DataFrame(columns=["v", "x0", "y0", "x1", "y1", "support"])
    I = pd.concat(rows, ignore_index=True)
    I["cx"], I["cy"] = (I.x0 + I.x1) / 2, (I.y0 + I.y1) / 2
    out = []
    for v, g in I.sort_values(["v", "cy", "cx"]).groupby("v", sort=False):
        cl = []     # [sum cx, sum cy, n, keys, idx]
        for i, cx, cy, k in zip(g.index, g.cx.values, g.cy.values, g.key.values):
            for c in cl:
                if abs(c[0] / c[2] - cx) < 0.012 and abs(c[1] / c[2] - cy) < 0.008:
                    c[0] += cx; c[1] += cy; c[2] += 1; c[3].add(k); c[4].append(i)
                    break
            else:
                cl.append([cx, cy, 1, {k}, [i]])
        for c in cl:
            s = len(c[3]) / len(fits)
            if s >= WORD_SUP:
                b = I.loc[c[4], ["x0", "y0", "x1", "y1"]].median()
                out.append({"v": v, **b.to_dict(), "support": round(s, 3)})
    return pd.DataFrame(out, columns=["v", "x0", "y0", "x1", "y1", "support"])


def ruling(fits, L):
    """consensus ruling raster: a pixel is ruling when >= LINE_SUP of the registered pages draw a line there"""
    acc = np.zeros((GH, GW), np.uint16)
    n = 0
    for k, (coef, _, _) in fits.items():
        if k not in L.index:
            continue
        m = np.zeros((GH, GW), np.uint8)
        for o, pos, a, b in L.loc[[k], ["orient", "pos", "a", "b"]].itertuples(index=False):
            if o == "h":
                (xa, y), (xb, _) = apply(coef, a, pos), apply(coef, b, pos)
                cv2.line(m, (int(xa * GW), int(y * GH)), (int(xb * GW), int(y * GH)), 1, 3)
            else:
                (x, ya), (_, yb) = apply(coef, pos, a), apply(coef, pos, b)
                cv2.line(m, (int(x * GW), int(ya * GH)), (int(x * GW), int(yb * GH)), 1, 3)
        acc += m
        n += 1
    if n == 0:
        return None, 0
    return (acc >= max(2, LINE_SUP * n)).astype(np.uint8), n


def segments(mask):
    out = []
    for o, k, c in (("h", np.ones((1, 25), np.uint8), np.ones((1, 9), np.uint8)),
                    ("v", np.ones((25, 1), np.uint8), np.ones((9, 1), np.uint8))):
        m = cv2.morphologyEx(cv2.morphologyEx(mask, cv2.MORPH_CLOSE, c), cv2.MORPH_OPEN, k)   # bridge consensus gaps
        _, _, st, _ = cv2.connectedComponentsWithStats(m, 8)
        for x, y, w, h, _ in st[1:]:
            out.append((o, (y + h / 2) / GH, x / GW, (x + w) / GW) if o == "h" else (o, (x + w / 2) / GW, y / GH, (y + h) / GH))
    return out


CELL_COLS = ["cell", "x0", "y0", "x1", "y1", "kind", "src", "text", "row_label", "col_label"]


def boxes(mask):
    """closed boxes of the ruling (a ruled grid's cells)"""
    grid = cv2.dilate(mask, np.ones((3, 3), np.uint8))
    n, _, st, _ = cv2.connectedComponentsWithStats((1 - grid).astype(np.uint8), 4)
    rows = []
    for i in range(1, n):
        x, y, w, h, area = st[i]
        if x == 0 or y == 0 or x + w >= GW or y + h >= GH:       # the page outside the ruling
            continue
        if w / GW < MIN_CELL_W or h / GH < MIN_CELL_H or area < 0.8 * w * h:
            continue
        rows.append({"x0": (x - 1) / GW, "y0": (y - 1) / GH, "x1": (x + w + 1) / GW, "y1": (y + h + 1) / GH, "src": "box"})
    return rows


def blanks(segs, B):
    """fill-in UNDERLINES (12-13 pilot: the 1968 league team form is 2 columns x 24 typed labels each over a blank
    line, no closed boxes): a short horizontal segment that is no box's edge; its slot is the band just above it, up to
    the underline above it in the same column (at most 0.03 of the page)"""
    H = [s for s in segs if s[0] == "h" and 0.02 <= s[3] - s[2] <= 0.35]
    out = []
    for _, y, a, b in H:
        if any(abs(r["y1"] - y) < 0.005 or abs(r["y0"] - y) < 0.005 for r in B
               if min(r["x1"], b) - max(r["x0"], a) > 0.5 * (b - a)):
            continue
        above = [y2 for _, y2, a2, b2 in H if y2 < y - 0.004 and min(b, b2) - max(a, a2) > 0.5 * (b - a)]
        top = max(y - 0.03, max(above) + 0.002) if above else y - 0.025
        out.append({"x0": a, "y0": top, "x1": b, "y1": y + 0.004, "src": "underline"})
    return out


def label(C, tw):
    """LABEL = a box holding template text; every other box and every blank is a SLOT, named by the template words in
    its row band left of it (back to the previous slot) and the nearest template words above it in its column"""
    if not len(tw):
        C["text"], C["kind"], C["row_label"], C["col_label"] = "", "SLOT", None, None
        return C
    cx, cy = ((tw.x0 + tw.x1) / 2).values, ((tw.y0 + tw.y1) / 2).values
    C["text"] = [" ".join(tw[(cx > r.x0) & (cx < r.x1) & (cy > r.y0) & (cy < r.y1)].sort_values(["y0", "x0"]).v)
                 if r.src == "box" else "" for r in C.itertuples()]
    C["kind"] = np.where(C.text != "", "LABEL", "SLOT")
    S = C[C.kind == "SLOT"]
    rl, cl = {}, []
    for r in C.sort_values("x0").itertuples():      # left to right: a slot with no words of its own takes its row's
        if r.kind != "SLOT":                        # label from the slot left of it (2nd team column, same stat)
            rl[r.Index] = None; continue
        band = (cy > r.y0) & (cy < r.y1)
        prev = S[(S.x1 <= r.x0 + 0.002) & (np.minimum(S.y1, r.y1) - np.maximum(S.y0, r.y0) > 0.5 * (r.y1 - r.y0))]
        lo = prev.x1.max() if len(prev) else 0.0
        t = tw[band & (cx < r.x0) & (cx > lo)].sort_values("x0").v
        rl[r.Index] = " ".join(t) if len(t) else (rl.get(prev.x1.idxmax()) if len(prev) else None)
    rl = [rl[i] for i in C.index]
    for r in C.itertuples():
        if r.kind != "SLOT":
            cl.append(None); continue
        col = (cx > r.x0) & (cx < r.x1) & (cy < r.y0)
        if col.any():
            yb = cy[col].max()
            t = tw[col & (cy > yb - 0.012)].sort_values(["y0", "x0"]).v
            cl.append(" ".join(t))
        else:
            cl.append(None)
    C["row_label"], C["col_label"] = rl, cl
    return C


def cells(mask, segs, tw):
    if mask is None or mask.sum() == 0:
        return pd.DataFrame(columns=CELL_COLS)
    B = boxes(mask)
    C = pd.DataFrame(B + blanks(segs, B), columns=["x0", "y0", "x1", "y1", "src"])
    if not len(C):
        return pd.DataFrame(columns=CELL_COLS)
    C = C.sort_values(["y0", "x0"]).reset_index(drop=True)
    C["cell"] = C.index
    return label(C, tw)[CELL_COLS]


def fill(fits, C, Wall, tw):
    """every word of a page (any confidence) dropped into its slot, the template's own printed words excepted; rows =
    filled slots"""
    S = C[C.kind == "SLOT"]
    if not len(S):
        return []
    sx0, sy0, sx1, sy1 = (S[c].values[None, :] for c in ("x0", "y0", "x1", "y1"))
    tx0, ty0, tx1, ty1 = ((tw[c].values + d)[None, :] for c, d in (("x0", -.003), ("y0", -.003), ("x1", .003), ("y1", .003)))
    out = []
    for k, (coef, _, _) in fits.items():
        if k not in Wall.index:
            continue
        w = Wall.loc[[k]]
        x, y = apply(coef, ((w.x0 + w.x1) / 2).values, ((w.y0 + w.y1) / 2).values)
        if len(tw):
            own = ((x[:, None] > tx0) & (x[:, None] < tx1) & (y[:, None] > ty0) & (y[:, None] < ty1)).any(1)
            w, x, y = w[~own], x[~own], y[~own]
        inn = (x[:, None] > sx0) & (x[:, None] < sx1) & (y[:, None] > sy0) & (y[:, None] < sy1)
        wi, si = np.nonzero(inn)
        if not len(wi):
            continue
        d = pd.DataFrame({"cell": S.cell.values[si], "text": w.text.values[wi].astype(str), "conf": w.conf.values[wi],
                          "x": x[wi]})
        for c, g in d.sort_values("x").groupby("cell"):
            out.append({"key": k, "cell": int(c), "text": " ".join(g.text), "n_words": len(g),
                        "conf_min": float(g.conf.min()), "conf_mean": round(float(g.conf.mean()), 1)})
    return out


def draw(path, mask, C, tw, title):
    img = np.full((GH, GW, 3), 255, np.uint8)
    if mask is not None:
        img[mask > 0] = (170, 170, 170)
    for r in tw.itertuples():
        cv2.putText(img, r.v, (int(r.x0 * GW), int(r.y1 * GH)), cv2.FONT_HERSHEY_SIMPLEX, 0.3, (200, 80, 0), 1)
    for r in C.itertuples():
        p0, p1 = (int(r.x0 * GW), int(r.y0 * GH)), (int(r.x1 * GW), int(r.y1 * GH))
        cv2.rectangle(img, p0, p1, (200, 80, 0) if r.kind == "LABEL" else (0, 160, 0), 1)
    cv2.putText(img, title, (10, 20), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 0, 0), 1)
    cv2.imwrite(str(path), img)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--census", required=True); ap.add_argument("--reduce", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    census, out = Path(a.census), Path(a.out)
    (out / "png").mkdir(parents=True, exist_ok=True)
    pf = pd.read_parquet(Path(a.reduce) / "page_family.parquet").dropna(subset=["family", "edition"])
    pf = pf[pf.edition >= 0]
    _, full = load(census, ("key", "text", "conf", "x0", "y0", "x1", "y1"))
    full = full.drop_duplicates(["key", "x0", "y0", "text"])
    Wp = printed(full)
    sp = Path(a.reduce) / "vocab_snap.parquet"      # the reduce's vocabulary snap (computed once: the slow part)
    snap = pd.read_parquet(sp).set_index("t").v.to_dict() if sp.exists() else snap_map(Wp)
    Wp = Wp.assign(v=Wp.t.map(snap)).dropna(subset=["v"])
    Wp["cx"], Wp["cy"] = (Wp.x0 + Wp.x1) / 2, (Wp.y0 + Wp.y1) / 2
    n = Wp.groupby(["key", "v"]).v.transform("size")
    U = Wp[n == 1].set_index(["key", "v"])[["cx", "cy"]].sort_index()
    Wp = Wp.set_index("key").sort_index()
    Wall = full.set_index("key").sort_index()
    L = pd.concat([pd.read_parquet(f) for f in glob.glob(str(census / "**" / "*_lines.parquet"), recursive=True)])
    L = L.drop_duplicates().set_index("key").sort_index()

    T, TW, TC, PF, PS, PFILL = [], [], [], [], [], []
    eds = pf.groupby(["family", "edition"]).key.apply(list)
    eds = eds[eds.map(len) >= MIN_PAGES].sort_values(key=lambda s: -s.map(len))
    for i, ((f, e), keys) in enumerate(eds.items()):
        fits = register(keys, U)
        if len(fits) < MIN_PAGES:
            T.append({"family": f, "edition": e, "pages": len(keys), "registered": len(fits)}); continue
        tw = template_words(fits, Wp)
        mask, nl = ruling(fits, L)
        segs = segments(mask) if mask is not None else []
        C = cells(mask, segs, tw)
        fl = fill(fits, C, Wall, tw)
        nslot = int((C.kind == "SLOT").sum()) if len(C) else 0
        filled = pd.DataFrame(fl).groupby("key").size() if fl else pd.Series(dtype=int)
        T.append({"family": f, "edition": e, "pages": len(keys), "registered": len(fits),
                  "fit_res": round(float(np.median([v[1] for v in fits.values()])), 4),
                  "words": len(tw), "ruling_pages": nl, "h_lines": sum(s[0] == "h" for s in segs),
                  "v_lines": sum(s[0] == "v" for s in segs), "cells": len(C),
                  "labels": int((C.kind == "LABEL").sum()) if len(C) else 0, "slots": nslot,
                  "slots_named": int(C[C.kind == "SLOT"][["row_label", "col_label"]].notna().all(axis=1).sum()) if nslot else 0,
                  "fill_median": float(filled.reindex(list(fits), fill_value=0).median()) if nslot else 0.0,
                  "top_words": " ".join(tw.sort_values("support", ascending=False).v.head(15))})
        TW.append(tw.assign(family=f, edition=e))
        TC.append(C.assign(family=f, edition=e))
        PF.append(pd.DataFrame([{"key": k, "family": f, "edition": e, "sx": c[0], "bx": c[1], "sy": c[2], "by": c[3],
                                 "res": r, "n_fit": m} for k, (c, r, m) in fits.items()]))
        if fl:
            PS.append(pd.DataFrame(fl).assign(family=f, edition=e))
        PFILL.append(pd.DataFrame({"key": list(fits), "family": f, "edition": e, "slots": nslot,
                                   "filled": filled.reindex(list(fits), fill_value=0).values}))
        if i < PNG_TOP:
            draw(out / "png" / f"f{int(f)}_e{int(e)}.png", mask, C, tw,
                 f"family {int(f)} edition {int(e)}: {len(fits)} pages, {len(C)} cells, {nslot} slots")
        if i % 25 == 0:
            print(f"edition {i + 1}/{len(eds)} f{int(f)} e{int(e)} pages {len(keys)} reg {len(fits)} words {len(tw)} "
                  f"cells {len(C)} slots {nslot}", flush=True)

    def cat(x):
        x = [d for d in x if len(d)]
        return pd.concat(x, ignore_index=True) if x else pd.DataFrame()
    T = pd.DataFrame(T)
    T.to_parquet(out / "templates.parquet", index=False)
    cat(TW).to_parquet(out / "template_words.parquet", index=False)
    cat(TC).to_parquet(out / "template_cells.parquet", index=False)
    cat(PF).to_parquet(out / "page_fit.parquet", index=False)
    cat(PS).to_parquet(out / "page_slots.parquet", index=False)
    PFILL = cat(PFILL)
    PFILL.to_parquet(out / "page_fill.parquet", index=False)
    ok = T[T.get("slots", pd.Series(0, index=T.index)).fillna(0) > 0] if len(T) else T
    print("editions >=", MIN_PAGES, "pages:", len(T), "| with cells:", len(ok), "| pages registered",
          int(T.registered.sum()) if len(T) else 0, "| slots expected", int(PFILL.slots.sum()) if len(PFILL) else 0,
          "filled", int(PFILL.filled.sum()) if len(PFILL) else 0, flush=True)


if __name__ == "__main__":
    main()
