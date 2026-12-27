"""PFRA handwritten NFL Final Individual Statistics form (grid editions a/b): the per-page worker (pfra_grid_pages.yml).

One job = one shard of pages. Per page, everything that needs pixels:
  1. render the single-page PDF at 300 dpi (rotation from the manifest), find the two panels, register each panel to
     the reference form (x/y line-profile init + ECC affine), choose the print edition by line-mask correlation;
  2. cut every number cell (48x160) and read it with the main digit model  -> pred/<key>.parquet + cells/<key>.npz;
  3. two held-out reads: the partition-a and partition-b fold models that never trained on the page's game
     (fold = sha256('<partition>|<game>') % 5)                              -> fold_reads/<key>.parquet;
  4. cut every player-name cell (48x384)                                    -> names/<key>.parquet + names/<key>.npz;
  5. score each inked name crop against every written form of both team-game rosters with each name model
     (CTC log-likelihood, best form per player)                             -> name_scores/<tag>/<key>.parquet.
Identity, checks and landing stay in the private repo (cheap, need v26). Code is a port of the private repo's
scripts/pfra_extract/fis_grid (reg.py, dataset.py, spec.py, crnn.py, names_bulk.py, names_match.py); outputs keep
those schemas so the private landing reads them unchanged.

Inputs: --pages <shard>.tar (<occ16>pNNN.pdf + pages.json: key -> {rot, game, rosters: {team: [[nid, player], ..]}})
        --models <dir> (crnn_ed0.pt, fold/<a0..b4>.pt, names/<tag>.pt, ref.png, tpl_rows_{a,b}.json, tpl_full_{a,b}.npy)
    python scripts/pfra/grid_worker.py --pages shard_00.tar --models models --out out
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import tarfile
import time
from pathlib import Path

import cv2
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F

import sys as _sys
_sys.path.insert(0, str(Path(__file__).resolve().parent))   # scripts/pfra, also under python -I
import crop_clean  # noqa: E402  (the box cleaning the --clean reader trained with)

# ---------------------------------------------------------------- rendering + registration (reg.py, cell_grid.py)
DPI, DS = 300, 4
ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}


def render(pdf: bytes, rot: int) -> np.ndarray:
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(DPI / 72, DPI / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def binar(g):
    return (cv2.adaptiveThreshold(g, 1, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY_INV, 31, 12) | (g < 110)).astype(np.uint8)


def panels(g):
    H, W = g.shape
    b = cv2.morphologyEx(binar(g), cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (25, 1)))
    h = cv2.morphologyEx(b, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (W // 10, 1)))
    prof = h.sum(0).astype(float)
    if prof.max() == 0:
        return []
    on = prof > 0.35 * prof.max()
    runs, s = [], None
    for x, f in enumerate(np.append(on, False)):
        if f and s is None:
            s = x
        elif not f and s is not None:
            runs.append((s, x - 1)); s = None
    runs = sorted(sorted(runs, key=lambda r: r[0] - r[1])[:2])
    if len(runs) < 2 or min(r[1] - r[0] for r in runs) < 0.3 * W:
        return []
    return runs


def linemask(g):
    b = binar(g)
    h = cv2.morphologyEx(cv2.morphologyEx(b, cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (25, 1))), cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (121, 1)))
    v = cv2.morphologyEx(cv2.morphologyEx(b, cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 9))), cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 45)))
    return (h | v).astype(np.uint8)


def small(m):
    s = cv2.resize(m.astype(np.float32), None, fx=1 / DS, fy=1 / DS, interpolation=cv2.INTER_AREA)
    return cv2.GaussianBlur(s, (0, 0), 1.5)


def _best_profile(rp, pp, scales):
    best = (scales[len(scales) // 2], 0.0, -9.0)
    a = (rp - rp.mean()) / (rp.std() + 1e-9)
    for s in scales:
        n = max(8, int(round(len(pp) / s)))
        b = cv2.resize(pp.reshape(-1, 1).astype(np.float32), (1, n), interpolation=cv2.INTER_AREA).ravel()
        b = (b - b.mean()) / (b.std() + 1e-9)
        c = np.correlate(np.pad(b, (len(a), len(a))), a, "valid") / len(a)
        k = int(np.argmax(c))
        if c[k] > best[2]:
            best = (s, (k - len(a)) * s, c[k])
    return best


def align(ref_s, pan_s, s0):
    sc = s0 * np.linspace(0.90, 1.10, 41)
    sy, dy, _ = _best_profile(ref_s.sum(1), pan_s.sum(1), sc)
    sx, dx, _ = _best_profile(ref_s.sum(0), pan_s.sum(0), sc)
    M = np.array([[sx, 0, dx], [0, sy, dy]], np.float32)
    try:
        _, M = cv2.findTransformECC(cv2.GaussianBlur(ref_s, (0, 0), 3), cv2.GaussianBlur(pan_s, (0, 0), 3), M, cv2.MOTION_AFFINE,
                                    (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 100, 1e-5), None, 5)
    except cv2.error:
        pass
    try:
        cc, M = cv2.findTransformECC(ref_s, pan_s, M, cv2.MOTION_AFFINE, (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 200, 1e-6), None, 5)
    except cv2.error:
        cc = -1
    return M, cc


D_MARGIN = 0.05      # edition d is taken only when it fits this much better than a / b / c (--dmargin)
SECTIONS_FIT = 0.0   # >0: a panel fitting the template below this cc places each section by its printed TOTALS word and
                     # the page's own rules (form stage 1 pilot S1T, 12-23); 0 = the template's rows


def _tight(img, thr=128, pad=3):
    ys, xs = np.nonzero(img < thr)
    if not len(ys):
        return None
    return img[max(0, ys.min() - pad):ys.max() + pad + 1, max(0, xs.min() - pad):xs.max() + pad + 1]


def find_totals(w, tpls, x0, x1, thr=0.55):
    """y centres of the printed 'TOTALS' words in the name column (template match at 7 scales, half resolution)"""
    s = 0.5
    strip = cv2.resize(w[:, max(0, x0):x1], None, fx=s, fy=s, interpolation=cv2.INTER_AREA)
    best = np.full(strip.shape[0], -1.0)
    for T in tpls:
        for sc in (0.85, 0.9, 0.95, 1.0, 1.05, 1.1, 1.15):
            t = cv2.resize(T, None, fx=s * sc, fy=s * sc, interpolation=cv2.INTER_AREA)
            if t.shape[0] + 2 >= strip.shape[0] or t.shape[1] + 2 >= strip.shape[1]:
                continue
            m = cv2.matchTemplate(strip, t, cv2.TM_CCOEFF_NORMED).max(1)
            yy = np.arange(len(m)) + t.shape[0] // 2
            best[yy] = np.maximum(best[yy], m)
    out = []
    for y in np.argsort(-best):
        if best[y] < thr:
            break
        if all(abs(y - o) > 40 for o in out):
            out.append(int(y))
    return sorted(int(y / s) for y in out)


def _rules(w, x0, x1, y0, y1):
    """y centres of the horizontal rules printed across [x0, x1] between y0 and y1 (a rule may be broken - PASSING's
    printed diagonal column: pieces >= 81 px, together >= half the width)"""
    y0, y1 = max(0, y0), min(w.shape[0], y1)
    if y1 - y0 < 10 or x1 - x0 < 30:
        return []
    band = (w[y0:y1, x0:x1] < 130).astype(np.uint8)
    hm = cv2.morphologyEx(band, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (min(81, max(15, (x1 - x0) // 3)), 1)))
    on = hm.sum(1) >= 0.5 * (x1 - x0)
    out, st = [], None
    for i, f in enumerate(np.append(on, False)):
        if f and st is None:
            st = i
        elif not f and st is not None:
            out.append(y0 + (st + i - 1) // 2); st = None
    return out


ORDER = ["RUSHING", "PASSING", "PASS RECEIVING", "INTERCEPTIONS", "PUNTING", "PUNT RETURNS", "KICKOFF RETURNS", "FUMBLES"]


PAIRS = [("PASSING", "PASS RECEIVING"), ("PUNTING", "PUNT RETURNS")]


def _cols_ok(w, v, ra, rb):
    """the vertical rules printed across the totals row [ra, rb] over the section's value columns number its columns + 1
    (+-1): a section placed under the wrong title has another column count"""
    L = v["lines"]; x0, x1 = max(0, int(L[1]) - 25), min(w.shape[1], int(L[-1]) + 25)
    band = (w[ra + 1:rb, x0:x1] < 130).astype(np.uint8)
    if band.shape[0] < 10:
        return False
    # a printed rule crosses the WHOLE row (90%); a written '1' in the totals does not touch both edges
    vm = cv2.morphologyEx(band, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, int(0.9 * band.shape[0]))))
    on = vm.any(0)
    n = int(np.sum(on[1:] & ~on[:-1]) + on[0])
    return abs(n - (len(L) - 1)) <= 1


def _score_at(strip, tpls, y, s):
    """the best match of tpls in the strip rows around y (half-resolution strip, y in its rows)"""
    best = -1.0
    for T in tpls:
        for sc in (0.9, 1.0, 1.1):
            t = cv2.resize(T, None, fx=s * sc, fy=s * sc, interpolation=cv2.INTER_AREA)
            a = max(0, y - t.shape[0] // 2 - 8); b = min(strip.shape[0], y + t.shape[0] // 2 + 8 + 1)
            if b - a <= t.shape[0] or t.shape[1] + 2 >= strip.shape[1]:
                continue
            best = max(best, float(cv2.matchTemplate(strip[a:b], t, cv2.TM_CCOEFF_NORMED).max()))
    return best


def find_titles(w, title_tpl, x0, x1, thr=0.6, full=None):
    """section titles on the panel: every row where some title template matches >= thr (NMS 40 px), labelled by the
    template that matches BEST there ('PASSING' vs 'PASS RECEIVING', 'PUNTING' vs 'PUNT RETURNS' compete), kept only
    while the labels follow the form's order -> {section: y}"""
    s = 0.5
    strip = cv2.resize(w[:, max(0, x0):x1], None, fx=s, fy=s, interpolation=cv2.INTER_AREA)
    names = [n for n in ORDER if n in title_tpl]
    prof = np.full((len(names), strip.shape[0]), -1.0)
    for j, n in enumerate(names):
        for T in title_tpl[n]:
            for sc in (0.9, 1.0, 1.1):
                t = cv2.resize(T, None, fx=s * sc, fy=s * sc, interpolation=cv2.INTER_AREA)
                if t.shape[0] + 2 >= strip.shape[0] or t.shape[1] + 2 >= strip.shape[1]:
                    continue
                m = cv2.matchTemplate(strip, t, cv2.TM_CCOEFF_NORMED).max(1)
                yy = np.arange(len(m)) + t.shape[0] // 2
                prof[j, yy] = np.maximum(prof[j, yy], m)
    best = prof.max(0)
    peaks = []
    for y in np.argsort(-best):
        if best[y] < thr:
            break
        if all(abs(y - o) > 40 for o in peaks):
            peaks.append(int(y))
    out, last = {}, -1
    for y in sorted(peaks):
        j = int(prof[:, y].argmax()); n = names[j]
        pair = next((pr for pr in PAIRS if n in pr), None)
        if pair and full:                            # a confusable pair: the whole words decide at this spot
            n = max(pair, key=lambda m: _score_at(strip, full.get(m, []), y, s))
        k = ORDER.index(n)
        if k > last and n not in out:
            out[n] = int(y / s); last = k
    return out


def place_sections(w, form, spec_fallback, ed0):
    """FORM STAGE 1 pilot S1T (12-23): the test set's panels fitting the template below cc 0.45 prove 64.8% (<= 0.35) /
    87.7% of their columns against ~93% elsewhere - 37% of all failing columns on 18% of them. They are mostly the same
    form in OTHER PRINTINGS: the same sections in the same order, other row counts. Each section is found by its printed
    TITLE word (template match, in the form's order) and ends in a printed TOTALS row; each TOTALS belongs to the nearest
    title above it (v2 matched TOTALS to sections by their COUNT - one missed TOTALS shifted every section below it into
    the wrong columns). A section's totals box = the rules bracketing its TOTALS (its top + one totals-row height when no
    rule is below); its body rows = the regular ruled rows walked UP from the totals, never above its title. Columns are
    the template's (the panel's edition ed0 when it has the section, else the edition that does), snapped to the page's
    rules as always. A section not found keeps the template's placement (spec_fallback(ed0)); none found -> None."""
    if not getattr(form, "tot_tpl", None) or not getattr(form, "title_tpl", None):
        return None
    spec0 = form.specs["a"]
    xs0 = min(int(v["lines"][0]) for v in spec0.values()); xs1 = max(int(v["lines"][1]) for v in spec0.values())
    tys = find_totals(w, form.tot_tpl, xs0 - 40, xs1 + 40)
    if not tys:
        return None
    titles = find_titles(w, form.title_tpl, xs0 - 40, xs1 + 40, full=getattr(form, 'title_full', None))
    if not titles:
        return None
    own = {}
    for ty in tys:                                   # each TOTALS -> the nearest title above it
        above = [(y, n) for n, y in titles.items() if y < ty]
        if above:
            n = max(above)[1]
            if n not in own or ty < own[n]:
                own[n] = ty
    fb = spec_fallback(ed0)
    out = dict(fb)
    nxt = sorted(titles.values())
    placed = 0
    for sname, ty in own.items():
        e = ed0 if sname in form.specs[ed0] else next((e for e in form.specs if sname in form.specs[e]), None)
        if e is None:
            continue
        v = form.specs[e][sname]; L = v["lines"]; x0, x1 = int(L[1]), int(L[-1])
        top_lim = titles[sname] + 20
        R = _rules(w, x0, x1, titles[sname], ty + 90)
        above = [r for r in R if r < ty - 8]; below = [r for r in R if r > ty + 8]
        if not above:
            continue
        ra = above[-1]
        rb = below[0] if below else ra + 2 * (ty - ra)
        later = [y for y in nxt if y > ty]
        if later and rb > later[0]:
            rb = min(rb, later[0] - 10)
        if not (25 <= rb - ra <= 110):
            continue
        rows, top = [], ra
        for r in reversed([r for r in R if r < ra - 1]):
            h = top - r
            if h < 25 or r < top_lim:
                break
            if not rows:
                if h >= 72:
                    break
                rows.append((r, top)); top = r; continue
            med = float(np.median([bb - aa for aa, bb in rows]))
            k = int(round(h / med))
            if k == 1 and abs(h - med) <= 0.35 * med:
                rows.append((r, top)); top = r
            elif k in (2, 3) and abs(h - k * med) <= 0.2 * k * med:      # a rule not found: k rows, evenly
                for j in range(k):
                    rows.append((int(top - (j + 1) * h / k), int(top - j * h / k)))
                top = r
            else:
                break
        if rows and top <= titles[sname] + 75 and _cols_ok(w, v, ra, rb):   # whole section, its own column count
            v2 = dict(v); v2["rows"] = sorted(rows); v2["total"] = (ra, rb); out[sname] = v2; placed += 1
    return (ed0, out) if placed else None


ANCHOR_FIT = 0.0   # >0: stage 1 pilot S1A (12-23) - a panel fitting below this is registered from its printed anchors


def anchor_align(R, RS, pimg, tot_tpl, ref_tot):
    """S1A: the whole-image ECC can lock onto a wrong optimum (12-23: a 0.2-fit panel warped with its RUSHING section
    pushed off the top and its right-hand columns cut off - no section placement can recover that). Vertical: the page's
    TOTALS words vs the reference's (y_ref = a * y_page + b from the order-keeping pair of matches with the most inliers
    within 20 px, 0.85 <= a <= 1.15, >= 3 inliers); horizontal: the column-rule profile correlated at scales around a.
    Then ECC from that start. -> (M, cc) in align's convention, or None"""
    ys = find_totals(pimg, tot_tpl, 0, pimg.shape[1] // 2)
    if len(ys) < 3 or len(ref_tot) < 3:
        return None
    P, Q = np.array(ys, float), np.array(ref_tot, float)
    best = None
    for i in range(len(P)):
        for j in range(i + 1, len(P)):
            for k in range(len(Q)):
                for l in range(k + 1, len(Q)):
                    a = (Q[l] - Q[k]) / (P[j] - P[i])
                    if not 0.85 <= a <= 1.15:
                        continue
                    b = Q[k] - a * P[i]
                    d = np.abs((a * P + b)[:, None] - Q[None, :]).min(1)
                    inl = d <= 20
                    key = (int(inl.sum()), -float(d[inl].sum()))
                    if best is None or key > best[0]:
                        best = (key, a, b)
    if best is None or best[0][0] < 3:
        return None
    _, a, b = best
    ps = small(linemask(pimg))
    sx, dx, _ = _best_profile(RS.sum(0), ps.sum(0), (1 / a) * np.linspace(0.95, 1.05, 21))
    M = np.array([[sx, 0, dx], [0, 1 / a, -b / (a * DS)]], np.float32)
    try:
        cc, M = cv2.findTransformECC(RS, ps, M, cv2.MOTION_AFFINE, (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 200, 1e-6), None, 5)
    except cv2.error:
        return None
    return M, float(cc)


SISTER = 0.0     # >0 (--sister): a panel fitting below this cc, beside one that fits at CC_SKIP or better, is placed FROM the good one
SISTER_MIN = 0.25  # the correlation a placement must reach itself
SISTER_CC = 0.305  # what a panel placed so reports at least: into the low band, where a value lands only on its printed total


def sister_align(RS, Mg, pad, s_page):
    """12-27: 307 FIS pages had one half registered and the other lost (cc < 0.30: broken or faint rules, a cut edge - the
    whole-image ECC locks onto a wrong optimum), 25,397 inked boxes. The two halves of the form are printed at ONE scale and
    height, so the good half's transform Mg gives the bad half's scale, shear and height; only the sideways position is open
    (and a small drop from page skew). Both come from the rule profiles near that start, then a short ECC that may not
    leave it. RS = the reference's small line mask, pad = the bad panel's small line mask, s_page = small-scale px the
    start may move sideways. -> (M, correlation) in align's convention"""
    H, W = RS.shape
    a = (RS - RS.mean()) / (RS.std() + 1e-9)

    def warp(M):
        return cv2.warpAffine(pad, M.astype(np.float32), (W, H), flags=cv2.INTER_LINEAR | cv2.WARP_INVERSE_MAP)

    def corr(M):
        x = warp(M)
        return float((a * (x - x.mean()) / (x.std() + 1e-9)).mean())
    best = None
    for dy in range(-16, 17, 2):                       # +-64 page px: skew over the panel distance
        for dx in range(-s_page, s_page + 1, 3):
            M = Mg.copy(); M[0, 2] += dx; M[1, 2] += dy
            c = corr(M)
            if best is None or c > best[1]:
                best = (M, c)
    M0, c0 = best
    for step in (2, 1):
        for dy in (-step, 0, step):
            for dx in (-step, 0, step):
                M = M0.copy(); M[0, 2] += dx; M[1, 2] += dy
                c = corr(M)
                if c > best[1]:
                    best = (M, c)
        M0 = best[0]
    try:
        _, M = cv2.findTransformECC(RS, pad, best[0].astype(np.float32), cv2.MOTION_AFFINE,
                                    (cv2.TERM_CRITERIA_EPS | cv2.TERM_CRITERIA_COUNT, 100, 1e-5), None, 5)
        pts = np.array([[0, 0, 1], [W, 0, 1], [0, H, 1], [W, H, 1]], float)
        if np.abs(pts @ M.T - pts @ best[0].T).max() <= 8 and corr(M) > best[1]:      # 32 page px at any corner
            best = (M, corr(M))
    except cv2.error:
        pass
    return best


def warp_full(img, M, shape):
    Fm = M.copy().astype(np.float64); Fm[:, 2] *= DS
    return cv2.warpAffine(img, Fm, (shape[1], shape[0]), flags=cv2.INTER_LINEAR | cv2.WARP_INVERSE_MAP, borderValue=255)


# ---------------------------------------------------------------- form spec (spec.py)
SECS = {
    "a": [("RUSHING", 279, 5), ("PASSING", 960, 7), ("PASS RECEIVING", 1306, 4), ("INTERCEPTIONS", 2122, 4),
          ("PUNT RETURNS", 2812, 5), ("KICKOFF RETURNS", 3157, 4)],
    "b": [("RUSHING", 278, 5), ("PASSING", 961, 7), ("PASS RECEIVING", 1307, 4), ("INTERCEPTIONS", 2055, 4),
          ("PUNT RETURNS", 2812, 5), ("KICKOFF RETURNS", 3156, 4), ("FUMBLES", 3568, 8)],
}
BAND = (1290, 2560)
# edition c = the 'Rev. 1988' form: own reference panel (ref_c.png), explicit section map (rows are uniform, headers
# not taller), full PUNTING table. Mirrors the private spec.py C_MAP.
C_MAP = {
    "RUSHING": ([550, 609, 667, 725, 784, 841, 900, 958], 1016, [46, 550, 700, 849, 999, 1148, 1243]),
    "PASSING": ([1149, 1207, 1265], 1323, [46, 417, 549, 698, 848, 997, 1064, 1146, 1241]),
    "PASS RECEIVING": ([1439, 1497, 1556, 1613, 1672, 1730, 1789, 1847, 1904], 1963, [46, 697, 847, 997, 1146, 1240]),
    "INTERCEPTIONS": ([2079, 2137, 2195, 2253, 2311], 2369, [46, 695, 845, 995, 1145, 1239]),
    "PUNTING": ([2486, 2544], 2603, [46, 415, 540, 695, 844, 939, 1088, 1238]),
    "PUNT RETURNS": ([2718, 2777, 2835], 2893, [46, 540, 694, 843, 988, 1137, 1238]),
    "KICKOFF RETURNS": ([3009, 3068, 3126], 3184, [46, 693, 843, 988, 1137, 1237]),
    "FUMBLES": ([3300, 3358, 3416, 3473, 3531], 3590, [46, 613, 693, 763, 842, 912, 988, 1062, 1137, 1236]),
}
CC_SKIP = 0.30   # a page whose best panel registers below this is not this form: no cells cut (saves the read)
PANELFIX = 0     # 1 = a page that would yield no panels (NOPANELS) or register below CC_SKIP (LOWCC) is retried: solid
                 # black scan border out, deskewed by its long rules, then 180 degrees (stage 1 pilot S1P, 12-23: 104 of
                 # the 373 test pages gave the grid nothing; most are the two-panel form, scanned skewed / bordered / upside down)


def skew_deg(g):
    """median angle (length-weighted) of the page's long near-horizontal rules: probabilistic Hough, half resolution"""
    s = cv2.resize(binar(g) * 255, None, fx=0.5, fy=0.5, interpolation=cv2.INTER_AREA)
    s = (s > 100).astype(np.uint8) * 255
    L = cv2.HoughLinesP(s, 1, np.pi / 1800, threshold=150, minLineLength=s.shape[1] // 6, maxLineGap=8)
    if L is None:
        return 0.0
    a = []
    for x1, y1, x2, y2 in L.reshape(-1, 4):
        d = np.degrees(np.arctan2(y2 - y1, x2 - x1))
        if abs(d) < 5:
            a.append((d, np.hypot(x2 - x1, y2 - y1)))
    if not a:
        return 0.0
    a = np.array(a); o = np.argsort(a[:, 0]); c = np.cumsum(a[o, 1])
    return float(a[o, 0][np.searchsorted(c, c[-1] / 2)])


def prep_page(g):
    """the page without its solid black scan border (dark areas a 25 px square fits inside), deskewed"""
    g = g.copy()
    sb = cv2.morphologyEx((g < 90).astype(np.uint8), cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (25, 25)))
    g[sb > 0] = 255
    ang = skew_deg(g)
    if abs(ang) > 0.15:
        h, w = g.shape
        g = cv2.warpAffine(g, cv2.getRotationMatrix2D((w / 2, h / 2), ang, 1.0), (w, h), flags=cv2.INTER_LINEAR, borderValue=255)
    return g


def panels_split(g):
    """two panels from a page the run finder could not split (rules crossing the gutter, one faint panel, narrow
    panels): cut at the gutter = the lowest point of the horizontal-rule profile in the middle 35-65%, or at the middle
    of the inked extent when no clean gutter shows or the halves differ by > 20%"""
    H, W = g.shape
    b = cv2.morphologyEx(binar(g), cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (25, 1)))
    h = cv2.morphologyEx(b, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (W // 20, 1)))
    prof = cv2.GaussianBlur(h.sum(0).astype(np.float32).reshape(1, -1), (0, 0), 8).ravel()
    ink = b.sum(0) > 0.02 * H
    if prof.max() <= 0 or ink.sum() < 0.4 * W:
        return []
    x0, x1 = int(np.argmax(ink)), W - 1 - int(np.argmax(ink[::-1]))
    lo, hi = int(0.35 * W), int(0.65 * W)
    gx = lo + int(np.argmin(prof[lo:hi]))
    lv, rv = np.percentile(prof[:gx], 75), np.percentile(prof[gx:], 75)
    if min(lv, rv) > 0 and prof[gx] <= 0.4 * min(lv, rv):
        la = int(np.argmax(prof[:gx] > 0.15 * lv)); rb = W - 1 - int(np.argmax(prof[::-1] > 0.15 * rv))
        if min(gx - la, rb - gx) >= 0.8 * max(gx - la, rb - gx):
            return [(la, gx - 1), (gx, rb)]
    m = (x0 + x1) // 2
    return [(x0, m - 1), (m, x1)] if min(m - x0, x1 - m) >= 0.25 * W else []


def retry_panels(form, g, wp):
    """S1P: the better of (as scanned, prepared, prepared + 180 degrees) by best panel fit - tried only when the scan as
    it is yields no panels or none at CC_SKIP"""
    best = wp
    def fit(x):
        return max((cc for _, cc, _ in x), default=-9.0)
    g2 = prep_page(g)
    for cand, finder in ((g2, None), (g2, panels_split), (cv2.rotate(g2, cv2.ROTATE_180), None),
                         (cv2.rotate(g2, cv2.ROTATE_180), panels_split)):
        if fit(best) >= CC_SKIP:
            break
        w2 = form.warped_panels(cand, finder)
        if fit(w2) > fit(best):
            best = w2
    return best


def build_map(rows, cmap):
    nxt = {r[0]: r[1] for r in rows}

    def span(y):
        k = min(nxt, key=lambda a: abs(a - y)); assert abs(k - y) <= 6, (y, k); return (k, nxt[k])
    return {s: dict(n=len(L) - 2, rows=[span(y) for y in body], total=span(t), lines=[float(v) for v in L]) for s, (body, t, L) in cmap.items()}


def build_spec(rows, secs):
    ys = [r[0] for r in rows]; spec = {}
    for s, h, n in secs:
        i = ys.index(h); j = i + 1; body = []
        while j < len(rows) and rows[j][1] - rows[j][0] < 72:
            body.append(j); j += 1
        tot = body.pop()
        clean = [rows[k][2] for k in body if len(rows[k][2]) == n + 2]
        L = np.median(np.array(clean), 0)
        spec[s] = dict(n=n, rows=[tuple(rows[k][:2]) for k in body], total=tuple(rows[tot][:2]), lines=[float(v) for v in L])
    return spec


class Form:
    def __init__(self, md: Path):
        self.ref = cv2.imread(str(md / "ref.png"), 0)
        self.refs = [(self.ref, small(linemask(self.ref)))]
        self.specs = {e: build_spec(json.load(open(md / f"tpl_rows_{e}.json")), SECS[e]) for e in SECS}
        eds = list(SECS)
        if (md / "ref_c.png").exists():
            rc = cv2.imread(str(md / "ref_c.png"), 0); self.refs.append((rc, small(linemask(rc))))
            self.specs["c"] = build_map(json.load(open(md / "tpl_rows_c.json")), C_MAP); eds.append("c")
        if (md / "ref_d.png").exists() and (md / "map_d.json").exists():
            # edition d (12-23) = the 1986-87 printing: 53-59% of 1986-87 panels fit none of a / b / c (production,
            # worst-panel cc < 0.45; ~248k cells). Built as edition c was: its own reference panel (a 1986 copy), 61
            # 1986-87 panels registered to it (median cc 0.59) -> tpl_full_d / tpl_rows_d; 8 sections incl. PUNTING,
            # uniform 52-53 px rows, explicit section map (map_d.json: section -> body row starts, total, column lines)
            rd = cv2.imread(str(md / "ref_d.png"), 0); self.refs.append((rd, small(linemask(rd)))); self.ref_d_index = len(self.refs) - 1
            dmap = {k: (v[0], v[1], v[2]) for k, v in json.load(open(md / "map_d.json")).items()}
            self.specs["d"] = build_map(json.load(open(md / "tpl_rows_d.json")), dmap); eds.append("d")
        self.tpl = {e: np.load(md / f"tpl_full_{e}.npy")[BAND[0]:BAND[1]] for e in eds}
        self.tot_tpl, self.title_tpl, self.title_full = [], {}, {}
        if SECTIONS_FIT:                 # each reference printing's TITLE words (the header row's name cell, above the
            pairs = [(self.refs[0][0], "a"), (self.refs[0][0], "b")] + ([(self.refs[1][0], "c")] if "c" in eds else [])
            for R, e in pairs:                                                        # first body row) - per section
                prev_b = None
                for sname, v in self.specs[e].items():
                    L = v["lines"]; r0 = int(v["rows"][0][0]); hb = r0 - 70 if prev_b is None else int(prev_b)
                    t = _tight(R[hb + 4:r0 - 3, int(L[0]) + 4:int((L[0] + L[1]) / 2)])   # half word: finds titles
                    if t is not None and t.shape[0] > 8 and t.shape[1] > 30:
                        self.title_tpl.setdefault(sname, []).append(t)
                    cell = R[hb + 4:r0 - 3, int(L[0]) + 4:int(L[1]) - 4].copy()           # whole word: decides pairs
                    ink = (cell < 130).astype(np.uint8)          # printed rules out: only the title's letters stay
                    for kern in ((max(15, cell.shape[1] // 3), 1), (1, max(10, cell.shape[0] - 6))):
                        cell[cv2.morphologyEx(ink, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, kern)) > 0] = 255
                    t = _tight(cell)
                    if t is not None and t.shape[0] > 8 and t.shape[1] > 30:
                        self.title_full.setdefault(sname, []).append(t)
                    prev_b = v["total"][1]
        sp = md / "sections_tpl.npz"
        if SECTIONS_FIT and sp.exists():   # S1T4 (12-23): templates harvested from OTHER printings' pages (the reference
            z = np.load(sp)                # printing's own included) replace the reference-only sets
            self.title_tpl, self.title_full, self.tot_tpl = {}, {}, []
            for k in z.files:
                kind, rest = k.split("_", 1)
                if kind == "totals":
                    self.tot_tpl.append(z[k])
                else:
                    (self.title_tpl if kind == "half" else self.title_full).setdefault(rest.rsplit("_", 1)[0], []).append(z[k])
        if SECTIONS_FIT and not sp.exists():   # the printed TOTALS word of every section's totals row, every reference printing
            seen = set()
            for R, e in [(self.refs[0][0], "a"), (self.refs[0][0], "b")] + ([(self.refs[1][0], "c")] if "c" in eds else []):
                for v in self.specs[e].values():
                    L = v["lines"]; t0, t1 = map(int, v["total"])
                    t = _tight(R[t0 + 4:t1 - 3, int(L[0]) + 4:int(L[1]) - 4])
                    if t is not None and 8 < t.shape[0] < 70 and 30 < t.shape[1] < 400 and (t.shape, int(t.sum())) not in seen:
                        seen.add((t.shape, int(t.sum()))); self.tot_tpl.append(t)

    def edition(self, lm):
        x = lm[BAND[0]:BAND[1]].astype(np.float32)
        sc = {e: float(np.corrcoef(t[:, ::2].ravel(), x[:, ::2].ravel())[0, 1]) for e, t in self.tpl.items() if t.shape == x.shape}
        return max(sc, key=sc.get), sc

    def warped_panels(self, g, finder=None):
        P = (finder or panels)(g); out = []; self.placed = {}
        if len(P) != 2:
            return out
        reg = []
        for side, (a, b) in zip("VH", P):
            a2 = max(0, a - 30); b2 = min(g.shape[1], b + 30); pimg = g[:, a2:b2]
            ps = small(linemask(pimg)); best = None
            fits = []
            for R, RS in self.refs:   # each panel takes the reference it fits best (editions a/b vs c vs d)
                M, cc = align(RS, ps, pimg.shape[1] / R.shape[1])
                fits.append((M, cc, R.shape))
            di = getattr(self, "ref_d_index", None)
            best = max((f for i, f in enumerate(fits) if i != di), key=lambda f: f[1])
            if di is not None and fits[di][1] > best[1] + D_MARGIN:
                best = fits[di]       # edition d only by a clear margin (S1D on the test set, 12-23: panels fitting d
                                      # > 0.3 better proved 178 -> 316 columns, failed 91 -> 61; 0.05 - 0.3 better lost -
                                      # other printings pulled into d, and S1T's page placement no longer reaching them)
            if ANCHOR_FIT and best[1] < ANCHOR_FIT and getattr(self, "tot_tpl", None):   # stage 1 pilot S1A
                ri = next(i for i, f in enumerate(fits) if f is best)
                if not hasattr(self, "_ref_tot"):
                    self._ref_tot = {}
                if ri not in self._ref_tot:
                    R0 = self.refs[ri][0]
                    self._ref_tot[ri] = find_totals(R0, self.tot_tpl, 0, R0.shape[1] // 2)
                got = anchor_align(self.refs[ri][0], self.refs[ri][1], pimg, self.tot_tpl, self._ref_tot[ri])
                if got is not None and got[1] > best[1]:
                    best = (got[0], got[1], best[2])
            out.append((side, float(best[1]), warp_full(pimg, best[0], best[2])))
            reg.append((a2, best[0], float(best[1]), next(i for i, f in enumerate(self.refs) if f[0].shape == best[2])))
        if SISTER:
            gi = int(reg[1][2] > reg[0][2]); bi = 1 - gi
            if reg[gi][2] >= CC_SKIP and reg[bi][2] < min(SISTER, reg[gi][2] - 0.05):
                ga, Mg, _, ri = reg[gi]; R, RS = self.refs[ri]
                # the panels' own runs give the distance between the halves; a cut or faint half moves its run, so the crop is
                # wide (padded past the page edge) and the sideways search wider
                pw = P[gi][1] - P[gi][0]; mid = 120
                a3 = P[bi][0] - (30 if abs((P[bi][1] - P[bi][0]) - pw) < 40 else 30 + abs((P[bi][1] - P[bi][0]) - pw)) - mid
                b3 = a3 + pw + 60 + 2 * mid + (0 if abs((P[bi][1] - P[bi][0]) - pw) < 40 else 2 * abs((P[bi][1] - P[bi][0]) - pw))
                l_, r_ = max(0, -a3), max(0, b3 - g.shape[1])
                pimg = cv2.copyMakeBorder(g[:, max(0, a3):min(g.shape[1], b3)], 0, 0, l_, r_, cv2.BORDER_CONSTANT, value=255)
                Ms = Mg.copy(); Ms[0, 2] = Mg[0, 2] + mid / DS
                M, c = sister_align(RS, Ms, small(linemask(pimg)), (mid + 40) // DS + abs((P[bi][1] - P[bi][0]) - pw) // DS)
                self.placed["VH"[bi]] = (reg[bi][2], c)
                if c >= max(SISTER_MIN, reg[bi][2] + 0.03):      # a placement that matches the rules no better is no placement
                    out[bi] = ("VH"[bi], max(c, SISTER_CC), warp_full(pimg, M, R.shape))
        return out


# ---------------------------------------------------------------- cells (dataset.py, names_bulk.py)
CH, CW, PADX, INY = 48, 160, 8, 4
NH, NW = 48, 384


def norm_cell(c):
    h, w = c.shape; s = CH / h; c = cv2.resize(c, (max(1, int(w * s)), CH), interpolation=cv2.INTER_AREA)
    if c.shape[1] > CW:
        c = cv2.resize(c, (CW, CH), interpolation=cv2.INTER_AREA)
    out = np.full((CH, CW), 255, np.uint8); x = (CW - c.shape[1]) // 2; out[:, x:x + c.shape[1]] = c
    return out


def norm_name(c):
    h, w = c.shape; s = NH / h; c = cv2.resize(c, (min(NW, max(1, int(w * s))), NH), interpolation=cv2.INTER_AREA)
    out = np.full((NH, NW), 255, np.uint8); out[:, :c.shape[1]] = c
    return out


SNAP = 20     # px: column edges snapped to the printed rules within +-20 px (ADOPTED 12-21, form stage 1: yardstick
              # pilot 373 pages - crops on their lines 92.43 -> 93.21%, columns proven 82.07 -> 82.87%); 0 = fixed edges


COLFIT = 0    # 1 = LATTICE column fit (N26, 12-25): the template's column pattern aligned as a whole to the section's printed rules


def rule_peaks(prof, need):
    """x centres of the printed vertical rules: profile runs >= need, adjacent columns merged"""
    xs = np.flatnonzero(prof >= need)
    if not len(xs):
        return []
    groups, cur = [], [xs[0]]
    for x in xs[1:]:
        if x - cur[-1] <= 3:
            cur.append(x)
        else:
            groups.append(cur); cur = [x]
    groups.append(cur)
    return [float(np.average(g, weights=prof[g])) for g in groups]


def vrule_mask(w):
    """the printed VERTICAL rules of a warped panel: scanned rules are broken and thin, so the ink is CLOSED along the
    rule (gaps <= 9 px bridged) before it is OPENED (runs < 45 px - digit strokes - dropped); the snap's open-only mask
    loses most scanned rules (12-25 debug: page 01741f91af48bf7bp006, the snap returned the template in every section
    while its rules stood 3-37 px away)"""
    b = binar(w)
    return cv2.morphologyEx(cv2.morphologyEx(b, cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 9))),
                            cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 45)))


def match_edges(T, P, R):
    """order-preserving match of template edges T to detected rules P (both ascending): DP over (edge, rule) with a
    match cost |t - p| (only within R), an unmatched edge costing R and an extra rule (a stray stroke, a rule the template
    lacks) costing 0.3 R. Returns {edge index: rule x}."""
    n, m = len(T), len(P)
    INF = 1e18
    D = np.full((n + 1, m + 1), INF); D[0, :] = np.arange(m + 1) * 0.3 * R; D[:, 0] = np.arange(n + 1) * R
    B = np.zeros((n + 1, m + 1), np.int8)
    for i in range(1, n + 1):
        for j in range(1, m + 1):
            c = [D[i - 1, j] + R, D[i, j - 1] + 0.3 * R]
            d = abs(T[i - 1] - P[j - 1])
            c.append(D[i - 1, j - 1] + d if d <= R else INF)
            k = int(np.argmin(c)); D[i, j] = c[k]; B[i, j] = k
    out, i, j = {}, n, m
    while i > 0 and j > 0:
        k = B[i, j]
        if k == 2:
            out[i - 1] = float(P[j - 1]); i -= 1; j -= 1
        elif k == 0:
            i -= 1
        else:
            j -= 1
    return out, float(D[n, m])


def section_rules(w, v, vm):
    """(template edges, the section's printed vertical rules) - rules = runs of the closed+opened mask covering >= 40%
    of the section's band; None when the section is too small to judge"""
    ys = [y for row in v["rows"] for y in row] + list(v["total"])
    y0, y1 = max(0, int(min(ys))), int(max(ys))
    L = np.array([float(x) for x in v["lines"]])
    if y1 - y0 < 20 or len(L) < 3:
        return None
    prof = (vm[y0:y1] > 0).sum(0).astype(float)
    return L, np.array(rule_peaks(prof, 0.4 * (y1 - y0)))


def global_fit(L, P):
    """the scale a (0.85-1.15) and shift s under which the most template edges land within 10 px of a printed rule
    (ties -> least error, then nearest the identity): (n matched, -error, tie, a, s)"""
    gl = (0, 0.0, 0.0, 1.0, 0.0)
    for a in np.linspace(0.85, 1.15, 31):
        aL = a * L
        for lj in aL:
            for pk in P:
                d = np.abs((aL + (pk - lj))[:, None] - P[None, :]).min(1); k = d <= 10
                sc = (int(k.sum()), -float(d[k].sum()), -abs(a - 1) - abs(pk - lj) / 1000)
                if sc > gl[:3]:
                    gl = (*sc, float(a), float(pk - lj))
    return gl


def fit_columns(w, v, vm=None):
    """N26 LATTICE column fit (Joe 12-25: 'scans of physical pages... askew or bigger or smaller or change a little page to
    page, these are solved problems'): lattice-mode table reading - the section's OWN printed vertical rules are found
    (section_rules) and the template's column edges are matched to them IN ORDER (match_edges) after the best shift or
    the section's own scale fit (global_fit); a table's column count is
    fixed, so edges left between two matched anchors take the unused rules there when the counts agree; an unmatched
    edge moves by its matched neighbours' offsets. The template then only says which column is which, not where it is."""
    if vm is None:
        vm = vrule_mask(w)
    r = section_rules(w, v, vm)
    if r is None or len(r[1]) < 2:
        return v
    L, P = r
    gl = global_fit(L, P)
    cands = [(1.0, float(s)) for s in range(-40, 41, 2)] + [gl[3:]]
    best = None
    for a, s in cands:
        Lf = a * L + s
        R = float(min(40.0, 0.45 * np.diff(Lf).min()))
        mt, cost = match_edges(Lf, P, R)
        if best is None or (len(mt), -cost) > (len(best[0]), -best[1]):
            best = (mt, cost, Lf)
    mt, _, Lf = best
    if len(mt) < 2:
        return v
    # a table has a fixed column count: the edges left unmatched between two matched anchors take the unused rules
    # found between those anchors, in order, when the counts agree (a form edition whose column printed narrower/wider
    # than the template's - 12-25 page 01741f91af48bf7bp006 PASS RECEIVING: NO. column 62 px narrower)
    ix = sorted(mt)
    used = set(mt.values())
    for a_, b_ in zip(ix, ix[1:]):
        gap = list(range(a_ + 1, b_))
        if not gap:
            continue
        free = [float(p) for p in P if p not in used and mt[a_] + 20 < p < mt[b_] - 20]
        if len(free) == len(gap):
            for i_, p_ in zip(gap, free):
                mt[i_] = p_
    ix = sorted(mt)
    off = np.interp(np.arange(len(L)), ix, [mt[i] - Lf[i] for i in ix])
    out = [mt[i] if i in mt else float(Lf[i] + off[i]) for i in range(len(L))]
    out[0] = max(0.0, out[0]); out[-1] = min(float(w.shape[1] - 1), out[-1])      # a scaled panel pushes the last edge off it
    if any(out[i] - out[i - 1] < (0.3 if i == len(out) - 1 else 0.5) * (L[i] - L[i - 1]) for i in range(1, len(out))):
        return v
    return dict(v, lines=out)


HB0, HB1 = 62, 4      # a section's printed column headings sit in rows r0-62 .. r0-4 of the reference (r0 = its first row)


def head_templates(ref, v):
    """per number column j (1..n-2): (tight crop of its printed heading on the reference, half width) or None"""
    r0 = int(v["rows"][0][0]); L = [float(x) for x in v["lines"]]; out = []
    for j in range(1, len(L) - 1):
        x0, x1 = int(L[j]) + 6, int(L[j + 1]) - 6
        c = ref[max(0, r0 - HB0):max(0, r0 - HB1), x0:x1]
        ink = c < 160
        ys, xs = np.flatnonzero(ink.any(1)), np.flatnonzero(ink.any(0))
        if len(xs) < 5 or len(ys) < 5:
            out.append(None); continue
        t = c[max(0, ys[0] - 2):ys[-1] + 3, max(0, xs[0] - 2):xs[-1] + 3]
        out.append((cv2.GaussianBlur(t, (0, 0), 1.2), t.shape[1] / 2))
    return out


def head_curves(w, v, heads):
    """per number column: its heading's match score at every x of the section's header band (max over scales 0.9-1.14)"""
    r0 = int(v["rows"][0][0])
    band = cv2.GaussianBlur(w[max(0, r0 - HB0 - 25):max(1, r0 + 6)], (0, 0), 1.2)
    out = []
    for h in heads:
        cur = np.zeros(w.shape[1]); half = 10.0
        if h is not None:
            t, half = h
            for sc in (0.9, 0.96, 1.02, 1.08, 1.14):
                ts = cv2.resize(t, None, fx=sc, fy=sc)
                if ts.shape[0] >= band.shape[0] or ts.shape[1] >= band.shape[1]:
                    continue
                r = cv2.matchTemplate(band, ts, cv2.TM_CCOEFF_NORMED).max(0)
                xc = np.clip((np.arange(len(r)) + ts.shape[1] / 2).astype(int), 0, w.shape[1] - 1)
                np.maximum.at(cur, xc, r)
        out.append((np.clip(cur, 0, None), half))
    return out


J_MERGE, J_SPLIT, J_WK = 0.35, 0.35, 0.6


def lattice_fit(w, v, heads, vm):
    """N26b JOINT lattice + heading column fit (12-25; Joe: 'scans of physical pages... askew or bigger or smaller or
    change a little page to page - solved problems'). Page 01741f91af48bf7bp006 showed why neither half alone works: the
    printing's columns differ from every template (narrow NO., wide YARDS), the home panel's sections scale differently
    (RUSHING 1.07, PASSING 0.97), and short headings (TD, LG.) on a faint scan match their neighbour. So: the section's
    strong printed rules (plus the panel's ends) cut it into intervals; the number columns take a contiguous run of
    intervals IN ORDER - each column one interval, or two (a stray rule inside it), or two columns share one (a faint
    rule missing: split at a weak rule, else by the template's proportions); score = the column's printed heading matched
    inside it + width plausibility (|log(width / template width)|). Best by DP. A column closed only by the panel's end
    is capped at the template width x the section's measured scale (a table's right border is often the row lines
    ending, no vertical rule). Returns the new edges or None."""
    ys = [y for row in v["rows"] for y in row] + list(v["total"]); y0, y1 = max(0, int(min(ys))), int(max(ys))
    L = [float(x) for x in v["lines"]]; n = len(L); ncol = n - 2
    if y1 - y0 < 20 or ncol < 1 or len(heads) != ncol:
        return None
    W = w.shape[1]
    prof = (vm[y0:y1] > 0).sum(0).astype(float)
    strong = rule_peaks(prof, 0.4 * (y1 - y0)); weak = rule_peaks(prof, 0.2 * (y1 - y0))
    if len(strong) < 2:
        return None
    B = sorted(set([0.0, float(W - 1)] + [float(p) for p in strong]))
    B = [b for i, b in enumerate(B) if i == 0 or b - B[i - 1] > 8]
    cur = head_curves(w, v, heads)
    # MARGIN scoring: a heading counts only by how much better it matches than every other column's heading at the same
    # x (one-vs-rest) - on a faint scan 'TD' matched 'LG.' at 0.58 while 'LG.' itself scored 0.82 there
    allc = np.stack([c for c, _ in cur])
    marg = []
    for j, (c, half) in enumerate(cur):
        others = np.delete(allc, j, axis=0).max(0) if len(cur) > 1 else np.zeros_like(c)
        marg.append((np.clip(c - others, 0, None), half))
    cur = marg

    def hscore(j, lo, hi):
        c, half = cur[j]; a, b = int(lo + 0.6 * half), int(hi - 0.6 * half)
        return float(c[max(0, a):min(W, b + 1)].max()) if b >= a else 0.0

    def wpen(j, lo, hi):
        r = max(hi - lo, 1.0) / (L[j + 2] - L[j + 1])
        if (hi >= W - 1 or lo <= 0) and r < 1.2:       # closed by the panel's end: its true width is unknown (cut off)
            return 0.0
        return J_WK * abs(np.log(r))

    def split_at(j, lo, hi):
        tw = (L[j + 2] - L[j + 1]) / (L[j + 3] - L[j + 1]); guess = lo + tw * (hi - lo)
        wk = [p for p in weak if lo + 15 < p < hi - 15]
        return float(min(wk, key=lambda p: abs(p - guess))) if wk else guess

    m = len(B) - 1; NEG = -1e9
    D = [[NEG] * (m + 1) for _ in range(ncol + 1)]; BK = [[None] * (m + 1) for _ in range(ncol + 1)]
    for i in range(m):
        D[0][i] = 0.0
    for j in range(ncol):
        for i in range(m):
            base = D[j][i]
            if base == NEG:
                continue
            lo, hi = B[i], B[i + 1]
            opts = [(1, base + hscore(j, lo, hi) - wpen(j, lo, hi), ("one", lo, hi))]
            if i + 1 < m:
                lo2, hi2 = B[i], B[i + 2]
                opts.append((2, base + hscore(j, lo2, hi2) - wpen(j, lo2, hi2) - J_MERGE, ("two", lo2, hi2)))
            for step, sc, info in opts:
                if sc > D[j + 1][i + step]:
                    D[j + 1][i + step] = sc; BK[j + 1][i + step] = (j, i, info)
            if j + 1 < ncol:
                x = split_at(j, lo, hi)
                sc = base + hscore(j, lo, x) - wpen(j, lo, x) + hscore(j + 1, x, hi) - wpen(j + 1, x, hi) - J_SPLIT
                if sc > D[j + 2][i + 1]:
                    D[j + 2][i + 1] = sc; BK[j + 2][i + 1] = (j, i, ("split", lo, x, hi))
    k = int(np.argmax(D[ncol]))
    if D[ncol][k] == NEG:
        return None
    seq, j = [], ncol
    while j > 0:
        pj, pi, info = BK[j][k]; seq.append(info); j, k = pj, pi
    seq.reverse()
    cols = []
    for info in seq:
        cols += [(info[1], info[2]), (info[2], info[3])] if info[0] == "split" else [(info[1], info[2])]
    ratios = [(hi - lo) / (L[j + 2] - L[j + 1]) for j, (lo, hi) in enumerate(cols) if lo > 0 and hi < W - 1]
    a = float(np.median(ratios)) if ratios else 1.0
    lo, hi = cols[-1]
    if hi >= W - 1:                                       # closed only by the panel's end
        cols[-1] = (lo, min(float(W - 1), lo + a * (L[-1] - L[-2])))
    lo, hi = cols[0]
    if lo <= 0:
        cols[0] = (max(0.0, hi - a * (L[2] - L[1])), hi)
    out = [L[0], cols[0][0]] + [c[1] for c in cols]
    if any(out[i] - out[i - 1] < 12 for i in range(2, len(out))):
        return None
    return out


def colfit_section(form, ed, w, sec, v, vm, mode):
    """the column fit a pilot asked for: 1 = rule lattice (fit_columns), 2 = joint lattice + headings (lattice_fit)"""
    if "lines" not in v or "rows" not in v or not v["rows"]:
        return v
    if mode == 1:
        return fit_columns(w, v, vm)
    if not hasattr(form, "_heads"):
        form._heads = {}
    if (ed, sec) not in form._heads:
        ref = (form.refs[form.ref_d_index][0] if ed == "d" and getattr(form, "ref_d_index", None) is not None
               else form.refs[1][0] if ed == "c" and len(form.refs) > 1 else form.ref)
        tv = form.specs[ed].get(sec)
        form._heads[(ed, sec)] = head_templates(ref, tv) if tv and tv.get("rows") else None
    heads = form._heads[(ed, sec)]
    if not heads or len(heads) != len(v["lines"]) - 2:
        return v
    out = lattice_fit(w, v, heads, vm)
    return dict(v, lines=out) if out else v

def snap_lines(w, v, r):
    """FORM STAGE 1 pilot (12-21): the panel is warped to the reference ONCE, then every box is cut at the template's
    fixed x - 92% of the boxes found off their lines are shifted SIDEWAYS. Each template column edge moves to the
    strongest vertical rule printed within +-r px of it over the section's rows (a vertical opening of the ink keeps
    rules, drops digits); an edge with no rule found there keeps the template's x."""
    ys = [y for row in v["rows"] for y in row] + list(v["total"])
    y0, y1 = max(0, int(min(ys))), int(max(ys))
    if y1 - y0 < 10:
        return list(v["lines"])
    band = (w[y0:y1, :] < 130).astype(np.uint8)
    vm = cv2.morphologyEx(band, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, max(15, (y1 - y0) // 4))))
    prof = vm.sum(0).astype(float)
    out = [float(x) for x in v["lines"]]
    for j in range(1, len(out)):
        x = int(round(out[j])); lo, hi = max(0, x - r), min(len(prof), x + r + 1)
        if hi - lo < 3:
            continue
        seg = prof[lo:hi]; i = int(seg.argmax())
        if seg[i] >= 0.5 * (y1 - y0):
            out[j] = float(lo + i)
    return out


SNAP_ROWS = 40  # px: each section's rows snapped to the printed rules within +-40 px (ADOPTED 12-22, form stage 1 row
                # pilot S1ROWS2 vs S1SNAP20, 373 yardstick pages: columns proven 82.87 -> 83.41% (PASS 14,424 -> 14,524,
                # FAIL 2,981 -> 2,889), crops on lines 95.22 -> 95.25%); 0 = the template's rows


def snap_rows(w, v, r):
    """FORM STAGE 1 row pilot (12-21): the affine panel fit leaves a VERTICAL drift on some scans (the lower sections
    sit up to a row off) - a box one row off reads its neighbour's value and no rule shows inside it. The section's rows
    (body + total) move together by the shift (within +-r px) that best puts the template's row boundaries on the
    horizontal rules printed across the section's columns; no rule evidence -> the template's rows."""
    L = v["lines"]
    x0, x1 = int(L[1]), int(L[-1])
    rows = [tuple(map(int, y)) for y in v["rows"]] + [tuple(map(int, v["total"]))]
    ys = sorted({y for a, b in rows for y in (a, b)})
    top, bot = max(0, ys[0] - r - 5), min(w.shape[0], ys[-1] + r + 5)
    if x1 - x0 < 30 or bot - top < 20:
        return v
    band = (w[top:bot, x0:x1] < 130).astype(np.uint8)
    hm = cv2.morphologyEx(band, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (max(15, (x1 - x0) // 3), 1)))
    raw = hm.sum(1).astype(np.float32)
    prof = cv2.dilate(raw.reshape(-1, 1), np.ones((5, 1), np.float32)).ravel()     # tolerant: for the section shift
    q0 = np.array(ys) - top
    best, bd = None, 0
    for d in range(-r, r + 1):
        q = q0 + d
        if q.min() < 0 or q.max() >= len(prof):
            continue
        sc = float(prof[q].sum())
        if best is None or sc > best or (sc == best and abs(d) < abs(bd)):
            best, bd = sc, d
    if not best or best < 0.3 * len(ys) * (x1 - x0):
        bd = 0
    # then each row boundary to the strongest printed rule within a third of the row pitch (the rows of one section can
    # be printed tighter / looser than the template's: a shift alone leaves the lower rows a row off)
    pitch = float(np.median(np.diff(ys))) if len(ys) > 1 else 20.0
    rr = max(3, int(pitch / 3))
    mp = {}
    for y in ys:
        c = y + bd - top
        lo, hi = max(0, c - rr), min(len(raw), c + rr + 1)
        seg = raw[lo:hi]                                   # sharp: the rule's own row
        k = int(np.flatnonzero(seg == seg.max()).mean()) if len(seg) else 0
        mp[y] = int(lo + k + top) if len(seg) and seg[k] >= 0.5 * (x1 - x0) else int(y + bd)   # pixel rows (slices)
    if all(mp[y] == y for y in ys):
        return v
    v2 = dict(v)
    v2["rows"] = [(mp[a], mp[b]) for a, b in rows[:-1]]
    v2["total"] = (mp[rows[-1][0]], mp[rows[-1][1]])
    return v2


DROPOUT = 0   # >0 = printed rules painted out of the panel before the number boxes are cut, bridging breaks of this
              # many px (form stage 2 pilot, 12-22); 0 = off


def drop_rules(w, gap=5):
    """FORM STAGE 2 pilot (12-22): 'no printed ink left in blank cells'. On the S1R2V3 yardstick pilot 15.3% of the
    blank-read boxes held ink, and a look at them showed it is almost all PRINTED RULES inside the box (a box off its
    lines - FUMBLES worst - or a corner of the next row), plus a printed diagonal (PASSING col 3) and dot shading.
    The panel's own long straight rules (horizontal runs >= 121 px, vertical >= 151 px - a section's rules span its
    rows (>= 3 x ~58 px); 91 px let leading 1s stacked on neighbouring rows pass as a rule) are painted white, so a box that sits off its lines no longer carries a rule into the reader.
    Diagonal and shading stay (the reader's alphabet has '/'). Rules are still FOUND on the original panel (snap).
    gap = the breaks (px) bridged in a rule before its length is measured: a dotted / broken rule on a poor scan.
    SLANT (S2D5R finding, 12-22): a rule a pixel or two off true vertical over its length never holds ONE pixel column
    for 151 px, so it was not found - inside a misplaced FUMBLES box it then read as '1' beside the redrawn edge rules.
    With SLANT > 0 the ink is widened by SLANT px across the rule's direction before its length is measured, and only
    the ink inside the band found is painted out."""
    b = binar(w)
    k = lambda x, y: cv2.getStructuringElement(cv2.MORPH_RECT, (x, y))
    bh = cv2.dilate(b, k(1, SLANT)) if SLANT else b
    bv = cv2.dilate(b, k(SLANT, 1)) if SLANT else b
    h = cv2.morphologyEx(cv2.morphologyEx(bh, cv2.MORPH_CLOSE, k(max(9, gap), 1)), cv2.MORPH_OPEN, k(121, 1))
    v = cv2.morphologyEx(cv2.morphologyEx(bv, cv2.MORPH_CLOSE, k(1, gap)), cv2.MORPH_OPEN, k(1, 151))
    m = (h | v) & b if SLANT else (h | v)
    out = w.copy()
    out[cv2.dilate(m, k(3, 3)) > 0] = 255
    return out


CLEAN = 0     # 1 = printed rules out of every number box before it is read (crop_clean.py; stage 2+4 pilot - the
              # reader must be one trained with fold_train.py --clean)
SLANT = 0     # px of slant a painted-out rule may have (stage 2 pilot S2D5RS); 0 = true vertical / horizontal only
REDRAW = 0    # 1 (with --dropout): a clean 3 px rule drawn back at the box's own left / right edge (stage 2 pilot S2D5R)


INKFIT = 0    # 1 = a number box widened to hold whole every handwriting stroke overlapping it (stage 3 pilot S3F, 12-22)


def hand_components(w):
    """the panel's handwriting as connected components: the printed rules painted out (drop_rules), ink < 130,
    specks under 12 px dropped -> (stats, centroids)"""
    hw = (drop_rules(w, 5) < 130).astype(np.uint8)
    _, _, st, cen = cv2.connectedComponentsWithStats(hw, connectivity=8)
    keep = st[:, cv2.CC_STAT_AREA] >= 12
    keep[0] = False
    return st[keep], cen[keep]


def fit_box(st, cen, x0, x1, y0, y1):
    """FORM STAGE 3 pilot S3F (12-22): a random 12 of the test set's 1,553 failing columns - 4 fail on a digit written
    ACROSS the column rule (38 read '8', a total 47 read '7', 51 read '5', 31 read '3'): the box cuts it. The crop is
    widened (up to 60 px past each edge) to hold WHOLE every handwriting stroke that overlaps the box's interior by
    >= 30% of the stroke's width and has its vertical centre inside the box's rows; no such stroke -> the template box."""
    cx0, cx1, cy0, cy1 = max(0, x0 - PADX), x1 + PADX, y0 + INY, y1 - INY + 1
    if not len(cen):
        return cx0, cx1, cy0, cy1
    sx0 = st[:, 0]; sx1 = st[:, 0] + st[:, 2]
    ov = np.clip(np.minimum(sx1, x1) - np.maximum(sx0, x0), 0, None) / np.maximum(1, st[:, 2])
    ins = (ov >= 0.30) & (cen[:, 1] >= y0) & (cen[:, 1] <= y1)
    if not ins.any():
        return cx0, cx1, cy0, cy1
    bx0 = int(sx0[ins].min()); bx1 = int(sx1[ins].max())
    cx0 = max(0, max(x0 - PADX - 60, min(cx0, bx0 - 3)))
    cx1 = min(x1 + PADX + 60, max(cx1, bx1 + 3))
    return cx0, cx1, cy0, cy1


def fit_box_cut(st, cen, x0, x1, y0, y1):
    """FORM STAGE 3 pilot S3T (12-23, F34): 0.9% of written boxes have their own number running past a side edge, and a
    column holding one fails 43% (vs 7.4%) - 8.4% of failing columns. S3F widened every box any stroke overlapped (also
    a neighbour's digit crossing in) and was neutral. Here a box changes ONLY when a handwriting stroke whose centre is
    inside the box (its column and its rows) extends past the crop; the crop is widened to hold those strokes whole
    (at most 60 px past each edge). Every other box is the template box exactly"""
    cx0, cx1, cy0, cy1 = max(0, x0 - PADX), x1 + PADX, y0 + INY, y1 - INY + 1
    if not len(cen):
        return cx0, cx1, cy0, cy1
    own = (cen[:, 0] >= x0) & (cen[:, 0] <= x1) & (cen[:, 1] >= y0) & (cen[:, 1] <= y1)
    if not own.any():
        return cx0, cx1, cy0, cy1
    sx0 = st[own, 0]; sx1 = st[own, 0] + st[own, 2]
    if not ((sx0 < cx0) | (sx1 > cx1)).any():
        return cx0, cx1, cy0, cy1
    nx0 = max(0, max(x0 - PADX - 60, min(cx0, int(sx0.min()) - 3)))
    nx1 = min(x1 + PADX + 60, max(cx1, int(sx1.max()) + 3))
    return nx0, nx1, cy0, cy1


OWN = 0       # 1 = STROKE OWNERSHIP (Joe 12-24, N18): every handwriting stroke belongs to ONE box


def hand_labels(w):
    """the panel's handwriting components WITH their label map (printed rules painted out, ink < 130, >= 12 px)"""
    hw = (drop_rules(w, 5) < 130).astype(np.uint8)
    _, lab, st, cen = cv2.connectedComponentsWithStats(hw, connectivity=8)
    keep = st[:, cv2.CC_STAT_AREA] >= 12
    keep[0] = False
    return lab, st, cen, keep


def own_strokes(L, y0, y1, own):
    """Joe 12-24: 'the same number in the same handwriting can be in back-to-back cells, or a piece of a number and the
    whole number in the next cell' - one stroke cut into two boxes. The row's strokes (centre inside the row band) are
    grouped into NUMBERS (a horizontal gap <= 0.3 row heights joins them) and each number goes to the ONE column
    holding its ink-weighted centre (the name column included, so a name's ink leaves the number boxes).
    -> {column index (-1 = name): [component labels]}"""
    lab, st, cen, keep = own
    h = max(1, y1 - y0)
    ids = [i for i in np.flatnonzero(keep) if y0 <= cen[i, 1] <= y1 and L[0] - 4 <= cen[i, 0] <= L[-1] + 4]
    ids.sort(key=lambda i: st[i, 0])
    groups, cur, right = [], [], None
    for i in ids:
        x0_, x1_ = st[i, 0], st[i, 0] + st[i, 2]
        if cur and x0_ - right <= max(4, 0.3 * h):
            cur.append(i); right = max(right, x1_)
        else:
            if cur:
                groups.append(cur)
            cur, right = [i], x1_
    if cur:
        groups.append(cur)
    out = {}
    for g in groups:
        a = st[g, cv2.CC_STAT_AREA].astype(float)
        cx = float((cen[g, 0] * a).sum() / a.sum())
        c = -1
        for j in range(len(L) - 2):
            if L[j + 1] <= cx < L[j + 2]:
                c = j
                break
        if cx >= L[-1]:
            c = len(L) - 3
        out.setdefault(c, []).extend(int(i) for i in g)
    return out


def edge_own(cut, own, x0, x1, y0, y1):
    """N19b (12-24, after --own 1 failed: 91.62 -> 86.74% on the test set): the template box, EXCEPT for handwriting
    strokes that cross one of its side edges (a number written over the column line, or a neighbour's stroke reaching
    in). Such a stroke belongs to the side holding most of its ink: if this box, the crop widens to hold it whole (at
    most 60 px); if the neighbour, its pixels are blanked here. Strokes wholly inside or outside are untouched - no
    grouping, no merging across a printed rule. -> (crop, inner ink)"""
    lab, st, cen, keep = own
    cx0, cx1, cy0, cy1 = max(0, x0 - PADX), x1 + PADX, y0 + INY, y1 - INY + 1
    ids = [i for i in np.flatnonzero(keep) if y0 - 4 <= cen[i, 1] <= y1 + 4]
    mine, theirs = [], []
    for i in ids:
        a, b = st[i, 0], st[i, 0] + st[i, 2]
        for edge in (x0, x1):
            if a < edge - 1 and b > edge + 1:            # the stroke crosses this edge
                inside = max(0, min(b, x1) - max(a, x0)); total = max(1, b - a)
                (mine if inside * 2 >= total else theirs).append(int(i))
                break
    if mine:
        cx0 = max(0, max(x0 - PADX - 60, min(cx0, int(st[mine, 0].min()) - 3)))
        cx1 = min(x1 + PADX + 60, max(cx1, int((st[mine, 0] + st[mine, 2]).max()) + 3))
    crop = cut[cy0:cy1, cx0:cx1].copy()
    inner = cut[y0 + 10:y1 - 8, x0 + 8:x1 - 8].copy()
    if theirs:
        crop[np.isin(lab[cy0:cy1, cx0:cx1], theirs)] = 255
        if inner.size:
            inner[np.isin(lab[y0 + 10:y1 - 8, x0 + 8:x1 - 8], theirs)] = 255
    return crop, (float((inner < 130).mean()) if inner.size else 0.0)


TKD_SEC, TKD_COL = "PASSING", 3      # the sack box: a printed diagonal corner to corner in every row (number column 3)


def tkd_lines(b, v, L):
    """per row of the TKD/YDS column: the printed diagonal on the panel as (x0, y at x0, x1, y at x1) - the longest
    falling Hough line inside the box (tkd_halves' rule), extended across the box; else corner to corner"""
    c = TKD_COL; x0, x1 = int(L[c + 1]), int(L[c + 2]); out = {}
    rows = [tuple(map(int, r)) for r in v["rows"]] + [tuple(map(int, v["total"]))]
    for ri, (y0, y1) in enumerate(rows):
        box = (b[y0:y1, x0:x1] > 0).astype(np.uint8) * 255
        if box.size == 0:
            continue
        H = cv2.HoughLinesP(box, 1, np.pi / 180, threshold=25, minLineLength=max(10, int(0.4 * (x1 - x0))), maxLineGap=12)
        best = None
        for a1, b1, a2, b2 in (H.reshape(-1, 4) if H is not None else []):
            if a2 != a1 and -0.8 < (b2 - b1) / (a2 - a1) < -0.12:
                ln = np.hypot(a2 - a1, b2 - b1)
                if best is None or ln > best[0]:
                    best = (ln, a1, b1, a2, b2)
        if best:
            _, a1, b1, a2, b2 = best; m = (b2 - b1) / (a2 - a1)
            out[ri] = (x0, y0 + b1 - m * a1, x1, y0 + b1 + m * (x1 - x0 - a1))
        else:
            out[ri] = (x0, float(y1), x1, float(y0))
    return out


def hand_ink(w, diagonals=()):
    """handwriting components after TABLE-LINE REMOVAL by morphology (close along the line, then open - scanned rules
    and dotted row lines are broken, so open-only removal leaves fragments that join or split the digits) and the sack
    boxes' printed diagonals painted out (Joe 12-25: 'where we know TKD is diagonals isn't that the exact type of thing
    we can solve for?') -> (labels, stats, centres, keep, vertical-rule mask)"""
    b = binar(w)
    hl = cv2.morphologyEx(cv2.morphologyEx(b, cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (9, 1))),
                          cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (61, 1)))
    # a tall straight handwritten 1 survives vrule_mask's 45 px opening and was painted out as a printed rule (Joe's
    # four-method cards 12-25: 'misses some 1s' on 9 of 50 cards): printed rules run through many rows, so only vertical
    # runs over 100 px (gaps <= 15 px bridged) are removed here; fragments left near an edge go by section_entries' filter
    vl = cv2.morphologyEx(cv2.morphologyEx(b, cv2.MORPH_CLOSE, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 15))),
                          cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 101)))
    lines = cv2.dilate(hl | vl, np.ones((3, 3), np.uint8))
    for d in diagonals:
        cv2.line(lines, (int(d[0]), int(round(d[1]))), (int(d[2]), int(round(d[3]))), 1, 7)
    ink = ((b > 0) & (lines == 0)).astype(np.uint8)
    _, lab, st, cen = cv2.connectedComponentsWithStats(ink, connectivity=8)
    keep = st[:, cv2.CC_STAT_AREA] >= 12
    keep[0] = False
    return lab, st, cen, keep, cv2.dilate(vl, np.ones((1, 5), np.uint8))


def section_entries(v, L, hi, tkd=None):
    """N27 DETECT, THEN ASSIGN (12-25, Joe: 'is cutting grids the right tool at all?'): per row (and TOTALS), the
    handwriting components centred in the row band are grouped into ENTRIES - a gap <= 0.35 row height joins strokes,
    a printed column rule or the sack diagonal breaks a group (a stroke straddling a rule stays one component, so a
    number written across a rule stays whole); printed leftovers (rule fragments, row-line fragments, long thin strokes)
    are skipped; each entry goes to the column holding its ink-weighted centre, the sack box's entries to the side of
    the diagonal they sit on (a = TKD above, b = YDS below); pieces of one entry in one box merge.
    -> {(row, col): [component labels]}"""
    lab, st, cen, keep, _ = hi
    rows = [tuple(map(float, r)) for r in v["rows"]] + [tuple(map(float, v["total"]))]
    cw = min(L[j + 1] - L[j] for j in range(1, len(L) - 1))

    def printed(i, h):
        x, y, ww, hh, a = st[i]
        if ww <= 7 and hh >= 0.85 * h and min(abs(x + ww / 2 - e) for e in L[1:]) <= 6:   # a "1" near a rule is shorter
            return True
        if hh <= 6 and ww >= 25:
            return True
        return bool(ww >= 0.6 * cw and a / max(1, ww * hh) < 0.2 and ww > 1.5 * hh)

    def side(i, ri):
        if tkd is None or ri not in tkd or not (L[TKD_COL + 1] <= cen[i, 0] < L[TKD_COL + 2]):
            return ""
        d = tkd[ri]; ly = d[1] + (d[3] - d[1]) * (cen[i, 0] - d[0]) / max(1.0, d[2] - d[0])
        return "a" if cen[i, 1] < ly else "b"

    out = {}
    for ri, (y0, y1) in enumerate(rows):
        h = max(1.0, y1 - y0); rk = "T" if ri == len(rows) - 1 else ri
        ids = [i for i in np.flatnonzero(keep) if y0 <= cen[i, 1] < y1 and L[1] - 6 <= cen[i, 0] <= L[-1] + 6 and not printed(i, h)]
        ids.sort(key=lambda i: st[i, 0])
        groups, cur, right = [], [], None
        for i in ids:
            x0_, x1_ = st[i, 0], st[i, 0] + st[i, 2]
            brk = cur and (any(right - 2 <= e <= x0_ + 2 for e in L[1:-1]) or side(i, ri) != side(cur[-1], ri))
            if cur and x0_ - right <= max(4, 0.35 * h) and not brk:
                cur.append(i); right = max(right, x1_)
            else:
                if cur:
                    groups.append(cur)
                cur, right = [i], x1_
        if cur:
            groups.append(cur)
        for g in groups:
            a = st[g, cv2.CC_STAT_AREA].astype(float)
            gx0 = int(st[g, 0].min()); gx1 = int((st[g, 0] + st[g, 2]).max())
            gy0 = int(st[g, 1].min()); gy1 = int((st[g, 1] + st[g, 3]).max())
            if a.sum() < 25 or (a.sum() < 60 and max(gx1 - gx0, gy1 - gy0) < 15):
                continue                                   # a speck (Joe: 'grabs a speck in an empty row'); a dash is wider
            if gy1 - gy0 < 0.3 * h and a.sum() < 120 and (gy1 >= y1 - 5 or gy0 <= y0 + 5):
                continue                                   # a smudge on the row ruling ('looks like the top of a row ruling')
            cx = float((cen[g, 0] * a).sum() / a.sum())
            c = next((j for j in range(len(L) - 2) if L[j + 1] <= cx < L[j + 2]), None)
            if c is not None:
                out.setdefault((rk, c), []).extend(int(i) for i in g)
    return out


def entry_crop(w, hi, mine, others, x0, x1, y0, y1):
    """the box as the reader expects it, holding its OWN entry whole and nobody else's: the cut box, widened (<= 60 px,
    <= 8 px up/down) to take every stroke of its entry; strokes of entries assigned to other boxes painted out; when
    widened past a printed rule, the rules inside are painted out and the box edges redrawn where the reader expects
    them (REDRAW's lesson: a rule left inside reads as a leading 1)"""
    lab, st, _, keep, vl = hi
    cx0, cx1, cy0, cy1 = max(0, x0 - PADX), x1 + PADX, y0 + INY, y1 - INY + 1
    if mine:
        bx0 = int(st[mine, 0].min()) - 4; bx1 = int((st[mine, 0] + st[mine, 2]).max()) + 4
        by0 = int(st[mine, 1].min()) - 2; by1 = int((st[mine, 1] + st[mine, 3]).max()) + 2
        cx0 = max(0, max(x0 - PADX - 60, min(cx0, bx0))); cx1 = min(w.shape[1], min(x1 + PADX + 60, max(cx1, bx1)))
        cy0 = max(0, max(y0 - 8, min(cy0, by0))); cy1 = min(w.shape[0], min(y1 + 8, max(cy1, by1)))
    crop = w[cy0:cy1, cx0:cx1].copy()
    sub = lab[cy0:cy1, cx0:cx1]
    if others:
        crop[np.isin(sub, others)] = 255
    if cx0 < x0 - PADX - 1 or cx1 > x1 + PADX + 1:
        crop[vl[cy0:cy1, cx0:cx1] > 0] = 255
        for xr in (0, crop.shape[1] - 1):
            crop[:, max(0, xr - 1):xr + 2] = 30
    inner = crop.copy()
    return crop, float((inner[6:-6, 8:-8] < 130).mean()) if inner[6:-6, 8:-8].size else 0.0

def number_cells(w, spec, cut=None, fit=None, own=None):
    """boxes placed on w (the rules snap to the panel as printed); cut from `cut` when given (the stage 2 pilot's
    rule-free panel) - the read and the box's ink both come from what is cut. REDRAW (12-22, S2D5 finding): the
    digit reader learned that the leftmost vertical stroke at a box edge is the printed rule - on rule-free boxes it
    dropped leading 1s ('144' -> '44', a lone '1' -> blank) with every digit intact; so the rule goes back exactly
    where the reader expects it (the box edge), while rules sitting INSIDE a misplaced box stay painted out."""
    redraw = REDRAW and cut is not None
    cut = w if cut is None else cut
    res = []
    ents = {}
    if OWN == 3:                  # N27: detect the handwritten entries once per panel, assign them per section
        Ls = {s: (snap_lines(w, v, SNAP) if SNAP else v["lines"]) for s, v in spec.items()}
        tk = tkd_lines(binar(w), spec[TKD_SEC], Ls[TKD_SEC]) if TKD_SEC in spec and spec[TKD_SEC].get("n", 0) > TKD_COL else {}
        hi = hand_ink(w, tk.values())
        for s, v in spec.items():
            if v.get("rows"):
                ents[s] = section_entries(v, [float(x) for x in Ls[s]], hi, tk if s == TKD_SEC else None)
    for s, v in spec.items():
        L = snap_lines(w, v, SNAP) if SNAP else v["lines"]
        for k, (y0, y1) in [(k, r) for k, r in enumerate(v["rows"])] + [("T", v["total"])]:
            owned = own_strokes(L, y0, y1, own) if (own is not None and OWN == 1) else None
            for c in range(v["n"]):
                x0, x1 = int(L[c + 1]), int(L[c + 2])
                if OWN == 3:
                    se = ents.get(s, {})
                    mine = se.get((k, c), [])
                    others = [i for kk, ids in se.items() if kk != (k, c) for i in ids]
                    crop, ink_ = entry_crop(cut, hi, mine, others, x0, x1, int(y0), int(y1))
                    res.append((s, k, c, norm_cell(crop), ink_))
                    continue
                if owned is not None:     # N18: the box holds its OWN numbers whole and nobody else's strokes
                    lab, st, _, keep = own
                    mine = owned.get(c, [])
                    cx0, cx1, cy0, cy1 = max(0, x0 - PADX), x1 + PADX, y0 + INY, y1 - INY + 1
                    if mine:
                        bx0 = int(st[mine, 0].min()) - 3; bx1 = int((st[mine, 0] + st[mine, 2]).max()) + 3
                        by0 = int(st[mine, 1].min()) - 1; by1 = int((st[mine, 1] + st[mine, 3]).max()) + 1
                        cx0 = max(0, max(x0 - PADX - 60, min(cx0, bx0))); cx1 = min(x1 + PADX + 60, max(cx1, bx1))
                        cy0 = max(0, max(y0 - 6, min(cy0, by0))); cy1 = min(y1 + 6, max(cy1, by1))
                    crop = cut[cy0:cy1, cx0:cx1].copy()
                    sub = lab[cy0:cy1, cx0:cx1]
                    crop[keep[sub] & ~np.isin(sub, mine)] = 255
                    inner = cut[y0 + 10:y1 - 8, x0 + 8:x1 - 8].copy()
                    isub = lab[y0 + 10:y1 - 8, x0 + 8:x1 - 8]
                    if inner.size:
                        inner[keep[isub] & ~np.isin(isub, mine)] = 255
                    res.append((s, k, c, norm_cell(crop), float((inner < 130).mean()) if inner.size else 0.0))
                    continue
                if own is not None and OWN == 2:   # N19b: only strokes CROSSING this box's side edges change anything
                    crop, inner_ink = edge_own(cut, own, x0, x1, y0, y1)
                    res.append((s, k, c, norm_cell(crop), inner_ink))
                    continue
                if fit is not None:
                    fx0, fx1, fy0, fy1 = (fit_box_cut if INKFIT == 2 else fit_box)(*fit, x0, x1, y0, y1)
                    crop = cut[fy0:fy1, fx0:fx1]
                else:
                    crop = cut[y0 + INY:y1 - INY + 1, max(0, x0 - PADX):x1 + PADX]
                if redraw:
                    crop = crop.copy(); o = max(0, x0 - PADX)
                    for xr in (x0 - o, x1 - o):
                        crop[:, max(0, xr - 1):xr + 2] = 30
                inner = cut[y0 + 10:y1 - 8, x0 + 8:x1 - 8]
                res.append((s, k, c, norm_cell(crop), float((inner < 130).mean()) if inner.size else 0.0))
    return res


ABMODE = 2      # the column fit the A/B cards draw as B (--abmode; 2 = joint lattice + headings)
ABCUT = 0       # 1 = A/B cut cards (12-25, Joe: 'Do I need to A/B test some different cuts?'): per section where the adopted
                # cutter (A) and the lattice column fit (B, --colfit) put some column edge >= 6 px apart, the section's
                # image + both edge sets + its rows are saved into ab/ - Joe judges which grid sits on the printed lines
ROWSTRIPS = 0   # 1 = save each row's full-width strip (name to last column) for a row reader that needs no box cut (N24)
ROWREAD = ""    # N24 (12-26): the row reader's model file - every row strip read whole; its per-box values -> pred 'row_p' (p unchanged)
ROW_W = 640     # the row reader's strip width (row_train / rowlabels.strip_img)


def row_strip_640(im, b):
    """the strip as the row reader trained on it: first to last column rule (+6 / +7 px), right-padded or squeezed to ROW_W"""
    x0 = max(0, int(b[1]) - 6); x1 = min(im.shape[1], int(b[-1]) + 7)
    s_ = im[:, x0:x1]
    if s_.shape[1] > ROW_W:
        s_ = cv2.resize(s_, (ROW_W, s_.shape[0]), interpolation=cv2.INTER_AREA)
    o_ = np.full((im.shape[0], ROW_W), 255, np.uint8); o_[:, :s_.shape[1]] = s_
    return o_
RH, RW = 48, 1024


def row_strips(w, spec):
    """N24 (12-25): every row (and TOTALS) as ONE strip, name column to the last column, height 48, aspect kept, padded to
    1024 - with the printed column rules' positions in strip pixels (for labelling column by column)"""
    res = []
    for s, v in spec.items():
        L = snap_lines(w, v, SNAP) if SNAP else v["lines"]
        for k, (y0, y1) in [(k, r) for k, r in enumerate(v["rows"])] + [("T", v["total"])]:
            x0, x1 = max(0, int(L[0]) - 2), int(L[-1]) + 4
            crop = w[max(0, int(y0) + 1):int(y1), x0:x1]
            if crop.size == 0:
                continue
            sc = RH / crop.shape[0]
            c = cv2.resize(crop, (min(RW, max(1, int(crop.shape[1] * sc))), RH), interpolation=cv2.INTER_AREA)
            out = np.full((RH, RW), 255, np.uint8); out[:, :c.shape[1]] = c
            res.append((s, str(k), out, [round((float(x) - x0) * sc, 1) for x in L]))
    return res


def name_cells(w, spec):
    res = []
    for s, v in spec.items():
        L = v["lines"]
        for k, (y0, y1) in enumerate(v["rows"]):
            crop = w[y0 + 3:y1 - 2, int(L[0]) + 4:int(L[1]) + 4]
            inner = w[y0 + 8:y1 - 6, int(L[0]) + 8:int(L[1]) - 4]
            res.append((s, k, norm_name(crop), float((inner < 130).mean()) if inner.size else 0.0))
    return res


# ---------------------------------------------------------------- models (crnn.py, train_names.py NCRNN)
VOC = "0123456789.-/"
NV = "ABCDEFGHIJKLMNOPQRSTUVWXYZ .'-,"
N2I = {c: i + 1 for i, c in enumerate(NV)}


def _blk(i, o, p):
    return [nn.Conv2d(i, o, 3, padding=1), nn.BatchNorm2d(o), nn.ReLU()] + ([nn.MaxPool2d(p)] if p else [])


class CRNN(nn.Module):
    def __init__(s):
        super().__init__()
        s.cnn = nn.Sequential(*_blk(1, 32, 2), *_blk(32, 64, 2), *_blk(64, 128, (2, 1)), *_blk(128, 128, (2, 1)), *_blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 96, bidirectional=True, batch_first=True)
        s.fc = nn.Linear(192, len(VOC) + 1)

    def forward(s, x):
        o, _ = s.rnn(s.cnn(x).squeeze(2).permute(0, 2, 1)); return s.fc(o)


class NCRNN(nn.Module):
    def __init__(s):
        super().__init__()
        s.cnn = nn.Sequential(*_blk(1, 32, 2), *_blk(32, 64, 2), *_blk(64, 128, (2, 1)), *_blk(128, 128, (2, 1)), *_blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 128, bidirectional=True, batch_first=True, num_layers=2)
        s.fc = nn.Linear(256, len(NV) + 1)

    def forward(s, x):
        o, _ = s.rnn(s.cnn(x).squeeze(2).permute(0, 2, 1)); return s.fc(o)


def to_tensor(imgs):
    return torch.from_numpy(1 - np.stack(imgs).astype(np.float32) / 255.)[:, None]


def decode(lp):
    out = []
    for seq in lp.argmax(-1).tolist():
        s, p = [], 0
        for k in seq:
            if k != p and k:
                s.append(VOC[k - 1])
            p = k
        out.append("".join(s))
    return out


def read(net, imgs, bs=512):
    P, C = [], []
    with torch.no_grad():
        for i in range(0, len(imgs), bs):
            lp = net(to_tensor(imgs[i:i + bs])).log_softmax(-1)
            P += decode(lp); C += lp.exp().max(-1).values.min(1).values.tolist()
    return P, C


TKDSPLIT = 0   # 1 = F44 (12-24): TKD/YDS boxes read by halves along their printed diagonal


SPLITROWS = 0   # 1 = MEASURE split rows (N22): non-sack boxes holding a hand-drawn diagonal read by halves into column 'sp'


def has_diagonal(im, min_len=70):
    """a long rising diagonal stroke in the box (Hough on its ink, slope as the sack box's printed diagonal) - a split row
    (N22, 12-24: 'CLARK / KAY', two players in one printed row, each box '2/1', '14/3' across a hand-drawn diagonal)"""
    ink = (im < 128).astype(np.uint8) * 255
    L = cv2.HoughLinesP(ink, 1, np.pi / 180, threshold=25, minLineLength=min_len, maxLineGap=12)
    for x1, y1, x2, y2 in (L.reshape(-1, 4) if L is not None else []):
        if x2 != x1 and -0.8 < (y2 - y1) / (x2 - x1) < -0.12:
            return True
    return False


def tkd_halves(im):
    """the TKD/YDS box's two halves: the printed diagonal (longest falling line, Hough; else corner to corner), each
    triangle kept alone (3 px off the line), cropped and normalised like any box -> [upper, lower] (None = no ink).
    Joe's 143 keyed TKD boxes: whole box 7.7% right, by halves 67.8% (tackled 80%, yards 74%)"""
    ink = (im < 128).astype(np.uint8) * 255
    L = cv2.HoughLinesP(ink, 1, np.pi / 180, threshold=25, minLineLength=60, maxLineGap=12)
    best = None
    for x1, y1, x2, y2 in (L.reshape(-1, 4) if L is not None else []):
        if x2 != x1 and -0.8 < (y2 - y1) / (x2 - x1) < -0.12:
            ln = np.hypot(x2 - x1, y2 - y1)
            if best is None or ln > best[0]:
                best = (ln, x1, y1, x2, y2)
    x1, y1, x2, y2 = best[1:] if best else (0, im.shape[0] - 1, im.shape[1] - 1, 0)
    h, w = im.shape
    yy, xx = np.mgrid[0:h, 0:w]
    line_y = y1 + (y2 - y1) / (x2 - x1) * (xx - x1)
    out = []
    for keep in (yy < line_y - 3, yy > line_y + 3):
        a = im.copy(); a[~keep] = 255
        ys, xs = np.nonzero(a < 128)
        out.append(norm_cell(a[max(0, ys.min() - 3):ys.max() + 4, max(0, xs.min() - 6):xs.max() + 7]) if len(ys) else None)
    return out


def fold_of(partition: str, game: str) -> int:
    return int(hashlib.sha256(f"{partition}|{game}".encode()).hexdigest(), 16) % 5


SUFFIX = {"JR", "SR", "II", "III", "IV", "V"}


def forms(player: str) -> list[str]:
    """Written forms of a roster name (names_match.forms: team-defense rows never; typed 'B. Griese' forms included)."""
    toks = [t for t in re.findall(r"[A-Za-z'.-]+", str(player).upper()) if t.strip(".") not in SUFFIX]
    if not toks or toks[-1] == "DST":
        return []
    last = toks[-1].replace(".", ""); out = {last}
    if len(toks) > 1:
        i = toks[0][0]; first = toks[0].replace(".", "")
        out |= {f"{i} {last}", f"{i}. {last}", f"{i}.{last}", f"{first} {last}"}
    return [s for s in out if s and all(c in NV for c in s)]


def ctc_scores(lp, cands):
    if not cands:
        return np.array([])
    T = lp.shape[0]
    tg = [torch.tensor([N2I[c] for c in s]) for s in cands]
    l = F.ctc_loss(lp[:, None, :].expand(T, len(cands), lp.shape[1]), torch.cat(tg), torch.full((len(cands),), T, dtype=torch.long),
                   torch.tensor([len(t) for t in tg]), reduction="none", zero_infinity=False)
    return torch.where(torch.isfinite(l), -l, torch.full_like(l, -1e4)).numpy()


NAME_INK = 0.004
FAINT = 90          # a page whose darkest ink is lighter than this is measured at its own level


def own_level(crops) -> tuple:
    """(share of each crop's inner pixels that are ink, darkest ink, paper) - the cut is halfway between the page's darkest ink and its
    paper. A fixed cut (grey 130) calls every box of a faint scan empty: 768 FIS pages had no name read at all (12-27)."""
    q = np.stack(crops); h, w = q.shape[1:3]; y, x = max(2, h // 8), max(2, w // 24); q = q[:, y:h - y - 2, x:w - x]
    paper, dark = float(np.median(q)), float(np.percentile(q, .5))
    return (q < dark + .5 * (paper - dark)).mean((1, 2)), dark, paper


def full_contrast(crop, dark, paper):
    """a faint page's crop with its ink at black and its paper at white (992 name rows: 95.0 -> 96.0% top-1)"""
    return np.clip((crop.astype(np.float32) - dark) * 255 / max(paper - dark, 1), 0, 255).astype(np.uint8)


def score_crops(a, names: dict, out: Path) -> int:
    """--crops 1: the shard holds NAME CROPS (<key>.npz: imgs 48 x 192 of the inked rows; pages.json: game + rows), the models tar
    rosters.json with every game's candidates and their tier (0 = the game's list, 1 = the team's season)."""
    R = json.load(open(Path(a.models) / "rosters.json"))["games"]; t0 = time.time(); n = 0; cols = ["occ16", "page", "side", "sec",
         "row", "ink", "boxscore_id", "nfl_team", "NFL_player_id", "player", "ll", "form", "tier"]
    recs = {t: [] for t in names}
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json")); keys = sorted(meta)[: a.limit or None]
        for q, key in enumerate(keys, 1):
            m = meta[key]; X = np.load(io.BytesIO(tf.extractfile(f"{key}.npz").read()))["imgs"]
            cand = [(t, i, pl, k, f) for t, rs in (R.get(m["game"]) or {}).items() for i, pl, k in rs for f in forms(pl)]
            if not cand:
                continue
            # first pass: one form a player (the surname, the shortest); second: every form of the 15 best of each team
            short = {}
            for ci, c in enumerate(cand):
                if (c[0], c[1]) not in short or len(c[4]) < len(cand[short[(c[0], c[1])]][4]):
                    short[(c[0], c[1])] = ci
            s_ix = list(short.values()); s_f = [cand[ci][4] for ci in s_ix]
            by_pl = {}
            for ci, c in enumerate(cand):
                by_pl.setdefault((c[0], c[1]), []).append(ci)
            for tag, net in names.items():
                with torch.no_grad():
                    LP = net(to_tensor(list(X))).log_softmax(-1)
                for j, (side, sec, row, ink) in enumerate(m["rows"]):
                    best, first = {}, {}
                    for ci, v in zip(s_ix, ctc_scores(LP[j], s_f)):
                        first.setdefault(cand[ci][0], []).append((float(v), ci))
                    ix = [x for vs in first.values() for _, ci in sorted(vs, reverse=True)[:15] for x in by_pl[(cand[ci][0], cand[ci][1])]]
                    for (t, i, pl, k, f), v in zip([cand[x] for x in ix], ctc_scores(LP[j], [cand[x][4] for x in ix])):
                        if (t, i) not in best or v > best[(t, i)][0]:
                            best[(t, i)] = (float(v), pl, f, k)
                    # the 12 best of each team decide every margin; the rest only cost space
                    for t in {c[0] for c in best}:
                        for (tt, i), (v, pl, f, k) in sorted(((c, b) for c, b in best.items() if c[0] == t), key=lambda z: -z[1][0])[:12]:
                            recs[tag].append((key[:16], int(key[17:]), side, sec, row, ink, m["game"], t, i, pl, v, f, k))
            n += 1
            if q % 50 == 0 or q == len(keys):
                print(q, len(keys), f"{time.time() - t0:.0f}s", flush=True)
    for tag, r in recs.items():
        pd.DataFrame(r, columns=cols).to_parquet(out / f"crop_names_{tag}.parquet", index=False)
    json.dump(dict(pages=n, sec=round(time.time() - t0)), open(out / "report.json", "w"))
    return 0


def main() -> int:
    global SNAP, SNAP_ROWS, DROPOUT, REDRAW, SLANT, CLEAN, INKFIT, PADX, SECTIONS_FIT, D_MARGIN, PANELFIX, ANCHOR_FIT, TKDSPLIT, OWN, SPLITROWS, ROWSTRIPS, COLFIT, ABCUT, ABMODE, ROWREAD, SISTER   # declared before any use in this function (12-22: a default= read before it was a SyntaxError)
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--models", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4); ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--snap", type=int, default=SNAP, help="snap column edges to printed rules within +-N px (0 = the template's fixed edges)")
    ap.add_argument("--snap-rows", type=int, default=SNAP_ROWS, help="move each section's rows to the printed rules within +-N px (0 = the template's rows)")
    ap.add_argument("--dropout", type=int, default=DROPOUT, help="N > 0 = paint the panel's printed rules out before cutting the number boxes (rule breaks up to N px bridged)")
    ap.add_argument("--tkdsplit", type=int, default=TKDSPLIT, help="1 = TKD/YDS boxes read by halves along the printed diagonal -> 'a/b'")
    ap.add_argument("--anchorfit", type=float, default=ANCHOR_FIT, help="a panel fitting below this is registered from its TOTALS words + column rules (0 = off)")
    ap.add_argument("--panelfix", type=int, default=PANELFIX, help="1 = retry a page with no usable panels: border out, deskew, 180 degrees")
    ap.add_argument("--dmargin", type=float, default=D_MARGIN, help="edition d only when it fits this much better than a / b / c")
    ap.add_argument("--sections", type=float, default=SECTIONS_FIT, help="place sections by their TOTALS words + rules on panels fitting below this cc (0 = off)")
    ap.add_argument("--inkfit", type=int, default=INKFIT, help="1 = widen a number box to hold whole every stroke overlapping it; 2 = only a box whose own number runs past its edge (S3T)")
    ap.add_argument("--colfit", type=int, default=COLFIT, help="column fit (N26): 1 = the printed rules matched in order to the template's edges; 2 = joint lattice + printed headings")
    ap.add_argument("--abmode", type=int, default=ABMODE, help="the column fit drawn as B on the A/B cards (1 rule lattice, 2 joint)")
    ap.add_argument("--abcut", type=int, default=ABCUT, help="1 = save A/B cut cards (adopted cutter vs lattice column fit) into ab/")
    ap.add_argument("--rowstrips", type=int, default=ROWSTRIPS, help="1 = save every row's full-width strip into rows/ (N24 row reader)")
    ap.add_argument("--rowread", default=ROWREAD, help="N24: row reader model (models/row_crnn.pt) - each row strip read whole into pred row_p")
    ap.add_argument("--splitrows", type=int, default=SPLITROWS, help="1 = measure split rows: non-sack boxes with a hand-drawn diagonal read by halves into column sp (N22)")
    ap.add_argument("--own", type=int, default=OWN, help="1 = stroke ownership: each handwriting stroke goes to ONE box, cut whole, others blanked (N18, not adopted); 2 = only strokes crossing a box edge: whole to the side holding most of them, blanked on the other (N19b); 3 = detect, then assign: handwritten entries found after morphological line removal, each read whole in the box it is assigned to (N27)")
    ap.add_argument("--padx", type=int, default=PADX, help="px a number box reaches past its column rules (stage 3 pilot S3P)")
    ap.add_argument("--clean", type=int, default=CLEAN, help="1 = printed rules out of every number box (crop_clean.py) before the read")
    ap.add_argument("--slant", type=int, default=SLANT, help="px of slant a painted-out rule may have (with --dropout)")
    ap.add_argument("--redraw", type=int, default=REDRAW, help="1 (with --dropout) = a clean rule drawn back at each box edge")
    ap.add_argument("--sister", type=float, default=SISTER, help="a panel fitting below this cc is placed from the page's other, good panel (0 = off)")
    ap.add_argument("--crops", type=int, default=0, help="1 = the shard holds name crops, not pages: score them (score_crops)")
    ap.add_argument("--namesonly", type=int, default=0, help="1 = cut and score the NAME cells only (a new name reader over pages whose "
                    "numbers stand): same panel registration, no number box is read; models/fold may be absent")
    ap.add_argument("--pilot", default="", help="a pilot read: out/pilot.txt names it; the fold keeps it apart from production")
    a = ap.parse_args()
    SNAP, SNAP_ROWS, DROPOUT, REDRAW, SLANT, CLEAN, INKFIT, PADX, SECTIONS_FIT, D_MARGIN, PANELFIX, ANCHOR_FIT, TKDSPLIT = a.snap, a.snap_rows, a.dropout, a.redraw, a.slant, a.clean, a.inkfit, a.padx, a.sections, a.dmargin, a.panelfix, a.anchorfit, a.tkdsplit
    OWN = a.own; SISTER = a.sister
    SPLITROWS = a.splitrows
    ROWSTRIPS = a.rowstrips
    ROWREAD = a.rowread
    rnet = None
    if ROWREAD:
        import row_train as RT
        rnet = RT.RowCRNN(); rnet.load_state_dict(torch.load(ROWREAD, map_location="cpu")); rnet.eval()
    ABCUT = a.abcut; ABMODE = a.abmode
    COLFIT = a.colfit
    torch.set_num_threads(a.threads)
    md, out = Path(a.models), Path(a.out)
    for d in ("pred", "cells", "fold_reads", "names", "name_scores"):
        (out / d).mkdir(parents=True, exist_ok=True)
    if a.pilot:
        (out / "pilot.txt").write_text(a.pilot)
    if a.crops:
        nets = {}
        for p in sorted((md / "names").glob("*.pt")):
            n = NCRNN(); n.load_state_dict(torch.load(p, map_location="cpu")); n.eval(); nets[p.stem] = n
        return score_crops(a, nets, out)
    form = Form(md)
    main_net = CRNN(); main_net.load_state_dict(torch.load(md / "crnn_ed0.pt", map_location="cpu")); main_net.eval()
    avg_net = None                    # 12-24: AVG columns keep the reader that reads decimals (Joe's exam: production
    if (md / "crnn_avg.pt").exists():  # reader AVG 71%, GF1 21%, GF2A 46% - AVG has no printed total to teach it)
        avg_net = CRNN(); avg_net.load_state_dict(torch.load(md / "crnn_avg.pt", map_location="cpu")); avg_net.eval()
    team_nets = {}                    # 12-24 (F39): one reader per home team - the crew that wrote the page
    for tp in sorted((md / "team").glob("*.pt")):
        n_ = CRNN(); n_.load_state_dict(torch.load(tp, map_location="cpu")); n_.eval(); team_nets[tp.stem] = n_
    folds = {}
    for p in sorted((md / "fold").glob("*.pt")):
        n = CRNN(); n.load_state_dict(torch.load(p, map_location="cpu")); n.eval(); folds[p.stem] = n
    assert a.namesonly or len(folds) == 10, sorted(folds)
    names = {}
    for p in sorted((md / "names").glob("*.pt")):
        n = NCRNN(); n.load_state_dict(torch.load(p, map_location="cpu")); n.eval(); names[p.stem] = n
    for t in names:
        (out / "name_scores" / t).mkdir(exist_ok=True)
    tally, t0 = {}, time.time()
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        keys = sorted(meta)[: a.limit or None]
        for n_, key in enumerate(keys, 1):
            m = meta[key]
            occ16, page = key[:16], int(key[17:])
            try:
                g = render(tf.extractfile(f"{key}.pdf").read(), int(m.get("rot") or 0))
                rows, imgs, nrows, nimgs = [], [], [], []
                abrows = []
                srows, simgs = [], []
                wp = form.warped_panels(g)
                if PANELFIX and (not wp or max(cc for _, cc, _ in wp) < CC_SKIP):
                    wp = retry_panels(form, g, wp)
                if wp and max(cc for _, cc, _ in wp) < CC_SKIP:
                    pd.DataFrame([dict(occ16=occ16, page=page, side="", cc=float(max(cc for _, cc, _ in wp)), sec="LOWCC", row="", col=-1,
                                       ink=0.0, p="", pconf=0.0)]).to_parquet(out / "pred" / f"{key}.parquet")
                    tally["lowcc"] = tally.get("lowcc", 0) + 1
                    continue
                for side, cc, w in wp:
                    ed, sc = form.edition(linemask(w)); spec = form.specs[ed]
                    placed = (place_sections(w, form, lambda e: {s_: snap_rows(w, v_, SNAP_ROWS) if SNAP_ROWS else v_
                                                                 for s_, v_ in form.specs[e].items()}, ed)
                              if SECTIONS_FIT and cc < SECTIONS_FIT else None)
                    if placed:           # stage 1 pilot S1T: sections placed on the page's TOTALS + rules
                        ed, spec = placed
                    elif SNAP_ROWS:      # the row pilot moves numbers AND names together (one row identity)
                        spec = {s_: snap_rows(w, v_, SNAP_ROWS) for s_, v_ in spec.items()}
                    if ABCUT:
                        vm_ = vrule_mask(w)
                        for s_, v_ in spec.items():
                            if "lines" not in v_ or "rows" not in v_ or not v_["rows"]:
                                continue
                            LA = snap_lines(w, v_, SNAP) if SNAP else list(v_["lines"])
                            fv = colfit_section(form, ed, w, s_, v_, vm_, ABMODE)
                            LB = snap_lines(w, fv, SNAP) if SNAP else list(fv["lines"])
                            if len(LA) != len(LB) or max(abs(a_ - b_) for a_, b_ in zip(LA, LB)) < 6:
                                continue
                            ys_ = [y for r_ in v_["rows"] for y in r_] + list(v_["total"])
                            y0_, y1_ = max(0, int(min(ys_)) - 40), min(w.shape[0], int(max(ys_)) + 8)
                            ok_, jpg_ = cv2.imencode(".jpg", w[y0_:y1_], [cv2.IMWRITE_JPEG_QUALITY, 80])
                            abrows.append(dict(side=side, sec=s_, cc=float(cc), edition=ed, y0=y0_, LA=json.dumps([float(x) for x in LA]),
                                               LB=json.dumps([float(x) for x in LB]),
                                               rows=json.dumps([list(map(int, r_)) for r_ in v_["rows"]] + [list(map(int, v_["total"]))]),
                                               jpg=jpg_.tobytes()))
                    if COLFIT:               # N26: the column pattern fitted to the printed rules (numbers, names, strips)
                        vm_ = vrule_mask(w)
                        spec = {s_: colfit_section(form, ed, w, s_, v_, vm_, COLFIT) for s_, v_ in spec.items()}
                    for s, k, c, img, ink in () if a.namesonly else number_cells(w, spec, drop_rules(w, DROPOUT) if DROPOUT else None,
                                                          hand_components(w) if INKFIT else None,
                                                          hand_labels(w) if OWN else None):
                        if CLEAN:              # the box as the --clean reader trained on it; its ink from the clean box
                            img = crop_clean.clean(img); ink = crop_clean.inner_ink(img)
                        rows.append(dict(occ16=occ16, page=page, side=side, cc=cc, edition=ed,
                                         ed_margin=abs(sc["a"] - sc["b"]) if "a" in sc and "b" in sc else 1.0,
                                         sec=s, row=str(k), col=c, ink=ink)); imgs.append(img)
                    if ROWSTRIPS or rnet is not None:
                        for s_, k_, im_, b_ in row_strips(w, spec):
                            srows.append(dict(side=side, sec=s_, row=k_, cc=cc, edition=ed, bounds=json.dumps(b_))); simgs.append(im_)
                    for s, k, img, ink in name_cells(w, spec):
                        nrows.append(dict(occ16=occ16, page=page, side=side, cc=cc, edition=ed, sec=s, row=str(k), ink=ink)); nimgs.append(img)
                if not (nrows if a.namesonly else rows):
                    pd.DataFrame([dict(occ16=occ16, page=page, side="", cc=-9.0, sec="NOPANELS", row="", col=-1, ink=0.0, p="", pconf=0.0)]).to_parquet(out / "pred" / f"{key}.parquet")
                    tally["nopanels"] = tally.get("nopanels", 0) + 1
                    continue
                if not a.namesonly:
                    bid = str(m.get("game") or "")
                    net_ = team_nets.get(bid[9:12], main_net) if len(bid) >= 12 else main_net
                    d = pd.DataFrame(rows); d["p"], d["pconf"] = read(net_, imgs)
                    if SPLITROWS:                 # N22 measurement: a split row's boxes read by halves into 'sp' (p unchanged)
                        d["sp"] = ""
                        for i_ in range(len(d)):
                            if (d.at[i_, "sec"] == "PASSING" and d.at[i_, "col"] == 3) or not has_diagonal(imgs[i_]):
                                continue
                            hs_ = tkd_halves(imgs[i_])
                            if hs_[0] is None or hs_[1] is None:
                                continue
                            (ta, tb), _ = read(net_, hs_)
                            if re.fullmatch(r"-?\d+(\.\d)?", ta or "") and re.fullmatch(r"-?\d+(\.\d)?", tb or ""):
                                d.at[i_, "sp"] = f"{ta}/{tb}"
                    if TKDSPLIT:                  # F44: TKD/YDS by halves -> 'a/b' (only when both halves read a number)
                        for i_ in np.flatnonzero(((d.sec == "PASSING") & (d.col == 3)).values):
                            hs_ = tkd_halves(imgs[i_])
                            if hs_[0] is None or hs_[1] is None:
                                continue
                            (ta, tb), (ca, cb) = read(net_, hs_)
                            if re.fullmatch(r"\d+", ta or "") and re.fullmatch(r"-?\d+", tb or ""):
                                d.at[i_, "p"] = f"{ta}/{tb}"; d.at[i_, "pconf"] = min(ca, cb)
                    if avg_net is not None:
                        av = np.flatnonzero(((d.sec == "RUSHING") | (d.sec == "PUNTING")).values & (d.col == 2).values)
                        if len(av):
                            pa_, ca_ = read(avg_net, [imgs[i] for i in av])
                            d.loc[av, "p"] = pa_; d.loc[av, "pconf"] = ca_
                    if rnet is not None:            # N24: each row strip read whole; a read with one value per column -> row_p
                        d["row_p"] = None
                        if simgs:
                            bl_ = [json.loads(r_["bounds"]) for r_ in srows]
                            xs_ = [row_strip_640(im_, b_) for im_, b_ in zip(simgs, bl_)]
                            rd_ = []
                            with torch.no_grad():
                                for j_ in range(0, len(xs_), 128):
                                    rd_ += RT.decode(rnet(RT.to_tensor(xs_[j_:j_ + 128])).log_softmax(-1))
                            ix_of = {(sd_, sc_, str(rw_), int(cl_)): i_ for i_, (sd_, sc_, rw_, cl_) in enumerate(zip(d.side, d.sec, d.row, d.col))}
                            for r_, x_ in zip(srows, rd_):
                                cs_ = RT.cells_of(x_)
                                idx_ = [ix_of.get((r_["side"], r_["sec"], str(r_["row"]), c_)) for c_ in range(len(cs_ or []))]
                                ncol_ = int(d.col[(d.side == r_["side"]) & (d.sec == r_["sec"])].max() + 1) if cs_ else 0
                                if cs_ is None or len(cs_) != ncol_ or any(i_ is None for i_ in idx_):
                                    tally["row_unaligned"] = tally.get("row_unaligned", 0) + 1; continue
                                tally["row_aligned"] = tally.get("row_aligned", 0) + 1
                                for i_, v_ in zip(idx_, cs_):
                                    d.at[i_, "row_p"] = v_
                    d.to_parquet(out / "pred" / f"{key}.parquet")
                    np.savez_compressed(out / "cells" / f"{key}.npz", imgs=np.stack(imgs))
                    if ABCUT and abrows:
                        (out / "ab").mkdir(exist_ok=True)
                        pd.DataFrame(abrows).to_parquet(out / "ab" / f"{key}.parquet", index=False)
                    if ROWSTRIPS and simgs:
                        (out / "rows").mkdir(exist_ok=True)
                        pd.DataFrame(srows).to_parquet(out / "rows" / f"{key}.parquet", index=False)
                        np.savez_compressed(out / "rows" / f"{key}.npz", imgs=np.stack(simgs))
                    game = m.get("game") or f"page:{key}"
                    ma, mb = f"a{fold_of('a', game)}", f"b{fold_of('b', game)}"
                    pa, _ = read(folds[ma], imgs); pb, _ = read(folds[mb], imgs)
                    pd.DataFrame({"idx": np.arange(len(imgs)), "pa": pa, "pb": pb, "model_a": ma, "model_b": mb}).to_parquet(out / "fold_reads" / f"{key}.parquet", index=False)
                share, dark, paper = own_level(nimgs); faint = dark >= FAINT
                if faint:
                    for r, v in zip(nrows, share):
                        r["ink"] = float(v)
                nd = pd.DataFrame(nrows)
                nd.to_parquet(out / "names" / f"{key}.parquet")
                np.savez_compressed(out / "names" / f"{key}.npz", imgs=np.stack(nimgs))
                ros = m.get("rosters") or {}
                cand = {t: [(nid, pl, f) for nid, pl in rs for f in forms(pl)] for t, rs in ros.items()}
                inked = [i for i, r in enumerate(nrows) if r["ink"] >= NAME_INK]
                if inked and cand:
                    X = [cv2.resize(nimgs[i], (192, 48), interpolation=cv2.INTER_AREA) for i in inked]
                    if faint:
                        X = [full_contrast(x, dark, paper) for x in X]
                    for tag, net in names.items():
                        with torch.no_grad():
                            LP = torch.cat([net(to_tensor(X[i:i + 256])).log_softmax(-1) for i in range(0, len(X), 256)])
                        recs = []
                        for j, i in enumerate(inked):
                            r = nrows[i]
                            for team, cs in cand.items():
                                if not cs:
                                    continue
                                s = ctc_scores(LP[j], [c[2] for c in cs]); best = {}
                                for (nid, pl, f), v in zip(cs, s):
                                    if nid not in best or v > best[nid][0]:
                                        best[nid] = (float(v), pl, f)
                                for nid, (v, pl, f) in best.items():
                                    recs.append((occ16, page, r["side"], r["sec"], r["row"], r["ink"], m.get("game"), team, nid, pl, v, f))
                        pd.DataFrame(recs, columns=["occ16", "page", "side", "sec", "row", "ink", "boxscore_id", "nfl_team",
                                                    "NFL_player_id", "player", "ll", "form"]).to_parquet(out / "name_scores" / tag / f"{key}.parquet", index=False)
                tally["ok"] = tally.get("ok", 0) + 1
            except Exception as e:  # one bad page never sinks the shard; the private side sees it as missing
                tally["error"] = tally.get("error", 0) + 1
                print("ERROR", key, repr(e)[:200], flush=True)
            if n_ % 10 == 0 or n_ == len(keys):
                print(n_, len(keys), tally, f"{time.time() - t0:.0f}s", flush=True)
    json.dump(dict(tally=tally, pages=len(keys), sec=round(time.time() - t0)), open(out / "report.json", "w"), indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
