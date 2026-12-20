"""AAFC 1947-49 'Complete Summary of Game Statistics' PLAYER TABLE read by TEMPLATE REGISTRATION (form processing, the
fleet's FIS label worker from f9; fleet copy scripts/pfra/aafc_form.py is verbatim). Prototype form_template/aafc_read.py
(12-20, 25 held-out pages). One printed table per page = one team; values handwritten into a fixed printed box map.

  register  SIFT features of the printed table (the reference page's crop, <tpl>/table.png) matched to the page (ratio
            0.75), RANSAC affine (>= MIN_INLIERS inliers): the page warped into the template frame at Z x
  dropout   the consensus blank's ink (<tpl>/blank_table.png: 40 registered copies, the printed form) dilated and set to
            paper - the handwriting is left
  rows      projection-profile lattice (pitch 0.85-1.15 x and phase searched) over an EXTENDED range (3 bands above the
            first printed line to the table's foot); TEAM TOTALS = the band holding the printed 'TOTAL' label (page words
            mapped into the frame), else the band where the most columns equal the sum of every band above it
  cells     the fixed box map read by the team digit CRNN under the FIS cell rules (fis_labels.read_cells); a dash
            spanning most of its box is a rule fragment, never a written dash (a blank, not a 0)
  sections  the table's FIS-statistic columns emitted AS FIS sections (RUSHING ATT / YDS ...: the printed headings below)
            so the FIS checks (player rows = TEAM TOTALS), identity (name column vs both rosters) and landing apply
            unchanged; panel 'V' (one table: names_from_scores gives it the team its names score higher on); layout
            'aafc'; heads '' (the column identity is the registered box map, not words read over it)
Printed headings (reference page, 12-20): RUSHING Times Carried | Yards Gain | Yards Loss | Net Gain; FORWARD PASSING No.
Att. | No. Comp. | Had Inter. | Net Gain | Scoring Passes; TOTAL OFFENSE Total Plays | Net Gain; RECEIVING No. Caught |
Yards Gain | Scoring Passes; INT. RETURNS No. Inter. | Yards Return; PUNTING Times Kicked | Yards Kicked | Had Blocked;
PUNT RETURNS Number Returns | Yards Return; K.O. RETURNS Number Returns | Yards Return; Touchdowns. Every emitted column
is a count or a total (no average: a one-player column proves only its own total).
"""
from __future__ import annotations

from pathlib import Path

import cv2
import numpy as np
import pandas as pd

SEASONS = (1946, 1949)          # 1947-49 one table a page; 1946 mostly two (f10, the same column map); the AFL 1960-66 copy differs
MIN_INLIERS = 40
Z = 2                           # read at 2x the registration frame
FW = 1400                       # registration page width
DIL = 5
CODES = ["ATT", "GAIN", "LOSS", "NET", "P_ATT", "P_COMP", "P_INT", "P_NET", "P_TD", "TO_PLAYS", "TO_NET", "REC", "REC_YDS",
         "REC_TD", "INT", "INT_YDS", "PUNTS", "PUNT_YDS", "PUNT_BLK", "PR", "PR_YDS", "KR", "KR_YDS", "TD"]
VX = [199, 249, 298, 343, 390, 442, 486, 522, 564, 602, 650, 705, 759, 803, 845, 888, 934, 978, 1028, 1072, 1114, 1158,
      1202, 1252, 1295]
COLS = [(VX[i] + (6 if VX[i] in (1114, 1202) else 0), VX[i + 1]) for i in range(24)]
COLS[10] = (656, 705)           # Total Offense Net Gain starts after the double rule
TOP, PITCH = 95, (641 - 95) / 18
NAME = (70, 199)                # the PLAYER column (left of it: the 'AFSB CODE (Dont Use)' column)
HEADER = 130                    # template rows of the header band (headings + the first rows): f10 registration
GROUP_FIRST = [199, 390, 602, 705, 845, 934, 1072, 1158, 1252]   # each group's first box: its printed row letter
MIN_TOTALS_BAND = 10            # an arithmetic TEAM TOTALS above this band is a coincidence
TWO_TABLE_GAP = 0.8             # second table's top within this share of a one-table sheet's table height
# FIS section -> [(AAFC column, FIS code)]: the FIS landing's header map names the stat (fis_labels_land.HDR)
FIS = [("RUSHING", [("ATT", "ATT"), ("NET", "YDS")]),
       ("PASSING", [("P_ATT", "ATT"), ("P_COMP", "COMP"), ("P_INT", "INT"), ("P_NET", "YDS"), ("P_TD", "TD")]),
       ("PASS RECEIVING", [("REC", "NO"), ("REC_YDS", "YDS"), ("REC_TD", "TD")]),
       ("INTERCEPTIONS", [("INT", "NO"), ("INT_YDS", "YDS")]),
       ("PUNTING", [("PUNTS", "NO"), ("PUNT_YDS", "YDS")]),
       ("PUNT RETURNS", [("PR", "NO"), ("PR_YDS", "YDS")]),
       ("KICKOFF RETURNS", [("KR", "NO"), ("KR_YDS", "YDS")])]


def season_of(m: dict):
    """the bundle's season for a page (pages.json 'season'), else the boxscore id's year"""
    s = m.get("season")
    if s:
        return int(s)
    g = str(m.get("game") or "")
    return int(g[:4]) if g[:4].isdigit() else None


class Template:
    """the 1947-49 printing: table.png (the reference page's printed table) + blank_table.png (the consensus blank)"""

    def __init__(self, d):
        d = Path(d)
        self.T = cv2.imread(str(d / "table.png"), 0)
        blank = cv2.imread(str(d / "blank_table.png"), 0)
        if self.T is None or blank is None:
            raise FileNotFoundError(f"AAFC template assets missing in {d}")
        self.FH = int(self.T.shape[0] * Z * 1.3)       # frame 30% taller than the 18-row template: 19-20-row printings
        form = cv2.resize((blank < 200).astype(np.uint8), (self.T.shape[1] * Z, self.T.shape[0] * Z),
                          interpolation=cv2.INTER_NEAREST)
        form = np.vstack([form, np.zeros((self.FH - form.shape[0], form.shape[1]), np.uint8)])
        self.form = cv2.dilate(form, np.ones((DIL, DIL), np.uint8)).astype(bool)
        self.sift = cv2.SIFT_create(nfeatures=8000)
        self.kt, self.dt = self.sift.detectAndCompute(self.T, None)
        # f10: the HEADER BAND (headings + the first rows) - the same on the two-table printing, whose ~14-row tables
        # do not fit the 18-row table; its dropout keeps only what sits at the same place on both printings: the
        # header, the column rules and the printed row-letter strips (A..H, S at the left of each group's first box)
        self.kh, self.dh = self.sift.detectAndCompute(self.T[:HEADER], None)
        ink = (blank < 200).astype(np.uint8)
        vert = cv2.morphologyEx(ink, cv2.MORPH_OPEN, np.ones((60, 1), np.uint8)).any(0)
        letters = np.zeros(ink.shape[1], bool)
        body = ink[TOP + 4:int(TOP + 18 * PITCH) - 4]
        for x0 in GROUP_FIRST:
            cols = body[:, x0 + 2:x0 + 24].sum(0) >= 4          # a letter's ink repeats on (nearly) every row
            if cols.any():
                xs = np.where(cols)[0] + x0 + 2
                letters[xs.min():xs.max() + 1] = True
        colmask = np.repeat(np.repeat(vert | letters, Z)[None, :], self.FH, 0)
        head = np.zeros((self.FH, self.T.shape[1] * Z), np.uint8)
        head[:TOP * Z] = cv2.resize(ink[:TOP], (self.T.shape[1] * Z, TOP * Z), interpolation=cv2.INTER_NEAREST)
        self.form_v = cv2.dilate((colmask | head.astype(bool)).astype(np.uint8), np.ones((DIL, DIL), np.uint8)).astype(bool)


def register_tables(G, tpl: Template, k=2):
    """f10: every instance of the printed table by its HEADER BAND (two-nearest matches, RANSAC, its inliers removed,
    again) -> [(M frame(Z x) -> page, inliers, top y on the 1400-wide page, scale)] top to bottom; instances at least half a
    table apart, >= MIN_INLIERS, scale 0.8-1.25"""
    s = G.shape[1] / FW
    g = cv2.resize(G, (FW, int(round(G.shape[0] / s))), interpolation=cv2.INTER_AREA)
    kp, dp = tpl.sift.detectAndCompute(g, None)
    if dp is None or tpl.dh is None:
        return []
    cand = list({(p.queryIdx, p.trainIdx) for x in cv2.BFMatcher(cv2.NORM_L2).knnMatch(tpl.dh, dp, k=3) if len(x) == 3
                 for p in x[:2] if p.distance < 0.8 * x[2].distance})
    out = []
    for _ in range(2 * k + 2):                         # a duplicate of a table already found costs an attempt, not a table
        if len(out) == k or len(cand) < 12:
            break
        # rotation + one scale + shift (no shear): a header band is short and wide - a full affine fitted to it shears
        # the table below it (12-20: 1946 sheet 5171861c646e9369p004, column rules slanted ~15 deg in the frame)
        A, inl = cv2.estimateAffinePartial2D(np.float32([tpl.kh[q].pt for q, t in cand]), np.float32([kp[t].pt for q, t in cand]),
                                             method=cv2.RANSAC, ransacReprojThreshold=4.0, maxIters=5000, confidence=0.999)
        if A is None:
            break
        used = {cand[i] for i in np.where(inl.ravel())[0]}
        cand = [c for c in cand if c not in used]
        sc = float(np.sqrt(abs(np.linalg.det(A[:, :2]))))
        if int(inl.sum()) < MIN_INLIERS or not 0.8 <= sc <= 1.25:
            continue
        if any(abs(A[1, 2] - r[2]) < 0.5 * tpl.T.shape[0] * sc for r in out):
            continue
        M = np.vstack([A, [0, 0, 1]]) @ np.diag([1.0 / Z, 1.0 / Z, 1.0])
        out.append(((np.diag([s, s, 1.0]) @ M)[:2], int(inl.sum()), float(A[1, 2]), sc))
    return sorted(out, key=lambda r: r[2])


def two_tables(tabs, tpl: Template):
    """the two-table printing: two header-band instances, the second starting INSIDE where a one-table sheet's 18-row
    table would still run (~0.66 of its height on the 1946 sheets). A one-table sheet's second match is its bottom
    block (HOME / VISITING TEAM TOTALS reprints the column headings) below the whole table: read as one table
    (12-20 exam: that block read as a table gave 161 NO_TOTAL columns and nothing proven)"""
    return len(tabs) == 2 and tabs[1][2] - tabs[0][2] < TWO_TABLE_GAP * tpl.T.shape[0] * tabs[0][3]


def register(G, tpl: Template):
    """full-resolution page -> (M: 2x3 frame(Z x) -> page, inliers) or (None, why)"""
    s = G.shape[1] / FW
    g = cv2.resize(G, (FW, int(round(G.shape[0] / s))), interpolation=cv2.INTER_AREA)
    kp, dp = tpl.sift.detectAndCompute(g, None)
    if dp is None:
        return None, "NO_MATCH"
    mm = [p for p, q in (x for x in cv2.BFMatcher(cv2.NORM_L2).knnMatch(tpl.dt, dp, k=2) if len(x) == 2)
          if p.distance < 0.75 * q.distance]
    if len(mm) < 20:
        return None, "NO_MATCH"
    A, inl = cv2.estimateAffine2D(np.float32([tpl.kt[p.queryIdx].pt for p in mm]), np.float32([kp[p.trainIdx].pt for p in mm]),
                                  method=cv2.RANSAC, ransacReprojThreshold=4.0, maxIters=5000, confidence=0.999)
    if A is None or int(inl.sum()) < MIN_INLIERS:
        return None, "NO_FIT"
    sc = float(np.sqrt(abs(np.linalg.det(A[:, :2]))))
    if not 0.8 <= sc <= 1.25:
        return None, "NO_FIT"
    M = np.vstack([A, [0, 0, 1]]) @ np.diag([1.0 / Z, 1.0 / Z, 1.0])     # frame (Z x) -> template -> page 1400
    return (np.diag([s, s, 1.0]) @ M)[:2], int(inl.sum())                  # -> page full resolution


def lattice(Wt):
    """row bands of the warped table: the extended lattice (3 bands above the searched first line, to the foot)"""
    p0 = PITCH * Z
    g_ = cv2.GaussianBlur(Wt, (0, 0), 1.0)
    ink = ((g_ < 170) | (cv2.adaptiveThreshold(g_, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 31, 8) > 0)).astype(np.uint8)
    hl = cv2.morphologyEx(ink[:, COLS[0][0] * Z:COLS[-1][1] * Z], cv2.MORPH_OPEN, np.ones((1, int(0.6 * 44 * Z)), np.uint8))
    prof = cv2.GaussianBlur(hl.sum(1).astype(np.float32).reshape(-1, 1), (1, 0), 1.5).ravel()
    best = (-1, p0, TOP * Z)
    for pp in np.linspace(0.85 * p0, 1.15 * p0, 91):
        for y0 in np.arange(TOP * Z - 0.35 * p0, TOP * Z + 0.35 * p0, 1.0):
            ys = (y0 + pp * np.arange(19)).astype(int)
            if ys[-1] >= len(prof):
                continue
            sc = prof[ys].sum()
            if sc > best[0]:
                best = (sc, pp, y0)
    _, pp, y0 = best
    rr = [int(y0 + pp * i) for i in range(-3, 40) if 0 <= y0 + pp * i < Wt.shape[0] - 2]
    return list(zip(rr, rr[1:])), pp


def totals_band(bands, M, G_shape, words, C, max_y=None):
    """TEAM TOTALS: the topmost band holding a printed 'TOTAL' label left of the value columns (the bottom block's HOME /
    VISITING TEAM TOTALS line is not it; f10: nor a label below this table's frame - the next table's), else the band
    where the most columns equal the sum of every band above -> (band index, 'label' | 'arith' | 'last')"""
    Mi = cv2.invertAffineTransform(M.astype(np.float32))
    ty = []
    # OCR words are single tokens: 'VISITING' 'TEAM' 'TOTALS' - the line, not the word, says whose totals they are
    side = [((b0 + b1) / 2, max(b1 - b0, 1e-3)) for t_, a0, b0, a1, b1 in words
            if any(w in str(t_).upper() for w in ("HOME", "VISIT"))]
    for t_, a0, b0, a1, b1 in words:
        u = str(t_).upper()
        yc = (b0 + b1) / 2
        if "TOTAL" in u and not any(abs(yc - y) < 0.6 * h for y, h in side):
            fx, fy = Mi @ np.array([(a0 + a1) / 2 * G_shape[1], (b0 + b1) / 2 * G_shape[0], 1.0])
            if fx < COLS[0][0] * Z and TOP * Z < fy and (max_y is None or fy < max_y):
                ty.append(fy)
    if ty:
        yl = min(ty)
        t = next((i for i, (a_, b_) in enumerate(bands) if a_ - 6 <= yl <= b_ + 6), None)
        if t is not None:
            return t, "label"
    if len(C):
        V = C.assign(v=pd.to_numeric(C.literal, errors="coerce")).pivot_table(
            index="row", columns=["section", "col"], values="v", aggfunc="first").reindex(range(len(bands)))
        cs = V.fillna(0).cumsum().shift(1).fillna(0)
        hits = ((cs == V) & V.notna() & (V > 0)).sum(1)
        if hits.max() > 0:
            # TEAM TOTALS is the LAST row equal to the sum above it in many columns (12-20, the 1946 sheets: the
            # best-scoring band alone was often a player row 2-9 bands down - a sparse column's player equal to the one
            # above - and columns 'proven' against it are false)
            need = min(hits.max(), max(2, 0.5 * hits.max()))
            t = int(max(i for i, h in hits.items() if h >= need))
            # no printing puts TEAM TOTALS above band MIN_TOTALS_BAND (3 lattice bands above the first printed line +
            # >= 13 printed rows): an earlier 'sum' is a coincidence - the table gets NO totals row (nothing proven)
            return (t, "arith") if t >= MIN_TOTALS_BAND else (None, "none")
    return len(bands) - 1, "last"


def sections(bands, t, panel="V", dy=0):
    """the FIS sections of the table in the frame: player rows = the bands above TEAM TOTALS, totals = band t (dy: the
    frame's offset in a stacked image)"""
    col = dict(zip(CODES, COLS))
    out = []
    for sec, cc in FIS:
        out.append(dict(panel=panel, section=sec, codes=[f for _, f in cc], header=(dy, dy + TOP * Z),
                        rows=[(a + dy, b + dy) for a, b in bands[:t]],
                        totals=(bands[t][0] + dy, bands[t][1] + dy) if t is not None and t < len(bands) else None,
                        cols=[(col[a][0] * Z, col[a][1] * Z) for a, _ in cc], name_col=(NAME[0] * Z, NAME[1] * Z),
                        heads=[""] * len(cc), layout="aafc"))
    return out


def _table(G, M, fh, form, panel, words, net, FL):
    """one registered table: warp (frame fh tall), row lattice, dropout, read every band, TEAM TOTALS
    -> (D, C, bands, t, how)"""
    Wt = cv2.warpAffine(G, M.astype(np.float32), (form.shape[1], fh), flags=cv2.INTER_LINEAR | cv2.WARP_INVERSE_MAP,
                        borderValue=255)
    bands, _pitch = lattice(Wt)
    D = Wt.copy()
    D[form[:fh]] = 255                                 # DROPOUT: the printed form removed, handwriting left
    C = FL.read_cells(D, sections(bands, None, panel), net)       # every band, no totals yet
    t, how = totals_band(bands, M, G.shape, words, C, max_y=fh)
    if t is None:
        C = C.copy(); C["total"] = False
        return D, C, bands, None, how
    C = C[C.row <= t].copy()
    C["total"] = C.row == t
    return D, C, bands, t, how


def read(G, words, net, tpl: Template):
    """one page -> (status, C cells, D the dropped-out frame image, sections)  C as fis_labels.read_cells.
    Two tables found by the header band (f10, the two-table printing: Home Team above, Opponents below) are read in
    their own frames, stacked into one image (panel H = the top table, V = the bottom one); otherwise the one-table
    1947-49 sheet by the whole table's registration and the full blank's dropout"""
    import fis_labels as FL
    try:
        import def_read as DR
    except ImportError:
        import def_worker as DR
    ld = DR.lone_dash

    def _short(c):
        if not ld(c):
            return False
        ys, xs = (c < 130).nonzero()
        return len(xs) > 0 and (xs.max() - xs.min()) < 0.6 * c.shape[1]
    DR.lone_dash = _short                              # this read only: a long dash in an AAFC box is a rule fragment
    try:
        tabs = register_tables(G, tpl)
        if two_tables(tabs, tpl):
            Ds, Cs, secs, how, dy = [], [], [], [], 0
            for i, (M, inl, _y, _sc) in enumerate(tabs):
                fh = tpl.FH
                if i + 1 < len(tabs):                  # this frame ends where the next table's frame begins
                    nxt = tabs[i + 1][0] @ np.array([0.0, 0.0, 1.0])
                    fh = int(min(fh, (cv2.invertAffineTransform(M.astype(np.float32)) @ np.array([nxt[0], nxt[1], 1.0]))[1]))
                panel = "H" if i == 0 else "V"
                D, C, bands, t, hw = _table(G, M, fh, tpl.form_v, panel, words, net, FL)
                Ds.append(D); Cs.append(C); secs += sections(bands, t, panel, dy); how.append(hw); dy += D.shape[0]
            return (f"OK AAFC2 {'/'.join(how)} inliers {tabs[0][1]}/{tabs[1][1]}", pd.concat(Cs, ignore_index=True),
                    np.vstack(Ds), secs)
        M, inl = register(G, tpl)
        if M is None:
            return f"AAFC_{inl}", None, None, []
        D, C, bands, t, how = _table(G, M, tpl.FH, tpl.form, "V", words, net, FL)
        return f"OK AAFC {how} inliers {inl}", C, D, sections(bands, t)
    finally:
        DR.lone_dash = ld
