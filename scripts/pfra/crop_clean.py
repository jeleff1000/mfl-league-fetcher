"""Printed rules out of one digit box (48 x 160, ink dark on 255) - FORM STAGE 2, box level (12-22).

Inside a box a printed rule is a straight line crossing the WHOLE box: a column rule runs top to bottom, a row rule
runs the box's full inked width; handwriting almost never touches both edges. The same function cleans the training
boxes (fold_train.py --clean) and every box the grid worker reads (grid_worker.py --clean), so the reader trains and
reads on one kind of box. Why box level and not the page: the reader learned that the leftmost vertical stroke at a
box edge is the rule (pilot S2D5 on the 373 yardstick pages: rules painted out of the page -> leading digits dropped,
'144' -> '44'); a reader TRAINED on rule-free boxes has no such shortcut, and box-level cleaning needs no re-cut of the
training pages. Slant is no issue at 48 px.
"""
from __future__ import annotations

import numpy as np

INK = 128          # a pixel darker than this is ink
V_FRAC = 0.90      # a column band holding ink on >= 90% of the box's rows, touching its top and bottom rows = a rule
H_FRAC = 0.85      # a row band holding ink on >= 85% of the box's inked width = a rule
EDGE = 3           # 'touching' top / bottom = ink within EDGE rows of the edge


def clean(img: np.ndarray) -> np.ndarray:
    ink = img < INK
    h, w = ink.shape
    out = img.copy()
    # vertical: each column OR its two neighbours (a rule 1 px off vertical over 48 rows stays one band)
    band = ink.copy()
    band[:, 1:] |= ink[:, :-1]
    band[:, :-1] |= ink[:, 1:]
    frac = band.mean(0)
    top, bot = band[:EDGE].any(0), band[-EDGE:].any(0)
    vcols = np.flatnonzero((frac >= V_FRAC) & top & bot)
    if len(vcols):
        m = np.zeros(w, bool); m[vcols] = True
        m[1:] |= m[:-1].copy(); m[:-1] |= m[1:].copy()          # the rule's own fringe
        out[:, m] = 255
    # horizontal: rows across the box's inked extent (norm_cell pads a narrow box with white at both sides)
    cols = np.flatnonzero((img < 250).any(0))
    if len(cols) >= 20:
        x0, x1 = cols[0], cols[-1] + 1
        rband = ink[:, x0:x1].copy()
        rband[1:] |= ink[:-1, x0:x1]
        rband[:-1] |= ink[1:, x0:x1]
        hrows = np.flatnonzero(rband.mean(1) >= H_FRAC)
        if len(hrows):
            m = np.zeros(h, bool); m[hrows] = True
            m[1:] |= m[:-1].copy(); m[:-1] |= m[1:].copy()
            out[m, :] = 255
    return out


def inner_ink(img: np.ndarray) -> float:
    """dark share of the box's interior (the panel-level ink's region in box coordinates: 6 / 5 rows, 16 px each side)"""
    c = img[6:-5, 16:-16]
    return float((c < 130).mean()) if c.size else 0.0
