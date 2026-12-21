"""F14 (12-21): the OFFICIAL NATIONAL FOOTBALL LEAGUE SCORE SHEET (form type 120; the 1940s-50s handwritten game sheet,
the era's FIS - ball carrying, passing, receiving, interceptions, punting, punt / kickoff returns, scoring, both teams).

The sheet is ruled like the FIS form but laid out otherwise: each section's tables sit side by side (home left,
visitors right), and the longer lists split a team's table into two or three SUB-TABLES across the row (receiving,
interceptions, punting, returns), with the TOTALS row in the team's last sub-table. The FIS reader's section dicts hold
one column set per (panel, section), so each team's sub-tables are cut out and STACKED into one table of a composed
image (rows of sub-table 1, then sub-table 2, ..., the TOTALS row last; every column resized to one width) and read by
fis_labels.read_cells as any section - the checks, names and landing work unchanged.

Sections are found by their HEADER words, in the sheet's fixed order (PLAYERS = ball carrying, PASSER = passing,
RECEIVER = receiving, KICKER = punting; PLAYER after RECEIVER = interceptions, after KICKER = punt returns, then
kickoff returns, then scoring - not read). A sub-table = a WIDE interval of the section's column rules (the name
column) followed by exactly the section's number of value columns. Rows = the sub-table's own horizontal rules; the
header band = the band holding the most column-heading words; TOTALS = the band whose name column reads TOTALS.

    st, C, D, G = read(img, words, net)      # img at fis_labels.W0 width; words (text, x0, y0, x1, y1) page fractions
"""
from __future__ import annotations

import re

import cv2
import numpy as np
import pandas as pd

import fis_labels as FL

# score-sheet section -> its value columns left to right (FIS codes), read off the 1940 / 1950 sheets
CODES = {"RUSHING": ["ATT", "YDS", "LG", "AVG"],                       # ATT'S, TOT. GAIN, LONG RUN, AVE.
         "PASSING": ["ATT", "COMP", "YDS", "TKD", "TD", "LG", "INT"],  # ATT'S, COMPL., YDS. GAIN, YDS LOST ATT PASS, TD. P., LONG P., INTC.
         "PASS RECEIVING": ["NO", "YDS", "LG", "TD"],                  # NO. REC., YDS. G., L. G., TD'S
         "INTERCEPTIONS": ["NO", "YDS", "TD"],
         "PUNTING": ["NO", "YDS", "LG"],                               # NO., YARDS, L. P.
         "PUNT RETURNS": ["NO", "YDS", "LG", "TD"],                    # NO., YARDS, L. R., TD.
         "KICKOFF RETURNS": ["NO", "YDS", "LG", "TD"]}
HEAD_WORDS = ("ATT", "COMP", "YDS", "YARD", "GAIN", "LONG", "AVE", "TD", "NO", "REC", "INTC", "LP", "LR", "LG", "LOST")
RH, NW, VW = 64, 320, 120          # composed row height, name / value column widths (px)


def _norm(t):
    return re.sub(r"[^A-Z]", "", str(t).upper())


def _kind(text):
    """a header word's kind: PLAYERS / PASSER / RECEIVER / KICKER / PLAYER (OCR noise allowed: 'PlAYERS', 'bLAYER'); the
    OCR may give a phrase ('HOME TEAM PASSERS') - each token is tried"""
    from rapidfuzz import fuzz
    for tok in str(text).split():
        t = _norm(tok)
        if not 5 <= len(t) <= 10:
            continue
        best = max(("PLAYERS", "PASSER", "RECEIVER", "KICKER", "PLAYER"), key=lambda k: fuzz.ratio(k, t))
        if fuzz.ratio(best, t) >= 80:
            return best
    return None


def is_scoresheet(words) -> bool:
    """the score sheet's own words: BALL CARRYING and a KICKER / PASSER / RECEIVER header (none is on the FIS form)"""
    up = " ".join(_norm(t) for t in words.text)
    return "CARRYING" in up and any(k in up for k in ("KICKER", "PASSER", "RECEIVER"))


def header_rows(words, H):
    """-> [(section | None, y px, title line?)] top to bottom: header-word rows named by kind and the sheet's fixed order (None = a
    header row of a section not read, kept as the boundary of the one above)"""
    hits = sorted(((float((r.y0 + r.y1) / 2 * H), _kind(r.text), "TEAM" in _norm(r.text)) for r in words.itertuples()
                   if _kind(r.text)), key=lambda h: h[0])
    rows = []
    for y, k, ttl in hits:
        if rows and abs(y - rows[-1][0]) <= 0.012 * H:
            rows[-1][1].append(k); rows[-1][2].append(ttl)
        else:
            rows.append((y, [k], [ttl]))
    out, after = [], None
    order = {"PLAYERS": "RUSHING", "PASSER": "PASSING", "RECEIVER": "PASS RECEIVING", "KICKER": "PUNTING"}
    player_after = {"PASS RECEIVING": ["INTERCEPTIONS"], "PUNTING": ["PUNT RETURNS", "KICKOFF RETURNS"]}
    queue = []
    for y, ks, ttl in rows:
        k = max(set(ks), key=ks.count)
        title = all(ttl)                           # 'HOME TEAM PASSERS': the title line above the table's header band
        if k in order:
            s = order[k]
            if out and out[-1][0] == s:            # the header row just below its own title line
                continue
            out.append((s, y, title)); queue = list(player_after.get(s, [])); after = s
        elif k == "PLAYER":
            if out and out[-1][1] > y - 0.012 * H:
                continue
            out.append((queue.pop(0) if queue else None, y, title))  # None: a section not read (scoring) - a boundary
    return out


def _subtables(img, y0, y1, ncodes):
    """the section's sub-tables between y0 and y1: [(name (x0, x1), [value (x0, x1)] * ncodes)] left to right"""
    H, W = img.shape
    vx = sorted(set([0] + FL.rules(img, "v", 0, W, int(y0), int(y1), 0.35) + [W - 1]))
    iv = [(a, b) for a, b in zip(vx, vx[1:]) if b - a > 12]
    if not iv:
        return []
    med = float(np.median([b - a for a, b in iv]))
    out, i = [], 0
    while i < len(iv):
        a, b = iv[i]
        if b - a >= 1.8 * med:                      # a name column: the next ncodes intervals are its values
            vals = [v for v in iv[i + 1:i + 1 + ncodes + 1] if v[1] - v[0] >= 0.45 * med][:ncodes]
            if len(vals) == ncodes and all(v[1] - v[0] < 1.8 * med for v in vals):
                out.append(((a, b), vals)); i += 1 + ncodes; continue
        i += 1
    return out


def _bands(img, x0, x1, y0, y1):
    hy = FL.rules(img, "h", int(x0), int(x1), int(y0), int(y1), 0.5)
    return [(a, b) for a, b in zip(hy, hy[1:]) if b - a > 18]


def form_box(img):
    """the printed form's x extent: where its horizontal rules run (12-21: a 1950 scan shows the sheet at ~60% of the page width -
    its cells came out a third smaller than the 1940 sheet's and read blank) -> (x0, x1) px, or None"""
    H, W = img.shape
    b = cv2.GaussianBlur(img, (0, 0), 1.5)                  # ink as fis_labels.rules sees it (grey, dithered scans)
    bw = ((b < 170) | (cv2.adaptiveThreshold(b, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 31, 10) > 0)).astype(np.uint8)
    bw = cv2.morphologyEx(bw, cv2.MORPH_CLOSE, np.ones((1, 15), np.uint8))
    lines = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, max(40, W // 12)), np.uint8))
    cols = lines.sum(axis=0).astype(float)
    if cols.sum() < 20 * W:
        return None
    cdf = np.cumsum(cols) / cols.sum()
    return int(np.searchsorted(cdf, 0.01)), int(np.searchsorted(cdf, 0.99))


def skew(img, span=2.0, step=0.1):
    """the page's small tilt (degrees): the angle whose row profile of ink is sharpest (12-21: a 1950 sheet sloped
    across the page - rows cut on level lines sliced the handwriting)"""
    small = cv2.resize(img, (img.shape[1] // 4, img.shape[0] // 4), interpolation=cv2.INTER_AREA)
    bw = (small < 170).astype(np.float32)
    h, w = bw.shape
    best = (0.0, -1.0)
    for a in np.arange(-span, span + 1e-9, step):
        M = cv2.getRotationMatrix2D((w / 2, h / 2), a, 1.0)
        r = cv2.warpAffine(bw, M, (w, h), flags=cv2.INTER_NEAREST, borderValue=0)
        v = float(np.var(r.sum(axis=1)))
        if v > best[1]:
            best = (float(a), v)
    return best[0]


def deskew(img, words):
    """the page rotated level; words' boxes moved with it"""
    a = skew(img)
    if abs(a) < 0.15:
        return img, words
    H, W = img.shape
    M = cv2.getRotationMatrix2D((W / 2, H / 2), a, 1.0)
    out = cv2.warpAffine(img, M, (W, H), flags=cv2.INTER_LINEAR, borderValue=255)
    w = words.copy()
    for xc, yc in (("x0", "y0"), ("x1", "y1")):
        x, y = w[xc] * W, w[yc] * H
        w[xc] = (M[0, 0] * x + M[0, 1] * y + M[0, 2]) / W
        w[yc] = (M[1, 0] * x + M[1, 1] * y + M[1, 2]) / H
    return out, w


def normalize(img, words):
    """the form levelled, cropped to its printed rules and scaled to fis_labels.W0 wide; words moved with it"""
    img, words = deskew(img, words)
    fb = form_box(img)
    H, W = img.shape
    if fb is None or fb[1] - fb[0] > 0.9 * W:
        return img, words
    x0, x1 = max(0, fb[0] - 10), min(W, fb[1] + 10)
    s = FL.W0 / (x1 - x0)
    out = cv2.resize(img[:, x0:x1], (FL.W0, int(round(H * s))), interpolation=cv2.INTER_CUBIC)
    w = words.copy()
    for c in ("x0", "x1"):
        w[c] = (w[c] * W - x0) / (x1 - x0)
    return out, w


def read(img, words, net, why=None):
    """-> (status, C cells as fis_labels.read_cells, D the composed image, G its sections) or (status, None, None, [])"""
    why = why if why is not None else []
    img, words = normalize(img, words)
    H, W = img.shape
    hdr = header_rows(words, H)
    if not any(h[0] for h in hdr):
        return "SCORESHEET NO_HEADERS", None, None, []
    groups = []                                   # (panel, section, [row crops], totals crop | None, heads)
    for k, (s, y, title) in enumerate(hdr):
        if s is None:
            continue
        y_end = hdr[k + 1][1] - 0.006 * H if k + 1 < len(hdr) else min(H - 1, y + 0.18 * H)
        subs = _subtables(img, y + 0.01 * H, y_end, len(CODES[s]))
        if not subs:
            why.append((s, "no sub-table")); continue
        per = {"V": [], "H": []}
        for name, vals in subs:
            per["V" if (name[0] + vals[-1][1]) / 2 < W / 2 else "H"].append((name, vals))
        for panel, tabs in per.items():
            rows, tot, heads = [], None, None
            for name, vals in tabs:
                bands = _bands(img, name[0], vals[-1][1], y - 0.03 * H, y_end)
                if not bands:
                    continue
                # the header band: below a title line, the first band under it; else the band holding the header word
                if title:
                    hb = next((j for j, bd in enumerate(bands) if bd[0] >= y - 6), None)
                else:
                    hb = next((j for j, bd in enumerate(bands) if bd[0] - 6 <= y <= bd[1] + 6), None)
                if hb is None:                     # the anchor between bands: the nearest band below it
                    hb = next((j for j, bd in enumerate(bands) if bd[0] >= y - 0.012 * H), None)
                if hb is None:
                    why.append((s, panel, "no header band")); continue
                if heads is None:
                    heads = [" ".join(str(r.text) for r in words.itertuples()
                                      if bands[hb][0] - 4 <= (r.y0 + r.y1) / 2 * H <= bands[hb][1] + 4
                                      and a <= (r.x0 + r.x1) / 2 * W <= b) for a, b in vals]
                for bd in bands[hb + 1:]:
                    is_tot = any("TOTAL" in _norm(r.text) for r in words.itertuples()
                                 if bd[0] - 4 <= (r.y0 + r.y1) / 2 * H <= bd[1] + 4 and name[0] <= (r.x0 + r.x1) / 2 * W <= name[1])
                    crop = [img[bd[0]:bd[1], name[0]:name[1]]] + [img[bd[0]:bd[1], a:b] for a, b in vals]
                    if is_tot:
                        tot = crop; break
                    rows.append(crop)
            if rows:
                groups.append((panel, s, rows, tot, heads or [""] * len(CODES[s])))
    if not groups:
        return "SCORESHEET NO_SECTIONS", None, None, []
    # the composed image: each group's rows stacked, every column resized to one width
    ncol = max(len(CODES[g[1]]) for g in groups)
    Wd = NW + ncol * VW
    strips, G, y = [], [], 0
    for panel, s, rows, tot, heads in groups:
        y0 = y
        body = []
        for crop in rows + ([tot] if tot is not None else []):
            parts = [cv2.resize(crop[0], (NW, RH), interpolation=cv2.INTER_AREA)] + \
                    [cv2.resize(c, (VW, RH), interpolation=cv2.INTER_AREA) for c in crop[1:]]
            line = np.hstack(parts)
            line = np.pad(line, ((0, 0), (0, Wd - line.shape[1])), constant_values=255)
            strips.append(line); body.append((y, y + RH)); y += RH
        n = len(CODES[s])
        G.append(dict(panel=panel, section=s, header=(y0, y0), rows=body[:len(rows)],
                      totals=body[len(rows)] if tot is not None else None,
                      cols=[(NW + i * VW, NW + (i + 1) * VW) for i in range(n)], name_col=(0, NW),
                      heads=heads, codes=CODES[s], layout="scoresheet"))
    D = np.vstack(strips)
    C = FL.read_cells(D, G, net)
    return "OK", C, D, G
