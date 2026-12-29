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


def route(words):
    """which score-sheet reader a page takes -> 'early' / 'later' / None (not a score sheet). EARLY: the 1940s-50s sheet's
    own words (BALL CARRYING + a KICKER / PASSER / RECEIVER header) without a centred RUSHING title. LATER (f15, 12-21): a
    score sheet (those words, or its title SCORE SHEET with RUSHING and PUNTING) with a centred RUSHING title - the
    1960s-80s printing, whose footnote also says 'ball carrying' and whose kicking box says 'KICKER' (43 of the 206
    sheets the 1940s path read at f13: values 926 -> 4,862, verified-section values 110 -> 2,842; 37 pages more, 1 fewer). Pilots: 492 catalog score sheets the
    FIS cover never held (433 read, 59,812 values, 35,844 in verified sections; 94.7% of proven-column values equal a
    landed copy from another document) and the 73 the FIS cover's titled geometry read (values 4,035 -> 11,567,
    verified-section values 2,046 -> 6,460, proven columns 392 -> 1,156; 58 pages more, 12 fewer)"""
    up = " ".join(_norm(t) for t in words.text)
    early_words = "CARRYING" in up and any(k in up for k in ("KICKER", "PASSER", "RECEIVER"))
    later_words = "SCORESHEET" in up.replace(" ", "") and "RUSHING" in up and "PUNTING" in up
    if not (early_words or later_words):
        return None
    return "later" if later_printing(words) else "early"


def is_scoresheet(words) -> bool:
    """the score sheet's own words (route() says which printing) - none is on the FIS form"""
    return route(words) is not None


def later_printing(words) -> bool:
    """the 1960s-80s printing: a centred RUSHING title (the 1940s-50s sheet heads that section BALL CARRYING, off centre;
    the later sheet still says 'ball carrying' in its footnote)"""
    return any(t[0] == "RUSHING" for t in FL.titles(words))


# the later printing's value columns, coded by their own printed headings (12-21: 1963 DAL vs 1983 - the orders change
# between printings); a heading unread -> the printing's order for that many columns (the landing's heading check and its
# proven-column rule then judge the section)
LATER_ORDER = {"RUSHING": {4: ["ATT", "YDS", "LG", "TD"], 5: ["ATT", "YDS", "AVG", "LG", "TD"]},
               "PASSING": {7: ["ATT", "COMP", "YDS", "TKD", "TD", "LG", "INT"],
                           8: ["ATT", "COMP", "YDS", "TKD", "YLOST", "TD", "LG", "INT"]},     # 1985: TKD | YDS LOST ATT PASS
               "PASS RECEIVING": {4: ["NO", "YDS", "LG", "TD"]},
               "INTERCEPTIONS": {4: ["NO", "YDS", "LG", "TD"], 3: ["NO", "YDS", "TD"]},
               "PUNTING": {4: ["NO", "YDS", "BLK", "LG"], 5: ["NO", "YDS", "TB", "IN20", "LG"]},
               "PUNT RETURNS": {5: ["NO", "FC", "YDS", "LG", "TD"], 4: ["NO", "YDS", "LG", "TD"]},
               "KICKOFF RETURNS": {4: ["NO", "YDS", "LG", "TD"]}}


def code_of(head: str):
    """one value column's code from its printed heading words, or None (unread / unknown)"""
    t = " " + re.sub(r"[^A-Z0-9 ]", " ", str(head).upper()) + " "
    t = re.sub(r"\s+", " ", t)
    if not t.strip():
        return None
    if "LOST" in t or "TKD" in t:
        return "TKD"
    if "COMP" in t:
        return "COMP"
    if "ATT" in t:
        return "ATT"
    if "FAIR" in t or " FC " in t:
        return "FC"
    if " TB " in t:
        return "TB"
    if " IN " in t or "20" in t:
        return "IN20"
    if "BLK" in t:
        return "BLK"
    if "AVG" in t or "AVE" in t:
        return "AVG"
    if "LONG" in t or re.search(r" L ?[GRP] ", t) or " LG " in t:
        return "LG"
    if "INT" in t or "HAD" in t:
        return "INT"
    if " TD" in t:
        return "TD"
    if "YARD" in t or "YDS" in t or "GAIN" in t or " YD" in t:
        return "YDS"
    if " NO " in t or "REC" in t:
        return "NO"
    return None


def later_codes(section, heads):
    """the value columns' codes: by their headings where each reads a distinct code (one unread filled by elimination
    from the printing's order), else the printing's order for that many columns, else None"""
    n = len(heads)
    order = LATER_ORDER.get(section, {}).get(n)
    got = [code_of(h) for h in heads]
    known = [g for g in got if g]
    if len(known) == n and len(set(known)) == n:        # every heading read and distinct: the page's own columns
        return got
    if len(known) == len(set(known)) and len(known) >= n - 1 and order and set(known) <= set(order):
        if len(known) == n:
            return got
        rest = [c for c in order if c not in known]
        return [g if g else rest[0] for g in got] if len(rest) == 1 else order
    return order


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
    later = route(words) == "later"          # f15: the later printing (the 1940s sheet's own words keep the 1940s path)
    groups, st = _groups_later(img, words, why) if later else _groups_early(img, words, why)
    if not groups:
        return st or "SCORESHEET NO_SECTIONS", None, None, []
    return compose_and_read(groups, net, aspect=later)


def _ink_lines(img, xs, y0, y1, sp=None):
    """the written lines between y0 and y1: the handwriting's own rows (rules removed), as (top, bottom) runs of the ink
    profile over the value columns xs = [(a, b)] - the later printing's hand writes ACROSS the 41-px rules (1963 DAL)"""
    sub = img[y0:y1]
    bw = (sub < 150).astype(np.uint8)
    hl = cv2.morphologyEx(bw, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (45, 1)))
    vl = cv2.morphologyEx(bw, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 45)))
    ink = bw & (1 - hl) & (1 - vl)
    prof = np.zeros(len(sub))
    for a, b in xs:
        m = max(3, (b - a) // 12)
        prof += ink[:, a + m:b - m].sum(axis=1)
    on = prof >= 3
    runs, s = [], None
    for i, v in enumerate(on):
        if v and s is None:
            s = i
        elif not v and s is not None:
            runs.append([s, i]); s = None
    if s is not None:
        runs.append([s, len(on)])
    merged = []
    for r in runs:                                  # a digit's parts (a '7' bar, a '5' flag) are one line
        if merged and r[0] - merged[-1][1] < 8:
            merged[-1][1] = r[1]
        else:
            merged.append(r)
    out = []
    for a, b in merged:                             # 1985: lines written on ADJACENT rules touch - one run, split it
        if b - a < 12:
            continue
        k = int(round((b - a) / sp)) if sp else 1
        if sp and b - a > 1.45 * sp and k >= 2:
            cuts, lo = [], a
            for i in range(1, k):
                n = int(a + i * (b - a) / k)
                w0, w1 = max(lo + 6, n - int(sp / 3)), min(b - 6, n + int(sp / 3))
                if w1 > w0:
                    cuts.append(w0 + int(np.argmin(prof[w0:w1]))); lo = cuts[-1]
            for s_, e_ in zip([a] + cuts, cuts + [b]):
                if e_ - s_ >= 12:
                    out.append((y0 + s_, y0 + e_))
        else:
            out.append((y0 + a, y0 + b))
    return out


def _ink_cut(img, words, name, vals, bands, hb, H, W, last=False):
    """rows cut around the written lines, not between the rules: each line's band = its ink extent padded to the rule
    spacing; the TOTAL line = the written line nearest the band holding the printed word TOTAL -> (rows, total) or None"""
    sp = float(np.median([b - a for a, b in bands[hb + 1:]])) if len(bands) > hb + 1 else 40.0
    y0, y1 = bands[hb][1] + 2, bands[-1][1] + int(0.4 * sp)
    lines = _ink_lines(img, vals, y0, min(y1, img.shape[0]), sp)
    if not lines:
        return None
    tb = next((bd for bd in bands[hb + 1:] if any("TOTAL" in _norm(r.text) for r in words.itertuples()
              if bd[0] - 4 <= (r.y0 + r.y1) / 2 * H <= bd[1] + 4 and name[0] <= (r.x0 + r.x1) / 2 * W <= name[1])), None)
    if tb is None and last and "S4A" in FL.PILOT and len(bands) > hb + 1:
        tb = bands[-1]          # S4A (WO 4a): the printing's TOTALS row = the last ruled band of the team's last sub-table
    # the rules the hand wrote across are whitened (a printed line through a digit reads as a strike / another digit)
    ya, yb, xa, xb = max(0, y0 - int(sp)), min(img.shape[0], y1 + int(sp)), name[0], vals[-1][1]
    reg = img[ya:yb, xa:xb]
    bw = (reg < 150).astype(np.uint8)
    rl = cv2.morphologyEx(bw, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (45, 1))) | \
        cv2.morphologyEx(bw, cv2.MORPH_OPEN, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 45)))
    band = cv2.dilate(rl, cv2.getStructuringElement(cv2.MORPH_RECT, (1, 5)))   # the rule with its grey edges
    # a stroke crossing the rule (ink just above / below it) keeps the rule's pixels under it: underline removal
    near = cv2.dilate(bw & (1 - band), cv2.getStructuringElement(cv2.MORPH_RECT, (3, 9)))
    clean = img.copy()
    clean[ya:yb, xa:xb][(band & (1 - near)).astype(bool)] = 255
    crops, tot = [], None
    for j, (a, b) in enumerate(lines):
        c = (a + b) / 2
        half = max((b - a) / 2 + 12, 0.55 * sp)                 # a 9's tail / a 4's foot below the ink line's core
        lo = lines[j - 1][1] + 2 if j else 0                    # never into the neighbouring written line
        hi = lines[j + 1][0] - 2 if j + 1 < len(lines) else img.shape[0]
        top, bot = int(max(0, lo, c - half)), int(min(img.shape[0], hi, c + half))
        crop = [clean[top:bot, name[0]:name[1]]] + [clean[top:bot, x0:x1] for x0, x1 in vals]
        if tb is not None and tb[0] - 0.5 * sp <= c <= tb[1] + 0.5 * sp:
            tot = crop
            break
        crops.append(crop)
    return crops, tot


def _cut_rows(img, words, name, vals, y, y_end, title, H, W, ink=False, last=False):
    """one sub-table's body row crops (+ its TOTALS crop) and the heading words over its value columns"""
    bands = _bands(img, name[0], vals[-1][1], y - 0.03 * H, y_end)
    if not bands:
        return None
    # the header band: below a title line, the first band under it; else the band holding the header word
    if title:
        hb = next((j for j, bd in enumerate(bands) if bd[0] >= y - 6), None)
    else:
        hb = next((j for j, bd in enumerate(bands) if bd[0] - 6 <= y <= bd[1] + 6), None)
    if hb is None:                                 # the anchor between bands: the nearest band below it
        hb = next((j for j, bd in enumerate(bands) if bd[0] >= y - 0.012 * H), None)
    if hb is None:
        return None
    heads = [" ".join(str(r.text) for r in words.itertuples()
                      if bands[hb][0] - 4 <= (r.y0 + r.y1) / 2 * H <= bands[hb][1] + 4 and a <= (r.x0 + r.x1) / 2 * W <= b)
             for a, b in vals]
    rows, tot = [], None
    if ink and hb + 1 < len(bands):
        got = _ink_cut(img, words, name, vals, bands, hb, H, W, last=last)
        if got is not None:
            return got[0], got[1], heads
    for bd in bands[hb + 1:]:
        is_tot = any("TOTAL" in _norm(r.text) for r in words.itertuples()
                     if bd[0] - 4 <= (r.y0 + r.y1) / 2 * H <= bd[1] + 4 and name[0] <= (r.x0 + r.x1) / 2 * W <= name[1])
        crop = [img[bd[0]:bd[1], name[0]:name[1]]] + [img[bd[0]:bd[1], a:b] for a, b in vals]
        if is_tot:
            tot = crop
            break
        rows.append(crop)
    if tot is None and last and "S4A" in FL.PILOT and rows:
        tot = rows.pop()        # S4A: OCR missed the printed TOTAL word - the last ruled band is the totals row
    return rows, tot, heads


def _across(tabs, W):
    """where a team's tables stand on the sheet: the middle of them as a share of its width"""
    return float(np.mean([(name[0] + vals[-1][1]) / 2 / W for name, vals in tabs]))


def _groups_early(img, words, why, ink=False):
    """the 1940s-50s printing: sections by header words (PLAYERS / PASSER / ...), fixed column orders (CODES). ink: the rows cut around the
    written lines (_ink_cut), for a hand that wrote ACROSS the rules: cut between them, every digit is halved"""
    H, W = img.shape
    hdr = header_rows(words, H)
    if not any(h[0] for h in hdr):
        return [], "SCORESHEET NO_HEADERS"
    groups = []                                   # (panel, section, [row crops], totals crop | None, heads, codes)
    for k, (s, y, title) in enumerate(hdr):
        if s is None:
            continue
        y_end = hdr[k + 1][1] - 0.006 * H if k + 1 < len(hdr) else min(H - 1, y + 0.18 * H)
        subs = _subtables(img, y + 0.01 * H, y_end, len(CODES[s]))
        if not subs:
            why.append((s, "no sub-table"))
            continue
        per = {"V": [], "H": []}
        for name, vals in subs:
            per["V" if (name[0] + vals[-1][1]) / 2 < W / 2 else "H"].append((name, vals))
        for panel, tabs in per.items():
            rows, tot, heads = [], None, None
            for k_, (name, vals) in enumerate(tabs):
                got = _cut_rows(img, words, name, vals, y, y_end, title, H, W, ink=ink, last=k_ == len(tabs) - 1 and tot is None)
                if got is None:
                    why.append((s, panel, "no header band"))
                    continue
                rows += got[0]
                tot = got[1] if got[1] is not None else tot
                heads = heads or got[2]
            if rows:
                groups.append((panel, s, rows, tot, heads or [""] * len(CODES[s]), CODES[s], _across(tabs, W)))
    return groups, None


def _subtables_free(img, y0, y1):
    """the later printing's sub-tables: a WIDE interval (the name column) and the narrow intervals after it up to the next
    wide one -> [(name, [values])] (any number of values; the codes come from the headings)"""
    H, W = img.shape
    vx = sorted(set([0] + FL.rules(img, "v", 0, W, int(y0), int(y1), 0.35) + [W - 1]))
    iv = [(a, b) for a, b in zip(vx, vx[1:]) if b - a > 12]
    if not iv:
        return []
    med = float(np.median([b - a for a, b in iv]))
    wide = max(1.8 * med, 0.6 * max(b - a for a, b in iv))   # 1985 passing: YARDS (157) is 2.9x the many narrow columns
    out, cur = [], None
    for a, b in iv:
        if b - a < 32:                                   # a gutter between two tables ends the sub-table (1985: the
            if cur and cur[1]:                           # team kicking box beside home passing)
                out.append(cur)
            cur = None
        elif b - a >= wide:
            if cur and cur[1]:
                out.append(cur)
            cur = ((a, b), [])
        elif cur is not None and b - a >= 0.3 * med:     # 1963: the TD column is ~0.4x the others
            cur[1].append((a, b))
    if cur and cur[1]:
        out.append(cur)
    trimmed = []                                         # 1972 punting: a 34-px sliver (a doubled rule) right after
    for name, vals in out:                               # the name column shifted every code by one
        if len(vals) >= 3:
            med_v = float(np.median([b - a for a, b in vals[1:]]))
            if vals[0][1] - vals[0][0] < 0.5 * med_v:
                vals = vals[1:]
        trimmed.append((name, vals))
    return trimmed


def _titles(words):
    """fis_labels.titles + two adjacent words on one line read as one title ('PASS' 'RECEIVING' OCR'd apart, 1963 DAL:
    without it passing ran into the receiving tables' rules). Local: production's titles() is unchanged"""
    tx, x0, y0, x1, y1 = (words[c].to_numpy() for c in ("text", "x0", "y0", "x1", "y1"))
    pairs = []
    for i in range(len(words)):                     # each word's nearest right-hand neighbour on its line
        gap = x0 - x1[i]
        ok = (np.abs(y0 - y0[i]) < 0.004) & (gap >= 0) & (gap < 0.03)
        if ok.any():
            j = int(np.flatnonzero(ok)[np.argmin(gap[ok])])
            pairs.append(dict(text=f"{tx[i]} {tx[j]}", x0=x0[i], y0=min(y0[i], y0[j]), x1=x1[j], y1=max(y1[i], y1[j])))
    allw = pd.concat([words[["text", "x0", "y0", "x1", "y1"]], pd.DataFrame(pairs)], ignore_index=True) if pairs else words
    return FL.titles(allw)


def _side(words, name, y, H, W):
    """the later printing heads each name column HOME or VISITORS (1963: HOME on the left) -> 'H' / 'V' / None"""
    for r in words.itertuples():
        if name[0] <= (r.x0 + r.x1) / 2 * W <= name[1] and y - 0.01 * H <= (r.y0 + r.y1) / 2 * H <= y + 0.035 * H:
            t = _norm(r.text)
            if t.startswith("HOME"):
                return "H"
            if t.startswith("VISIT"):
                return "V"
    return None


def _groups_later(img, words, why, ink=True):
    """the 1960s-80s printing: sections by their centred TITLES, value columns coded by their own headings"""
    H, W = img.shape
    T = [t for t in _titles(words) if t[0] in LATER_ORDER or t[0] == "FUMBLES"]
    r0 = min((t[1] for t in T if t[0] == "RUSHING"), default=None)   # the team-statistics block above prints the same
    T = [t for t in T if r0 is not None and t[1] >= r0]               # words ('Punts Returned By'): from RUSHING down
    bounds = sorted([t[1] * H for t in T] + [float(r.y0 * H) for r in words.itertuples()
                                              if _norm(r.text) in ("SCORING", "FIELDGOALS") and 0.3 <= (r.x0 + r.x1) / 2 <= 0.7])
    groups, seen = [], set()
    for s, ty0, ty1 in T:
        if s not in LATER_ORDER or s in seen:
            continue
        seen.add(s)
        y = ty1 * H
        nxt = [b for b in bounds if b > y + 0.01 * H]
        y_end = (min(nxt) - 0.001 * H) if nxt else min(H - 1, y + 0.15 * H)   # 1963: TOTAL sits just above the next title
        subs = _subtables_free(img, y + 0.004 * H, y_end)
        if not subs:
            why.append((s, "no sub-table"))
            continue
        cut_subs = []
        for name, vals in subs:                      # 1972: a 'value' interval headed HOME / VISITORS is the NEXT
            for j, (a_, b_) in enumerate(vals):      # table's name column - the sub-table ends before it
                if _side(words, (a_, b_), y, H, W) is not None:
                    vals = vals[:j]
                    break
            if vals:
                cut_subs.append((name, vals))
        subs = cut_subs
        per = {"V": [], "H": []}
        for name, vals in subs:
            per[_side(words, name, y, H, W) or ("V" if (name[0] + vals[-1][1]) / 2 < W / 2 else "H")].append((name, vals))
        for panel, tabs in per.items():
            rows, tot, heads, codes = [], None, None, None
            for k_, (name, vals) in enumerate(tabs):
                got = _cut_rows(img, words, name, vals, y, y_end, True, H, W, ink=ink, last=k_ == len(tabs) - 1 and tot is None)
                if got is None:
                    continue
                cds = later_codes(s, got[2])
                if cds is None or (codes is not None and cds != codes):
                    why.append((s, panel, f"codes {cds} vs {codes}"))
                    continue
                codes = codes or cds
                rows += got[0]
                tot = got[1] if got[1] is not None else tot
                heads = heads or got[2]
            if rows and codes:
                groups.append((panel, s, rows, tot, heads, codes, _across(tabs, W)))
    return groups, (None if T else "SCORESHEET NO_TITLES")


def _fit(c, w, h, aspect):
    """a value cell into the composed column: stretched (the 1940s path, as validated) or, aspect=True, scaled to the row
    height and centred on white (the later printing's narrow TD column: a stretched '0' read as 5, a '/' 1 as 0)"""
    if not aspect or c.shape[0] == 0 or c.shape[1] == 0:
        return cv2.resize(c, (w, h), interpolation=cv2.INTER_AREA)
    nw = int(round(c.shape[1] * h / c.shape[0]))
    if nw >= w:
        return cv2.resize(c, (w, h), interpolation=cv2.INTER_AREA)
    r = cv2.resize(c, (max(1, nw), h), interpolation=cv2.INTER_AREA)
    left = (w - r.shape[1]) // 2
    return np.pad(r, ((0, 0), (left, w - r.shape[1] - left)), constant_values=255)


def _written(c):
    """where the writing of a name box begins and ends (px), without the column rules and specks; None = nothing written"""
    h, w = c.shape
    paper, dark = np.percentile(c, 75), np.percentile(c, 1)
    b = (c < paper - 0.45 * (paper - dark)).astype(np.uint8)
    m, e = max(2, int(0.14 * h)), max(3, int(0.012 * w))
    b[:m] = 0; b[h - m:] = 0; b[:, :e] = 0; b[:, w - e:] = 0
    n, _, st, _ = cv2.connectedComponentsWithStats(b, connectivity=8)
    k = [i for i in range(1, n) if st[i, 4] >= 0.012 * h * h and not (st[i, 3] >= 0.66 * h and st[i, 2] <= 0.08 * h)]
    return (min(st[i, 0] for i in k), max(st[i, 0] + st[i, 2] for i in k)) if k else None


def _name(c):
    """a name box into the composed name column. 12-28: every box was squeezed to one width; RUSHING's is twice as wide as the other
    tables', its names came out at 40% of their width and 1 in 5 was matched to a man (receiving 7 in 10). A box wider than the column
    is cut to its writing and keeps the proportions; the others stay as they were (the readers learned them so)"""
    h, w = c.shape
    at = _written(c) if min(h, w) >= 8 and w * RH > 1.15 * NW * h else None
    if at is None:
        return cv2.resize(c, (NW, RH), interpolation=cv2.INTER_AREA)
    p = int(0.35 * h); c2 = c[:, max(0, at[0] - p):min(w, at[1] + p)]
    nw = min(NW, max(1, int(round(c2.shape[1] * RH / h))))
    left = min(12, NW - nw)
    return np.pad(cv2.resize(c2, (nw, RH), interpolation=cv2.INTER_AREA), ((0, 0), (left, NW - nw - left)), constant_values=int(np.median(c)))


def compose_and_read(groups, net, aspect=False):
    """each group's rows stacked in one composed image, every column resized to one width; read as FIS sections"""
    ncol = max(len(g[5]) for g in groups)
    Wd = NW + ncol * VW
    strips, G, y = [], [], 0
    for panel, s, rows, tot, heads, codes, *_x in groups:
        y0 = y
        body = []
        for crop in rows + ([tot] if tot is not None else []):
            parts = [_name(crop[0])] + \
                    [_fit(c, VW, RH, aspect) for c in crop[1:len(codes) + 1]]
            line = np.hstack(parts)
            line = np.pad(line, ((0, 0), (0, Wd - line.shape[1])), constant_values=255)
            strips.append(line)
            body.append((y, y + RH))
            y += RH
        n = len(codes)
        G.append(dict(panel=panel, section=s, header=(y0, y0), rows=body[:len(rows)],
                      totals=body[len(rows)] if tot is not None else None,
                      cols=[(NW + i * VW, NW + (i + 1) * VW) for i in range(n)], name_col=(0, NW),
                      heads=heads, codes=codes, layout="scoresheet"))
    D = np.vstack(strips)
    C = FL.read_cells(D, G, net)
    return "OK", C, D, G


def _same(g) -> tuple:
    """two passes that cut a table alike give one candidate"""
    return tuple(c.shape + (int(c.sum()),) for r in g[2] + ([g[3]] if g[3] is not None else []) for c in r) + tuple(g[5]) + (g[3] is None,)


def candidates(img, passes):
    """every way the sheet's tables can be cut -> (the printing, [dict(side, panel, section, group, ink, fallback, nth pass)]): each OCR pass
    names other headings, and with them other tables (12-29, a 1953 sheet: 14 tables by one pass, 2 by another); the early printing's rows
    between its rules AND around the written lines; without and with the TOTALS row taken as the last ruled band (S4A)"""
    passes = [w for w in passes if len(w)]
    if not passes:
        return None, []
    img, allw = normalize(img, pd.concat([w.assign(_p=i) for i, w in enumerate(passes)], ignore_index=True))
    ws = [allw[allw._p == i].drop(columns="_p").reset_index(drop=True) for i in range(len(passes))]
    routes = [r for r in map(route, ws) if r]
    if not routes:
        return None, []
    kind = max(routes, key=lambda r: (routes.count(r), r == routes[0])); out, seen = [], set(); had = "S4A" in FL.PILOT
    try:
        for i, w in enumerate(ws):
            for ink in ((False, True) if kind == "early" else (True,)):
                for fb in (False, True):
                    (FL.PILOT.add if fb else FL.PILOT.discard)("S4A")
                    for g in (_groups_later if kind == "later" else _groups_early)(img, w, [], ink)[0]:
                        side = "L" if g[6] < 0.5 else "R"; k = (side, g[1]) + _same(g)
                        if k not in seen:
                            g = (*g[:2], [[c.copy() for c in r] for r in g[2]], g[3] and [c.copy() for c in g[3]], *g[4:])      # a crop is a view: it held its page
                            seen.add(k); out.append(dict(side=side, panel=g[0], section=g[1], group=g, ink=ink, fallback=fb, nth=i))
    finally:
        (FL.PILOT.add if had else FL.PILOT.discard)("S4A")
    return kind, out


def choose(cands, C, K):
    """one cut per side and section: the one with the most columns that add up to a printed total over 0 (as read before repaired), then the
    fewest that miss it. Where nothing adds up: the way of cutting that proved most on the rest of the sheet, then the first pass.
    C, K: every candidate read, panel = its number"""
    tot = {(str(p), c): v for p, c, v, t in zip(C.panel, C.col, pd.to_numeric(C.literal, errors="coerce"), FL.as_bool(C.total)) if t}
    n = {str(j): [0, 0, 0] for j in range(len(cands))}
    for p, c, ck in zip(K.panel, K.col, K["check"]):
        real = (tot.get((str(p), c)) or 0) > 0
        n[str(p)][0] += 2 * (ck == "PROVEN" and real) + (ck == "SOLVED" and real); n[str(p)][1] += ck in ("PROVEN", "SOLVED"); n[str(p)][2] += ck == "TOTALS_FAIL"
    ways = {}
    for j, c in enumerate(cands):
        ways[c["ink"]] = ways.get(c["ink"], 0) + n[str(j)][0] / max(1, sum(o["ink"] == c["ink"] for o in cands))
    best = {}
    for j, c in enumerate(cands):
        a = n[str(j)]
        if c["fallback"] and not a[0]:
            continue                               # a TOTALS row nobody read is believed only when something adds up to it (S4B)
        v = (a[0], -a[2], a[1], ways[c["ink"]] if not a[0] else 0, -j); k = (c["side"], c["section"])
        if k not in best or v > best[k][0]:
            best[k] = (v, j)
    return sorted(j for _, j in best.values())


GREY = 225       # the page's middle grey is under this: the paper itself is grey, not the ink on it


def on_white(img):
    """a sheet scanned on grey paper with its background divided out; None where the paper is white. 12-29: 30 plain, legible sheets of 1971-87 (paper
    at 150) gave no table at all, because the rules and the writing were looked for by fixed darkness; divided out: 14 tables, 40 columns that add up"""
    if np.median(img) >= GREY:
        return None
    s = cv2.medianBlur(cv2.resize(img, None, fx=.25, fy=.25, interpolation=cv2.INTER_AREA), 41); bg = cv2.resize(s, (img.shape[1], img.shape[0]))
    return np.clip(img.astype(np.float32) * 255 / np.maximum(bg, 1), 0, 255).astype(np.uint8)


def read_best(img, passes, net, tally=None):
    """the sheet read by its best cuts (candidates, choose) -> as read(). One side of the sheet is one team: its label is the one most of
    its tables carry"""
    kind, cs = candidates(img, passes); white = on_white(img)
    if white is not None:                          # the cuts carry their own crops: those of the grey page and of the white one stand side by side
        k, more = candidates(white, passes); kind, cs = k or kind, [dict(c, white=True) for c in more] + cs
    if not cs:
        return "SCORESHEET NO_SECTIONS", None, None, []
    Cs = []
    for a in range(0, len(cs), 40):
        part = cs[a:a + 40]
        Cs.append(compose_and_read([(str(a + j), *c["group"][1:]) for j, c in enumerate(part)], net, aspect=kind == "later")[1])
    C = pd.concat(Cs, ignore_index=True); keep = [cs[j] for j in choose(cs, C, FL.checks(C))]
    label = {}
    for side in ("L", "R"):
        v = [c["panel"] for c in cs if c["side"] == side]
        label[side] = max(sorted(set(v)), key=v.count) if v else None
    if label["L"] == label["R"]:
        label = {"L": "V", "R": "H"}
    if tally is not None:
        for c in keep:
            for k in (f"{kind} ink" if c["ink"] else f"{kind} rules", "first pass" if c["nth"] == 0 else "another pass", *(["totals fallback"] if c["fallback"] else []), *(["background taken out"] if c.get("white") else [])):
                tally[k] = tally.get(k, 0) + 1
    keep.sort(key=lambda c: (list(CODES).index(c["section"]) if c["section"] in CODES else 9, c["side"]))
    return compose_and_read([(label[c["side"]], *c["group"][1:]) for c in keep], net, aspect=kind == "later")
