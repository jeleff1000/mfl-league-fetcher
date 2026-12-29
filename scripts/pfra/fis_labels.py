"""NFL FINAL INDIVIDUAL STATISTICS form - ONE logical template bound to each page by its own typed labels (12-14, Joe:
"if you KNOW all 4 are the same template why can't we get them to BE the same template?"). Printings 1966-90 differ in
where each section sits and how many blank rows it gets; every page prints the same eight sections in the same order,
each with its header row, player rows and a TOTALS row, in two panels (visitor left, home right). So:
  sections  each panel's section labels (RUSHING ... FUMBLES) and TOTALS labels, read by the headings pass (RapidOCR,
            upright) or the census Tesseract words: a section's band runs from its label to its TOTALS row
  rows      the ruled lines inside the band (equal pitch, phase from the rules)
  columns   the vertical rules inside the band; the section's value columns are its rightmost N intervals
This module is GEOMETRY (+ a drawing for checking by eye); reading / checks / identity sit on top.

    python fis_grid/fis_labels.py draw <key> [<key> ...] --out <dir>
"""
import argparse
import re
import sys
import zlib
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

SECTIONS = {   # section -> value columns, left to right (stat codes)
    "RUSHING": ["ATT", "YDS", "AVG", "LG", "TD"],
    "PASSING": ["ATT", "COMP", "YDS", "TKD", "TD", "LG", "INT"],        # TKD cell holds 'times / yards lost'
    "PASS RECEIVING": ["NO", "YDS", "LG", "TD"],
    "INTERCEPTIONS": ["NO", "YDS", "LG", "TD"],
    "PUNTING": ["NO", "YDS", "AVG", "TB", "IN20", "LG"],
    "PUNT RETURNS": ["NO", "FC", "YDS", "LG", "TD"],
    "KICKOFF RETURNS": ["NO", "YDS", "LG", "TD"],
    "FUMBLES": ["FUM", "OWNREC", "OWNYDS", "OWNTD", "OPPREC", "OPPYDS", "OPPTD", "OUTBDS"],
}
ORDER = list(SECTIONS)
W0 = 2550


def _norm(t):
    return re.sub(r"[^A-Z ]", "", str(t).upper()).strip()


def labels(words):
    """words: (text, x0, y0, x1, y1) page fractions -> {panel: [(section | 'TOTALS', y_top, y_bottom)] top to bottom}"""
    from rapidfuzz import fuzz, process
    out = {"V": [], "H": []}
    for r in words.itertuples():
        t = _norm(r.text)
        if len(t) < 5:
            continue
        m = process.extractOne(t, ORDER + ["TOTALS"], scorer=fuzz.ratio)
        if not m or m[1] < 80:
            # a label OCR split ('PASS RECEIV', 'KICKOFF RETU'): prefix of a two-word section
            pre = [s for s in ORDER if " " in s and s.startswith(t) and len(t) >= 8]
            if not pre:
                continue
            m = (pre[0], 100)
        out["V" if (r.x0 + r.x1) / 2 < 0.5 else "H"].append((m[0], float(r.y0), float(r.y1)))
    for p in out:
        out[p] = sorted(set(out[p]), key=lambda s: s[1])
    return out


def label_x(words, section, panel, ly0):
    """the x-range (page fractions) of the section's label word read at y ly0 in the panel, or None"""
    from rapidfuzz import fuzz
    best = None
    for r in words.itertuples():
        if abs(float(r.y0) - ly0) > 0.004 or (("V" if (r.x0 + r.x1) / 2 < 0.5 else "H") != panel):
            continue
        t = _norm(r.text)
        if len(t) < 5:
            continue
        sc = fuzz.ratio(t, section)
        if sc < 80 and not (" " in section and section.startswith(t) and len(t) >= 8):
            continue
        if best is None or sc > best[0]:
            best = (sc, float(r.x0), float(r.x1))
    return None if best is None else (best[1], best[2])


def bands(lab):
    """{panel: [(section, label_top, totals_top, totals_bottom)]} - a section's TOTALS is the first TOTALS label below it
    and above the next section label (a section without one ends at the next section label)"""
    out = {}
    for p, L in lab.items():
        secs = [(s, y0, y1) for s, y0, y1 in L if s != "TOTALS"]
        tots = [(y0, y1) for s, y0, y1 in L if s == "TOTALS"]
        res = []
        for i, (s, y0, y1) in enumerate(secs):
            nxt = secs[i + 1][1] if i + 1 < len(secs) else 1.0
            t = [tt for tt in tots if y0 < tt[0] < nxt]
            res.append((s, y0, t[0][0] if t else None, t[0][1] if t else None, nxt))
        out[p] = res
    return out


_INK = {}


def _page_ink(img):
    """the page's ink, black on white, made once a page (12-29: it was made again for every box asked about, 312 times on one score sheet,
    half of the time of a page). Known by the picture's own bytes, so a picture changed in place is made anew"""
    k = (img.shape, zlib.crc32(np.ascontiguousarray(img)))
    if k not in _INK:
        b = cv2.GaussianBlur(img, (0, 0), 1.5)
        # LOCAL contrast (12-14: a 1976 page's grey rules never pass a fixed < 170 cut): a pixel is ink when it is darker
        # than its neighbourhood, plus the fixed cut for solid rules
        ad = cv2.adaptiveThreshold(b, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 31, 10)
        while len(_INK) > 1:
            _INK.pop(next(iter(_INK)))
        _INK[k] = ((b < 170) | (ad > 0)).astype(np.uint8)
    return _INK[k]


def rules(img, axis, x0, x1, y0, y1, frac=0.5, dotted=False):
    """printed rules inside a box: axis 'h' -> y positions, 'v' -> x positions (de-dithered first)"""
    bw = _page_ink(img)[y0:y1, x0:x1]
    if not bw.size:
        return []
    if axis == "h":
        # DOTTED rules (12-14: the 1978 printing rules its player rows with dots - unseen, so rows merged): close the
        # gaps along the row first, then keep only long runs
        bw = cv2.morphologyEx(bw, cv2.MORPH_CLOSE, np.ones((1, 15), np.uint8))
        m = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, max(30, (x1 - x0) // 6)), np.uint8)); prof = m.mean(1)
    else:
        if dotted:
            # DOTTED column rules (f6, 12-19: faint 1970s copies print their column rules as chains of dots - the long
            # opening erased them, 'columns: 0 rules'). A FALLBACK only: closed always, it found extra columns in
            # handwriting on good pages (188 of 708 OK sections turned WRONG on 60 pages)
            bw = cv2.morphologyEx(bw, cv2.MORPH_CLOSE, np.ones((15, 1), np.uint8))
        m = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((max(20, (y1 - y0) // 3), 1), np.uint8)); prof = m.mean(0)
    if prof.max() <= 0:
        return []
    on = prof > frac * prof.max()
    out, run = [], []
    for i, v in enumerate(on):
        if v:
            run.append(i)
        elif run:
            out.append(int(np.mean(run))); run = []
    if run:
        out.append(int(np.mean(run)))
    return [o + (y0 if axis == "h" else x0) for o in out]


def geometry(img, words, why=None):
    """-> list of sections: dict(panel, section, header=(y0,y1), rows=[(y0,y1)], totals=(y0,y1) | None, cols=[(x0,x1)]
    named by SECTIONS, name_col=(x0,x1)); empty when the page's labels give no bands. `why` (a list) collects
    (panel, section, reason) for every section not built"""
    H, W = img.shape
    lab = labels(words)
    out = []
    why = why if why is not None else []
    for p, B in bands(lab).items():
        px0, px1 = (0, W // 2 + 10) if p == "V" else (W // 2 - 10, W)
        vx = rules(img, "v", px0, px1, int(0.05 * H), int(0.95 * H), 0.3)
        # F15 (f12, 12-21; F7: 1986 GB at NO, a clean sheet): only the two rules by the page centre ran the page's full
        # height, the panel window became x 1203-1257 (54 px) and every visitor section found 'rows: 0 rules' - the
        # panel is kept at its half-page window unless the rules span >= 40% of it
        if len(vx) >= 2 and vx[-1] - vx[0] >= 0.4 * (px1 - px0):
            px0, px1 = vx[0], vx[-1]
        for s, ly0, ty0, ty1, nxt in B:
            # the window starts well above the label (12-15, 7 of 18 failing columns on 80 pages: with the label set low
            # in its header row the row's top rule fell outside an 8 px margin, no band held the label, and the FIRST
            # PLAYER ROW became the header - that player was never read)
            top = int(ly0 * H) - max(8, int(0.012 * H))
            bot = int(ty1 * H) + max(12, int(0.01 * H)) if ty1 else int(nxt * H) - 4    # (12-15) the TOTALS row's bottom rule
            hy = [y for y in rules(img, "h", px0, px1, top, bot, 0.5)]
            # column rules over the label-to-TOTALS window as before: the wider row window let rules that stop at the
            # section edge fall under the 35% profile cut (12-15: 21 of 805 sections lost their columns)
            vxs = rules(img, "v", px0, px1, int(ly0 * H) - 8,
                        int(ty1 * H) + 12 if ty1 else int(nxt * H) - 4, 0.35)
            ncol = len(SECTIONS[s])
            if len(hy) < 2:
                why.append((p, s, f"rows: {len(hy)} rules")); continue
            # value columns from the rule intervals (12-14, 1982 Bucs at Vikings rushing read one column left: a double
            # rule left of ATT made a SLIVER interval and the cut page edge lost the TD column's closing rule):
            #   slivers (< 45% of the median value-column width) are not columns; the widest interval at the left is
            #   the NAME column; one value column short at the outer edge = a cut page: closed at the median width
            iv = [(a, b) for a, b in zip(vxs, vxs[1:]) if b - a > 8]
            if len(iv) < 2:
                # f6: no columns from the plain search - the column rules may be DOTTED (faint 1970s copies): retry
                # closing the dots (only here, never where the plain search found columns)
                vxs = rules(img, "v", px0, px1, int(ly0 * H) - 8, int(ty1 * H) + 12 if ty1 else int(nxt * H) - 4,
                            0.35, dotted=True)
                iv = [(a, b) for a, b in zip(vxs, vxs[1:]) if b - a > 8]
            if len(iv) < 2:
                why.append((p, s, f"columns: {len(vxs)} rules")); continue
            wide = max(range(len(iv)), key=lambda i: iv[i][1] - iv[i][0])
            name_iv = iv[wide] if wide <= 1 else None
            val = iv[wide + 1:] if name_iv else iv
            # the section's LABEL is printed in the name column (12-15: where the page-edge rule was not found the panel
            # began at the first value column's rule, the widest early interval was a VALUE column and every column
            # shifted): the interval holding the label is the name column; a label left of every interval = the name
            # column's left rule unseen, every interval is a value column
            lx = label_x(words, s, p, ly0)
            if lx is not None:
                lxc = (lx[0] + lx[1]) / 2 * W
                hold = [i for i, (a, b) in enumerate(iv) if a <= lxc <= b]
                if hold:
                    name_iv, val = iv[hold[0]], iv[hold[0] + 1:]
                elif lxc < iv[0][0]:
                    # the name column's left rule was not seen inside the panel: look for it just LEFT of the label,
                    # up to 80 px past the panel's own edge (f6, 12-19: on the right-hand panel that rule often sits a
                    # few px left of the page's middle, outside the panel's search; the column then began at the
                    # label and names were cut to '...NING' - 27,954 such rows were named 60% vs 80%); else, as
                    # before, the label's left edge
                    left = int(lx[0] * W) - 10
                    lr = [x for x in rules(img, "v", max(0, min(left - 300, px0 - 80)), left, int(ly0 * H) - 8,
                                           int(ty1 * H) + 12 if ty1 else int(nxt * H) - 4, 0.35) if x < left - 20]
                    name_iv, val = (min(lr[-1] if lr else left, iv[0][0] - 1), iv[0][0]), iv
            med = float(np.median([b - a for a, b in val])) if val else 0
            val = [(a, b) for a, b in val if b - a >= 0.45 * med]
            if not val:
                why.append((p, s, "columns: no value intervals")); continue
            # rows: bands between consecutive rules below the header row; the TOTALS row is the band holding its label
            bnds = [(a, b) for a, b in zip(hy, hy[1:]) if b - a > 0.006 * H]
            if not bnds:
                why.append((p, s, "rows: no bands")); continue
            # the HEADER is the band holding the section's label (12-14, 1982 Vikings passing: the rule under the
            # header row was missed, the header band swallowed the one passer's row and his values were never read);
            # a band much taller than the section's rows holds a missed rule: split at the row height
            lc = (ly0 * H + 4)
            hi = next((i for i, (a, b) in enumerate(bnds) if a - 6 <= lc <= b + 6), None)
            # the ROW HEIGHT from the low end of the band heights (merged bands must not set it: with most rules missed the
            # median band was itself a merge and nothing split)
            hts = [b - a for a, b in bnds if b - a >= 0.012 * H]
            med = float(np.percentile(hts, 25)) if len(hts) > 2 else float(min(b - a for a, b in bnds))
            fixed = []
            for i, (a, b) in enumerate(bnds):
                r = (b - a) / med if med > 0 else 1
                # the HEADER band is split only when it holds a whole extra row (>= 1.75 rows): a header of two-line
                # column labels (FUMBLES 'OWN REC.', PASSING 'TKD YDS' / 'Had Int') is ~1.5 rows tall and its lower
                # half was read as a player row (12-15: '411' from 'FUM.')
                n = int(r + 0.25) if i == hi else int(round(r))
                if n >= 2:
                    step = (b - a) / n
                    fixed += [(int(a + k * step), int(a + (k + 1) * step)) for k in range(n)]
                else:
                    fixed.append((a, b))
            bnds = fixed
            hi2 = next((i for i, (a, b) in enumerate(bnds) if a - 6 <= lc <= b + 6), None)
            if hi2 is not None:
                header, body = bnds[hi2], bnds[hi2 + 1:]
            elif lc < bnds[0][0]:
                # the label sits above every band (its header row's top rule not found): the header is the strip above
                # the first band and EVERY band is a player row - never the first player row as the header
                header, body = (max(0, int(ly0 * H) - 8), bnds[0][0]), bnds
            else:
                why.append((p, s, "rows: the label is in no band")); continue
            # a SHORT band right under the header is the header's own second line (12-15: FUMBLES prints 'OWN' / 'OPP.'
            # over REC. YDS. TD with a rule beneath - a 24 px strip under a 54 px row height became a 'player row')
            # ... and so is a band under it holding the section's printed column HEADINGS (12-15: a rule inside a
            # PUNT RETURNS header row left its 31 px lower half - 'NO. FC YARDS LG. TD' - as a 'player row')
            while body and (body[0][1] - body[0][0] < 0.6 * med or
                            _heading_tokens(words, s, px0, px1, body[0], H, W) >= 2):
                header, body = (header[0], body[0][1]), body[1:]
            totals = None
            if ty0 is not None:
                tc = (ty0 + ty1) / 2 * H
                t = [bb for bb in body if bb[0] - 6 <= tc <= bb[1] + 6]
                if t:
                    totals = t[0]; body = [bb for bb in body if bb[1] <= totals[0] + 2]
            elif ty0 is None and body and nxt < 1.0:
                # no TOTALS label read: every section of this form ENDS with its TOTALS row - the last band above the
                # next section's label
                totals = body[-1]; body = body[:-1]
            if not body and totals is None:
                why.append((p, s, "rows: no player rows and no TOTALS row")); continue
            # the FIRST value column merged into the name column (its rule unseen; 12-19: 8.4% of sections WRONG, most
            # starting one column late - PUNT RETURNS at FC, PASS RECEIVING at YARDS, RUSHING at NET YARDS): the first
            # code's printed heading inside the name interval cuts it off as its own column (f5: an OCR digit for a
            # letter in that heading - 'AT7.' - still names it)
            carved = []
            if name_iv is not None:
                first = SECTIONS[s][0]
                inn = [(x0 * W, x1 * W) for t, x0, y0, x1, y1 in words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                       if header[0] - 4 <= (y0 + y1) / 2 * H <= header[1] + 4 and name_iv[0] + 8 < (x0 + x1) / 2 * W < name_iv[1]
                       and any(_clean_tok(tok, v) for tok in _tokens(t) for v in HEAD_VOCAB[first])]
                if inn and val:
                    wmed0 = float(np.median([b - a for a, b in val]))
                    cut = int(max(name_iv[0] + 40, (inn[-1][0] + inn[-1][1]) / 2 - wmed0 / 2))
                    if cut < name_iv[1] - 0.5 * wmed0:
                        val = [(cut, name_iv[1])] + val; name_iv = (name_iv[0], cut)
                        carved = [((a + b) / 2, a, b, first) for a, b in inn[-1:]]
            # the value COLUMNS, placed by the typed column headings in the header band (12-15), collected over the FINAL
            # value intervals (f5, 12-19: collected before the cut above, a carved interval saw only its first heading -
            # 'NET YARDS' behind 'ATT' in the same carved interval was never split and every column read one place off)
            hw = [((x0 + x1) / 2 * W, x0 * W, x1 * W, str(t)) for t, x0, y0, x1, y1 in
                  words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                  if header[0] - 4 <= (y0 + y1) / 2 * H <= header[1] + 4 and val[0][0] - 4 <= (x0 + x1) / 2 * W <= val[-1][1] + 4]
            cols = _cols_by_headings(val, ncol, sorted(hw + carved), W, SECTIONS[s])
            if cols is None:
                why.append((p, s, f"columns: {len(val)} value intervals for {ncol}")); continue
            name_col = (name_iv[0], cols[0][0]) if name_iv else (px0, cols[0][0])
            # the heading words read over each chosen column (its proof of NAME: heading_check)
            heads = [" ".join(str(t) for t, x0, y0, x1, y1 in words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                              if header[0] - 4 <= (y0 + y1) / 2 * H <= header[1] + 4 and a <= (x0 + x1) / 2 * W <= b)
                     for a, b in cols]
            out.append(dict(panel=p, section=s, header=header, rows=body, totals=totals, cols=cols, name_col=name_col,
                            heads=heads))
    return out


def _anchors(words):
    """{panel: {'<section>|L': (y0 frac, x0 frac | None), '<section>|T': (its TOTALS label y0 frac, None)}}"""
    out = {}
    for p, L in labels(words).items():
        d, cur = {}, None
        for s, y0, y1 in L:
            if s == "TOTALS":
                if cur is not None and f"{cur}|T" not in d:
                    d[f"{cur}|T"] = (y0, None)
            else:
                lx = label_x(words, s, p, y0)
                d[f"{s}|L"] = (y0, lx[0] if lx else None); cur = s
        out[p] = d
    return out


def _yfit(ra, pa):
    """F15 (12-20): the panel's y registration over EVERY label both pages show (section labels + TOTALS labels):
    page y = a * reference y + b. F7's sample (30 pages): 55 refused sections had no label of their own on the page
    (OCR missed the word) while the panel's other labels were there - the form is one printing, so the panel's labels
    place it. One misplaced label (a section name read elsewhere) is dropped once; None unless >= 3 labels agree
    (median residual <= 0.4% of the page height) at a plausible scale."""
    ks = [k for k in ra if k in pa and ra[k][0] is not None and pa[k][0] is not None]
    if len(ks) < 3:
        return None
    x = np.array([ra[k][0] for k in ks], float); y = np.array([pa[k][0] for k in ks], float)
    if np.ptp(x) <= 0:
        return None
    a, b = np.polyfit(x, y, 1)
    r = np.abs(a * x + b - y)
    if len(ks) >= 4 and r.max() > 0.006:
        keep = r < r.max()
        a, b = np.polyfit(x[keep], y[keep], 1); r = np.abs(a * x[keep] + b - y[keep])
    if not 0.8 <= a <= 1.25 or float(np.median(r)) > 0.004:
        return None
    return float(a), float(b)


def _heading_shift(cols, codes, uniq, hw, span=3.0, step=4):
    """F15 (12-20): the column placement by the section labels can sit more than a column off (F7: 1986 GB-NO, visitor
    RUSHING placed 170 px left of its printed headings - the label's place relative to the columns differs between
    printings), so no heading lies within 0.9 of a column width of its first placement and the section was refused.
    Search the one shift (within `span` column widths) that puts the most UNIQUE column headings over their columns;
    ties -> the smallest shift. -> [(column index, heading x)] (>= 2 headings) or []"""
    if not uniq or not cols:
        return []
    wm = float(np.median([b - a for a, b in cols]))
    mt = {c: [x for x, t in hw if any(_clean_tok(tok, v) for tok in _tokens(t) for v in HEAD_VOCAB[c])] for c in uniq}
    best = None
    for d in range(-int(span * wm), int(span * wm) + 1, step):
        hits = []
        for c in uniq:
            j = codes.index(c); a, b = cols[j]; m = (a + b) / 2 + d
            cand = [x for x in mt[c] if abs(x - m) <= 0.5 * (b - a)]
            if cand:
                hits.append((j, min(cand, key=lambda x: abs(x - m))))
        k = (len(hits), -abs(d))
        if len(hits) >= 2 and (best is None or k > best[0]):
            best = (k, hits)
    return best[1] if best else []


def geometry_registered(img, words, geo, skip=(), why=None):
    """f8 (12-20, form processing: a known printed form read at known box positions). The standard FIS form is ONE
    printing 1960-90 (column edges within 2% of the section span, printed rows fixed per section); a reference page
    whose 16 sections the rule geometry built and whose 66 columns its printed totals proved (geo = fis_ref_geom.json)
    gives the box map, and each page is REGISTERED to it by its printed labels: per panel, x by the section labels'
    left edges (scale + shift, >= 2 labels); per section, y by its label and its TOTALS label (else the next section's
    label), scale within 0.8-1.25. Builds only sections not in `skip` (the rule geometry, where it works, is the more
    precise: 1,414 vs 970 columns proven on 1,925 sections both built, 80 pages) - on sections the rule geometry could
    not build, 639 of 1,189 columns proved (80 pages). -> sections (layout 'registered', heads for heading_check)"""
    H, W = img.shape
    why = why if why is not None else []
    RA, PA = geo["anchors"], _anchors(words)
    W0g, PH = float(geo["W0"]), float(geo["ph"])
    out = []
    for p in ("V", "H"):
        ra, pa = RA.get(p, {}), PA.get(p, {})
        xs = [(ra[f"{s}|L"][1], pa[f"{s}|L"][1]) for s in ORDER if f"{s}|L" in ra and f"{s}|L" in pa
              and ra[f"{s}|L"][1] is not None and pa[f"{s}|L"][1] is not None]
        if len(xs) < 2:
            why.append((p, "-", "registered: < 2 section labels placed")); continue
        ax, bx = np.polyfit([a for a, b in xs], [b for a, b in xs], 1)
        yf = _yfit(ra, pa)                                  # F15 (f12): a section whose own label was not read
        for i, s in enumerate(ORDER):
            if (p, s) in skip:
                continue
            ref = geo["sections"].get(f"{p}|{s}")
            if ref is None or f"{s}|L" not in ra or (f"{s}|L" not in pa and yf is None):
                why.append((p, s, "registered: no label")); continue
            r0 = ra[f"{s}|L"][0]
            p0 = pa[f"{s}|L"][0] if f"{s}|L" in pa else yf[0] * r0 + yf[1]
            if f"{s}|T" in ra and f"{s}|T" in pa:
                r1, p1 = ra[f"{s}|T"][0], pa[f"{s}|T"][0]
            else:
                nx = next((t for t in ORDER[i + 1:] if f"{t}|L" in ra and f"{t}|L" in pa), None)
                if nx is not None:
                    r1, p1 = ra[f"{nx}|L"][0], pa[f"{nx}|L"][0]
                elif yf is not None and f"{s}|T" in ra:
                    r1 = ra[f"{s}|T"][0]; p1 = yf[0] * r1 + yf[1]
                else:
                    why.append((p, s, "registered: no second anchor")); continue
            sy = (p1 - p0) / (r1 - r0) if r1 != r0 else 0
            if not 0.8 <= sy <= 1.25:
                why.append((p, s, "registered: scale off")); continue
            fy = lambda v: int(round((p0 + (v / PH - r0) * sy) * H))           # noqa: E731
            fx = lambda v: int(round((ax * (v / W0g) + bx) * W))               # noqa: E731
            cols = [(fx(a), fx(b)) for a, b in ref["cols"]]
            rows = [(fy(a), fy(b)) for a, b in ref["rows"]]
            totals = (fy(ref["totals"][0][0]), fy(ref["totals"][0][1])) if ref["totals"] else None
            hy0, hy1 = int(round(p0 * H)) - 12, rows[0][0] + 4
            hw = [((a0 + a1) / 2 * W, str(t)) for t, a0, b0, a1, b1 in words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                  if hy0 <= (b0 + b1) / 2 * H <= hy1]
            # x by the COLUMN HEADINGS (each printed heading sits over its column; 12-20: by the section labels alone,
            # 253 of 421 proven columns on pages the rules failed sat under ANOTHER column's heading): each code named by
            # a unique word of its own vocabulary nearest its first placement -> scale + shift of the reference column
            # centres onto the heading words (>= 2 codes; 1 code: shift only)
            codes = SECTIONS[s]
            uniq = [c for c in codes if sum(1 for d in codes if set(HEAD_VOCAB[d]) & set(HEAD_VOCAB[c])) == 1]
            pairs = []
            for c in uniq:
                j = codes.index(c); a, b = cols[j]; w = b - a
                cand = [x for x, t in hw if abs(x - (a + b) / 2) <= 0.9 * w
                        and any(_clean_tok(tok, v) for tok in _tokens(t) for v in HEAD_VOCAB[c])]
                if cand:
                    pairs.append(((ref["cols"][j][0] + ref["cols"][j][1]) / 2, min(cand, key=lambda x: abs(x - (a + b) / 2))))
            if len(pairs) < 2:                              # F15 (f12): placement more than a column off
                pairs = [((ref["cols"][j][0] + ref["cols"][j][1]) / 2, x) for j, x in _heading_shift(cols, codes, uniq, hw)] or pairs
            if len(pairs) >= 2 and max(r for r, _ in pairs) - min(r for r, _ in pairs) > 0:
                kx, cx = np.polyfit([r for r, _ in pairs], [q for _, q in pairs], 1)
                if 0.85 * ax * W / W0g <= kx <= 1.15 * ax * W / W0g:
                    cols = [(int(round(kx * a + cx)), int(round(kx * b + cx))) for a, b in ref["cols"]]
            elif len(pairs) == 1:
                r, q = pairs[0]; d = q - (ax * (r / W0g) + bx) * W
                cols = [(int(round(a + d)), int(round(b + d))) for a, b in cols]
            heads = [" ".join(t for x, t in hw if xa <= x <= xb) for xa, xb in cols]
            # stands only on POSITIVE heading evidence (the titled lesson: a column shifted by one keeps its own total)
            mine = sum(1 for code, h in zip(codes, heads) if any(_clean_tok(tok, v) for tok in _tokens(h) for v in HEAD_VOCAB[code]))
            if mine < 2 or heading_check(s, heads).startswith("WRONG"):
                why.append((p, s, f"registered: headings confirm {mine}")); continue
            out.append(dict(panel=p, section=s, header=(hy0, hy1), rows=rows, totals=totals, cols=cols,
                            name_col=(fx(ref["nx0"]), cols[0][0]), heads=heads, layout="registered"))
    return out


def _heading_tokens(words, section, x0, x1, band, H, W):
    """how many clean column-heading tokens of `section` (HEAD_VOCAB) lie in a band (y0, y1) px between x0 and x1"""
    n = 0
    vocab = {v for c in SECTIONS[section] for v in HEAD_VOCAB[c]}
    for t, a, b, c, d in words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False):
        if band[0] <= (b + d) / 2 * H <= band[1] and x0 <= (a + c) / 2 * W <= x1:
            n += sum(1 for tok in _tokens(t) if any(tok.startswith(v) and len(tok) <= len(v) + 2 for v in vocab))
    return n


def _cols_by_headings(val, ncol, hw, W, codes=None):
    """the section's ncol value columns from its rule intervals `val` (left to right) and the typed column headings
    `hw` [(x centre, x0, x1) px] read in its header band (12-15, failing columns read by eye: a faint or dithered rule
    missed between NO. and YARDS merged two columns, and an interval beyond the last column took the rightmost slot -
    every column one place off):
      1. an interval at least 1.6x the median width holding two headings set clearly apart (centres > 0.6 median
         width, no overlap) is two columns: cut midway between them ('NET / YARDS', 'OWN / REC.' stack; 'IN 20' is close)
      2. one interval short at the outer edge = a cut page: closed at the median width (as before)
      3. the ncol consecutive intervals whose headings NAME the most of their columns (HEAD_VOCAB; 12-15: by presence
         alone a window pushed right past an unread 'NO.' / 'FUM.' tied the true one and the rightmost won - 77 of 798
         sections misplaced); then the most headings; then the rightmost, as before
    hw: [(x centre, x0, x1[, text])]; codes: the section's column codes (for the text match)
    -> [(x0, x1)] * ncol, or None"""
    wmed = float(np.median([b - a for a, b in val]))
    out = []
    for a, b in val:
        inside = [w for w in hw if a <= w[0] <= b]
        cuts = []
        if b - a >= 1.6 * wmed:
            for l, r in zip(inside, inside[1:]):
                if r[0] - l[0] > 0.6 * wmed and r[1] > l[2]:
                    cuts.append(int((l[2] + r[1]) / 2))
        edges = [a] + cuts + [b]
        out += list(zip(edges, edges[1:]))
    if len(out) == ncol - 1:
        wd = int(np.median([b - a for a, b in out]))
        out = out + [(out[-1][1], min(W - 1, out[-1][1] + wd))]
    if len(out) < ncol:
        return None
    has = [any(a <= w[0] <= b for w in hw) for a, b in out]
    toks = [[t for w in hw if a <= w[0] <= b and len(w) > 3 for t in _tokens(w[3])] for a, b in out]

    def named(i):
        if not codes:
            return 0
        return sum(1 for j, code in enumerate(codes)
                   if any(any(_starts(t, v) for v in HEAD_VOCAB[code]) for t in toks[i + j]))
    best = max(range(len(out) - ncol + 1), key=lambda i: (named(i), sum(has[i:i + ncol]), i))
    return out[best:best + ncol]


HEAD_VOCAB = {"ATT": ("ATT",), "COMP": ("COMP", "CMP"), "YDS": ("YARD", "YDS", "NET"), "AVG": ("AVG", "AVE"),
              "LG": ("LG", "LONG", "GAIN"), "TD": ("TD",), "INT": ("INT", "HAD"), "TKD": ("TKD", "YDS"), "NO": ("NO",),
              "FC": ("FC", "FAIR"), "TB": ("TB",), "IN20": ("IN", "20"), "FUM": ("FUM",), "OWNREC": ("OWN", "REC"),
              "OWNYDS": ("YDS", "YARD"), "OWNTD": ("TD",), "OPPREC": ("OPP", "REC"), "OPPYDS": ("YDS", "YARD"),
              "OPPTD": ("TD",), "OUTBDS": ("OUT", "BDS"), "OWNLG": ("LG", "LONG"), "OPPLG": ("LG", "LONG"),
              "YLOST": ("LOST",), "BLK": ("BLKD", "BLK"), "FTD": ("TD",), "YGAIN": ("GAIN", "YDS", "YG"), "PCT": ("PCT",)}      # f7: the 1960s printing's own columns

# f7 (12-20): the 1960s NFL printing (form types 7 / 62, 1962-68 - the team sheet's lower half and the second page):
# each section's TITLE is printed ACROSS the page over BOTH teams' tables ('INDIVIDUAL RUSHING', 'PASS RECEIVING'),
# each team's table is headed PLAYER + its columns (home team left), a TOTALS row is labelled in the name column where
# the form prints one. Its column orders (read off the forms: Super Bowl I's sheet, 1964-67 second pages):
TITLED = {"RUSHING": ["ATT", "YDS", "AVG", "LG", "YLOST", "TD"],
          "PASSING": ["ATT", "COMP", "YDS", "LG", "TD", "INT", "TKD"],          # Yd. L. Att. = times / yards lost
          "PASS RECEIVING": ["NO", "YDS", "LG", "TD"],
          "PUNTING": ["NO", "YDS", "AVG", "BLK", "LG"],
          "PUNT RETURNS": ["NO", "YDS", "LG", "FC", "TD"],
          "KICKOFF RETURNS": ["NO", "YDS", "LG", "TD"],
          "INTERCEPTIONS": ["NO", "YDS", "LG", "TD"],
          "FUMBLES": ["FUM", "OWNREC", "OWNYDS", "OPPREC", "OPPYDS", "FTD"]}   # Yds. Adv. / Yds. Ret'd; one TD column


# the 1960s printing's own heading words (f7 readings, 12-20): PASSING 'Yds. Gain' (often read 'Gain' alone - the
# standard vocabulary's LG word), 'Yd. L. Att.' over times / yards lost, RUSHING 'Yds. Lost' (OCR 'Loet', 'Last', 'iost')
# TKD + "ATT" (12-21): the titled printing heads its LAST passing column 'Yd. L. Att.' (yards lost attempting to pass) and
# OCR often keeps only 'Att.' - read as the ATT column's name, 165 of 174 'WRONG TKD' sections in 1,401 f12 pages were this
# printing, and those sections' columns prove like the OK ones (162 / 224 checked vs 736 / 1,031): the flag was the
# vocabulary, not a shift. A one-place shift still shows INT's heading ('Had Int') over TKD.
TITLED_VOCAB = {**HEAD_VOCAB, "YDS": HEAD_VOCAB["YDS"] + ("GAIN",), "TKD": HEAD_VOCAB["TKD"] + ("YD", "ATT"),
                "YLOST": ("LOST", "LOS", "LOE", "LAS", "IOS")}


def codes_of(s):
    """a built section's column codes: its own (a titled printing) or the standard form's"""
    return s.get("codes") or SECTIONS[s["section"]]


def titles(words):
    """section titles printed across the page: a word / line whose text is a section name (after a short prefix such
    as INDIVIDUAL), centred on the page (x centre 0.3-0.7) -> [(section, y0, y1)] top to bottom"""
    from rapidfuzz import fuzz
    out = []
    for r in words.itertuples():
        t = _norm(r.text)
        if len(t) < 6 or not 0.3 <= (r.x0 + r.x1) / 2 <= 0.7:
            continue
        for s in sorted(ORDER, key=len, reverse=True):
            extra = len(t.replace(" ", "")) - len(s.replace(" ", ""))
            sc = fuzz.ratio(s, t) if extra <= 0 else fuzz.partial_ratio(s, t)
            if sc >= 88 and extra <= 12:
                out.append((s, float(r.y0), float(r.y1))); break
    return sorted(set(out), key=lambda x: x[1])


def _word_hits(words, target, y0, y1, H, min_score=80):
    """words matching `target` (fuzzy) with their centre between y0 and y1 px -> [(x centre px fraction, y centre px)]"""
    from rapidfuzz import fuzz
    return [((r.x0 + r.x1) / 2, (r.y0 + r.y1) / 2 * H) for r in words.itertuples()
            if y0 <= (r.y0 + r.y1) / 2 * H <= y1 and fuzz.ratio(_norm(r.text), target) >= min_score]


TITLED_ORDER = ["RUSHING", "PASSING", "PASS RECEIVING", "PUNTING", "PUNT RETURNS", "KICKOFF RETURNS", "INTERCEPTIONS",
                "FUMBLES"]          # the printing's section order down its two pages (team sheet lower half, then page 2)


def name_headers(ys, T, H):
    """header rows (y px, top to bottom) -> their section names: the title printed just above (within 5% of the page
    height); a header whose title went unread is named by TITLED_ORDER only when the unnamed headers between two named
    ones are exactly the sections the order puts there (else it stays None - never guessed)"""
    names = []
    for y in ys:
        t = [ts for ts, ty0, ty1 in T if 0 <= y - ty1 * H <= 0.05 * H]
        names.append(t[-1] if t else None)
    idx = [TITLED_ORDER.index(n) if n in TITLED_ORDER else None for n in names]
    known = [k for k, v in enumerate(idx) if v is not None]
    for a_, b_ in zip(known, known[1:]):
        gap = list(range(a_ + 1, b_))
        if gap and idx[b_] - idx[a_] - 1 == len(gap):
            for j, k in enumerate(gap):
                names[k] = TITLED_ORDER[idx[a_] + 1 + j]
    # 12-26: the unnamed run ABOVE the first named header (and below the last) takes the sections the order puts right
    # there - the printing never skips a section. Page 2 of the 1964-67 printing prints PASS RECEIVING on its top line
    # beside the teams and date (OCR reads it as part of that line), so its first header was never named and the
    # page's biggest section went unread (28 header rows on 40 sampled pages)
    if known:
        f, l_ = known[0], known[-1]
        if 0 < f <= idx[f]:
            for k in range(f):
                names[k] = TITLED_ORDER[idx[f] - f + k]
        tail = len(names) - 1 - l_
        if 0 < tail <= len(TITLED_ORDER) - 1 - idx[l_]:
            for j in range(tail):
                names[l_ + 1 + j] = TITLED_ORDER[idx[l_] + 1 + j]
    return names


def geometry_titled(img, words, why=None):
    """the 1960s printing's sections (TITLED) -> the same section dicts as geometry() (+ 'codes'); panel 'V' = the LEFT
    table, 'H' = the right (a position tag, as in geometry(); identity decides the teams). Driven by the HEADER ROWS
    (PLAYER words, OCR reads them on one side or both): a header row is named by the title just above it; one whose
    title went unread takes its name from TITLED_ORDER when the unnamed headers between two named ones are exactly the
    sections the order puts there. Body rows run to the next header's title row; a TOTALS row ends a section."""
    H, W = img.shape
    why = why if why is not None else []
    T = titles(words)
    pl = sorted(_word_hits(words, "PLAYER", 0, H, H), key=lambda p: p[1])
    hdr = []                                        # header rows: PLAYER words within 1% of the page height
    for x, y in pl:
        if hdr and abs(y - hdr[-1][-1][1]) <= 0.01 * H:
            hdr[-1].append((x, y))
        else:
            hdr.append([(x, y)])
    # a title read with no PLAYER words under it (OCR missed both): its header row is the band just below the title
    for ts, ty0, ty1 in T:
        if not any(0 <= min(p[1] for p in g) - ty1 * H <= 0.05 * H for g in hdr):
            hdr.append([(0.5, ty1 * H + 0.012 * H)])
    hdr.sort(key=lambda g: min(p[1] for p in g))
    if not hdr:
        why.append(("-", "-", "titled: no PLAYER header rows")); return []
    hy_all = [y for y in rules(img, "h", int(0.02 * W), int(0.98 * W), 0, H, 0.5)]
    bands_all = [(a, b) for a, b in zip(hy_all, hy_all[1:]) if b - a > 0.006 * H]
    names = name_headers([min(p[1] for p in g) for g in hdr], T, H)
    y_first = min(min(p[1] for p in g) for g in hdr)          # (a title with no PLAYER word read: pl may be empty)
    mid = [x for x in rules(img, "v", int(0.42 * W), int(0.58 * W), int(y_first), H - 1, 0.35)]
    divider = min(mid, key=lambda x: abs(x - W / 2)) if mid else W // 2
    out, seen = [], set()
    for k, g in enumerate(hdr):
        s = names[k]
        if s is None or s not in TITLED:
            why.append(("-", str(s), "titled: header row not named")); continue
        if s in seen:                                   # one section of a name per page (cells are keyed by it)
            why.append(("-", s, "titled: a second header row of the same name")); continue
        seen.add(s)
        y = min(p[1] for p in g)
        hi = next((j for j, (a_, b_) in enumerate(bands_all) if a_ - 6 <= y <= b_ + 6), None)
        if hi is None:
            why.append(("-", s, "titled: PLAYER in no band")); continue
        header = bands_all[hi]
        stop = min(p[1] for p in hdr[k + 1]) if k + 1 < len(hdr) else H
        nxt = [j for j, (a_, b_) in enumerate(bands_all) if a_ - 6 <= stop <= b_ + 6]
        last = (nxt[0] - 1) if nxt else len(bands_all)          # the band above the next header holds its title
        body = [bb for bb in bands_all[hi + 1:last] if bb[1] <= stop]
        tot = _word_hits(words, "TOTALS", header[1], stop, H)
        totals = None
        if tot:
            ty = min(t[1] for t in tot)
            tb = [bb for bb in body if bb[0] - 6 <= ty <= bb[1] + 6]
            if tb:
                totals = tb[0]; body = [bb for bb in body if bb[1] <= totals[0] + 2]
        if not body and totals is None:
            why.append(("-", s, "titled: no rows")); continue
        y_end = (totals or body[-1])[1]
        codes = TITLED[s]

        def _tables(dotted):
            vxs = sorted(set([0] + rules(img, "v", 0, W, header[0], y_end, 0.35, dotted=dotted) + [W - 1]))
            iv = [(a_, b_) for a_, b_ in zip(vxs, vxs[1:]) if b_ - a_ > 8]
            # 12-26: the SECTION's own divider (its rule nearest mid-page) and each interval sided by its MIDPOINT. The
            # page divider is a rule running the whole height below the first header; on the 1964-67 printing the
            # double divider stops at every section title, so none was found and W / 2 cut the right table's PLAYER
            # interval (1222-1690) out of it - its next column was taken as the names: '3 value intervals for 5' on
            # 86 right-hand tables of 40 sampled pages
            # f17 (12-26): ONLY when the page divider was not found. Where it was, the page's own rule stands (f16 used
            # the section's rule nearest mid-page everywhere: a left table running past 0.42 W had one of its own column
            # rules taken for the divider and was cut in two - 218 proven columns lost on 108 pages)
            if mid and "F17" in PILOT:        # pilot-gated until measured (production = f16)
                return [v for v in iv if v[1] <= divider + 4], [v for v in iv if v[0] >= divider - 4]
            sd = [x for x in vxs if 0.42 * W <= x <= 0.58 * W]
            dv = min(sd, key=lambda x: abs(x - W / 2)) if sd else divider
            return [v for v in iv if (v[0] + v[1]) / 2 <= dv], [v for v in iv if (v[0] + v[1]) / 2 > dv]
        tabs = _tables(False)
        if any(len(t) < len(codes) for t in tabs):       # faint copies: the column rules as chains of dots (as geometry)
            td = _tables(True)
            tabs = tuple(d if len(t) < len(codes) and len(d) > len(t) else t for t, d in zip(tabs, td))
        for panel, tab in (("V", tabs[0]), ("H", tabs[1])):
            if len(tab) < 2:
                why.append((panel, s, "titled: no table")); continue
            ni = max(range(min(2, len(tab))), key=lambda j: tab[j][1] - tab[j][0])     # PLAYER: the widest early interval
            name_iv, val = tab[ni], tab[ni + 1:]
            if val:
                m2 = float(np.median([b_ - a_ for a_, b_ in val]))
                val = [(a_, b_) for a_, b_ in val if b_ - a_ >= 0.45 * m2]
            if not val:
                why.append((panel, s, "titled: no value intervals")); continue
            hw = [((x0 + x1) / 2 * W, x0 * W, x1 * W, str(t)) for t, x0, y0, x1, y1 in
                  words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                  if header[0] - 4 <= (y0 + y1) / 2 * H <= header[1] + 4 and val[0][0] - 4 <= (x0 + x1) / 2 * W <= val[-1][1] + 4]
            cols = val if len(val) == len(codes) else _cols_by_headings(val, len(codes), sorted(hw), W, codes)
            if cols is None:
                why.append((panel, s, f"titled: {len(val)} value intervals for {len(codes)}")); continue
            heads = [" ".join(str(t) for t, x0, y0, x1, y1 in words[["text", "x0", "y0", "x1", "y1"]].itertuples(index=False)
                              if header[0] - 4 <= (y0 + y1) / 2 * H <= header[1] + 4 and a_ <= (x0 + x1) / 2 * W <= b_)
                     for a_, b_ in cols]
            out.append(dict(panel=panel, section=s, header=header, rows=body, totals=totals, cols=cols,
                            name_col=(name_iv[0], cols[0][0]), heads=heads, codes=codes))
    return out


def _tokens(text):
    """OCR words -> tokens: punctuation dropped WITHOUT splitting ('L.G.' -> LG; 'COMP.YAADS' stays one merged token)"""
    return [t for t in re.sub(r"[^A-Z0-9 ]", "", str(text).upper()).split() if t]


_OCR_DIGIT = str.maketrans({"0": "O", "1": "I", "5": "S", "7": "T", "8": "B"})


def _deconfuse(tok):
    """an OCR digit read for a letter inside a word ('AT7' -> 'ATT', f5 12-19); a token with no letter stays ('20')"""
    return tok.translate(_OCR_DIGIT) if any(ch.isalpha() for ch in tok) else tok


def _starts(tok, v):
    return tok.startswith(v) or _deconfuse(tok).startswith(v)


def _clean_tok(tok, v):
    """the heading word itself (at most 2 letters of noise), an OCR digit for a letter allowed"""
    return len(tok) <= len(v) + 2 and _starts(tok, v)


def heading_check(section, heads, codes=None, vocab=None):
    """the column NAMES against the headings read over them (12-15: a whole column read one place off still adds up to
    its own printed total - the totals proof cannot see it). A column is WRONG when its heading words name another
    column of the section and none of its own; unread headings are no evidence.
    -> 'OK' | 'UNREAD' (no column's heading read) | 'WRONG <col>'"""
    codes = codes or SECTIONS[section]
    V = vocab or HEAD_VOCAB
    seen = 0
    for code, h in zip(codes, heads):
        toks = _tokens(h)
        if not toks:
            continue
        seen += 1
        # its OWN name anywhere in a token (OCR merges neighbours: 'TDLG.' over LG, 'COMP.YAADS' over YARDS); ANOTHER
        # column's name only as a clean token (the word itself, at most 2 letters of noise)
        mine = any(any(v in t for v in V[code]) for t in toks)
        other = any(any(t.startswith(v) and len(t) <= len(v) + 2 for v in V[c]) for c in codes if c != code
                    for t in toks)
        if other and not mine:
            return f"WRONG {code}"
    return "OK" if seen else "UNREAD"


PILOT = set()       # FIS checklist pilots switched on for this run (fis_labels_worker --pilot); empty in production

ADDITIVE = {"ATT", "YDS", "TD", "COMP", "INT", "NO", "FC", "TB", "IN20", "FUM", "OWNREC", "OWNYDS", "OWNTD", "OPPREC",
            "OPPYDS", "OPPTD", "OUTBDS", "YLOST", "BLK", "FTD", "YGAIN"}   # columns whose player rows sum to the TOTALS row (not AVG, LG, TKD)


_READ: dict = {}       # what each reader said of each box of the page in hand: the choice of the cut and the reading itself ask for the same boxes


def _votes(DR, net, crops: dict) -> dict:
    """DR.vote, each box once a reader and page (fis_labels_worker.read_one empties the store)"""
    import hashlib
    at = {k: (id(net), c.shape, hashlib.blake2b(np.ascontiguousarray(c), digest_size=16).digest()) for k, c in crops.items()}
    for k, v in DR.vote(net, {k: c for k, c in crops.items() if at[k] not in _READ}).items():
        _READ[at[k]] = v
    return {k: list(_READ[a]) for k, a in at.items() if a in _READ}


def read_cells(img, G, net):
    """every cell of every section (player rows and the TOTALS row) read by the team digit CRNN (3 votes, def_read's
    vote / agreed); a cell without ink is BLANK (no row), a unanimous dash is '0' -> DataFrame(panel, section, row, col,
    total, literal, votes)"""
    try:
        import def_read as DR
    except ImportError:
        import def_worker as DR
    cimg = DR.clean(img)
    rows = []
    for s in G:
        crops = {}
        allrows = [(i, r, False) for i, r in enumerate(s["rows"])] + ([(len(s["rows"]), s["totals"], True)] if s["totals"] else [])
        for i, (y0, y1), tot in allrows:
            for c, (x0, x1) in enumerate(s["cols"]):
                cc = DR.strip_rules(cimg[y0 + 4:y1 - 3, x0 + 4:x1 - 3])
                if cc.size and DR.has_ink(cc):
                    crops[(i, c)] = cc
        tot_row = len(s["rows"])
        for (i, c), ls in _votes(DR, net, crops).items():
            col = codes_of(s)[c]
            if getattr(net, "strokes", False) and ls.count("") * 2 > len(ls) and DR.lone_stroke(crops[(i, c)]):
                continue                    # P15 (12-28): the rest of a printed line, nothing written
            # 12-14 (Joe's read sheets): averages are decimals ('3.8' was read and then rejected as not an integer)
            lit = "0" if ls == ["-", "-", "-"] else DR.agreed(ls, r"-?\d{1,3}(\.\d{1,2})?" if col == "AVG" else r"-?\d{1,3}")
            # a MINUS the digit reader does not emit ('-3' read '3': a rushing total then fails by 6)
            if lit and lit[0] != "-" and col in SIGNED and _minus(crops[(i, c)]):
                lit = "-" + lit
            # F4 PILOT (Joe 12-20 fails sheet: 71 + 30 - 21 = 80; registry rule 3): a CIRCLED yards value is negative;
            # a circle on a long marks a touchdown (value unchanged), elsewhere it means nothing
            if "F4" in PILOT and lit and lit[0] != "-" and col == "YDS" and ringed(crops[(i, c)]):
                lit = "-" + lit
            rows.append(dict(panel=s["panel"], section=s["section"], row=i, col=col,
                             total=i == tot_row and s["totals"] is not None, literal=lit, votes="|".join(ls)))
    return pd.DataFrame(rows, columns=["panel", "section", "row", "col", "total", "literal", "votes"])


SIGNED = {"YDS", "AVG", "LG", "OWNYDS", "OPPYDS"}       # columns where a value can be negative


def ringed(cc) -> bool:
    """a CIRCLED number: a closed loop around most of the cell whose hole holds ink (a digit's own hole - 0, 6, 8, 9 -
    is small and empty). From the 12-20 phantom / circle exam on Joe's fails sheet (f024, f038)."""
    ink = (cc < 130).astype(np.uint8)
    cs, hi = cv2.findContours(ink, cv2.RETR_CCOMP, cv2.CHAIN_APPROX_SIMPLE)
    if hi is None:
        return False
    H, W = cc.shape[:2]
    for i, h in enumerate(hi[0]):
        if h[3] == -1 and h[2] != -1:                      # an outer contour with a hole
            x, y, w, hh = cv2.boundingRect(cs[i])
            if w >= 0.5 * W and hh >= 0.6 * H:              # a loop around most of the cell
                j = h[2]
                while j != -1:
                    hx, hy, hw, hh2 = cv2.boundingRect(cs[j])
                    inner = ink[hy + 1:hy + hh2 - 1, hx + 1:hx + hw - 1]
                    if inner.size and inner.sum() > 15:
                        return True
                    j = hi[0][j][0]
    return False


def _minus(cc):
    """a leading minus: the leftmost ink component is a short flat stroke at mid height, left of the digits"""
    ink = (cc < 130).astype(np.uint8)
    n, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    comps = [st[k] for k in range(1, n) if st[k, cv2.CC_STAT_AREA] >= 12]
    if len(comps) < 2:
        return False
    comps.sort(key=lambda s_: s_[0])
    x, y, w, h, _ = comps[0]
    H = cc.shape[0]
    rest_x0 = min(s_[0] for s_ in comps[1:])
    tall = max(s_[3] for s_ in comps[1:])
    return w >= 2 * h and h <= 0.35 * tall and x + w <= rest_x0 + 3 and 0.25 * H <= y + h / 2 <= 0.8 * H


def _cands(literal, votes, total=False):
    """a cell's candidate values: its agreed literal first, then each CRNN vote (a dash = 0); integers only.
    12-15 (failing columns on 80 pages, read by eye):
      - a cell with NO agreed reading and an EMPTY vote may be blank (a speck one vote read as '8'): + 0
      - a TOTALS cell may have lost a '1': the rule stripper takes a straight '1' set against the column rule for a rule
        ('157' read '57', '15' read '5', '51' read '5') - + each reading with a '1' inserted, AFTER the readings (a
        changed total costs one change, and the solution must still be the unique least-change one)"""
    out = []
    vs = str(votes).split("|") if votes else []
    for v in [literal] + vs:
        v = "0" if v == "-" else v
        if v is not None and re.fullmatch(r"-?\d{1,3}", str(v)) and int(v) not in out:
            out.append(int(v))
    if literal is None and any(v == "" for v in vs) and 0 not in out:
        out.append(0)
    if total:
        for v in list(out):
            s = str(v)
            if 0 < v and len(s) <= 2:          # never a 0 total: a misread body '1' must not prove a zero column
                for k in range(len(s) + 1):
                    w = int(s[:k] + "1" + s[k:])
                    if w not in out:
                        out.append(w)
    return out


def solve(body, total, limit=20000, fixed=None):
    """the column solver: choose one candidate per player cell (and for the TOTALS cell) so the rows sum to the total.
    Unique solution with the fewest changes from the agreed literals -> {index: value} (+ 'TOTAL'), else None.
    12-19: dynamic programming over running sums (layer k: sum -> {changes: number of choices}) instead of enumerating
    every combination - the same answer (tests/test_fis_labels.py checks it against enumeration), the same search
    limit, orders of magnitude faster when the landing re-checks every folded page."""
    cells = [(i, _cands(l, v)) for i, l, v in body]
    tot = [int(fixed)] if fixed is not None else _cands(*total, total=True)     # fixed: an outside total (team sheet)
    if not tot or any(not c for _, c in cells):
        return None
    n = 1
    for _, c in cells:
        n *= len(c)
    if n * len(tot) > limit:
        return None
    layers = [{0: {0: 1}}]
    for _, c in cells:
        nxt = {}
        for sm, by_cost in layers[-1].items():
            for j, v in enumerate(c):
                d = nxt.setdefault(sm + v, {})
                for cost, cnt in by_cost.items():
                    k = cost + (j > 0)
                    d[k] = d.get(k, 0) + cnt
        layers.append(nxt)
    best, sols, pick = None, 0, None
    for ti, t in enumerate(tot):
        for cost, cnt in layers[-1].get(t, {}).items():
            ch = cost + (ti > 0)
            if best is None or ch < best:
                best, sols, pick = ch, cnt, (t, cost)
            elif ch == best:
                sols += cnt
    if best is None or sols != 1:
        return None
    t, cost = pick
    sm, vals = t, []
    for k in range(len(cells), 0, -1):          # the one path back (its count is 1 at every step)
        c = cells[k - 1][1]
        for j, v in enumerate(c):
            pc = cost - (j > 0)
            if layers[k - 1].get(sm - v, {}).get(pc, 0) > 0:
                vals.append(v); sm, cost = sm - v, pc
                break
    vals.reverse()
    sol = {i: v for (i, _), v in zip(cells, vals)}
    sol["TOTAL"] = t
    return sol


AVG_OF = {"RUSHING": "ATT", "PUNTING": "NO"}      # sections printing AVG = YDS / count per row


def _avg_votes(C):
    """a row's AVG and YDS give its count (12-15: rushing '1' read '4' beside 14 yards at 14.0): the one count n in 1..60
    with YDS / n within rounding of AVG is added to the count cell's votes - a CANDIDATE only; the column must still add
    up to its printed total with a unique least-change choice. Never creates a cell (blank stays blank)."""
    for (p, s), g in C[C.section.isin(list(AVG_OF))].groupby(["panel", "section"]):
        cnt = AVG_OF[s]
        by = {(int(r.row), r.col): r for r in g.itertuples()}
        for (i, col), r in by.items():
            if col != cnt or r.total:
                continue
            y, a = by.get((i, "YDS")), by.get((i, "AVG"))
            try:
                yv, av = int(y.literal), float(a.literal)
            except (AttributeError, TypeError, ValueError):
                continue
            if av == 0:
                continue
            ns = [n for n in range(1, 61) if abs(yv / n - av) <= 0.051]
            if len(ns) == 1 and str(ns[0]) not in str(r.votes).split("|"):
                C.loc[r.Index, "votes"] = f"{r.votes}|{ns[0]}" if r.votes else str(ns[0])


def as_bool(s):
    """a 'total' column however it was stored (bool, 0/1, 'true'/'false', object after an empty shard's concat) -> bool
    (12-15: an all-NO_SECTIONS shard wrote an untyped empty table; concatenated, ~total turned Python bools into -1/-2)"""
    return s.map(lambda v: str(v).strip().lower() in ("true", "1", "1.0"))


def checks(C):
    """per panel x section x additive column: player rows sum == the TOTALS row -> PROVEN; a column that misses is
    SOLVED when exactly one least-change choice among its cells' CRNN votes makes it sum (the repaired literals are
    written back into C as 'solved'); a blank player cell counts 0 (blank != a value, but it adds nothing to a total)"""
    out = []
    C["total"] = as_bool(C.total)
    C["solved"] = None
    _avg_votes(C)
    for (p, s, col), g in C[C.col.isin(ADDITIVE)].groupby(["panel", "section", "col"]):
        t = g[g.total]
        body = g[~g.total]
        if not len(t) or (t.literal.iloc[0] is None and not t.votes.iloc[0]):
            out.append((p, s, col, "NO_TOTAL", len(body))); continue
        vals = pd.to_numeric(body.literal, errors="coerce")
        if not vals.isna().any() and t.literal.iloc[0] is not None and int(vals.sum()) == int(t.literal.iloc[0]):
            out.append((p, s, col, "PROVEN", len(body))); continue
        sol = solve([(i, r.literal, r.votes) for i, r in body.iterrows()], (t.literal.iloc[0], t.votes.iloc[0]))
        if sol is None:
            out.append((p, s, col, "TOTALS_FAIL" if not vals.isna().any() else "UNREAD_CELL", len(body))); continue
        for i, v in sol.items():
            C.loc[t.index[0] if i == "TOTAL" else i, "solved"] = str(v)
        out.append((p, s, col, "SOLVED", len(body)))
    return pd.DataFrame(out, columns=["panel", "section", "col", "check", "cells"])


def _pick(ca, cb) -> int:
    if ca == "PROVEN":
        return 0
    if cb in ("PROVEN", "SOLVED"):
        return 1
    if ca == "SOLVED":
        return 0
    return 1 if cb is not None else 0


def pick_columns(C, K, C2, K2, tags=("r2", "r3")):
    """TWO READERS, THE ARITHMETIC PICKS (f11, 12-20): the same cells read by two digit models; per additive column the
    PRIMARY's reading where its column PROVES, else the second's where it PROVES or SOLVES, else the primary's SOLVED,
    else the second's as read (it reads hard cells better). Columns no check covers (LG, AVG, ...) keep the primary's.
    Measured on the 421 yardstick pages (pilots BASE / D1220): proven columns 13,440 / 13,941 -> 14,251; Joe's 26 truth
    columns 0 / 9 -> 9 right (1 wrong); Joe's keyed cards right 47 / 65 -> 65, unread 18 / 8 -> 8.
    -> (C, K): K.model = the reader kept, K.other = the other reader's check of that column"""
    key = ["panel", "section", "col"]
    a = {tuple(r[:3]): r[3] for r in K[key + ["check"]].itertuples(index=False)}
    b = {tuple(r[:3]): r[3] for r in K2[key + ["check"]].itertuples(index=False)}
    pick = {k: _pick(a.get(k), b.get(k)) for k in set(a) | set(b)}
    # boolean masks as arrays (12-21: a page with no checks gave EMPTY lists, and frame[[]] selects no COLUMNS - 367 pages of
    # the f11 re-read ended 'ERROR ... no attribute panel')
    def _m(D, want):
        if not len(D):
            return np.zeros(0, bool)
        return np.array([pick.get(tuple(r), 0) == want for r in D[key].itertuples(index=False)], bool)
    Co = pd.concat([C.loc[_m(C, 0)], C2.loc[_m(C2, 1)]], ignore_index=True)
    ka = K.loc[_m(K, 0)].assign(model=tags[0])
    kb = K2.loc[_m(K2, 1)].assign(model=tags[1])
    Ko = pd.concat([ka, kb], ignore_index=True)
    Ko["other"] = [(b if m == tags[0] else a).get((p, s, c)) for p, s, c, m in zip(Ko.panel, Ko.section, Ko.col, Ko.model)]
    return Co, Ko


def rescue_columns(C, K, C3, K3, tag="r2"):
    """A THIRD READER RESCUES (T3 pilot, 12-21): after the pair's pick, a column whose kept reading is not PROVEN takes the
    third reader's cells where the third reader's column PROVES (F9A vs f12 on the yardstick pages: 53 columns r2 proved
    went to TOTALS_FAIL under F9 + r3). Nothing else changes. -> (C, K) with K.model = tag on the rescued columns"""
    key = ["panel", "section", "col"]
    if not len(K3) or not len(C3):
        return C, K
    cur = {tuple(r[:3]): r[3] for r in K[key + ["check"]].itertuples(index=False)}
    res = {tuple(r[:3]) for r in K3[key + ["check"]].itertuples(index=False)
           if r[3] == "PROVEN" and cur.get(tuple(r[:3])) not in (None, "PROVEN")}
    if not res:
        return C, K
    inC = np.array([tuple(r) in res for r in C[key].itertuples(index=False)], bool) if len(C) else np.zeros(0, bool)
    inC3 = np.array([tuple(r) in res for r in C3[key].itertuples(index=False)], bool)
    inK = np.array([tuple(r) in res for r in K[key].itertuples(index=False)], bool)
    inK3 = np.array([tuple(r) in res for r in K3[key].itertuples(index=False)], bool)
    k3 = K3.loc[inK3].assign(model=tag)
    k3["other"] = [cur.get((p, s, c)) for p, s, c in zip(k3.panel, k3.section, k3.col)]
    return (pd.concat([C.loc[~inC], C3.loc[inC3]], ignore_index=True),
            pd.concat([K.loc[~inK], k3], ignore_index=True))


COUNT = {"RUSHING": "ATT", "PASSING": "COMP", "PASS RECEIVING": "NO", "INTERCEPTIONS": "NO", "PUNTING": "NO",
         "PUNT RETURNS": "NO", "KICKOFF RETURNS": "NO"}     # one of these in a row = one play: its long IS its yards


def _val(r):
    v = r.solved if isinstance(getattr(r, "solved", None), str) and r.solved else r.literal
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def lg_proofs(C, K):
    """LONG cells proven by the page's own arithmetic (12-15; LG is not additive, so no column check covers it).
    C: one or more pages' cells (with 'solved' from checks), K: their column checks (key, panel, section, col, check).
      ONE_PLAY  the row's count (ATT / COMP / NO) is 1 and its YDS equals its LG, count and yards both in columns proven
                against their printed totals
      MAX       the TOTALS row's LG equals exactly one player's LG and no player's LG exceeds it
    -> DataFrame(key, panel, section, row, rule)"""
    if "key" not in K and len(C):                     # one page's checks (checks() returns no key)
        K = K.assign(key=C.key.iloc[0])
    ok = {(r.key, r.panel, r.section, r.col) for r in K[K.check.isin(["PROVEN", "SOLVED"])].itertuples()}
    C = C.assign(total=as_bool(C.total))
    out = []
    for (key, p, s), g in C[C.section.isin(list(COUNT))].groupby(["key", "panel", "section"]):
        if "LG" not in SECTIONS[s]:
            continue
        cell = {(int(r.row), r.col): _val(r) for r in g.itertuples()}
        body = sorted({int(r.row) for r in g.itertuples() if not r.total})
        lg = {i: cell.get((i, "LG")) for i in body if cell.get((i, "LG")) is not None}
        cnt, yds = COUNT[s], "YDS"
        proven = {}
        if (key, p, s, cnt) in ok and (key, p, s, yds) in ok:
            for i, v in lg.items():
                if cell.get((i, cnt)) == 1 and cell.get((i, yds)) == v:
                    proven[i] = "ONE_PLAY"
        tot = [cell.get((int(r.row), "LG")) for r in g.itertuples() if r.total and r.col == "LG"]
        if tot and tot[0] is not None and lg:
            top = [i for i, v in lg.items() if v == tot[0]]
            if len(top) == 1 and max(lg.values()) == tot[0]:
                proven.setdefault(top[0], "MAX")
        out += [(key, p, s, i, rule) for i, rule in proven.items()]
    return pd.DataFrame(out, columns=["key", "panel", "section", "row", "rule"])


def _cell_crop(DR, cimg, s, r):
    """one cell cut exactly as read_cells cuts it (middle padding) from the CLEANED page; None when the cell holds no ink"""
    rows = list(s["rows"]) + ([s["totals"]] if s["totals"] else [])
    if int(r.row) >= len(rows):
        return None
    x0, x1 = s["cols"][codes_of(s).index(r.col)]
    y0, y1 = rows[int(r.row)]
    cc = DR.strip_rules(cimg[y0 + 4:y1 - 3, x0 + 4:x1 - 3])
    if not cc.size or not DR.has_ink(cc):
        return None
    t = DR.trim(DR.stretch(cc), vpad=0.30, hpad=0.20)
    return None if t is None else DR.norm_img(t)


def _dr():
    try:
        import def_read as DR
    except ImportError:
        import def_worker as DR
    return DR


def hard_crops(img, G, C, K, key, cimg=None):
    """F9 (12-21): crops of EVERY inked cell of an additive column the page's arithmetic did not prove (TOTALS_FAIL /
    SOLVED / UNREAD_CELL), player rows and the TOTALS cell, with the cell's place and the reading - the cells the digit
    reader gets wrong. Labelled later from identified rows' supertable values, kept only where those labels add up to
    the printed total (F9; the supertable is a TRAINING label, never the recorded value).
    -> [(48x160 uint8, key, panel, section, row, col, total, literal, solved)]"""
    if C is None or not len(C) or K is None or not len(K):
        return []
    bad = {(r.panel, r.section, r.col) for r in K[K.check.isin(["TOTALS_FAIL", "SOLVED", "UNREAD_CELL"])].itertuples()}
    if not bad:
        return []
    DR = _dr()
    geo = {(s["panel"], s["section"]): s for s in G}
    cimg = DR.clean(img) if cimg is None else cimg
    out = []
    for r in C.itertuples():
        if (r.panel, r.section, r.col) not in bad or (r.panel, r.section) not in geo:
            continue
        t = _cell_crop(DR, cimg, geo[(r.panel, r.section)], r)
        if t is None:
            continue
        lit = r.literal if isinstance(r.literal, str) else ""
        sol = getattr(r, "solved", None)
        out.append((t, key, r.panel, r.section, int(r.row), r.col, bool(as_bool(pd.Series([r.total]))[0]), lit,
                    "" if sol is None or (isinstance(sol, float) and np.isnan(sol)) else str(sol)))
    return out


def training_crops(img, G, C, K, key, n_easy=30, cimg=None):
    """the digit reader's next training cells (12-19, cut on the fleet): crops of cells the page's own arithmetic
    confirms - PROVEN / SOLVED columns of heading-OK sections and proven longs - cut exactly as read_cells cuts them
    (middle padding), labelled with the confirmed value. HARD = the reading differed (or was unagreed): kept whole;
    easy ones sampled (n_easy a page). -> [(48x160 uint8, value, hard, key)]"""
    import random
    DR = _dr()
    if C is None or not len(C) or K is None or not len(K):
        return []
    heads = {(s["panel"], s["section"]): heading_check(s["section"], s["heads"], codes_of(s)) for s in G}
    ok = {(r.panel, r.section, r.col) for r in K[K.check.isin(["PROVEN", "SOLVED"])].itertuples()
          if not heads.get((r.panel, r.section), "").startswith("WRONG")}
    lg = lg_proofs(C.assign(key=key), K.assign(key=key))
    lgk = {(r.panel, r.section, int(r.row)) for r in lg.itertuples()
           if not heads.get((r.panel, r.section), "").startswith("WRONG")}
    geo = {(s["panel"], s["section"]): s for s in G}
    cimg = DR.clean(img) if cimg is None else cimg
    hard, easy = [], []
    for r in C.itertuples():
        v = _val(r)
        if v is None:
            continue
        if not ((r.panel, r.section, r.col) in ok or (r.col == "LG" and not as_bool(pd.Series([r.total]))[0]
                                                    and (r.panel, r.section, int(r.row)) in lgk)):
            continue
        s = geo.get((r.panel, r.section))
        if s is None:
            continue
        t = _cell_crop(DR, cimg, s, r)
        if t is None:
            continue
        lit = r.literal if isinstance(r.literal, str) and r.literal else None
        item = (t, str(v), lit is None or lit != str(v), key)
        (hard if item[2] else easy).append(item)
    random.Random(key).shuffle(easy)
    return hard + easy[:n_easy]


def page_words(key):
    """the page's printed words: headings-pass upright words, else census Tesseract words"""
    import duckdb

    import pfra_paths as PFP
    c = duckdb.connect(str(PFP.DERIVED / "census.duckdb"), read_only=True)
    w = c.execute("select text, x0, y0, x1, y1 from census_heads where key = ? and orient = 'h' and score >= 0.6", [key]).df()
    if not len(w):
        w = c.execute("select text, x0, y0, x1, y1 from census_words where key = ? and conf >= 50", [key]).df()
    c.close()
    return w


def cmd_draw(a):
    import pfra_paths as PFP
    import typed_cells as TC
    man = pd.read_parquet(PFP.DERIVED / "index" / "manifest.parquet", columns=["source_occurrence_id", "page_number", "occ16", "rot"])
    man["key"] = man.occ16 + "p" + man.page_number.astype(int).astype(str).str.zfill(3)
    man = man.drop_duplicates("key").set_index("key")
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    for k in a.keys:
        m = man.loc[k]
        img = TC.page_image(m.source_occurrence_id, int(m.page_number), int(m.rot) if pd.notna(m.rot) else 0, dpi=300)
        img = cv2.resize(img, (W0, int(round(img.shape[0] * W0 / img.shape[1]))), interpolation=cv2.INTER_AREA)
        why = []
        words = page_words(k)
        G = geometry(img, words, why)
        if len(G) < 4:                             # f7: the worker's fallback - the 1960s titled printing
            GT = geometry_titled(img, words, why)
            G = GT if len(GT) >= 2 and len(GT) > len(G) else G
        lab = labels(words)
        found = {(s["panel"], s["section"]) for s in G}
        missing = [(p, s) for p in ("V", "H") for s in ORDER if (p, s) not in found]
        print(k, "labels found:", {p: [s for s, *_ in L if s != "TOTALS"] for p, L in lab.items()})
        print("   not built:", why, "| no label:", [m for m in missing if m not in {(p, s) for p, s, _ in why}])
        c = cv2.cvtColor(img, cv2.COLOR_GRAY2BGR)
        for s in G:
            x0, x1 = s["name_col"][0], s["cols"][-1][1]
            for (a0, a1) in s["cols"]:
                cv2.rectangle(c, (a0, s["header"][0]), (a1, (s["totals"] or s["rows"][-1])[1]), (0, 0, 255), 3)
            for (y0, y1) in s["rows"]:
                cv2.line(c, (x0, y1), (x1, y1), (255, 0, 0), 2)
            if s["totals"]:
                cv2.rectangle(c, (x0, s["totals"][0]), (x1, s["totals"][1]), (0, 160, 0), 4)
            cv2.putText(c, f"{s['section']} {len(s['rows'])}r", (x0 + 5, s["header"][0] - 5), cv2.FONT_HERSHEY_SIMPLEX, 1.0, (0, 120, 255), 3)
        cv2.imwrite(str(out / f"fis_geo_{k}.png"), cv2.resize(c, None, fx=0.32, fy=0.32, interpolation=cv2.INTER_AREA))
        print(k, len(G), "sections:", ", ".join(f"{s['panel']}:{s['section']}({len(s['rows'])}r,{'T' if s['totals'] else '-'})" for s in G))
        if a.read:
            try:
                import def_read as DR
            except ImportError:
                import def_worker as DR
            if not hasattr(cmd_draw, "net"):
                cmd_draw.net = DR.load_net(str(getattr(a, "model", None) or PFP.DERIVED / "digit_models" / "50529323674" / "crnn_team_r2.pt"))
            C = read_cells(img, G, cmd_draw.net)
            K = checks(C)
            C.to_parquet(out / f"fis_cells_{k}.parquet", index=False)
            print("   cells read", int(C.literal.notna().sum()), "of", len(C), "| column checks", K.check.value_counts().to_dict(),
                  "| proven cells", int(K[K.check.isin(["PROVEN", "SOLVED"])].cells.sum()))
            for sec in ("RUSHING", "PASS RECEIVING"):
                v = C[(C.panel == "V") & (C.section == sec)].pivot_table(index="row", columns="col", values="literal", aggfunc="first")
                print("   V", sec); print(v.reindex(columns=[c for c in SECTIONS[sec] if c in v.columns]).to_string())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["draw"]); ap.add_argument("keys", nargs="+"); ap.add_argument("--out", required=True)
    ap.add_argument("--read", action="store_true", help="also read every cell and check the TOTALS rows")
    a = ap.parse_args()
    return cmd_draw(a)


if __name__ == "__main__":
    raise SystemExit(main())
