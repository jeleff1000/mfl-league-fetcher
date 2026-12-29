"""THE STANDARD FORM READ BY ITS BEST CUTS (12-29; the score sheet's f20, scoresheet_form.read_best, on the FIS form).

A page's tables are found by the words one OCR pass read on it and by the printed rules. Where that pass misses a label, a half of the sheet
or one table is not built, or is built by another printing's column order, and its numbers are nowhere: 79 halves and 181 tables of the FIS
pages before 1991 (6,600 values) were read by the grid and set aside for their place, with no reading beside them. Every pass, every printing
(standard, registered to the reference sheet, titled) cuts the page here, and once more by the form's ruled lines alone, which asks no word of
OCR (form_lines); each table keeps the cut whose columns add up to printed totals."""
from __future__ import annotations

import cv2
import numpy as np

import fis_labels as FL
import form_lines as LN
import scoresheet_form as SS


def _shape(s):
    r = lambda v: tuple(int(round(float(x) / 4)) for x in v)      # noqa: E731
    return (s["panel"], s["section"], tuple(s.get("codes") or ()), tuple(r(c) for c in s["cols"]), tuple(r(y) for y in s["rows"]), bool(s["totals"]))


def _headed(L, passes, shape) -> list:
    """the ruled tables with the heading words of the pass that read most of them; a table whose words name other columns is another printing's"""
    h, w = shape; out = []
    for s in L:
        heads = []
        for p in passes:
            if len(p):
                x = (p.x0 + p.x1) / 2 * w; y = (p.y0 + p.y1) / 2 * h; q = p.assign(_x=x)[(y >= s["header"][0]) & (y <= s["header"][1])]
                heads.append([" ".join(q.text[(q._x >= a) & (q._x <= b)].astype(str)) for a, b in s["cols"]])
        own = [FL.heading_check(s["section"], t, FL.codes_of(s), FL.TITLED_VOCAB if s.get("codes") else None) for t in heads]
        if any(o.startswith("WRONG") for o in own) and "OK" not in own:
            continue
        ok = [t for t, o in zip(heads, own) if o == "OK"]
        out.append(dict(s, heads=max(ok, key=lambda t: sum(bool(v.strip()) for v in t)) if ok else [""] * len(s["cols"])))
    return out


FITS, FITS_WELL = 0.8, 1.2      # form_lines' score of a table (2 = every line of the form on ink): on the page's ruling / the whole sheet beyond doubt


def candidates(img, passes, geo=None, titled=True) -> list:
    """every way to cut the page -> [dict(side, section, ink = the way, nth = the OCR pass, sec)]. Where the ruled lines carry a table, a cut by
    words stands beside it only if something adds up in it (fallback); where they carry the whole sheet, the first pass's cut is the only other"""
    out, seen = [], set(); L = LN.geometry_lines(img)
    first = sorted(s["fit"] for s in L if not s["second"]); sure = len(first) >= 12 and first[len(first) // 2] >= FITS_WELL
    on = {(s["panel"], s["section"]) for s in L if s["fit"] >= FITS}
    L = sorted(_headed(L, passes, img.shape), key=lambda s: -s["fit"]); top = {}      # the better fit of the two printings stands first in each table
    for s in L:
        top.setdefault((s["panel"], s["section"]), s["fit"])
    cuts = [(0, "lines", s) for s in L]; own = {(s["panel"], s["section"]): tuple(s.get("codes") or ()) for s in L[::-1] if s["section"] in ("PUNTING", "FUMBLES") and s["fit"] >= FITS}      # the printing its ruled lines show
    for i, w in enumerate(p for p in passes if len(p)):
        G = FL.geometry(img, w); cuts += [(i, "standard", s) for s in G]
        if geo and len(G) >= 2:
            cuts += [(i, "registered", s) for s in FL.geometry_registered(img, w, geo)]
        if titled and not sure:
            cuts += [(i, "titled", s) for s in FL.geometry_titled(img, w)]
        if sure:
            break
    for i, kind, s in cuts:
        if tuple(s.get("codes") or ()) != own.get((s["panel"], s["section"]), tuple(s.get("codes") or ())):
            continue                                     # six columns laid over four add up too (yards under TB): the lines have said which printing it is
        k = _shape(s)
        if k not in seen and s["rows"]:
            seen.add(k); out.append(dict(side=s["panel"], section=s["section"], ink=kind, nth=i, sec=s,
                            fallback=s["fit"] < top[s["panel"], s["section"]] - .3 if kind == "lines" else (s["panel"], s["section"]) in on))
    return out


PALE = 140        # the sheet's darkest ink is less than this far below the paper round it: grey on grey (the 1971 title game's copy: 97)


def darker(img):
    """a pale scan with its ink brought to black and its paper to white; None where the ink is dark already"""
    small = cv2.medianBlur(cv2.resize(img, None, fx=.25, fy=.25, interpolation=cv2.INTER_AREA), 51)
    d = np.clip(cv2.resize(small, (img.shape[1], img.shape[0])).astype(np.int16) - cv2.GaussianBlur(img, (0, 0), 1.0), 0, 255); top = np.percentile(d, 99.5)
    return None if top >= PALE else np.clip(255 - d * (230 / max(30., top)), 0, 255).astype(np.uint8)


def best(img, passes, net, geo=None, titled=True, tally=None) -> tuple:
    """-> the page's sections, each by the cut that adds up (scoresheet_form.choose); how many of their columns do; the picture to read them on"""
    cs = candidates(img, passes, geo, titled); out = None
    if not cs:
        return [], 0, img
    for k, im in enumerate((img, darker(img))):
        if im is None:
            continue
        im = LN.under_one_another(im, [c["sec"] for c in cs])
        C = FL.read_cells(im, [dict(c["sec"], panel=str(j)) for j, c in enumerate(cs)], net)
        if not len(C):
            continue
        K = FL.checks(C); at = SS.choose(cs, C, K); kept = {str(j) for j in at}
        tot = {(str(p), c) for p, c, v, t in zip(C.panel, C.col, C.literal, FL.as_bool(C.total)) if t and str(v or "").strip(" 0.-") not in ("", "None", "nan")}
        adds = sum(str(p) in kept and (str(p), c) in tot and ck in ("PROVEN", "SOLVED") for p, c, ck in zip(K.panel, K.col, K["check"]))
        n = int(C.panel.astype(str).isin(kept).sum())
        if out is None or (adds, n) > out[0]:                # a pale scan is read as it is and darkened: more columns that add up, then more figures
            out = ((adds, n), [cs[j] for j in at], im, k)
    if out is None:
        return [], 0, img
    if tally is not None:
        for c in out[1]:
            for k in (c["ink"], "first pass" if c["nth"] == 0 else "another pass"):
                tally[k] = tally.get(k, 0) + 1
        if out[3]:
            tally["darkened sheet"] = tally.get("darkened sheet", 0) + 1
    return [c["sec"] for c in out[1]], out[0][0], out[2]
