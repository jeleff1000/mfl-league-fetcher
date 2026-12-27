"""P9 (12-27): the CLUBS' OWN individual sheets of the 1950s-70s - Bills, Chargers, Raiders, Rams, Vikings, Bears, Eagles,
Giants, Lions, Colts, Redskins, Patriots - about 1,050 pages, 350 games with no other individual sheet.

About twenty layouts, one pattern: a section TITLE, a row of printed column HEADINGS (one run per team), rows under it.
Nothing else is shared: column orders differ, some are ruled, some only underlined, some have no line at all. So the page's
own headings do the work: tables() finds the heading runs, names each column by its words, takes the section from the title
above, and the rows are cut around the written lines. The tables are stacked into scoresheet_form's composed image, so the
box reader, checks, row reader, names and landing work unchanged.

    st, C, D, G = read(img, words, net)      # img at fis_labels.W0 width; words (text, x0, y0, x1, y1) page fractions
"""
from __future__ import annotations

import re

import cv2
import numpy as np
import pandas as pd

import fis_labels as FL
import scoresheet_form as SS

TITLES = {"RUSHING": ("RUSHING", "BALLCARRYING"), "PASSING": ("PASSING", "FORWARDPASSING", "FORWARDPASSES"),
          "PASS RECEIVING": ("PASSRECEIVING", "RECEIVING", "PASSCATCHING", "PASSRECEPTIONS", "PASSREC"),
          "PUNTING": ("PUNTING",), "PUNT RETURNS": ("PUNTRETURNS",), "KICKOFF RETURNS": ("KICKOFFRETURNS", "KICKRETURNS", "KICKOFFRET"),
          "INTERCEPTIONS": ("INTERCEPTIONS", "PASSINTERCEPTIONS", "INTERCEPTIONRETURNS", "PASSINTERC", "INTERCEPTIONSRETURNS", "INTERCEPTS", "INTERCEPTION"),
          "FUMBLES": ("FUMBLES",),
          # sections we do not read, kept as boundaries
          "-": ("KICKOFFS", "SCORING", "FIELDGOALS", "DEFENSE", "TACKLES", "TEAMSTATISTICS", "FIRSTDOWNS", "BLOCKEDKICKS",
                "CHARTOFFUMBLES", "PENALTIES", "LINEUPS")}
# a heading word -> what it can be; the section decides (codes_for)
WORD = {"N": ("NO", "ND", "ATT", "ATTS", "TCB", "PLAYS", "PUNTS", "RETD", "INTS", "CGHT", "CAUGHT", "NUMBER", "PA", "ATTEMPTS", "TIMES", "TRIES", "TRIED"),
        "YDS": ("YDS", "YARDS", "YOS", "YDSG", "YDSRET", "YARDAGE", "TOTYDS", "TOTOYDS", "YDSGAINED", "YRDS", "YD"),
        "GAIN": ("YG", "GAIN", "GAINED"), "LOST": ("YL", "LOST", "LOSS"), "NET": ("NET", "NETYDS", "NETYARDS"),
        "AVG": ("AVG", "AVE", "AVER", "AVERAGE"), "LG": ("LG", "LONG", "LNG", "LP", "LR", "LONGEST", "LONGGAIN", "LONGPASS", "LONGCATCH"),
        "TD": ("TD", "TDS"), "COMP": ("COMP", "COMPL", "PC", "CMP", "COMPLETED", "CP"),
        "INT": ("INT", "INTC", "INTERC", "PI", "HAD", "HADINT", "HADINTERC", "INTER"), "PCT": ("PCT",), "TKD": ("YLAP", "TKDYDS", "TKYDS", "TKDYD", "SKYDS", "SKYD"), "TB": ("TB",), "IN20": ("IN2O", "I2O", "INSIDE2O"), "I1": ("I", "IN"), "OB": ("OB", "OUTBDS", "BDS"),
        "BLK": ("BLKD", "BLK"), "FC": ("FC",), "FUM": ("FUM",), "OWN": ("OWN", "OWNREC"), "OPP": ("OPP", "OPPREC"),
        "REC": ("REC",), "ADV": ("ADV",), "RET": ("RET",), "HI": ("HI",), "PASSW": ("PASS", "CATCH")}
LOOK = {v: k for k, vs in WORD.items() for v in vs}
# the printings' column orders, read off the sheets (12-27): used only to settle a heading OCR lost or garbled
ORDERS = {"RUSHING": ["ATT YDS", "ATT YDS LG", "ATT YDS AVG", "ATT YDS AVG LG", "ATT YDS LG TD", "ATT YDS TD LG", "ATT YDS AVG LG TD",
                      "ATT YGAIN YLOST YDS", "ATT YGAIN YLOST YDS TD LG", "ATT YGAIN YLOST YDS AVG LG", "ATT YGAIN YLOST YDS AVG TD", "ATT YGAIN YLOST YDS AVG", "ATT YDS LG AVG", "ATT YDS TD"],
          "PASSING": ["ATT COMP YDS TD", "ATT COMP INT YDS", "ATT COMP INT YDS TD", "ATT COMP INT YDS TD LG", "ATT COMP YDS TD INT",
                      "ATT COMP LG YDS TD", "ATT COMP INT TD YDS", "ATT COMP PCT YDS TD LG", "ATT COMP INT YDS PCT TD",
                      "ATT COMP YDS LG TD INT TKD", "ATT COMP YDS INT TD"],
          "PASS RECEIVING": ["NO YDS", "NO YDS TD", "NO YDS LG", "NO YDS TD LG", "NO YDS LG TD", "NO YDS AVG TD LG"],
          "PUNTING": ["NO AVG", "NO YDS AVG", "NO YDS AVG LG", "NO YDS AVG BLK LG", "NO YDS LG", "NO YDS LG AVG"],
          "PUNT RETURNS": ["NO YDS", "NO YDS LG", "NO YDS AVG", "NO YDS AVG LG", "NO YDS AVG TD LG", "FC NO YDS LG", "FC NO YDS AVG LG", "NO YDS TD", "NO YDS AVG TD",
                           "NO YDS AVG LG TD", "NO YDS LG TD", "FC NO YDS AVG TD LG"],
          "KICKOFF RETURNS": ["NO YDS", "NO YDS LG", "NO YDS AVG", "NO YDS AVG LG", "NO YDS AVG TD LG", "NO YDS TD", "NO YDS AVG TD",
                              "NO YDS AVG LG TD", "NO YDS LG TD"],
          "INTERCEPTIONS": ["NO YDS", "NO YDS LG", "NO YDS TD", "NO YDS AVG TD LG", "NO YDS TD LG", "NO YDS AVG LG"],
          "FUMBLES": ["FUM OWNREC OWNYDS OPPREC OPPYDS"]}
# rarer printings: taken where every heading was read, never offered as a guess for garbled ones (they tie with the common ones)
EXACT = {"RUSHING": ["ATT YGAIN YLOST YDS AVG TD LG", "ATT YGAIN YLOST YDS AVG LG TD", "ATT YGAIN YLOST YDS TD", "ATT YGAIN YLOST YDS LG TD"],
         "PASSING": ["ATT COMP YDS TD LG", "ATT COMP YDS LG TD INT", "ATT COMP YDS TD LG INT", "ATT COMP INT YDS LG TD", "ATT COMP PCT YDS TD LG INT",
                     "ATT COMP YDS TKD LG TD INT", "ATT COMP YDS TD LG INT TKD", "ATT COMP YDS TKD TD LG INT"],
         "PUNTING": ["NO YDS AVG LG BLK", "NO YDS AVG TB IN20 LG"], "PUNT RETURNS": ["NO FC YDS LG TD", "NO FC YDS AVG LG TD", "NO FC YDS LG", "NO FC YDS", "NO FC YDS AVG LG"],
         "INTERCEPTIONS": ["NO YDS LG TD", "NO YDS AVG LG TD", "NO YDS AVG"],
         "FUMBLES": ["FUM OWNREC OWNYDS OWNTD OPPREC OPPYDS OPPTD", "FUM OWNREC OWNYDS OWNTD OPPREC OPPYDS OPPTD OUTBDS",
                     "FUM OWNREC OWNYDS OWNLG OWNTD OPPREC OPPYDS OPPLG OPPTD"]}
COMPAT = {"N": {"ATT", "NO"}, "YDS": {"YDS", "YGAIN", "YLOST", "OWNYDS", "OPPYDS"}, "GAIN": {"YGAIN", "YDS", "LG"}, "LOST": {"YLOST", "TKD"},
          "NET": {"YDS"}, "AVG": {"AVG"}, "LG": {"LG"}, "TD": {"TD"}, "COMP": {"COMP"}, "INT": {"INT", "NO"}, "PCT": {"PCT"},
          "TKD": {"TKD"}, "BLK": {"BLK"}, "FC": {"FC"}, "TB": {"TB"}, "IN20": {"IN20"}, "I1": {"INT"}, "OB": {"OUTBDS"}, "FUM": {"FUM"}, "OWN": {"OWNREC"}, "OPP": {"OPPREC"},
          "REC": {"NO", "OWNREC", "OPPREC"}, "ADV": {"OWNYDS"}, "RET": {"OPPYDS", "NO", "YDS"}, "HI": {"HI"}, "PASSW": {"LG", "TKD"}}


def resolve(section, xs, ks):
    """columns with a garbled ('?') or lost heading -> (xs, codes) by the printing whose order fits the words read and the
    spacing; None where no printing fits, or two fit equally well with different columns"""
    from itertools import combinations
    n = len(xs)
    gaps = np.diff(xs)
    if n < 2:
        return None
    best = []
    for o in ORDERS.get(section, ()):
        o = o.split()
        m = len(o)
        if m < n or m - n > 3:
            continue
        for pick in combinations(range(m), n):
            if any(k != {"?"} and not all(o[j] in COMPAT[c] for c in k - {"?"} if c in STRONG) for j, k in zip(pick, ks)):
                continue
            st = np.diff(pick)
            sp = float(np.median(gaps / st))
            irr = float(np.sum(np.abs(gaps / sp - st) / st))
            edge = pick[0] + (m - 1 - pick[-1])
            # a garbled word between COMP and YDS is INT unless it kept a letter of PCT's own (text rides in the class set)
            pct = 0.3 if "PCT" in o and not any("PCT" in k for k in ks) else 0.0
            best.append((irr + 0.8 * edge + 0.15 * (m - n - edge) + pct, o, pick, sp))
    if not best:
        return None
    best.sort(key=lambda b: b[0])
    if best[0][0] > 2.2 or (len(best) > 1 and best[1][0] - best[0][0] < 0.12 and best[1][1:3] != best[0][1:3]):
        return None
    _c, o, pick, sp = best[0]
    pos = {j: x for j, x in zip(pick, xs)}
    out = [pos.get(j, float(np.interp(j, pick, xs)) if pick[0] < j < pick[-1] else
                   (xs[0] - (pick[0] - j) * sp if j < pick[0] else xs[-1] + (j - pick[-1]) * sp)) for j in range(len(o))]
    return out, list(o)


NAMEW = ("NAME", "PLAYER", "PLAYERS", "NAMES")
STRONG = {"N", "YDS", "AVG", "LG", "TD", "COMP", "INT", "NET", "GAIN", "LOST", "PCT", "FUM", "OWN", "OPP", "BLK", "FC", "TKD", "TB", "IN20"}


def _norm(t):
    return re.sub(r"[^A-Z0-9]", "", str(t).upper())


def cls(tok):
    """a printed word's heading class, or None: exact, OCR digit-for-letter, one letter off in a word of 4+"""
    t = _norm(tok)
    if t == "120":                                        # 'I20' (inside the 20) read as a number
        return "IN20"
    if not t or t.isdigit():
        return None
    t = t.translate(str.maketrans("015", "OIS"))
    if t in LOOK:
        return LOOK[t]
    if re.fullmatch(r"Y[A-Z0-9][S6GB8]", t):              # 'YD6', 'Yes', 'Yos'
        return "YDS"
    if t in ("NE", "N0", "MO", "RO"):
        return "N"
    if len(t) >= 4:
        from rapidfuzz import fuzz
        for v, k in LOOK.items():
            if len(v) >= 4 and abs(len(v) - len(t)) <= 1 and fuzz.ratio(v, t) >= 75:
                return k
    return None


def split_glued(t):
    """two headings OCR ran together ('F.C.Retd', 'Ave_Long') -> the letters of the first, or None"""
    n = _norm(t)
    if cls(t) or len(n) < 4:
        return None
    for i in range(2, len(n) - 1):
        if n[:i] in LOOK and n[i:] in LOOK:
            return i / len(n)
    return None


def tokens(words):
    """OCR lines -> single words, each at its share of the line's width: [(text, x0, y0, x1, y1)] page fractions"""
    out = []
    for r in words.itertuples():
        s = str(r.text)
        n = max(1, len(s))
        for m in re.finditer(r"[^\s|]+", s):
            w = (r.x1 - r.x0) / n
            xa, xb = r.x0 + m.start() * w, r.x0 + m.end() * w
            f = split_glued(m.group())
            if f:
                c = int(round(f * len(_norm(m.group()))))
                xm = xa + f * (xb - xa)
                out += [(_norm(m.group())[:c], xa, r.y0, xm, r.y1), (_norm(m.group())[c:], xm, r.y0, xb, r.y1)]
            else:
                out.append((m.group(), xa, r.y0, xb, r.y1))
    return out


def titles(words, near=()):
    """near = heading rows' y centres: a title OCR garbled ('Kiekoff Foruns') counts at a lower match when a heading row
    sits just below it. section titles anywhere on the page: a line (or two neighbours) that IS a section name, a prefix INDIVIDUAL and a
    suffix LEADERS allowed -> [(section, xc, y0, y1)]"""
    from rapidfuzz import fuzz
    rs = [(str(r.text), r.x0, r.y0, r.x1, r.y1) for r in words.itertuples()]
    for a in list(rs):
        nb = [b for b in rs if b is not a and abs(b[2] - a[2]) < 0.006 and 0 <= b[1] - a[3] < 0.035]
        if nb:
            b = min(nb, key=lambda b: b[1])
            rs.append((a[0] + " " + b[0], a[1], min(a[2], b[2]), b[3], max(a[4], b[4])))
    out = []
    near_rows = near
    for t, x0, y0, x1, y1 in rs:
        n = re.sub(r"[^A-Z]", "", t.upper())
        n = re.sub(r"^IND[A-Z]{5,8}AL", "", n)
        n = re.sub(r"LEADERS$", "", n)
        if not 6 <= len(n) <= 22:
            continue
        s, sc = max(((s, max(fuzz.ratio(v, n) for v in vs)) for s, vs in TITLES.items()), key=lambda p: p[1])
        if sc >= 84 or (sc >= 66 and len(n) >= 6 and any(0.008 <= y - (y0 + y1) / 2 <= 0.045 for y in near_rows)):
            out.append((s, (x0 + x1) / 2, y0, y1, sc))
    out.sort(key=lambda t: -t[4])
    keep = []                                    # the better of two readings of one title
    for t in out:
        if not any(abs(t[2] - k[2]) < 0.012 and abs(t[1] - k[1]) < 0.12 for k in keep):
            keep.append(t)
    return sorted([t[:4] for t in keep], key=lambda t: t[2])


def columns(line, toks):
    """one heading run -> its columns [(x centre, {classes})]: words stacked over each other (YDS / GAINED) are one"""
    cols = []
    for k, x0, x1 in sorted(line, key=lambda c: (c[1] + c[2]) / 2):
        xc = (x0 + x1) / 2
        if cols and min(x1, cols[-1][2]) - max(x0, cols[-1][1]) > 0.35 * min(x1 - x0, cols[-1][2] - cols[-1][1]):
            c = cols[-1]
            c[0].add(k); c[1] = min(c[1], x0); c[2] = max(c[2], x1)
        else:
            cols.append([{k}, x0, x1])
    return [((a + b) / 2, ks) for ks, a, b in cols]


def signature(ks):
    """the section a heading run can only belong to, or None"""
    al = set().union(*ks) if ks else set()
    if "FUM" in al and ("OWN" in al or "OPP" in al):
        return "FUMBLES"
    if "COMP" in al or "PCT" in al:
        return "PASSING"
    if "NET" in al and ("GAIN" in al or "LOST" in al):
        return "RUSHING"
    return None


def codes_for(section, ks):
    """the columns' codes by their own heading words in this section -> list (None = a column we do not read)"""
    out = []
    net = any("NET" in k for k in ks)
    if section == "FUMBLES":
        side = None
        for k in ks:
            if "FUM" in k or ("N" in k and side is None and "FUM" not in out):
                out.append("FUM")
            elif "OWN" in k:
                side = "OWN"; out.append("OWNREC")
            elif "OPP" in k:
                side = "OPP"; out.append("OPPREC")
            elif "TD" in k:
                out.append((side or "F") + "TD")
            elif "LG" in k:
                out.append(side + "LG" if side else None)
            elif "OB" in k:
                out.append("OUTBDS")
            elif k & {"YDS", "ADV", "RET"}:
                out.append(side + "YDS" if side else None)
            else:
                out.append(None)
        return out
    for k in ks:
        if "TKD" in k or (section == "PASSING" and k == {"YDS"} and out and out[-1] == "YDS"):    # TKD over YDS, the TKD lost
            c = "TKD"
        elif "TB" in k or "IN20" in k:
            c = "TB" if "TB" in k else "IN20"
        elif "PCT" in k:
            c = "PCT"
        elif "COMP" in k and section == "PUNT RETURNS":       # FC (fair catches) read 'PC'
            c = "FC"
        elif "COMP" in k:
            c = "COMP"
        elif "LG" in k:                       # LONG over GAIN / PASS / CATCH
            c = "LG"
        elif "AVG" in k:
            c = "AVG"
        elif "BLK" in k:
            c = "BLK"
        elif "FC" in k:
            c = "FC"
        elif "TD" in k:
            c = "TD"
        elif "NET" in k:
            c = "YDS"
        elif "LOST" in k:
            c = "YLOST" if section == "RUSHING" else "TKD"
        elif "GAIN" in k:
            c = "YGAIN" if net else "YDS"
        elif "INT" in k:
            c = "INT" if section == "PASSING" else "NO"
        elif "I1" in k:
            c = "INT" if section == "PASSING" else None
        elif "YDS" in k:
            c = "YGAIN" if net and section == "RUSHING" else "YDS"
        elif "N" in k or "REC" in k:
            c = "ATT" if section in ("RUSHING", "PASSING") else "NO"
        else:
            c = None
        out.append(c)
    return out


def tables(words, H, W, why):
    """the page's heading runs -> [dict(section, y0, y1 (heading band px), cols [(xc px, code)], name_x0)]"""
    tk = tokens(words)
    hd = [(cls(t), x0, (y0 + y1) / 2, x1, y1 - y0) for t, x0, y0, x1, y1 in tk]
    hd = [h for h in hd if h[0]]
    nm = [((x0 + x1) / 2, (y0 + y1) / 2, x0) for t, x0, y0, x1, y1 in tk if _norm(t) in NAMEW]
    T = titles(words)
    ty = [(t[2] + t[3]) / 2 for t in T]
    # lines of heading words
    hd = [h for h in hd if not any(abs(h[2] - (t[2] + t[3]) / 2) < 0.004 and abs((h[1] + h[3]) / 2 - t[1]) < 0.12 and t[0] != "-" for t in T)
          or h[0] not in ("PASSW", "INT")]
    lines = []
    for h in sorted(hd, key=lambda h: h[2]):
        if lines and h[2] - np.mean([g[2] for g in lines[-1]]) <= 0.007:
            lines[-1].append(h)
        else:
            lines.append([h])
    # the printed line 'YDS LOST ATT TO PASS' under passing is no heading row
    topass = [(y0 + y1) / 2 for t, _x, y0, _x1, y1 in tk if _norm(t) in ("TO", "ATTEMPTING") or _norm(t) == "TOPASS"]
    lines = [ln for ln in lines if not ({"LOST"} <= {g[0] for g in ln} and any(abs(np.mean([g[2] for g in ln]) - y) < 0.008 for y in topass))]
    lines = [ln for ln in lines if len({g[0] for g in ln if g[0] in STRONG}) >= 2]
    # a heading printed on two lines: the thinner one joins the fuller when they are within 0.017
    merged = []
    for ln in lines:
        if merged and np.mean([g[2] for g in ln]) - np.mean([g[2] for g in merged[-1]]) <= 0.02:
            merged[-1] += ln
        else:
            merged.append(list(ln))
    # lone second-line words (GAIN under LONG, INT under HAD)
    for h in hd:
        for ln in merged:
            if h not in ln and abs(h[2] - np.mean([g[2] for g in ln])) <= 0.016 and \
                    any(min(h[3], g[3]) - max(h[1], g[1]) > 0 for g in ln):
                ln.append(h); break
    rows_y = [float(np.median([g[2] for g in ln])) for ln in merged]
    T = titles(words, rows_y)
    out = []
    for ln in merged:
        yc = float(np.median([g[2] for g in ln])); hh = float(np.median([g[4] for g in ln]))
        ytop, ybot = min(g[2] for g in ln) - hh / 2, max(g[2] for g in ln) + hh / 2
        names = sorted(x for x, y, _x0 in nm if ytop - 0.012 <= y <= ybot + 0.012)
        # words on the heading line OCR garbled ('YD6', 'L3N', 'sux'): columns with an unknown name
        lo, hi = min(g[1] for g in ln), max(g[3] for g in ln)
        mainy = [g[2] for g in ln if g[0] in STRONG]
        unk = [("?", x0, (ya + yb) / 2, x1, yb - ya) for t, x0, ya, x1, yb in tk
               if cls(t) is None and _norm(t) not in NAMEW and 2 <= len(_norm(t)) <= 5 and re.search("[A-Za-z]", t)
               and lo - 0.07 <= x0 and x1 <= hi + 0.07 and x1 - x0 < 0.07 and min(abs((ya + yb) / 2 - y) for y in mainy) < 0.006
               and not any(min(x1, g[3]) - max(x0, g[1]) > 0 for g in ln)]
        cols = columns([(g[0], g[1], g[3]) for g in ln + unk], tk)
        runs, cur = [], []
        for c in cols:
            if cur:
                gap = c[0] - cur[-1][0]
                sp = np.median(np.diff([k[0] for k in cur])) if len(cur) > 1 else 0.06
                if any(cur[-1][0] < x < c[0] for x in names) or gap > max(0.09, 2.2 * sp):
                    runs.append(cur); cur = []
            cur.append(c)
        runs.append(cur)
        # two teams' runs with no word read between them: the first column's class comes round again half way
        split = []
        for r in runs:
            k0 = next(iter(r[0][1] & {"N", "FUM"}), None)
            again = [i for i, c in enumerate(r) if i >= 2 and k0 in c[1]] if k0 else []
            if again and "OWN" not in set().union(*[c[1] for c in r]):
                split += [r[:again[0]], r[again[0]:]]
            else:
                split.append(r)
        for r in split:
            if len(r) < 2:
                continue
            x0, x1 = r[0][0], r[-1][0]
            above = [t for t in T if -0.004 <= yc - (t[2] + t[3]) / 2 <= 0.075 and t[3] <= ytop + 0.012]
            s = None
            if above:
                ly = max((t[2] + t[3]) / 2 for t in above)
                same = [t for t in above if abs((t[2] + t[3]) / 2 - ly) < 0.012]
                s = min(same, key=lambda t: abs(t[1] - (x0 - 0.06 + x1) / 2))[0]
            sig = signature([c[1] for c in r])
            if sig and s != sig:
                s = sig
            out.append(dict(section=s, y0=ytop * H, y1=ybot * H, cols=[(c[0] * W, c[1]) for c in r], yc=yc * H,
                            titled=bool(above)))
    name_rows(out)
    # a second team's table under the first (no title of its own) takes the section above when the headings are the same
    for i, t in enumerate(out):
        if t["section"] is None:
            for u in reversed(out[:i]):
                if u["section"] not in (None, "-") and abs(u["cols"][0][0] - t["cols"][0][0]) < 0.04 * W and \
                        [min(k) for _x, k in u["cols"]] == [min(k) for _x, k in t["cols"]]:
                    t["section"] = u["section"]; break
        if t["section"] is None:
            why.append(("-", "-", "a heading run with no title"))
    return out, T


SEQ = [s.split(",") for s in (
    "RUSHING,PASSING,PASS RECEIVING,KICKOFF RETURNS,PUNTING,PUNT RETURNS,INTERCEPTIONS",
    "RUSHING,PASSING,PASS RECEIVING,PUNT RETURNS,KICKOFF RETURNS,INTERCEPTIONS",
    "RUSHING,PASSING,PASS RECEIVING,INTERCEPTIONS,PUNTING,PUNT RETURNS,KICKOFF RETURNS,FUMBLES",
    "PUNTING,PUNT RETURNS,KICKOFF RETURNS,INTERCEPTIONS,FUMBLES", "INTERCEPTIONS,PUNTING,PUNT RETURNS,KICKOFF RETURNS")]


def name_rows(ts):
    """a heading row whose title OCR lost takes its section when it stands between (or next to) named rows exactly where
    every known printing that fits the named ones puts one section; never two different answers"""
    rows = []
    for t in sorted(ts, key=lambda t: t["yc"]):
        if rows and t["yc"] - rows[-1][0]["yc"] <= 12:
            rows[-1].append(t)
        else:
            rows.append([t])
    names = []
    for r in rows:
        ss = {t["section"] for t in r if t["section"]}
        names.append(next(iter(ss)) if len(ss) == 1 else None)
        if len(ss) == 1:                                     # one team's run named, the other's title too far: same row
            for t in r:
                t["section"] = names[-1]
    if not any(n is None for n in names) or sum(n not in (None, "-") for n in names) < 1:
        return
    fits = set()
    for q in SEQ:
        for a in range(len(q) - len(names) + 1):
            w = q[a:a + len(names)]
            if all(n is None or n == v for n, v in zip(names, w)):
                fits.add(tuple(w))
    if len(fits) == 1:
        for r, v in zip(rows, next(iter(fits))):
            for t in r:
                t["section"] = v


def known(t):
    """the table's columns are, in order, a printing's own (ORDERS)"""
    s = " ".join(c or "?" for c in t["codes"])
    return s in ORDERS.get(t["section"], ()) or s in EXACT.get(t["section"], ())


def known_head(t):
    """known once the unread columns at its right end are left off (the 1970s typed punting table ends in O/B and DN)"""
    c = list(t["codes"])
    while c and c[-1] is None:
        c.pop()
    return len(c) >= 3 and known(dict(t, codes=c))


def trim(t):
    """a jersey-number heading before the name ('NO', the NAME unread) or the next team's at the right end is no column of
    this table -> (xs, codes) without it, when what is left is a printing's own order (unread headings may be among it)"""
    if known(t) or known_head(t):
        return None
    n = len(t["codes"])
    for lo, hi in ((1, n), (2, n), (0, n - 1), (1, n - 1), (2, n - 1)):
        c = t["codes"][lo:hi]
        if len(c) < 3 or any(x not in ("NO", None) for x in t["codes"][:lo] + t["codes"][hi:]) or "NO" not in t["codes"][:lo] + t["codes"][hi:]:
            continue
        u = dict(t, codes=c, xs=t["xs"][lo:hi])
        if known(u) or known_head(u) or fill(u):
            return u["xs"], fill(u) or c
    return None


def fill(t):
    """a heading or two unread, the rest read, and ONE printing of that length agrees with all that were -> its codes"""
    c = t["codes"]
    if known(t) or len([x for x in c if x]) < 3 or c.count(None) > 2:
        return None
    m = {o for d in (ORDERS, EXACT) for o in d.get(t["section"], ()) if len(o.split()) == len(c) and
         all(a is None or a == b for a, b in zip(c, o.split()))}
    return m.pop().split() if len(m) == 1 else None


def complete(ts, W):
    """headings OCR missed in one team's run come from the other's: the two runs on a line are one printing, shifted"""
    for t in ts:
        if t["section"] == "RUSHING":                         # after NET no yards column follows: a TD misread 'YD'
            net = next((i for i, (_x, k) in enumerate(t["cols"]) if "NET" in k), 99)
            t["cols"] = [(x, {"?"} if i > net and k == {"YDS"} else k) for i, (x, k) in enumerate(t["cols"])]
        ks = [k for _x, k in t["cols"]]
        t["codes"] = codes_for(t["section"], ks)
        t["xs"] = [x for x, _k in t["cols"]]
        g = np.diff(t["xs"])
        # settled by the printings where a heading is unknown, repeated, or a column's width is missing between two
        if not known(t) or (len(g) > 1 and g.max() > 1.7 * np.median(g)) or len(g) == 1:
            cs = list(zip(t["xs"], ks))
            dup = [(x, {"?"} if k == {"YDS"} and any(k2 == {"YDS"} for _x, k2 in cs[:i]) else k) for i, (x, k) in enumerate(cs)]
            tries = [cs]
            if ks[0] == {"?"}:                                # a garbled NAME read as the run's first heading
                tries.append(cs[1:])
            tries += [[c for c in cs if c[1] != {"?"}], dup]  # a stray word on the line, not a column; AVG read as YDS
            r = None
            for v in tries:
                if r is None and len(v) >= 2:
                    r = resolve(t["section"], [x for x, _k in v], [k for _x, k in v])
            if r is not None:
                t["xs"], t["codes"] = r
                t["settled"] = True
    pairs = [(a, b) for a in ts for b in ts if a is not b and a["section"] == b["section"] and
             (abs(a["yc"] - b["yc"]) < 12 or abs(a["xs"][0] - b["xs"][0]) < 0.05 * W)]
    for a, b in pairs:
        ca = {c: x for c, x in zip(a["codes"], a["xs"]) if c}
        cb = {c: x for c, x in zip(b["codes"], b["xs"]) if c}
        both = [c for c in ca if c in cb]
        miss = [c for c in cb if c not in ca]
        if len(both) < 2 or not miss:
            continue
        d = float(np.median([ca[c] - cb[c] for c in both]))
        if max(abs(ca[c] - cb[c] - d) for c in both) > 0.02 * W:
            continue
        a0 = (list(a["xs"]), list(a["codes"]))
        for c in miss:
            x = cb[c] + d
            j = next((i for i, v in enumerate(a["xs"]) if a["codes"][i] is None and abs(v - x) < 0.015 * W), None)
            if j is not None:
                a["codes"][j] = c
            elif all(abs(v - x) > 0.015 * W for v in a["xs"]):
                a["xs"].append(x); a["codes"].append(c)
        o = np.argsort(a["xs"])
        new = dict(a, xs=[a["xs"][i] for i in o], codes=[a["codes"][i] for i in o])
        a["xs"], a["codes"] = a0
        if known(new) or not known(a):
            a["xs"], a["codes"] = new["xs"], new["codes"]
        if not known(a) and known(b) and len(both) >= 2:            # the other team's run whole, moved over
            a["xs"], a["codes"] = [x + d for x in b["xs"]], list(b["codes"])
    for t in ts:
        n = len(t["codes"]) - next((i for i, c in enumerate(reversed(t["codes"])) if c), 0)       # unread ones at the right end
        t["codes"] = fill(t) or (fill(dict(t, codes=t["codes"][:n])) or t["codes"][:n]) + t["codes"][n:]
        t["xs"], t["codes"] = trim(t) or (t["xs"], t["codes"])


def _clean(img):
    """the printed lines whitened, a stroke that crosses one kept (scoresheet_form's underline removal, whole page)"""
    b = cv2.GaussianBlur(img, (0, 0), 1.0)
    bw = ((b < 150) | (cv2.adaptiveThreshold(b, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 41, 14) > 0)).astype(np.uint8)
    rl = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, 40), np.uint8))
    vl = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((110, 1), np.uint8))
    band = cv2.dilate(rl, np.ones((5, 1), np.uint8)) | cv2.dilate(vl, np.ones((1, 5), np.uint8))
    near = cv2.dilate(bw & (1 - band), np.ones((9, 3), np.uint8))
    out = img.copy()
    out[(band & (1 - near)).astype(bool)] = 255
    ink = bw & (1 - (band & (1 - near)))
    return out, ink, rl, bw


def _vrules(bw, xa, xb, y0, y1):
    """printed column rules: ink that runs most of the table's height (a written 1 never does; a rule may be broken)"""
    if y1 - y0 < 90:
        return []
    sub = cv2.dilate(bw[y0:y1, xa:xb], np.ones((1, 3), np.uint8))
    prof = sub.mean(0)
    on = np.flatnonzero(prof >= 0.72)
    out = []
    for i in on:
        if out and i - out[-1][-1] <= 4:
            out[-1].append(i)
        else:
            out.append([i])
    return [xa + int(np.mean(r)) for r in out]


def row_lines(ink, rl, xa, xb, y0, y1):
    """the written lines of one table: ink's row profile over the value columns -> [(top, bottom)], and the drawn lines' ys"""
    sub = ink[y0:y1, xa:xb]
    n, lab, st, _c = cv2.connectedComponentsWithStats(sub, connectivity=8)
    comps = [(st[i][1], st[i][1] + st[i][3]) for i in range(1, n) if st[i][3] >= 11 and st[i][4] >= 18 and st[i][3] <= 75 and st[i][2] <= 110]
    lines = []
    if comps:
        h = float(np.median([b - a for a, b in comps]))
        for a, b in sorted(comps, key=lambda c: (c[0] + c[1]) / 2):
            m = (a + b) / 2
            if lines and m - np.mean([(p + q) / 2 for p, q in lines[-1]]) <= 0.62 * h:
                lines[-1].append((a, b))
            else:
                lines.append([(a, b)])
    out = []
    for g in lines:
        out.append((y0 + int(np.median([a for a, _b in g])), y0 + int(np.median([b for _a, b in g])), len(g)))
    prof = rl[y0:y1, xa:xb].mean(1)
    ys = [y0 + i for i in np.flatnonzero(prof > 0.45)]
    drawn = []
    for y in ys:
        if drawn and y - drawn[-1][-1] <= 6:
            drawn[-1].append(y)
        else:
            drawn.append([y])
    return out, [int(np.mean(d)) for d in drawn]


def _words_at(words, H, W, top, bot, cuts, good):
    """what the page's OCR words say in each cell of one row: a third read of a typed number, never the recorded one"""
    yc, xc = (words.y0 + words.y1) / 2 * H, (words.x0 + words.x1) / 2 * W
    r = words[(yc >= top) & (yc <= bot)]
    x = xc[r.index]
    return ["".join(t for _x, t in sorted(zip(x[(x >= cuts[i]) & (x < cuts[i + 1])], r.text[(x >= cuts[i]) & (x < cuts[i + 1])].astype(str)))) for i in good]


def groups(img, words, why):
    H, W = img.shape
    ts, T = tables(words, H, W, why)
    ts = [t for t in ts if t["section"] is not None]
    complete([t for t in ts if t["section"] != "-"], W)
    if not any(t["section"] != "-" for t in ts):
        return [], "CLUB NO_TABLES"
    clean, ink, rl, vink = _clean(img)
    tk = tokens(words)
    stops = [(t[2] * H, t[1] * W) for t in T] + [((y0 - 0.010) * H, (x0 + x1) / 2 * W) for t, x0, y0, x1, y1 in tk
                                                 if _norm(t) in ("LOST", "ATTEMPTING")]
    out, seen = [], set()
    for t in sorted([t for t in ts if t["section"] != "-"], key=lambda t: (round(t["yc"] / 20), t["xs"][0])):
        xs, codes, s = t["xs"], t["codes"], t["section"]
        good = [i for i, c in enumerate(codes) if c]
        if len(good) < 2 or not (known(t) or known_head(t)):
            why.append(("-", s, f"headings not told apart: {codes}")); continue
        sp = float(np.median(np.diff(xs)))
        b = [xs[0] - min(sp, xs[1] - xs[0]) * 0.55] + [(p + q) / 2 for p, q in zip(xs, xs[1:])] + [xs[-1] + 0.75 * min(sp, 0.08 * W) + 0.005 * W]
        # the name column: from the table to the left (or the page edge) to the first value column
        lefts = [u["xs"][-1] + 0.02 * W for u in ts if u is not t and u.get("xs") and abs(u["yc"] - t["yc"]) < 0.02 * H and u["xs"][-1] < xs[0]]
        nx0 = int(max(max(lefts, default=0), b[0] - 0.30 * W, 0))
        x_lo, x_hi = nx0, b[-1]
        y0 = int(t["y1"] + 2)
        ends = [u["y0"] for u in ts if u["y0"] > t["y1"] + 0.012 * H and u["cols"][0][0] < x_hi and u["cols"][-1][0] > x_lo]
        ends += [y for y, x in stops if y > t["y1"] + 0.008 * H and (x_lo - 0.25 * W < x < x_hi + 0.25 * W)]
        y1 = int(min(ends + [y0 + 0.42 * H, H - 1]) - 2)
        if y1 - y0 < 15:
            why.append(("-", s, "no room under the headings")); continue
        # printed column rules beat the midpoints where one runs beside them
        vr = _vrules(vink, int(max(0, b[0] - 30)), int(min(W, b[-1] + 30)), y0, y1)
        cuts = []
        for j, x in enumerate(b):
            lim = 0.42 * sp
            c = min(vr, key=lambda v: abs(v - x), default=None)
            cuts.append(int(c) if c is not None and abs(c - x) <= lim and (j == 0 or c > xs[j - 1] - 0.1 * sp) and
                        (j == len(xs) or c < xs[j] + 0.1 * sp) else int(x))
        cuts = [max(0, min(W - 1, c)) for c in cuts]
        if any(q - p < 14 for p, q in zip(cuts, cuts[1:])):
            why.append(("-", s, "columns too narrow")); continue
        lines, drawn = row_lines(ink, rl, cuts[0], cuts[-1], y0, y1)
        if not lines:
            why.append(("-", s, "no rows")); continue
        hmed = float(np.median([q - p for p, q, _n in lines]))
        # the printed word TOTAL(S) in this table's name column
        tw = [(ya + yb) / 2 * H for w, xa, ya, xb, yb in tk if _norm(w).startswith("TOTA") and x_lo <= (xa + xb) / 2 * W <= cuts[0] + 10
              and y0 <= (ya + yb) / 2 * H <= y1 + 0.02 * H]
        if cuts[0] - nx0 < 0.05 * W:
            why.append(("-", s, "no name column")); continue
        rows, tot, wr = [], None, []
        for j, (p, q, _n) in enumerate(lines):
            c = (p + q) / 2
            half = max((q - p) / 2 + 9, 0.72 * hmed)
            lo = (lines[j - 1][0] + lines[j - 1][1]) / 2 + 0.55 * hmed if j else 0
            hi = (lines[j + 1][0] + lines[j + 1][1]) / 2 - 0.55 * hmed if j + 1 < len(lines) else H
            top, bot = int(max(0, lo, c - half)), int(min(H, hi, c + half))
            if bot - top < 14:
                continue
            crop = [clean[top:bot, nx0:cuts[0]]] + [clean[top:bot, cuts[i]:cuts[i + 1]] for i in good]
            wr.append(_words_at(words, H, W, top, bot, cuts, good))
            nink = int(ink[top + 2:bot - 2, nx0 + 6:max(nx0 + 7, cuts[0] - 4)].sum())
            is_tot = any(abs(c - y) <= 0.75 * max(hmed, 26) for y in tw)
            if not is_tot and rows and nink < 60 and _n >= 2:
                # no name and values: the totals under a drawn line, else a total the sheet does not label
                is_tot = True
            if is_tot:
                tot = crop
                break
            rows.append(crop)
        if not rows:
            why.append(("-", s, "no player rows")); continue
        side = "V" if (xs[0] + xs[-1]) / 2 < W / 2 else "H"
        if (side, s) in seen:
            side = "H" if side == "V" else "V"           # stacked teams: the second table of a section is the other team
        if (side, s) in seen:
            why.append((side, s, "a third table of one section")); continue
        seen.add((side, s))
        heads = ["/".join(sorted(k)) for k in ([dict(t["cols"]).get(xs[i], {codes[i]}) for i in good])]
        out.append((side, s, rows, tot, heads, [codes[i] for i in good], wr))
    return out, None


def pick_words(img, passes):
    """one page, several OCR passes (12-27: a pass that loses one heading loses the table): the pass whose headings give the
    most cells; the first where they tie"""
    def cells(words):
        i2, w2 = SS.deskew(img, words)
        g, _st = groups(i2, w2, [])
        return sum(len(t[5]) * len(t[2]) for t in g) if g else 0
    return passes[0] if len(passes) < 2 else max(passes, key=cells)


def read(img, words, net, why=None):
    """-> (status, C, D the composed image, G its sections) or (status, None, None, [])"""
    why = why if why is not None else []
    img, words = SS.deskew(img, words)
    g, st = groups(img, words, why)
    if not g:
        return st or "CLUB NO_SECTIONS", None, None, []
    st, C, D, G = SS.compose_and_read([t[:6] for t in g], net, aspect=True)
    for s, t in zip(G, g):
        s["layout"] = "club"
        s["wreads"] = t[6]                                    # per row (the totals row last), the OCR words standing in each cell
    return st, C, D, G
