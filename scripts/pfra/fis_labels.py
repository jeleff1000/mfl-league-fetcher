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


def rules(img, axis, x0, x1, y0, y1, frac=0.5):
    """printed rules inside a box: axis 'h' -> y positions, 'v' -> x positions (de-dithered first)"""
    b = cv2.GaussianBlur(img, (0, 0), 1.5)
    # LOCAL contrast (12-14: a 1976 page's grey rules never pass a fixed < 170 cut): a pixel is ink when it is darker
    # than its neighbourhood, plus the fixed cut for solid rules
    ad = cv2.adaptiveThreshold(b, 1, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY_INV, 31, 10)
    bw = ((b < 170) | (ad > 0)).astype(np.uint8)[y0:y1, x0:x1]
    if not bw.size:
        return []
    if axis == "h":
        # DOTTED rules (12-14: the 1978 printing rules its player rows with dots - unseen, so rows merged): close the
        # gaps along the row first, then keep only long runs
        bw = cv2.morphologyEx(bw, cv2.MORPH_CLOSE, np.ones((1, 15), np.uint8))
        m = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, max(30, (x1 - x0) // 6)), np.uint8)); prof = m.mean(1)
    else:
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
        if len(vx) >= 2:
            px0, px1 = vx[0], vx[-1]
        for s, ly0, ty0, ty1, nxt in B:
            top = int(ly0 * H) - 8
            bot = int(ty1 * H) + 12 if ty1 else int(nxt * H) - 4
            hy = [y for y in rules(img, "h", px0, px1, top, bot, 0.5)]
            vxs = rules(img, "v", px0, px1, top, bot, 0.35)
            ncol = len(SECTIONS[s])
            if len(hy) < 2:
                why.append((p, s, f"rows: {len(hy)} rules")); continue
            # value columns from the rule intervals (12-14, 1982 Bucs at Vikings rushing read one column left: a double
            # rule left of ATT made a SLIVER interval and the cut page edge lost the TD column's closing rule):
            #   slivers (< 45% of the median value-column width) are not columns; the widest interval at the left is
            #   the NAME column; one value column short at the outer edge = a cut page: closed at the median width
            iv = [(a, b) for a, b in zip(vxs, vxs[1:]) if b - a > 8]
            if len(iv) < 2:
                why.append((p, s, f"columns: {len(vxs)} rules")); continue
            wide = max(range(len(iv)), key=lambda i: iv[i][1] - iv[i][0])
            name_iv = iv[wide] if wide <= 1 else None
            val = iv[wide + 1:] if name_iv else iv
            med = float(np.median([b - a for a, b in val])) if val else 0
            val = [(a, b) for a, b in val if b - a >= 0.45 * med]
            if len(val) == ncol - 1 and val:
                wd = int(np.median([b - a for a, b in val]))
                val = val + [(val[-1][1], min(W - 1, val[-1][1] + wd))]
            if len(val) < ncol:
                why.append((p, s, f"columns: {len(val)} value intervals for {ncol}")); continue
            cols = val[-ncol:]
            name_col = (name_iv[0], cols[0][0]) if name_iv else (px0, cols[0][0])
            # rows: bands between consecutive rules below the header row; the TOTALS row is the band holding its label
            bnds = [(a, b) for a, b in zip(hy, hy[1:]) if b - a > 0.006 * H]
            if not bnds:
                why.append((p, s, "rows: no bands")); continue
            # the HEADER is the band holding the section's label (12-14, 1982 Vikings passing: the rule under the
            # header row was missed, the header band swallowed the one passer's row and his values were never read);
            # a band much taller than the section's rows holds a missed rule: split at the row height
            lc = (ly0 * H + 4)
            hi = next((i for i, (a, b) in enumerate(bnds) if a - 6 <= lc <= b + 6), 0)
            # the ROW HEIGHT from the low end of the band heights (merged bands must not set it: with most rules missed the
            # median band was itself a merge and nothing split)
            hts = [b - a for a, b in bnds if b - a >= 0.012 * H]
            med = float(np.percentile(hts, 25)) if len(hts) > 2 else float(min(b - a for a, b in bnds))
            fixed = []
            for a, b in bnds:
                n = int(round((b - a) / med)) if med > 0 else 1
                if n >= 2:
                    step = (b - a) / n
                    fixed += [(int(a + i * step), int(a + (i + 1) * step)) for i in range(n)]
                else:
                    fixed.append((a, b))
            bnds = fixed
            hi = next((i for i, (a, b) in enumerate(bnds) if a - 6 <= lc <= b + 6), hi)
            header, body = bnds[hi], bnds[hi + 1:]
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
            out.append(dict(panel=p, section=s, header=header, rows=body, totals=totals, cols=cols, name_col=name_col))
    return out


ADDITIVE = {"ATT", "YDS", "TD", "COMP", "INT", "NO", "FC", "TB", "IN20", "FUM", "OWNREC", "OWNYDS", "OWNTD", "OPPREC",
            "OPPYDS", "OPPTD", "OUTBDS"}      # columns whose player rows sum to the TOTALS row (not AVG, LG, TKD)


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
        for (i, c), ls in DR.vote(net, crops).items():
            col = SECTIONS[s["section"]][c]
            # 12-14 (Joe's read sheets): averages are decimals ('3.8' was read and then rejected as not an integer)
            lit = "0" if ls == ["-", "-", "-"] else DR.agreed(ls, r"-?\d{1,3}(\.\d{1,2})?" if col == "AVG" else r"-?\d{1,3}")
            # a MINUS the digit reader does not emit ('-3' read '3': a rushing total then fails by 6)
            if lit and lit[0] != "-" and col in SIGNED and _minus(crops[(i, c)]):
                lit = "-" + lit
            rows.append(dict(panel=s["panel"], section=s["section"], row=i, col=col,
                             total=i == tot_row and s["totals"] is not None, literal=lit, votes="|".join(ls)))
    return pd.DataFrame(rows, columns=["panel", "section", "row", "col", "total", "literal", "votes"])


SIGNED = {"YDS", "AVG", "LG", "OWNYDS", "OPPYDS"}       # columns where a value can be negative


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


def _cands(literal, votes):
    """a cell's candidate values: its agreed literal first, then each CRNN vote (a dash = 0); integers only"""
    out = []
    for v in [literal] + (str(votes).split("|") if votes else []):
        v = "0" if v == "-" else v
        if v is not None and re.fullmatch(r"-?\d{1,3}", str(v)) and int(v) not in out:
            out.append(int(v))
    return out


def solve(body, total, limit=20000):
    """the column solver: choose one candidate per player cell (and for the TOTALS cell) so the rows sum to the total.
    Unique solution with the fewest changes from the agreed literals -> {index: value} (+ 'TOTAL'), else None"""
    import itertools
    cells = [(i, _cands(l, v)) for i, l, v in body]
    tot = _cands(*total)
    if not tot or any(not c for _, c in cells):
        return None
    n = 1
    for _, c in cells:
        n *= len(c)
    if n * len(tot) > limit:
        return None
    best, nbest, sols = None, 10 ** 9, 0
    for t in tot:
        for combo in itertools.product(*[c for _, c in cells]):
            if sum(combo) != t:
                continue
            ch = sum(1 for (_, c), v in zip(cells, combo) if v != c[0]) + (t != tot[0])
            if ch < nbest:
                best, nbest, sols = (combo, t), ch, 1
            elif ch == nbest:
                sols += 1
    if best is None or sols != 1:
        return None
    sol = {i: v for (i, _), v in zip(cells, best[0])}
    sol["TOTAL"] = best[1]
    return sol


def checks(C):
    """per panel x section x additive column: player rows sum == the TOTALS row -> PROVEN; a column that misses is
    SOLVED when exactly one least-change choice among its cells' CRNN votes makes it sum (the repaired literals are
    written back into C as 'solved'); a blank player cell counts 0 (blank != a value, but it adds nothing to a total)"""
    out = []
    C["solved"] = None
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
                cmd_draw.net = DR.load_net(str(PFP.DERIVED / "grid_ed0" / "work" / "crnn_team_r1.pt"))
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
