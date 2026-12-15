"""LABEL-ANCHORED reading of the unofficial DEFENSIVE STATISTICS form (12-14). def_read finds each page's grid from its
printed rules and refuses a page where that fails - 1978-90: 709 NO_PANELS + 337 NO_ROWS of 1,240 unread pages, many of
them DITHERED scans (every stroke is dots: a long-kernel opening erases the rules) or faint ones. This form's typed
column headings - 8 per panel in a known order - are read by the headings pass (census_heads: RapidOCR at 90 deg), so:
  columns  each panel's column centres fitted as a LINE to the headings found (fuzzy vocabulary; x = start + pitch * i:
           a heading OCR missed does not matter), edges at +- pitch / 2
  rows     the page's horizontal rules (found on a de-dithered copy: blur + threshold) inside the value columns, as ONE
           equal-pitch lattice fitted by least squares - its PHASE from the rules (12-14: rows started at the headings'
           bottom cut every value line in half)
  cells    def_read's own cell reader (same crops, ink test, CRNN votes, literal rule, jersey and name crops) on the scan
           itself (a dithered scan lightly blurred), contrast-stretched so the table's darkest ink is black (light pencil:
           a 1978 page's digits were never darker than 142, the ink test is < 130)
1978 Bills at Browns (dithered; def_read NO_PANELS): TACKLES / ASSISTS as printed on 20 of 22 Bills rows and every Browns
row. A 1978 page def_read read 'OK' with no visitor cells at all: the visitor side read as printed. Spurious reads remain
in sparse columns; the defensive form's landing proofs decide what lands.

    python fis_grid/def_labels.py bulk --out <dir> [--limit N] [--chunk 100]   # worker-format chunks -> def_form.py ingest
"""
import argparse
import json
import sys
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    import def_read as DR  # noqa: E402
except ImportError:          # the fleet: scripts/pfra/def_worker.py is the verbatim copy of fis_grid/def_read.py
    import def_worker as DR  # noqa: E402

VOCAB = {"TACKLES": 0, "ASSISTS": 1, "SACKS": 2, "YARDS LOST": 3, "INTERCEPTIONS": 4, "PASSES DEFENSED": 5,
         "FUMBLES RECOVERED": 6, "BLOCKED PUNT": 7, "FG AND PAT": 7}
W0 = DR.W0
VIA = "labels"
MIN_HEADINGS = 5             # of the panel's 8 column headings, distinct, in order, on the fitted line


def solid(img, sig=2.0, cut=220):
    """de-dither for GEOMETRY: blur the dots into strokes, threshold back to solid ink"""
    b = cv2.GaussianBlur(img, (0, 0), sig)
    return np.where(b < cut, 30, 255).astype(np.uint8)


def dithered(raw):
    """a dithered scan draws strokes as scattered dots: most dark pixels vanish under a 2x2 opening"""
    dark = (raw < 140).astype(np.uint8)
    n = int(dark.sum())
    if n < 1000:
        return False
    return int(cv2.morphologyEx(dark, cv2.MORPH_OPEN, np.ones((2, 2), np.uint8)).sum()) / n < 0.5


def columns(H):
    """heading words (text, x0, x1, y1 in page fractions) -> ({panel: (centres[8], pitch)}, headings' bottom)"""
    from rapidfuzz import fuzz, process
    hits = []
    for r in H.itertuples():
        t = "".join(ch for ch in str(r.text).upper() if ch.isalpha() or ch == " ").strip()
        if len(t) < 4:
            continue
        m = process.extractOne(t, list(VOCAB), scorer=fuzz.ratio)
        if m and m[1] >= 60:
            hits.append((VOCAB[m[0]], (r.x0 + r.x1) / 2, r.y1))
    if not hits:
        return {}, None
    out, ybot = {}, float(np.median([h[2] for h in hits]))
    for panel, (lo, hi) in (("V", (0.0, 0.5)), ("H", (0.5, 1.0))):
        h = sorted({i: x for i, x, _ in hits if lo <= x < hi}.items())
        if len(h) < MIN_HEADINGS:
            continue
        idx = np.array([i for i, _ in h], float); xs = np.array([x for _, x in h])
        a, b = np.polyfit(idx, xs, 1)
        res = np.abs(b + a * idx - xs)
        keep = res < max(0.006, 2.5 * np.median(res))
        if keep.sum() >= 3:
            a, b = np.polyfit(idx[keep], xs[keep], 1)
        # THE FORM'S SIGNATURE (12-14: 1975 sheets of other forms matched 'Passes' / 'Assists' loosely and were read
        # as this form - 5 tackles beside 41 passes defensed): >= MIN_HEADINGS distinct headings in order ON the line,
        # at a plausible pitch; anything less is not this form, never a guess
        on = np.abs(b + a * idx - xs) < 0.012
        if on.sum() >= MIN_HEADINGS and 0.03 < a < 0.06 and (np.diff(xs[on]) > 0).all():
            out[panel] = (b + a * np.arange(8), a)
    return out, ybot


def lattice(ys, y_top, n_max=30):
    """detected horizontal rules -> equal-pitch row bands from the first lattice line at / below y_top"""
    ys = sorted(ys)
    d = np.diff(ys)
    d = d[(d > 60) & (d < 400)]
    if not len(d):
        return []
    p0 = np.median(d[d < 1.5 * d.min()])
    p = float(np.median(d / np.maximum(1, np.round(d / p0))))
    ys = np.array([y for y in ys if y > y_top - 0.3 * p], float)
    if len(ys) < 2:
        return []
    kk = np.round((ys - ys[0]) / p)
    (a, p), *_ = np.linalg.lstsq(np.c_[np.ones(len(ys)), kk], ys, rcond=None)
    first = a - np.floor((a - (y_top - 0.3 * p)) / p) * p
    n = min(n_max, int(round((ys.max() - first) / p)))
    return [(int(first + i * p), int(first + (i + 1) * p)) for i in range(n)]


def rows(img, x_lo, x_hi, y_top):
    bw = (img < 160).astype(np.uint8)[:, x_lo:x_hi]
    prof = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, 60), np.uint8)).mean(1)
    if prof.max() <= 0:
        return []
    return lattice(DR.lines_at(prof > 0.25 * prof.max()), y_top)


def read_cells(img, net, ve_v, ve_h, g, body, names=None):
    """def_read.read_page's cell loop with the geometry given"""
    cimg = DR.clean(img)
    out = []
    name_x = {"V": (max(0, int(ve_v[0] - DR.VIS_NAME_PITCHES * g)), ve_v[0]), "H": (ve_v[-1], ve_h[0])}
    for side, edges in (("V", ve_v), ("H", ve_h)):
        crops, jcrops = {}, {}
        for r, (y0, y1) in enumerate(body):
            inked = False
            for c in range(len(edges) - 1):
                cc = DR.strip_rules(cimg[y0 + 6:y1 - 5, edges[c] + 6:edges[c + 1] - 5])
                if cc.size and DR.has_ink(cc):
                    crops[(r, c)] = cc; inked = True
            if inked:
                nx0, nx1 = name_x[side]
                ncell = cimg[y0 + 4:y1 - 3, nx0 + 6:nx1 - 6]
                if names is not None and ncell.size:
                    names += [(side, r, li, x) for li, x in enumerate(DR.name_lines(ncell))]
                jc = DR.jersey_crop(ncell)
                if jc is not None:
                    jcrops[(r, -1)] = jc
                else:
                    out.append(dict(side=side, row=r, col="JERSEY", votes="", literal=None))
                jr = DR.jersey_crop_right(ncell)
                if jr is not None:
                    jcrops[(r, -2)] = jr
        for (r, c), ls in DR.vote(net, {**crops, **jcrops}).items():
            col = "JERSEY" if c == -1 else "JERSEY_R" if c == -2 else DR.COLS[c]
            lit = "0" if c >= 0 and ls == ["-", "-", "-"] else DR.agreed(ls, r"\d{1,2}" if c < 0 else r"\d{1,3}")
            out.append(dict(side=side, row=r, col=col, votes="|".join(ls), literal=lit))
        for k in crops:
            if not any(o["side"] == side and o["row"] == k[0] and o["col"] == DR.COLS[k[1]] for o in out):
                out.append(dict(side=side, row=k[0], col=DR.COLS[k[1]], votes="", literal=None))
    return out


def read_page(raw, heads, net, names=None):
    """raw: the page at W0 width (grey); heads: its headings-pass words (text, x0, x1, y1) -> (status, rows)"""
    if raw.shape[1] != W0:
        raw = cv2.resize(raw, (W0, int(round(raw.shape[0] * W0 / raw.shape[1]))), interpolation=cv2.INTER_AREA)
    geo_img = solid(raw)
    cells_img = cv2.GaussianBlur(raw, (0, 0), 1.2) if dithered(raw) else raw
    Hh, W = geo_img.shape
    cols, ybot = columns(heads)
    if set(cols) != {"V", "H"}:
        return "NO_HEADINGS", []
    edges = {p: [int(round(x)) for x in list(c * W - a * W / 2) + [c[-1] * W + a * W / 2]] for p, (c, a) in cols.items()}
    if edges["V"][0] < 0 or edges["H"][-1] > W + 40 or edges["V"][-1] > edges["H"][0]:
        return "BAD_COLUMNS", []
    g = float(np.mean([cols[p][1] for p in cols])) * W
    body = rows(geo_img, max(0, edges["V"][0]), edges["V"][-1], int(ybot * Hh) + 10)
    if len(body) < 5:
        return "NO_ROWS_LABELS", []
    y0, y1 = body[0][0], body[-1][1]
    region = np.concatenate([cells_img[y0:y1, max(0, edges[p][0]):min(W, edges[p][-1])].ravel() for p in ("V", "H")])
    lo = float(np.percentile(region, 0.5))
    if lo > 40:
        cells_img = np.clip((cells_img.astype(np.float32) - lo) * 255.0 / max(1.0, 245.0 - lo), 0, 255).astype(np.uint8)
    return "OK", read_cells(cells_img, net, edges["V"], edges["H"], g, body, names)


def cmd_bulk(a):
    """pages def_read refused (NO_PANELS / NO_ROWS at its current version) that have headings -> worker-format chunks"""
    import duckdb

    import pfra_paths as PFP
    import typed_cells as TC
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    r = duckdb.connect(str(PFP.DERIVED / "def_form" / "reads.duckdb"), read_only=True)
    keys = r.execute("""select key from status where (status like 'NO_PANELS%' or status like 'NO_ROWS%')
                        and coalesce(ver, 'r1') = ?""", [DR.READER_VER]).df().key.tolist()
    r.close()
    c = duckdb.connect(str(PFP.DERIVED / "census.duckdb"), read_only=True)
    H = c.execute("""select key, text, x0, x1, y1 from census_heads where key in (select unnest(?)) and orient = 'v'
                     and score >= 0.6 and y0 < 0.35""", [keys]).df()
    c.close()
    done = set()
    for f in out.glob("*/def_status.json"):
        done |= set(json.load(open(f)))
    man = pd.read_parquet(PFP.DERIVED / "index" / "manifest.parquet",
                          columns=["source_occurrence_id", "page_number", "occ16", "rot", "season"])
    man["key"] = man.occ16 + "p" + man.page_number.astype(int).astype(str).str.zfill(3)
    man = man.drop_duplicates("key").set_index("key")
    # the UNOFFICIAL form's era (its 8 headings are this reader's vocabulary); the 1960-74 sheets print other column
    # sets (Tackled Passer, Punt FG Blocked, tally keys) - a reader whose vocabulary sets each column's stat (12-14)
    era = set(man.index[man.season.between(a.from_season, a.through)])
    todo = [k for k in keys if k in set(H.key) and k in era and k not in done][: a.limit or None]
    print("refused pages", len(keys), "| with headings", H.key.nunique(), "| in", a.from_season, "-", a.through,
          "to read", len(todo), flush=True)
    net = DR.load_net(a.model)
    Hg = dict(tuple(H.groupby("key")))
    for i in range(0, len(todo), a.chunk):
        chunk = todo[i:i + a.chunk]
        d = out / f"labels_{i // a.chunk:04d}"
        if (d / "def_status.json").exists():
            continue
        d.mkdir(parents=True, exist_ok=True)
        status, rows_, nm = {}, [], []
        for k in chunk:
            m = man.loc[k]
            try:
                img = TC.page_image(m.source_occurrence_id, int(m.page_number), int(m.rot) if pd.notna(m.rot) else 0, dpi=300)
                got = []
                st, rr = read_page(img, Hg[k], net, got)
            except Exception as e:  # noqa: BLE001 - a bad page never stops the batch
                st, rr, got = f"ERROR {e!r}"[:200], [], []
            if st != "OK":            # only pages READ are written: a page refused here keeps def_read's status
                continue
            status[k] = st
            rows_ += [dict(r, key=k) for r in rr]
            nm += [(k, sd, rw, li, x) for sd, rw, li, x in got]
        pd.DataFrame(rows_, columns=["key", "side", "row", "col", "votes", "literal"]).to_parquet(d / "def_cells.parquet", index=False)
        json.dump({"reader": DR.READER_VER, "via": VIA}, open(d / "def_meta.json", "w"))
        DR.save_names(d / "def_names.npz", nm)
        json.dump(status, open(d / "def_status.json", "w"), indent=0)    # last: a chunk counts as done only when complete
        print(d.name, "read", len(status), "of", len(chunk), "| cells", len(rows_), flush=True)
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["bulk"])
    ap.add_argument("--out", required=True)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--chunk", type=int, default=100)
    ap.add_argument("--model", default=None)
    ap.add_argument("--from-season", type=int, default=1975)
    ap.add_argument("--through", type=int, default=1990)
    a = ap.parse_args()
    if a.model is None:
        import pfra_paths as PFP
        a.model = str(PFP.DERIVED / "grid_ed0" / "work" / "crnn_team_r1.pt")
    return cmd_bulk(a)


if __name__ == "__main__":
    raise SystemExit(main())
