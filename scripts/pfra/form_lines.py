"""THE STANDARD FORM FOUND BY ITS RULED LINES (12-29). The other ways to cut a FIS page start from its printed headings as OCR read them; on a
faint or speckled copy OCR reads the names and none of the headings, and the page gave nothing although every figure is legible
(1535a1cedb3ea5e4p023, Lions-Packers 1985). The form has five printings with fixed places (fis_editions.json: a 1966-71, b
1972-87, c 'Rev. 1988', d 1984-87, e 1983-86 - d's columns, b's rows: four kickoff return and six fumble lines; laid by d it stood a line too low - in the units of the grid reader's reference panels), so the lines themselves find it: each printing is laid on the page's
horizontal and vertical ink runs by scale, shift and tilt, first the sheet, then each half, then each table by itself (paper stretches), and
the printing whose rows AND columns lie on ink is the page's.
PUNTING was printed four ways (12-29: 1,560 sheets of 1968-75 had no punting read, the reader looked for six columns): a: two blocks side by side,
TOTALS on the second line of the right one, with NO YDS AVG LG or (1966-69) NO AVG LG; b: six columns or (1972-75) NO YDS AVG LG; c, d, e: six.
FUMBLES of 1966-69 has seven columns with places of their own (no OUT OF BOUNDS); the eight laid over them cut through the figures. The
column lines that only one of them has decide (inked / bare in fis_editions.json), not the sheet's fit; a's left block is laid under its right one
on a strip below the page (under_one_another), so the table is one table to every step after this. Nothing is asked of OCR; a table found this way proves itself by its printed
totals like every other cut (form_best.best)."""
from __future__ import annotations

import json
from pathlib import Path

import cv2
import numpy as np

import fis_labels as FL

_ED = Path(__file__).with_name("fis_editions.json")
EDITIONS = json.loads(_ED.read_text()) if _ED.exists() else {}
FLOOR = 0.45                          # of 2: a sheet that is not this form (typed, computer print) reaches 0.06-0.28, the faintest real one 0.6
OWN_COLUMNS, FAINT = 0.5, 0.25        # a table's column lines against the sheet's: PUNTING differs between printings of the same rows / elsewhere only faint
HALF = (.29, .495)                    # a half's width in page widths: a full page 0.37, a form small on a long page 0.32, a scan cut at the form's edge 0.48


def _maps(img):
    """ink that runs along a row, ink that runs down a column; dots and small gaps closed, letters mostly gone"""
    bw = FL._page_ink(img).copy(); k = lambda h, w: np.ones((h, w), np.uint8)      # noqa: E731
    # the black around a page scanned on a copier's bed is no line (a typed sheet of 1967 'fitted' the form inside its black edge)
    small = cv2.erode(cv2.resize((img < 90).astype(np.uint8), None, fx=.25, fy=.25, interpolation=cv2.INTER_AREA), k(9, 9))
    if small.any():
        bw[cv2.resize(cv2.dilate(small, k(15, 15)), (img.shape[1], img.shape[0]), interpolation=cv2.INTER_NEAREST) > 0] = 0
    h = cv2.morphologyEx(cv2.morphologyEx(bw, cv2.MORPH_CLOSE, k(1, 15)), cv2.MORPH_OPEN, k(1, 70))
    v = cv2.morphologyEx(cv2.morphologyEx(bw, cv2.MORPH_CLOSE, k(13, 1)), cv2.MORPH_OPEN, k(60, 1))
    b = lambda m, w, t: cv2.blur(cv2.dilate(m, k(*w)).astype(np.float32), t)      # noqa: E731
    return b(h, (5, 1), (31, 3)), b(v, (1, 5), (3, 31))


def _ways(q) -> list:
    return q if isinstance(q, list) else [q]


def _segments(ed):
    """a half's lines: rows (y, x0, x1, table), columns (x, y0, y1, table) from the heading row to the totals; of a table printed in more than one
    way only the rows"""
    R, C = [], []
    for s, v in ed.items():
        q = _ways(v)[0]
        ys = [q["rows"][0][0]] + [b for a, b in q["rows"]] + [q["totals"][1]]; x1 = q["cols"][-1][1]; row = q["rows"][0][1] - q["rows"][0][0]
        R += [(y, q["nx0"], x1, s) for y in ys]
        if len(_ways(v)) > 1:
            continue
        C += [(x, ys[0] - row, ys[-1], s) for x in [q["cols"][0][0]] + [b for a, b in q["cols"]]]
    return R, C


def _sampler(R, C, n=24):
    t = (np.arange(n) + .5) / n
    return (np.array([x0 + (x1 - x0) * t for _, x0, x1, _ in R]), np.array([[y] * n for y, *_ in R], float),
            np.array([[x] * n for x, *_ in C], float), np.array([y0 + (y1 - y0) * t for _, y0, y1, _ in C]))


def _over_the_edge(ink, inside):
    """lines the scan cut off say nothing: they are taken to be nearly as good as the ones on the page. Counted as no ink, they drew the whole form up by two
    rows on a sheet whose foot is missing. More than a fourth outside is no cut-off sheet but a wrong place"""
    return np.where(inside >= .75, ink / np.maximum(inside, .75) * (1 - .25 * (1 - inside)), ink)


def _score(H, V, P, sx, tx, sy, ty, ry=0., rx=0., parts=False):
    """ink under the form's lines laid down by scale and shift; ry: how far a row falls per pixel to the right, rx: how far a column leans per
    pixel down (a sheet scanned askew)"""
    px, py, cx, cy = P; h, w = H.shape

    def at(M, x, y):
        x, y = x * sx + tx, y * sy + ty; x, y = (x + rx * y).astype(int), (y + ry * x).astype(int); ok = (x >= 0) & (x < w) & (y >= 0) & (y < h)
        return float(_over_the_edge((M[np.clip(y, 0, h - 1), np.clip(x, 0, w - 1)] * ok).mean(), ok.mean()))
    a, b = at(H, px, py), at(V, cx, cy)
    return (a, b) if parts else a + b


def _climb(H, V, P, at, steps):
    at = tuple(at) + (0.,) * (6 - len(at)); best = _score(H, V, P, *at); mx, my = P[0].mean(), P[1].mean()
    for dx, dy, ds, dr in steps:
        moved = True
        while moved:
            moved = False
            for i, d in ((3, dy), (3, -dy), (1, dx), (1, -dx), (4, dr), (4, -dr), (5, dr), (5, -dr), (2, ds), (2, -ds), (0, ds), (0, -ds)):
                q = list(at); q[i] += d
                # a change of scale or tilt turns about the middle of these lines, not about the page's corner
                if i in (0, 2):
                    q[i + 1] -= d * (mx if i == 0 else my)
                elif i == 4:
                    q[3] -= d * (mx * q[0] + q[1])
                elif i == 5:
                    q[1] -= d * (my * q[2] + q[3])
                s = _score(H, V, P, *q)
                if s > best + 1e-6:
                    at, best, moved = tuple(q), s, True
    return at, best


COARSE, FINE = ((4, 4, .004, .002), (2, 2, .0015, .0007)), ((3, 3, .003, .001), (1, 1, .001, .0004))


def _halves(H, V, Hs, Vs, prof, cum, R, C):
    """one printing on the sheet: the rows first (every scale and shift of the comb of row lines, both halves together), then for the best few each
    half's columns, a column line looking only at its own table's height; Hs, Vs, prof, cum: the ink softened, so that a line a few pixels off still
    pulls -> ({V, H: placement}, score of the sheet)"""
    h, w = H.shape; ys = np.array([r[0] for r in R], float); xs = np.array([c[0] for c in C], float); cm = np.array([(c[1] + c[2]) / 2 for c in C])
    wide = max(r[2] for r in R) - min(r[1] for r in R); row = np.median(np.diff(np.unique(ys))); tries = []
    for sy in np.linspace(HALF[0], HALF[1], 75) * w / wide:
        y = ys * sy; lo, hi = int(-np.quantile(y, .1)), int(h - np.quantile(y, .85))
        ty = np.arange(lo - 60, hi + 60, 4)
        if len(ty):
            q = (y[None] + ty[:, None]).astype(int); on = (q >= 0) & (q < h); f = _over_the_edge((prof[np.clip(q, 0, h - 1)] * on).mean(1), on.mean(1)); k = np.argsort(-f)[:40]
            tries += [(float(f[i]), sy, int(ty[i])) for i in k]
    tries.sort(reverse=True); seen, short, best = [], [], None
    for _, sy, ty in tries:                                  # one row up or down looks nearly as good: keep the best few that differ
        a, b = ys.min() * sy + ty, ys.max() * sy + ty
        if all(abs(a - q) + abs(b - r) > 40 for q, r in seen):
            seen.append((a, b)); short.append((sy, ty))
        if len(short) == 8:
            break
    P = _sampler(R, C, 12); band = 40
    for sy, ty in short:
        c = np.clip((cm * sy + ty).astype(int), band, h - band); vv = (cum[c + band] - cum[c - band]) / (2 * band); top = None
        for sx in np.arange(.93, 1.075, .012) * sy:
            tx = np.arange(int(-xs.min() * sx) - 40, int(w - xs.max() * sx) + 40, 4); q = (xs[None] * sx + tx[:, None]).astype(int); ok = (q >= 0) & (q < w)
            f = (vv[np.arange(len(xs))[None], np.clip(q, 0, w - 1)] * ok).mean(1)
            # the home half stands one form's width to the right of the visitors' (1.05 of a half; a scan may set the form anywhere on the page)
            lo, hi = int(.98 * wide * sx / 4), int(1.14 * wide * sx / 4)
            if len(tx) <= lo:
                continue
            g = np.concatenate([f[lo:], np.full(hi - lo, -1.)]); W = np.lib.stride_tricks.sliding_window_view(g, hi - lo + 1); m = W.max(1); v = f[:len(m)] + m; i = int(np.argmax(v))
            if top is None or v[i] > top[0]:
                top = (float(v[i]), sx, int(tx[i]), int(tx[i + lo + int(np.argmax(W[i]))]))
        if top is None:
            continue
        got = {p: _climb(Hs, Vs, P, (top[1], t, sy, ty), ((6, 6, .006, .003), (3, 3, .003, .0015))) for p, t in (("V", top[2]), ("H", top[3]))}; s = sum(v[1] for v in got.values()) / 2
        if best is None or s > best[1]:
            best = ({p: v[0] for p, v in got.items()}, s)
    if best is None:
        return None, 0
    P = _sampler(R, C, 16); out = {}
    for p, a in best[0].items():                             # half a row off is a hill of its own: each half looks for its own row
        out[p] = max((_climb(H, V, P, _climb(Hs, Vs, P, (a[0], a[1], a[2], a[3] + d * row * a[2]) + tuple(a[4:]), COARSE)[0], COARSE[1:]) for d in (-.5, 0, .5)), key=lambda t: t[1])
    return {p: v[0] for p, v in out.items()}, sum(v[1] for v in out.values()) / 2


CLOSE = 0.2      # a second printing this near the best one is cut too: the totals decide (two printings differ by one row in one table)


def geometry_lines(img, editions=None, floor=FLOOR, tally=None) -> list:
    """-> the sheet's sections (fis_labels' shape; layout 'lines', printing, second = by the runner-up printing, fit = the table's score of 2, cut =
    its column lines' part), [] when the page is not this form"""
    editions = editions or EDITIONS; H, V = _maps(img); h, w = img.shape; fits = {}
    Hs, Vs = cv2.blur(H, (1, 13)), cv2.blur(V, (13, 1)); prof = Hs.mean(1); cum = np.vstack([np.zeros((1, w)), np.cumsum(Vs, 0, dtype=np.float64)]).astype(np.float32)
    for e, ed in editions.items():
        fits[e] = _halves(H, V, Hs, Vs, prof, cum, *_segments(ed))
    if tally is not None:
        tally.update({k: round(v[1], 2) for k, v in fits.items()})
    order = [e for e in sorted(fits, key=lambda k: -fits[k][1]) if fits[e][1] >= floor][:2]; out = []
    for n, e in enumerate(order):
        if n and fits[e][1] < fits[order[0]][1] - CLOSE:
            break
        out += [dict(s, second=n > 0) for s in _tables(H, V, Hs, Vs, editions[e], e, fits[e][0], h, w)]
    return out


def _ruled(V, xs, y0, y1):
    """how inked the column lines at xs are between two heights (each line's best place within 8 px)"""
    h, w = V.shape; b = V[max(0, y0):max(y0 + 1, min(h, y1))]
    return [max(float(b[:, min(max(x + d, 0), w - 1)].mean()) for d in range(-8, 9, 2)) for x in xs]


def _own_way(V, q, fx, rows, tot) -> bool:
    """is this way of printing the table the page's: the lines it alone has are ruled (inked), the lines it alone lacks are not (bare)"""
    if not q.get("inked") and not q.get("bare"):
        return True
    y0, y1 = rows[0][0] + 6, (tot or rows[-1])[1] - 6; k = np.median(_ruled(V, [fx(b) for _, b in q["cols"]], y0, y1)); own = lambda n: min(_ruled(V, [fx(x) for x in q[n]], y0, y1)) if q.get(n) else None      # noqa: E731
    a, b = own("inked"), max(_ruled(V, [fx(x) for x in q["bare"]], y0, y1)) if q.get("bare") else None
    return k > 0 and (a is None or a >= .4 * k) and (b is None or b < .4 * k)


ROOM = 24        # between the page's foot and the strip of the left blocks


def _lay_under(s, q, fx, tilt, h) -> dict:
    """the two punting blocks of a panel as one table: left lines 1 and 2, right line 1, and the right block's TOTALS, one under the other on a strip
    below the page (move: source box -> its place; under_one_another draws them)"""
    lx = [fx(q["left"]["nx0"])] + [fx(a) for a, _ in q["left"]["cols"]] + [fx(q["left"]["cols"][-1][1])]; rx = [s["name_col"][0]] + [a for a, _ in s["cols"]] + [s["cols"][-1][1]]
    d = int(round(tilt * (np.mean(lx) - np.mean(rx)))); r1, r2 = s["rows"][0], s["totals"]; y = h + ROOM; move, at = [], []
    for xs, (a, b) in ((lx, (r1[0] + d, r1[1] + d)), (lx, (r2[0] + d, r2[1] + d)), (rx, r1), (rx, r2)):
        move += [((xs[i], a, xs[i + 1], b), (rx[i], y, rx[i + 1], y + b - a)) for i in range(len(rx) - 1)]; at.append((y, y + b - a)); y += b - a
    return dict(s, rows=at[:3], totals=at[3], move=move)


def under_one_another(img, sections):
    """the page with its left punting blocks laid under the right ones on a strip below it (the page itself where there are none)"""
    mv = [m for s in sections for m in s.get("move") or ()]
    if not mv:
        return img
    out = np.full((max(d[3] for _, d in mv) + ROOM, img.shape[1]), 255, img.dtype); out[:img.shape[0]] = img; out[img.shape[0]:] = 255
    for (x0, y0, x1, y1), (u0, v0, u1, v1) in mv:
        c = img[max(0, y0):min(img.shape[0], y1), max(0, x0):x1]
        if c.size and u1 > u0:
            out[v0:v1, u0:u1] = cv2.resize(c, (u1 - u0, v1 - v0), interpolation=cv2.INTER_AREA)
    return out


def _tables(H, V, Hs, Vs, ed, e, halves, h, w) -> list:
    out = []; R, _ = _segments(ed); row = np.median(np.diff(np.unique([r[0] for r in R])))
    for p, half in halves.items():
        for s, q in ((s, q) for s in FL.ORDER if ed.get(s) for q in _ways(ed[s])):
            Rs, Cs = _segments({s: q}); P = _sampler(Rs, Cs)
            # a table on stretched paper may stand half a row off its half: it too looks for its own row, on the softened ink, then settles on the sharp
            at, sc = max((_climb(H, V, P, _climb(Hs, Vs, P, half[:3] + (half[3] + d * row * half[2],) + half[4:], FINE[:1])[0], FINE) for d in (0, -.5, .5)), key=lambda t: t[1]); my, mx = P[1].mean(), np.mean([c[0] for c in Cs]); fall = lambda z: my * z[2] + z[3] + z[4] * (mx * z[0] + z[1])      # noqa: E731
            if abs(fall(at) - fall(half)) > .75 * row * half[2]:             # a table the scan cuts off climbs whole lines for the ink of its neighbour: it stays where its half stands
                at, sc = half, _score(H, V, P, *half)
            sx, tx, sy, ty, ry, rx = at
            my, mx = P[1].mean() * sy + ty, np.mean([c[0] for c in Cs]) * sx + tx       # tilt: rows at the middle of the number columns, columns at the table's middle
            fx = lambda v: int(round(v * sx + tx + rx * my)); fy = lambda v: int(round(v * sy + ty + ry * mx))      # noqa: E731
            rows = [(fy(a), fy(b)) for a, b in q["rows"]]; cols = [(max(0, fx(a)), min(w, fx(b))) for a, b in q["cols"]]
            whole = rows; rows = [r for r in rows if r[1] < h]             # a scan that ends inside the last table: its lines above the edge are read, its totals are not there
            if rows == [] or rows[0][0] < 0 or any(b - a < 12 for a, b in cols):
                continue
            tot = (fy(q["totals"][0]), min(h - 1, fy(q["totals"][1]))); tot = tot if tot[1] - tot[0] >= .6 * (rows[0][1] - rows[0][0]) and len(rows) == len(whole) else None
            if not _own_way(V, q, fx, rows, tot):
                continue
            t = dict(panel=p, section=s, header=(max(0, 2 * rows[0][0] - rows[0][1]), rows[0][0] + 4), rows=rows, totals=tot, cols=cols,
                            name_col=(max(0, fx(q["nx0"])), cols[0][0]), heads=[""] * len(cols), layout="lines", printing=e, fit=round(sc, 3),
                            cut=round(_score(H, V, P, *at, parts=True)[1], 3))
            if q.get("codes"):
                t["codes"] = list(q["codes"])
            out.append(_lay_under(t, q, fx, ry, h) if q.get("left") and tot else t)
    mid = sorted(s["cut"] for s in out)[len(out) // 2] if out else 0
    return [s for s in out if s["cut"] >= (OWN_COLUMNS if s["section"] == "PUNTING" else FAINT) * mid]
