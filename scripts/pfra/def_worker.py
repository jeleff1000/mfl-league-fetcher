"""Page reader for the handwritten 'DEFENSIVE STATISTICS (Unofficial)' form, 1975-89 - SELF-CONTAINED (cv2, numpy,
torch, pandas, pymupdf only): the same file runs locally (def_form.py imports it) and on the fleet as
mfl-league-fetcher scripts/pfra/def_worker.py (pfra_def_pages.yml). Copy it verbatim; test_def_read_synced guards it.

It READS only: geometry -> every value cell's literal (3 paddings, votes kept) and every row's jersey number. Identity
(jersey -> roster), proofs and landing are joins done locally by def_form.py.

Form: visitor | home panels; per side a name column ('23 R.McSwain') then 8 equal-pitch value columns
Tackles, Assists, Sacks, Yards Lost, Interceptions, Passes Defensed, Fumbles Recovered, Blocked Punt/FG/PAT.

    python def_read.py --pages shard_00.tar --model crnn_team_r1.pt --out out/      (fleet worker)
"""
import argparse
import io
import json
import re
import tarfile
from collections import Counter
from pathlib import Path

import cv2
import numpy as np
import torch
import torch.nn as nn

COLS = ["TKL", "AST", "SACK", "YDSLOST", "INT", "PD", "FR", "BLK"]
JERSEY_COLS = ("JERSEY", "JERSEY_R")   # the number written before the name / after it ('GLASGOW 25')
# the reader's version, stored with every page it reads (def_meta.json -> status.ver); a page read by an older version
# is read again. r2 (12-13): the number AFTER the name (JERSEY_R) - 73,431 of 142,349 inked rows had no number found
# left of the name; the right end read right 21 / 25 on identified rows (pilot, 24 pages)
READER_VER = "r3"   # r3 (12-14): label-anchored fallback (def_labels) when the rules fail; r2 OK pages stay done
W0 = 2550                 # every page is normalised to this width before geometry
HOME_NAME_PITCHES = 3.15  # the home name column = 3.15 value pitches (measured on 5 editions 1977-88)
VIS_NAME_PITCHES = 3.6    # the visitor name column is at most this wide
VPADS = (0.15, 0.30, 0.45)

# ------------------------------------------------------------------------------------------------ CRNN (crnn.py)
VOC = '0123456789.-/'
CH, CW = 48, 160


class CRNN(nn.Module):
    def __init__(s):
        super().__init__()
        def blk(i, o, p): return [nn.Conv2d(i, o, 3, padding=1), nn.BatchNorm2d(o), nn.ReLU()] + ([nn.MaxPool2d(p)] if p else [])
        s.cnn = nn.Sequential(*blk(1, 32, 2), *blk(32, 64, 2), *blk(64, 128, (2, 1)), *blk(128, 128, (2, 1)), *blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 96, bidirectional=True, batch_first=True)
        s.fc = nn.Linear(192, len(VOC) + 1)

    def forward(s, x):
        f = s.cnn(x).squeeze(2).permute(0, 2, 1)
        o, _ = s.rnn(f)
        return s.fc(o)


def decode(lp):
    out = []
    for seq in lp.argmax(-1).tolist():
        s, p = [], 0
        for k in seq:
            if k != p and k:
                s.append(VOC[k - 1])
            p = k
        out.append(''.join(s))
    return out


def to_tensor(imgs):
    a = np.stack(imgs).astype(np.float32) / 255.
    return torch.from_numpy(1 - a)[:, None]


def load_net(path):
    net = CRNN(); net.load_state_dict(torch.load(path, map_location="cpu")); net.eval()
    return net


# ------------------------------------------------------------------------------------------- crops (team_grid.py)
def norm_img(c):
    h, w = c.shape
    s = CH / h; c = cv2.resize(c, (max(1, int(w * s)), CH), interpolation=cv2.INTER_AREA)
    if c.shape[1] > CW:
        c = cv2.resize(c, (CW, CH), interpolation=cv2.INTER_AREA)
    o = np.full((CH, CW), 255, np.uint8); xo = (CW - c.shape[1]) // 2; o[:, xo:xo + c.shape[1]] = c
    return o


def stretch(c):
    if c.size == 0:
        return c
    lo, hi = np.percentile(c, 1), np.median(c)
    if hi - lo < 40:
        return c
    return np.clip((c.astype(np.float32) - lo) * 255.0 / (hi - lo), 0, 255).astype(np.uint8)


def trim(c, vpad=0.30, hpad=0.20):
    ink = (c < 130).astype(np.uint8)
    if ink.sum() < 25:
        return None
    k, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    keep = [i for i in range(1, k) if st[i, cv2.CC_STAT_AREA] > 20]
    if not keep:
        return None
    x0 = min(st[i, 0] for i in keep); y0 = min(st[i, 1] for i in keep)
    x1 = max(st[i, 0] + st[i, 2] for i in keep); y1 = max(st[i, 1] + st[i, 3] for i in keep)
    h = y1 - y0; pv, ph = int(vpad * h) + 2, int(hpad * h) + 2
    c = c.copy(); c[(lab > 0) & ~np.isin(lab, keep)] = 255
    out = np.full((h + 2 * pv, (x1 - x0) + 2 * ph), 255, np.uint8)
    out[pv:pv + h, ph:ph + x1 - x0] = c[y0:y1, x0:x1]
    return out


# ------------------------------------------------------------------------------------------------------ geometry
def lines_at(mask_1d, min_gap=12):
    xs = np.where(mask_1d)[0]
    out = []
    for x in xs:
        if not out or x - out[-1][-1] > min_gap:
            out.append([x])
        else:
            out[-1].append(x)
    return [int(np.mean(g)) for g in out]


def grid(img, ink=160, rel=0.35):
    """-> (vertical rules x, horizontal rules y). Scans are skewed and rules broken: short kernels, relative thresholds.
    Solid scanner borders (dark runs from a page edge, + 25 px) are not rules and must not set the max."""
    bw = (img < ink).astype(np.uint8)
    vert = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((120, 1), np.uint8))
    hor = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, 120), np.uint8))
    vp, hp = vert.mean(0), hor.mean(1)
    for prof, dark in ((vp, bw.mean(0)), (hp, bw.mean(1))):
        n = len(dark)
        a = 0
        while a < n and dark[a] >= 0.5:
            a += 1
        b = n
        while b > 0 and dark[b - 1] >= 0.5:
            b -= 1
        if a:
            prof[:min(n, a + 25)] = 0
        if b < n:
            prof[max(0, b - 25):] = 0
    xs = lines_at(vp > rel * vp.max()) if vp.max() > 0 else []
    ys = lines_at(hp > rel * hp.max()) if hp.max() > 0 else []
    return xs, ys


GRID_TRIES = ((160, 0.35), (200, 0.15), (220, 0.10))   # faint / gray-ruled scans: lighter ink, lower relative cut


def clean(img):
    """whiten the printed rules (with margins) so crops hold only handwriting"""
    bw = (img < 170).astype(np.uint8)
    rules = cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((90, 1), np.uint8)) | \
        cv2.morphologyEx(bw, cv2.MORPH_OPEN, np.ones((1, 90), np.uint8))
    rules = cv2.dilate(rules, np.ones((7, 7), np.uint8))
    out = img.copy(); out[rules > 0] = 255
    return out


def pitch(xs):
    d = [b - a for a, b in zip(xs, xs[1:]) if 60 <= b - a <= 160]
    return float(np.median(d)) if len(d) >= 4 else None


def snap(anchor, step, xs, g, n=8, W=W0):
    """n equal columns from anchor (step +1/-1) at pitch g; each predicted edge snaps to a detected rule within 0.2g
    (faint rules drop out, the page edge clips; the printed form is a fixed equal-pitch grid)"""
    edges, cur = [anchor], anchor
    for _ in range(n):
        pred = cur + step * g
        near = [x for x in xs if abs(x - pred) < 0.2 * g]
        cur = int(min(near, key=lambda x: abs(x - pred))) if near else int(round(pred))
        if not (0 <= cur <= W):
            break
        edges.append(cur)
    return sorted(edges)


def panels(xs, W=W0):
    """visitor's LAST value rule = the leftmost rule past 25% of the width closing >= 3 equal-pitch columns and opening
    a gap >= 2.2 pitches (the home name column - its dotted rules are often missed, so the gap can look wider). Visitor
    value columns = 8 pitches back; home value columns start 3.15 pitches right. -> (V edges, H edges, pitch)"""
    g = pitch(xs)
    if not g:
        return None
    for i in range(len(xs) - 1):
        if xs[i] < 0.25 * W or xs[i + 1] - xs[i] < 2.2 * g:
            continue
        if sum(abs((xs[j + 1] - xs[j]) - g) < 0.2 * g for j in range(max(0, i - 6), i)) < 3:
            continue
        home0 = xs[i] + HOME_NAME_PITCHES * g
        near = [x for x in xs if abs(x - home0) < 0.2 * g]
        home0 = int(min(near, key=lambda x: abs(x - home0))) if near else int(round(home0))
        if home0 + 5 * g > W:
            return None
        return snap(xs[i], -1, xs, g, W=W), snap(home0, +1, xs, g, W=W), g
    return None


def lone_stroke(c):
    """a handwritten '1' = ONE tall thin stroke inside the cell (a rule remnant hugs a border or spans the crop)"""
    ink = (c < 140).astype(np.uint8)
    n, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    comps = [i for i in range(1, n) if st[i, cv2.CC_STAT_AREA] > 15]
    if len(comps) != 1:
        return False
    x, y, w, h, area = st[comps[0]]
    H, W = c.shape
    cx = x + w / 2
    return 0.4 * H <= h <= 0.97 * H and w <= 16 and 0.2 * W <= cx <= 0.8 * W and not (y <= 1 and y + h >= H - 1)


def lone_dash(c):
    """the scorer's 'none' mark: ONE flat horizontal stroke (the form's written zero; votes '-' keep it traceable).
    A rule remnant hugs the top/bottom border or spans the whole crop width - not a dash."""
    ink = (c < 140).astype(np.uint8)
    n, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    comps = [i for i in range(1, n) if st[i, cv2.CC_STAT_AREA] > 15]
    if len(comps) != 1:
        return False
    x, y, w, h, area = st[comps[0]]
    H, W = c.shape
    return (w >= 0.18 * W and h <= max(14, 0.28 * H) and w >= 2.5 * h and y > 1 and y + h < H - 1
            and not (x <= 1 and x + w >= W - 1))


def strip_rules(c):
    """whiten printed-rule remnants the page-level clean() missed (gray / pencil-textured rules, skew): a component
    spanning >= 85% of the cell height, <= 14 px wide, centred in the outer 12% of the width - or spanning >= 85% of
    the width, <= 10 px high, in the outer 15% of the height. Without this a blank box reads as an inked, unreadable
    cell (blank != zero) and a '1' beside a remnant is two strokes."""
    if c.size == 0:
        return c
    H, W = c.shape
    out = c.copy()
    light = c < 200                                   # textured gray rules fragment: whiten mostly-dark edge lines
    for x in [x for x in range(W) if (x < 0.12 * W or x >= 0.88 * W) and light[:, x].mean() >= 0.5]:
        out[:, max(0, x - 2):x + 3] = 255
    for y in [y for y in range(H) if (y < 0.15 * H or y >= 0.85 * H) and light[y, :].mean() >= 0.5]:
        out[max(0, y - 2):y + 3, :] = 255
    ink = (out < 160).astype(np.uint8)
    n, lab, st, _ = cv2.connectedComponentsWithStats(ink, 8)
    for i in range(1, n):
        x, y, w, h, _a = st[i]
        cx, cy = x + w / 2, y + h / 2
        if (h >= 0.85 * H and w <= 14 and (cx < 0.12 * W or cx > 0.88 * W)) or \
           (w >= 0.85 * W and h <= 10 and (cy < 0.15 * H or cy > 0.85 * H)):
            out[lab == i] = 255
    return out


def has_ink(c):
    return c.size > 0 and int((c < 130).sum()) >= 25


def jersey_crop(c):
    """the jersey number = the leftmost ink cluster of the name cell (a gap >= 18 px separates it from the name);
    None when the first cluster is too wide to be 1-2 digits"""
    ink = (c < 130).astype(np.uint8)
    cols = ink.sum(0) > 1
    xs = np.where(cols)[0]
    if len(xs) == 0:
        return None
    start = end = xs[0]
    for x in xs[1:]:
        if x - end >= 18:
            break
        end = x
    if end - start > 110 or end - start < 4:
        return None
    return c[:, max(0, start - 4):end + 5]


NAME_H, NAME_W = 48, 192   # name-line crops: the names_weak bundle frame (48 x 192)


def jersey_crop_right(c):
    """the jersey number written AFTER the name: the RIGHTMOST ink cluster of the name cell (a gap >= 18 px before
    it), 1-2 digits wide; None when the cell's ink is one run (no gap) or the cluster is too wide / narrow"""
    ink = (c < 130).astype(np.uint8)
    xs = np.where(ink.sum(0) > 1)[0]
    if len(xs) < 2:
        return None
    end = start = xs[-1]
    for x in xs[::-1][1:]:
        if start - x >= 18:
            break
        start = x
    if start == xs[0] or end - start > 110 or end - start < 4:
        return None
    return c[:, max(0, start - 4):end + 5]


def name_lines(c):
    """a name cell holds one or two written lines ('TERRY' over 'HOAGE', or '23 R.McSwain'): split on blank rows,
    each line trimmed and scaled into the 48 x 192 frame (left-aligned) -> [uint8 48 x 192]"""
    ink = (c < 130).sum(1)
    ys = np.where(ink > 2)[0]
    if len(ys) == 0:
        return []
    segs = [[ys[0], ys[0]]]
    for y in ys[1:]:
        if y - segs[-1][1] > 4:
            segs.append([y, y])
        else:
            segs[-1][1] = y
    out = []
    for a, b in segs:
        if b - a < 12:
            continue
        t = trim(stretch(c[max(0, a - 3):b + 4]), vpad=0.15, hpad=0.1)
        if t is None:
            continue
        h, w = t.shape
        t = cv2.resize(t, (max(1, min(NAME_W, int(w * NAME_H / h))), NAME_H), interpolation=cv2.INTER_AREA)
        o = np.full((NAME_H, NAME_W), 255, np.uint8); o[:, :t.shape[1]] = t
        out.append(o)
    return out


def vote(net, crops):
    """crops: {key: image} -> {key: [literal per padding]} (a lone tall thin stroke = '1' x3)"""
    votes = {}
    rest = {}
    for k, c in crops.items():
        if lone_stroke(c) and not getattr(net, "strokes", False):      # a reader that knows strokes reads them itself (white_paper.Learned)
            votes[k] = ["1", "1", "1"]
        elif k[1] >= 0 and lone_dash(c):
            votes[k] = ["-", "-", "-"]
        else:
            rest[k] = c
    for vp in VPADS:
        ims, keys = [], []
        for k, c in rest.items():
            t = trim(stretch(c), vpad=vp, hpad=vp * 0.67)
            if t is not None:
                ims.append(norm_img(t)); keys.append(k)
        if ims:
            with torch.no_grad():
                for k, lit in zip(keys, decode(net(to_tensor(ims)).log_softmax(-1))):
                    votes.setdefault(k, []).append(lit)
    return votes


def agreed(ls, pat=r"\d{1,3}"):
    if not ls:
        return None
    lit, n = Counter(ls).most_common(1)[0]
    return lit if n >= 2 and re.fullmatch(pat, lit or "") else None


def read_page(img, net, names=None):
    """-> (status, rows): rows = dicts(side, row, col, votes, literal) for every INKED value cell and every row's
    jersey (col 'JERSEY'); blank cells are not rows (blank != zero). names (a list) collects (side, row, line, crop)
    for every inked row's name lines (identity is scored locally)"""
    if img.shape[1] != W0:
        img = cv2.resize(img, (W0, int(round(img.shape[0] * W0 / img.shape[1]))), interpolation=cv2.INTER_AREA)
    H, W = img.shape
    for ink, rel in GRID_TRIES:
        xs, ys = grid(img, ink, rel)
        pn = panels(xs, W)
        if pn:
            break
    if not pn:
        return "NO_PANELS", []
    ve_v, ve_h, g = pn
    body = [(ys[i], ys[i + 1]) for i in range(len(ys) - 1) if 45 < ys[i + 1] - ys[i] < 140 and ys[i] > H * 0.15]
    if len(body) < 5:
        return "NO_ROWS", []
    cimg = clean(img)
    out = []
    name_x = {"V": (max(0, int(ve_v[0] - VIS_NAME_PITCHES * g)), ve_v[0]), "H": (ve_v[-1], ve_h[0])}
    for side, edges in (("V", ve_v), ("H", ve_h)):
        ncols = len(edges) - 1
        if ncols < 5:
            return f"VALUECOLS_{side}_{ncols}", []
        crops, jcrops = {}, {}
        for r, (y0, y1) in enumerate(body):
            inked = False
            for c in range(ncols):
                cc = strip_rules(cimg[y0 + 6:y1 - 5, edges[c] + 6:edges[c + 1] - 5])
                if has_ink(cc):
                    crops[(r, c)] = cc; inked = True
            if inked:
                nx0, nx1 = name_x[side]
                ncell = cimg[y0 + 4:y1 - 3, nx0 + 6:nx1 - 6]
                if names is not None:
                    names += [(side, r, li, x) for li, x in enumerate(name_lines(ncell))]
                jc = jersey_crop(ncell)
                if jc is not None:
                    jcrops[(r, -1)] = jc
                else:
                    out.append(dict(side=side, row=r, col="JERSEY", votes="", literal=None))
                jr = jersey_crop_right(ncell)
                if jr is not None:
                    jcrops[(r, -2)] = jr
        for (r, c), ls in vote(net, {**crops, **jcrops}).items():
            col = "JERSEY" if c == -1 else "JERSEY_R" if c == -2 else COLS[c]
            lit = "0" if c >= 0 and ls == ["-", "-", "-"] else agreed(ls, r"\d{1,2}" if c < 0 else r"\d{1,3}")
            out.append(dict(side=side, row=r, col=col, votes="|".join(ls), literal=lit))
        for k in crops:                       # inked cells the CRNN could not frame still count (as unread)
            if not any(o["side"] == side and o["row"] == k[0] and o["col"] == COLS[k[1]] for o in out):
                out.append(dict(side=side, row=k[0], col=COLS[k[1]], votes="", literal=None))
    return "OK", out


ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}


def render(pdf: bytes, rot: int = 0, dpi: int = 300):
    """the same render as grid_worker.py / run_games.render (300 dpi gray), manifest rotation applied after"""
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(dpi / 72, dpi / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def save_names(path, nm):
    """name-line crops: X (N x 48 x 192 uint8) + id 'key|side|row|line'"""
    X = np.stack([x for *_, x in nm]) if nm else np.zeros((0, NAME_H, NAME_W), np.uint8)
    np.savez_compressed(path, X=X, id=np.array([f"{k}|{s}|{r}|{l}" for k, s, r, l, _ in nm]))


def main():
    import pandas as pd
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--model", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=0)
    a = ap.parse_args()
    if a.threads:
        torch.set_num_threads(a.threads)
    net = load_net(a.model)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    rows, status, nm = [], {}, []
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        for i, (key, m) in enumerate(sorted(meta.items())):
            try:
                img = render(tf.extractfile(f"{key}.pdf").read(), int(m.get("rot") or 0))
                got = []
                st, rr = read_page(img, net, got)
                if (st.startswith("NO_PANELS") or st.startswith("NO_ROWS")) and m.get("heads"):
                    # r3 (12-14): the page's own rules failed (dithered / faint scans) - read the form from its typed
                    # headings instead (def_labels.py: columns fitted to the headings, rows from the rule lattice)
                    import pandas as pd

                    import def_labels as DL
                    got2 = []
                    st2, rr2 = DL.read_page(img, pd.DataFrame(m["heads"], columns=["text", "x0", "x1", "y1"]), net, got2)
                    if st2 == "OK":
                        st, rr, got = "OK", rr2, got2
                nm += [(key, sd, r, li, x) for sd, r, li, x in got]
            except Exception as e:  # noqa: BLE001
                st, rr = f"ERROR {e!r}"[:200], []
            status[key] = st
            rows += [dict(r, key=key) for r in rr]
            if i % 25 == 0:
                print(i, len(meta), key, st, flush=True)
    pd.DataFrame(rows, columns=["key", "side", "row", "col", "votes", "literal"]).to_parquet(out / "def_cells.parquet", index=False)
    json.dump(status, open(out / "def_status.json", "w"), indent=0)
    json.dump({"reader": READER_VER}, open(out / "def_meta.json", "w"))
    save_names(out / "def_names.npz", nm)
    print("pages", len(status), dict(Counter(s.split(" ")[0] for s in status.values())), "rows", len(rows))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
