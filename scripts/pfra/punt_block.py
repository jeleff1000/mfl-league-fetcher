"""The PUNTING block of the 1968-87 handwritten FIS form: its geometry and the per-page read - SELF-CONTAINED (numpy,
pandas, torch only). The same file runs locally (fis_grid/punt_read.py imports it) and on the fleet as
mfl-league-fetcher scripts/pfra/punt_block.py (pfra_punt_pages.yml, run by punt_worker.py). Copy it verbatim;
tests/test_fleet_parity.py guards it.

It owns no cropper, registration or model: the caller passes the pixel kit it already runs for the grid read - locally
dataset / spec / reg / crnn, on the fleet grid_worker.py (the port of those modules) - so the block is cut and read
with exactly the code that cut and read the rest of the page.

Edition 'b' (1972-87) prints NO. YDS. AVG. TB IN 20 LG., two punter rows + TOTALS; edition 'a' (1968-71) two
half-tables NO. AVG. LG. (see PUNT_A). Edition 'c' (1988) panels are skipped: the grid template already holds its block.
"""
import numpy as np
import pandas as pd
import torch

# edition 'b' panel coordinates: column lines = mean line-mask peaks of 16 registered panels (name | NO | YDS | AVG |
# TB | IN 20 | LG); rows from tpl_rows_b.json (header 2535-2610, two body rows, TOTALS)
PUNT_B = dict(n=6, rows=[(2610, 2677), (2677, 2745)], total=(2745, 2812), lines=[41, 448, 581, 725, 863, 980, 1124, 1253])
# edition 'a' (1968-71) prints the block as TWO half-tables side by side, NO. AVG. LG. only (no yards): the left half
# holds punters 1-2, the right half punter 3 and, on its second line, TOTALS. Lines from tpl_rows_a.json, rows from the
# mean line mask of 16 registered panels. Its cells are stored at the 6-column template's positions (NO = 0, AVG = 2,
# LG = 5; the other three are blank placeholders) so every later step sees one PUNTING section.
PUNT_A = dict(left=dict(lines=[43, 392, 470, 568, 646], rows=[(2678, 2747), (2747, 2812)]),
              right=dict(lines=[646, 998, 1073, 1173, 1252], rows=[(2678, 2747)], total=(2747, 2812)),
              cols=(0, 2, 5))


def read_page(panels, kit, net, occ16, page):
    """the block's rows (as pred rows) + crops for one page, or (None, reason).

    panels  (side, cc, warped panel) per panel: the grid reader's registration of the page
    kit     edition(w) -> (ed, scores); cells(w, spec) -> [(sec, row, col, img, ink)]; norm_cell(crop);
            to_tensor(imgs); decode(log_probs); CH, CW, INY, PADX
    net     the digit model, eval mode"""
    rows, imgs = [], []
    blank = np.full((kit.CH, kit.CW), 255, np.uint8)
    for side, cc, w in panels:
        ed, sc = kit.edition(w)
        base = dict(occ16=occ16, page=int(page), side=side, cc=cc, edition=ed,
                    ed_margin=abs(sc["a"] - sc["b"]) if "a" in sc and "b" in sc else 1.0, sec="PUNTING")
        if ed == "b":
            for s, k, c, img, ink in kit.cells(w, {"PUNTING": PUNT_B}):
                rows.append(dict(base, row=str(k), col=c, ink=ink)); imgs.append(img)
        elif ed == "a":
            lines = [("0", PUNT_A["left"], 0), ("1", PUNT_A["left"], 1), ("2", PUNT_A["right"], 0), ("T", PUNT_A["right"], None)]
            for label, half, ri in lines:
                y0, y1 = half["total"] if ri is None else half["rows"][ri]
                got = {}
                for j, c in enumerate(PUNT_A["cols"]):                  # the same crop and ink rule as the kit's cells
                    x0, x1 = int(half["lines"][j + 1]), int(half["lines"][j + 2])
                    inner = w[y0 + 10:y1 - 8, x0 + 8:x1 - 8]
                    got[c] = (kit.norm_cell(w[y0 + kit.INY:y1 - kit.INY + 1, max(0, x0 - kit.PADX):x1 + kit.PADX]),
                              float((inner < 130).mean()) if inner.size else 0.0)
                for c in range(6):
                    img, ink = got.get(c, (blank, 0.0))
                    rows.append(dict(base, row=label, col=c, ink=ink, _placeholder=c not in got)); imgs.append(img)
    if not rows:
        return None, "no_punting_edition"
    with torch.no_grad():
        lp = net(kit.to_tensor(imgs)).log_softmax(-1)
    d = pd.DataFrame(rows); d["p"] = kit.decode(lp); d["pconf"] = lp.exp().max(-1).values.min(1).values.numpy()
    if "_placeholder" in d.columns:               # columns edition 'a' does not print: blank, with full confidence
        ph = d._placeholder.fillna(False).astype(bool)
        d.loc[ph, "p"] = ""; d.loc[ph, "pconf"] = 1.0
        d = d.drop(columns="_placeholder")
    return d, imgs
