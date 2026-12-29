"""FINAL INDIVIDUAL STATISTICS read from its label-bound template - the per-page worker (fleet: scripts/pfra/
fis_labels_worker.py is a verbatim copy; workflow pfra_fis_labels.yml). A SECOND reading of the form beside the grid
reader: the page's own typed section labels place every section (fis_labels.geometry), every cell is read by the team
digit CRNN (3 votes), every additive column is checked against its printed TOTALS (and solved from the votes when one
cell misses), every inked label-row name cell is scored against both team-game rosters by the grid worker's name
models. Identity and landing stay in the private repo (fis_labels_land.py: a column this reading PROVES that the grid
reader did not land; the row's player by names_from_scores' two-model vote on these scores, else the grid's match). Round-2 estimate (80 doubtful pages 1976-87):
881 proven columns the grid did not land, 1,228 player cells, 15.4 a page.

Inputs: --pages <shard>.tar (<key>.pdf + pages.json: key -> {rot, game, rosters, words: [[text, x0, y0, x1, y1]]})
        --model crnn_team_r1.pt  [--names <dir of s0synth.pt, s1synth.pt>]
Outputs (--out): fis_cells.parquet (key, panel, section, row, col, total, literal, votes), fis_checks.parquet (key,
panel, section, col, check, cells), fis_status.json (key -> OK | NO_SECTIONS n | ERROR ...), fis_meta.json,
        fis_cols.parquet (key, panel, section, col, x0, x1, heads, heading = fis_labels.heading_check),
        fis_rows.parquet (key, panel, section, row, y0, y1, total, nx0, nx1 = name column, ph = rendered height),
        f3: fis_ident.parquet (per label row: vote and section-membership identity, raw margins), fis_lg.parquet
        (proven long cells), fis_crops.npz (arithmetic-confirmed training crops for the digit reader),
        with --names: fis_names_<tag>.parquet (key, occ16, page, side, sec, row, ink, boxscore_id, nfl_team,
        NFL_player_id, player, ll, form) - every inked label-row name cell scored against both rosters
    python fis_labels_worker.py --pages shard_00.tar --model crnn_team_r1.pt --out out
"""
import argparse
import json
import shutil
import sys
import tarfile
from pathlib import Path

import cv2
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fis_labels as FL  # noqa: E402

try:
    import def_read as DR  # noqa: E402
except ImportError:          # the fleet: def_worker.py is the verbatim copy of fis_grid/def_read.py
    import def_worker as DR  # noqa: E402

VER = "f23"    # f23 (12-29): the standard form by its own fold readers first (P15; 21,112 boxes of unseen games: 93.8% as expected, the three general readers 89.8%); punting and fumbles by their printed columns, a sheet cut off at the foot in its place
#                # f22 (12-29): score sheets on grey paper are cut on the page with its background divided out as well (scoresheet_form.on_white): 218 of 661 score sheets are grey, 30 of them gave no table; f21 (12-29): the standard form found by its own ruled lines (form_lines, fis_editions.json) where the printed headings are lost, and of every way to cut a page (standard, registered, titled, lines, darkened sheet) each table keeps the cut that adds up (form_best); pilot on 120 of the hardest pages: tables 1,285 -> 1,765, columns that add up 3,509 -> 5,016, 2 pages worse by 1 and 2 columns; columns both readings prove hold the same figures in 97%; f20 (12-29): score sheets: every table is cut by each OCR pass, between the rules and around the writing, and the cut that adds up is kept; f19 (12-28): club sheets by their own trained readers too, and the titled printing's fixed column order only on that printing (396 pages were read by it and then dropped by the loader); f18 (12-28, P15): score sheets (and club sheets) read by their own digit and name readers, trained on the expected values of OTHER games (expected_train.py), the general readers only where they prove a column those do not; pages of the other forms read as before; f17 (12-26, WO 4a S4B ADOPTED): score sheets read without and with the TOTALS fallback (the last ruled band of a team's last sub-table when OCR misses TOTAL), the fallback kept only where every table it gave a totals row has a column adding up - pilot S4B vs baseline B4A on the 720 score-sheet pages: proven + solved columns 8,948 -> 9,660, proven share of checkable columns 73.0 -> 73.9% (pre-1960 63.9 -> 64.8%), baseline-proven columns lost 1; `--pilot NOS4B` restores the old read; f16 (12-26, F51): the 1964-67 titled printing - each section's own divider and intervals sided by their midpoints (the page divider stops at every title, so W / 2 cut the right table's PLAYER interval: '3 value intervals for 5'), and unnamed header runs above / below the named ones take the printing's order (page 2's PASS RECEIVING title sits on the top line). Pilot F51 vs a same-code baseline B15 on 587 1960s pages: sections 4,552 -> 5,438, values 37,422 -> 48,773, proven + solved columns 2,726 -> 2,788 (baseline-proven lost 0, their values changed 0); new sections' values = another document's landed copy 86.7% (646 pairs; the baseline's sections 60.4%). Only pages where the titled geometry runs are re-read; f15 (12-21): the LATER printing of the score sheet in production (scoresheet_form.route: a score sheet with a centred RUSHING title -> sections by titles, columns by their own headings, rows around the written lines); pilots: 492 catalog score sheets no cover held (433 read, 59,812 values, 35,844 in verified sections, proven-column values 94.7% = a landed copy), the 73 the titled geometry read (verified-section values 2,046 -> 6,460) and the 43 the 1940s path read (110 -> 2,842); the 1940s path unchanged elsewhere (smokes identical); f14 (12-21): digit models F9 (r2 fine-tuned with supertable-labelled hard cells, run 50771576668) + r3, the column arithmetic picks, and r2 RESCUES a column the pair did not prove where its own reading proves (T3 pilot vs F9A: proven 14,842 -> 15,037, failing 1,762 -> 1,707, f12-proven columns lost 200 -> 5; Joe's yardsticks equal) (models release pfra-fis-models-r2r3f9-202612210735; workflow defaults). Exams r2 / r3 / F9: Joe's 130 keyed cards 45 / 56 / 62 right; the 50 failing columns' values 62 / 68 / 70 right. Yardstick pilot, 421 pages, F9A vs f12: proven columns 14,699 -> 14,842 (value changes +139 / -76 columns), failing 1,856 -> 1,762, Joe's truth columns 10 -> 14 right (1 wrong), keyed cards 67 -> 74 right, 65 -> 60 wrong; f13 (12-21): the OFFICIAL NFL SCORE SHEET read by scoresheet_form (sections by header words, sub-tables stacked into FIS sections) on pages whose own words say score sheet; pilot on 198 pages: 163 read, 882 columns proven / solved, 140 pages with a verified column (88 pre-1960), 390 sections with a proven column holding 8,086 player values; f12 (12-21): F15 section geometry (fis_labels: the panel window kept at the half page unless the full-height rules span >= 40% of it - a 1986 visitor panel collapsed to 54 px; registered sections placed by the panel's label y-fit when their own label was not read; a column-heading shift search). Yardstick pilot, 421 pages, F15 vs f11: sections 4,905 -> 5,020, player values 63,510 -> 64,933, proven columns 14,241 -> 14,699 (+480 / -22), Joe's truth columns 9 -> 10 right (1 wrong), keyed cards 65 -> 67 right; also pick_columns on a page with no checks (f11 ERROR on 367 near-blank pages); f11 (12-20): TWO digit readers, the column arithmetic picks (fis_labels.pick_columns: r2 where its column proves, else r3 where it proves / solves; yardstick pilot 421 pages: proven columns 13,440 -> 14,251, Joe's truth columns 0 -> 9 right of 26, keyed cards 47 -> 65 right); f10 (12-20): the AAFC 1946-49 sheets (pages the bundle marks 'aafc': form type 39) read by their REGISTERED TEMPLATE (aafc_form.py: one table a page by the whole table, two tables a page - the 1946 printing, same column map - by the header band; form dropout, row lattice, TEAM TOTALS by label / last arithmetic band past band 10) and emitted as FIS sections (f9 never shipped); f8 (12-20): sections the rule geometry cannot build (faint / partial rules) REGISTERED to a reference page's proven box map by the printed labels, x by the column headings, kept only under >= 2 own headings (fis_labels.geometry_registered, fis_ref_geom.json; 80 failing pages: 125 of 172 columns proven); f7 (12-20): the 1960s printing (titles across the page, PLAYER-headed tables; form types 7 / 62) read by geometry_titled where the standard geometry builds < MIN_SECTIONS; f6 (12-19): name column left rule past the panel edge + dotted column rules (fallback); f5 (12-19): heading words over the final value intervals + OCR digit-for-letter heading match; f4 (12-19): digit model r2 + name-column cut; f3 (12-19): identity on the fleet (vote + section membership, full scores) -> fis_ident; training crops; f2 (12-15) geometry fixes, fis_cols
MIN_SECTIONS = 4
MIN_TITLED = 2
_GEO = Path(__file__).resolve().with_name("fis_ref_geom.json")
GEO = json.load(open(_GEO)) if _GEO.exists() else None
import aafc_form as AF  # noqa: E402
import club_form as CL  # noqa: E402  (P9: the clubs' own sheets, columns by their own headings)
import scoresheet_form as SS  # noqa: E402  (F14 pilot: the OFFICIAL NFL SCORE SHEET)
import white_paper as WP  # noqa: E402
import form_best as FB  # noqa: E402  (f21: the standard form's tables by their best cut)
_AAFC = Path(__file__).resolve().with_name("aafc_1947_49")
AAFC = AF.Template(_AAFC) if (_AAFC / "table.png").exists() else None
TOP_PER_TEAM = 3


def read_one(pdf: bytes, rot: int, words, net, m=None, net2=None, net3=None, geom_only=False, own=None):
    """geom_only (--rowonly): the sections as placed, no box read (cells / checks None) - the score sheet's composed image
    needs its first box read, so it keeps one; AAFC sheets are not re-read.
    own (P15): {family: digit reader} trained on that family's sheets of other games than this page's"""
    FL._READ.clear()
    if geom_only and m is not None and m.get("aafc"):
        return "SKIPPED AAFC", None, None, None, []
    img = DR.render(pdf, rot)
    if AAFC is not None and m is not None and m.get("aafc") and AF.SEASONS[0] <= (AF.season_of(m) or 0) <= AF.SEASONS[1]:
        # f10: the AAFC 1946-49 sheets (form type 39) by their registered template; a page that does not register is read
        # as before (its FIS-geometry sections land only past the printing gate)
        st, C, D, G = AF.read(img, words or [], net, AAFC)
        if C is not None:
            return st, C, FL.checks(C), D, G
    img = cv2.resize(img, (FL.W0, int(round(img.shape[0] * FL.W0 / img.shape[1]))), interpolation=cv2.INTER_AREA)
    W = pd.DataFrame(words, columns=["text", "x0", "y0", "x1", "y1"])
    alt = [pd.DataFrame(w, columns=["text", "x0", "y0", "x1", "y1"]) for w in (m or {}).get("words2") or [] if len(w)]      # the page's other OCR passes
    if any(len(w) and SS.is_scoresheet(w) for w in [W] + alt):
        # f13 (F14, 12-21): the OFFICIAL NFL SCORE SHEET (the era's FIS) - its sub-tables stacked into FIS sections
        if own and "score" in own:       # P15: the family's own reader first, the general ones only where they prove a column it does not
            net, net2, net3 = own["score"], (net, net2, net3), None
        if "NOBEST" not in FL.PILOT:     # f20: each table by its best cut, over every OCR pass (a package that carries one pass still gets both cuts)
            st, C, D, G = SS.read_best(img, [W] + alt, net, SCORE_TALLY)
        elif "NOS4B" not in FL.PILOT:    # f17: S4B adopted (production default)
            st, C, D, G = _s4b_read(img, W, net)
        else:
            st, C, D, G = SS.read(img, W, net)
        if C is not None and geom_only:
            return "OK", None, None, D, G
        if C is not None:
            C, K = _three(D, G, C, net2, net3)
            return "OK", C, K, D, G
        return st, None, None, img, []
    G = FL.geometry(img, W)
    # the titled 1960s printing has ONE column order; on any other printing it names columns wrongly and the loader drops the reading
    # (fis_labels_land.other_printing). Where the page's printing is known not to be that one, only its own headings name its columns
    titled = (m or {}).get("titled") is not False
    got = None
    lead, behind = (own["fis"], ((net, net2, net3), None)) if own and "fis" in own else (net, (net2, net3))      # f23: the standard form's own reader first, the general ones only where they prove a column it does not
    if len(G) < MIN_SECTIONS and "CLUB" in FL.PILOT:
        if own and "club" in own:
            got = _best_club(img, [W] + alt, own["club"], (net, net2, net3), None, titled)
        else:
            got = _best_club(img, [W] + alt, net, net2, net3, titled)                     # the page's other OCR passes
    if GEO and "NOFORMBEST" not in FL.PILOT:
        # f21 (12-29): each table by its best cut over every OCR pass, every printing and the form's own ruled lines (form_best); a page few tables of which are placed stands
        # when two columns add up, and before a club-sheet reading only where more of its columns do
        Gb, adds, im = FB.best(img, [W] + alt, lead, GEO, titled, FORM_TALLY)
        if adds > (_adds(got) if got else 0) and adds >= 2 or got is None and len(Gb) >= MIN_SECTIONS:
            if geom_only:
                return "OK", None, None, im, Gb
            C, K = _three(im, Gb, FL.read_cells(im, Gb, lead), *behind)
            return "OK", C, K, im, Gb
    if got is not None:
        return got
    if 2 <= len(G) < 16 and GEO:
        # f8: the standard form is one printing - the sections the rules could not place, at the reference box map
        # (only where the rules placed >= 2 standard sections: the page proved it is that printing, never the 1960s one)
        G = G + FL.geometry_registered(img, W, GEO, skip={(s["panel"], s["section"]) for s in G})
    if len(G) < MIN_SECTIONS:
        # f7: the 1960s printing (titled sections; the team sheet's lower half holds only RUSHING + PASSING: 2 x 2)
        GT = FL.geometry_titled(img, W) if titled else []
        if len(GT) >= MIN_TITLED and len(GT) > len(G):
            G = GT
        else:
            return f"NO_SECTIONS {len(G)}", None, None, img, G
    if geom_only:
        return "OK", None, None, img, G
    if own and "fis" in own:
        C, K = _three(img, G, FL.read_cells(img, G, lead), *behind)
        return "OK", C, K, img, G
    C = FL.read_cells(img, G, net)
    K = FL.checks(C)
    if net2 is not None:            # f11: the second reader; each column keeps the reading its arithmetic prefers
        C2 = FL.read_cells(img, G, net2)
        C, K = FL.pick_columns(C, K, C2, FL.checks(C2))
    if net3 is not None:            # T3 pilot: a third reader replaces a column only where ITS reading proves and the pair's does not
        C3 = FL.read_cells(img, G, net3)
        C, K = FL.rescue_columns(C, K, C3, FL.checks(C3))
    return "OK", C, K, img, G


def row_reads(img, G, rnet):
    """THE ROW READER over the label geometry (12-27): every row's strip, first to last column rule, read whole by the grid
    worker's row model (row_train.RowCRNN: '|' at every printed rule, so the columns are found by the reader, not by a box
    cut) - a second, separately built reading beside the box votes, on every printing the labels place. Cut exactly as
    grid_worker.row_strips / row_strip_640 cut the strips the model trained on. A strip whose separators do not give one
    value per column yields nothing. -> rows (panel, section, row, total, col, lit, conf = the weakest step of the value)"""
    import grid_worker as GW
    import row_train as RT
    import torch
    strips, meta = [], []
    if any(s.get("layout") == "club" for s in G):       # the model reads a value between printed rules: the club sheet's
        img = img.copy()                                 # composed boxes get theirs drawn (this copy only)
        for s in G:
            ya, yb = int(s["rows"][0][0]) if s["rows"] else 0, int((s["totals"] or s["rows"][-1])[1])
            for x in [int(c[0]) for c in s["cols"]] + [int(s["cols"][-1][1])]:
                img[ya:yb, max(0, x - 1):x + 2] = 40
    for s in G:
        cols = list(s["cols"]); codes = FL.codes_of(s)
        rr = [(i, r, False) for i, r in enumerate(s["rows"])] + ([(len(s["rows"]), s["totals"], True)] if s["totals"] else [])
        for i, (y0, y1), tot in rr:
            x0, x1 = max(0, int(cols[0][0]) - 40), min(img.shape[1], int(cols[-1][1]) + 40)
            crop = img[max(0, int(y0) + 1):int(y1), x0:x1]
            if crop.size == 0 or crop.shape[0] < 12:
                continue
            sc = GW.RH / crop.shape[0]
            c = cv2.resize(crop, (max(1, int(crop.shape[1] * sc)), GW.RH), interpolation=cv2.INTER_AREA)
            strips.append(GW.row_strip_640(c, [0, (cols[0][0] - x0) * sc, (cols[-1][1] - x0) * sc])); meta.append((s, codes, i, tot))
    out = []
    for j in range(0, len(strips), 128):
        with torch.no_grad():
            P = rnet(RT.to_tensor(strips[j:j + 128])).softmax(-1)
        pv, ix = P.max(-1)
        for (s, codes, i, tot), pp, kk in zip(meta[j:j + 128], pv.tolist(), ix.tolist()):
            cells, cur, conf, last = [], "", 1.0, 0
            for p, k in zip(pp, kk):
                if k and k != last:
                    ch = RT.RV[k - 1]
                    if ch == "|":
                        cells.append((cur, conf)); cur, conf = "", 1.0
                    else:
                        cur += ch; conf = min(conf, p)
                elif not k and not last:
                    conf = min(conf, p)                 # between characters: the blank's own certainty
                last = k
            if cur or not cells or cells[0][0] or len(cells) - 1 != len(codes):
                continue                                # text outside the outer rules / a missed or extra rule
            yy = s["totals"] if tot else s["rows"][i]
            out += [(s["panel"], s["section"], i, tot, code, lit, round(float(cf), 4), int(yy[0]), int(xx[0]))
                    for code, (lit, cf), xx in zip(codes, cells[1:], s["cols"])]
    return out


def _three(D, G, C, net2, net3):
    """a composed image's boxes by the second and third readers, each column keeping the reading its arithmetic prefers"""
    K = FL.checks(C)
    if isinstance(net2, tuple):         # P15: (f9, r3, r2) behind a family's own reader, which keeps every column no total proves
        K = K.assign(model="own", other=None)
        for tag, n in zip(("f9", "r3", "r2"), net2):
            open_ = {(p, s) for p, s, ck in zip(K.panel, K.section, K["check"]) if ck != "PROVEN"}      # a table whose every column adds up, or without a totals row, has nothing to rescue
            G3 = [s for s in G if s["totals"] and (s["panel"], s["section"]) in open_]
            if n is not None and G3:
                C3 = FL.read_cells(D, G3, n)
                C, K = FL.rescue_columns(C, K, C3, FL.checks(C3), tag=tag)
        return C, K
    if net2 is not None:
        C2 = FL.read_cells(D, G, net2)
        C, K = FL.pick_columns(C, K, C2, FL.checks(C2))
    if net3 is not None:
        C3 = FL.read_cells(D, G, net3)
        C, K = FL.rescue_columns(C, K, C3, FL.checks(C3))
    return C, K


def _adds(got) -> int:
    """columns of a reading that add up to their printed totals"""
    return int(got[2]["check"].isin(["PROVEN", "SOLVED"]).sum()) if len(got[2]) else 0


def _best_club(img, passes, net, net2, net3, titled=True):
    """the page read once per OCR pass; kept: the read with the most columns its printed totals prove, then the most sections, then
    the most cells. 12-27: choosing the pass by its number of cells alone lost 478 proven columns on 80 pages and won 206 on 77"""
    best, at = None, None
    for W in passes:
        got = _club_read(img, W, net, net2, net3, titled)
        if got is None:
            continue
        _st, C, K, _D, G = got
        n = (int(K["check"].isin(["PROVEN", "SOLVED"]).sum()) if len(K) else 0, len(G), len(C))
        if best is None or n > at:
            best, at = got, n
    return best


def _club_read(img, W, net, net2, net3, titled=True):
    """P9 (12-27): a page the standard form does not register, read by its own headings (club_form). The titled 1960s
    geometry stays where IT proves more columns; None where the page has no two heading-named tables"""
    st, C, D, G = CL.read(img, W, net)
    if C is None or len(G) < MIN_TITLED:
        return None
    C, K = _three(D, G, C, net2, net3)
    GT = FL.geometry_titled(img, W) if titled else []
    if len(GT) >= MIN_TITLED:
        CT = FL.read_cells(img, GT, net)
        CT, KT = _three(img, GT, CT, net2, net3)
        good = [int(k["check"].isin(["PROVEN", "SOLVED"]).sum()) if len(k) else 0 for k in (K, KT)]
        if good[1] > good[0]:
            return "OK", CT, KT, img, GT
    return "OK", C, K, D, G


FORM_TALLY = {}           # which cuts the standard form's tables were read by (form_best.best)
SCORE_TALLY = {}          # which cuts the score sheets' tables were read by (scoresheet_form.read_best)
S4B_TALLY = {"no_fallback": 0, "confirmed": 0, "reverted": 0}


def _s4b_read(img, W, net):
    """WO 4a refined (12-26): the score sheet read WITHOUT and WITH the S4A fallback (TOTALS = the last ruled band of a
    team's last sub-table when OCR misses the TOTAL word); the fallback read is kept only when EVERY table it gave a
    totals row has a column adding up with that row (PROVEN / SOLVED) - the S4A pilot took a player row as the total in
    ~213 of 1,592 tables (nothing added up there). Page-level choice, so the composed image and its cells stay one read."""
    FL.PILOT.discard("S4A")
    r0 = SS.read(img, W, net)
    FL.PILOT.add("S4A")
    try:
        r1 = SS.read(img, W, net)
    finally:
        FL.PILOT.discard("S4A")
    if r1[1] is None or r0[1] is None:
        S4B_TALLY["no_fallback"] += 1
        return r0 if r0[1] is not None else r1
    def tot(C):
        return {(p, s) for p, s, t in zip(C.panel, C.section, C.total) if bool(t)}
    fb = tot(r1[1]) - tot(r0[1])
    if not fb:
        S4B_TALLY["no_fallback"] += 1
        return r1
    K1 = FL.checks(r1[1])
    good = {(p, s) for p, s, k in zip(K1.panel, K1.section, K1["check"]) if k in ("PROVEN", "SOLVED")}
    if fb <= good:
        S4B_TALLY["confirmed"] += 1
        return r1
    S4B_TALLY["reverted"] += 1
    return r0


def name_crops(img, G):
    """every inked player-name cell of the placed sections -> ([48 x 192 crop], [(panel, section, row, ink)])"""
    import grid_worker as GW
    crops, meta = [], []
    for s in G:
        x0, x1 = int(s["name_col"][0]), int(s["name_col"][1])
        for k, (y0, y1) in enumerate(s["rows"]):
            crop = img[y0 + 3:y1 - 2, x0 + 4:x1 + 4]
            inner = img[y0 + 8:y1 - 6, x0 + 8:x1 - 4]
            if crop.size:
                crops.append(GW.norm_name(crop))
                meta.append((s["panel"], s["section"], str(k), float((inner < 130).mean()) if inner.size else 0.0))
    if not crops:
        return crops, meta
    share, dark, paper = GW.own_level(crops)
    if dark >= GW.FAINT:                                    # a faint scan: ink and contrast at the page's own level (12-27)
        crops = [GW.full_contrast(c, dark, paper) for c in crops]
        meta = [(*m[:3], float(v)) for m, v in zip(meta, share)]
    keep = [i for i, m in enumerate(meta) if m[3] >= GW.NAME_INK]
    return [cv2.resize(crops[i], (192, 48), interpolation=cv2.INTER_AREA) for i in keep], [meta[i] for i in keep]


def score_season(found, rosters, nets, out):
    """--namescore (names round 3 on the label rows, 12-27): the pages' name crops scored against every game's list AND the
    teams' season rosters by the grid worker's score_crops (one scorer for both readers) -> crop_names_<tag>.parquet.
    found: {key: (crops, meta, game)}; rosters: names_crops_bundle.py's rosters.json"""
    import io
    from types import SimpleNamespace

    import numpy as np

    import grid_worker as GW
    tmp = Path(out) / "_name_crops.tar"
    with tarfile.open(tmp, "w") as tf:
        def add(n, d):
            ti = tarfile.TarInfo(n); ti.size = len(d); tf.addfile(ti, io.BytesIO(d))
        meta = {}
        for key, (X, rows, game) in sorted(found.items()):
            b = io.BytesIO(); np.savez_compressed(b, imgs=np.stack(X)); add(f"{key}.npz", b.getvalue())
            meta[key] = dict(game=game, rows=[list(r) for r in rows])
        add("pages.json", json.dumps(meta).encode())
    try:
        return GW.score_crops(SimpleNamespace(models=str(Path(rosters).parent), pages=str(tmp), limit=0), nets, Path(out))
    finally:
        tmp.unlink()


def _family(m, G):
    """'club' / 'score' / 'fis' / '' (the AAFC's sheets): whose own readers a page takes"""
    return "club" if any(sec.get("layout") == "club" for sec in G) else \
        "score" if any(SS.is_scoresheet(pd.DataFrame(w, columns=["text", "x0", "y0", "x1", "y1"])) for w in [m.get("words") or []] + (m.get("words2") or []) if len(w)) else "" if m.get("aafc") else "fis"


def _lead(nets):
    """the name reader whose place a family's own one takes (label_identity gives it the section-membership match)"""
    return "s0synth" if "s0synth" in nets else sorted(nets)[0]


def score_by_family(found, rosters, nets, own, out):
    """score_season with the pages' own name readers (P15): found's rows carry (family, fold) or None; the parts' tables are one at the end"""
    parts, names = {}, set()
    for key, v in found.items():
        parts.setdefault(v[3] if len(v) > 3 else None, {})[key] = v[:3]
    if set(parts) == {None}:
        return score_season(parts[None], rosters, nets, out)
    got = []
    for i, (who, pages) in enumerate(sorted(parts.items(), key=str)):
        d = Path(out) / f"_part{i}"; d.mkdir(); got.append(d)
        score_season(pages, rosters, {**nets, _lead(nets): own[who[0]][who[1]][1]} if who else nets, d)
        names |= {f.name for f in d.glob("*.parquet")}
    for n in sorted(names):
        pd.concat([pd.read_parquet(d / n) for d in got if (d / n).exists()], ignore_index=True).to_parquet(Path(out) / n, index=False)
    for d in got:
        shutil.rmtree(d)


def name_scores(img, G, m, nets):
    """IDENTITY for the label rows (12-15: the grid reader's name match covered 11 of 52 candidate cells - the doubtful
    pages are doubtful largely because their names were not matched): every inked player-name cell of the label
    geometry scored against both team-game rosters by each name model - the grid worker's own name network, written
    forms and CTC score (grid_worker.py), so the private side matches label rows with names_from_scores' rule
    -> {tag: rows (side, sec, row, ink, boxscore_id, nfl_team, NFL_player_id, player, ll, form)}"""
    import torch

    import grid_worker as GW
    ros = m.get("rosters") or {}
    cand = {t: [(nid, pl, f) for nid, pl in rs for f in GW.forms(pl)] for t, rs in ros.items()}
    crops, meta = name_crops(img, G)
    out = {}
    if not crops or not cand:
        return out
    for tag, net in nets.items():
        with torch.no_grad():
            LP = torch.cat([net(GW.to_tensor(crops[i:i + 256])).log_softmax(-1) for i in range(0, len(crops), 256)])
        recs, full = [], []
        for j, (side, sec, row, ink) in enumerate(meta):
            for team, cs in cand.items():
                if not cs:
                    continue
                sc = GW.ctc_scores(LP[j], [c[2] for c in cs]); best = {}
                for (nid, pl, f), v in zip(cs, sc):
                    if nid not in best or v > best[nid][0]:
                        best[nid] = (float(v), pl, f)
                # the best 3 players per row and team: names_from_scores.match reads only the assigned team's best and
                # best-different player (and each team's best for the side assignment) - identical identities at 1/11
                # of the rows (12-15 test: 34 of 34; 12k pages would be ~33M rows per model otherwise)
                top = sorted(best.items(), key=lambda kv: -kv[1][0])[:TOP_PER_TEAM]
                recs += [(side, sec, row, ink, m.get("game"), team, nid, pl, v, f) for nid, (v, pl, f) in top]
                full += [(side, sec, row, ink, m.get("game"), team, nid, pl, v, f) for nid, (v, pl, f) in best.items()]
        out[tag] = (recs, full)
    return out


SCORE_COLS = ["side", "sec", "row", "ink", "boxscore_id", "nfl_team", "NFL_player_id", "player", "ll", "form"]


def members_of(m):
    """the bundle's membership sets ({'TEAM|SECTION': [NFL_player_id, ...]}) -> {(team, section): set} or None"""
    mm = m.get("members")
    if not mm:
        return None
    return {tuple(k.split("|", 1)): set(v) for k, v in mm.items()}


def page_ident(key, m, ns):
    """identity of every label row from the page's FULL scores (vote + section membership, raw margins)"""
    import label_identity as LI
    full = {tag: pd.DataFrame(f, columns=SCORE_COLS).assign(occ16=key[:16], page=int(key[17:]))
            for tag, (_, f) in ns.items() if f}
    if len(full) < len(ns) or not full:
        return None
    idt = LI.page_identity(full, members_of(m))
    return idt.assign(key=key, boxscore_id=m.get("game")) if len(idt) else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--model", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--model2", help="f11: a second digit model - every cell read by both, each additive column keeps the "
                                     "reading its own arithmetic prefers (fis_labels.pick_columns)")
    ap.add_argument("--model3", help="T3 pilot: a third digit model - a column the pair did not prove takes its reading "
                                     "only where that reading proves (fis_labels.rescue_columns)")
    ap.add_argument("--own", default="", help="P15: folder <family>/digits_<fold>.pt + names_<fold>.pt - score sheets and club sheets by their own "
                                              "readers, each page by the one that never saw its game (white_paper.py)")
    ap.add_argument("--names", help="dir of name models (<tag>.pt: the grid worker's NCRNN) - label rows' own identity")
    ap.add_argument("--rowread", default="", help="row reader model (row_crnn.pt): every row strip read whole beside the boxes "
                                                  "-> fis_rowread.parquet (never changes a box read)")
    ap.add_argument("--rowonly", action="store_true", help="with --rowread: only the row reads of the placed sections "
                                                             "(no box reads, no names) -> fis_rowread.parquet + fis_status")
    ap.add_argument("--namescore", default="", help="with --rowonly: rosters.json (game + season rosters) beside the --names "
                                                      "models - every name cell scored by them -> crop_names_<tag>.parquet")
    ap.add_argument("--members-json", help="{boxscore_id: {'TEAM|SECTION': [ids]}} section membership sets for the shard's "
                                           "games (a re-read of an existing bundle: the sets ride separately)")
    ap.add_argument("--pilot", default="", help="FIS checklist pilots to switch on (comma list, e.g. F4,F11): the artifact "
                                                "is folded as a PILOT (derived/pilots/), never over the production reads")
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    FL.PILOT = {p.strip() for p in a.pilot.split(",") if p.strip()}
    if FL.PILOT:
        (out / "pilot.txt").write_text("+".join(sorted(FL.PILOT)))
    net, net2, net3 = (WP.Fast(DR.load_net(p)) if p else None for p in (a.model, a.model2, a.model3))
    own = WP.load(a.own) if a.own else {}
    print("families with their own readers:", sorted(own), flush=True)
    rnet = None
    if a.rowread:
        import row_train as RT
        import torch
        rnet = RT.RowCRNN(); rnet.load_state_dict(torch.load(a.rowread, map_location="cpu")); rnet.eval()
    rreads, wreads, found = [], [], {}
    nets = {}
    if a.names:
        import torch

        import grid_worker as GW
        for p in sorted(Path(a.names).glob("*.pt")):
            n = GW.NCRNN(); n.load_state_dict(torch.load(p, map_location="cpu")); n.eval(); nets[p.stem] = n
    status, cells, checks, nsc, colrecs, rowrecs = {}, [], [], {t: [] for t in nets}, [], []
    idents, crops, lgs, hards = [], [], [], []
    mem_all = json.load(open(a.members_json)) if a.members_json else {}
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        for m in meta.values():
            if "members" not in m and m.get("game") in mem_all:
                m["members"] = mem_all[m["game"]]
        for i, (key, m) in enumerate(sorted(meta.items())[: a.limit or None]):
            if a.rowonly:
                try:
                    fold = WP.fold_of(m.get("game")); mine = {f: r[fold] for f, r in own.items()}
                    st, _c, _k, img, G = read_one(tf.extractfile(f"{key}.pdf").read(), int(m.get("rot") or 0), m.get("words") or [], net,
                                                  m, geom_only=True, own={f: r[0] for f, r in mine.items()})
                    if st == "OK" and rnet is not None:
                        rreads += [(key, *r_) for r_ in row_reads(img, G, rnet)]
                    if st == "OK" and a.namescore and m.get("game"):
                        X, rw = name_crops(img, G)
                        if X:                 # 12-28: a names-only run too uses the family's own name reader
                            fam = _family(m, G)
                            found[key] = (X, rw, m["game"], (fam, fold) if fam in mine else None)
                except Exception as e:  # noqa: BLE001 - a bad page never sinks the shard
                    st = f"ERROR {e!r}"[:200]
                status[key] = st
                if i % 20 == 0:
                    print(i, len(meta), key, st, flush=True)
                continue
            try:
                fold = WP.fold_of(m.get("game")); mine = {f: r[fold] for f, r in own.items()}
                st, C, K, img, G = read_one(tf.extractfile(f"{key}.pdf").read(), int(m.get("rot") or 0), m.get("words") or [], net, m, net2, net3,
                                            own={f: r[0] for f, r in mine.items()})
                if C is not None:
                    cells.append(C.assign(key=key)); checks.append(K.assign(key=key))
                    for sec in G:          # where each row was cut (page rendered W0 wide): crops can be re-cut later
                        rr = list(sec["rows"]) + ([sec["totals"]] if sec["totals"] else [])
                        rowrecs += [dict(key=key, panel=sec["panel"], section=sec["section"], row=i, y0=int(a), y1=int(b),
                                         total=bool(sec["totals"]) and i == len(rr) - 1, nx0=int(sec["name_col"][0]),
                                         nx1=int(sec["name_col"][1]), ph=int(img.shape[0]))
                                    for i, (a, b) in enumerate(rr)]
                    for sec in G:          # where each column was placed, the headings read over it, its name check
                        # a club sheet's columns are named BY their headings (club_form): nothing left to check them against
                        hc = "OK" if sec.get("layout") == "club" else FL.heading_check(
                            sec["section"], sec["heads"], FL.codes_of(sec), FL.TITLED_VOCAB if sec.get("codes") else None)
                        colrecs += [dict(key=key, panel=sec["panel"], section=sec["section"], col=code, x0=int(a), x1=int(b),
                                         heads=h, heading=hc, layout=sec.get("layout") or ("titled" if sec.get("codes") else "standard"))
                                    for code, (a, b), h in zip(FL.codes_of(sec), sec["cols"], sec["heads"])]
                    if rnet is not None:
                        rreads += [(key, *r_) for r_ in row_reads(img, G, rnet)]
                    fam = _family(m, G)
                    for sec in G:                # a club sheet: the OCR words standing in each cell, a third read (12-27)
                        n_ = len(sec["rows"])
                        wreads += [(key, sec["panel"], sec["section"], i_, i_ >= n_, c_, t_) for i_, w_ in enumerate(sec.get("wreads") or [])
                                   if i_ < n_ + bool(sec["totals"]) for c_, t_ in zip(sec["codes"], w_) if t_]
                    if a.namescore and m.get("game"):
                        X, rw = name_crops(img, G)
                        if X:
                            found[key] = (X, rw, m["game"], (fam, fold) if fam in mine else None)
                    named = {**nets, _lead(nets): mine[fam][1]} if fam in mine and nets else nets     # the family's own name reader leads
                    ns = name_scores(img, G, m, named) if nets else {}
                    for tag, (recs, _full) in ns.items():
                        nsc[tag] += [(key, key[:16], int(key[17:]), *r) for r in recs]
                    if ns:
                        idt = page_ident(key, m, ns)
                        if idt is not None:
                            idents.append(idt)
                    cimg = FL._dr().clean(img)
                    crops += FL.training_crops(img, G, C, K, key, cimg=cimg)
                    try:                   # F9 (12-21): the cells the arithmetic did not prove - never changes a read
                        hards += FL.hard_crops(img, G, C, K, key, cimg=cimg)
                    except Exception as e:  # noqa: BLE001
                        print("hard crops skipped", key, repr(e)[:80], flush=True)
                    lgs.append(FL.lg_proofs(C.assign(key=key), K.assign(key=key)))
            except Exception as e:  # noqa: BLE001 - a bad page never sinks the shard
                st = f"ERROR {e!r}"[:200]
            status[key] = st
            if i % 10 == 0:
                print(i, len(meta), key, st, flush=True)
    if a.rowonly:
        if rnet is not None:
            pd.DataFrame(rreads, columns=["key", "panel", "section", "row", "total", "col", "lit", "conf", "y0", "x0"]
                         ).to_parquet(out / "fis_rowread.parquet", index=False)
        if a.namescore:
            print("name cells", sum(len(v[0]) for v in found.values()), "on", len(found), "pages", flush=True)
            if found:
                score_by_family(found, a.namescore, nets, own, out)
        pd.DataFrame({"key": list(status), "status": list(status.values()), "ver": VER}).to_parquet(out / "fis_status.parquet", index=False)
        print("row reads", len(rreads), "cells on", len(status), "pages", flush=True)
        return 0
    # empty tables TYPED (12-15: an all-NO_SECTIONS shard's untyped empty table turned 'total' into object on concat)
    (pd.concat(cells, ignore_index=True) if cells else pd.DataFrame({
        "panel": pd.Series(dtype=str), "section": pd.Series(dtype=str), "row": pd.Series(dtype="int64"),
        "col": pd.Series(dtype=str), "total": pd.Series(dtype=bool), "literal": pd.Series(dtype=str),
        "votes": pd.Series(dtype=str), "solved": pd.Series(dtype=str), "key": pd.Series(dtype=str)})
     ).to_parquet(out / "fis_cells.parquet", index=False)
    (pd.concat(checks, ignore_index=True) if checks else pd.DataFrame({
        "panel": pd.Series(dtype=str), "section": pd.Series(dtype=str), "col": pd.Series(dtype=str),
        "check": pd.Series(dtype=str), "cells": pd.Series(dtype="int64"), "key": pd.Series(dtype=str)})
     ).to_parquet(out / "fis_checks.parquet", index=False)
    if FORM_TALLY:
        print("the standard form's tables by their best cut:", dict(sorted(FORM_TALLY.items())), flush=True)
    if "NOS4B" not in FL.PILOT:
        print("score sheets' tables by their best cut:", dict(sorted(SCORE_TALLY.items())), "| S4B:", S4B_TALLY, flush=True)
    pd.DataFrame(colrecs, columns=["key", "panel", "section", "col", "x0", "x1", "heads", "heading", "layout"]
                 ).to_parquet(out / "fis_cols.parquet", index=False)
    pd.DataFrame(rowrecs, columns=["key", "panel", "section", "row", "y0", "y1", "total", "nx0", "nx1", "ph"]
                 ).to_parquet(out / "fis_rows.parquet", index=False)
    if rnet is not None:
        pd.DataFrame(rreads, columns=["key", "panel", "section", "row", "total", "col", "lit", "conf", "y0", "x0"]
                     ).to_parquet(out / "fis_rowread.parquet", index=False)
        print("row reads", len(rreads), "cells", flush=True)
    if wreads:
        pd.DataFrame(wreads, columns=["key", "panel", "section", "row", "total", "col", "text"]).to_parquet(out / "fis_wordread.parquet", index=False)
    if a.namescore and found:
        score_by_family(found, a.namescore, nets, own, out)
    IDC = ["key", "occ16", "page", "side", "sec", "row", "boxscore_id", "nfl_team", "vote_nid", "vote_player", "vote_margin",
           "mem_team", "mem_nid", "mem_player", "mem_margin"]
    (pd.concat(idents, ignore_index=True).reindex(columns=IDC) if idents else pd.DataFrame({c: pd.Series(
        dtype="float64" if c.endswith("margin") else "int64" if c == "page" else str) for c in IDC})
     ).to_parquet(out / "fis_ident.parquet", index=False)
    (pd.concat(lgs, ignore_index=True) if lgs else pd.DataFrame({"key": pd.Series(dtype=str), "panel": pd.Series(dtype=str),
        "section": pd.Series(dtype=str), "row": pd.Series(dtype="int64"), "rule": pd.Series(dtype=str)})
     ).to_parquet(out / "fis_lg.parquet", index=False)
    # training crops of arithmetic-confirmed cells (the digit reader's next round trains on Actions from these)
    import numpy as np
    np.savez_compressed(out / "fis_crops.npz",
                        imgs=np.stack([c[0] for c in crops]) if crops else np.zeros((0, 48, 160), np.uint8),
                        labels=np.array([c[1] for c in crops], dtype="U8"), hard=np.array([c[2] for c in crops], bool),
                        keys=np.array([c[3] for c in crops], dtype="U24"))
    # F9 (12-21): crops of every inked cell of an additive column the arithmetic did not prove, with its place
    np.savez_compressed(out / "fis_hard.npz",
                        imgs=np.stack([h[0] for h in hards]) if hards else np.zeros((0, 48, 160), np.uint8),
                        keys=np.array([h[1] for h in hards], dtype="U24"), panel=np.array([h[2] for h in hards], dtype="U2"),
                        section=np.array([h[3] for h in hards], dtype="U16"), row=np.array([h[4] for h in hards], dtype=np.int16),
                        col=np.array([h[5] for h in hards], dtype="U8"), total=np.array([h[6] for h in hards], bool),
                        literal=np.array([h[7] for h in hards], dtype="U8"), solved=np.array([h[8] for h in hards], dtype="U8"))
    for tag, recs in nsc.items():
        pd.DataFrame(recs, columns=["key", "occ16", "page", "side", "sec", "row", "ink", "boxscore_id", "nfl_team", "NFL_player_id",
                                    "player", "ll", "form"]).to_parquet(out / f"fis_names_{tag}.parquet", index=False)
    json.dump({"reader": VER}, open(out / "fis_meta.json", "w"))
    json.dump(status, open(out / "fis_status.json", "w"), indent=0)
    pd.DataFrame({"key": list(status), "status": list(status.values()), "ver": VER}).to_parquet(out / "fis_status.parquet", index=False)
    from collections import Counter
    print("pages", len(status), dict(Counter(s.split(" ")[0] for s in status.values())), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
