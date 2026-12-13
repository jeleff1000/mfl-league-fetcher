"""FORM CENSUS - reduce (fleet: scripts/pfra/census_reduce.py, workflow pfra_census_reduce.yml): every census shard's
printed words -> template FAMILIES -> EDITIONS, the template registry's first layers.

  printed   a word Tesseract reads with confidence >= 70, letters only, >= 3 letters, upper-cased (on a filled-in form
            these are the printed headers and labels; handwriting reads as low-confidence junk)
  vocab     printed words on >= 3 pages; an OCR variant joins its nearest vocabulary word at ratio >= 80 ('PIRST')
  family    pages whose vocabulary sets overlap (Jaccard >= 0.35 to the family's leader; leader pass as sparse
            matrix products). Pilot calibration (320 pages): pairs of one 1968 league form median distance 0.38, pairs of
            different forms median 0.90
  edition   inside a family, pages whose SHARED printed words sit at the same place once each axis's scale + shift is
            fitted (a copy scanned larger moves every word proportionally - 12-13: without the scale fit one 1968 league
            form split into a fake 'AFL edition'); median residual < 0.04 of the page to the edition's leader
Outputs: page_family.parquet (key, season, game, family, edition, n_vocab), families.parquet (family x seasons, pages,
editions, top words), editions.parquet (family x edition x seasons, pages), vocab_snap.parquet (printed word -> its
vocabulary word; template_build.py reuses it). template_build.py runs next in the same job.

    python census_reduce.py --census <dir with *_pages / *_words parquets> --out <dir>
"""
import argparse
import glob
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

FAM_SIM, ED_RES = 0.35, 0.04


def printed(W):
    """the printed words of a census words frame (shared with template_build.py)"""
    W = W.assign(t=W.text.astype(str).str.replace(r"[^A-Za-z]", "", regex=True).str.upper())
    return W[(W.conf >= 70) & (W.t.str.len() >= 3)]


def load(census: Path, cols=("key", "text", "conf", "x0", "y0")):
    P = pd.concat([pd.read_parquet(f) for f in glob.glob(str(census / "**" / "*_pages.parquet"), recursive=True)])
    W = pd.concat([pd.read_parquet(f, columns=list(cols))
                   for f in glob.glob(str(census / "**" / "*_words.parquet"), recursive=True)])
    return P.drop_duplicates("key"), W


def snap_map(W):
    """printed word -> its vocabulary word (on >= 3 pages; an OCR variant joins the nearest at ratio >= 80) or None.
    12-13: one rapidfuzz cdist per chunk of variants, all cores (extractOne per variant took 34 s on 3,840 pages and
    grows with variants x vocabulary)"""
    from rapidfuzz import fuzz, process
    cnt = Counter(W.drop_duplicates(["key", "t"]).t)
    vocab = [t for t, n in cnt.items() if n >= 3]
    snap = {t: t for t in vocab}
    rest = [t for t in cnt if t not in snap]
    for i in range(0, len(rest), 2000):
        ch = rest[i:i + 2000]
        if not vocab:
            snap.update({t: None for t in ch}); continue
        D = process.cdist(ch, vocab, scorer=fuzz.ratio, score_cutoff=80, dtype=np.uint8, workers=-1)
        b = D.argmax(1)
        for t, j, v in zip(ch, b, D[np.arange(len(ch)), b]):
            snap[t] = vocab[j] if v >= 80 else None
    return snap


def signatures(W, snap=None):
    W = W.assign(v=W.t.map(snap if snap is not None else snap_map(W))).dropna(subset=["v"])
    sig = W.groupby("key").v.agg(lambda s: frozenset(s))
    pos = W.groupby(["key", "v"])[["x0", "y0"]].first()
    return sig[sig.map(len) >= 3], pos


def _jac(A, B):
    """rows of A vs rows of B (binary sparse) -> dense Jaccard"""
    inter = (A @ B.T).toarray()
    a = np.asarray(A.sum(1)).ravel()[:, None]; b = np.asarray(B.sum(1)).ravel()[None, :]
    return inter / np.maximum(a + b - inter, 1)


def families(sig, chunk=512):
    """leader pass (pages richest first; a page joins the leader it overlaps most at Jaccard >= FAM_SIM, else leads a
    family), then 2 rounds of CORES (words >= half a family's members print): cores overlapping >= 0.5 merge and every
    page goes to the core it overlaps most (>= FAM_SIM). 12-13 pilot: a greedy leader pass split one 1968 league form
    into 8 families - a leader is one page and its OCR noise. 12-13 scale: Jaccards as sparse matrix products, pages in
    chunks against every leader so far (the per-page set loop took 180 s on 3,840 pages, quadratic; this 6 s); inside a
    chunk, pages that lead nothing yet are compared with the chunk's new leaders in order (the same leader pass)"""
    import scipy.sparse as sp
    keys = list(sig.index); S = list(sig.values)
    vid = {w: i for i, w in enumerate(sorted(set().union(*S)))} if S else {}

    def mat(sets):
        rows = [i for i, s in enumerate(sets) for _ in s]; cols = [vid[w] for s in sets for w in s]
        return sp.csr_matrix((np.ones(len(rows), np.float32), (rows, cols)), shape=(len(sets), len(vid)))
    order = sorted(range(len(S)), key=lambda i: -len(S[i]))
    leaders, lab, Lm = [], {}, None
    for c0 in range(0, len(order), chunk):
        idx = order[c0:c0 + chunk]
        if Lm is not None:
            J = _jac(mat([S[i] for i in idx]), Lm); best = J.argmax(1); bj = J[np.arange(len(idx)), best]
        else:
            best, bj = np.zeros(len(idx), int), np.zeros(len(idx))
        new = []
        for j, i in enumerate(idx):
            if bj[j] >= FAM_SIM:
                lab[keys[i]] = int(best[j]); continue
            bb, bv = None, 0.0
            for c in new:
                v = len(S[i] & leaders[c]) / len(S[i] | leaders[c])
                if v > bv:
                    bb, bv = c, v
            if bb is not None and bv >= FAM_SIM:
                lab[keys[i]] = bb
            else:
                leaders.append(S[i]); new.append(len(leaders) - 1); lab[keys[i]] = len(leaders) - 1
        if new:
            Lm = mat(leaders)
    cores = dict(enumerate(leaders))
    for _ in range(2):
        mem = defaultdict(list)
        for k, c in lab.items():
            mem[c].append(k)
        core = {}
        for c, ks in mem.items():
            cnt = Counter(x for k in ks for x in sig[k])
            core[c] = frozenset(x for x, n in cnt.items() if n >= max(1, len(ks) / 2))
        cs = [c for c in core if core[c]]
        if not cs:
            break
        J = _jac(mat([core[c] for c in cs]), mat([core[c] for c in cs]))
        parent = list(range(len(cs)))

        def root(i):
            while parent[i] != i:
                parent[i] = parent[parent[i]]; i = parent[i]
            return i
        for i, j in zip(*np.nonzero(np.triu(J >= 0.5, 1))):
            parent[root(j)] = root(i)
        merged = defaultdict(set)
        for i, c in enumerate(cs):
            merged[cs[root(i)]] |= core[c]
        rs = list(merged); cores = {r: frozenset(merged[r]) for r in rs}
        Rm = mat([cores[r] for r in rs])
        for c0 in range(0, len(keys), 4096):
            ks = keys[c0:c0 + 4096]
            J = _jac(mat([sig[k] for k in ks]), Rm)
            b = J.argmax(1); bv = J[np.arange(len(ks)), b]
            for k, bi, v in zip(ks, b, bv):
                if v >= FAM_SIM:
                    lab[k] = rs[bi]
    return lab, cores


def _points(pos):
    """(key, v) -> x0, y0  ==>  key -> (sorted word ids, positions), for fast pairwise residuals"""
    vid = {v: i for i, v in enumerate(sorted(set(pos.index.get_level_values(1))))}
    P = pos.reset_index()
    P["vi"] = P.v.map(vid)
    out = {}
    for k, g in P.sort_values(["key", "vi"]).groupby("key", sort=False):
        out[k] = (g.vi.values, g[["x0", "y0"]].values)
    return out


def residual(a, b):
    """median per-word position residual after fitting scale + shift per axis on the shared printed words, plus 0.05 x
    the share of words not shared. a, b: (sorted word ids, positions). Closed-form least squares (12-13: lstsq on
    pandas .loc lookups took 208 s for 3,840 pages)"""
    _, ia, ib = np.intersect1d(a[0], b[0], assume_unique=True, return_indices=True)
    if len(ia) < 5:
        return 1.0
    A, B = a[1][ia], b[1][ib]
    res = []
    for ax in (0, 1):
        x, y = A[:, ax], B[:, ax]
        xm, ym = x.mean(), y.mean()
        vx = ((x - xm) ** 2).sum()
        s = ((x - xm) * (y - ym)).sum() / vx if vx > 0 else 0.0
        res.append(y - (s * x + (ym - s * xm)))
    return float(np.median(np.abs(np.r_[res[0], res[1]]))) + 0.05 * (1 - len(ia) / min(len(a[0]), len(b[0])))


def editions(keys, pts):
    """leader pass inside one family: a page joins the first edition leader within ED_RES, else starts an edition"""
    leaders, lab = [], {}
    for k in sorted(keys, key=lambda k: -len(pts[k][0]) if k in pts else 0):
        if k not in pts:
            lab[k] = -1; continue
        best = None
        for e, lk in enumerate(leaders):
            if residual(pts[lk], pts[k]) < ED_RES:
                best = e; break
        if best is None:
            leaders.append(k); best = len(leaders) - 1
        lab[k] = best
    return lab


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--census", required=True); ap.add_argument("--out", required=True)
    a = ap.parse_args()
    P, W = load(Path(a.census))
    W = printed(W)
    snap = snap_map(W)
    sig, pos = signatures(W, snap)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"t": list(snap), "v": list(snap.values())}).to_parquet(out / "vocab_snap.parquet", index=False)
    lab, leaders = families(sig)
    pf = P[["key", "season", "game"]].merge(pd.Series(lab, name="family").rename_axis("key").reset_index(), on="key", how="left")
    pf["n_vocab"] = pf.key.map(sig.map(len))
    eds, pts = {}, _points(pos)
    for f, g in pf.dropna(subset=["family"]).groupby("family"):
        eds.update(editions(list(g.key), pts))
    pf["edition"] = pf.key.map(eds)
    pf.to_parquet(out / "page_family.parquet", index=False)
    fam = pf.dropna(subset=["family"]).groupby("family").agg(
        pages=("key", "size"), s0=("season", "min"), s1=("season", "max"), seasons=("season", "nunique"),
        games=("game", "nunique"), editions=("edition", "nunique")).reset_index()
    fam["words"] = fam.family.map(lambda c: " ".join(sorted(leaders.get(int(c), frozenset()))[:20]))
    fam.sort_values("pages", ascending=False).to_parquet(out / "families.parquet", index=False)
    ed = pf.dropna(subset=["family"]).groupby(["family", "edition"]).agg(
        pages=("key", "size"), s0=("season", "min"), s1=("season", "max"), seasons=("season", "nunique"),
        games=("game", "nunique")).reset_index()
    ed.to_parquet(out / "editions.parquet", index=False)
    print("pages", len(P), "with a signature", len(sig), "| families", len(fam), "(>= 10 pages:", int((fam.pages >= 10).sum()),
          ") pages in them", int(fam.pages[fam.pages >= 10].sum()), "| editions", len(ed), flush=True)


if __name__ == "__main__":
    main()
