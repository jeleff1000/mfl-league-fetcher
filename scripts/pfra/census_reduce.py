"""FORM CENSUS - reduce (fleet: scripts/pfra/census_reduce.py, workflow pfra_census_reduce.yml): every census shard's
printed words -> template FAMILIES -> EDITIONS, the template registry's first layers.

  printed   a word Tesseract reads with confidence >= 70, letters only, >= 3 letters, upper-cased (on a filled-in form
            these are the printed headers and labels; handwriting reads as low-confidence junk)
  vocab     printed words on >= 3 pages; an OCR variant joins its nearest vocabulary word at ratio >= 80 ('PIRST')
  family    pages whose vocabulary sets overlap (Jaccard >= 0.35 to the family's leader; leader pass with an inverted
            word index). Pilot calibration (320 pages): pairs of one 1968 league form median distance 0.38, pairs of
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
    """printed word -> its vocabulary word (on >= 3 pages; an OCR variant joins the nearest at ratio >= 80) or None"""
    from rapidfuzz import fuzz, process
    cnt = Counter(W.drop_duplicates(["key", "t"]).t)
    vocab = [t for t, n in cnt.items() if n >= 3]
    snap = {t: t for t in vocab}
    for t in cnt:
        if t not in snap:
            r = process.extractOne(t, vocab, scorer=fuzz.ratio, score_cutoff=80)
            snap[t] = r[0] if r else None
    return snap


def signatures(W, snap=None):
    W = W.assign(v=W.t.map(snap if snap is not None else snap_map(W))).dropna(subset=["v"])
    sig = W.groupby("key").v.agg(lambda s: frozenset(s))
    pos = W.groupby(["key", "v"])[["x0", "y0"]].first()
    return sig[sig.map(len) >= 3], pos


def families(sig):
    keys = list(sig.index); S = list(sig.values)
    order = sorted(range(len(S)), key=lambda i: -len(S[i]))
    leaders, inv, lab = [], defaultdict(set), {}
    for i in order:
        s = S[i]
        cand = set().union(*(inv[x] for x in s))
        best, bj = None, 0.0
        for c in cand:
            L = leaders[c]
            j = len(s & L) / len(s | L)
            if j > bj:
                best, bj = c, j
        if best is not None and bj >= FAM_SIM:
            lab[keys[i]] = best
        else:
            leaders.append(s); c = len(leaders) - 1; lab[keys[i]] = c
            for x in s:
                inv[x].add(c)
    # 12-13 (pilot: a greedy leader pass split one 1968 league form into 8 families - a leader is one page and its OCR
    # noise): each family's CORE = words >= half its members print; families whose cores overlap >= 0.5 merge, then
    # every page goes to the family core it overlaps most (>= FAM_SIM)
    for _ in range(2):
        mem = defaultdict(list)
        for k, c in lab.items():
            mem[c].append(k)
        core = {}
        for c, ks in mem.items():
            cnt = Counter(x for k in ks for x in sig[k])
            core[c] = frozenset(x for x, n in cnt.items() if n >= max(1, len(ks) / 2))
        cs = [c for c in core if core[c]]
        parent = {c: c for c in cs}
        def root(c):
            while parent[c] != c:
                parent[c] = parent[parent[c]]; c = parent[c]
            return c
        cinv = defaultdict(set)
        for c in cs:
            for x in core[c]:
                cinv[x].add(c)
        for c in cs:
            for d in set().union(*(cinv[x] for x in core[c])):
                if d > c and len(core[c] & core[d]) / len(core[c] | core[d]) >= 0.5:
                    parent[root(d)] = root(c)
        merged = defaultdict(set)
        for c in cs:
            merged[root(c)] |= core[c]
        cores = {r: frozenset(v) for r, v in merged.items()}
        cinv = defaultdict(set)
        for r, v in cores.items():
            for x in v:
                cinv[x].add(r)
        for k in list(lab):
            s = sig[k]; best, bj = lab[k] if lab[k] in cores else None, 0.0
            for r in set().union(*(cinv[x] for x in s)):
                j = len(s & cores[r]) / len(s | cores[r])
                if j > bj:
                    best, bj = r, j
            if best is not None and bj >= FAM_SIM:
                lab[k] = best
        leaders = {r: cores[r] for r in cores}
    return lab, leaders


def residual(a, b):
    """median per-word position residual after fitting scale + shift per axis on the shared printed words"""
    c = a.index.intersection(b.index)
    if len(c) < 5:
        return 1.0
    A, B = a.loc[c].values, b.loc[c].values
    res = []
    for ax in (0, 1):
        X = np.c_[A[:, ax], np.ones(len(c))]
        coef, *_ = np.linalg.lstsq(X, B[:, ax], rcond=None)
        res.append(B[:, ax] - X @ coef)
    return float(np.median(np.abs(np.c_[res[0], res[1]]))) + 0.05 * (1 - len(c) / min(len(a), len(b)))


def editions(keys, pos):
    """leader pass inside one family: a page joins the first edition leader within ED_RES, else starts an edition"""
    leaders, lab = [], {}
    for k in sorted(keys, key=lambda k: -len(pos.loc[k]) if k in pos.index.get_level_values(0) else 0):
        if k not in pos.index.get_level_values(0):
            lab[k] = -1; continue
        pk = pos.loc[k]
        best = None
        for e, lk in enumerate(leaders):
            if residual(pos.loc[lk], pk) < ED_RES:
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
    eds = {}
    for f, g in pf.dropna(subset=["family"]).groupby("family"):
        eds.update(editions(list(g.key), pos))
    pf["edition"] = pf.key.map(eds)
    pf.to_parquet(out / "page_family.parquet", index=False)
    fam = pf.dropna(subset=["family"]).groupby("family").agg(
        pages=("key", "size"), s0=("season", "min"), s1=("season", "max"), seasons=("season", "nunique"),
        games=("game", "nunique"), editions=("edition", "nunique")).reset_index()
    fam["words"] = fam.family.map(lambda c: " ".join(sorted(leaders.get(int(c), leaders.get(c, frozenset())))[:20]) if isinstance(leaders, dict) else " ".join(sorted(leaders[int(c)])[:20]))
    fam.sort_values("pages", ascending=False).to_parquet(out / "families.parquet", index=False)
    ed = pf.dropna(subset=["family"]).groupby(["family", "edition"]).agg(
        pages=("key", "size"), s0=("season", "min"), s1=("season", "max"), seasons=("season", "nunique"),
        games=("game", "nunique")).reset_index()
    ed.to_parquet(out / "editions.parquet", index=False)
    print("pages", len(P), "with a signature", len(sig), "| families", len(fam), "(>= 10 pages:", int((fam.pages >= 10).sum()),
          ") pages in them", int(fam.pages[fam.pages >= 10].sum()), "| editions", len(ed), flush=True)


if __name__ == "__main__":
    main()
