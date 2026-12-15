"""TEMPLATE REGISTRY v2 - the standard retrieval recipe (Joe 12-14: "a solved problem ... free open source"):
  candidates   each page's nearest neighbours by its LAYOUT embedding (embed_worker.py: DINOv2-base on the ruling view,
               PCA to 256 dims) plus pages sharing distinctive placed words
  verify       a pair is the same form when its PLACED WORDS agree (both OCR engines - census Tesseract + headings-pass
               RapidOCR at 0 / 90 deg; words keyed by text | orientation | page half; per-axis scale + shift fitted on
               words unique to both; share of words landing within 0.015) >= WORD_T AND its embedding similarity is above
               the median of random pairs (gold set 12-14: 19 / 22 same-form pairs, 3 / 168 wrong joins)
  cluster      connected components of the verified graph = templates (a pair with no verified path stays apart)
Gold check: tests/fixtures/template_gold_def_pre78.json pairs -> found / wrong at the cluster level.
Outputs: page_template.parquet (key, template, size), templates.parquet (template x seasons x teams, pages), gold.json.

    python registry_v2.py --census <dir> --heads <dir> --embed <dir> --out <dir>
"""
import argparse
import glob
import json
from pathlib import Path

import numpy as np
import pandas as pd

WORD_T, TOL, K = 0.4, 0.015, 30


def words_census(d):
    W = pd.concat([pd.read_parquet(f, columns=["key", "text", "conf", "x0", "y0", "x1", "y1"])
                   for f in glob.glob(str(Path(d) / "**" / "*_words.parquet"), recursive=True)])
    W = W[W.conf >= 30].assign(orient="h")
    return W.drop(columns=["conf"]).drop_duplicates(["key", "text", "x0", "y0"])


def words_heads(d):
    W = pd.concat([pd.read_parquet(f) for f in glob.glob(str(Path(d) / "**" / "*_heads.parquet"), recursive=True)])
    W = W[W.score >= 0.5]
    # a shard read twice (pilot + re-run) must not double its words: duplicates make every term look non-unique
    return W[["key", "text", "x0", "y0", "x1", "y1", "orient"]].drop_duplicates(["key", "orient", "text", "x0", "y0"])


def page_terms(W):
    """key -> (term codes int32 sorted, xy float32 in that order, unique mask). 12-14: the first version kept Python
    dicts of per-word arrays (several GB for 67k pages) and the second run, with 2.5x the headings, lost its runner
    (out of memory); one global code per term (word|orient|half) and two arrays per page hold the same thing"""
    W = W.assign(t=W.text.astype(str).str.replace(r"[^A-Za-z]", "", regex=True).str.upper())
    W = W[W.t.str.len() >= 2]
    cx = ((W.x0 + W.x1) / 2).to_numpy(); cy = ((W.y0 + W.y1) / 2).to_numpy()     # the source dtype, as before
    code, _ = pd.factorize(W.t + "|" + W.orient + "|" + np.where(cx < 0.5, "L", "R"))
    F = pd.DataFrame({"key": W.key.to_numpy(), "c": code.astype(np.int32), "cx": cx, "cy": cy})
    del W
    F = F.sort_values(["key", "c"], kind="stable")
    keys = F.key.to_numpy(); c = F.c.to_numpy(); xy = F[["cx", "cy"]].to_numpy()
    del F
    out = {}
    starts = np.flatnonzero(np.r_[True, keys[1:] != keys[:-1]]); ends = np.r_[starts[1:], len(keys)]
    for s, e in zip(starts, ends):
        cc = c[s:e]
        first = np.r_[True, cc[1:] != cc[:-1]]; last = np.r_[cc[1:] != cc[:-1], True]
        out[keys[s]] = (cc, xy[s:e], first & last)           # unique = the term's only word on the page
    return out


def placed(a, b):
    """share of a's words placed like the same word in b after a per-axis scale + shift fit (unique words anchor)"""
    ca, xa, ua = a; cb, xb, ub = b
    _, ia, ib = np.intersect1d(ca[ua], cb[ub], assume_unique=True, return_indices=True)
    if len(ia) < 3:
        return 0.0
    A = xa[ua][ia].astype(np.float64); B = xb[ub][ib].astype(np.float64)
    cf = []
    for ax in (0, 1):
        x, y = A[:, ax], B[:, ax]; keep = np.ones(len(x), bool)
        for _ in range(3):
            X = np.c_[x[keep], np.ones(keep.sum())]; f, *_ = np.linalg.lstsq(X, y[keep], rcond=None)
            r = np.abs(x * f[0] + f[1] - y); new = r < max(0.012, 2.5 * np.median(r))
            if new.sum() < 3:
                break
            keep = new
        cf.append(f)
    P = np.c_[xa[:, 0] * cf[0][0] + cf[0][1], xa[:, 1] * cf[1][0] + cf[1][1]]
    # every word of a: is a word of b with the same term within TOL (both axes) of where the fit puts it?
    lo = np.searchsorted(cb, ca, "left"); hi = np.searchsorted(cb, ca, "right"); n = hi - lo
    if not n.sum():
        return 0.0
    wa = np.repeat(np.arange(len(ca)), n)
    wb = np.arange(n.sum()) - np.repeat(np.cumsum(n) - n, n) + np.repeat(lo, n)
    hit = np.abs(xb[wb].astype(np.float64) - P[wa]).max(1) < TOL
    return len(np.unique(wa[hit])) / max(1, min(len(ca), len(cb)))


NH, BANDS, MIN_DF, MAX_BUCKET = 63, 21, 3, 400     # 3-row bands: a pair sharing 60% of its terms collides 99.4% of the time


def word_candidates(T, keys, idx, seed=7):
    """pages sharing most of their PRINTED vocabulary -> candidate pairs (MinHash over each page's term codes that occur
    on >= MIN_DF pages - handwriting OCR junk occurs once - banded LSH: BANDS bands of NH/BANDS rows, a pair is a
    candidate when its signatures agree on any band; buckets larger than MAX_BUCKET are generic and skipped).
    12-14: candidates came from the 30 embedding neighbours only (the docstring promised placed words too) - on 67k pages
    a 5-copy form (the 1971-73 league defensive form) lost its copies to other ruled grids: gold 1 / 22 at scale, 19 / 22
    on the gold pages alone"""
    from collections import Counter
    df = Counter()
    for k in keys:
        if k in T:
            df.update(np.unique(T[k][0]).tolist())
    rng = np.random.default_rng(seed)
    P = np.int64(2_147_483_647)
    a = rng.integers(1, P, NH, dtype=np.int64); b = rng.integers(0, P, NH, dtype=np.int64)
    rows = NH // BANDS
    buckets = [dict() for _ in range(BANDS)]
    for k in keys:
        if k not in T:
            continue
        c = np.unique(T[k][0]); c = c[[df[int(x)] >= MIN_DF for x in c]].astype(np.int64)
        if len(c) < 5:
            continue
        sig = ((a[:, None] * c[None, :] + b[:, None]) % P).min(1)
        for band in range(BANDS):
            buckets[band].setdefault(tuple(sig[band * rows:(band + 1) * rows].tolist()), []).append(idx[k])
    cand = set()
    for bk in buckets:
        for members in bk.values():
            if 2 <= len(members) <= MAX_BUCKET:
                m = sorted(members)
                for i in range(len(m)):
                    for j in range(i + 1, len(m)):
                        cand.add((m[i], m[j]))
    return cand


def components(n, edges):
    parent = list(range(n))

    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]; i = parent[i]
        return i
    for a, b in edges:
        ra, rb = root(a), root(b)
        if ra != rb:
            parent[rb] = ra
    return [root(i) for i in range(n)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--census", required=True); ap.add_argument("--heads", required=True)
    ap.add_argument("--embed", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--gold", default=None)
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    E = pd.concat([pd.read_parquet(f) for f in glob.glob(str(Path(a.embed) / "**" / "*_embed.parquet"), recursive=True)])
    E = E[E.emb.notna()].drop_duplicates("key").reset_index(drop=True)
    keys = E.key.tolist(); idx = {k: i for i, k in enumerate(keys)}
    M = np.stack(E.emb.map(lambda v: np.asarray(v, np.float32)).values)
    # PCA to 256 dims (layout neighbours), then cosine kNN in blocks
    mu = M.mean(0); samp = M[np.random.default_rng(0).choice(len(M), min(5000, len(M)), replace=False)] - mu
    _, _, Vt = np.linalg.svd(samp, full_matrices=False)
    Z = (M - mu) @ Vt[:min(256, len(Vt))].T; Z /= np.linalg.norm(Z, axis=1, keepdims=True) + 1e-9
    del M
    rnd = np.random.default_rng(1).integers(0, len(Z), (20000, 2))
    emb_t = float(np.median((Z[rnd[:, 0]] * Z[rnd[:, 1]]).sum(1)))
    print("pages with embeddings", len(keys), "| random-pair embedding median", round(emb_t, 3), flush=True)
    cand = set()
    kk = max(1, min(K, len(Z) - 2))
    for s in range(0, len(Z), 2000):
        S = Z[s:s + 2000] @ Z.T
        nn = np.argpartition(-S, kk, axis=1)[:, :kk + 1]
        for i, row in enumerate(nn):
            for j in row:
                if j != s + i:
                    cand.add((min(s + i, j), max(s + i, j)))
    print("embedding candidates", len(cand), flush=True)
    T = page_terms(pd.concat([words_census(a.census), words_heads(a.heads)]))
    wc = word_candidates(T, keys, idx)
    print("placed-word (MinHash) candidates", len(wc), "| new", len(wc - cand), flush=True)
    cand |= wc
    edges, n_ver = [], 0
    for i, j in cand:
        ki, kj = keys[i], keys[j]
        if ki not in T or kj not in T:
            continue
        if float(Z[i] @ Z[j]) <= emb_t:
            continue
        n_ver += 1
        if max(placed(T[ki], T[kj]), placed(T[kj], T[ki])) >= WORD_T:
            edges.append((i, j))
    print("verified pairs", len(edges), "of", n_ver, "checked", flush=True)
    comp = components(len(keys), edges)
    pt = pd.DataFrame({"key": keys, "template": comp})
    pt["size"] = pt.groupby("template").key.transform("size")
    pt.to_parquet(out / "page_template.parquet", index=False)
    P = pd.concat([pd.read_parquet(f).reindex(columns=["key", "season", "game"]) for f in
                   glob.glob(str(Path(a.census) / "**" / "*_pages.parquet"), recursive=True)]).drop_duplicates("key")
    x = pt.merge(P, on="key", how="left")
    x["home"] = x.game.astype(str).str[-3:]
    tm = x.groupby("template").agg(pages=("key", "size"), s0=("season", "min"), s1=("season", "max"),
                                   seasons=("season", "nunique"), homes=("home", "nunique")).reset_index()
    tm.sort_values("pages", ascending=False).to_parquet(out / "templates.parquet", index=False)
    print("templates", len(tm), "| with >= 5 pages", int((tm.pages >= 5).sum()), "holding", int(tm.pages[tm.pages >= 5].sum()),
          "pages of", len(pt), flush=True)
    if a.gold and Path(a.gold).exists():
        G = json.load(open(a.gold))["labels"]
        g = {k: v for k, v in G.items() if k in idx}
        import itertools
        res = [(G[p] == G[q], comp[idx[p]] == comp[idx[q]]) for p, q in itertools.combinations(g, 2)]
        found = sum(1 for s, j in res if s and j); wrong = sum(1 for s, j in res if j and not s)
        rep = {"gold_pages": len(g), "same_pairs": sum(1 for s, _ in res if s), "found": found, "wrong": wrong}
        json.dump(rep, open(out / "gold.json", "w")); print("gold", rep, flush=True)


if __name__ == "__main__":
    main()
