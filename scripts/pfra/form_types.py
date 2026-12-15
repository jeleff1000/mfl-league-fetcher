"""FORM TYPES - every page classified by WHAT IT PRINTS, not where (12-14, Joe: "why aren't all these across eras being
grouped to one template already when every column and the layout are literally the same?"). Every grouping so far was
PHYSICAL (v1 word positions, registry v2 placed words + layout embeddings, blank forms' ink): by design it splits a
form's printings and eras. A LOGICAL form type is its typed label set - the 1976 and 1987 FINAL INDIVIDUAL STATISTICS
sheets print the same section and column labels in different places. So:
  terms     each page's printed vocabulary from BOTH engines (census Tesseract words conf >= 75, headings-pass words
            score >= 0.8, both orientations), letters only, >= 3 letters; a term counts only when >= MIN_DF pages print
            it (handwriting / OCR junk and most names drop out) and <= MAX_DF_SHARE of pages (stop words)
  vectors   TF-IDF over those terms, position- and era-free
  types     mutual k-nearest-neighbour graph (cosine >= SIM), connected components = form types, named by their
            defining terms; every page gets its type and its similarity to the type's centre
Outputs (derived/form_types/): page_type.parquet (key, season, type, sim), types.parquet (type, pages, seasons, top
terms), coverage by era printed. Reads census.duckdb read-only (between turns or after the census step).

    python scripts/pfra_extract/form_types.py [--through 1990]
"""
import argparse
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

MIN_DF, MAX_DF_SHARE, K, SIM = 25, 0.30, 12, 0.55


def terms(through, census=None, heads=None, min_df=MIN_DF):
    """the pages' printed vocabulary: from census.duckdb (local) or the census / headings ARTIFACT parquets (Actions:
    --census <dir> --heads <dir>, read in place by DuckDB)"""
    if census:
        c = duckdb.connect()
        words = f"read_parquet('{Path(census).as_posix()}/**/*_words.parquet', union_by_name = true)"
        pages = f"read_parquet('{Path(census).as_posix()}/**/*_pages.parquet', union_by_name = true)"
        hd = f"read_parquet('{Path(heads).as_posix()}/**/*_heads.parquet', union_by_name = true)" if heads else None
    else:
        import pfra_paths as PFP
        c = duckdb.connect(str(PFP.DERIVED / "census.duckdb"), read_only=True)
        words, pages, hd = "census_words", "census_pages", "census_heads"
    hsel = f"union all select key, upper(regexp_replace(text, '[^A-Za-z]', '', 'g')) t from {hd} where score >= 0.8" if hd else ""
    q = f"""
      with w as (
        select key, upper(regexp_replace(text, '[^A-Za-z]', '', 'g')) t from {words} where conf >= 75
        {hsel}
      ), d as (select distinct key, t from w where length(t) >= 3),
      p as (select distinct key, season from {pages} where season <= {through}),
      d2 as (select d.key, d.t from d join p using (key)),
      df as (select t, count(*) n from d2 group by t)
      select d2.key, d2.t from d2 join df using (t)
      where df.n >= {min_df} and df.n <= {MAX_DF_SHARE} * (select count(distinct key) from d2)
    """
    D = c.execute(q).df()
    P = c.execute(f"select distinct key, season from {pages} where season <= {through}").df().drop_duplicates("key")
    c.close()
    return D, P


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--through", type=int, default=1990)
    ap.add_argument("--census", help="census artifact dir (Actions); default: census.duckdb")
    ap.add_argument("--heads", help="headings artifact dir (Actions)")
    ap.add_argument("--out", help="output dir; default derived/form_types")
    ap.add_argument("--min-df", type=int, default=MIN_DF)
    a = ap.parse_args()
    from scipy import sparse
    if a.out:
        OUT = Path(a.out)
    else:
        import pfra_paths as PFP
        OUT = PFP.DERIVED / "form_types"
    OUT.mkdir(parents=True, exist_ok=True)
    D, P = terms(a.through, a.census, a.heads, a.min_df)
    keys = sorted(D.key.unique()); ki = {k: i for i, k in enumerate(keys)}
    vocab = sorted(D.t.unique()); ti = {t: i for i, t in enumerate(vocab)}
    X = sparse.csr_matrix((np.ones(len(D), np.float32), (D.key.map(ki).values, D.t.map(ti).values)), shape=(len(keys), len(vocab)))
    df = np.asarray((X > 0).sum(0)).ravel()
    X = X.multiply(np.log(len(keys) / df).astype(np.float32)).tocsr()
    nrm = np.sqrt(np.asarray(X.multiply(X).sum(1)).ravel()) + 1e-9
    X = sparse.diags(1 / nrm) @ X
    print("pages with printed vocabulary", len(keys), "of", len(P), "| terms", len(vocab), flush=True)
    # mutual kNN (blocks of 500 rows: memory)
    kk = max(1, min(K, len(keys) - 2))
    nn = np.zeros((len(keys), kk), np.int32); ns = np.zeros((len(keys), kk), np.float32)
    XT = X.T.tocsc()
    for s in range(0, len(keys), 500):
        S = (X[s:s + 500] @ XT).toarray()
        for i in range(S.shape[0]):
            S[i, s + i] = -1
        idx = np.argpartition(-S, kk, axis=1)[:, :kk]
        nn[s:s + 500] = idx; ns[s:s + 500] = np.take_along_axis(S, idx, 1)
    edges = set()
    nbr = [set(r) for r in nn]
    for i in range(len(keys)):
        for j, sv in zip(nn[i], ns[i]):
            if sv >= SIM and i in nbr[j]:
                edges.add((min(i, j), max(i, j)))
    parent = list(range(len(keys)))

    def root(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]; x = parent[x]
        return x
    for i, j in edges:
        ri, rj = root(i), root(j)
        if ri != rj:
            parent[rj] = ri
    comp = np.array([root(i) for i in range(len(keys))])
    pt = pd.DataFrame({"key": keys, "type": comp}).merge(P, on="key", how="left")
    size = pt.groupby("type").key.transform("size")
    pt.loc[size < 5, "type"] = -1                       # singletons / tiny groups: no type yet
    rows = []
    for t, g in pt[pt.type >= 0].groupby("type"):
        idx = [ki[k] for k in g.key]
        cen = np.asarray(X[idx].mean(0)).ravel()
        top = [vocab[i] for i in np.argsort(-cen)[:12]]
        sims = np.asarray(X[idx] @ (cen / (np.linalg.norm(cen) + 1e-9))).ravel()
        pt.loc[g.index, "sim"] = sims
        rows.append(dict(type=int(t), pages=len(g), s0=g.season.min(), s1=g.season.max(), seasons=g.season.nunique(),
                         top=" ".join(top)))
    T = pd.DataFrame(rows, columns=["type", "pages", "s0", "s1", "seasons", "top"]).sort_values("pages", ascending=False)
    pt.to_parquet(OUT / "page_type.parquet", index=False); T.to_parquet(OUT / "types.parquet", index=False)
    allp = P.assign(typed=P.key.isin(pt[pt.type >= 0].key))
    era = pd.cut(allp.season, [0, 1959, 1967, 1977, 1990], labels=["<1960", "1960-67", "1968-77", "1978-90"])
    print("types (>= 5 pages)", len(T), "| pages typed", int(allp.typed.sum()), "of", len(allp))
    print(allp.groupby(era, observed=True).typed.agg(["size", "mean"]).round(3).to_string())
    print(T.head(40).to_string(max_colwidth=90))


if __name__ == "__main__":
    main()
