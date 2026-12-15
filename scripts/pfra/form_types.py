"""FORM TYPES - every page classified by WHAT IT PRINTS, not where (12-14, Joe: "why aren't all these across eras being
grouped to one template already when every column and the layout are literally the same?"). Every grouping so far was
PHYSICAL (v1 word positions, registry v2 placed words + layout embeddings, blank forms' ink): by design it splits a
form's printings and eras. A LOGICAL form type is its typed label set.
  vocabulary  each page's words from BOTH engines (census Tesseract conf >= 75, headings pass score >= 0.8, both
              orientations), letters only, >= 3 letters, kept when the term is FORM vocabulary: on >= MIN_DF pages,
              <= MAX_DF_SHARE of pages, in >= MIN_SEASONS seasons and >= MIN_TEAMS home teams. v1 (12-14) grouped
              typed ROSTERS by team ('KOLB JON STEELERS BLOUNT') - names do not spread across teams and seasons.
  features    TF-IDF over CHARACTER 4-grams of the page's kept terms: 'TIMES THROWN' and 'TIMESTHROWN' (RapidOCR runs
              typed words together on some printings) share their grams
  types       128-dim SVD, k-means (K0 groups, no chaining - v1's connected components chained drive charts and the
              FIS form into one 1,717-page type), groups whose centres nearly coincide (cos >= MERGE) merged; EVERY page
              gets a type and its similarity to the type centre (the confidence); types named by their most
              over-represented terms
Outputs (--out, default derived/form_types/): page_type.parquet (key, season, type, sim), types.parquet (type, pages,
s0, s1, seasons, coherence, top), labels check printed when --labels is given.

    python scripts/pfra_extract/form_types.py [--census <dir> --heads <dir>] [--out <dir>] [--labels <json>]
"""
import argparse
import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

MIN_DF, MAX_DF_SHARE, MIN_SEASONS, MIN_TEAMS = 25, 0.30, 4, 5
K0, MERGE, CONFIDENT = 400, 0.85, 0.5


def terms(through, census=None, heads=None, min_df=MIN_DF, min_seasons=MIN_SEASONS, min_teams=MIN_TEAMS):
    """-> (page x kept term rows, pages) from census.duckdb (local) or the census / headings ARTIFACT parquets"""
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
      p as (select key, any_value(season) season, any_value(right(cast(game as varchar), 3)) team from {pages}
            where season <= {through} group by key),
      d2 as (select d.key, d.t, p.season, p.team from d join p using (key)),
      st as (select t, count(distinct key) n, count(distinct season) ns, count(distinct team) nt from d2 group by t)
      select d2.key, d2.t from d2 join st using (t)
      where st.n >= {min_df} and st.n <= {MAX_DF_SHARE} * (select count(distinct key) from d2)
        and st.ns >= {min_seasons} and st.nt >= {min_teams}
    """
    D = c.execute(q).df()
    P = c.execute(f"select key, any_value(season) season from {pages} where season <= {through} group by key").df()
    c.close()
    return D, P


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--through", type=int, default=1990)
    ap.add_argument("--census", help="census artifact dir (Actions); default: census.duckdb")
    ap.add_argument("--heads", help="headings artifact dir (Actions)")
    ap.add_argument("--out", help="output dir; default derived/form_types")
    ap.add_argument("--min-df", type=int, default=MIN_DF)
    ap.add_argument("--k", type=int, default=K0)
    ap.add_argument("--min-seasons", type=int, default=MIN_SEASONS)
    ap.add_argument("--min-teams", type=int, default=MIN_TEAMS)
    ap.add_argument("--labels", help="form_type_labels.json: print each labelled page's type")
    a = ap.parse_args()
    from sklearn.cluster import MiniBatchKMeans
    from sklearn.decomposition import TruncatedSVD
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.preprocessing import normalize
    if a.out:
        OUT = Path(a.out)
    else:
        import pfra_paths as PFP
        OUT = PFP.DERIVED / "form_types"
    OUT.mkdir(parents=True, exist_ok=True)
    D, P = terms(a.through, a.census, a.heads, a.min_df, a.min_seasons, a.min_teams)
    docs = D.groupby("key").t.apply(lambda s: " ".join(sorted(set(s))))
    keys = docs.index.tolist()
    print("pages with form vocabulary", len(keys), "of", len(P), "| terms", D.t.nunique(), flush=True)
    vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(4, 4), min_df=min(20, max(2, len(keys) // 50)),
                          sublinear_tf=True, dtype=np.float32)
    X = vec.fit_transform(docs.values)
    nc = max(2, min(128, X.shape[1] - 1, len(keys) - 1))
    Z = normalize(TruncatedSVD(n_components=nc, random_state=0).fit_transform(X))
    k = max(2, min(a.k, len(keys) // 5))
    km = MiniBatchKMeans(n_clusters=k, random_state=0, batch_size=4096, n_init=3).fit(Z)
    lab = km.labels_
    C = normalize(km.cluster_centers_)
    parent = list(range(k))

    def root(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]; x = parent[x]
        return x
    S = C @ C.T
    for i in range(k):
        for j in range(i + 1, k):
            if S[i, j] >= MERGE:
                ri, rj = root(i), root(j)
                if ri != rj:
                    parent[rj] = ri
    typ = np.array([root(x) for x in lab])
    pt = pd.DataFrame({"key": keys, "type": typ}).merge(P, on="key", how="left")
    cen = {t: normalize(Z[typ == t].mean(0, keepdims=True))[0] for t in np.unique(typ)}
    pt["sim"] = [float(Z[i] @ cen[t]) for i, t in enumerate(typ)]
    # names: the terms most over-represented in the type (share in the type x lift over all pages)
    TK = D.merge(pt[["key", "type"]], on="key")
    glob = TK.groupby("t").key.nunique() / len(keys)
    rows = []
    for t, g in pt.groupby("type"):
        share = TK[TK.type == t].groupby("t").key.nunique() / len(g)
        score = (share * np.log(share / glob.reindex(share.index))).sort_values(ascending=False)
        top = [x for x in score.index if share[x] >= 0.25][:14]
        rows.append(dict(type=int(t), pages=len(g), s0=g.season.min(), s1=g.season.max(), seasons=g.season.nunique(),
                         coherence=round(float(g.sim.median()), 3), top=" ".join(top)))
    T = pd.DataFrame(rows, columns=["type", "pages", "s0", "s1", "seasons", "coherence", "top"]).sort_values("pages", ascending=False)
    pt.to_parquet(OUT / "page_type.parquet", index=False); T.to_parquet(OUT / "types.parquet", index=False)
    allp = P.merge(pt[["key", "sim"]], on="key", how="left")
    allp["confident"] = allp.sim >= CONFIDENT
    era = pd.cut(allp.season, [0, 1959, 1967, 1977, 1990, 2100], labels=["<1960", "1960-67", "1968-77", "1978-90", "1991+"])
    print("types", len(T), "| pages with a type", int(allp.sim.notna().sum()), "| confident (sim >= %.2f)" % CONFIDENT,
          int(allp.confident.sum()), "of", len(allp))
    print(allp.groupby(era, observed=True).agg(pages=("key", "size"), typed=("sim", lambda s: round(s.notna().mean(), 3)),
                                                confident=("confident", "mean")).round(3).to_string())
    pd.set_option("display.width", 250)
    print(T.head(40).to_string(max_colwidth=110, index=False))
    if a.labels and Path(a.labels).exists():
        L = json.load(open(a.labels))["labels"]
        for k_, v in L.items():
            r = pt[pt.key == k_]
            t = int(r.type.iloc[0]) if len(r) else None
            print("label", k_, v["type"], "-> type", t, "sim", round(float(r.sim.iloc[0]), 2) if len(r) else None,
                  "|", T[T.type == t].top.iloc[0][:80] if t is not None and (T.type == t).any() else "")


if __name__ == "__main__":
    main()
