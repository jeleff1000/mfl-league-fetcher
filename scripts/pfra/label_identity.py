"""Identity for the FIS label reading's rows, computed ON THE FLEET from each page's FULL roster name scores (12-19,
Joe: bulk work belongs on Actions; the local landing only joins). fleet copy: scripts/pfra/label_identity.py (verbatim).

Two routes, raw margins written per row - the THRESHOLDS are applied at landing (a recalibration needs no re-read):
  vote        per name model: the side -> team assignment with the largest summed best score, then per row the best
              player and its margin over the best DIFFERENT player (the names_from_scores.match rule); the row's vote =
              both models name the same player, margin = the weaker model's
  membership  roster_assign.assign on model s0: one player per row within a section, players WITHOUT activity in that
              section in the team-game (the bundle's membership sets: presence only, never a value) penalised w_member

Calibrated 12-19 on the rank-aligned vision name labels (612 label rows, 39 pages, tolerant surname yardstick), with
the worker's top-3 scores (here: full scores - margins can only be equal or more honest): membership margin >= 15 ->
75% of rows at 100%; the vote at >= 21.8 -> 27% at 99.4%.
"""
from __future__ import annotations

import pandas as pd

K = ["occ16", "page", "side", "sec", "row"]
MEMBER_W = 30.0


def vote_match(sc: pd.DataFrame) -> pd.DataFrame:
    """one model's scores (K + nfl_team, NFL_player_id, player, ll, ...) -> per row: NFL_player_id, player, margin"""
    sc = sc.copy(); sc["row"] = sc.row.astype(str); sc["page"] = sc.page.astype(int)
    best = sc.groupby(K + ["nfl_team"]).ll.max().reset_index()
    tot = best.groupby(["occ16", "page", "side", "nfl_team"]).ll.sum().reset_index()
    pick = []
    for (o, p), g in tot.groupby(["occ16", "page"]):
        teams = sorted(g.nfl_team.unique())
        if len(teams) != 2:
            continue
        s = {(r.side, r.nfl_team): r.ll for r in g.itertuples()}
        # a (side, team) pair with no scores is impossible, not 0 (0 beat every real, negative, sum - 12-19 test)
        a = s.get(("V", teams[0]), -1e9) + s.get(("H", teams[1]), -1e9)
        b = s.get(("V", teams[1]), -1e9) + s.get(("H", teams[0]), -1e9)
        va, ha = (teams[0], teams[1]) if a >= b else (teams[1], teams[0])
        pick += [(o, p, "V", va), (o, p, "H", ha)]
    if not pick:
        return pd.DataFrame(columns=K + ["nfl_team", "NFL_player_id", "player", "margin"])
    pk = pd.DataFrame(pick, columns=["occ16", "page", "side", "nfl_team"])
    s = sc.merge(pk, on=["occ16", "page", "side", "nfl_team"]).sort_values("ll", ascending=False)
    first = s.drop_duplicates(K)
    second = s.merge(first[K + ["NFL_player_id"]], on=K, suffixes=("", "_b"))
    second = second[second.NFL_player_id != second.NFL_player_id_b].drop_duplicates(K)[K + ["ll"]].rename(columns={"ll": "ll2"})
    out = first.merge(second, on=K, how="left")
    out["margin"] = out.ll - out.ll2.fillna(out.ll - 99)
    return out[K + ["nfl_team", "NFL_player_id", "player", "margin"]]


def page_identity(scores: dict, members: dict | None) -> pd.DataFrame:
    """scores: {tag: one page's FULL score table}; members: {(nfl_team, sec): set(NFL_player_id)} or None
    -> per row: K + nfl_team, vote_nid, vote_player, vote_margin (both models agree; else NaN), mem_nid, mem_player,
    mem_margin"""
    tags = sorted(scores)
    if not tags or not all(len(scores[t]) for t in tags):
        return pd.DataFrame()
    v = [vote_match(scores[t]) for t in tags]
    out = v[0].rename(columns={"NFL_player_id": "vote_nid", "player": "vote_player", "margin": "vote_margin"})
    for vb in v[1:]:
        out = out.merge(vb[K + ["NFL_player_id", "margin"]], on=K, how="left")
        same = out.vote_nid == out.NFL_player_id
        out["vote_margin"] = out[["vote_margin", "margin"]].min(axis=1).where(same)
        out = out.drop(columns=["NFL_player_id", "margin"])
    if members is not None:
        import roster_assign as RA
        s0 = scores["s0synth" if "s0synth" in scores else tags[0]].copy()
        s0["row"] = s0.row.astype(str); s0["page"] = s0.page.astype(int)
        bid = s0.boxscore_id.iloc[0]
        mem = {(bid, t, sec): set(ids) for (t, sec), ids in members.items()}
        a = RA.assign(s0, {}, members=mem, w_member=MEMBER_W)
        if len(a):
            a["row"] = a.row.astype(str)
            a = a.dropna(subset=["NFL_player_id"])[K + ["nfl_team", "NFL_player_id", "roster_name", "margin"]].rename(
                columns={"nfl_team": "mem_team", "NFL_player_id": "mem_nid", "roster_name": "mem_player",
                         "margin": "mem_margin"})
            out = out.merge(a, on=K, how="outer")
    for c in ("mem_team", "mem_nid", "mem_player", "mem_margin"):
        if c not in out:
            out[c] = None
    return out
