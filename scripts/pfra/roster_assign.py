"""Roster-closed identity for any PFRA form whose name cells are scored against a team-game roster.

Input: a long score table, one row per (name row, roster player), with columns
    occ16, page, side, sec, row, boxscore_id, nfl_team, NFL_player_id, player, ll, form
(ll = log-likelihood of the crop under the player's best written form; produced by the form's name reader).

Rules (identity only - the supertable's stat VALUES are never used, so the witness stays independent):
  1. side -> team: the page's two panels take the assignment of the game's two teams that maximises the summed best ll.
  2. one section = one assignment problem: a player appears at most once in a section, so rows are matched to
     players jointly (Hungarian). A row's margin = best total minus the best total with that row's player forbidden
     for that row. A close runner-up that is clearly another row's name no longer blocks a row.
  3. position prior: log P(roster position | section), estimated from the data itself (first-pass confident
     assignments, Dirichlet-smoothed). Roster positions are identity facts, not stat values.
  4. page consistency (reported, used by callers): rows matched to the same player in other sections of the page.
  5. section MEMBERSHIP (members()): the players with supertable ACTIVITY in the section for that team-game (first
     key stat > 0, baseline_id.KEYS) - presence only, never a value. Non-members pay w_member in the assignment: a
     3-row rushing table is matched among the ~4 players who rushed, not the 45-man roster.

    import roster_assign as RA
    out = RA.assign(scores, RA.positions(scores.NFL_player_id.unique()))
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment

KEY = ['occ16', 'page', 'side', 'sec', 'row']
NEG = -1e6


def positions(nids) -> dict:
    """NFL_player_id -> set of broad roster positions (v26 `position`, comma lists split; modal over the player's rows)."""
    import duckdb
    import extract as E
    ids = [str(x) for x in nids]
    con = duckdb.connect()
    con.register('ids', pd.DataFrame({'NFL_player_id': ids}))
    d = con.execute(f"""select NFL_player_id, position, count(*) n from '{E.v26_path()}' join ids using (NFL_player_id)
                        where position is not null group by all""").df()
    d = d.sort_values('n', ascending=False).drop_duplicates('NFL_player_id')
    return {r.NFL_player_id: set(str(r.position).split(',')) for r in d.itertuples()}


def members(boxscore_ids) -> dict:
    """(boxscore_id, nfl_team, section) -> set(NFL_player_id) with activity in that section (first key > 0)."""
    import duckdb
    import extract as E
    import pfra_paths as PFP
    from baseline_id import KEYS
    con = duckdb.connect()
    g = con.execute(f"""select distinct boxscore_id, team_code as nfl_team, year::int as year, week, season_type
                        from '{PFP.GAMES_STR}'""").df()
    g = g[g.boxscore_id.isin(set(boxscore_ids))]
    con.register('k', g)
    out = {}
    for sec, keys in KEYS.items():
        d = con.execute(f"""select k.boxscore_id, t.nfl_team, t.NFL_player_id from k join '{E.v26_path()}' t
                            on t.year = k.year and t.week = k.week and t.season_type = k.season_type and t.nfl_team = k.nfl_team
                            where try_cast(t.{keys[0]} as double) > 0""").df()
        for (b, tm), h in d.groupby(['boxscore_id', 'nfl_team']):
            out[(b, tm, sec)] = set(h.NFL_player_id)
    return out


def _side_teams(g: pd.DataFrame) -> dict:
    teams = sorted(g.nfl_team.unique())
    if len(teams) != 2:
        return {}
    best = g.groupby(KEY + ['nfl_team']).ll.max().reset_index()
    tot = {}
    for a, b in ((teams[0], teams[1]), (teams[1], teams[0])):
        tot[(a, b)] = best[((best.side == 'V') & (best.nfl_team == a)) | ((best.side == 'H') & (best.nfl_team == b))].ll.sum()
    (va, ha) = max(tot, key=tot.get)
    return {'V': va, 'H': ha}


def _solve(S: np.ndarray):
    r, c = linear_sum_assignment(-S)
    return dict(zip(r, c)), float(S[r, c].sum())


def _section(rows: list, players: list, S: np.ndarray) -> list:
    """S: rows x players (ll + prior). Returns per row (player index, margin)."""
    n, p = S.shape
    if p < n:   # more written rows than roster players: pad with impossible columns
        S = np.hstack([S, np.full((n, n - p), NEG)])
    asg, tot = _solve(S)
    out = []
    for i in range(n):
        j = asg[i]
        if j >= p:
            out.append((None, 0.0)); continue
        S2 = S.copy(); S2[i, j] = NEG
        _, t2 = _solve(S2)
        out.append((j, tot - t2))
    return out


def prior_table(first: pd.DataFrame, pos: dict, alpha: float = 1.0) -> dict:
    """first: confident first-pass matches (sec, NFL_player_id) -> {sec: {position: log P}}."""
    allpos = sorted({q for s in pos.values() for q in s})
    tab = {}
    for sec, g in first.groupby('sec'):
        cnt = {q: alpha for q in allpos}
        for nid in g.NFL_player_id:
            for q in pos.get(nid, ()):
                cnt[q] += 1.0 / len(pos[nid])
        z = sum(cnt.values())
        tab[sec] = {q: float(np.log(v / z)) for q, v in cnt.items()}
    return tab


def assign(scores: pd.DataFrame, pos: dict, prior: dict | None = None, w_prior: float = 1.0,
           members: dict | None = None, w_member: float = 30.0) -> pd.DataFrame:
    """-> one row per name row: KEY + boxscore_id, nfl_team, NFL_player_id, roster_name, written_form, ll, margin,
    pos_logp, page_sections (other sections of the page where the same player was assigned)."""
    res = []
    for (o, p), g in scores.groupby(['occ16', 'page'], sort=False):
        st = _side_teams(g)
        if not st:
            continue
        g = g[g.nfl_team == g.side.map(st)]
        for (side, sec), h in g.groupby(['side', 'sec'], sort=False):
            M = h.pivot_table(index='row', columns='NFL_player_id', values='ll', aggfunc='max')
            rows, players = list(M.index), list(M.columns)
            S = M.fillna(NEG).to_numpy()
            lp = np.zeros(len(players))
            if prior is not None and sec in prior:
                tab = prior[sec]; floor = min(tab.values())
                lp = np.array([max((tab.get(q, floor) for q in pos.get(nid, ())), default=floor) for nid in players])
            mb = np.zeros(len(players))
            if members is not None:
                mset = members.get((h.boxscore_id.iat[0], st[side], sec))
                if mset:
                    mb = np.array([0.0 if nid in mset else -w_member for nid in players])
            out = _section(rows, players, S + w_prior * lp[None, :] + mb[None, :])
            meta = h.drop_duplicates('NFL_player_id').set_index('NFL_player_id')
            fbest = h.sort_values('ll').drop_duplicates(['row', 'NFL_player_id'], keep='last').set_index(['row', 'NFL_player_id'])
            for r, (j, mg) in zip(rows, out):
                d = dict(occ16=o, page=p, side=side, sec=sec, row=r, boxscore_id=h.boxscore_id.iat[0], nfl_team=st[side])
                if j is not None:
                    nid = players[j]
                    d.update(NFL_player_id=nid, roster_name=meta.at[nid, 'player'], written_form=fbest.at[(r, nid), 'form'],
                             ll=float(S[rows.index(r), j]), margin=float(mg), pos_logp=float(lp[j]))
                res.append(d)
    out = pd.DataFrame(res)
    if len(out):
        k = out.dropna(subset=['NFL_player_id'])
        n_sec = k.groupby(['occ16', 'page', 'side', 'NFL_player_id']).sec.transform('nunique')
        out.loc[k.index, 'page_sections'] = n_sec - 1
    return out
