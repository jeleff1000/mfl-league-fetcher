"""populate_sim_derived_matchup_columns must use PRE-GAME information only.

team_mu/team_sigma on a week-w row are the sim's strength estimates AFTER week w,
so a game's expected spread/odds come from Yahoo projections when present, else
from each team's latest snapshot in an EARLIER week. kmffl 2026 (Joe 12-15):
week 1 was a 0.00 / 50% pick'em for every game and week 2's "expected" spread was
exactly the two teams' mean score through week 2 (the result leaked in).
"""

import math

import duckdb
import pytest

DB = "lg"
COLUMNS = (
    "db_name, year, week, manager, franchise_id, opponent_franchise_id,"
    " team_points, opponent_points, margin, win, loss, team_mu, team_sigma,"
    " team_projected_points, opponent_projected_points, expected_spread,"
    " expected_odds, win_probability, underdog_wins, favorite_losses,"
    " win_vs_spread, lose_vs_spread"
)
# Post-week strength snapshots, as playoff_odds_import writes them.
MU = {("fa", 1): 110.0, ("fa", 2): 120.0, ("fa", 3): 115.0,
      ("fb", 1): 100.0, ("fb", 2): 90.0, ("fb", 3): 105.0}
POINTS = {1: (110.0, 100.0), 2: (130.0, 80.0), 3: (100.0, 120.0)}
SIGMA = 20.0


def _odds(spread: float, sd: float = math.sqrt(2) * SIGMA) -> float:
    return round(1.0 / (1.0 + math.exp(-1.7 * spread / sd)), 4)


def _rows(db: str, projections: dict[int, tuple[float, float]] | None = None):
    rows = []
    for week, (a_pts, b_pts) in POINTS.items():
        proj = (projections or {}).get(week)
        for fid, opp, pts, opp_pts, mine, theirs in (
            ("fa", "fb", a_pts, b_pts, 0, 1),
            ("fb", "fa", b_pts, a_pts, 1, 0),
        ):
            tp = op = None
            if proj:
                tp, op = proj[mine], proj[theirs]
            rows.append((
                db, 2026, week, fid.upper(), fid, opp, pts, opp_pts, pts - opp_pts,
                int(pts > opp_pts), int(pts < opp_pts), MU[(fid, week)], SIGMA,
                tp, op,
                # stale leaky values from the old same-week formula
                99.0, 0.99, 0.99, 0, 1, 0, 1,
            ))
    return rows


@pytest.fixture
def conn():
    con = duckdb.connect(":memory:")
    con.execute(f"ATTACH ':memory:' AS {DB}")
    con.execute(f"CREATE SCHEMA {DB}.public")
    con.execute(
        f"CREATE TABLE {DB}.public.matchup (db_name VARCHAR, year INT, week INT,"
        " manager VARCHAR, franchise_id VARCHAR, opponent_franchise_id VARCHAR,"
        " team_points DOUBLE, opponent_points DOUBLE, margin DOUBLE, win INT, loss INT,"
        " team_mu DOUBLE, team_sigma DOUBLE, team_projected_points DOUBLE,"
        " opponent_projected_points DOUBLE, expected_spread DOUBLE, expected_odds DOUBLE,"
        " win_probability DOUBLE, underdog_wins INT, favorite_losses INT,"
        " win_vs_spread INT, lose_vs_spread INT)"
    )
    yield con
    con.close()


def _engine(con):
    from multi_league.transformations.matchup.sql_matchup_enrichments import (
        MatchupEnrichmentsMixin,
    )

    class _Stub(MatchupEnrichmentsMixin):
        def __init__(self):
            self._conn = con
            self.db_name = DB
            self.schema = "public"
            self.data_dir = None

        def _qualified_name(self, table_name):
            return f"{DB}.public.{table_name}"

        def _table_exists(self, table_name):
            return True

        def _execute(self, sql, description):
            con.execute(sql)
            return 1

        def _db_filter(self, alias=""):
            return f"{alias + '.' if alias else ''}db_name = '{DB}'"

        def _get_table_columns(self, table_name):
            return {r[0] for r in con.execute(f"DESCRIBE {DB}.public.{table_name}").fetchall()}

        def _ensure_columns(self, table, columns, existing_cols=None):
            return existing_cols

        def _invalidate_column_cache(self, table_name):
            pass

    return _Stub()


def _insert(con, rows):
    con.executemany(
        f"INSERT INTO {DB}.public.matchup ({COLUMNS}) VALUES ({', '.join('?' * 22)})", rows
    )


def _get(con, week, fid="fa", db=DB):
    return con.execute(
        "SELECT expected_spread, expected_odds, win_probability, underdog_wins,"
        " favorite_losses, win_vs_spread, lose_vs_spread"
        f" FROM {DB}.public.matchup WHERE db_name = ? AND week = ? AND franchise_id = ?",
        [db, week, fid],
    ).fetchone()


def test_model_spread_uses_the_previous_week_snapshot_not_the_games_own(conn):
    _insert(conn, _rows(DB))
    _engine(conn).populate_sim_derived_matchup_columns()

    # Week 2: pre-game strength is the week-1 snapshot (110 vs 100), not the
    # post-game week-2 snapshot (120 vs 90) that already contains the result.
    spread, odds, wp, dog, fav, wvs, lvs = _get(conn, 2)
    assert spread == 10.0
    assert odds == _odds(10.0) and wp == odds
    assert (dog, fav) == (0, 0)  # favored and won
    assert (wvs, lvs) == (1, 0)  # won by 50 against a 10-point spread
    assert _get(conn, 2, "fb")[0] == -10.0
    assert _get(conn, 3)[0] == 30.0  # week-2 snapshot: 120 - 90


def test_week_one_without_projections_is_unknown_not_a_pickem(conn):
    _insert(conn, _rows(DB))
    _engine(conn).populate_sim_derived_matchup_columns()

    # Stale 99.0 / 0.99 values are replaced, and no earlier week means NULL, not 0.00 / 50%.
    assert _get(conn, 1) == (None, None, None, None, None, None, None)


def test_projections_set_the_spread_including_week_one(conn):
    _insert(conn, _rows(DB, projections={1: (104.0, 112.0), 2: (118.0, 117.0)}))
    _engine(conn).populate_sim_derived_matchup_columns()

    spread, odds, *_rest, wvs, lvs = _get(conn, 1)
    assert spread == -8.0  # projected 104 vs 112, despite equal priors
    assert odds == _odds(-8.0)  # no earlier snapshot: the row's own sigmas
    assert (wvs, lvs) == (1, 0)  # won by 10 as an 8-point underdog
    assert _get(conn, 1)[3] == 1  # underdog win
    assert _get(conn, 2)[0] == 1.0  # projections beat the model (which says 10.0)
    assert _get(conn, 3)[0] == 30.0  # no projections that week: model fallback


def test_other_leagues_rows_are_untouched(conn):
    _insert(conn, _rows(DB) + _rows("other"))
    _engine(conn).populate_sim_derived_matchup_columns()

    assert _get(conn, 2, db="other")[:3] == (99.0, 0.99, 0.99)
    assert _get(conn, 2)[0] == 10.0
