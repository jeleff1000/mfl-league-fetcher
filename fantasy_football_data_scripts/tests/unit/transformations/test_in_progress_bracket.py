"""A Yahoo bracket that is still being played is labeled from the games played so far.

Yahoo keeps no provider playoff flags and the championship tracer walks back
from the final, so before this every in-progress playoff game was swept into
consolation (league_of_extraordinary_gents 2026 wk15: seeds 2-7 quarterfinals
all is_consolation=1).
"""
import tempfile

import duckdb
import pandas as pd

from multi_league.transformations.matchup.modules.playoff_bracket.bracket_tracer import (
    trace_championship_bracket_sql,
    trace_in_progress_bracket_sql,
)
from multi_league.transformations.matchup.modules.playoff_helpers import season_division_evidence

COLUMNS = (
    "db_name VARCHAR, year INTEGER, week INTEGER, franchise_id VARCHAR, opponent_franchise_id VARCHAR, "
    "opponent VARCHAR, team_key VARCHAR, winner_team_key VARCHAR, team_points DOUBLE, opponent_points DOUBLE, "
    "win INTEGER, loss INTEGER, is_playoffs INTEGER, is_consolation INTEGER, champion INTEGER, "
    "is_championship BOOLEAN, final_playoff_seed INTEGER, playoff_round VARCHAR, placement_rank INTEGER, "
    "is_bye_week BOOLEAN"
)


COLNAMES = ", ".join(part.strip().split(" ")[0] for part in COLUMNS.split(","))


def _table(conn, name="matchup"):
    conn.execute(f"CREATE TABLE {name} ({COLUMNS})")


def _regular_season(conn, teams, year=2026, week=14, table="matchup", stored_seeds=None):
    """One regular-season week whose points order the seeds (first team = 1 seed)."""
    for idx, team in enumerate(teams, start=1):
        seed = (stored_seeds or {}).get(team, idx)
        conn.execute(
            f"INSERT INTO {table} ({COLNAMES}) VALUES ('lg', ?, ?, ?, 'reg', 'reg', ?, NULL, ?, 0, 1, 0, 0, 0, NULL, FALSE, ?, NULL, NULL, FALSE)",
            [year, week, team, f"t.{team}", 300 - idx, seed],
        )


def _game(conn, week, a, b, a_pts, b_pts, year=2026, table="matchup"):
    winner = a if a_pts > b_pts else b
    for team, opp, pts, opp_pts in ((a, b, a_pts, b_pts), (b, a, b_pts, a_pts)):
        conn.execute(
            f"INSERT INTO {table} ({COLNAMES}) VALUES ('lg', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, NULL, FALSE, NULL, NULL, NULL, FALSE)",
            [year, week, team, opp, opp, f"t.{team}", f"t.{winner}", pts, opp_pts,
             int(pts > opp_pts), int(pts < opp_pts)],
        )


def _sit_out(conn, week, team, year=2026, table="matchup"):
    conn.execute(
        f"INSERT INTO {table} ({COLNAMES}) VALUES ('lg', ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0, NULL, FALSE, NULL, NULL, NULL, TRUE)",
        [year, week, team],
    )


def _labels(conn, week, table="matchup"):
    return conn.execute(
        f"SELECT franchise_id, is_playoffs, is_consolation, playoff_round, champion FROM {table} "
        f"WHERE year = 2026 AND week = {week} ORDER BY franchise_id"
    ).fetchall()


SEVEN = {"playoff_teams": 7, "bye_teams": 1, "playoff_start_week": 15, "end_week": 17, "num_teams": 10}


def test_round_one_of_a_seven_team_bracket_is_playoffs_and_the_bye_row_stays_unflagged():
    conn = duckdb.connect()
    _table(conn)
    teams = [f"S{i}" for i in range(1, 11)]
    _regular_season(conn, teams)
    _game(conn, 15, "S2", "S7", 110, 90)
    _game(conn, 15, "S3", "S6", 88, 100)
    _game(conn, 15, "S4", "S5", 105, 99)
    for team in ("S1", "S8", "S9", "S10"):
        _sit_out(conn, 15, team)

    result = trace_in_progress_bracket_sql(conn, 2026, SEVEN)

    rows = {r[0]: r[1:] for r in _labels(conn, 15)}
    for team in ("S2", "S3", "S4", "S5", "S6", "S7"):
        assert rows[team] == (1, 0, "quarterfinal", None)
    for team in ("S1", "S8", "S9", "S10"):
        assert rows[team][0] == 0 and rows[team][2] is None
    assert result["alive"] == ["S1", "S2", "S4", "S6"]


def test_later_rounds_follow_the_winners_and_leave_placement_games_out():
    """8-team bracket whose losers keep playing (5th-place games) in the semifinal week."""
    conn = duckdb.connect()
    _table(conn)
    teams = [f"S{i}" for i in range(1, 9)]
    _regular_season(conn, teams, week=13)
    _game(conn, 14, "S1", "S8", 120, 80)
    _game(conn, 14, "S2", "S7", 90, 100)
    _game(conn, 14, "S3", "S6", 110, 70)
    _game(conn, 14, "S4", "S5", 95, 99)
    _game(conn, 15, "S1", "S5", 101, 99)
    _game(conn, 15, "S3", "S7", 85, 90)
    _game(conn, 15, "S8", "S2", 60, 70)  # placement game between round-1 losers
    _game(conn, 15, "S6", "S4", 77, 66)  # placement game between round-1 losers

    trace_in_progress_bracket_sql(
        conn, 2026, {"playoff_teams": 8, "bye_teams": 0, "playoff_start_week": 14, "end_week": 16, "num_teams": 8},
    )

    rows = {r[0]: r[1:4] for r in _labels(conn, 15)}
    for team in ("S1", "S5", "S3", "S7"):
        assert rows[team] == (1, 0, "semifinal")
    for team in ("S2", "S4", "S6", "S8"):
        assert rows[team] == (0, 0, None)


def test_the_stored_provider_seed_decides_when_our_tiebreak_draws_the_line_elsewhere():
    """Gents 2026: our tiebreak put S8 7th, Yahoo seeded S7 there and S7 played the 2 seed."""
    conn = duckdb.connect()
    _table(conn)
    teams = [f"S{i}" for i in range(1, 11)]
    stored = {"S7": 8, "S8": 7}  # computed order says S7=7, S8=8; Yahoo swapped them
    _regular_season(conn, teams, stored_seeds=stored)
    _game(conn, 15, "S2", "S8", 110, 90)
    _game(conn, 15, "S3", "S6", 88, 100)
    _game(conn, 15, "S4", "S5", 105, 99)

    trace_in_progress_bracket_sql(conn, 2026, SEVEN)

    rows = {r[0]: r[1] for r in _labels(conn, 15)}
    assert {t for t, po in rows.items() if po == 1} == {"S2", "S3", "S4", "S5", "S6", "S8"}


def test_nothing_is_written_when_round_one_matches_no_seeded_field():
    conn = duckdb.connect()
    _table(conn)
    _regular_season(conn, [f"S{i}" for i in range(1, 11)])
    _game(conn, 15, "S2", "S9", 110, 90)  # a 9 seed in a 7-team bracket
    _game(conn, 15, "S3", "S6", 88, 100)
    _game(conn, 15, "S4", "S5", 105, 99)
    conn.execute("UPDATE matchup SET is_consolation = 1 WHERE week = 15")

    assert trace_in_progress_bracket_sql(conn, 2026, SEVEN) == {}
    assert {r[1] for r in _labels(conn, 15)} == {0}
    assert {r[2] for r in _labels(conn, 15)} == {1}  # untouched


def test_a_two_week_round_half_played_eliminates_no_one():
    conn = duckdb.connect()
    _table(conn)
    _regular_season(conn, ["A", "B", "C", "D"], week=13)
    _game(conn, 14, "A", "D", 100, 140)
    _game(conn, 14, "B", "C", 100, 90)

    result = trace_in_progress_bracket_sql(
        conn, 2026,
        {"playoff_teams": 4, "bye_teams": 0, "playoff_start_week": 14, "end_week": 17, "num_teams": 4,
         "playoff_round_type": 1},
    )

    assert result["alive"] == ["A", "B", "C", "D"]
    assert {r[1] for r in _labels(conn, 14)} == {1}


def test_nullable_boolean_playoff_flags_do_not_abort_division_evidence():
    season = pd.DataFrame({
        "week": [1, 1, 15, 15], "franchise_id": ["a", "b", "a", "b"],
        "team_points": [1.0, 2.0, 3.0, 4.0], "opponent_points": [2.0, 1.0, 4.0, 3.0],
        "division_id": [1, 2, 1, 2],
        "is_playoffs": pd.array([False, None, True, True], dtype="boolean"),
    })
    season_division_evidence(season)  # raised TypeError: Invalid value '0' for dtype 'boolean'


# -- routing through the enrichment step -------------------------------------------


def _enricher(conn):
    from multi_league.transformations.sql_enrichments import SQLEnrichments

    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    conn.execute(
        "CREATE TABLE public.league_settings AS SELECT 'lg' AS db_name, 2026 AS year, 'yahoo' AS platform, "
        "8 AS playoff_teams, 0 AS bye_teams, 14 AS playoff_start_week, 16 AS end_week, 8 AS num_teams"
    )
    conn.execute("CREATE TABLE public.league_rules AS SELECT 'lg' AS db_name, 'consolation_bracket' AS sacko_mode")
    return SQLEnrichments(db_name="lg", data_dir=tempfile.mkdtemp(), quick=True, conn=conn)


def _eight_team_through(conn, last_week):
    table = "public.matchup"
    _table(conn, table)
    _regular_season(conn, [f"S{i}" for i in range(1, 9)], week=13, table=table)
    games = {
        14: [("S1", "S8", 120, 80), ("S2", "S7", 90, 100), ("S3", "S6", 110, 70), ("S4", "S5", 95, 99)],
        15: [("S1", "S5", 101, 99), ("S3", "S7", 85, 90), ("S8", "S2", 60, 70), ("S6", "S4", 77, 66)],
        16: [("S1", "S7", 111, 100), ("S5", "S3", 90, 80), ("S2", "S6", 1, 2), ("S8", "S4", 3, 4)],
    }
    for week in range(14, last_week + 1):
        for a, b, ap, bp in games[week]:
            _game(conn, week, a, b, ap, bp, table=table)
    for column, dtype in (("postseason", "INTEGER"), ("sacko", "INTEGER"), ("consolation_round", "VARCHAR")):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {dtype}")


def test_yahoo_in_progress_labels_are_retraced_each_week_as_rounds_are_played():
    conn = duckdb.connect()
    conn.execute("CREATE SCHEMA public")
    _eight_team_through(conn, 14)
    enricher = _enricher(conn)
    enricher.shape_playoff_bracket_local()
    assert {r[0] for r in _labels(conn, 14, "public.matchup") if r[1] == 1} == {f"S{i}" for i in range(1, 9)}

    # Next week's refresh: the labels above are hydrated back; the new week is traced too.
    for a, b, ap, bp in [("S1", "S5", 101, 99), ("S3", "S7", 85, 90), ("S8", "S2", 60, 70), ("S6", "S4", 77, 66)]:
        _game(conn, 15, a, b, ap, bp, table="public.matchup")
    enricher.shape_playoff_bracket_local()
    assert {r[0] for r in _labels(conn, 15, "public.matchup") if r[1] == 1} == {"S1", "S5", "S3", "S7"}


def test_a_finished_yahoo_season_still_goes_to_the_championship_tracer():
    """Our own in-progress labels must not route the finished season to the provider-tier path."""
    labeled = duckdb.connect()
    labeled.execute("CREATE SCHEMA public")
    _eight_team_through(labeled, 15)
    enricher = _enricher(labeled)
    enricher.shape_playoff_bracket_local()  # in-progress labels from last week
    assert labeled.execute("SELECT COUNT(*) FROM public.matchup WHERE is_playoffs = 1").fetchone()[0] > 0
    for a, b, ap, bp in [("S1", "S7", 111, 100), ("S5", "S3", 90, 80), ("S2", "S6", 1, 2), ("S8", "S4", 3, 4)]:
        _game(labeled, 16, a, b, ap, bp, table="public.matchup")
    enricher.shape_playoff_bracket_local()

    fresh = duckdb.connect()
    fresh.execute("CREATE SCHEMA public")
    _eight_team_through(fresh, 16)
    _enricher(fresh).shape_playoff_bracket_local()

    query = ("SELECT year, week, franchise_id, is_playoffs, champion, is_championship, playoff_round "
             "FROM public.matchup WHERE week >= 14 ORDER BY week, franchise_id")
    assert labeled.execute(query).fetchall() == fresh.execute(query).fetchall()
    assert labeled.execute("SELECT franchise_id FROM public.matchup WHERE champion = 1 LIMIT 1").fetchone() == ("S1",)


def test_completed_season_tracer_is_unchanged_by_the_live_pass():
    conn = duckdb.connect()
    _table(conn)
    _regular_season(conn, [f"S{i}" for i in range(1, 9)], week=13)
    for week, games in {
        14: [("S1", "S8", 120, 80), ("S2", "S7", 90, 100), ("S3", "S6", 110, 70), ("S4", "S5", 95, 99)],
        15: [("S1", "S5", 101, 99), ("S3", "S7", 85, 90)],
        16: [("S1", "S7", 111, 100)],
    }.items():
        for a, b, ap, bp in games:
            _game(conn, week, a, b, ap, bp)
    result = trace_championship_bracket_sql(
        conn, 2026, {"playoff_teams": 8, "bye_teams": 0, "playoff_start_week": 14, "end_week": 16, "num_teams": 8},
        table="matchup",
    )
    assert result["champion"] == "S1"


def test_live_sleeper_bracket_is_named_forward_and_stale_title_flags_are_cleared():
    """studio 2026 wk15: the quarterfinals carried playoff_round 'championship' + is_championship."""
    from multi_league.transformations.sql_enrichments import SQLEnrichments

    conn = duckdb.connect()
    conn.execute("CREATE SCHEMA public")
    table = "public.matchup"
    _table(conn, table)
    _regular_season(conn, [f"S{i}" for i in range(1, 9)], table=table)
    _game(conn, 15, "S3", "S6", 110, 90, table=table)
    _game(conn, 15, "S4", "S5", 95, 99, table=table)
    for team in ("S1", "S2", "S7", "S8"):
        _sit_out(conn, 15, team, table=table)
    for column, dtype in (("postseason", "INTEGER"), ("sacko", "INTEGER"), ("consolation_round", "VARCHAR")):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {dtype}")
    # Provider tiers plus what the old labeler left behind.
    conn.execute(f"UPDATE {table} SET is_playoffs = 1, is_consolation = 0, playoff_round = 'championship', is_championship = TRUE "
                 "WHERE week = 15 AND opponent IS NOT NULL")
    conn.execute(
        "CREATE TABLE public.league_settings AS SELECT 'lg' AS db_name, 2026 AS year, 'sleeper' AS platform, "
        "6 AS playoff_teams, 2 AS bye_teams, 15 AS playoff_start_week, 17 AS end_week, 8 AS num_teams"
    )
    conn.execute("CREATE TABLE public.league_rules AS SELECT 'lg' AS db_name, 'consolation_bracket' AS sacko_mode")

    SQLEnrichments(db_name="lg", data_dir=tempfile.mkdtemp(), quick=True, conn=conn).shape_playoff_bracket_local()

    rows = conn.execute(
        f"SELECT franchise_id, is_playoffs, playoff_round, is_championship, champion FROM {table} "
        "WHERE week = 15 ORDER BY franchise_id"
    ).fetchall()
    played = {r[0]: r[1:] for r in rows if r[0] in ("S3", "S4", "S5", "S6")}
    assert set(played.values()) == {(1, "quarterfinal", False, None)}
    assert all(r[3] is False or r[3] is None for r in rows)
