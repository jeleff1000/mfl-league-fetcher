"""Sacko = worst placement_rank (consolation_bracket) or worst final_playoff_seed
(regular_season_last); placement_rank comes from the platform's own final
standings (provider_final_rank) when the platform publishes them."""

from __future__ import annotations

import duckdb
import pytest

from multi_league.transformations.matchup.modules.playoff_bracket.consolation_tracer_sql import trace_consolation_sql
from multi_league.transformations.matchup.modules.playoff_bracket.sacko_rule import (
    apply_sacko_rule,
    normalize_sacko_mode,
)

YEAR = 2023


def _table(conn, provider_column: bool = True) -> None:
    conn.execute(
        f"""
        CREATE TABLE matchup (
            year INTEGER, week INTEGER, franchise_id VARCHAR, opponent VARCHAR, opponent_franchise_id VARCHAR,
            team_points DOUBLE, opponent_points DOUBLE, win INTEGER, loss INTEGER, tie INTEGER,
            is_playoffs INTEGER DEFAULT 0, is_consolation INTEGER DEFAULT 0, is_championship BOOLEAN DEFAULT FALSE,
            champion INTEGER DEFAULT 0, playoff_round VARCHAR DEFAULT '', final_playoff_seed INTEGER,
            sacko INTEGER DEFAULT 0, placement_rank INTEGER, placement_game INTEGER DEFAULT 0,
            consolation_round VARCHAR, postseason INTEGER DEFAULT 0
            {", provider_final_rank INTEGER" if provider_column else ""}
        )
        """
    )


def _game(rows, week, a, b, pa, pb, **flags):
    for team, opp, p, q in ((a, b, pa, pb), (b, a, pb, pa)):
        rows.append(
            dict(year=YEAR, week=week, franchise_id=team, opponent=opp, opponent_franchise_id=opp,
                 team_points=p, opponent_points=q, win=int(p > q), loss=int(p < q), tie=0, **flags)
        )


def _good_old_boys_2023(provider_ranks: dict[str, int] | None = None, provider_column: bool = True):
    """good_old_boys_20 (ESPN) 2023: 12 teams, 6-team playoff, ESPN losers consolation ladder.

    Week 17 decides 7th (T7 v T8), 9th (T9 v T10) and 11th (T11 v T12). T11 lost
    weeks 15-16 then beat T12 for 11th, so ESPN ranks T12 last.
    """
    rows: list[dict] = []
    teams = [f"T{i}" for i in range(1, 13)]
    for week in range(1, 15):
        for i in range(6):
            _game(rows, week, teams[i], teams[11 - i], 120 - i, 90 + i)
    po = dict(is_playoffs=1)
    rows += [dict(year=YEAR, week=15, franchise_id=t, team_points=None, opponent_points=None) for t in ("T1", "T2")]
    _game(rows, 15, "T3", "T6", 120, 80, **po)
    _game(rows, 15, "T4", "T5", 110, 90, **po)
    _game(rows, 16, "T1", "T4", 130, 100, **po)
    _game(rows, 16, "T2", "T3", 125, 95, **po)
    _game(rows, 17, "T1", "T2", 140, 110, is_playoffs=1, is_championship=True)
    co = dict(is_consolation=1)
    _game(rows, 16, "T5", "T6", 95, 85, **co)
    _game(rows, 17, "T3", "T4", 105, 100, **co)
    # Losers consolation ladder (real 2023 scores).
    _game(rows, 15, "T7", "T8", 72.2, 71.6, **co)
    _game(rows, 15, "T9", "T10", 103.3, 76.6, **co)
    _game(rows, 15, "T11", "T12", 95.2, 112.9, **co)
    _game(rows, 16, "T8", "T12", 124.9, 64.2, **co)
    _game(rows, 16, "T10", "T11", 87.9, 77.2, **co)
    _game(rows, 16, "T7", "T9", 117.8, 111.3, **co)
    _game(rows, 17, "T11", "T12", 109.3, 99.2, **co)
    _game(rows, 17, "T9", "T10", 87.4, 83.4, **co)
    _game(rows, 17, "T7", "T8", 99.0, 98.5, **co)
    for r in rows:
        r["final_playoff_seed"] = int(r["franchise_id"][1:])
        r["champion"] = int(r["week"] == 17 and r["franchise_id"] == "T1")
        if provider_ranks is not None:
            r["provider_final_rank"] = provider_ranks.get(r["franchise_id"])
    conn = duckdb.connect()
    _table(conn, provider_column)
    cols = sorted({k for r in rows for k in r})
    conn.executemany(
        f"INSERT INTO matchup ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
        [[r.get(c) for c in cols] for r in rows],
    )
    settings = dict(playoff_teams=6, bye_teams=2, playoff_start_week=15, end_week=17, num_teams=12,
                    uses_median=False, playoff_round_type=0)
    return conn, settings


ESPN_FINAL = {f"T{i}": i for i in range(1, 13)}


def _sacko(conn):
    return conn.execute("SELECT DISTINCT franchise_id, week FROM matchup WHERE sacko = 1").fetchall()


def test_espn_final_standings_decide_placements_and_the_sacko():
    conn, settings = _good_old_boys_2023(ESPN_FINAL)

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    assert result["placements"] == ESPN_FINAL
    assert result["sacko"] == "T12"
    # Flag sits on T12's last postseason loss: the week 17 game for 11th.
    assert _sacko(conn) == [("T12", 17)]


def test_without_provider_ranks_the_tracer_keeps_its_own_inference():
    conn, settings = _good_old_boys_2023(provider_column=False)

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    # Fallback is unchanged: the loser-path reading (the 2023 bug) when the
    # platform's final standings are not stored.
    assert sorted(result["placements"].values()) == list(range(1, 13))
    assert result["sacko"] == max(result["placements"], key=result["placements"].get)


def test_the_platforms_official_champion_wins_when_it_is_the_other_finalist():
    """playing_for_keeps_league 2023: Sleeper's bracket crowned the finalist who scored less."""
    official = dict(ESPN_FINAL, T1=2, T2=1)
    conn, settings = _good_old_boys_2023(official)

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    assert result["placements"]["T2"] == 1 and result["placements"]["T1"] == 2
    champions = conn.execute("SELECT DISTINCT franchise_id, week FROM matchup WHERE champion = 1").fetchall()
    assert champions == [("T2", 17)]


def test_a_first_place_outside_the_played_final_is_not_trusted():
    bad = dict(ESPN_FINAL, T1=3, T3=1)
    conn, settings = _good_old_boys_2023(bad)

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    assert result["placements"]["T1"] == 1
    assert conn.execute("SELECT DISTINCT franchise_id FROM matchup WHERE champion = 1").fetchall() == [("T1",)]


def test_partial_provider_ranks_fill_the_rest_from_the_tracer():
    partial = {"T11": 11, "T12": 12}
    conn, settings = _good_old_boys_2023(partial)

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    assert result["placements"]["T11"] == 11
    assert result["placements"]["T12"] == 12
    assert sorted(result["placements"].values()) == list(range(1, 13))
    assert result["sacko"] == "T12"


def test_regular_season_last_mode_uses_the_worst_seed():
    conn, settings = _good_old_boys_2023(dict(ESPN_FINAL, T11=12, T12=11))
    settings["sacko_mode"] = "regular_season_last"

    result = trace_consolation_sql(conn, YEAR, settings, table="matchup", id_col="franchise_id")

    # Seed 12 is the Sacko even though T11 finished last overall; flag on its last regular-season game.
    assert result["sacko"] == "T12"
    assert _sacko(conn) == [("T12", 14)]


def test_regular_season_last_waits_for_the_postseason():
    conn, _settings = _good_old_boys_2023(ESPN_FINAL)
    conn.execute("DELETE FROM matchup WHERE week >= 15")

    assert apply_sacko_rule(conn, "matchup", YEAR, "regular_season_last") is None
    assert _sacko(conn) == []


def test_consolation_mode_needs_placements_and_a_unique_worst_team():
    conn, _settings = _good_old_boys_2023(ESPN_FINAL)
    assert apply_sacko_rule(conn, "matchup", YEAR, "consolation_bracket") is None  # no placements yet

    conn.execute("UPDATE matchup SET placement_rank = TRY_CAST(SUBSTR(franchise_id, 2) AS INTEGER)")
    conn.execute("UPDATE matchup SET placement_rank = 12 WHERE franchise_id = 'T11'")  # tie for last
    assert apply_sacko_rule(conn, "matchup", YEAR, "consolation_bracket") is None
    assert _sacko(conn) == []


def test_consolation_sacko_without_postseason_games_flags_the_last_game():
    conn, _settings = _good_old_boys_2023(ESPN_FINAL)
    conn.execute("UPDATE matchup SET placement_rank = TRY_CAST(SUBSTR(franchise_id, 2) AS INTEGER)")
    conn.execute("DELETE FROM matchup WHERE franchise_id = 'T12' AND week >= 15")
    conn.execute("DELETE FROM matchup WHERE opponent_franchise_id = 'T12' AND week >= 15")

    assert apply_sacko_rule(conn, "matchup", YEAR, "consolation_bracket") == "T12"
    assert _sacko(conn) == [("T12", 14)]


@pytest.mark.parametrize(
    ("raw", "mode"),
    [(None, "consolation_bracket"), ("", "consolation_bracket"), ("REGULAR_SEASON_LAST", "regular_season_last"),
     ("toilet", "consolation_bracket"), ("consolation_bracket", "consolation_bracket")],
)
def test_normalize_sacko_mode(raw, mode):
    assert normalize_sacko_mode(raw) == mode
