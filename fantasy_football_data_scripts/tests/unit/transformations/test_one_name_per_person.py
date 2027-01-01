"""One person keeps one name: in every table, and from season to season on a refresh."""

import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from multi_league.core.league_update_ownership import names_on_file
from multi_league.transformations.common.sql_base import SQLEnrichmentsBase
from multi_league.transformations.matchup.sql_matchup_enrichments import MatchupEnrichmentsMixin

DB = "one_name_test"


class Runner(MatchupEnrichmentsMixin, SQLEnrichmentsBase):
    pass


def game(year, week, fid, name, team, opp_fid, opp_name, points, opp_points):
    return {
        "db_name": DB, "year": year, "week": week, "franchise_id": fid, "manager": name, "team_name": team,
        "team_key": f"{year}.{fid}", "opponent": opp_name, "opponent_team_key": f"{year}.{opp_fid}",
        "opponent_franchise_id": opp_fid, "franchise_name": name, "team_points": points,
        "opponent_points": opp_points, "is_bye_week": False, "manager_guid": fid, "opponent_guid": opp_fid,
    }


def pair(year, week, a, b, pa=100.0, pb=90.0):
    (fa, na, ta), (fb, nb, tb) = a, b
    return [game(year, week, fa, na, ta, fb, nb, pa, pb), game(year, week, fb, nb, tb, fa, na, pb, pa)]


@pytest.fixture
def league(tmp_path):
    runners = []

    def build(games, **tables):
        conn = duckdb.connect(str(tmp_path / f"{DB}.duckdb"))
        conn.execute("CREATE SCHEMA IF NOT EXISTS public")
        for table, rows in {"matchup": games, **tables}.items():
            frame = pd.DataFrame(rows or pair(2026, 1, RYAN_A, CHRIS))
            conn.register("frame", frame)
            typed = ", ".join(
                f'CAST("{c}" AS VARCHAR) AS "{c}"' if c.endswith("franchise_id") else f'"{c}"' for c in frame.columns
            )
            conn.execute(f"CREATE TABLE public.{table} AS SELECT {typed} FROM frame")
            conn.unregister("frame")
            if not rows:
                conn.execute(f"DELETE FROM public.{table}")
        conn.close()
        runner = Runner(db_name=DB, data_dir=str(tmp_path))
        runners.append(runner)
        return runner

    yield build
    for runner in runners:
        if runner._conn is not None:
            runner._conn.close()


def rows(runner, sql):
    return runner._get_connection().execute(sql).fetchall()


RYAN_A = ("fid_ryan_a", "Ryan", "King Ads")
RYAN_B = ("fid_ryan_b", "Ryan", "Grey Wolf")
CHRIS = ("fid_chris", "Chris", "Chrisville")
DANA = ("fid_dana", "Dana", "Danaland")


def test_two_namesakes_are_two_opponents_in_every_table(league):
    runner = league(
        pair(2026, 1, RYAN_A, CHRIS) + pair(2026, 1, RYAN_B, DANA, 80.0, 70.0) + pair(2026, 2, RYAN_A, RYAN_B),
        draft=[{"db_name": DB, "year": 2026, "round": 1, "pick": 1, "franchise_id": "fid_ryan_b", "manager": "Ryan"}],
        transactions=[{
            "db_name": DB, "year": 2026, "week": 1, "transaction_id": "t1", "franchise_id": "fid_ryan_a", "manager": "Ryan",
            "source_franchise_id": "fid_ryan_b", "source_manager": "Ryan",
            "destination_franchise_id": "fid_ryan_a", "destination_manager": "Ryan",
        }],
    )

    runner.resolve_hidden_managers()

    assert set(rows(runner, "SELECT franchise_id, manager FROM public.matchup")) == {
        ("fid_ryan_a", "Ryan - King Ads"), ("fid_ryan_b", "Ryan - Grey Wolf"), ("fid_chris", "Chris"), ("fid_dana", "Dana"),
    }
    assert rows(runner, """
        SELECT COUNT(*) FROM public.matchup m JOIN public.matchup o
          ON m.year = o.year AND m.week = o.week AND m.opponent_franchise_id = o.franchise_id
        WHERE m.opponent IS DISTINCT FROM o.manager
    """) == [(0,)]
    assert rows(runner, "SELECT manager FROM public.draft") == [("Ryan - Grey Wolf",)]
    assert rows(runner, "SELECT manager, source_manager, destination_manager FROM public.transactions") == [
        ("Ryan - King Ads", "Ryan - Grey Wolf", "Ryan - King Ads"),
    ]


def test_rows_that_get_their_franchise_late_follow_the_games(league):
    runner = league(
        pair(2026, 1, RYAN_A, RYAN_B),
        draft=[{"db_name": DB, "year": 2026, "round": 1, "pick": 1, "franchise_id": None, "manager": "Ryan"}],
    )
    runner.resolve_hidden_managers()
    runner._get_connection().execute("UPDATE public.draft SET franchise_id = 'fid_ryan_a'")

    runner.reapply_saved_identity_settings()

    assert rows(runner, "SELECT manager FROM public.draft") == [("Ryan - King Ads",)]


def test_an_opponent_keeps_the_name_of_that_season(league):
    """Another season's name never reaches a game: only the opponent's own row that week counts."""
    runner = league(
        pair(2019, 1, ("fid_dana", "Dana Old", "Danaland"), CHRIS) + pair(2026, 1, DANA, CHRIS),
    )
    runner._settle_names()
    assert set(rows(runner, "SELECT year, opponent FROM public.matchup WHERE franchise_id = 'fid_chris'")) == {
        (2019, "Dana Old"), (2026, "Dana"),
    }


def test_a_refresh_keeps_the_name_when_the_namesake_has_left(league):
    runner = league(
        pair(2026, 1, RYAN_A, CHRIS),
        schedule=[{
            "db_name": DB, "year": 2026, "week": 2, "franchise_id": "fid_chris", "manager": "Chris",
            "opponent_franchise_id": "fid_ryan_a", "opponent": "Ryan", "franchise_name": "Chris",
        }],
    )
    runner.names_on_file = {"fid_ryan_a": "Ryan - King Ads", "fid_ryan_b": "Ryan - Grey Wolf"}

    runner.resolve_hidden_managers()

    assert set(rows(runner, "SELECT manager, franchise_name, opponent FROM public.matchup")) == {
        ("Ryan - King Ads", "Ryan - King Ads", "Chris"), ("Chris", "Chris", "Ryan - King Ads"),
    }
    assert rows(runner, "SELECT opponent FROM public.schedule") == [("Ryan - King Ads",)]


def test_a_refresh_keeps_the_old_name_beside_a_new_namesake(league):
    runner = league(pair(2026, 1, RYAN_A, RYAN_B))
    runner.names_on_file = {"fid_ryan_a": "Ryan"}

    runner.resolve_hidden_managers()

    assert set(rows(runner, "SELECT franchise_id, manager, opponent FROM public.matchup")) == {
        ("fid_ryan_a", "Ryan", "Ryan - Grey Wolf"), ("fid_ryan_b", "Ryan - Grey Wolf", "Ryan"),
    }


def test_a_name_somebody_else_uses_now_is_not_taken(league):
    runner = league(pair(2026, 1, ("fid_dana", "Queen", "Danaland"), ("fid_new", "Dana", "Newcomers")))
    runner.names_on_file = {"fid_dana": "Dana"}

    runner.resolve_hidden_managers()

    assert set(rows(runner, "SELECT franchise_id, manager FROM public.matchup")) == {
        ("fid_dana", "Queen"), ("fid_new", "Dana"),
    }


def test_the_users_own_choice_wins_over_the_name_on_file(league):
    runner = league(pair(2026, 1, DANA, CHRIS))
    runner.names_on_file = {"fid_dana": "Dana Old", "fid_chris": "Chris Old"}
    runner.manager_name_overrides = {"Dana Old": "D. Chosen"}
    runner.franchise_merges = [{"from_franchise_id": "fid_gone", "into_franchise_id": "fid_chris", "display_name": "Chosen Chris"}]

    runner.resolve_hidden_managers()

    assert set(rows(runner, "SELECT franchise_id, manager FROM public.matchup")) == {
        ("fid_dana", "D. Chosen"), ("fid_chris", "Chosen Chris"),
    }


def test_before_the_first_game_the_draft_already_has_the_name_on_file(league):
    runner = league(
        [], draft=[{"db_name": DB, "year": 2026, "round": 1, "pick": 1, "franchise_id": "fid_dana", "manager": "Dana New"}],
    )
    runner.names_on_file = {"fid_dana": "Dana"}

    runner.resolve_hidden_managers()

    assert rows(runner, "SELECT manager FROM public.draft") == [("Dana",)]


def test_names_on_file_come_from_the_latest_earlier_season():
    history = pd.DataFrame(
        [
            (2023, 1, "a", "First"), (2025, 2, "a", "Second"), (2026, 1, "a", "This season"),
            (2024, 1, "b", "Twin"), (2025, 1, "c", "Twin"), (2025, 1, "d", "--hidden--"), (2025, 1, "e", "Ed"),
        ],
        columns=["year", "week", "franchise_id", "manager"],
    )
    before = {
        "league_context": pd.DataFrame([{"db_name": DB, "manager_name_overrides_json": '{"Ed": "Edward"}'}]),
        "matchup": pd.DataFrame([{"db_name": DB, "year": 2026, "manager": "Edward", "franchise_id": "e"}]),
    }

    assert names_on_file(history, before, db_name=DB, active_year=2026) == {"a": "Second", "e": "Edward"}
    assert names_on_file(None, {}, db_name=DB, active_year=2026) == {}
