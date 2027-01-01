"""A refresh saves what it got and writes down the rest; only damage stops it."""

from __future__ import annotations

import pandas as pd
import pytest

from multi_league.core import import_ledger
from multi_league.core.league_refresh import RefreshScopeError
from multi_league.core.league_update_ownership import PreservationError, assert_refresh_preservation
from multi_league.core.league_update_validation import (
    IncompleteSourceError,
    StoredDataAtRisk,
    assert_transformed_active_matchup_scope,
)
from multi_league.core.local_db import LocalLeagueDB
from multi_league.core.refresh_gaps import RefreshGaps


def _raise(error):
    raise error


@pytest.mark.parametrize("error", [IncompleteSourceError("week 3 has 9 of 10 teams"), RefreshScopeError("odd week")])
def test_a_finding_is_a_note_and_the_refresh_goes_on(error):
    gaps = RefreshGaps()

    assert gaps.check(_raise, error, otherwise=0) == 0
    assert gaps == [str(error)]
    assert not gaps.fetch_again


def test_the_same_finding_is_written_once_and_may_ask_for_another_fetch():
    gaps = RefreshGaps()
    gaps.note("week 3  failed")
    gaps.note("week 3 failed", fetch_again=True)

    assert gaps == ["week 3 failed"]
    assert gaps.fetch_again


@pytest.mark.parametrize("error", [StoredDataAtRisk("12 games would disappear"), PreservationError("history"), KeyError("bug")])
def test_damage_and_defects_still_stop_the_refresh(error):
    gaps = RefreshGaps()
    with pytest.raises(type(error)):
        gaps.check(_raise, error)
    assert not gaps


def test_rows_nobody_can_place_are_left_out_and_noted():
    frame = pd.DataFrame({
        "year": [2026, 2026, 2026, 2025, 2026], "week": [3, 3, None, 3, 3],
        "team_key": ["1", "2", "3", "4", "1"], "points": [90, 80, 70, 60, 91],
    })
    gaps = RefreshGaps()

    kept = gaps.usable_rows(frame, season=2026, keys=("team_key",), what="games")

    assert kept[["team_key", "points"]].values.tolist() == [["2", 80], ["1", 91]]
    assert gaps == ["games: 3 of 5 rows without a usable season, week or team, or twice"]
    good = frame.iloc[[0, 1]]
    assert gaps.usable_rows(good, season=2026, keys=("team_key",), what="games") is good
    assert gaps.usable_rows(frame.drop(columns="team_key"), season=2026, keys=("team_key",), what="games").empty


@pytest.fixture
def local_db(tmp_path):
    db = LocalLeagueDB(tmp_path, "odd_league")
    yield db
    db.close()


def _schedule(weeks: dict[int, int]) -> pd.DataFrame:
    rows = [(week, team) for week, teams in weeks.items() for team in range(1, teams + 1)]
    return pd.DataFrame({
        "db_name": "odd_league", "year": 2026, "week": [week for week, _ in rows],
        "manager_week": [f"f{team}_2026_{week}" for week, team in rows],
        "franchise_id": [f"f{team}" for _, team in rows], "manager": [f"Manager {team}" for _, team in rows],
    })


def test_a_short_schedule_week_never_replaces_the_fuller_stored_week(local_db):
    local_db.connect().execute("CREATE SCHEMA IF NOT EXISTS public")
    local_db.connect().register("stored", _schedule({1: 10, 2: 10, 15: 10}))
    local_db.connect().execute("CREATE OR REPLACE TABLE public.schedule AS SELECT * FROM stored")
    gaps = RefreshGaps()

    kept = gaps.fuller_schedule_weeks(
        local_db, _schedule({1: 10, 2: 9, 3: 9, 15: 4}), season=2026, teams=10, last_week=14,
    )

    # Week 2 is stored with more teams. Week 3 is new, and a playoff week is short by nature.
    assert kept.groupby("week").size().to_dict() == {1: 10, 3: 9, 15: 4}
    assert len(gaps) == 1 and "[2]" in gaps[0] and gaps.fetch_again


def _doubled_matchup(local_db):
    connection = local_db.connect()
    connection.execute("CREATE SCHEMA IF NOT EXISTS public")
    connection.execute(
        "CREATE OR REPLACE TABLE public.matchup AS SELECT * FROM (VALUES "
        "('odd_league', 2026, 3, '1', 90.0, 80.0), ('odd_league', 2026, 3, '1', 90.0, 80.0)) "
        "AS t(db_name, year, week, team_key, team_points, opponent_points)"
    )
    return connection


@pytest.mark.parametrize(("before", "error"), [
    ({(3, "1"): (90.0, 80.0)}, StoredDataAtRisk),  # this run doubled it
    ({}, IncompleteSourceError),  # it was stored that way: a note
])
def test_a_game_that_this_run_would_count_twice_stops_it(local_db, before, error):
    with pytest.raises(IncompleteSourceError, match="duplicate scored matchup") as raised:
        assert_transformed_active_matchup_scope(
            _doubled_matchup(local_db), db_name="odd_league", year=2026, weeks=(3,), expected_scores=before,
        )
    assert type(raised.value) is StoredDataAtRisk if error is StoredDataAtRisk else not isinstance(
        raised.value, StoredDataAtRisk)


def _rankings(wins, *franchises):
    return pd.DataFrame({
        "db_name": "odd_league", "franchise_id": list(franchises), "manager": list(franchises),
        "wins": wins, "seasons": 3,
    })


def test_a_blank_recomputed_value_is_noted_but_a_lost_person_stops():
    before = {"homepage_manager_rankings": _rankings([30, 20], "a", "b")}
    gaps = RefreshGaps()

    assert_refresh_preservation(
        before, {"homepage_manager_rankings": _rankings([30, None], "a", "b")}, active_year=2026, gaps=gaps,
    )
    assert len(gaps) == 1 and "homepage_manager_rankings" in gaps[0]
    with pytest.raises(PreservationError, match="disappeared"):
        assert_refresh_preservation(
            before, {"homepage_manager_rankings": _rankings([None], "a")}, active_year=2026, gaps=RefreshGaps(),
        )


def test_the_notes_go_to_the_ledger_and_a_clean_refresh_closes_the_entry(monkeypatch):
    written = []
    monkeypatch.setattr(import_ledger, "note", lambda *args, **kwargs: written.append((args, kwargs)) or True)
    gaps = RefreshGaps()
    gaps.write("odd_league")
    gaps.note("week 3 has 9 of 10 teams")
    gaps.write("odd_league")

    assert [args[:3] for args, _ in written] == [("odd_league", import_ledger.REFRESH_GAPS, "completeness")] * 2
    assert written[1][0][3] == ["week 3 has 9 of 10 teams"]
    assert all(kwargs["timeout_seconds"] <= 6 for _, kwargs in written)
