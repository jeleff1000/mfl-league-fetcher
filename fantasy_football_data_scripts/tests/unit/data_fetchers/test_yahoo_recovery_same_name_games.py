"""A recovered Yahoo season keeps both sides of every game, whatever the managers are called.

Found 2026-12-28: two accounts were both named "Sam". Yahoo throttled the
import, recovery refetched 2022-2025, and the write dropped one side of each game the
two played, because it told rows apart by manager and opponent name.
"""
import xml.etree.ElementTree as ET

import pandas as pd
import pytest

from multi_league.core.local_db import LocalLeagueDB
from multi_league.data_fetchers.yahoo import yahoo_recovery as recovery
from multi_league.data_fetchers.yahoo.yahoo_identity import resolve_yahoo_manager_guids
from multi_league.data_fetchers.yahoo.yahoo_matchups import parse_matchups_from_xml
from multi_league.data_fetchers.yahoo.yahoo_schedules import _derive_schedule_df_from_matchup_df

LEAGUE = "414.l.283062"
YEAR = 2022


def _team(slot, name, manager, points):
    return (
        f"<team><team_key>{LEAGUE}.t.{slot}</team_key><name>{name}</name>"
        f"<url>https://football.fantasysports.yahoo.com/2022/f1/283062/{slot}</url>"
        f"<managers><manager><guid>--hidden--</guid><nickname>{manager}</nickname></manager></managers>"
        f"<team_points><total>{points}</total></team_points></team>"
    )


def _week(week, games):
    nodes = "".join(
        f"<matchup><week>{week}</week><status>postevent</status><teams>{_team(*a)}{_team(*b)}</teams></matchup>"
        for a, b in games
    )
    return f'<fantasy_content><league><scoreboard><matchups count="{len(games)}">{nodes}</matchups></scoreboard></league></fantasy_content>'


SAM_8, SAM_12 = (8, "NORSEMEN", "Sam"), (12, "Spuds", "Sam")
JOE_1, JOE_2 = (1, "Uno", "Joe"), (2, "Dos", "Joe")


def _fetched(week, games):
    df = pd.DataFrame(parse_matchups_from_xml(ET.fromstring(_week(week, games)), YEAR, league_key=LEAGUE))
    df["manager_guid"] = resolve_yahoo_manager_guids(df)
    df["league_id"] = LEAGUE
    return df.drop(columns=["manager_nickname_raw", "manager_image_url"])


@pytest.fixture
def db(tmp_path):
    with LocalLeagueDB(tmp_path, "same_name_league") as local_db:
        yield local_db


def _stored(db, table, week):
    return db.connect().execute(
        f"SELECT team_name, team_points, opponent_points FROM public.{table} "
        "WHERE year = ? AND week = ? ORDER BY team_points",
        [YEAR, week],
    ).fetchall()


@pytest.mark.parametrize("fetcher", ["matchup", "schedule"])
def test_recovery_keeps_both_sides_when_same_named_managers_meet(db, fetcher):
    rows = _fetched(7, [((*SAM_12, 93.64), (*SAM_8, 96.74)), ((*JOE_1, 80.0), (3, "Tres", "Ana", 70.0))])
    if fetcher == "schedule":
        rows = _derive_schedule_df_from_matchup_df(rows, YEAR, {})

    recovery._write_recovery_rows(db, fetcher, rows, league_id=LEAGUE)

    stored = _stored(db, fetcher, 7)
    assert len(stored) == 4
    assert ("NORSEMEN", 96.74, 93.64) in stored
    assert ("Spuds", 93.64, 96.74) in stored


def test_recovery_keeps_both_games_when_two_same_named_pairs_play_in_one_week(db):
    # Sam v Joe twice in one week: a name key loses a whole game, on both sides.
    rows = _fetched(3, [((*SAM_8, 101.0), (*JOE_1, 99.0)), ((*SAM_12, 88.0), (*JOE_2, 77.0))])

    recovery._write_recovery_rows(db, "matchup", rows, league_id=LEAGUE)

    assert [r[1] for r in _stored(db, "matchup", 3)] == [77.0, 88.0, 99.0, 101.0]


def test_recovering_a_week_again_replaces_it_and_leaves_other_weeks(db):
    recovery._write_recovery_rows(
        db, "matchup", _fetched(6, [((*SAM_8, 50.0), (*JOE_1, 40.0))]), league_id=LEAGUE)
    partial = _fetched(7, [((*SAM_12, 93.64), (*SAM_8, 96.74))]).iloc[:1]
    recovery._write_recovery_rows(db, "matchup", partial, league_id=LEAGUE)
    assert len(_stored(db, "matchup", 7)) == 1

    for _ in range(2):
        recovery._write_recovery_rows(
            db, "matchup", _fetched(7, [((*SAM_12, 93.64), (*SAM_8, 96.74))]), league_id=LEAGUE)

    assert [r[1] for r in _stored(db, "matchup", 7)] == [93.64, 96.74]
    assert [r[1] for r in _stored(db, "matchup", 6)] == [40.0, 50.0]
