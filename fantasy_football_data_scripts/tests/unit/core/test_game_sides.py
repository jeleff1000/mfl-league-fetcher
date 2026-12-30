"""A game that kept only one of its two teams is found, fetched again and written down.

Found 2026-12-28: the audit reported "15/16 managers in week 7" on four passes, gave the
season up as unfixable, and nothing kept a record. The import goes live all the same
(a missing game must never cost a league its import); the ledger names what is missing.
"""

from datetime import UTC, datetime

import duckdb
import pytest

import multi_league.core.fly_writer as fly_writer
import multi_league.core.targets.fly_target as fly_target
from multi_league.core import import_ledger as ledger
from multi_league.core.game_sides import one_sided_games
from multi_league.core.local_db import LocalLeagueDB
from multi_league.validation_v2.reporter import _RESULTS_DDL

COLUMNS = "db_name VARCHAR, year INTEGER, week INTEGER, manager_week VARCHAR, franchise_id VARCHAR, " \
          "opponent_franchise_id VARCHAR, team_key VARCHAR, opponent_team_key VARCHAR"


def _league(*rows):
    conn = duckdb.connect(":memory:")
    conn.execute(f"CREATE TABLE public.matchup ({COLUMNS})" if _has_public(conn) else
                 f"CREATE SCHEMA public; CREATE TABLE public.matchup ({COLUMNS})")
    _insert(conn, rows)
    return conn


def _has_public(conn):
    return bool(conn.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = 'public'").fetchone())


def _insert(conn, rows):
    for league, year, week, me, opponent, key, opponent_key in rows:
        conn.execute("INSERT INTO public.matchup VALUES (?,?,?,?,?,?,?,?)",
                     [league, year, week, f"{me}_{year}_{week}", me, opponent, key, opponent_key])


GAME = [("qa", 2022, 6, "a", "b", "t.1", "t.2"), ("qa", 2022, 6, "b", "a", "t.2", "t.1")]


def test_complete_games_byes_and_games_without_an_opponent_are_fine():
    bye = ("qa", 2022, 6, "c", None, None, None)
    median = ("qa", 2022, 7, "a", "", "t.1", "nan")
    assert one_sided_games(_league(*GAME, bye, median)) == []


def test_a_lost_side_is_found_by_the_yahoo_team():
    lost = ("qa", 2022, 7, "a", "b", "t.1", "t.2")
    assert one_sided_games(_league(*GAME, lost)) == [(2022, 7, "t.2")]


def test_a_made_up_playoff_bye_does_not_hide_the_lost_side():
    # The bye filler gives the missing team a row without a Yahoo team or an opponent.
    lost, made_up = ("qa", 2022, 16, "a", "b", "t.1", "t.2"), ("qa", 2022, 16, "b", None, None, None)
    assert one_sided_games(_league(*GAME, lost, made_up)) == [(2022, 16, "t.2")]


def test_a_lost_side_is_found_by_franchise_on_platforms_without_team_keys():
    rows = [("qa", 2024, 3, "a", "b", None, None)]
    assert one_sided_games(_league(*rows)) == [(2024, 3, "b")]
    assert one_sided_games(_league(*rows, ("qa", 2024, 3, "b", "a", None, None))) == []


def test_a_shared_account_id_on_the_opponent_is_no_lost_side():
    # Two Yahoo teams of one account: the opponent's franchise is still the shared id, its team is known.
    rows = [("qa", 2024, 3, "sam_1", "sam", "t.1", "t.2"), ("qa", 2024, 3, "sam_2", "sam", "t.2", "t.1")]
    assert one_sided_games(_league(*rows)) == []


def test_another_league_cannot_supply_the_missing_side():
    other = ("other", 2022, 7, "b", "a", "t.2", "t.1")
    conn = _league(("qa", 2022, 7, "a", "b", "t.1", "t.2"), other)
    assert one_sided_games(conn, ["qa"]) == [(2022, 7, "t.2")]
    assert one_sided_games(conn, ["third"]) == []


def test_a_table_without_opponent_ids_is_not_judged():
    conn = duckdb.connect(":memory:")
    if not _has_public(conn):
        conn.execute("CREATE SCHEMA public")
    assert one_sided_games(conn) == []
    conn.execute("CREATE TABLE public.matchup (db_name VARCHAR, year INTEGER, week INTEGER, manager_week VARCHAR)")
    assert one_sided_games(conn) == []


@pytest.fixture
def health(monkeypatch):
    """The fleet validator's own results table, filled through the import's writer."""
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA fleet_health")
    conn.execute(_RESULTS_DDL.format(prefix="fleet_health."))

    class Writer:
        def execute(self, sql, database, **_limits):
            assert database == "___ops"
            conn.execute(sql)
    monkeypatch.setattr(fly_writer, "FlyWriter", Writer)
    return conn


def _rows(health):
    return health.execute("SELECT db_name, check_name, passed, fail_count, description "
                          "FROM fleet_health.validation_results ORDER BY run_timestamp").fetchall()


def test_a_half_game_is_written_down_and_closed_once_repaired(health):
    half = ("o'qa", 2022, 7, "a", "b", "t.1", "t.2")
    conn = _league(half, ("other", 2022, 8, "a", "b", "t.1", "t.2"))
    assert ledger.note_one_sided_games(conn, "o'qa")
    _insert(conn, [("o'qa", 2022, 7, "b", "a", "t.2", "t.1")])
    for _ in range(2):  # repaired: said once, not on every later import
        assert ledger.note_one_sided_games(conn, "o'qa")
    assert _rows(health) == [("o'qa", "matchups_symmetry", False, 1, "2022 week 7: t.2"),
                             ("o'qa", "matchups_symmetry", True, 0, "repaired")]


@pytest.mark.parametrize("mode,closed", [("quick", False), ("full", True)])
def test_a_quick_import_never_closes_an_older_seasons_entry(monkeypatch, tmp_path, health, mode, closed):
    """It holds the newest season only, so it cannot know that 2022 was repaired."""
    class Target:
        def __getattr__(self, name):
            raise _Published(name)
    monkeypatch.setattr(fly_target, "FlyTarget", Target)
    monkeypatch.setenv("FLY_PUBLISH_FORMAT", "delta")
    monkeypatch.setenv("LEAGUE_IMPORT_BASE_GENERATION", "2")
    assert ledger.note("qa", ledger.ONE_SIDED, "matchups", ["2022 week 7: b"])
    with LocalLeagueDB(tmp_path, "qa") as db:
        db.connect().execute(f"CREATE TABLE public.matchup ({COLUMNS})")
        _insert(db.connect(), GAME)
        with pytest.raises(_Published):
            db.upload_to_fly("qa", import_mode=mode, platform="yahoo", finalize_merge_source=False)
    assert [row[2] for row in _rows(health)] == ([False, True] if closed else [False])


def test_a_complete_league_writes_nothing(health):
    assert ledger.note_one_sided_games(_league(*GAME), "qa")
    assert _rows(health) == []


def test_what_the_provider_did_not_give_is_written_down(health):
    from multi_league.data_fetchers.yahoo.yahoo_recovery import Gap

    assert ledger.note_fetch_gaps("qa", [Gap("draft", 2019, "full_year", "audit"), Gap("roster", 2020, "wk3", "audit")])
    assert ledger.note_fetch_gaps("qa", [Gap("roster", 2021, f"wk{week}", "audit") for week in range(60)])
    first, second = _rows(health)
    assert first == ("qa", "import_fetch_gaps", False, 2, "draft 2019 full_year; roster 2020 wk3")
    assert second[3] == 60 and second[4].endswith("; and 20 more")


def test_open_entries_are_the_latest_of_each_league(health, monkeypatch):
    from multi_league.core.readers import fly_reader

    class Reader:
        def query(self, sql, database):
            result = health.execute(sql)
            return [dict(zip([column[0] for column in result.description], row)) for row in result.fetchall()]
    monkeypatch.setattr(fly_reader, "FlyReader", Reader)
    ledger.note("fixed", ledger.ONE_SIDED, "matchups", ["2022 week 7"])
    ledger.note("fixed", ledger.ONE_SIDED, "matchups", [])
    ledger.note("open", ledger.ONE_SIDED, "matchups", ["2022 week 7"])
    assert [entry["db_name"] for entry in ledger.open_entries()] == ["open"]


class _Published(Exception):
    pass


@pytest.mark.parametrize("ledger_works", [True, False])
@pytest.mark.parametrize("platform", ["yahoo", "espn", "sleeper"])
@pytest.mark.parametrize("mode,publish_format", [("quick", "delta"), ("full", "delta"), ("full", "duckdb")])
def test_every_import_lane_publishes_and_notes_the_half_game(
    monkeypatch, tmp_path, health, platform, mode, publish_format, ledger_works
):
    class Target:
        def __getattr__(self, name):
            raise _Published(name)

    class Broken:
        def __init__(self):
            raise RuntimeError("the ledger is unreachable")
    monkeypatch.setattr(fly_target, "FlyTarget", Target)
    if not ledger_works:
        monkeypatch.setattr(fly_writer, "FlyWriter", Broken)
    monkeypatch.setenv("FLY_PUBLISH_FORMAT", publish_format)
    monkeypatch.setenv("LEAGUE_IMPORT_BASE_GENERATION", "2")
    with LocalLeagueDB(tmp_path, "qa") as db:
        db.connect().execute(f"CREATE TABLE public.matchup ({COLUMNS})")
        _insert(db.connect(), [*GAME, ("qa", 2022, 7, "a", "b", None, None)])
        with pytest.raises(_Published):
            db.upload_to_fly("qa", import_mode=mode, platform=platform, finalize_merge_source=False)
    assert _rows(health) == ([("qa", "matchups_symmetry", False, 1, "2022 week 7: b")] if ledger_works else [])


def test_a_table_that_cannot_be_read_holds_nothing_up(health):
    conn = duckdb.connect(":memory:")
    conn.close()
    assert ledger.note_one_sided_games(conn, "qa") is False


@pytest.mark.parametrize("week", [7, 16])
def test_yahoo_recovery_fetches_a_season_with_half_a_game_again(monkeypatch, tmp_path, week):
    from multi_league.core import date_utils
    from multi_league.data_fetchers.yahoo import yahoo_recovery as recovery

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 29, 12, tzinfo=UTC)
    monkeypatch.setattr(date_utils, "datetime", Clock)
    with LocalLeagueDB(tmp_path, "qa") as db:
        for table in ("league_settings", "matchup", "schedule", "player_fantasy", "transactions", "draft"):
            db.ensure_table(table)
        conn = db.connect()
        conn.execute("INSERT INTO public.league_settings (db_name,year,num_teams,start_week,end_week,playoff_start_week) "
                     "VALUES ('qa',2022,2,1,16,15)")
        for played in range(1, 17):
            for me, opponent in (("a", "b"), ("b", "a")):
                lost = played == week and me == "b"
                if lost and week < 15:
                    continue
                conn.execute(
                    "INSERT INTO public.matchup (db_name,year,week,manager,manager_guid,franchise_id,manager_week,team_key,"
                    "opponent,opponent_team_key,team_points) VALUES ('qa',2022,?,?,?,?,?,?,?,?,?)",
                    [played, me, me, me, f"{me}_2022_{played}", None if lost else f"t.{me}",
                     None if lost else opponent, None if lost else f"t.{opponent}", None if lost else 90.0])
                conn.execute("INSERT INTO public.player_fantasy (db_name,year,week,manager,manager_guid,franchise_id,"
                             "manager_week,yahoo_player_id) VALUES ('qa',2022,?,?,?,?,?,?)",
                             [played, me, me, me, f"{me}_2022_{played}", me])
        gaps = recovery._detect_gaps_from_local_db(db, {2022: {}})
    assert ("matchup", 2022, "full_year") in {gap.key for gap in gaps}
