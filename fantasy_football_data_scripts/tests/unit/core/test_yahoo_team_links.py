"""Yahoo teams under one shared account id follow their manager, not their team number.

The league behind this (2026-12-28): two people whose hidden accounts both show "Sam".
Team number 8 was one of them through 2023 and the other from 2024, and the number
decided, so each one's history ended up partly under the other.
"""
import itertools

import duckdb
import pandas as pd
import pytest

from multi_league.core import yahoo_team_links as links
from multi_league.core.franchise_identity_schema import FRANCHISE_IDENTITY_REGISTRY_DDL
from multi_league.core.yahoo_team_links import TeamSeason, link_team_seasons, link_with_published, plain_records
from multi_league.transformations.common.sql_base import SQLEnrichmentsBase
from multi_league.transformations.matchup.sql_matchup_enrichments import MatchupEnrichmentsMixin

GAME = {2020: 399, 2021: 406, 2022: 414, 2023: 423, 2024: 449, 2025: 461, 2026: 470}
NORSE = {2020: (7, "MAD NORSEMEN"), 2021: (8, "MAD NORSEMEN"), 2022: (8, "Fjord Escadinácos"),
         2023: (8, "FJORD"), 2024: (15, "FJORD 🏆🏆"), 2025: (15, "FJORD 🏆🏆"), 2026: (15, "FJORD 🏆🏆🏆")}
SPUDS = {2020: (11, "Pat's team"), 2021: (12, "Spuds"), 2022: (12, "Spuds"),
         2023: (12, "Spuds"), 2024: (8, "Spuds"), 2025: (8, "Spuds 🏆"), 2026: (8, "Spuds 🏆")}


def _key(year, slot):
    return f"{GAME[year]}.l.1.t.{slot}"


def _teams(base="yh-nick-sam", years=GAME, people=(NORSE, SPUDS)):
    return [TeamSeason(base, y, _key(y, p[y][0]), (p[y][1],), ("Sam",)) for y in years for p in people if y in p]


def _people(result, people=(NORSE, SPUDS), years=GAME):
    return [{result[_key(y, p[y][0])] for y in years} for p in people]


def test_managers_keep_their_history_when_yahoo_deals_out_new_team_numbers():
    result = {key: branch.key for key, branch in link_team_seasons(_teams(years=range(2021, 2027))).items()}
    norse, spuds = _people(result, years=range(2021, 2027))
    assert len(norse) == len(spuds) == 1
    assert norse != spuds


def test_a_shared_nickname_never_links_two_teams_nothing_else_connects():
    # 2020 -> 2021: number and name both changed for one of them. A guess could join two
    # strangers for good, so that season stays its own manager for the owner to merge.
    result = {key: branch.key for key, branch in link_team_seasons(_teams()).items()}
    assert result[_key(2020, 11)] not in {result[_key(y, SPUDS[y][0])] for y in range(2021, 2027)}
    assert result[_key(2020, 7)] == result[_key(2026, 15)]


def test_one_real_account_keeps_its_renamed_team():
    people = ({2024: (1, "Alpha"), 2025: (1, "Alpha")}, {2024: (2, "Beta"), 2025: (9, "Something New")})
    result = link_team_seasons(_teams("REALGUID", (2024, 2025), people))
    assert result[_key(2025, 9)] is result[_key(2024, 2)]


def test_two_teams_of_one_season_are_never_one_manager():
    names = ["Spuds", "Spuds", "FJORD", ""]
    for combo in itertools.product(names, repeat=2):
        for base in ("yh-nick-sam", "REALGUID", "--hidden--"):
            teams = [
                TeamSeason(base, year, _key(year, slot), (name,), ("Sam",))
                for year in (2024, 2025) for slot, name in zip((8, 15), combo)
            ]
            result = link_team_seasons(teams)
            for year in (2024, 2025):
                assert result[_key(year, 8)] is not result[_key(year, 15)], (combo, base, year)


def _registry():
    return [
        {"base_franchise_id": "yh-nick-sam", "identity_key": f"team_slot:{slot}", "branch_key": f"team_slot:{slot}",
         "resolved_franchise_id": f"yh-nick-sam_{index}", "team_index": index}
        for index, slot in ((5, 8), (6, 12))
    ]


def _published(years, *, norse="yh-nick-sam_5", spuds="yh-nick-sam_6"):
    return [
        {"year": y, "team_key": _key(y, p[y][0]), "team_name": p[y][1], "manager": "Sam", "franchise_id": fid}
        for y in years for p, fid in ((NORSE, norse), (SPUDS, spuds))
    ]


def test_an_update_keeps_what_the_site_shows_and_the_new_season_follows_it():
    result = link_with_published(_teams(years=[2026]), _registry(), _published(range(2020, 2026)))
    assert result[_key(2026, 15)][1] == "yh-nick-sam_5"
    assert result[_key(2026, 8)][1] == "yh-nick-sam_6"


def test_a_published_season_wins_over_the_names():
    # The owner had the two swapped on the site: an import does not undo it.
    result = link_with_published(
        _teams(years=[2025]), _registry(), _published([2025], norse="yh-nick-sam_6", spuds="yh-nick-sam_5"),
    )
    assert result[_key(2025, 15)][1] == "yh-nick-sam_6"
    assert result[_key(2025, 8)][1] == "yh-nick-sam_5"


def test_two_teams_published_as_one_manager_are_separated_again():
    result = link_with_published(
        _teams(years=[2023]), _registry(), _published([2023], norse="yh-nick-sam_6", spuds="yh-nick-sam_6"),
    )
    assert len({fid for _, fid, _ in result.values()}) == 2


def test_missing_values_from_a_database_frame_are_harmless():
    frame = pd.DataFrame(_registry()).astype({"team_index": "Int64"})
    frame["known_team_names"] = pd.Series([pd.NA, "Spuds"], dtype="string")
    frame["active_years"] = [float("nan"), "2023"]
    result = link_with_published(_teams(years=[2024]), plain_records(frame), ())
    assert result[_key(2024, 8)][1] == "yh-nick-sam_6"
    assert result[_key(2024, 15)][1] != "yh-nick-sam_6"


# --- through the import step -------------------------------------------------------------


class _Runner(MatchupEnrichmentsMixin, SQLEnrichmentsBase):
    pass


def _run_import_step(tmp_path, years, *, registry=(), published=(), monkeypatch=None):
    db_name = "same_name_league"
    conn = duckdb.connect(str(tmp_path / f"{db_name}.duckdb"))
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    conn.execute(
        "CREATE TABLE public.matchup (franchise_id VARCHAR, manager VARCHAR, manager_guid VARCHAR, platform VARCHAR, "
        "team_key VARCHAR, team_name VARCHAR, opponent VARCHAR, opponent_guid VARCHAR, opponent_team_key VARCHAR, "
        "opponent_franchise_id VARCHAR, year INTEGER, week INTEGER, team_points DOUBLE, opponent_points DOUBLE, "
        "is_bye_week INTEGER, franchise_name VARCHAR)"
    )
    sam = "yh-nick-sam"
    for year in years:
        norse, spuds = (_key(year, p[year][0]) for p in (NORSE, SPUDS))
        ann, bob = _key(year, 1), _key(year, 2)
        team = {norse: (sam, "Sam", NORSE[year][1]), spuds: (sam, "Sam", SPUDS[year][1]),
                ann: ("ann", "Ann", "Anns"), bob: ("bob", "Bob", "Bobs")}
        for week, pairs in ((1, ((norse, ann), (spuds, bob))), (2, ((norse, spuds), (ann, bob)))):
            for a, b in [*pairs, *((b, a) for a, b in pairs)]:
                conn.execute(
                    "INSERT INTO public.matchup VALUES (?, ?, ?, 'yahoo', ?, ?, ?, ?, ?, ?, ?, ?, 100, 90, 0, NULL)",
                    [team[a][0], team[a][1], team[a][0], a, team[a][2], team[b][1], team[b][0], b, team[b][0], year, week],
                )
    conn.execute(
        FRANCHISE_IDENTITY_REGISTRY_DDL.replace("franchise_identity_registry", "public.franchise_identity_registry", 1)
    )
    for row in registry:
        row = {"db_name": db_name, "platform": "yahoo", "manager_guid": sam, **row}
        conn.execute(
            f"INSERT INTO public.franchise_identity_registry ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
            list(row.values()),
        )
    conn.close()
    if published:
        monkeypatch.setattr(
            "multi_league.transformations.matchup.sql_matchup_enrichments.load_published_team_seasons",
            lambda name: tuple(published),
        )
    runner = _Runner(db_name=db_name, data_dir=str(tmp_path))
    snapshots = []
    try:
        for _ in range(2):
            runner.resolve_hidden_managers()
            snapshots.append(runner._get_connection().execute(
                "SELECT team_key, week, franchise_id, opponent_team_key, opponent_franchise_id "
                "FROM public.matchup ORDER BY ALL"
            ).fetchall())
    finally:
        if runner._conn is not None:
            runner._conn.close()
    assert snapshots[0] == snapshots[1], "a second run must change nothing"
    ids = {key: fid for key, _, fid, _, _ in snapshots[0]}
    assert len(snapshots[0]) == 8 * len(list(years))
    for _, _, fid, opponent_key, opponent_fid in snapshots[0]:
        assert opponent_fid == ids[opponent_key]
        assert opponent_fid != fid
    return ids


def test_a_first_import_gives_each_manager_one_franchise(tmp_path):
    years = range(2021, 2027)
    norse, spuds = _people(_run_import_step(tmp_path, years), years=years)
    assert len(norse) == len(spuds) == 1
    assert norse != spuds


def test_an_import_of_a_known_league_keeps_the_published_ids(tmp_path, monkeypatch):
    ids = _run_import_step(
        tmp_path, [2025, 2026], registry=_registry(), published=_published(range(2020, 2026)), monkeypatch=monkeypatch,
    )
    assert ids[_key(2026, 15)] == ids[_key(2025, 15)] == "yh-nick-sam_5"
    assert ids[_key(2026, 8)] == ids[_key(2025, 8)] == "yh-nick-sam_6"


def test_the_refresh_binds_a_new_season_to_the_ids_the_import_step_gives(tmp_path, monkeypatch):
    from multi_league.core import league_refresh

    published = _published(range(2020, 2026))
    monkeypatch.setattr(links, "load_published_team_seasons", lambda name: tuple(published))
    rows = pd.DataFrame({
        "team_key": [_key(2026, 15), _key(2026, 8)], "manager": ["Sam", "Sam"],
        "team_name": [NORSE[2026][1], SPUDS[2026][1]],
    })

    class DB:
        league_name = "same_name_league"

        def table_exists(self, name):
            return name == "franchise_identity_registry"

        def read_table(self, name, year=None):
            return pd.DataFrame(_registry())

    bound = league_refresh._shared_owner_rule_franchises(
        DB(), {key: "yh-nick-sam" for key in rows["team_key"]}, active_year=2026, identity_rows=rows,
    )
    ids = _run_import_step(tmp_path, [2026], registry=_registry(), published=published, monkeypatch=monkeypatch)
    assert bound == {key: ids[key] for key in rows["team_key"]}
    assert bound[_key(2026, 15)] == "yh-nick-sam_5"


@pytest.mark.parametrize("key", ["", None, "nyu.t.3", "449.l.1", "7"])
def test_only_yahoo_team_keys_are_linked(key):
    assert links.yahoo_team_slot(key) == ""
    assert link_with_published([TeamSeason("b", 2024, key)]) == {}
