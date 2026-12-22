"""Past-season postseason repair: re-derives placements / Sacko / ESPN champions with the
pipeline code and writes only the three repaired columns."""

from __future__ import annotations

import duckdb
import pandas as pd

from repair_postseason_history import FACT_COLUMNS, plan_season, season_changes, update_statements

SETTINGS = dict(playoff_teams=6, bye_teams=2, playoff_start_week=15, end_week=17, num_teams=12, uses_playoff_reseeding=False,
                has_multiweek_championship=False, playoff_round_type=0, uses_median=False, sacko_mode="consolation_bracket")


def _game(rows, week, a, b, pa, pb, **flags):
    for team, opp, p, q in ((a, b, pa, pb), (b, a, pb, pa)):
        rows.append(dict(db_name="gob", year=2023, week=week, franchise_id=team, opponent_franchise_id=opp, opponent=opp,
                         manager=team, team_key=team[1:], team_points=p, opponent_points=q, win=int(p > q), loss=int(p < q),
                         tie=0, **flags))


def _good_old_boys_2023() -> pd.DataFrame:
    """Stored rows as the old pipeline left them: loser-path Sacko on T11 (11 seed)."""
    rows: list[dict] = []
    teams = [f"T{i}" for i in range(1, 13)]
    for week in range(1, 15):
        for i in range(6):
            _game(rows, week, teams[i], teams[11 - i], 120 - i, 90 + i)
    po, co = dict(is_playoffs=1), dict(is_consolation=1)
    _game(rows, 15, "T3", "T6", 120, 80, **po)
    _game(rows, 15, "T4", "T5", 110, 90, **po)
    _game(rows, 16, "T1", "T4", 130, 100, **po)
    _game(rows, 16, "T2", "T3", 125, 95, **po)
    _game(rows, 17, "T1", "T2", 140, 110, is_playoffs=1, is_championship=True, playoff_round="championship")
    _game(rows, 16, "T5", "T6", 95, 85, **co)
    _game(rows, 17, "T3", "T4", 105, 100, **co)
    _game(rows, 15, "T7", "T8", 72.2, 71.6, **co)
    _game(rows, 15, "T9", "T10", 103.3, 76.6, **co)
    _game(rows, 15, "T11", "T12", 95.2, 112.9, **co)
    _game(rows, 16, "T8", "T12", 124.9, 64.2, **co)
    _game(rows, 16, "T10", "T11", 87.9, 77.2, **co)
    _game(rows, 16, "T7", "T9", 117.8, 111.3, **co)
    _game(rows, 17, "T11", "T12", 109.3, 99.2, **co)
    _game(rows, 17, "T9", "T10", 87.4, 83.4, **co)
    _game(rows, 17, "T7", "T8", 99.0, 98.5, **co)
    df = pd.DataFrame(rows)
    for col in FACT_COLUMNS:
        if col not in df:
            df[col] = None
    df["final_playoff_seed"] = df.franchise_id.str[1:].astype(int)
    df["champion"] = ((df.week == 17) & (df.franchise_id == "T1")).astype(int)
    df["placement_rank"] = df.final_playoff_seed.where(~df.franchise_id.isin(["T11", "T12"]), df.franchise_id.map({"T11": 12, "T12": 11}))
    df["sacko"] = ((df.week == 16) & (df.franchise_id == "T11")).astype(int)
    return df[FACT_COLUMNS]


ESPN_FINAL = {f"T{i}": i for i in range(1, 13)}


def test_repair_moves_the_sacko_to_the_platforms_last_place():
    change = season_changes(plan_season(_good_old_boys_2023(), SETTINGS, ESPN_FINAL, platform="espn"), allow_champion=True)

    assert change["sacko_before"] == [(16, "T11")]
    assert change["sacko_after"] == [(17, "T12")]
    assert change["sacko_team_changed"] is True
    assert change["placements"] == {"T11": 11, "T12": 12}
    assert change["champion_changed"] is False


def test_espn_champion_follows_the_recorded_result_only_when_espn_agrees():
    rows = _good_old_boys_2023()
    final = (rows.week == 17) & rows.franchise_id.isin(["T1", "T2"])
    # Commissioner adjustment: T2 lost on raw points but ESPN recorded T2 as the winner.
    rows.loc[final & (rows.franchise_id == "T2"), ["win", "loss"]] = [1, 0]
    rows.loc[final & (rows.franchise_id == "T1"), ["win", "loss", "champion"]] = [0, 1, 1]

    agree = season_changes(plan_season(rows, SETTINGS, {**ESPN_FINAL, "T1": 2, "T2": 1}, platform="espn"), allow_champion=True)
    assert agree["champion_changed"] is True
    assert {f for _w, f in agree["champion_after"]} == {"T2"}

    disagree = season_changes(plan_season(rows, SETTINGS, ESPN_FINAL, platform="espn"), allow_champion=True)
    assert disagree["champion_changed"] is False
    assert {f for _w, f in disagree["champion_after"]} == {"T1"}


def test_non_espn_champions_are_never_rewritten():
    rows = _good_old_boys_2023()
    change = season_changes(plan_season(rows, SETTINGS, ESPN_FINAL, platform="sleeper"), allow_champion=False)

    assert change["champion_changed"] is False


def test_update_statements_write_only_the_repaired_columns_for_one_league():
    rows = _good_old_boys_2023()
    change = season_changes(plan_season(rows, SETTINGS, ESPN_FINAL, platform="espn"), allow_champion=True)
    conn = duckdb.connect()
    conn.execute("CREATE SCHEMA public")
    conn.register("rows", rows)
    conn.execute("CREATE TABLE public.matchup AS SELECT * FROM rows UNION ALL SELECT * REPLACE ('other' AS db_name) FROM rows")

    for stmt in update_statements("gob", "matchup", [change], set(FACT_COLUMNS)):
        assert "db_name = 'gob'" in stmt
        conn.execute(stmt)

    got = conn.execute(
        "SELECT db_name, franchise_id, MAX(placement_rank), MAX(sacko), MAX(champion) FROM public.matchup "
        "WHERE franchise_id IN ('T1', 'T11', 'T12') GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    assert got == [
        ("gob", "T1", 1, 0, 1), ("gob", "T11", 11, 0, 0), ("gob", "T12", 12, 1, 0),
        ("other", "T1", 1, 0, 1), ("other", "T11", 12, 1, 0), ("other", "T12", 11, 0, 0),
    ]
    assert conn.execute("SELECT week FROM public.matchup WHERE db_name = 'gob' AND sacko = 1").fetchall() == [(17,)]
