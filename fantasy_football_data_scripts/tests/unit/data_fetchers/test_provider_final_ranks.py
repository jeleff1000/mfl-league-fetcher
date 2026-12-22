"""Each platform's own final standings -> provider_final_rank."""

from __future__ import annotations

import pandas as pd

from multi_league.data_fetchers.espn.espn_api_client import ESPNAPIClient
from multi_league.data_fetchers.espn.espn_matchups import _attach_provider_final_rank
from multi_league.data_fetchers.sleeper.playoff_utils import bracket_final_ranks
from multi_league.data_fetchers.yahoo.yahoo_final_ranks import final_ranks_from_standings

# --------------------------------------------------------------------------- ESPN


class _FakeEspn(ESPNAPIClient):
    def __init__(self, teams):
        self._teams = teams
        self.calls = 0

    def get_raw_league(self, year, views="mSettings", **extra):
        self.calls += 1
        return {"teams": self._teams}


def test_espn_final_rank_and_seed_share_one_team_request():
    client = _FakeEspn([
        {"id": 3, "playoffSeed": 11, "rankCalculatedFinal": 11},
        {"id": 7, "playoffSeed": 12, "rankCalculatedFinal": 12},
    ])

    assert client.get_raw_team_playoff_seed_map(2023) == {3: 11, 7: 12}
    assert client.get_raw_team_final_rank_map(2023) == {3: 11, 7: 12}
    assert client.calls == 1


def test_espn_final_rank_is_empty_until_the_season_is_final():
    client = _FakeEspn([{"id": 3, "playoffSeed": 4, "rankCalculatedFinal": 0}])

    assert client.get_raw_team_final_rank_map(2026) == {}


def test_espn_rows_carry_provider_final_rank_by_team_key():
    client = _FakeEspn([{"id": 3, "rankCalculatedFinal": 11}, {"id": 7, "rankCalculatedFinal": 12}])
    df = pd.DataFrame({"team_key": ["3", "7", "9"], "week": [17, 17, 17]})

    out = _attach_provider_final_rank(df, client, 2023)

    assert out["provider_final_rank"].tolist()[:2] == [11, 12]
    assert pd.isna(out["provider_final_rank"].iloc[2])


# --------------------------------------------------------------------------- Sleeper

# farmersonly_com 2025 (Sleeper): 10 teams, 6-team winners bracket, 4-team toilet bowl.
# Roster 1..10; toilet bowl teams 7, 8, 9, 10 with the real scores.
WINNERS = [
    {"r": 1, "m": 1, "t1": 4, "t2": 5, "w": 5, "l": 4},
    {"r": 1, "m": 2, "t1": 3, "t2": 6, "w": 3, "l": 6},
    {"r": 2, "m": 3, "t1": 1, "t2": 5, "w": 5, "l": 1},
    {"r": 2, "m": 4, "t1": 2, "t2": 3, "w": 2, "l": 3},
    {"r": 2, "m": 5, "t1": 4, "t2": 6, "w": 4, "l": 6, "p": 5},
    {"r": 3, "m": 6, "t1": 5, "t2": 2, "w": 2, "l": 5, "p": 1},
    {"r": 3, "m": 7, "t1": 1, "t2": 3, "w": 1, "l": 3, "p": 3},
]
TOILET = [
    {"r": 1, "m": 1, "t1": 7, "t2": 8, "w": 7, "l": 8},  # 7 scored 116.59 < 135.00: lower scorer advances
    {"r": 1, "m": 2, "t1": 9, "t2": 10, "w": 10, "l": 9},  # 10 scored 100.81 < 117.34
    {"r": 2, "m": 3, "t1": 7, "t2": 10, "w": 10, "l": 7, "p": 1},  # 10 scored 106.25 < 122.36 -> last
    {"r": 2, "m": 4, "t1": 8, "t2": 9, "w": 8, "l": 9, "p": 3},  # 8 scored 97.99 < 99.79
]
TOILET_POINTS = {
    (1, 7): 116.59, (1, 8): 135.00, (1, 9): 117.34, (1, 10): 100.81,
    (2, 7): 122.36, (2, 10): 106.25, (2, 8): 97.99, (2, 9): 99.79,
}


def _points(table):
    return lambda rnd, a, b: (table.get((rnd, a)), table.get((rnd, b)))


def test_sleeper_toilet_bowl_puts_its_final_winner_last():
    ranks = bracket_final_ranks(WINNERS, TOILET, 10, _points(TOILET_POINTS))

    assert ranks == {2: 1, 5: 2, 1: 3, 3: 4, 4: 5, 6: 6, 9: 7, 8: 8, 7: 9, 10: 10}


def test_sleeper_winners_advance_consolation_places_from_seventh_down():
    # Same games, but Sleeper's w is the higher scorer: a consolation bracket for 7th.
    consolation = [
        {"r": 1, "m": 1, "t1": 7, "t2": 8, "w": 8, "l": 7},
        {"r": 1, "m": 2, "t1": 9, "t2": 10, "w": 9, "l": 10},
        {"r": 2, "m": 3, "t1": 8, "t2": 9, "w": 9, "l": 8, "p": 1},
        {"r": 2, "m": 4, "t1": 7, "t2": 10, "w": 7, "l": 10, "p": 3},
    ]
    points = dict(TOILET_POINTS)
    points.update({(2, 8): 97.99, (2, 9): 99.79})

    ranks = bracket_final_ranks(WINNERS, consolation, 10, _points(points))

    assert {k: v for k, v in ranks.items() if v > 6} == {9: 7, 8: 8, 7: 9, 10: 10}


def test_sleeper_ranks_wait_for_the_championship():
    undecided = [dict(m) for m in WINNERS]
    undecided[5] = {**undecided[5], "w": None, "l": None}

    assert bracket_final_ranks(undecided, TOILET, 10, _points(TOILET_POINTS)) == {}


def test_sleeper_losers_bracket_without_readable_scores_is_left_to_the_tracer():
    ranks = bracket_final_ranks(WINNERS, TOILET, 10, lambda *_: None)

    assert set(ranks) == {1, 2, 3, 4, 5, 6}


def test_sleeper_conflicting_places_are_dropped():
    clash = [dict(m) for m in WINNERS] + [{"r": 3, "m": 8, "t1": 2, "t2": 4, "w": 4, "l": 2, "p": 5}]

    assert bracket_final_ranks(clash, [], 10, _points({})) == {}


# --------------------------------------------------------------------------- Yahoo


def _standings(finished, ranks):
    teams = {str(i): {"team": [[{"team_key": key}], {"team_standings": {"rank": rank}}]} for i, (key, rank) in enumerate(ranks.items())}
    teams["count"] = len(ranks)
    return {"fantasy_content": {"league": [{"is_finished": finished}, {"standings": [{"teams": teams}]}]}}


def test_yahoo_final_ranks_only_once_the_season_is_finished():
    ranks = {"449.l.1.t.1": 1, "449.l.1.t.2": 12}

    assert final_ranks_from_standings(_standings(1, ranks)) == ranks
    assert final_ranks_from_standings(_standings(None, ranks)) == {}


def test_yahoo_shared_ranks_are_not_a_final_order():
    assert final_ranks_from_standings(_standings(1, {"a": 3, "b": 3})) == {}
