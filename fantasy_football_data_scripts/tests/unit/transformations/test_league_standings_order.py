"""One shared standings rule for weekly seeds, rank_and_seed and the odds sim.

Matches ESPN's own seeds exactly (full order) on every public season checked:
nau_rfl 2025 (H2H_RECORD, 3 divisions), dad_bods_unite 2022-24 (TOTAL_POINTS_SCORED,
2 divisions). Regression: always_sunny_in_emmitsburg 2026 seeded by wins-then-points,
ignoring ties, its H2H_RECORD tiebreaker and its divisions.
"""

import numpy as np
import pandas as pd

from multi_league.transformations.matchup.modules.playoff_helpers import (
    ESPN_H2H_FIRST_KEYS,
    ESPN_POINTS_FIRST_KEYS,
    DEFAULT_STANDINGS_KEYS,
    league_standings_order,
    seed_indices_from_totals,
    standings_tiebreak_keys,
)


def test_tiebreak_keys_follow_the_league_setting():
    assert standings_tiebreak_keys("espn", "H2H_RECORD") == ESPN_H2H_FIRST_KEYS
    assert standings_tiebreak_keys("espn", "TOTAL_POINTS_SCORED") == ESPN_POINTS_FIRST_KEYS
    assert standings_tiebreak_keys("espn", None) == ESPN_POINTS_FIRST_KEYS
    assert standings_tiebreak_keys("yahoo", "H2H_RECORD") == DEFAULT_STANDINGS_KEYS


def test_a_tie_counts_half_a_win():
    # 6-4-2 (7 wins' worth) ranks with 7-5, above 6-5-1, above 6-6.
    pct = {"a": 7 / 12, "b": 7 / 12, "c": 6.5 / 12, "d": 6 / 12}
    pts = {"a": 100, "b": 200, "c": 900, "d": 999}
    assert league_standings_order(["a", "b", "c", "d"], win_pct=pct, points=pts) == ["b", "a", "c", "d"]


def test_h2h_record_breaks_a_tie_before_points():
    pct = {"kevin": 10 / 12, "brian": 10 / 12}
    pts = {"kevin": 1442.5, "brian": 1384.5}
    h2h = {("brian", "kevin"): (1.0, 1), ("kevin", "brian"): (0.0, 1)}
    assert league_standings_order(["kevin", "brian"], win_pct=pct, points=pts, h2h=h2h,
                                  keys=ESPN_H2H_FIRST_KEYS) == ["brian", "kevin"]
    assert league_standings_order(["kevin", "brian"], win_pct=pct, points=pts, h2h=h2h,
                                  keys=ESPN_POINTS_FIRST_KEYS) == ["kevin", "brian"]


def test_three_way_h2h_needs_equal_meetings_else_falls_to_points():
    pct = {t: 0.5 for t in "abc"}
    pts = {"a": 300, "b": 200, "c": 100}
    uneven = {("c", "a"): (1.0, 1), ("a", "c"): (0.0, 1)}            # b never met anyone
    assert league_standings_order(list("abc"), win_pct=pct, points=pts, h2h=uneven,
                                  keys=ESPN_H2H_FIRST_KEYS) == ["a", "b", "c"]
    even = {("c", "a"): (1.0, 1), ("a", "c"): (0.0, 1), ("c", "b"): (1.0, 1), ("b", "c"): (0.0, 1),
            ("b", "a"): (1.0, 1), ("a", "b"): (0.0, 1)}
    assert league_standings_order(list("abc"), win_pct=pct, points=pts, h2h=even,
                                  keys=ESPN_H2H_FIRST_KEYS) == ["c", "b", "a"]


def test_division_winners_take_the_top_seeds():
    pct = {"kevin": 10 / 12, "brian": 10 / 12, "maurice": 8 / 12, "tyler": 7 / 12, "justin": 6.5 / 12}
    pts = {"kevin": 1442, "brian": 1384, "maurice": 1357, "tyler": 1175, "justin": 1150}
    div = {"kevin": "2", "brian": "2", "maurice": "0", "tyler": "1", "justin": "1"}
    h2h = {("brian", "kevin"): (1.0, 1), ("kevin", "brian"): (0.0, 1)}
    assert league_standings_order(sorted(pct), win_pct=pct, points=pts, h2h=h2h, keys=ESPN_H2H_FIRST_KEYS,
                                  divisions=div) == ["brian", "maurice", "tyler", "kevin", "justin"]


def test_odds_sim_breaks_ties_by_h2h_from_real_and_simulated_games():
    # Teams 0 and 1 tie on wins in both sims; real H2H is 1-1, the simulated
    # final game decides it: sim 0 team 0 wins it, sim 1 team 1 wins it.
    wins = np.array([[9.0, 9.0, 5.0], [9.0, 9.0, 5.0]])
    points = np.array([[1000.0, 1100.0, 900.0], [1000.0, 1100.0, 900.0]])
    seeds = seed_indices_from_totals(
        wins, points, "record", tiebreak_keys=ESPN_H2H_FIRST_KEYS, games=np.array([12, 12, 12]),
        h2h_base={(0, 1): (1.0, 2), (1, 0): (1.0, 2)},
        future_games=(np.array([[0], [0]]), np.array([[1], [1]]), np.array([[1.0], [0.0]])),
    )
    assert seeds[0].tolist()[:2] == [0, 1]
    assert seeds[1].tolist()[:2] == [1, 0]


def test_odds_job_loads_the_league_rule_inputs():
    """The odds job selects a fixed column list; without platform/division_id the sim
    never saw ESPN divisions or tiebreaks (7e0aea3 passed tests but never ran in prod)."""
    import inspect
    import re

    from multi_league.transformations.matchup import playoff_odds_import as poi

    source = inspect.getsource(poi)
    block = re.search(r"_needed_matchup = \[(.*?)\]", source, re.S).group(1)
    for column in ("platform", "division_id", "opponent_points", "opponent_franchise_id", "tie"):
        assert f'"{column}"' in block, column
