"""Divisions change playoff seeds only where the league's rule says they do.

Every platform can have divisions; whether they move seeds differs:
- ESPN: division winners always take the top seeds.
- Sleeper: division winners always take the top seeds (support article "How do
  playoff teams get determined?"; 2025 brackets agree).
- Yahoo: the commissioner chooses winners-first, winners-qualify (seeded by
  overall record) or ignored; the API does not say which, so it is read from the
  league's own finished seasons (which teams made the field and got byes).
"""

import duckdb
import pandas as pd

from multi_league.data_fetchers.sleeper.sleeper_matchups import _sleeper_division_id
from multi_league.transformations.matchup.modules.playoff_bracket.bracket_tracer import _division_seeds
from multi_league.transformations.matchup.modules.playoff_helpers import (
    DEFAULT_STANDINGS_KEYS,
    DIVISION_WINNERS_FIRST,
    DIVISION_WINNERS_QUALIFY,
    DIVISIONS_IGNORED,
    apply_division_seeding,
    division_seeding_mode,
    infer_division_seeding_mode,
    league_standings_order,
    registered_division_seeding_history,
    season_division_evidence,
    seed_indices_from_totals,
    seeding_divisions,
)

DIVISIONS = {"a": "1", "b": "1", "c": "1", "d": "2", "e": "2", "f": "2"}
WINS = {"a": 5, "b": 4, "c": 3, "d": 2, "e": 1, "f": 0}  # d wins division 2 with the 4th-best record


def _season(year, field, byes=(), platform="yahoo", wins=WINS, divisions=DIVISIONS):
    """A finished season: 5 regular weeks, then week 6 (first playoff round) and week 7."""
    rows = []
    for team, won in wins.items():
        for week in range(1, 6):
            win = week <= won
            rows.append(dict(year=year, week=week, franchise_id=team, opponent_franchise_id="x",
                             team_points=100.0 if win else 90.0, opponent_points=95.0,
                             division_id=divisions[team], is_playoffs=0, platform=platform))
    for team in field:
        if team not in byes:
            rows.append(dict(year=year, week=6, franchise_id=team, opponent_franchise_id="x",
                             team_points=100.0, opponent_points=95.0, division_id=divisions[team],
                             is_playoffs=1, platform=platform))
        rows.append(dict(year=year, week=7, franchise_id=team, opponent_franchise_id="x",
                         team_points=100.0, opponent_points=95.0, division_id=divisions[team],
                         is_playoffs=1, platform=platform))
    return pd.DataFrame(rows)


def test_platform_rules():
    assert division_seeding_mode("espn") == DIVISION_WINNERS_FIRST
    assert division_seeding_mode("sleeper") == DIVISION_WINNERS_FIRST
    assert division_seeding_mode("fleaflicker") == DIVISIONS_IGNORED
    assert division_seeding_mode(None) == DIVISIONS_IGNORED


def test_divisions_apply_only_where_the_rule_uses_them():
    frame = pd.DataFrame([{"franchise_id": t, "division_id": d} for t, d in DIVISIONS.items()])
    assert seeding_divisions(frame.assign(platform="sleeper")) == DIVISIONS
    assert seeding_divisions(frame.assign(platform="espn")) == DIVISIONS
    # Yahoo needs its league's own mode; without one divisions do not move seeds.
    assert seeding_divisions(frame.assign(platform="yahoo")) is None
    assert seeding_divisions(frame.assign(platform="yahoo"), mode=DIVISION_WINNERS_FIRST) == DIVISIONS
    assert seeding_divisions(frame.assign(platform="yahoo"), mode=DIVISIONS_IGNORED) is None
    # One division (ESPN "0" for every team) is not a division league.
    assert seeding_divisions(frame.assign(platform="espn", division_id="0")) is None


def test_the_three_modes_order_a_season():
    order = list("abcdef")
    assert apply_division_seeding(order, DIVISIONS, DIVISION_WINNERS_FIRST, 4) == list("adbcef")
    # Winners qualify: d is already in a 4-team field, so seeds stay overall.
    assert apply_division_seeding(order, DIVISIONS, DIVISION_WINNERS_QUALIFY, 4) == list("abcdef")
    # 3-team field: d replaces c, the field stays in overall order.
    assert apply_division_seeding(order, DIVISIONS, DIVISION_WINNERS_QUALIFY, 3) == list("abdcef")
    assert apply_division_seeding(order, DIVISIONS, DIVISIONS_IGNORED, 3) == order
    pct = {t: w / 5 for t, w in WINS.items()}
    pts = {t: 0.0 for t in WINS}
    assert league_standings_order(order, win_pct=pct, points=pts, keys=DEFAULT_STANDINGS_KEYS,
                                  divisions=DIVISIONS, division_mode=DIVISION_WINNERS_QUALIFY,
                                  playoff_slots=3) == list("abdcef")


def test_simulated_seeds_follow_the_mode():
    wins = [[5, 4, 3, 2, 1, 0]]
    points = [[0] * 6]
    codes = [DIVISIONS[t] for t in "abcdef"]
    first = seed_indices_from_totals(wins, points, divisions=codes, division_mode=DIVISION_WINNERS_FIRST)
    qualify = seed_indices_from_totals(wins, points, divisions=codes, division_mode=DIVISION_WINNERS_QUALIFY,
                                       playoff_slots=3)
    ignored = seed_indices_from_totals(wins, points, divisions=codes, division_mode=DIVISIONS_IGNORED)
    assert first[0].tolist() == [0, 3, 1, 2, 4, 5]
    assert qualify[0].tolist() == [0, 1, 3, 2, 4, 5]
    assert ignored[0].tolist() == [0, 1, 2, 3, 4, 5]


def test_a_finished_season_says_which_modes_it_allows():
    # Byes went to the two division winners although b had the 2nd-best record.
    assert season_division_evidence(_season(2024, "abcd", byes="ad")) == {DIVISION_WINNERS_FIRST}
    # Byes by overall record; d (a division winner) only made it on record.
    assert season_division_evidence(_season(2024, "abcd", byes="ab")) == {DIVISION_WINNERS_QUALIFY, DIVISIONS_IGNORED}
    # 3-team field without d: the division winner was left out.
    assert season_division_evidence(_season(2024, "abc")) == {DIVISIONS_IGNORED}
    # 3-team field with d and byes by record: winners qualify, seeded overall.
    assert season_division_evidence(_season(2024, "abd", byes="ab")) == {DIVISION_WINNERS_QUALIFY}
    # A season that cannot tell them apart allows every mode.
    no_divisions = {t: "1" for t in WINS}
    assert len(season_division_evidence(_season(2024, "abcd", byes="ab", divisions=no_divisions))) == 3


def test_a_yahoo_league_mode_comes_from_its_own_seasons():
    winners_first = _season(2024, "abcd", byes="ad")
    ignored = _season(2025, "abc")
    # In-progress 2026 inherits the nearest season that decides it.
    assert division_seeding_mode("yahoo", history=winners_first, year=2026) == DIVISION_WINNERS_FIRST
    assert division_seeding_mode("yahoo", history=ignored, year=2026) == DIVISIONS_IGNORED
    # The league changed its setting: the nearest season wins.
    both = pd.concat([winners_first, ignored])
    assert infer_division_seeding_mode(both, 2026) == DIVISIONS_IGNORED
    assert infer_division_seeding_mode(both, 2023) == DIVISION_WINNERS_FIRST
    # Two seasons together pin winners-qualify (one rules out ignored, one winners-first).
    qualify = pd.concat([_season(2023, "abcd", byes="ab"), _season(2024, "abd")])
    assert infer_division_seeding_mode(qualify, 2026) == DIVISION_WINNERS_QUALIFY
    # Seasons on another platform say nothing about the Yahoo setting (the_league moved ESPN -> Yahoo).
    espn_era = _season(2024, "abc", platform="espn")
    assert division_seeding_mode("yahoo", history=espn_era, year=2026) == DIVISION_WINNERS_FIRST


def test_sleeper_divisions_only_when_the_league_has_them():
    roster = {"roster_id": 1, "settings": {"division": 2}}
    assert _sleeper_division_id(roster, 2) == "2"
    # Rosters keep an old division number after the league turns divisions off.
    assert _sleeper_division_id(roster, 0) is None
    assert _sleeper_division_id(roster, None) is None
    assert _sleeper_division_id({"settings": {}}, 2) is None


def test_bracket_tracer_seeds_sleeper_division_winners_first():
    conn = duckdb.connect()
    frame = _season(2025, "abcd", byes="ad", platform="sleeper")
    conn.register("frame", frame)
    conn.execute("CREATE TABLE matchup AS SELECT * FROM frame")
    record_seeds = {t: i for i, t in enumerate("abcdef", start=1)}
    assert _division_seeds(conn, "matchup", 2025, "franchise_id", record_seeds, 4, 6) == {
        "a": 1, "d": 2, "b": 3, "c": 4, "e": 5, "f": 6,
    }
    # A Yahoo league whose own seasons seed by overall record keeps the record order.
    conn.execute("DELETE FROM matchup")
    conn.register("yahoo_frame", pd.concat([_season(2024, "abc"), _season(2025, "abc")]))
    conn.execute("INSERT INTO matchup SELECT * FROM yahoo_frame")
    assert _division_seeds(conn, "matchup", 2025, "franchise_id", record_seeds, 3, 6) == record_seeds


def test_a_refresh_reads_the_same_history_a_full_import_does():
    """kmffl 2026 (Joe 12-15): the active-season refresh holds past seasons out of its
    transforms, so the mode came from 2026 alone, fell back to winners-first, and
    seeded division winner Jason 2nd ahead of Eleff. Its history says record seeding."""
    past = _season(2025, "abcd", byes="ab")  # rules out winners-first
    active = _season(2026, "abcd")  # an in-progress season decides nothing
    full_import = division_seeding_mode("yahoo", history=pd.concat([past, active]), year=2026)
    assert full_import != DIVISION_WINNERS_FIRST

    assert division_seeding_mode("yahoo", history=active, year=2026) == DIVISION_WINNERS_FIRST  # the old refresh view
    with registered_division_seeding_history(past):
        assert division_seeding_mode("yahoo", history=active, year=2026) == full_import
        # Registered rows only add missing seasons; the caller's own seasons win.
        assert division_seeding_mode("yahoo", history=pd.concat([past, active]), year=2026) == full_import
        # Platform rules are untouched.
        assert division_seeding_mode("espn", history=active, year=2026) == DIVISION_WINNERS_FIRST
    # The registration ends with the block.
    assert division_seeding_mode("yahoo", history=active, year=2026) == DIVISION_WINNERS_FIRST

    # A league whose history proves winners-first keeps it in a refresh too.
    with registered_division_seeding_history(_season(2025, "abcd", byes="ad")):
        assert division_seeding_mode("yahoo", history=active, year=2026) == DIVISION_WINNERS_FIRST


def test_the_playoff_sim_shares_the_one_division_seeding_registry():
    """playoff_odds_import imported playoff_helpers as transformations.matchup...,
    a second module copy with its own registry, so the refresh sims kept seeding
    kmffl's division winner Jason into the bye after the seeds were fixed."""
    from multi_league.transformations.matchup import playoff_odds_import
    from multi_league.transformations.matchup.modules import playoff_helpers

    assert playoff_odds_import.division_seeding_mode is playoff_helpers.division_seeding_mode
    active = _season(2026, "abcd")
    with registered_division_seeding_history(_season(2025, "abcd", byes="ab")):
        playoff_odds_import._DIVISION_MODE_CACHE.clear()
        assert playoff_odds_import._season_division_mode(active, active, 2026) != DIVISION_WINNERS_FIRST
    playoff_odds_import._DIVISION_MODE_CACHE.clear()

