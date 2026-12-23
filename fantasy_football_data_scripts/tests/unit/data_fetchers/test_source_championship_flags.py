"""Regression tests for source matchup championship-game attribution."""

from multi_league.data_fetchers.fleaflicker.fleaflicker_matchups import rows_for_game
from multi_league.data_fetchers.mfl.mfl_matchups import rows_for_week


def _mfl_side(fid: str, score: str, result: str) -> dict:
    return {"id": fid, "score": score, "result": result}


def test_mfl_marks_every_game_in_the_championship_bracket():
    rows = rows_for_week(
        {
            "matchup": [
                {
                    "regularSeason": "0",
                    "franchise": [
                        _mfl_side("1", "120", "W"),
                        _mfl_side("2", "100", "L"),
                    ],
                },
            ],
        },
        year=2003,
        week=16,
        league_id="season-league",
        seed_league_id="season-league",
        team_lookup={},
        last_reg_week=14,
        champ_pairs={(16, frozenset({"1", "2"}))},
    )

    assert len(rows) == 2
    assert {row["is_championship"] for row in rows} == {True}
    assert {row["is_consolation"] for row in rows} == {False}


def test_mfl_does_not_mark_consolation_game_as_championship():
    rows = rows_for_week(
        {
            "matchup": [
                {
                    "regularSeason": "0",
                    "franchise": [
                        _mfl_side("3", "90", "W"),
                        _mfl_side("4", "80", "L"),
                    ],
                },
            ],
        },
        year=2003,
        week=16,
        league_id="season-league",
        seed_league_id="season-league",
        team_lookup={},
        last_reg_week=14,
        champ_pairs={(16, frozenset({"1", "2"}))},
    )

    assert {row["is_championship"] for row in rows} == {False}
    assert {row["is_consolation"] for row in rows} == {True}


def test_fleaflicker_string_false_is_not_truthy_and_title_game_is_explicit():
    rows = rows_for_game(
        {
            "id": "game-1",
            "away": {"id": "1", "owners": [{"id": "a"}], "name": "A"},
            "home": {"id": "2", "owners": [{"id": "b"}], "name": "B"},
            "awayScore": {"score": 110},
            "homeScore": {"score": 100},
            "awayResult": "WIN",
            "homeResult": "LOSE",
            "isPlayoffs": "true",
            "isConsolation": "false",
        },
        year=2003,
        week=16,
        league_id="league",
        team_lookup={},
    )

    assert len(rows) == 2
    assert {row["is_playoffs"] for row in rows} == {True}
    assert {row["is_consolation"] for row in rows} == {False}
    assert {row["is_championship"] for row in rows} == {True}


def test_fleaflicker_skips_a_game_it_never_scored():
    """fleaflicker_public_311150 2010 wk16: listed after the season ended, 0-0, no result."""
    unplayed = {
        "id": "g", "away": {"id": "1", "name": "A"}, "home": {"id": "2", "name": "B"},
        "awayScore": {"score": {"formatted": "0"}, "yetToPlay": 20},
        "homeScore": {"score": {"formatted": "0"}, "yetToPlay": 20},
        "isFinalScore": None, "isPlayoffs": True,
    }
    assert rows_for_game(unplayed, year=2010, week=16, league_id="l", team_lookup={}) == []
    played_tie = dict(unplayed, isFinalScore=True, awayResult="TIE", homeResult="TIE")
    assert len(rows_for_game(played_tie, year=2010, week=16, league_id="l", team_lookup={})) == 2


def test_playoff_outcomes_keep_boolean_title_flags_boolean():
    """A 1 among Fleaflicker's booleans made a mixed column DuckDB refused to save."""
    from multi_league.core.canonical_matchup import apply_playoff_outcomes

    def side(team, opp, week, pts, opp_pts):
        return {"franchise_id": team, "opponent_franchise_id": opp, "week": week, "team_points": pts,
                "win": int(pts > opp_pts), "loss": int(pts < opp_pts), "is_playoffs": True,
                "is_consolation": False, "is_championship": False}

    rows = [side("A", "B", 15, 100, 90), side("B", "A", 15, 90, 100)]
    apply_playoff_outcomes(rows)
    assert {type(r["is_championship"]) for r in rows} == {bool}
    assert [r["champion"] for r in rows] == [1, 0]
