"""The weekly worker must never apply exploratory full-import stop rules."""

from types import SimpleNamespace

import pytest

from multi_league.data_fetchers.sleeper.sleeper_matchups import SleeperMatchupFetcher
from multi_league.data_fetchers.sleeper.sleeper_rosters import SleeperRosterFetcher
from multi_league.data_fetchers.sleeper.sleeper_schedules import SleeperScheduleFetcher


def _context():
    return SimpleNamespace(get_league_id_for_year=lambda year: "played-league")


def test_explicit_matchup_scope_reaches_later_week_after_three_empty_responses(monkeypatch):
    fetcher = SleeperMatchupFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})
    monkeypatch.setattr(fetcher, "_calculate_derived_metrics", lambda frame: frame)
    monkeypatch.setattr(
        fetcher, "fetch_matchups_for_week",
        lambda league_id, year, week, roster_map: (
            [{"year": year, "week": week, "manager": "A", "team_key": "1", "team_points": 100.0}]
            if week == 17 else []
        ),
    )

    result = fetcher.fetch_matchups_for_year(2025, weeks=[14, 15, 16, 17])

    assert result["week"].tolist() == [17]


def test_explicit_matchup_scope_propagates_failed_week_request(monkeypatch):
    fetcher = SleeperMatchupFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})

    def response(league_id, year, week, roster_map):
        if week == 16:
            raise RuntimeError("provider timeout")
        return []

    monkeypatch.setattr(fetcher, "fetch_matchups_for_week", response)

    with pytest.raises(RuntimeError, match="provider timeout"):
        fetcher.fetch_matchups_for_year(2025, weeks=[15, 16, 17])


def test_historical_matchup_scan_reaches_scored_week_after_zero_score_opening(monkeypatch):
    """A migrated Sleeper league may preserve zero-score placeholder weeks."""
    fetcher = SleeperMatchupFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})
    monkeypatch.setattr(fetcher, "_get_season_week_bounds", lambda league_id, year: (1, 7))
    monkeypatch.setattr(fetcher, "_calculate_derived_metrics", lambda frame: frame)
    monkeypatch.setattr(
        fetcher,
        "fetch_matchups_for_week",
        lambda league_id, year, week, roster_map: [
            {"year": year, "week": week, "manager": "A", "team_key": "1", "team_points": 100.0 if week == 7 else 0.0}
        ],
    )

    result = fetcher.fetch_matchups_for_year(2021)

    assert result["week"].tolist() == [7]


def test_historical_roster_scan_reaches_scored_week_after_zero_score_opening(monkeypatch):
    """Roster extraction must use the same zero-score rule as matchup extraction."""
    fetcher = SleeperRosterFetcher(
        _context(),
        client=SimpleNamespace(get_league_rosters=lambda _league_id: []),
        player_cache=SimpleNamespace(refresh_if_stale=lambda _client: None),
    )
    monkeypatch.setattr(fetcher, "_get_league_settings", lambda league_id: {})
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id, year, db=None: {})
    monkeypatch.setattr(
        fetcher,
        "fetch_week_rosters",
        lambda league_id, year, week, roster_map, roster_positions, taxi_by_roster, reserve_by_roster: [
            {"year": year, "week": week, "manager": "A", "sleeper_player_id": "p1", "points": 100.0 if week == 7 else 0.0}
        ] if week <= 7 else [],
    )

    result = fetcher.fetch_season_rosters(2021)

    assert result["week"].tolist() == [7]


def test_historical_roster_scan_reaches_week_7_after_playerless_opening_weeks(monkeypatch):
    """stumblin_bumblin_and_fumblin 2021: weeks 1-6 are provider rows with no players."""
    fetcher = SleeperRosterFetcher(
        _context(),
        client=SimpleNamespace(
            get_league_rosters=lambda _league_id: [],
            get_league_matchups=lambda _league_id, week: [{"roster_id": 1, "players": None}] if week <= 7 else [],
        ),
        player_cache=SimpleNamespace(refresh_if_stale=lambda _client: None),
    )
    monkeypatch.setattr(fetcher, "_get_league_settings", lambda league_id: {})
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id, year, db=None: {})
    monkeypatch.setattr(
        fetcher,
        "fetch_week_rosters",
        lambda league_id, year, week, roster_map, roster_positions, taxi_by_roster, reserve_by_roster: [
            {"year": year, "week": week, "manager": "A", "sleeper_player_id": "p1", "points": 100.0}
        ] if week == 7 else [],
    )

    assert fetcher.fetch_season_rosters(2021)["week"].tolist() == [7]


def test_explicit_schedule_scope_reaches_later_week_after_three_empty_responses(monkeypatch):
    fetcher = SleeperScheduleFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})
    monkeypatch.setattr(
        fetcher, "fetch_schedule_for_week",
        lambda league_id, year, week, roster_map: (
            [{"year": year, "week": week, "manager": "A"}] if week == 17 else []
        ),
    )

    result = fetcher.fetch_schedule_for_year(2025, weeks=[14, 15, 16, 17])

    assert result["week"].tolist() == [17]


def test_explicit_schedule_scope_propagates_failed_week_request(monkeypatch):
    fetcher = SleeperScheduleFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})

    def response(league_id, year, week, roster_map):
        if week == 16:
            raise RuntimeError("provider timeout")
        return []

    monkeypatch.setattr(fetcher, "fetch_schedule_for_week", response)

    with pytest.raises(RuntimeError, match="provider timeout"):
        fetcher.fetch_schedule_for_year(2025, weeks=[15, 16, 17])


def test_schedule_rows_carry_both_provider_team_identities(monkeypatch):
    client = SimpleNamespace(
        get_league_matchups=lambda league_id, week: [
            {"roster_id": 1, "matchup_id": 1, "points": 101.0},
            {"roster_id": 2, "matchup_id": 1, "points": 99.0},
        ]
    )
    fetcher = SleeperScheduleFetcher(_context(), client=client)
    monkeypatch.setattr(
        fetcher,
        "_get_playoff_structure",
        lambda league_id: {"playoff_week_start": 15, "playoff_teams": 6},
    )
    roster_map = {
        1: {"manager_name": "A", "manager_guid": "owner-a", "team_name": "Alpha"},
        2: {"manager_name": "B", "manager_guid": "owner-b", "team_name": "Beta"},
    }

    rows = fetcher.fetch_schedule_for_week("league", 2026, 3, roster_map)

    assert rows[0]["team_key"] == "1"
    assert rows[0]["opponent_team_key"] == "2"
    assert rows[0]["manager_guid"] == "owner-a"
    assert rows[0]["opponent_guid"] == "owner-b"
    assert rows[1]["team_key"] == "2"
    assert rows[1]["opponent_team_key"] == "1"


def test_schedule_keys_do_not_collapse_two_rosters_owned_by_one_manager(monkeypatch):
    """Raw provider staging must remain team-keyed until identity enrichment."""
    client = SimpleNamespace(
        get_league_matchups=lambda league_id, week: [
            {"roster_id": 1, "matchup_id": 1, "points": 101.0},
            {"roster_id": 3, "matchup_id": 1, "points": 99.0},
            {"roster_id": 2, "matchup_id": 2, "points": 110.0},
            {"roster_id": 4, "matchup_id": 2, "points": 90.0},
        ]
    )
    fetcher = SleeperScheduleFetcher(_context(), client=client)
    monkeypatch.setattr(
        fetcher,
        "_get_playoff_structure",
        lambda league_id: {"playoff_week_start": 15, "playoff_teams": 6},
    )
    roster_map = {
        1: {"manager_name": "Shared Owner", "manager_guid": "owner-shared", "team_name": "Alpha"},
        2: {"manager_name": "Shared Owner", "manager_guid": "owner-shared", "team_name": "Bravo"},
        3: {"manager_name": "Opponent One", "manager_guid": "owner-one", "team_name": "Charlie"},
        4: {"manager_name": "Opponent Two", "manager_guid": "owner-two", "team_name": "Delta"},
    }

    rows = fetcher.fetch_schedule_for_week("league", 2026, 3, roster_map)

    assert len(rows) == 4
    assert len({row["manager_week"] for row in rows}) == 4
    assert {
        row["manager_week"] for row in rows if row["manager"] == "Shared Owner"
    } == {"1_2026_3", "2_2026_3"}


def test_matchup_keys_do_not_collapse_two_rosters_owned_by_one_manager(monkeypatch):
    """Matchup staging has the same provider-key requirement as schedule staging."""
    fetcher = SleeperMatchupFetcher(_context(), client=object())
    monkeypatch.setattr(fetcher, "_get_roster_mappings", lambda league_id: {})
    monkeypatch.setattr(fetcher, "_calculate_derived_metrics", lambda frame: frame)
    monkeypatch.setattr(
        fetcher,
        "fetch_matchups_for_week",
        lambda league_id, year, week, roster_map: [
            {"year": year, "week": week, "manager": "Shared Owner", "team_key": "1", "team_points": 100.0},
            {"year": year, "week": week, "manager": "Shared Owner", "team_key": "2", "team_points": 90.0},
        ],
    )

    result = fetcher.fetch_matchups_for_year(2026, weeks=[3])

    assert result["manager_week"].tolist() == ["1_2026_3", "2_2026_3"]
