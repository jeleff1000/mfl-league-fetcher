"""Only a verified captured pair graph can bridge post-enrichment name changes."""
from __future__ import annotations

import pandas as pd
import pytest

from multi_league.core.league_refresh import RefreshScopeError, resolve_active_schedule_franchise_ids


class LocalDB:
    league_name = "league_a"

    def __init__(self, identities):
        self.identities = identities

    def table_exists(self, name):
        return name == "matchup"

    def read_table(self, name, year=None):
        return self.identities.copy()


def captured_schedule():
    from multi_league.data_fetchers.yahoo.yahoo_schedules import _derive_schedule_df_from_matchup_df

    matchup = pd.DataFrame({
        "year": [2026, 2026], "week": [1, 1], "team_key": ["1", "2"],
        "manager": ["Alex", "Blair"], "manager_guid": ["--hidden--", "--hidden--"],
        "opponent": ["Blair", "Alex"], "opponent_guid": ["--hidden--", "--hidden--"],
        "team_name": ["Team A", "Team B"], "franchise_id": ["old-a", "old-b"],
    })
    # The real Yahoo schedule projection applies saved aliases to the own
    # manager only. First resolution can still use the played manager names.
    schedule = _derive_schedule_df_from_matchup_df(
        matchup, 2026, {"Alex": "Preferred A", "Blair": "Preferred B"},
    )
    schedule = resolve_active_schedule_franchise_ids(LocalDB(matchup), schedule, active_year=2026)
    assert schedule.opponent_franchise_id.tolist() == ["old-b", "old-a"]
    schedule["db_name"] = "league_a"
    enriched = matchup.copy()
    enriched["manager"] = ["Preferred A", "Preferred B"]
    enriched["franchise_id"] = ["new-a", "new-b"]
    return schedule, LocalDB(enriched)


def test_captured_yahoo_pairings_survive_aliases_and_canonical_id_changes():
    schedule, db = captured_schedule()
    original = schedule.copy(deep=True)
    result = resolve_active_schedule_franchise_ids(
        db, schedule, active_year=2026, rebind_captured_opponents=True,
    )
    assert result.franchise_id.tolist() == ["new-a", "new-b"]
    assert result.opponent_franchise_id.tolist() == ["new-b", "new-a"]
    pd.testing.assert_frame_equal(schedule, original)


def test_captured_ids_are_not_trusted_by_default():
    schedule, db = captured_schedule()
    with pytest.raises(RefreshScopeError, match="teams=0, opponents=2"):
        resolve_active_schedule_franchise_ids(db, schedule, active_year=2026)


@pytest.mark.parametrize("damage", [
    "missing_reverse", "different_week", "different_year", "different_league",
    "duplicate_edge", "duplicate_own", "unknown_id", "split_old_id", "collapsed_new_id",
    "conflicting_native_opponent", "unknown_native_opponent", "missing_old_id", "missing_week", "self_edge",
])
def test_rebinding_rejects_ambiguous_or_unverified_pair_graphs(damage):
    schedule, db = captured_schedule()
    if damage == "missing_reverse":
        schedule = schedule.iloc[:1].copy()
    elif damage == "different_week":
        schedule.loc[1, "week"] = 2
    elif damage == "different_year":
        schedule.loc[1, "year"] = 2025
    elif damage == "different_league":
        schedule.loc[1, "db_name"] = "league_b"
    elif damage == "duplicate_edge":
        schedule = pd.concat([schedule, schedule.iloc[:1]], ignore_index=True)
    elif damage == "duplicate_own":
        duplicate = schedule.iloc[:1].copy()
        duplicate["opponent_franchise_id"] = "other"
        schedule = pd.concat([schedule, duplicate], ignore_index=True)
    elif damage == "unknown_id":
        schedule.loc[0, "opponent_franchise_id"] = "unmapped"
    elif damage == "split_old_id":
        other_week = schedule.iloc[:1].copy()
        other_week["week"] = 2
        other_week["team_key"] = "2"
        schedule = pd.concat([schedule, other_week], ignore_index=True)
    elif damage == "collapsed_new_id":
        db.identities["franchise_id"] = "merged"
    elif damage == "conflicting_native_opponent":
        schedule.loc[1, "opponent_team_key"] = "2"
    elif damage == "unknown_native_opponent":
        schedule.loc[1, "opponent_team_key"] = "unknown-native-team"
    elif damage == "missing_old_id":
        schedule.loc[1, "franchise_id"] = pd.NA
    elif damage == "missing_week":
        schedule.loc[1, "week"] = float("nan")
    elif damage == "self_edge":
        schedule.loc[0, "opponent_franchise_id"] = "old-a"
    with pytest.raises(RefreshScopeError, match="unresolved canonical schedule identities"):
        resolve_active_schedule_franchise_ids(
            db, schedule, active_year=2026, rebind_captured_opponents=True,
        )


def test_rebinding_does_not_conflate_two_distinct_games_after_a_merge():
    schedule, db = captured_schedule()
    extra = schedule.copy()
    extra["team_key"] = ["3", "4"]
    extra["franchise_id"] = ["old-c", "old-d"]
    extra["opponent_franchise_id"] = ["old-d", "old-c"]
    extra["manager"] = ["Preferred C", "Preferred D"]
    extra["opponent"] = ["Former D", "Former C"]
    schedule = pd.concat([schedule, extra], ignore_index=True)
    identities = db.identities.copy()
    identities["team_key"] = ["3", "4"]
    identities["manager"] = ["Preferred C", "Preferred D"]
    identities["franchise_id"] = ["new-a", "new-d"]
    db.identities = pd.concat([db.identities, identities], ignore_index=True)
    with pytest.raises(RefreshScopeError, match="unresolved canonical schedule identities"):
        resolve_active_schedule_franchise_ids(
            db, schedule, active_year=2026, rebind_captured_opponents=True,
        )


def test_future_tbd_slots_remain_unknown_after_rebinding():
    schedule, db = captured_schedule()
    schedule["week"] = 14
    schedule["opponent"] = "TBD"
    schedule["opponent_franchise_id"] = None
    result = resolve_active_schedule_franchise_ids(
        db, schedule, active_year=2026, rebind_captured_opponents=True,
    )
    assert result.franchise_id.tolist() == ["new-a", "new-b"]
    assert result.opponent_franchise_id.isna().all()


def test_rebinding_preserves_arbitrary_dataframe_indices():
    schedule, db = captured_schedule()
    schedule.index = [42, 42]
    result = resolve_active_schedule_franchise_ids(
        db, schedule, active_year=2026, rebind_captured_opponents=True,
    )
    assert result.opponent_franchise_id.tolist() == ["new-b", "new-a"]
    assert result.index.tolist() == [42, 42]


def test_a_team_sitting_out_a_playoff_week_is_a_bye_not_an_unresolved_game():
    """league_of_extraordinary_gents 2026 wk15: 7-team bracket, no consolation.

    Enrichment gives each team without a playoff game a bye row (no opponent,
    no team key). The refresh derives finished weeks from those rows; a blank
    opponent failed the identity check on every refresh after the first.
    """
    from multi_league.data_fetchers.yahoo.yahoo_schedules import _derive_schedule_df_from_matchup_df

    matchup = pd.DataFrame({
        "year": [2026, 2026, 2026], "week": [15, 15, 15],
        "team_key": ["470.l.1.t.3", "470.l.1.t.6", None],
        "manager": ["Ruben", "Mars", "Nick"],
        "manager_guid": ["g-ruben", "g-mars", None],
        "team_name": ["Darth Raiders", "Hippie", "Globo Gym"],
        "opponent": ["Mars", "Ruben", None],
        "opponent_team_key": ["470.l.1.t.6", "470.l.1.t.3", None],
        "franchise_id": ["f-ruben", "f-mars", "f-nick"],
        "team_points": [151.75, 138.6, None], "opponent_points": [138.6, 151.75, None],
        "is_bye_week": [False, False, True],
    })
    schedule = _derive_schedule_df_from_matchup_df(matchup, 2026, {})
    resolved = resolve_active_schedule_franchise_ids(LocalDB(matchup), schedule, active_year=2026)

    bye = resolved.loc[resolved["manager"].eq("Nick")].iloc[0]
    assert bye["opponent"] == "BYE"
    assert pd.isna(bye["opponent_franchise_id"])
    assert bye["franchise_id"] == "f-nick"
    assert resolved.loc[resolved["manager"].eq("Ruben"), "opponent_franchise_id"].tolist() == ["f-mars"]


def test_a_full_season_refresh_resolves_bye_rows_through_the_refetched_identities():
    """pimps_and_ochos 2026: every week refetched (native ids) + a stored bye row (canonical id)."""
    from multi_league.data_fetchers.yahoo.yahoo_schedules import _derive_schedule_df_from_matchup_df

    matchup = pd.DataFrame({
        "year": [2026] * 5, "week": [14, 14, 15, 15, 15],
        "team_key": ["470.l.1.t.1", "470.l.1.t.2", "470.l.1.t.3", "470.l.1.t.4", None],
        "manager": ["Baker", "Alex", "Neal", "Greg", "Baker"],
        "manager_guid": [None] * 5,
        "team_name": ["The Bakery", "Ladd", "Pickle", "Olave", "The Bakery"],
        "opponent": ["Alex", "Baker", "Greg", "Neal", None],
        "opponent_team_key": ["470.l.1.t.2", "470.l.1.t.1", "470.l.1.t.4", "470.l.1.t.3", None],
        # refetched rows carry the provider-native id; the stored bye row the canonical one
        "franchise_id": ["yh-nick-baker", "yh-nick-alex", "yh-nick-neal", "yh-nick-greg", "74AU42CANON"],
        "is_bye_week": [False, False, False, False, True],
    })
    schedule = _derive_schedule_df_from_matchup_df(matchup, 2026, {})
    resolved = resolve_active_schedule_franchise_ids(
        LocalDB(matchup), schedule, active_year=2026, fetched_weeks=(14, 15),
    )

    bye = resolved.loc[resolved["week"].eq(15) & resolved["manager"].eq("Baker")].iloc[0]
    assert bye["franchise_id"] == "yh-nick-baker"
    assert bye["opponent"] == "BYE"


def test_with_a_ledger_an_unknown_opponent_week_is_left_out_and_the_rest_is_saved():
    from multi_league.core.refresh_gaps import RefreshGaps

    schedule, db = captured_schedule()
    fresh = schedule.copy()
    fresh["opponent"] = ["Somebody Else", "Somebody New"]
    fresh["opponent_franchise_id"] = pd.NA
    second = schedule.assign(week=2, manager=["Alex", "Blair"], opponent=["Blair", "Alex"], opponent_franchise_id=pd.NA)
    db.identities = pd.concat([db.identities, db.identities.assign(week=2)], ignore_index=True)
    db.identities["manager"] = ["Alex", "Blair"] * 2
    db.identities["opponent"] = ["Blair", "Alex"] * 2
    gaps = RefreshGaps()

    result = resolve_active_schedule_franchise_ids(
        db, pd.concat([fresh, second], ignore_index=True), active_year=2026, gaps=gaps,
    )

    assert set(result["week"]) == {2}
    assert result["opponent_franchise_id"].tolist() == ["new-b", "new-a"]
    assert len(gaps) == 1 and "weeks [1]" in gaps[0]


def test_with_a_ledger_a_captured_week_keeps_its_teams_after_enrichment():
    from multi_league.core.refresh_gaps import RefreshGaps

    schedule, db = captured_schedule()
    gaps = RefreshGaps()

    result = resolve_active_schedule_franchise_ids(
        db, schedule.iloc[:1].copy(), active_year=2026, rebind_captured_opponents=True, gaps=gaps,
    )

    assert len(result) == 1 and result["franchise_id"].notna().all() and result["opponent_franchise_id"].notna().all()
    assert len(gaps) == 1
