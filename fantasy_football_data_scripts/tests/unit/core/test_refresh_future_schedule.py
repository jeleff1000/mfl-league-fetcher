"""Future redaction must not turn a complete played season into a failed refresh."""
import pandas as pd
import pytest

from multi_league.core.league_refresh import RefreshScopeError, resolve_active_schedule_franchise_ids


class LocalDB:
    league_name = "league_a"

    def table_exists(self, name):
        return name == "matchup"

    def read_table(self, name, year=None):
        return pd.DataFrame({
            "year": [2026, 2026], "week": [1, 1], "team_key": ["1", "2"],
            "manager_guid": ["owner", "owner"], "manager": ["Preferred A", "Preferred B"],
            "team_name": ["Team A", "Team B"], "franchise_id": ["saved-a", "saved-b"],
        })


def redacted(week=14):
    return pd.DataFrame({
        "year": [2026, 2026], "week": [week, week], "platform": ["yahoo", "yahoo"],
        "manager": ["David", "David"], "opponent": ["David", "David"],
        "team_key": ["", ""], "manager_guid": ["--hidden--", "--hidden--"],
    })


def test_redacted_future_pairing_uses_full_native_inventory_and_saved_aliases():
    result = resolve_active_schedule_franchise_ids(
        LocalDB(), redacted(), active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
    )
    assert result.franchise_id.tolist() == ["saved-a", "saved-b"]
    assert result.manager.tolist() == ["Preferred A", "Preferred B"]
    assert result.team_key.tolist() == ["1", "2"]
    assert result.opponent.eq("TBD").all()
    assert result.opponent_franchise_id.isna().all()
    assert result[["win", "loss", "team_points", "opponent_points"]].isna().all().all()


def test_unknown_pairings_retain_the_provider_owned_week_dates():
    frame = redacted()
    frame["week_start"] = "2026-12-08"
    frame["week_end"] = "2026-12-14"
    result = resolve_active_schedule_franchise_ids(
        LocalDB(), frame, active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
    )
    assert result.week_start.eq("2026-12-08").all()
    assert result.week_end.eq("2026-12-14").all()


def test_missing_sleeper_future_week_keeps_all_real_teams_without_guessing_pairs():
    frame = redacted().iloc[:0].copy()
    frame["platform"] = "sleeper"
    result = resolve_active_schedule_franchise_ids(
        LocalDB(), frame, active_year=2026, future_weeks=(13, 14), expected_team_keys=("1", "2"),
    )
    assert result.groupby("week").franchise_id.nunique().to_dict() == {13: 2, 14: 2}
    assert result.opponent.eq("TBD").all()


def test_redacted_completed_week_remains_a_hard_failure():
    with pytest.raises(RefreshScopeError, match="unresolved canonical"):
        resolve_active_schedule_franchise_ids(
            LocalDB(), redacted(1), active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
        )


@pytest.mark.parametrize("keys", [("1",), ("1", "3"), ("1", "1")])
def test_future_padding_requires_exact_unique_native_inventory(keys):
    with pytest.raises(RefreshScopeError, match="inventory"):
        resolve_active_schedule_franchise_ids(
            LocalDB(), redacted(), active_year=2026, future_weeks=(14,), expected_team_keys=keys,
        )


def test_unknown_explicit_provider_team_is_not_treated_as_redaction():
    frame = redacted()
    frame["team_key"] = ["1", "alien"]
    with pytest.raises(RefreshScopeError, match="inventory"):
        resolve_active_schedule_franchise_ids(
            LocalDB(), frame, active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
        )


def test_known_future_pairings_are_preserved():
    frame = redacted()
    frame["team_key"] = ["1", "2"]
    frame["opponent_team_key"] = ["2", "1"]
    result = resolve_active_schedule_franchise_ids(
        LocalDB(), frame, active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
    )
    assert result.opponent_franchise_id.tolist() == ["saved-b", "saved-a"]
    from multi_league.core.league_refresh import _bind_provider_db_name
    assert _bind_provider_db_name(LocalDB(), "schedule", result).db_name.eq("league_a").all()


def test_explicit_alien_opponent_key_cannot_be_overturned_by_display_name():
    frame = redacted()
    frame["team_key"] = ["1", "2"]
    frame["manager"] = ["Preferred A", "Preferred B"]
    frame["opponent"] = ["Preferred B", "Preferred A"]
    frame["opponent_team_key"] = ["alien", "1"]
    with pytest.raises(RefreshScopeError, match="inventory"):
        resolve_active_schedule_franchise_ids(
            LocalDB(), frame, active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
        )


def test_first_season_missing_pairings_use_complete_provider_profiles():
    db = LocalDB()
    db.table_exists = lambda name: False
    profiles = LocalDB().read_table("matchup", 2026)
    actual = resolve_active_schedule_franchise_ids(
        db, redacted().iloc[:0], active_year=2026, future_weeks=(14,),
        expected_team_keys=("1", "2"), provider_identities=profiles,
        allow_provider_guid_initialization=True,
    )
    assert actual.franchise_id.tolist() == ["saved-a", "saved-b"]
    assert actual.opponent.eq("TBD").all()


def test_departed_owner_does_not_override_complete_canonical_team_inventory():
    profiles = LocalDB().read_table("matchup", 2026)
    profiles["manager_guid"] = ""
    actual = resolve_active_schedule_franchise_ids(
        LocalDB(), redacted(), active_year=2026, future_weeks=(14,),
        expected_team_keys=("1", "2"), provider_identities=profiles,
        allow_provider_guid_initialization=True,
    )
    assert actual.franchise_id.tolist() == ["saved-a", "saved-b"]


@pytest.mark.parametrize("provider", ["yahoo", "sleeper"])
def test_explicit_unknown_future_pairing_can_be_rebound_by_shared_pipeline(provider):
    frame = pd.DataFrame({
        "year": [2026, 2026], "week": [14, 14], "platform": [provider, provider],
        "team_key": ["1", "2"], "opponent": ["TBD", "TBD"],
        "opponent_franchise_id": [None, None],
    })
    result = resolve_active_schedule_franchise_ids(LocalDB(), frame, active_year=2026)
    assert result.franchise_id.tolist() == ["saved-a", "saved-b"]
    assert result.opponent_franchise_id.isna().all()


class MixedIdentityDB:
    """Scoped run: hydrated week 1 carries canonical ids, fetched week 10 provider-native ids."""
    league_name = "league_a"

    def table_exists(self, name):
        return name in {"matchup", "player_fantasy"}

    def read_table(self, name, year=None):
        return pd.DataFrame({
            "year": [2026] * 4, "week": [1, 1, 10, 10], "team_key": ["1", "2", "1", "2"],
            "manager_guid": ["g-a", "g-b", "g-a", "g-b"], "manager": ["A", "B", "A", "B"],
            "franchise_id": ["yh-nick-a", "yh-team-b", "g-a", "g-b"],
        })


def test_scoped_run_mixed_hydrated_and_fetched_identity_raises_without_fetched_weeks():
    with pytest.raises(RefreshScopeError, match="inventory"):
        resolve_active_schedule_franchise_ids(
            MixedIdentityDB(), redacted(), active_year=2026, future_weeks=(14,), expected_team_keys=("1", "2"),
        )


def test_scoped_run_binds_future_schedule_like_a_full_run_from_fetched_weeks():
    scoped = resolve_active_schedule_franchise_ids(
        MixedIdentityDB(), redacted(), active_year=2026, future_weeks=(14,),
        expected_team_keys=("1", "2"), fetched_weeks=(10,),
    )

    class FullRunDB(MixedIdentityDB):
        def read_table(self, name, year=None):
            frame = super().read_table(name, year)
            frame["franchise_id"] = ["g-a", "g-b", "g-a", "g-b"]
            return frame

    full = resolve_active_schedule_franchise_ids(
        FullRunDB(), redacted(), active_year=2026, future_weeks=(14,),
        expected_team_keys=("1", "2"), fetched_weeks=(1, 10),
    )
    assert scoped.franchise_id.tolist() == ["g-a", "g-b"]
    pd.testing.assert_frame_equal(scoped.reset_index(drop=True), full.reset_index(drop=True))


class MultiTeamOwnerDB(LocalDB):
    """Full rebuild: every row is provider-native, so one owner's two teams share an id
    (the_road_to_glory_232a 2026: Pat's t.4/t.5 both ``yh-nick-pat``)."""

    def table_exists(self, name):
        return name == "matchup"

    def read_table(self, name, year=None):
        return pd.DataFrame({
            "year": [2026] * 3, "week": [1, 1, 1], "team_key": ["t4", "t5", "t9"],
            "manager_guid": ["pat", "pat", "ryan"], "manager": ["Pat", "Pat", "Ryan"],
            "team_name": ["Dumpster Fire", "Oops All Saints", "Maniacs"],
            "franchise_id": ["pat", "pat", "ryan"],
        })


def _future(week=14):
    return pd.DataFrame({
        "year": [2026] * 3, "week": [week] * 3, "platform": ["yahoo"] * 3,
        "manager": ["Pat", "Pat", "Ryan"], "opponent": ["Ryan", "TBD", "Pat"],
        "team_key": ["t4", "t5", "t9"], "opponent_team_key": ["t9", "", "t4"],
        "manager_guid": ["pat", "pat", "ryan"],
    })


def test_multi_team_owner_fails_closed_without_published_identity():
    with pytest.raises(RefreshScopeError, match="conflated"):
        resolve_active_schedule_franchise_ids(
            MultiTeamOwnerDB(), _future(), active_year=2026, future_weeks=(14,),
            expected_team_keys=("t4", "t5", "t9"), fetched_weeks=(1,),
        )


def test_multi_team_owner_is_split_by_the_published_team_franchises():
    out = resolve_active_schedule_franchise_ids(
        MultiTeamOwnerDB(), _future(), active_year=2026, future_weeks=(14,),
        expected_team_keys=("t4", "t5", "t9"), fetched_weeks=(1,),
        published_team_franchises={"t4": "pat_4", "t5": "pat_2", "t9": "ryan"},
    )
    week = out.loc[out["week"].eq(14)].set_index("team_key")
    assert week.loc["t4", "franchise_id"] == "pat_4"
    assert week.loc["t5", "franchise_id"] == "pat_2"
    assert week.loc["t4", "opponent_franchise_id"] == "ryan"
    assert week.loc["t9", "opponent_franchise_id"] == "pat_4"


@pytest.mark.parametrize("published", [
    {"t4": "pat_4"},                                  # one team missing
    {"t4": "pat_x", "t5": "pat_x", "t9": "ryan"},     # published ids not distinct
    {"t4": "ryan", "t5": "pat_2", "t9": "ryan"},      # collides with another franchise
])
def test_multi_team_owner_split_needs_a_complete_distinct_published_map(published):
    with pytest.raises(RefreshScopeError, match="conflated"):
        resolve_active_schedule_franchise_ids(
            MultiTeamOwnerDB(), _future(), active_year=2026, future_weeks=(14,),
            expected_team_keys=("t4", "t5", "t9"), fetched_weeks=(1,),
            published_team_franchises=published,
        )


class MultiTeamOwnerRulesDB(MultiTeamOwnerDB):
    """Same owner, Yahoo team keys, with the import's registry branches + saved merges."""

    def table_exists(self, name):
        return name in {"matchup", "franchise_identity_registry", "league_context"}

    def read_table(self, name, year=None):
        if name == "franchise_identity_registry":
            return pd.DataFrame({
                "base_franchise_id": ["pat", "pat"], "branch_key": ["team_slot:4", "team_slot:5"],
                "resolved_franchise_id": ["pat_1", "pat_2"],
            })
        if name == "league_context":
            import json
            return pd.DataFrame({"franchise_merges_json": [json.dumps([
                {"from_franchise_id": "pat_1", "into_franchise_id": "pat_4", "franchise_ids": ["pat_4", "pat_1"]},
            ])]})
        frame = super().read_table(name, year)
        frame["team_key"] = ["470.l.1.t.4", "470.l.1.t.5", "470.l.1.t.9"]
        return frame


def _future_yahoo(week=14):
    frame = _future(week)
    frame["team_key"] = ["470.l.1.t.4", "470.l.1.t.5", "470.l.1.t.9"]
    frame["opponent_team_key"] = ["470.l.1.t.9", "", "470.l.1.t.4"]
    return frame


def test_multi_team_owner_follows_the_import_rules_registry_branch_then_saved_merge():
    """the_road_to_glory_232a: t.4 -> registry pat_1 -> saved merge into pat_4; t.5 -> pat_2.
    The rules win over a stale published map (Settings may have changed since)."""
    keys = ("470.l.1.t.4", "470.l.1.t.5", "470.l.1.t.9")
    out = resolve_active_schedule_franchise_ids(
        MultiTeamOwnerRulesDB(), _future_yahoo(), active_year=2026, future_weeks=(14,),
        expected_team_keys=keys, fetched_weeks=(1,),
        published_team_franchises={"470.l.1.t.4": "stale_a", "470.l.1.t.5": "stale_b", "470.l.1.t.9": "ryan"},
    )
    week = out.loc[out["week"].eq(14)].set_index("team_key")
    assert week.loc["470.l.1.t.4", "franchise_id"] == "pat_4"
    assert week.loc["470.l.1.t.5", "franchise_id"] == "pat_2"
    assert week.loc["470.l.1.t.9", "opponent_franchise_id"] == "pat_4"
