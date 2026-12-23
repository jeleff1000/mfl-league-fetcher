"""Focused lineage safety tests for Sleeper's active-season worker."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[4]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))


class ChainReader:
    def __init__(self, *, context: dict, settings: list[dict]):
        self.context = context
        self.settings = settings

    def query(self, sql: str, *, database: str):
        assert database == "___leagues"
        if "information_schema.columns" in sql:
            return [{"column_name": name} for name in self.context]
        if "FROM public.league_context" in sql:
            assert "WHERE db_name = 'mixed_league'" in sql
            return [self.context]
        if "FROM public.league_settings" in sql:
            assert "WHERE db_name = 'mixed_league'" in sql
            return self.settings
        raise AssertionError(f"unexpected Fly query: {sql}")


@pytest.mark.parametrize("active_imported", [True, False])
def test_standalone_current_season_requires_canonical_import_witness(tmp_path, monkeypatch, active_imported):
    """An imported current leg is authoritative even without a predecessor link."""
    from refresh_sleeper_active_season import _build_context
    from multi_league.data_fetchers.sleeper import sleeper_api_client

    leagues = {
        "active": {"league_id": "active", "season": "2026", "previous_league_id": None, "name": "Saved Name"},
        "old": {"league_id": "old", "season": "2025", "previous_league_id": None},
    }

    class Provider:
        def get_league(self, league_id):
            return leagues.get(league_id)

        def get_league_users(self, league_id):
            assert league_id == "active"
            return [{"user_id": "u1", "display_name": "Owner", "metadata": {}}]

        def get_league_rosters(self, league_id):
            assert league_id == "active"
            return [{"roster_id": 1, "owner_id": "u1", "players": [], "settings": {}}]

    monkeypatch.setattr(sleeper_api_client, "SleeperAPIClient", Provider)
    settings = [{"year": 2025, "platform": "sleeper", "league_key": "old"}]
    if active_imported:
        settings.append({"year": 2026, "platform": "sleeper", "league_key": "active"})
    context = {"platform": "sleeper", "league_id": "active", "league_name": "Saved Name", "league_ids_json": '{"2025":"old","2026":"active"}'}
    ctx, _, _, league = _build_context(
        reader=ChainReader(context=context, settings=settings), db_name="mixed_league",
        active_year=2026, work_dir=tmp_path,
    )
    if active_imported:
        assert ctx is not None
        assert ctx.league_id == "active"
        assert ctx.league_ids == {"2025": "old", "2026": "active"}
        assert league["league_id"] == "active"
    else:
        assert ctx is None
        assert league is None


def test_context_only_first_season_uses_saved_active_identity_without_history_discovery(tmp_path, monkeypatch):
    from refresh_sleeper_active_season import _build_context
    from multi_league.data_fetchers.sleeper import sleeper_api_client

    class Provider:
        def get_league(self, league_id):
            assert league_id == 'active'
            return {'league_id':'active', 'season':'2026', 'previous_league_id':None, 'name':'Provider Name'}

        def get_league_users(self, league_id):
            assert league_id == 'active'
            return [{'user_id':'u1', 'display_name':'Owner', 'metadata':{}}]

        def get_league_rosters(self, league_id):
            assert league_id == 'active'
            return [{'roster_id':1, 'owner_id':'u1', 'players':[], 'settings':{}}]

    monkeypatch.setattr(sleeper_api_client, 'SleeperAPIClient', Provider)
    context = {'platform':'sleeper', 'league_id':'active', 'league_ids_json':None,
               'league_name':'Saved Name', 'manager_name_overrides_json':'{"Owner":"Shared Alias"}'}
    ctx, path, _, league = _build_context(
        reader=ChainReader(context=context, settings=[]), db_name='mixed_league',
        active_year=2026, work_dir=tmp_path,
    )
    assert ctx.league_id == 'active'
    assert ctx.league_name == 'Saved Name'
    assert ctx.manager_name_overrides == {'Owner':'Shared Alias'}
    assert ctx.league_ids == {'2026':'active'}
    assert league['league_id'] == 'active'
    assert path.is_file()


def test_saved_current_identity_extends_imported_predecessor_chain(tmp_path, monkeypatch):
    """A current context ID must be validated as the successor to imported history."""
    from refresh_sleeper_active_season import _build_context
    from multi_league.data_fetchers.sleeper import sleeper_api_client

    leagues = {
        "active": {
            "league_id": "active",
            "season": "2026",
            "previous_league_id": "saved-2025",
            "name": "Provider Name",
        },
        "saved-2025": {
            "league_id": "saved-2025",
            "season": "2025",
            "previous_league_id": None,
        },
    }

    class Provider:
        def get_league(self, league_id):
            return leagues.get(league_id)

        def get_league_users(self, league_id):
            assert league_id == "active"
            return [{"user_id": "u1", "display_name": "Owner", "metadata": {}}]

        def get_league_rosters(self, league_id):
            assert league_id == "active"
            return [{"roster_id": 1, "owner_id": "u1", "players": [], "settings": {}}]

    monkeypatch.setattr(sleeper_api_client, "SleeperAPIClient", Provider)
    context = {
        "platform": "sleeper",
        "league_id": "active",
        "league_ids_json": None,
        "league_name": "Saved Name",
        "manager_name_overrides_json": None,
    }
    settings = [{"year": 2025, "platform": "sleeper", "league_key": "saved-2025"}]

    ctx, path, _, league = _build_context(
        reader=ChainReader(context=context, settings=settings),
        db_name="mixed_league",
        active_year=2026,
        work_dir=tmp_path,
    )

    assert ctx.league_id == "active"
    assert ctx.league_ids == {"2025": "saved-2025", "2026": "active"}
    assert league["league_id"] == "active"
    assert path.is_file()


def test_captured_successor_overrides_context_predecessor_anchor(tmp_path, monkeypatch):
    """A manifest successor must not conflict with the context's last imported ID."""
    from refresh_sleeper_active_season import _build_context
    from multi_league.data_fetchers.sleeper import sleeper_api_client

    leagues = {
        "active": {
            "league_id": "active",
            "season": "2026",
            "previous_league_id": "saved-2025",
            "name": "Provider Name",
        },
        "saved-2025": {
            "league_id": "saved-2025",
            "season": "2025",
            "previous_league_id": None,
        },
    }

    class Provider:
        def get_league(self, league_id):
            return leagues.get(league_id)

        def get_league_users(self, league_id):
            assert league_id == "active"
            return [{"user_id": "u1", "display_name": "Owner", "metadata": {}}]

        def get_league_rosters(self, league_id):
            assert league_id == "active"
            return [{"roster_id": 1, "owner_id": "u1", "players": [], "settings": {}}]

    monkeypatch.setattr(sleeper_api_client, "SleeperAPIClient", Provider)
    context = {
        "platform": "sleeper",
        "league_id": "saved-2025",
        "league_ids_json": '{"2025":"saved-2025"}',
        "league_name": "Saved Name",
        "manager_name_overrides_json": None,
    }
    settings = [{"year": 2025, "platform": "sleeper", "league_key": "saved-2025"}]

    ctx, path, _, league = _build_context(
        reader=ChainReader(context=context, settings=settings),
        db_name="mixed_league",
        active_year=2026,
        work_dir=tmp_path,
        active_league_id="active",
    )

    assert ctx.league_id == "active"
    assert ctx.league_ids == {"2025": "saved-2025", "2026": "active"}
    assert league["league_id"] == "active"
    assert path.is_file()


def test_active_only_setting_does_not_reconstruct_a_missing_predecessor_chain(tmp_path, monkeypatch):
    from refresh_sleeper_active_season import _build_context
    from multi_league.data_fetchers.sleeper import sleeper_api_client

    class Provider:
        def get_league(self, league_id):
            return {
                'active': {'league_id': 'active', 'season': '2026', 'previous_league_id': 'old', 'name': 'Saved'},
                'old': {'league_id': 'old', 'season': '2025', 'previous_league_id': None},
            }[league_id]

        def get_league_users(self, league_id):
            assert league_id == 'active'
            return [{'user_id': 'u1', 'display_name': 'Owner', 'metadata': {}}]

        def get_league_rosters(self, league_id):
            assert league_id == 'active'
            return [{'roster_id': 1, 'owner_id': 'u1', 'players': [], 'settings': {}}]

    monkeypatch.setattr(sleeper_api_client, 'SleeperAPIClient', Provider)
    context = {
        'platform': 'sleeper', 'league_id': 'active', 'league_ids_json': None,
        'league_name': 'Saved', 'manager_name_overrides_json': None,
    }
    settings = [{'year': 2026, 'platform': 'sleeper', 'league_key': 'active'}]

    ctx, path, _, league = _build_context(
        reader=ChainReader(context=context, settings=settings),
        db_name='mixed_league', active_year=2026, work_dir=tmp_path,
    )

    assert ctx.league_id == "active"
    assert ctx.league_ids == {"2026": "active"}
    assert path.is_file()
    assert league["league_id"] == "active"


def test_captured_active_identity_updates_without_importing_an_unowned_predecessor():
    from refresh_sleeper_active_season import _resolve_active_renewal

    calls = []

    class Provider:
        @staticmethod
        def get_league(league_id):
            calls.append(league_id)
            assert league_id == "active"
            return {
                "league_id": "active",
                "season": "2026",
                "previous_league_id": "not-imported",
            }

    active = _resolve_active_renewal(
        Provider(),
        seed_league_id=None,
        active_year=2026,
        known_league_ids={"2026": "active"},
        allow_unimported_predecessor=True,
    )

    assert active["league_id"] == "active"
    assert calls == ["active"]


@pytest.mark.parametrize('broken', ['cycle', 'wrong_identity', 'missing_link', 'duplicate_season'])
def test_shared_import_discovery_rejects_unprovable_chain(broken):
    from multi_league.data_fetchers.sleeper.sleeper_context import discover_league_history

    leagues = {
        'new': {'league_id':'new', 'season':'2026', 'sport':'nfl', 'previous_league_id':'old'},
        'old': {'league_id':'old', 'season':'2025', 'sport':'nfl', 'previous_league_id':None},
    }
    if broken == 'cycle':
        leagues['old']['previous_league_id'] = 'new'
    elif broken == 'wrong_identity':
        leagues['old']['league_id'] = 'unrelated'
    elif broken == 'missing_link':
        leagues['old'] = {}
    else:
        leagues['old']['season'] = '2026'

    class Provider:
        calls = 0

        def get_league(self, league_id):
            self.calls += 1
            if self.calls > 4:
                raise AssertionError('unbounded renewal discovery')
            return leagues[league_id]

    with pytest.raises(ValueError, match='chain|identity|season'):
        discover_league_history(Provider(), 'new', skip_empty_seasons=False)


def test_sleeper_worker_excludes_other_platform_context_chain():
    from refresh_sleeper_active_season import _load_persisted_sleeper_chain

    reader = ChainReader(
        context={
            "platform": "yahoo", "league_id": "yahoo-2014",
            "league_name": "Mixed League",
            "league_ids_json": '{"2014":"yahoo-2014","2025":"yahoo-2025"}',
        },
        settings=[{"year": 2025, "platform": "sleeper", "league_key": "sleeper-2025"}],
    )
    _, known = _load_persisted_sleeper_chain(reader, db_name="mixed_league")
    assert known == {"2025": "sleeper-2025"}


def test_sleeper_worker_rejects_a_multiplatform_timeline_owned_by_yahoo_in_the_active_year():
    """A Sleeper workflow cannot fetch a year assigned to Yahoo's active leg."""
    import pytest
    from refresh_sleeper_active_season import _load_persisted_sleeper_chain

    reader = ChainReader(
        context={
            "platform": "sleeper", "league_id": "sleeper-2025",
            "league_name": "Mixed League",
            "league_ids_json": '{"2025":"sleeper-2025"}',
        },
        settings=[
            {"year": 2025, "platform": "sleeper", "league_key": "sleeper-2025"},
            {"year": 2026, "platform": "yahoo", "league_key": "470.l.999"},
        ],
    )

    with pytest.raises(RuntimeError, match="belongs to yahoo"):
        _load_persisted_sleeper_chain(reader, db_name="mixed_league", active_year=2026)


def test_sleeper_worker_retains_matching_context_chain_and_rejects_conflict():
    from refresh_sleeper_active_season import _load_persisted_sleeper_chain
    import pytest

    context = {
        "platform": "sleeper", "league_id": "sleeper-2025",
        "league_name": "Sleeper League",
        "league_ids_json": '{"2024":"sleeper-2024","2025":"sleeper-2025"}',
    }
    _, known = _load_persisted_sleeper_chain(
        ChainReader(context=context, settings=[{"year": 2025, "platform": "sleeper", "league_key": "sleeper-2025"}]),
        db_name="mixed_league",
    )
    assert known == {"2024": "sleeper-2024", "2025": "sleeper-2025"}
    with pytest.raises(RuntimeError, match="conflicting Sleeper league IDs"):
        _load_persisted_sleeper_chain(
            ChainReader(context=context, settings=[{"year": 2025, "platform": "sleeper", "league_key": "other-2025"}]),
            db_name="mixed_league",
        )


def test_sleeper_worker_excludes_externally_merged_yahoo_years():
    from refresh_sleeper_active_season import _load_persisted_sleeper_chain

    reader = ChainReader(
        context={
            "platform": "sleeper", "league_id": "sleeper-2025",
            "league_name": "Mixed League",
            "league_ids_json": '{"2014":"yahoo-2014","2024":"sleeper-2024","2025":"sleeper-2025"}',
        },
        settings=[
            {"year": 2014, "platform": "yahoo", "league_key": "yahoo-2014"},
            {"year": 2025, "platform": "sleeper", "league_key": "sleeper-2025"},
        ],
    )
    _, known = _load_persisted_sleeper_chain(reader, db_name="mixed_league")
    assert known == {"2024": "sleeper-2024", "2025": "sleeper-2025"}


def test_sleeper_worker_rejects_overlapping_imported_provider_year():
    from refresh_sleeper_active_season import _load_persisted_sleeper_chain
    import pytest

    reader = ChainReader(
        context={
            "platform": "sleeper", "league_id": "sleeper-2025",
            "league_name": "Mixed League", "league_ids_json": None,
        },
        settings=[
            {"year": 2025, "platform": "yahoo", "league_key": "461.l.123"},
            {"year": 2025, "platform": "sleeper", "league_key": "sleeper-2025"},
        ],
    )
    with pytest.raises(RuntimeError, match="overlapping provider ownership"):
        _load_persisted_sleeper_chain(reader, db_name="mixed_league")


def test_sleeper_worker_rejects_wrong_intermediate_renewal_identity():
    from refresh_sleeper_active_season import _renewal_chain_reaches_seed

    leagues = {
        "new": {"league_id": "new", "previous_league_id": "link"},
        "link": {"league_id": "unrelated", "previous_league_id": "old"},
    }
    assert not _renewal_chain_reaches_seed(
        "new", seed_league_id="old", get_league=leagues.get,
    )


def test_missing_active_identity_never_scans_member_leagues():
    """A refresh may validate a saved chain, but must never discover via members."""
    from refresh_sleeper_active_season import _resolve_active_renewal

    class Provider:
        def get_league_users(self, _league_id):
            raise AssertionError("refresh must not enumerate league members")

        def get_user_leagues(self, *_args):
            raise AssertionError("refresh must not enumerate a member's leagues")

    assert _resolve_active_renewal(
        Provider(),
        seed_league_id="saved-2025",
        active_year=2026,
        known_league_ids={"2025": "saved-2025"},
    ) is None


def test_active_sleeper_roster_scope_exposes_points_before_finalized_game_gate():
    """The weekly gate consumes canonical scoring, while the fetcher emits points."""
    import pandas as pd

    from refresh_sleeper_active_season import _active_sleeper_roster_scope

    source = pd.DataFrame(
        [{"week": 1, "nfl_team": "CHI", "points": 21.5, "sleeper_player_id": "1"}]
    )
    actual = _active_sleeper_roster_scope(source)

    assert actual["fantasy_points"].tolist() == [21.5]
    assert actual["points"].tolist() == [21.5]
    assert actual["nfl_team"].tolist() == ["CHI"]


def test_incomplete_active_sleeper_draft_is_held_out_of_weekly_refresh():
    from refresh_sleeper_active_season import _sleeper_draft_manifest_or_hold

    class DraftFetcher:
        def fetch_draft_manifest_for_year(self, year, *, expected_primary_draft_id):
            assert year == 2026
            assert expected_primary_draft_id == "draft-2026"
            raise ValueError("Sleeper primary draft draft-2026 has incomplete picks")

    manifest, held = _sleeper_draft_manifest_or_hold(
        DraftFetcher(),
        active_year=2026,
        expected_primary_draft_id="draft-2026",
    )

    assert manifest is None
    assert held is True


def test_unrelated_sleeper_draft_error_still_fails_closed():
    from refresh_sleeper_active_season import _sleeper_draft_manifest_or_hold

    class DraftFetcher:
        def fetch_draft_manifest_for_year(self, year, *, expected_primary_draft_id):
            raise ValueError("Sleeper drafts endpoint did not return an array")

    with pytest.raises(ValueError, match="did not return an array"):
        _sleeper_draft_manifest_or_hold(
            DraftFetcher(),
            active_year=2026,
            expected_primary_draft_id="draft-2026",
        )
@pytest.mark.parametrize(
    ("settings", "expected"),
    [({"last_scored_leg": 5}, (6, 7, 8)), ({"last_scored_leg": 0}, tuple(range(1, 9))),
     ({"last_scored_leg": 18}, ()), ({}, ())],
)
def test_future_schedule_boundary_comes_from_sleeper_not_requested_ceiling(settings, expected):
    from refresh_sleeper_active_season import _sleeper_future_schedule_weeks
    assert _sleeper_future_schedule_weeks({"settings": settings}, regular_season_end=8) == expected


def test_playoff_rosters_sleeper_lists_without_a_matchup_are_the_idle_team_weeks():
    """studio 2026 wk15: two byes each bracket; Sleeper lists them with matchup_id null."""
    from refresh_sleeper_active_season import _sleeper_idle_playoff_team_weeks

    class Client:
        calls: list[int] = []

        def get_league_matchups(self, league_id, week):
            self.calls.append(week)
            return [
                {"roster_id": 1, "matchup_id": 1}, {"roster_id": 2, "matchup_id": 1},
                {"roster_id": 5, "matchup_id": None}, {"roster_id": 10, "matchup_id": None},
                {"roster_id": None, "matchup_id": None},
            ]

    client = Client()
    idle = _sleeper_idle_playoff_team_weeks(client, "L", weeks=[13, 14, 15], playoff_start_week=15)

    assert idle == ((15, "10"), (15, "5"))
    assert client.calls == [15]  # regular-season weeks never declare a team idle
