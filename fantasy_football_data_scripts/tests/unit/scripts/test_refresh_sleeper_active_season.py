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


class RepairReader(ChainReader):
    """ChainReader plus the season-repair league_settings lookup for one year."""

    def __init__(self, *, context: dict, settings: list[dict]):
        super().__init__(context=context, settings=settings)

    def query(self, sql: str, *, database: str):
        if "FROM public.league_settings" in sql and "AND year = " in sql:
            year = int(sql.rsplit("AND year = ", 1)[1].split()[0])
            return [
                {"platform": row["platform"], "league_key": row["league_key"]}
                for row in self.settings if int(row["year"]) == year
            ]
        return super().query(sql, database=database)


def _repair_provider(leagues: dict):
    class Provider:
        def get_league(self, league_id):
            return leagues.get(league_id)

        def get_league_users(self, league_id):
            return [{"user_id": "u1", "display_name": "Owner", "metadata": {}}]

        def get_league_rosters(self, league_id):
            return [{"roster_id": 1, "owner_id": "u1", "players": [], "settings": {}}]

    return Provider()


_REPAIR_SETTINGS = [
    {"year": 2022, "platform": "sleeper", "league_key": "s2022"},
    {"year": 2026, "platform": "sleeper", "league_key": "s2026"},
]
_REPAIR_CONTEXT = {"platform": "sleeper", "league_id": "s2026", "league_name": "Saved Name",
                   "league_ids_json": '{"2022":"s2022","2026":"s2026"}'}


def test_season_repair_rebuilds_the_imported_league_for_that_completed_season(tmp_path):
    """we_bleed_maroon 2022: the repair targets exactly the season's imported league ID."""
    from refresh_sleeper_active_season import _build_repair_context, _resolve_repair_league

    provider = _repair_provider({
        "s2022": {"league_id": "s2022", "season": "2022", "status": "complete", "name": "Saved Name",
                  "settings": {"last_scored_leg": 17}},
    })
    reader = RepairReader(context=_REPAIR_CONTEXT, settings=_REPAIR_SETTINGS)
    resolved = _resolve_repair_league(reader, db_name="mixed_league", year=2022, client=provider)
    ctx, path, _, league = _build_repair_context(
        reader=reader, db_name="mixed_league", year=2022, work_dir=tmp_path, resolved=resolved,
    )

    assert league["league_id"] == "s2022"
    assert ctx.league_id == "s2022"
    assert (ctx.start_year, ctx.end_year) == (2022, 2022)
    assert ctx.get_league_id_for_year(2022) == "s2022"
    assert path.is_file()


@pytest.mark.parametrize(
    ("league", "message"),
    [
        ({"league_id": "s2022", "season": "2023", "status": "complete"}, "is not the 2022 season"),
        ({"league_id": "other", "season": "2022", "status": "complete"}, "is not the 2022 season"),
        ({"league_id": "s2022", "season": "2022", "status": "in_season"}, "not a completed Sleeper season"),
    ],
)
def test_season_repair_refuses_a_league_sleeper_does_not_confirm_as_that_completed_season(league, message):
    from refresh_sleeper_active_season import _resolve_repair_league

    provider = _repair_provider({"s2022": league})
    reader = RepairReader(context=_REPAIR_CONTEXT, settings=_REPAIR_SETTINGS)
    with pytest.raises(RuntimeError, match=message):
        _resolve_repair_league(reader, db_name="mixed_league", year=2022, client=provider)


@pytest.mark.parametrize(
    "settings",
    [
        [{"year": 2026, "platform": "sleeper", "league_key": "s2026"}],  # season never imported
        [{"year": 2022, "platform": "yahoo", "league_key": "y2022"},
         {"year": 2026, "platform": "sleeper", "league_key": "s2026"}],  # another provider's season
    ],
)
def test_season_repair_only_rebuilds_a_season_imported_from_sleeper(settings):
    from refresh_sleeper_active_season import _resolve_repair_league

    provider = _repair_provider({"s2022": {"league_id": "s2022", "season": "2022", "status": "complete"}})
    context = {**_REPAIR_CONTEXT, "league_ids_json": '{"2026":"s2026"}'}
    with pytest.raises(RuntimeError, match="is not one imported Sleeper season"):
        _resolve_repair_league(RepairReader(context=context, settings=settings),
                               db_name="mixed_league", year=2022, client=provider)


def test_season_repair_must_republish_every_week_of_the_season():
    from refresh_sleeper_active_season import assert_repair_covers_season

    assert_repair_covers_season([1, 2, 3], final_week=3)
    with pytest.raises(RuntimeError, match="must cover weeks 1-17"):
        assert_repair_covers_season([w for w in range(1, 18) if w != 9], final_week=17)
    with pytest.raises(RuntimeError, match="last scored week"):
        assert_repair_covers_season([1, 2], final_week=0)


@pytest.mark.parametrize(
    "extra",
    [["--year", "2026"], ["--through-week", "3"], ["--full-active-season"], ["--league-id", "x"],
     ["--observed-manifest-digest", "d"]],
)
def test_season_repair_cannot_be_mixed_with_active_season_scope_flags(extra):
    from refresh_sleeper_active_season import main

    with pytest.raises(SystemExit):
        main(["--db", "mixed_league", "--repair-season", "2022", *extra])


def test_keep_local_db_is_only_a_season_repair_option():
    from refresh_sleeper_active_season import main

    with pytest.raises(SystemExit):
        main(["--db", "mixed_league", "--keep-local-db", "x.duckdb"])


def test_season_repair_checks_current_standings_against_the_latest_scored_season():
    """giant_eaglers_xiv 2022 repair: a 2022 team that later left is not in the
    current standings, which describe the latest season with a positive score."""
    import duckdb
    from refresh_sleeper_active_season import repair_current_standings_franchises

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA public")
    conn.execute(
        "CREATE TABLE public.matchup (db_name VARCHAR, year INTEGER, franchise_id VARCHAR, "
        "team_points DOUBLE, opponent_points DOUBLE)"
    )
    conn.execute(
        "INSERT INTO public.matchup VALUES "
        "('lg', 2022, 'left_after_2022', 100, 90), ('lg', 2022, 'stayed', 90, 100), "
        "('lg', 2026, 'stayed', 110, 95), ('lg', 2026, 'joined_2023', 95, 110), "
        "('lg', 2027, 'stayed', NULL, NULL), ('lg', 2027, 'joined_2023', NULL, NULL), "
        "('other', 2026, 'not_this_league', 80, 70)"
    )

    class Reader:
        def query(self, sql, *, database):
            assert database == "___leagues"
            cursor = conn.execute(sql)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    assert repair_current_standings_franchises(Reader(), db_name="lg", repair_year=2022) == {"stayed", "joined_2023"}
    # Repairing the latest scored season keeps the refreshed season's own teams.
    assert repair_current_standings_franchises(Reader(), db_name="lg", repair_year=2026) is None
