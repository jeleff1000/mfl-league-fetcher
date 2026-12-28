import sys
from pathlib import Path

import pytest


SCRIPT_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_ROOT) not in sys.path:
    sys.path.insert(0, str(SCRIPT_ROOT))

from multi_league.data_fetchers.sleeper.sleeper_context import (
    SleeperContext,
    discover_league_history,
    resolve_years_to_fetch,
)
from sleeper_initial_import import _resolve_quick_import_years


def test_get_processing_years_prefers_discovered_league_ids(tmp_path):
    ctx = SleeperContext(
        league_id="123",
        league_name="NYU FFL",
        username="tester",
        start_year=2024,
        end_year=2025,
        league_ids={"2018": "a", "2020": "b", "2025": "c"},
        data_directory=tmp_path,
    )

    assert ctx.get_processing_years(season_cap=2025) == [2018, 2020, 2025]


def test_get_processing_years_falls_back_to_configured_range(tmp_path):
    ctx = SleeperContext(
        league_id="123",
        league_name="NYU FFL",
        username="tester",
        start_year=2019,
        end_year=2021,
        league_ids={},
        data_directory=tmp_path,
    )

    assert ctx.get_processing_years(season_cap=2025) == [2019, 2020, 2021]


def test_resolve_years_to_fetch_accepts_multi_year_filter(tmp_path):
    ctx = SleeperContext(
        league_id="123",
        league_name="NYU FFL",
        username="tester",
        start_year=2019,
        end_year=2021,
        data_directory=tmp_path,
    )

    assert resolve_years_to_fetch(ctx, [2025, "2026", 2025, "bad"]) == [2025, 2026]


def test_quick_import_keeps_only_latest_season_for_empty_current_shell(tmp_path):
    ctx = SleeperContext(
        league_id="2026",
        league_name="North Missouri Football League",
        username="tester",
        start_year=2026,
        end_year=2026,
        league_ids={"2024": "2024", "2025": "2025", "2026": "2026"},
        data_directory=tmp_path,
    )

    assert _resolve_quick_import_years(
        ctx,
        2026,
        {"season": "2026", "previous_season": "2025", "season_has_scores": False},
    ) == [2026]


def test_quick_import_keeps_only_latest_season_for_offseason_shell(tmp_path):
    ctx = SleeperContext(
        league_id="2026",
        league_name="Seattle Dynasty Boys",
        username="tester",
        start_year=2026,
        end_year=2026,
        league_ids={"2022": "2022", "2023": "2023", "2024": "2024", "2025": "2025", "2026": "2026"},
        data_directory=tmp_path,
    )

    assert _resolve_quick_import_years(
        ctx,
        2026,
        {
            "season": "2026",
            "previous_season": "2025",
            "season_has_scores": True,
            "season_type": "off",
            "week": 0,
            "leg": 0,
            "display_week": 0,
        },
    ) == [2026]


def test_quick_import_uses_only_current_season_once_scores_exist(tmp_path):
    ctx = SleeperContext(
        league_id="2026",
        league_name="North Missouri Football League",
        username="tester",
        start_year=2026,
        end_year=2026,
        league_ids={"2025": "2025", "2026": "2026"},
        data_directory=tmp_path,
    )

    assert _resolve_quick_import_years(
        ctx,
        2026,
        {"season": "2026", "previous_season": "2025", "season_has_scores": True},
    ) == [2026]


def test_history_rejects_sleeper_pickem_products_before_fantasy_fetches():
    class PickemClient:
        def get_league(self, league_id):
            return {
                "league_id": league_id,
                "name": "Sunday Massacre",
                "season": "2026",
                "sport": "pickem:nfl",
                "previous_league_id": None,
            }

        def get_league_matchups(self, *_args, **_kwargs):
            pytest.fail("pick'em products must be rejected before fantasy matchup discovery")

    with pytest.raises(ValueError, match="not a Sleeper fantasy-football league"):
        discover_league_history(PickemClient(), "1384569135408644096")


def test_history_treats_sleeper_zero_previous_id_as_the_end_of_the_chain():
    leagues = {
        "s26": {"league_id": "s26", "season": "2026", "sport": "nfl", "previous_league_id": "s25"},
        "s25": {"league_id": "s25", "season": "2025", "sport": "nfl", "previous_league_id": "s24"},
        "s24": {"league_id": "s24", "season": "2024", "sport": "nfl", "previous_league_id": "s23"},
        "s23": {"league_id": "s23", "season": "2023", "sport": "nfl", "previous_league_id": "0"},
    }

    class Client:
        def get_league(self, league_id):
            assert league_id != "0"
            return leagues[league_id]

    assert discover_league_history(Client(), "s26", skip_empty_seasons=False) == {
        "2023": "s23",
        "2024": "s24",
        "2025": "s25",
        "2026": "s26",
    }


def test_full_import_fails_closed_when_native_history_discovery_errors():
    source = (SCRIPT_ROOT / "sleeper_initial_import.py").read_text(encoding="utf-8")
    phase = source[source.index("        if not ctx.league_ids:") :]
    phase = phase[:phase.index("        else:\n            log(f\"[HISTORY] Using")]
    error_handler = phase[phase.index("            except Exception as e:") :]

    assert "raise RuntimeError" in error_handler
    assert "ctx.league_ids = {str(ctx.start_year): ctx.league_id}" not in error_handler


def test_latest_quick_discovery_does_not_read_any_predecessor():
    calls = []
    class Client:
        def get_league(self, league_id):
            calls.append(league_id)
            year = int(league_id)
            if year == 2021:
                return None
            return {"league_id": league_id, "season": str(year), "sport": "nfl",
                    "previous_league_id": str(year - 1)}
    assert discover_league_history(Client(), "2026", latest_only=True) == {"2026": "2026"}
    assert calls == ["2026"]
    with pytest.raises(ValueError, match="missing or mismatched"):
        discover_league_history(Client(), "2026", skip_empty_seasons=False)


def test_latest_quick_discovery_skips_an_abandoned_past_renewal():
    """xbox: the 2025 renewal was never drafted; its real latest season is 2024."""
    class Client:
        def __init__(self, nfl_season="2026"):
            self.nfl_season = nfl_season

        def get_league(self, league_id):
            year = int(league_id)
            return {"league_id": league_id, "season": str(year), "sport": "nfl",
                    "status": "complete",  # Sleeper closes it out undrafted
                    "previous_league_id": str(year - 1)}

        def get_nfl_state(self):
            return {"season": self.nfl_season}

        def get_league_drafts(self, league_id):
            return [{"status": "pre_draft" if league_id == "2025" else "complete"}]

        def get_league_matchups(self, league_id, week):
            return [] if league_id == "2025" else [{"roster_id": 1}]

    assert discover_league_history(Client(), "2025", latest_only=True) == {"2024": "2024"}
    # During the 2025 season the same pre-draft league is the current shell.
    assert discover_league_history(Client("2025"), "2025", latest_only=True) == {"2025": "2025"}


@pytest.mark.parametrize(("nfl_state", "status", "renewal", "expected"), [
    ({"season": "2026", "season_type": "post"}, "pre_draft", True, "2026"),  # January renewal
    ({"season": "2027", "season_type": "off"}, "pre_draft", True, "2026"),   # spring, Sleeper's year has flipped
    ({"season": "2027", "season_type": "pre"}, "pre_draft", True, "2027"),   # August: this is the season now
    ({"season": "2027", "season_type": "off"}, "in_season", True, "2027"),   # dynasty rookie draft is done
    ({"season": "2026", "season_type": "post"}, "pre_draft", False, "2027"), # brand-new league, nothing behind it
])
def test_latest_quick_discovery_uses_the_played_season_behind_an_undrafted_renewal(
    nfl_state, status, renewal, expected,
):
    class Client:
        def get_league(self, league_id):
            head = league_id == "2027"
            return {"league_id": league_id, "season": league_id, "sport": "nfl",
                    "status": status if head else "complete",
                    "previous_league_id": "2026" if head and renewal else "0"}

        def get_nfl_state(self):
            return nfl_state

        def get_league_drafts(self, league_id):
            return [{"status": "pre_draft" if league_id == "2027" else "complete"}]

        def get_league_matchups(self, league_id, week):
            return [] if league_id == "2027" else [{"roster_id": 1}]

    assert discover_league_history(Client(), "2027", latest_only=True) == {expected: expected}


def test_latest_quick_discovery_still_rejects_missing_requested_head():
    class Client:
        def get_league(self, league_id):
            return None
    with pytest.raises(ValueError, match="missing or mismatched"):
        discover_league_history(Client(), "2026", latest_only=True)
