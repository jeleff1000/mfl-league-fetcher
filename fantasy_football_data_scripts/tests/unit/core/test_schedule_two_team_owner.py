"""One owner with two teams: schedule pairings are proven by franchise, not name.

dharma_initiative_ffl 2026: Lail runs "Vigilante Justice" and "BHPB". Yahoo
labels both opponents "Lail", so week 2 could not resolve Darryl's opponent
(refresh failed: opponents=1) and week 1 bound Turk to the wrong Lail team.
"""
from __future__ import annotations

import pandas as pd

from multi_league.core.league_refresh import resolve_active_schedule_franchise_ids

TEAMS = {  # team_key -> (manager, team_name, franchise_id)
    "t.1": ("Darryl", "Green Bay Rules V", "darryl"),
    "t.2": ("Turk", "GLURP", "turk"),
    "t.3": ("Bonnie", "Fustercluckery", "bonnie"),
    "t.9": ("Lail", "Vigilante Justice", "lail-vj"),
    "t.10": ("Lail - BHPB", "BHPB", "lail-bhpb"),
}


class LocalDB:
    league_name = "dharma"

    def table_exists(self, name):
        return name == "matchup"

    def read_table(self, name, year=None):
        return pd.DataFrame([
            {"year": 2026, "week": 1, "team_key": key, "manager": m, "team_name": t, "franchise_id": f}
            for key, (m, t, f) in TEAMS.items()
        ])


def _row(week, key, opponent, manager=None):
    m, team_name, _ = TEAMS[key]
    return {"year": 2026, "week": week, "team_key": key, "manager": manager or m,
            "team_name": team_name, "opponent": opponent, "opponent_team_key": None}


def test_two_team_owner_pairings_resolve_from_the_other_side():
    schedule = pd.DataFrame([
        # Week 1: Turk's opponent label "Lail" uniquely names Vigilante Justice,
        # but Vigilante Justice played Bonnie; BHPB's own row says it played Turk.
        _row(1, "t.2", "Lail"), _row(1, "t.10", "Turk"),
        _row(1, "t.9", "Bonnie"), _row(1, "t.3", "Lail"),
        # Week 2: both Lail teams are labelled "Lail".
        _row(2, "t.1", "Lail"), _row(2, "t.10", "Darryl", manager="Lail"),
        _row(2, "t.2", "Lail"), _row(2, "t.9", "Turk", manager="Lail"),
    ])
    result = resolve_active_schedule_franchise_ids(LocalDB(), schedule, active_year=2026)
    got = dict(zip(zip(result.week, result.franchise_id), result.opponent_franchise_id))
    assert got == {
        (1, "turk"): "lail-bhpb", (1, "lail-bhpb"): "turk",
        (1, "lail-vj"): "bonnie", (1, "bonnie"): "lail-vj",
        (2, "darryl"): "lail-bhpb", (2, "lail-bhpb"): "darryl",
        (2, "turk"): "lail-vj", (2, "lail-vj"): "turk",
    }


def test_one_owner_whose_two_teams_meet_is_paired_with_itself_not_a_self_edge():
    """Weeks 3/12: Vigilante Justice's label "Lail" resolves to itself; BHPB's is an old name."""
    schedule = pd.DataFrame([
        _row(3, "t.2", "Bonnie"), _row(3, "t.3", "Turk"), _row(3, "t.1", "TBD"),
        _row(3, "t.10", "Jimmy", manager="Lail"), _row(3, "t.9", "Lail"),
    ])
    result = resolve_active_schedule_franchise_ids(LocalDB(), schedule, active_year=2026)
    got = dict(zip(result.franchise_id, result.opponent_franchise_id))
    assert got["lail-vj"] == "lail-bhpb" and got["lail-bhpb"] == "lail-vj"
    assert got["turk"] == "bonnie" and pd.isna(got["darryl"])
