"""Canonical ESPN results must not materialize an unfinished scoring period."""

from copy import deepcopy
from types import SimpleNamespace

import duckdb
import pytest

from multi_league.data_fetchers.espn import espn_matchups


def schedule_row(winner="HOME", *, period=1, scores=(110.0, 90.0), home=1, away=2, playoff=False):
    row = {
        "matchupPeriodId": period,
        "playoffTierType": "WINNERS_BRACKET" if playoff else "NONE",
        "home": {"teamId": home, "totalPoints": scores[0]},
    }
    if away is not None:
        row["away"] = {"teamId": away, "totalPoints": scores[1]}
    if winner is not None:
        row["winner"] = winner
    return row


@pytest.fixture
def provider(monkeypatch):
    def install(schedules, *, archive=False, current_period=2, scoring_period=2, periods=None):
        source = deepcopy(schedules)
        teams = {
            side["teamId"]: SimpleNamespace(team_id=side["teamId"], team_name=f"Team {side['teamId']}")
            for rows in schedules.values() for row in rows
            for side in (row.get("home"), row.get("away")) if side
        }

        def boxes(week):
            return [SimpleNamespace(
                home_team=teams[row["home"]["teamId"]],
                away_team=teams[row["away"]["teamId"]] if row.get("away") else None,
                home_score=row["home"]["totalPoints"],
                away_score=row.get("away", {}).get("totalPoints", 0),
                is_playoff=row["playoffTierType"] != "NONE", matchup_type=row["playoffTierType"],
            ) for row in schedules.get(week, [])]

        league = SimpleNamespace(
            _uses_league_history=archive, teams=list(teams.values()),
            currentMatchupPeriod=current_period, scoringPeriodId=scoring_period,
            settings=SimpleNamespace(matchup_periods=periods or {}), box_scores=boxes, scoreboard=boxes,
        )
        calls = []

        class Client:
            def __init__(self, *_args):
                pass

            def get_league(self, _year):
                return league

            def get_raw_schedule(self, _year, week, *, matchup_period=None):
                calls.append(week)
                return deepcopy(schedules.get(week, []))

        ctx = SimpleNamespace(
            espn_s2=None, swid=None, playoff_start_week=14,
            get_league_id_for_year=lambda year: 123,
            get_manager_name=lambda team_id, **kw: f"Manager {team_id}",
            get_manager_guid=lambda team_id, **kw: f"owner-{team_id}",
            get_franchise_id=lambda team_id, **kw: f"fid-{team_id}",
        )
        monkeypatch.setattr("multi_league.data_fetchers.espn.espn_api_client.ESPNAPIClient", Client)
        monkeypatch.setattr(
            "multi_league.data_fetchers.espn.espn_league_settings.load_espn_settings",
            lambda *_: {"end_week": max(schedules), "playoff_start_week": 14,
                        "playoff_matchup_period_length": 2 if periods else 1},
        )
        return ctx, league, source, calls
    return install


@pytest.mark.parametrize("archive", [False, True])
def test_full_import_keeps_final_week_only_and_raw_live_scores(provider, archive):
    schedule = {1: [schedule_row()], 2: [schedule_row("UNDECIDED", period=2, scores=(27.5, 3.2))]}
    ctx, _, original, calls = provider(schedule, archive=archive)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026)
    assert frame["week"].tolist() == [1, 1]
    with duckdb.connect(":memory:") as conn:
        # The canonical rows handed to common completed-game metrics/sims.
        assert conn.execute("SELECT COUNT(*), SUM(win), SUM(loss), SUM(tie) FROM frame").fetchone() == (2, 1, 1, 0)
    assert schedule == original
    assert schedule[2][0]["home"]["totalPoints"] == 27.5
    assert calls == [1, 2]


def test_repeated_live_snapshot_does_not_refetch_raw_schedule(provider):
    schedules = {
        1: [schedule_row()],
        2: [schedule_row("UNDECIDED", period=2, scores=(27.5, 3.2))],
        # ESPN repeats the current live snapshot for a future requested week.
        3: [schedule_row("UNDECIDED", period=2, scores=(27.5, 3.2))],
    }
    ctx, _, original, calls = provider(schedules)

    frame = espn_matchups.fetch_espn_matchups(ctx, 2026)

    assert frame is not None
    assert frame.week.tolist() == [1, 1]
    assert frame[["win", "loss", "tie"]].values.tolist() == [[1, 0, 0], [0, 1, 0]]
    assert schedules == original
    assert calls == [1, 2]


@pytest.mark.parametrize("archive", [False, True])
def test_scoped_quick_import_holds_undecided_week(provider, archive):
    ctx, _, _, _ = provider({2: [schedule_row("UNDECIDED", period=2, scores=(27.5, 3.2))]}, archive=archive)
    assert espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[2]) is None


@pytest.mark.parametrize("archive", [False, True])
@pytest.mark.parametrize("winner, expected", [
    ("HOME", [[1, 0, 0], [0, 1, 0]]),
    ("AWAY", [[0, 1, 0], [1, 0, 0]]),
    ("TIE", [[0, 0, 1], [0, 0, 1]]),
])
def test_explicit_final_outcomes_unchanged(provider, archive, winner, expected):
    ctx, _, _, _ = provider({2: [schedule_row(winner, period=2, scores=(10.0, 10.0))]}, archive=archive)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[2])
    assert frame is not None
    assert frame[["win", "loss", "tie"]].values.tolist() == expected
    assert frame.team_points.tolist() == [10.0, 10.0]


@pytest.mark.parametrize("archive", [False, True])
def test_final_playoff_period_allows_declared_bye_without_awarding_win(provider, archive):
    ctx, _, _, _ = provider({14: [schedule_row(period=14, playoff=True), schedule_row(
        "UNDECIDED", period=14, home=3, away=None, scores=(0, 0), playoff=True,
    )]}, archive=archive, current_period=14, scoring_period=14)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[14])
    assert len(frame) == 3
    bye = frame.loc[frame.team_key == "3"].iloc[0]
    assert bye.is_bye_week
    assert frame.win.sum() == 1
    assert frame.loc[frame.team_key == "3", ["team_points", "win", "loss", "tie"]].isna().all().all()


@pytest.mark.parametrize("archive", [False, True])
@pytest.mark.parametrize("scoped", [False, True])
def test_odd_team_regular_bye_keeps_completed_games_without_awarding_a_win(provider, archive, scoped):
    # ESPN league 1454840497 has seven teams: three final games plus an
    # UNDECIDED home-only bye, even after that team's players have scored.
    rows = [
        schedule_row("AWAY", home=11, away=1, scores=(93.22, 164.06)),
        schedule_row("UNDECIDED", home=9, away=None, scores=(121.06, 0)),
        schedule_row("HOME", home=3, away=7, scores=(156.3, 123.4)),
        schedule_row("HOME", home=2, away=4, scores=(164.86, 106.36)),
    ]
    ctx, _, _, _ = provider({1: rows}, archive=archive)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[1] if scoped else None)

    assert frame is not None
    assert set(frame.team_key) == {"1", "2", "3", "4", "7", "9", "11"}
    assert frame.win.sum() == frame.loss.sum() == 3
    bye = frame.loc[frame.team_key.eq("9")]
    assert bye.is_bye_week.tolist() == [1]
    assert bye.opponent.isna().all()
    assert bye[["team_points", "opponent_points", "win", "loss", "tie"]].isna().all().all()


@pytest.mark.parametrize("archive", [False, True])
def test_missing_historical_winner_retains_existing_fallback(provider, archive):
    ctx, _, _, _ = provider({1: [schedule_row(None)]}, archive=archive,
                             current_period=1, scoring_period=1)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2019, weeks=[1])
    assert frame is not None
    assert frame.win.tolist() == [1, 0]


def test_multiweek_playoff_finality_preserves_existing_cumulative_deltas(provider):
    periods = {14: [14, 15]}
    live = {14: [schedule_row("UNDECIDED", period=14, scores=(120, 100), playoff=True)],
            15: [schedule_row("UNDECIDED", period=14, scores=(145, 103), playoff=True)]}
    ctx, _, _, _ = provider(live, current_period=14, scoring_period=15, periods=periods)
    assert espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[14, 15]) is None
    final = {14: [schedule_row(period=14, scores=(120, 100), playoff=True)],
             15: [schedule_row(period=14, scores=(250, 180), playoff=True)]}
    ctx, _, _, _ = provider(final, current_period=15, scoring_period=16, periods=periods)
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[14, 15])
    assert frame.week.tolist() == [14, 14, 15, 15]
    assert frame.team_points.tolist() == [120, 100, 130, 80]


@pytest.mark.parametrize("archive", [False, True])
def test_native_multiweek_period_reaches_canonical_matchups(provider, archive):
    row = schedule_row(period=15, scores=(250, 210), playoff=True)
    row["home"]["pointsByScoringPeriod"] = {"15": 120, "16": 130}
    row["away"]["pointsByScoringPeriod"] = {"15": 100, "16": 110}
    ctx, _, _, _ = provider({15: [row], 16: [row]}, archive=archive,
                            current_period=16, scoring_period=17, periods={15: [15, 16]})
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[15, 16])
    assert frame.week.tolist() == [15, 15, 16, 16]
    assert frame.team_points.tolist() == [120, 100, 130, 110]


def test_raw_period_guard_rejects_mixed_native_graphs():
    assert espn_matchups._raw_schedule_matches_period([
        schedule_row(period=15), schedule_row(period=16),
    ], 16, matchup_periods={15: [15, 16]}) is False


def test_mixed_weekly_and_cumulative_pairs_do_not_double_subtract(provider):
    weekly_first = schedule_row(period=15, scores=(120, 100), playoff=True)
    weekly_last = schedule_row(period=15, scores=(250, 210), playoff=True)
    for row, h, a, week in [(weekly_first, 120, 100, 15), (weekly_last, 130, 110, 16)]:
        row["home"]["pointsByScoringPeriod"] = {str(week): h}
        row["away"]["pointsByScoringPeriod"] = {str(week): a}
    schedules = {
        15: [weekly_first, schedule_row(period=15, scores=(100, 80), home=3, away=4, playoff=True)],
        16: [weekly_last, schedule_row(period=15, scores=(210, 170), home=3, away=4, playoff=True)],
    }
    ctx, _, _, _ = provider(schedules, current_period=16, scoring_period=17, periods={15: [15, 16]})
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[15, 16])
    assert frame.loc[frame.week.eq(16), "team_points"].tolist() == [130, 110, 110, 90]


@pytest.mark.parametrize("winner, final", [("HOME", True), ("UNDECIDED", False)])
def test_championship_subset_uses_outcomes_not_entire_league_inventory(provider, winner, final):
    ctx, league, _, _ = provider({17: [schedule_row(winner, period=17, playoff=True)]},
                                  current_period=17, scoring_period=17)
    league.teams.extend(SimpleNamespace(team_id=i, team_name=f"Eliminated {i}") for i in range(3, 15))
    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[17])
    assert (frame is not None) is final
    if final:
        assert len(frame) == 2


@pytest.mark.parametrize("archive", [False, True])
def test_refresh_playoff_start_keeps_week_15_regular_season(provider, archive, monkeypatch):
    """superleague_v2_0 2026: playoffs start week 16, but a refresh has no cached settings file,
    so the era default (15) turned week 15's regular-season games into playoff games."""
    ctx, _, _, _ = provider(
        {15: [schedule_row(period=15)]}, archive=archive, current_period=16, scoring_period=16,
    )
    ctx.playoff_start_week = None
    monkeypatch.setattr("multi_league.data_fetchers.espn.espn_league_settings.load_espn_settings", lambda *_: None)

    frame = espn_matchups.fetch_espn_matchups(ctx, 2026, weeks=[15], playoff_start_week=16)

    assert frame["is_playoffs"].astype(int).tolist() == [0, 0]
    assert frame["is_consolation"].astype(int).tolist() == [0, 0]


@pytest.mark.parametrize(("current", "latest", "periods", "expected"), [
    (16, 16, {str(w): [w] for w in range(1, 17)}, 16),                         # championship being played
    (16, 17, {str(w): [w] for w in range(1, 17)}, 17),                         # week 16 final is over
    (17, 19, {str(w): [w] for w in range(1, 18)}, 18),                         # finished 2025 league
    (15, 17, {**{str(w): [w] for w in range(1, 15)}, "15": [15, 16]}, 16),     # two-week final is over
    (15, 16, {**{str(w): [w] for w in range(1, 15)}, "15": [15, 16]}, 15),     # second leg being played
    (9, 9, {str(w): [w] for w in range(1, 18)}, 9),
    (9, 12, None, 9),                                                          # no map: ESPN's own value
    (0, 19, {"1": [1]}, None),
])
def test_season_boundary_moves_past_the_championship_once_it_is_scored(current, latest, periods, expected):
    """ESPN never advances currentMatchupPeriod past the last round, so the title game looked live forever."""
    from multi_league.core.espn_playoff_settings import espn_live_matchup_boundary

    assert espn_live_matchup_boundary(
        current, matchup_periods=periods, latest_scoring_period=latest,
    ) == expected


def test_championship_week_is_complete_only_after_espn_scores_past_it():
    periods = {str(week): [week] for week in range(1, 17)}
    league = SimpleNamespace(
        currentMatchupPeriod=16, nfl_week=16, settings=SimpleNamespace(matchup_periods=periods),
    )
    assert espn_matchups._espn_week_period_complete(league, 15) is True
    assert espn_matchups._espn_week_period_complete(league, 16) is False
    league.nfl_week = 17
    assert espn_matchups._espn_week_period_complete(league, 16) is True
