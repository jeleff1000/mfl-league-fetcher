"""Yahoo's own playoff seeds, applied to final_playoff_seed after brackets are shaped.

Joe 12-15. Audit of 102 finished Yahoo seasons (8 leagues, 2009-2025): Yahoo's
``team_standings.playoff_seed`` matched the bracket actually played (field, byes,
round-1 pairings) in 101; our computed seeds contradicted it in 35 of 103
(division-seeding guesses, tiebreakers). The one Yahoo miss (wakanda_zoes 2020)
is a season whose own bracket rows are broken.

Rules (so brackets cannot move):
- Runs only after both bracket tracers. Bracket membership, rounds, champions
  and placements still come from played games; only final_playoff_seed is set.
- Yahoo's seeds must run 1..S with no gaps or repeats.
- Once playoff games are played, Yahoo's seeds are applied only when they agree
  with the played bracket. Before that, Yahoo must seed at least every playoff
  slot (it seeds only bracket teams in leagues without a consolation bracket,
  e.g. killian_s_league 2026: 8 of 12).
- Teams Yahoo leaves unseeded (no postseason game) keep our order, numbered
  after Yahoo's last seed, so a season never holds a duplicate seed.
- Any fetch, identity or validation problem leaves our seeds untouched.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

STANDINGS_URL = "https://fantasysports.yahooapis.com/fantasy/v2/league/{league_key}/standings"


def _find(value: Any, key: str) -> Any:
    if isinstance(value, list):
        for item in value:
            found = _find(item, key)
            if found is not None:
                return found
        return None
    if isinstance(value, dict):
        if key in value:
            return value[key]
        for item in value.values():
            found = _find(item, key)
            if found is not None:
                return found
    return None


def parse_standings_seeds(payload: dict) -> dict[str, int | None]:
    """{team_key: playoff_seed or None} from a Yahoo standings JSON payload."""
    teams = _find(payload, "teams")
    seeds: dict[str, int | None] = {}
    if not isinstance(teams, dict):
        return seeds
    for key, team in teams.items():
        if not str(key).isdigit():
            continue
        team_key = _find(team, "team_key")
        standings = _find(team, "team_standings") or {}
        raw = standings.get("playoff_seed") if isinstance(standings, dict) else None
        if team_key:
            seeds[str(team_key)] = int(raw) if str(raw or "").strip().isdigit() and int(raw) > 0 else None
    return seeds


def fetch_standings_seeds(oauth_session: Any, league_key: str) -> dict[str, int | None]:
    # format as a param: the cookie-auth session defaults a missing one to xml.
    response = oauth_session.get(STANDINGS_URL.format(league_key=league_key), params={"format": "json"}, timeout=30)
    return parse_standings_seeds(response.json())


def resolve_season_seeds(
    season: pd.DataFrame,
    provider: dict[str, int | None],
    *,
    playoff_teams: int | None,
) -> tuple[dict[str, int] | None, str]:
    """Validate Yahoo seeds for one season; return {franchise_id: seed} or (None, reason).

    ``season`` holds this season's matchup rows: franchise_id, team_key, week,
    is_playoffs, team_points, opponent_franchise_id, final_playoff_seed.
    """
    rows = season.dropna(subset=["franchise_id"])
    if rows.empty:
        return None, "no_rows"
    team_to_fid = (
        rows.dropna(subset=["team_key"]).astype({"team_key": str})
        .groupby("team_key")["franchise_id"].agg(lambda v: set(v.astype(str)))
    )
    if any(len(fids) != 1 for fids in team_to_fid):
        return None, "ambiguous_identity"
    fid_by_team = {team: next(iter(fids)) for team, fids in team_to_fid.items()}
    franchises = set(rows["franchise_id"].astype(str))
    seeded = {team: seed for team, seed in provider.items() if seed is not None}
    if not seeded:
        return None, "no_provider_seeds"
    if any(team not in fid_by_team for team in seeded):
        return None, "unmapped_team"
    seeds = {fid_by_team[team]: seed for team, seed in seeded.items()}
    if len(seeds) != len(seeded) or len(set(seeds.values())) != len(seeds):
        return None, "duplicate_seed"
    if sorted(seeds.values()) != list(range(1, len(seeds) + 1)):
        return None, "seed_gap"

    is_playoffs = pd.to_numeric(rows["is_playoffs"].astype("float"), errors="coerce").fillna(0)
    played = rows[(is_playoffs == 1) & (pd.to_numeric(rows["team_points"], errors="coerce").fillna(0) > 0)]
    if played.empty:
        # No playoff game yet: Yahoo must seed every playoff slot (the whole
        # league when the playoff size is unknown).
        n = int(playoff_teams or 0)
        if len(seeds) < (n if n >= 2 else len(franchises)):
            return None, "incomplete_in_season"
    else:
        # Checked against the games actually played, which works mid-playoffs
        # too (bye teams have not played yet): round-1 teams hold seeds k+1..N,
        # pairings sum to k+1+N, and every team that played is in the top N.
        n = int(playoff_teams or 0)
        first_week = played["week"].min()
        first = played[played["week"] == first_week]
        first_teams = set(first["franchise_id"].astype(str))
        k = n - len(first_teams)
        if n < 2 or k < 0:
            return None, "field_size_mismatch"
        if {f for f, s in seeds.items() if k < s <= n} != first_teams:
            return None, "first_round_field_mismatch"
        sums = {
            seeds.get(str(a), 0) + seeds.get(str(b), 0)
            for a, b in first[["franchise_id", "opponent_franchise_id"]].itertuples(index=False)
        }
        if sums != {k + 1 + n}:
            return None, "first_round_mismatch"
        field = set(played["franchise_id"].astype(str))
        if not field <= {f for f, s in seeds.items() if s <= n}:
            return None, "field_mismatch"

    # Teams Yahoo did not seed (no postseason game): our order, after Yahoo's last seed.
    missing = franchises - set(seeds)
    if missing:
        ours = (
            rows.sort_values("week").groupby(rows["franchise_id"].astype(str))["final_playoff_seed"]
            .agg(lambda v: v.dropna().iloc[-1] if v.notna().any() else float("inf"))
        )
        start = max(seeds.values())
        for offset, fid in enumerate(sorted(missing, key=lambda f: (ours.get(f, float("inf")), f)), start=1):
            seeds[fid] = start + offset
    return seeds, "applied"


def apply_yahoo_provider_seeds(
    enricher: Any,
    ctx: Any,
    *,
    years: list[int] | None = None,
    fetch: Callable[[Any, str], dict[str, int | None]] | None = None,
) -> dict[int, str]:
    """Set final_playoff_seed from Yahoo's standings for each validated Yahoo season.

    ``enricher`` is the SQLEnrichments instance that just ran (its connection,
    qualified names and db filter); ``ctx`` supplies the OAuth session and each
    season's league key. Returns {year: outcome}. Never raises: a failure keeps
    our seeds for that season.
    """
    outcomes: dict[int, str] = {}
    fetch = fetch or fetch_standings_seeds
    try:
        conn = enricher._get_connection()
        matchup = enricher._qualified_name("matchup")
        cols = enricher._get_table_columns("matchup")
        needed = {"year", "week", "franchise_id", "team_key", "is_playoffs", "team_points",
                  "opponent_franchise_id", "final_playoff_seed", "platform"}
        if not needed <= set(cols):
            return outcomes
        frame = conn.execute(
            f"SELECT {', '.join(sorted(needed))} FROM {matchup} WHERE {enricher._db_filter()}"
        ).fetchdf()
        settings = {}
        if enricher._table_exists("league_settings"):
            for year, teams in conn.execute(
                f"SELECT year, MAX(TRY_CAST(playoff_teams AS INTEGER)) FROM {enricher._qualified_name('league_settings')} "
                f"WHERE {enricher._db_filter()} GROUP BY year"
            ).fetchall():
                settings[int(year)] = teams
    except Exception as exc:  # never block the pipeline on provider seeds
        logger.warning("[yahoo-seeds] skipped: %s", exc)
        return outcomes

    frame = frame[frame["platform"].astype(str).str.lower() == "yahoo"]
    wanted = sorted(int(y) for y in frame["year"].dropna().unique())
    if years is not None:
        wanted = [y for y in wanted if y in {int(v) for v in years}]
    if not wanted:
        return outcomes  # no Yahoo seasons: nothing to ask Yahoo
    try:
        oauth = ctx.get_oauth_session()
    except Exception as exc:
        logger.warning("[yahoo-seeds] no Yahoo session: %s", exc)
        return {year: f"no_session:{type(exc).__name__}" for year in wanted}
    for year in wanted:
        season = frame[frame["year"] == year]
        try:
            league_key = ctx.get_league_id_for_year(year)
            provider = fetch(getattr(oauth, "session", oauth), league_key)
        except Exception as exc:
            outcomes[year] = f"fetch_failed:{type(exc).__name__}"
            continue
        seeds, outcome = resolve_season_seeds(season, provider, playoff_teams=settings.get(year))
        outcomes[year] = outcome
        if not seeds:
            continue
        mapping = pd.DataFrame({"franchise_id": list(seeds), "seed": list(seeds.values())})
        try:
            conn.register("__yahoo_provider_seeds", mapping)
            try:
                conn.execute(
                    f"UPDATE {matchup} AS m SET final_playoff_seed = s.seed "
                    f"FROM __yahoo_provider_seeds s "
                    f"WHERE m.year = {int(year)} AND CAST(m.franchise_id AS VARCHAR) = s.franchise_id "
                    f"AND m.final_playoff_seed IS DISTINCT FROM s.seed AND {enricher._db_filter('m')}"
                )
            finally:
                conn.unregister("__yahoo_provider_seeds")
        except Exception as exc:  # one UPDATE statement: on failure the season keeps our seeds
            outcomes[year] = f"write_failed:{type(exc).__name__}"
    if outcomes:
        logger.info("[yahoo-seeds] %s", outcomes)
        print(f"[yahoo-seeds] {outcomes}", flush=True)
    return outcomes


def yahoo_provider_seed_hook(ctx: Any, *, years: list[int] | None = None) -> Callable[[Any], dict[int, str]]:
    """The ``provider_seed_hook`` SQLEnrichments runs right after the bracket tracers.

    Running inside ``run_all`` (not after it) lets every later step that copies
    final_playoff_seed (matchup_to_player, cumulative_records, the Sacko rule)
    see Yahoo's seed instead of ours.
    """

    def hook(enricher: Any) -> dict[int, str]:
        return apply_yahoo_provider_seeds(enricher, ctx, years=years)

    return hook
