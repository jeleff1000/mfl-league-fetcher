"""Yahoo's own final standings (``team_standings.rank``) once a season is finished.

Stored as ``provider_final_rank`` on matchup rows; the consolation tracer uses
it as ``placement_rank`` when it agrees with the champion actually played.
Yahoo reports the live standings rank mid-season, so ranks are returned only
when the league resource says ``is_finished``.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

STANDINGS_URL = "https://fantasysports.yahooapis.com/fantasy/v2/league/{league_key}/standings"


def _find(value: Any, key: str) -> Any:
    if isinstance(value, list):
        for child in value:
            found = _find(child, key)
            if found is not None:
                return found
        return None
    if isinstance(value, dict):
        if key in value:
            return value[key]
        for child in value.values():
            found = _find(child, key)
            if found is not None:
                return found
    return None


def final_ranks_from_standings(payload: Any) -> dict[str, int]:
    """{team_key: final rank} from a Yahoo standings JSON payload; {} unless finished."""
    if str(_find(payload, "is_finished") or "").strip().lower() not in {"1", "true"}:
        return {}
    teams = _find(payload, "teams")
    if not isinstance(teams, dict):
        return {}
    ranks: dict[str, int] = {}
    for key, team in teams.items():
        if not str(key).isdigit():
            continue
        team_key = _find(team, "team_key")
        standings = _find(team, "team_standings") or {}
        rank = standings.get("rank") if isinstance(standings, dict) else None
        if team_key and str(rank or "").strip().isdigit():
            ranks[str(team_key)] = int(rank)
    if len(set(ranks.values())) != len(ranks):
        return {}  # a shared rank is not a final order
    return ranks


def fetch_yahoo_final_ranks(oauth: Any, league_key: str) -> dict[str, int]:
    """Best-effort: Yahoo's final standings for one season keyed by team_key."""
    try:
        response = oauth.session.get(
            STANDINGS_URL.format(league_key=league_key), params={"format": "json"}, timeout=30
        )
        return final_ranks_from_standings(response.json())
    except Exception as exc:  # noqa: BLE001 - matchup rows must still be emitted
        logger.warning(f"[yahoo_final_ranks] {league_key}: standings unavailable: {exc}")
        return {}
