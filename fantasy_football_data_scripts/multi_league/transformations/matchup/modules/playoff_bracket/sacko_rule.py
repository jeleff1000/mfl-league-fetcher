"""The Sacko is a lookup on two rankings every season already carries.

A league chooses how its Sacko is decided (Settings -> League Rules):

  * ``consolation_bracket`` (default): the team with the worst
    ``placement_rank`` -- its final finish once the postseason is played.
  * ``regular_season_last``: the team with the worst ``final_playoff_seed`` --
    its regular-season finish.

Neither mode re-reads the bracket. ``placement_rank`` is owned by the
consolation tracer (provider final standings when the platform publishes them)
and ``final_playoff_seed`` by the seeding enrichment, so fixing either ranking
fixes the Sacko with it. The Next.js Settings route applies the same rule when a
league owner changes the setting; keep the two in step.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

CONSOLATION_BRACKET = "consolation_bracket"
REGULAR_SEASON_LAST = "regular_season_last"
SACKO_MODES = (CONSOLATION_BRACKET, REGULAR_SEASON_LAST)


def normalize_sacko_mode(raw: object) -> str:
    """Return a known Sacko mode; anything unknown or empty means the default."""
    text = str(raw or "").strip().lower()
    return text if text in SACKO_MODES else CONSOLATION_BRACKET


def _esc(value: str) -> str:
    return str(value).replace("'", "''")


def _flag(col: str) -> str:
    return f"COALESCE(CAST({col} AS INTEGER), 0)"


def _unique_worst(conn, table: str, year: int, id_col: str, rank_col: str, db_filter: str) -> str | None:
    """The single team holding the worst (largest) value of ``rank_col``.

    Only teams that played a scored game this season count. Returns None when a
    playing team has no rank or the worst rank is shared, rather than guessing.
    """
    rows = conn.execute(
        f"""
        SELECT CAST({id_col} AS VARCHAR) AS team, MAX(TRY_CAST({rank_col} AS INTEGER)) AS rank
        FROM {table}
        WHERE year = {int(year)} AND {db_filter}
          AND {id_col} IS NOT NULL AND team_points IS NOT NULL
        GROUP BY 1
        """
    ).fetchall()
    if not rows or any(rank is None for _team, rank in rows):
        return None
    worst = max(rank for _team, rank in rows)
    holders = [team for team, rank in rows if rank == worst]
    if len(holders) != 1:
        logger.warning(f"[sacko] {year}: {len(holders)} teams share worst {rank_col}={worst}; no Sacko set")
        return None
    return holders[0]


def _postseason_started(conn, table: str, year: int, db_filter: str) -> bool:
    row = conn.execute(
        f"""
        SELECT COUNT(*) FROM {table}
        WHERE year = {int(year)} AND {db_filter}
          AND ({_flag("is_playoffs")} = 1 OR {_flag("is_consolation")} = 1 OR {_flag("champion")} = 1)
        """
    ).fetchone()
    return bool(row and row[0])


def _sacko_week(conn, table: str, year: int, id_col: str, team: str, mode: str, db_filter: str) -> int | None:
    """Which of the Sacko's rows carries the flag.

    regular_season_last: their last regular-season game.
    consolation_bracket: their last postseason game they lost (the game that
    sent them to last place), else their last postseason game, else -- a league
    whose bottom teams play no postseason games -- their last game.
    """
    team_sql = f"CAST({id_col} AS VARCHAR) = '{_esc(team)}'"
    base = f"year = {int(year)} AND {db_filter} AND {team_sql} AND team_points IS NOT NULL"
    postseason = f"({_flag('is_playoffs')} = 1 OR {_flag('is_consolation')} = 1)"
    if mode == REGULAR_SEASON_LAST:
        queries = [f"SELECT MAX(week) FROM {table} WHERE {base} AND NOT {postseason}"]
    else:
        queries = [
            f"SELECT MAX(week) FROM {table} WHERE {base} AND {postseason} AND {_flag('loss')} = 1",
            f"SELECT MAX(week) FROM {table} WHERE {base} AND {postseason}",
            f"SELECT MAX(week) FROM {table} WHERE {base}",
        ]
    for sql in queries:
        row = conn.execute(sql).fetchone()
        if row and row[0] is not None:
            return int(row[0])
    return None


def apply_sacko_rule(
    conn,
    table: str,
    year: int,
    mode: object,
    id_col: str = "franchise_id",
    db_filter: str = "1=1",
) -> str | None:
    """Reset and set ``sacko`` for one season from the league's chosen ranking.

    Returns the Sacko's ``id_col`` value, or None when the season has not
    reached the point the rule needs (postseason started for the regular-season
    rule; placements written for the consolation rule) or the ranking is
    ambiguous.
    """
    mode = normalize_sacko_mode(mode)
    conn.execute(
        f"UPDATE {table} SET sacko = 0 WHERE year = {int(year)} AND {db_filter} AND COALESCE(sacko, 0) <> 0"
    )
    if mode == REGULAR_SEASON_LAST:
        if not _postseason_started(conn, table, year, db_filter):
            return None
        team = _unique_worst(conn, table, year, id_col, "final_playoff_seed", db_filter)
    else:
        team = _unique_worst(conn, table, year, id_col, "placement_rank", db_filter)
    if team is None:
        return None
    week = _sacko_week(conn, table, year, id_col, team, mode, db_filter)
    if week is None:
        logger.info(f"[sacko] {year}: worst team {team} has no qualifying game for mode={mode}; no Sacko set")
        return None
    conn.execute(
        f"""
        UPDATE {table} SET sacko = 1
        WHERE year = {int(year)} AND {db_filter}
          AND CAST({id_col} AS VARCHAR) = '{_esc(team)}' AND week = {week}
        """
    )
    return team
