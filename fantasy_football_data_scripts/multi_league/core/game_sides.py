"""Every game has two teams: find games that kept only one of them.

A matchup row names its opponent. When that opponent has no row of its own in the same
week, one side of a real game was lost on the way: the team's record, points and
head-to-head are short by one game, and in a playoff week the import even fills the hole
with a made-up bye. Found 2026-12-28: Yahoo recovery dropped one side whenever two
accounts with the same nickname met. The coverage audit reported it, gave up after four
tries, and nothing kept a record of it. An import still publishes; ``import_ledger`` writes
down what this finds.

Checked on every published league of every platform on 2026-12-29: the only games
with one side were those of that bug, so a hit is a defect of ours and never a league rule
(byes, odd team counts, median games and guillotine weeks name no opponent).
"""

from __future__ import annotations

from collections.abc import Sequence


# (the opponent named on the row, the same id on the opponent's own row), surest first
_OPPONENT_KEYS = (("opponent_team_key", "team_key"), ("opponent_franchise_id", "franchise_id"))


def one_sided_games(conn, db_names: Sequence[str] = ()) -> list[tuple[int, int, str]]:
    """``(year, week, missing opponent)`` for each game whose other side has no row."""
    columns = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_catalog = current_database() "
            "AND table_schema = 'public' AND table_name = 'matchup'"
        ).fetchall()
    }
    keys = [(opponent, own) for opponent, own in _OPPONENT_KEYS if {opponent, own} <= columns]
    if not keys or not {"year", "week"} <= columns:
        return []

    def present(alias: str, column: str) -> str:
        value = f"TRIM(CAST({alias}.{column} AS VARCHAR))"
        return f"CASE WHEN LOWER({value}) IN ('', 'nan', 'none', '<na>') THEN NULL ELSE {value} END"

    scope, same_league = "TRUE", ""
    if "db_name" in columns:
        same_league = "AND b.db_name IS NOT DISTINCT FROM a.db_name"
        if db_names:
            names = ", ".join("'" + str(name).replace("'", "''") + "'" for name in db_names)
            scope = f"(a.db_name IN ({names}) OR a.db_name IS NULL OR TRIM(a.db_name) = '')"
    found: set[tuple[int, int, str]] = set()
    seen = "FALSE"
    for opponent, own in keys:
        # A row is judged once, by the surest id it carries.
        rows = conn.execute(
            f"""
            SELECT DISTINCT a.year, a.week, {present('a', opponent)}
            FROM public.matchup a
            WHERE {scope} AND a.year IS NOT NULL AND a.week IS NOT NULL
              AND {present('a', opponent)} IS NOT NULL AND NOT ({seen})
              AND NOT EXISTS (
                  SELECT 1 FROM public.matchup b
                  WHERE b.year = a.year AND b.week = a.week {same_league}
                    AND {present('b', own)} = {present('a', opponent)}
              )
            """
        ).fetchall()
        found.update((int(year), int(week), str(missing)) for year, week, missing in rows)
        seen = f"({seen}) OR {present('a', opponent)} IS NOT NULL"
    return sorted(found)
