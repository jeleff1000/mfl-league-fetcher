"""What an import could not get right, written down beside the data.

An import always publishes: a league with one missing game is worth more than no league.
What is missing goes to ``fleet_health.validation_results``, the table the fleet validator
fills, so there is one list of open problems per league. Nothing here can stop, fail or
hold up an import: every call returns True or False and never raises.

A row is written when something is missing, and once more (``passed``) when a later import
of that league finds it repaired. The latest row of a league and check is its state:

    python -m multi_league.core.import_ledger      # what is open now
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable

logger = logging.getLogger(__name__)

TABLE = "fleet_health.validation_results"
ONE_SIDED = "matchups_symmetry"  # the fleet validator's name for the same defect
FETCH_GAPS = "import_fetch_gaps"
REFRESH_GAPS = "refresh_gaps"  # league updates (refresh_gaps.py)
_LISTED = 40


def _text(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def note(db_name: str, check: str, page: str, found: Iterable[object], *, all_seasons: bool = True,
         timeout_seconds: int = 20) -> bool:
    """Write down what is missing, or, when every season was looked at, that it is repaired."""
    try:
        from multi_league.core.fly_writer import FlyWriter

        items = [str(item) for item in found]
        if not items and not all_seasons:
            return True
        detail = "; ".join(items[:_LISTED]) + (f"; and {len(items) - _LISTED} more" if len(items) > _LISTED else "")
        same = f"db_name = {_text(db_name)} AND check_name = {_text(check)}"
        last = f"(SELECT passed FROM {TABLE} WHERE {same} ORDER BY run_timestamp DESC LIMIT 1)"
        FlyWriter().execute(
            f"INSERT INTO {TABLE} (run_id, run_timestamp, validator_version, db_name, check_name, page, severity, "
            "passed, fail_count, threshold, skipped, suppressed, fix_action, description, errored) "
            f"SELECT {_text('import-' + os.environ.get('GITHUB_RUN_ID', 'local'))}, CAST(now() AS TIMESTAMP), 'import', "
            f"{_text(db_name)}, {_text(check)}, {_text(page)}, 'ERROR', {'FALSE' if items else 'TRUE'}, {len(items)}, 0, "
            f"FALSE, FALSE, 'reimport', {_text(detail or 'repaired')}, FALSE"
            + ("" if items else f" WHERE {last} = FALSE"),
            database="___ops",
            timeout_seconds=timeout_seconds,
            max_retries=2 if items else 1,
        )
        if items:
            logger.warning("[LEDGER] %s: %d noted, the import goes on", check, len(items))
        return True
    except Exception as exc:
        logger.warning("[LEDGER] %s could not be noted (%s), the import goes on", check, type(exc).__name__)
        return False


def note_one_sided_games(conn, db_name: str, *, all_seasons: bool = True) -> bool:
    """Games about to be published with only one of their two teams."""
    try:
        from multi_league.core.game_sides import one_sided_games

        found = [f"{year} week {week}: {opponent}" for year, week, opponent in one_sided_games(conn, [db_name])]
    except Exception as exc:
        logger.warning("[LEDGER] games could not be checked (%s), the import goes on", type(exc).__name__)
        return False
    return note(db_name, ONE_SIDED, "matchups", found, all_seasons=all_seasons)


def note_fetch_gaps(db_name: str, gaps: Iterable[object]) -> bool:
    """What the provider did not give after all tries."""
    return note(db_name, FETCH_GAPS, "completeness", (f"{gap.fetcher} {gap.year} {gap.detail}" for gap in gaps))


def open_entries() -> list[dict]:
    """The latest entry of each league and check, where it is still open."""
    from multi_league.core.readers.fly_reader import FlyReader

    return FlyReader().query(
        f"SELECT db_name, check_name, fail_count, run_timestamp, description FROM {TABLE} "
        f"WHERE check_name IN ({_text(ONE_SIDED)}, {_text(FETCH_GAPS)}, {_text(REFRESH_GAPS)}) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY db_name, check_name ORDER BY run_timestamp DESC) = 1 AND NOT passed "
        "ORDER BY run_timestamp DESC",
        database="___ops",
    )


if __name__ == "__main__":
    for entry in open_entries():
        print(entry["run_timestamp"], entry["db_name"], entry["check_name"], entry["fail_count"], "|", entry["description"])
