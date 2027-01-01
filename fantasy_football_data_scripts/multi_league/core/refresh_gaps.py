"""A refresh saves what it got and writes down what it did not get.

A refresh merges the provider's rows over the stored season, so whatever is missing keeps
its stored value. A missing opponent, an odd week, a player nobody knows yet or a sum that
does not add up is therefore a note for the ledger (``import_ledger``), never a reason to
refuse the whole update: until 2026-12-30 one odd week kept a league from updating at all.

A refresh stops only when saving would do damage (``StoredDataAtRisk``: rows that are
already published would disappear, or a game would count twice; ``PreservationError``: past
seasons or the user's own settings would change) or when the provider gave nothing to save.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

import pandas as pd

from multi_league.core.league_refresh import RefreshScopeError
from multi_league.core.league_update_validation import IncompleteSourceError, StoredDataAtRisk


class RefreshGaps(list):
    """The notes of one refresh, in the order they were found."""

    def __init__(self) -> None:
        super().__init__()
        # True when asking the provider again may fill a gap: the update then stays
        # on offer. An odd but final answer would only come back the same.
        self.fetch_again = False

    def note(self, message: object, *, fetch_again: bool = False) -> None:
        text = " ".join(str(message).split())[:400]
        self.fetch_again = self.fetch_again or fetch_again
        if text not in self:
            self.append(text)
            print(f"[LEDGER] {text} | the refresh goes on", flush=True)

    def check(
        self, step: Callable[..., Any], *args: Any, otherwise: Any = None, fetch_again: bool = False, **kwargs: Any,
    ) -> Any:
        """Run a completeness check; a finding is noted and ``otherwise`` returned."""
        try:
            return step(*args, **kwargs)
        except StoredDataAtRisk:
            raise
        except (IncompleteSourceError, RefreshScopeError) as exc:
            self.note(exc, fetch_again=fetch_again)
            return otherwise

    def usable_rows(
        self, frame: Any, *, season: int, keys: Sequence[str], what: str, unique: bool = True,
    ) -> pd.DataFrame:
        """The rows that say which season, week and team they belong to, each once."""
        needed = ["year", "week", *keys]
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            return pd.DataFrame()
        missing = [column for column in needed if column not in frame.columns]
        if missing:
            self.note(f"{what} came back without {', '.join(missing)}", fetch_again=True)
            return pd.DataFrame()
        good = pd.to_numeric(frame["year"], errors="coerce").eq(int(season))
        good &= pd.to_numeric(frame["week"], errors="coerce").notna()
        for column in keys:
            good &= frame[column].notna() & frame[column].astype(str).str.strip().ne("")
        if unique:
            good &= ~frame.duplicated(needed, keep="last")
        if good.all():
            return frame
        self.note(f"{what}: {int((~good).sum())} of {len(frame)} rows without a usable season, week or team, or twice")
        kept = frame.loc[good].copy()
        kept.attrs = dict(frame.attrs)
        return kept

    def fuller_schedule_weeks(
        self, local_db: Any, schedule: pd.DataFrame | None, *, season: int, teams: int, last_week: int,
    ) -> pd.DataFrame | None:
        """Leave out a regular-season week that came back shorter than it is stored.

        A schedule week is replaced as a whole, so saving the short answer would take
        the other teams' rows off the site.
        """
        if (
            schedule is None or schedule.empty or not {"week", "franchise_id"} <= set(schedule.columns)
            or not local_db.table_exists("schedule")
        ):
            return schedule
        stored = local_db.read_table("schedule", year=int(season))
        if stored is None or stored.empty or not {"week", "franchise_id"} <= set(stored.columns):
            return schedule

        def teams_by_week(frame: pd.DataFrame) -> dict[int, int]:
            weeks = pd.to_numeric(frame["week"], errors="coerce")
            counts = frame["franchise_id"].groupby(weeks).nunique()
            return {int(week): int(count) for week, count in counts.items()}

        held = teams_by_week(stored)
        short = sorted(
            week for week, count in teams_by_week(schedule).items()
            if week <= int(last_week) and count < int(teams) and held.get(week, 0) > count
        )
        if not short:
            return schedule
        self.note(f"schedule weeks {short} came back with fewer teams than stored; the stored weeks stay", fetch_again=True)
        return schedule.loc[~pd.to_numeric(schedule["week"], errors="coerce").isin(short)].copy()

    def one_sided_games(self, conn: Any, db_name: str) -> None:
        """Note games that are about to be saved with only one of their two teams."""
        try:
            from multi_league.core.game_sides import one_sided_games

            found = one_sided_games(conn, [db_name])
        except Exception as exc:
            print(f"[LEDGER] games could not be checked ({type(exc).__name__}) | the refresh goes on", flush=True)
            return
        for year, week, opponent in found:
            self.note(f"{year} week {week}: opponent {opponent} has no row of its own")

    def write(self, db_name: str) -> bool:
        """Put the notes in the ledger, or close the last entry when there are none.

        Runs after the save, so it never costs the refresh anything (``note`` does not raise).
        """
        from multi_league.core.import_ledger import REFRESH_GAPS, note

        return note(db_name, REFRESH_GAPS, "completeness", self, timeout_seconds=6)
