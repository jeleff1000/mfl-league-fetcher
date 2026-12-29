"""Follow each manager's team from season to season when one Yahoo account id covers several teams.

Several teams can share one account id: one owner running two teams, or two people whose
hidden accounts both show only the nickname "Sam". Yahoo renews a league as a new league
and hands out team numbers (``.t.8``) again every season, so a team number says nothing
about who ran number 8 the year before. Found 2026-12-28: slot 8 was one Sam through 2023
and the other Sam from 2024, and splitting by slot swapped their histories.

Measured on 10,286 pairs of seasons whose managers have a real account id: the same slot a
year later is the same person 47.7% of the time, the same team name 99.4%.

What carries over, strongest first: the identity already published for that very team, the
team's name, a manager name the league owner supplied, and only then the slot. Within one
season every team belongs to a different branch, always. A team nothing identifies becomes
its own branch when the account id is only a shared nickname: the owner can merge two
managers in Settings but cannot take one apart.

Only for Yahoo. ESPN team ids and Sleeper roster ids are stable across seasons.
"""

from __future__ import annotations

import logging
import os
import re
import unicodedata
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from functools import lru_cache

logger = logging.getLogger(__name__)

HIDDEN_BASE = "--hidden--"
NICKNAME_BASE_PREFIX = "yh-nick-"
_YAHOO_TEAM_KEY = re.compile(r"^\d+\.l\.\d+\.t\.(\d+)$")

_NAME_SAME_NEAREST = 100
_NAME_SAME_EVER = 90
_NAME_PART_NEAREST = 70
_NAME_PART_EVER = 60
_MANAGER_SAME = 45
_SLOT_PUBLISHED = 40
_SLOT_SAME_NEXT_SEASON = 30
_EVIDENCE = 30  # anything weaker does not link two seasons by itself


def yahoo_team_slot(team_key: object) -> str:
    match = _YAHOO_TEAM_KEY.match(str(team_key or "").strip())
    return match.group(1) if match else ""


def name_key(value: object) -> str:
    """A name without case, accents, spaces, punctuation or emoji, in any script."""
    if value is None or value != value:
        return ""
    text = unicodedata.normalize("NFKD", str(value)).casefold()
    return "".join(ch for ch in text if ch.isalnum())


@dataclass(frozen=True)
class TeamSeason:
    """One Yahoo team in one season, still under its shared account id."""

    base: str
    year: int
    team_key: str
    team_names: tuple[str, ...] = ()
    managers: tuple[str, ...] = ()
    first_week: int = 1

    @property
    def slot(self) -> str:
        return yahoo_team_slot(self.team_key)


@dataclass
class Branch:
    """One manager under a shared account id, as the identity registry knows them."""

    base: str
    key: str
    index: int
    team_names: set[str] = field(default_factory=set)
    managers: set[str] = field(default_factory=set)
    slots: set[str] = field(default_factory=set)
    years: set[int] = field(default_factory=set)
    seasons: dict[int, TeamSeason] = field(default_factory=dict)

    def distance(self, year: int) -> int:
        known = self.seasons.keys() | self.years
        return min((abs(y - year) for y in known), default=10_000)

    def nearest(self, year: int) -> TeamSeason | None:
        if not self.seasons:
            return None
        return self.seasons[min(self.seasons, key=lambda y: (abs(y - year), y))]

    def add(self, team: TeamSeason) -> None:
        self.seasons[team.year] = team
        self.years.add(team.year)
        self.team_names |= {name_key(n) for n in team.team_names} - {""}
        self.managers |= {name_key(m) for m in team.managers} - {""}
        self.slots |= {team.slot} - {""}


def _part_of(names: set[str], others: set[str]) -> bool:
    return any(min(len(a), len(b)) >= 4 and (a in b or b in a) for a in names for b in others)


def _score(team: TeamSeason, branch: Branch, *, own_manager: str) -> int:
    names = {name_key(n) for n in team.team_names} - {""}
    nearest = branch.nearest(team.year)
    near_names = {name_key(n) for n in nearest.team_names} - {""} if nearest else set()
    if names & near_names:
        score = _NAME_SAME_NEAREST
    elif names & branch.team_names:
        score = _NAME_SAME_EVER
    elif _part_of(names, near_names):
        score = _NAME_PART_NEAREST
    elif _part_of(names, branch.team_names):
        score = _NAME_PART_EVER
    else:
        score = 0
    if own_manager and own_manager in branch.managers:
        score += _MANAGER_SAME
    if nearest and nearest.slot and nearest.slot == team.slot and abs(nearest.year - team.year) <= 1:
        score += _SLOT_SAME_NEXT_SEASON
    elif not branch.seasons and team.slot in branch.slots and team.year in branch.years:
        # Only the registry is at hand: it published this slot for this branch and season.
        score += _SLOT_PUBLISHED
    return score


def _slot_order(team: TeamSeason) -> tuple[int, int, str]:
    return (team.first_week, int(team.slot) if team.slot else 10**9, team.team_key)


def _place_season(year: int, teams: list[TeamSeason], branches: list[Branch], placed: dict[str, Branch]) -> None:
    """Give every team of one season its own branch: by evidence, then by elimination, then a new one."""
    taken = {b.key for b in branches if year in b.seasons}
    open_teams = sorted((t for t in teams if t.team_key not in placed), key=_slot_order)
    manager_of = {t.team_key: {name_key(m) for m in t.managers} - {""} for t in teams}

    def own_manager(team: TeamSeason) -> str:
        """The manager name, only where it tells this team apart from its siblings and one branch from the rest."""
        for manager in sorted(manager_of[team.team_key]):
            shared = any(manager in names for key, names in manager_of.items() if key != team.team_key)
            if not shared and sum(manager in b.managers for b in branches) == 1:
                return manager
        return ""

    def assign(team: TeamSeason, branch: Branch) -> None:
        branch.add(team)
        taken.add(branch.key)
        placed[team.team_key] = branch
        open_teams.remove(team)

    scored = sorted(
        ((_score(t, b, own_manager=own_manager(t)), t, b) for t in open_teams for b in branches if b.key not in taken),
        key=lambda row: (-row[0], row[2].distance(year), row[2].index, _slot_order(row[1])),
    )
    for score, team, branch in scored:
        if score >= _EVIDENCE and team in open_teams and branch.key not in taken:
            assign(team, branch)

    base = teams[0].base
    one_real_account = base != HIDDEN_BASE and not base.startswith(NICKNAME_BASE_PREFIX)
    for team in list(open_teams):
        free = [b for b in branches if b.key not in taken] if one_real_account else []
        if free:
            # One person's teams: a renamed team is still one of theirs.
            assign(team, min(free, key=lambda b: (team.slot not in b.slots, b.distance(year), b.index)))
            continue
        key = f"team_slot:{team.slot}"
        if key in {b.key for b in branches}:
            key = f"team_slot:{team.slot}:{year}"
        branch = Branch(base=base, key=key, index=max((b.index for b in branches), default=0) + 1)
        branches.append(branch)
        assign(team, branch)


def link_team_seasons(
    teams: Iterable[TeamSeason],
    branches: Iterable[Branch] = (),
    pins: Mapping[str, str] | None = None,
) -> dict[str, Branch]:
    """Return ``team_key -> branch`` for every Yahoo team-season given.

    ``branches``: managers the identity registry already knows (their ids are kept).
    ``pins``: ``team_key -> branch key`` as published on the site. A published season is
    never re-decided, so corrections made there survive an update or a re-import. Two teams
    of one season pinned to the same branch contradict each other and count for nothing.
    """
    pins = dict(pins or {})
    by_base: dict[str, dict[int, list[TeamSeason]]] = {}
    for team in teams:
        if team.slot:
            by_base.setdefault(team.base, {}).setdefault(int(team.year), []).append(team)
    known: dict[str, list[Branch]] = {}
    for branch in sorted(branches, key=lambda b: (b.base, b.index)):
        known.setdefault(branch.base, []).append(branch)

    links: dict[str, Branch] = {}
    for base, seasons in by_base.items():
        own = known.get(base, [])
        by_key = {b.key: b for b in own}
        placed: dict[str, Branch] = {}
        for year, season in seasons.items():
            wanted = [pins.get(t.team_key) for t in season]
            for team, key in zip(season, wanted):
                if key in by_key and wanted.count(key) == 1:
                    by_key[key].add(team)
                    placed[team.team_key] = by_key[key]
        todo = {y for y, season in seasons.items() if any(t.team_key not in placed for t in season)}
        while todo:
            settled = {y for b in own for y in (b.seasons.keys() | b.years)}
            # Walk outwards from what is known, one season at a time, so each step compares neighbours.
            year = min(todo, key=lambda y: (min((abs(y - s) for s in settled), default=0), y))
            _place_season(year, seasons[year], own, placed)
            todo.discard(year)
        links.update(placed)
    return links


def _parts(value: object, separator: str) -> set[str]:
    if value is None or value != value:
        return set()
    return {part.strip() for part in str(value).split(separator) if part.strip()}


def registry_branches(rows: Iterable[Mapping[str, object]]) -> tuple[list[Branch], dict[str, str]]:
    """``franchise_identity_registry`` rows as branches, plus ``branch key -> published franchise id``."""
    branches: list[Branch] = []
    resolved: dict[str, str] = {}
    for row in rows:
        base, franchise = (str(row.get(c) or "").strip() for c in ("base_franchise_id", "resolved_franchise_id"))
        key = str(row.get("identity_key") or row.get("branch_key") or "").strip()
        if not (base and franchise and key) or (base, key) in {(b.base, b.key) for b in branches}:
            continue
        index = row.get("team_index")
        if index is None or index != index:
            tail = franchise.rsplit("_", 1)[-1]
            index = int(tail) if tail.isdigit() else len(branches) + 1
        slot = re.match(r"^team_slot:(\d+)", key)
        years = {int(y) for y in _parts(row.get("active_years"), ",") if y.isdigit()}
        branches.append(Branch(
            base=base, key=key, index=int(index),
            team_names={name_key(n) for n in _parts(row.get("known_team_names"), "|")} - {""},
            managers={name_key(m) for m in _parts(row.get("known_manager_names"), "|")} - {""},
            slots=_parts(row.get("known_team_slots"), "|") | ({slot.group(1)} if slot else set()),
            years=years,
        ))
        resolved[f"{base}\n{key}"] = franchise
    return branches, resolved


def plain_records(frame) -> list[dict[str, object]]:
    """Rows of a pandas frame with every kind of missing value as ``None``."""
    return frame.astype(object).where(frame.notna(), None).to_dict("records")


def link_with_published(
    teams: Iterable[TeamSeason],
    registry_rows: Iterable[Mapping[str, object]] = (),
    published: Iterable[Mapping[str, object]] = (),
) -> dict[str, tuple[str, str, int]]:
    """Return ``team_key -> (branch key, franchise id, branch index)`` for ``teams``.

    ``published``: the site's own ``year, team_key, team_name, manager, franchise_id`` rows.
    They pin the seasons they cover and are the history a new season is compared with.
    """
    teams = [t for t in teams if t.slot]
    branches, resolved = registry_branches(registry_rows)
    bases = {t.base for t in teams}
    by_franchise = {resolved[f"{b.base}\n{b.key}"]: b for b in branches if b.base in bases}
    given = {t.team_key for t in teams}
    history: dict[str, TeamSeason] = {}
    pins: dict[str, str] = {}
    for row in published:
        branch = by_franchise.get(str(row.get("franchise_id") or "").strip())
        team_key = str(row.get("team_key") or "").strip()
        if branch is None or not yahoo_team_slot(team_key):
            continue
        pins[team_key] = branch.key
        if team_key not in given:
            history[team_key] = TeamSeason(
                branch.base, int(row["year"]), team_key,
                (str(row.get("team_name") or ""),), (str(row.get("manager") or ""),),
            )
    links = link_team_seasons([*teams, *history.values()], branches, pins)
    return {
        t.team_key: (b.key, resolved.get(f"{b.base}\n{b.key}") or f"{b.base}_{b.index}", b.index)
        for t in teams
        for b in (links[t.team_key],)
    }


@lru_cache(maxsize=4)
def load_published_team_seasons(db_name: str) -> tuple[dict[str, object], ...]:
    """Every Yahoo team-season the site shows for this league, once per process.

    Best effort, like the identity registry read: without it the registry alone decides.
    """
    if not os.environ.get("DATABASE_SERVER_URL") or not os.environ.get("DATABASE_READ_TOKEN"):
        return ()
    from multi_league.core.readers.fly_reader import FlyReader, FlyReaderError

    reader = FlyReader()
    reader.MAX_RETRIES, reader.TIMEOUT_SECONDS = 2, 10
    safe_db = db_name.replace("'", "''")
    try:
        frame = reader.query_df(
            "SELECT year, team_key, MIN(team_name) AS team_name, MIN(manager) AS manager, "
            "MIN(franchise_id) AS franchise_id FROM public.matchup "
            f"WHERE db_name = '{safe_db}' AND LOWER(platform) = 'yahoo' "
            "AND team_key IS NOT NULL AND franchise_id IS NOT NULL "
            "GROUP BY year, team_key HAVING COUNT(DISTINCT franchise_id) = 1",
            database="___leagues",
        )
    except (FlyReaderError, RuntimeError) as exc:
        logger.info("[YAHOO_TEAM_LINKS] %s: published seasons not read (skip): %s", db_name, exc)
        return ()
    return tuple(plain_records(frame))
