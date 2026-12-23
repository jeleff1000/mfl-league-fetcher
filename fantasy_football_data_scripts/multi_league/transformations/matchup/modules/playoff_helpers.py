def ensure_normalized(func):
    """Decorator to ensure data normalization"""

    @wraps(func)
    def wrapper(df: pd.DataFrame, *args, **kwargs):
        # Normalize input
        df = normalize_numeric_columns(df)

        # Run transformation
        result = func(df, *args, **kwargs)

        # Normalize output
        result = normalize_numeric_columns(result)

        # Ensure league_id present
        if "league_id" in df.columns:
            league_id = df["league_id"].iloc[0] if len(df) > 0 else None
            if league_id:
                result = ensure_league_id(result, league_id)

        return result

    return wrapper


"""
Playoff Helpers Module

Utility functions for playoff odds calculations.

This module contains helper functions for:
- Matchup canonicalization
- Wins/points aggregation
- Seeding/ranking
- Schedule parsing
- History snapshot generation
"""

from contextlib import contextmanager
from functools import wraps

try:
    from multi_league.shared.import_setup import setup_module_path
except ImportError:
    import sys as _sys
    from pathlib import Path as _Path

    _d = _Path(__file__).resolve().parent
    while not (_d / "shared" / "import_setup.py").exists() and _d != _d.parent:
        _d = _d.parent
    _sys.path.insert(0, str(_d.parent))
    del _d
    from multi_league.shared.import_setup import setup_module_path
setup_module_path()

from core.data_normalization import normalize_numeric_columns, ensure_league_id
import numpy as np
import pandas as pd
from functools import cmp_to_key
from multi_league.core.identity import get_manager_col, get_opponent_col

# Import optimized SQL aggregation functions
# Use relative import since we're in the modules directory
try:
    from .sql_aggregations import (
        get_wins_points_to_date_fast,
        get_history_snapshots_fast,  # noqa: F401 — re-exported for backwards compatibility
    )
except ImportError:
    from sql_aggregations import (
        get_wins_points_to_date_fast,
    )

# -------------------------
# Tiebreaker System
# -------------------------
DEFAULT_TIEBREAKER_ORDER = ["total_points", "head_to_head"]
RECORD_FIRST_SEEDING = "record"
POINTS_FIRST_SEEDING = "points_for"

POINTS_FIRST_SEEDING_ALIASES = {
    "best_score",
    "highest_score",
    "highest_points",
    "pf",
    "point",
    "points",
    "points_for",
    "score",
    "total_points",
    "total_points_for",
    "total_points_scored",
}
RECORD_FIRST_SEEDING_ALIASES = {
    "h2h",
    "head_to_head",
    "head_to_head_record",
    "overall_record",
    "record",
    "standings",
    "win_loss",
    "wins",
}

# ESPN's scheduleSettings.playoffSeedingRule is the playoff seeding TIEBREAKER
# ("Playoff Seeding Tiebreaker" in ESPN league settings), not the primary seed
# order: ESPN always seeds by record. Fleet evidence (2026-11-24): of 917
# completed seasons in 191 leagues tagged TOTAL_POINTS_SCORED, 766 seed exactly
# by record and only 1 orders by points with any record inversion. Seeding them
# points-first ranked a 6-win 7-seed below a 3-win 10-seed.
ESPN_SEEDING_TIEBREAKER_TOKENS = {
    "total_points_scored",
    "h2h_record",
    "intra_division_record",
}


def _normalize_seeding_token(value) -> str:
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass
    token = str(value).strip().lower()
    for ch in (" ", "-", "/", ".", ":"):
        token = token.replace(ch, "_")
    while "__" in token:
        token = token.replace("__", "_")
    return token.strip("_")


def _is_points_first_seed_token(token: str) -> bool:
    return (
        token in POINTS_FIRST_SEEDING_ALIASES
        or "points_for" in token
        or "points_scored" in token
        or "best_score" in token
        or "highest_score" in token
    )


def _is_record_first_seed_token(token: str) -> bool:
    return token in RECORD_FIRST_SEEDING_ALIASES or "record" in token or "win_loss" in token or token == "total_wins"


def normalize_playoff_seeding_rule(
    rule=None,
    rule_by=None,
) -> str:
    """Normalize flat league_settings seeding metadata to a cross-platform rule.

    Default league standings remain record-first. When a platform flattens a
    best-score / total-points setting into the canonical DDL, downstream playoff
    odds should seed by PF first and use wins as the secondary tie-breaker.
    """
    for value in (rule, rule_by):
        token = _normalize_seeding_token(value)
        if not token:
            continue
        if token in ESPN_SEEDING_TIEBREAKER_TOKENS:
            return RECORD_FIRST_SEEDING
        if _is_points_first_seed_token(token):
            return POINTS_FIRST_SEEDING
        if _is_record_first_seed_token(token):
            return RECORD_FIRST_SEEDING

    return RECORD_FIRST_SEEDING


# ---------------------------------------------------------------------------
# When divisions matter for playoff seeding. Every platform can have divisions;
# whether they change the seeds is a platform rule or a league choice:
#   winners_first   - every division winner qualifies and takes the top seeds,
#                     ordered among themselves by record; wildcards follow.
#   winners_qualify - every division winner qualifies, but the field is seeded
#                     by overall record.
#   ignored         - divisions only label teams; seeds are overall record.
# ESPN: always winners_first (support article "Playoff seeding"; matches ESPN's
#   own playoffSeed on all 50 multi-division seasons we hold).
# Sleeper: always winners_first (support article "How do playoff teams get
#   determined?"; 2025 brackets: byes follow division winners in 54 leagues
#   where that differs from overall record, 4 contrary = commissioner seeding).
# Yahoo: the commissioner picks one of the three ("Playoff seeding options",
#   help SLN6528); the API does not expose the choice, so it is read from the
#   league's own past playoff fields and byes (infer_division_seeding_mode).
# A team's division is only used when every team has exactly one and there are
# at least two divisions; anything partial reads as no divisions.
# ---------------------------------------------------------------------------
DIVISION_WINNERS_FIRST = "winners_first"
DIVISION_WINNERS_QUALIFY = "winners_qualify"
DIVISIONS_IGNORED = "ignored"
DIVISION_SEEDING_MODES = (DIVISION_WINNERS_FIRST, DIVISION_WINNERS_QUALIFY, DIVISIONS_IGNORED)
PLATFORM_DIVISION_SEEDING = {"espn": DIVISION_WINNERS_FIRST, "sleeper": DIVISION_WINNERS_FIRST}
LEAGUE_CHOSEN_DIVISION_SEEDING_PLATFORMS = {"yahoo"}
# Kept for callers that ask which platforms always seed division winners first.
DIVISION_WINNER_SEEDING_PLATFORMS = set(PLATFORM_DIVISION_SEEDING)


def _norm_platform(platform) -> str:
    return str(platform or "").strip().lower()


def frame_platform(frame: pd.DataFrame | None) -> str | None:
    """The single platform named in ``frame`` (None when absent or mixed)."""
    if frame is None or frame.empty or "platform" not in frame.columns:
        return None
    platforms = {_norm_platform(p) for p in frame["platform"].dropna().unique()} - {""}
    return next(iter(platforms)) if len(platforms) == 1 else None


# Past seasons registered by an active-season refresh. The refresh transforms
# only the active season (historical rows are held out and restored after), so
# without this a league-chosen mode was inferred from one season and fell back
# to the undecided preference, while a full import read the whole history
# (kmffl 2026: history says record seeding, refresh seeded the division winner
# Jason 2nd ahead of Eleff). Registered rows only add seasons the caller's
# history lacks, so a refresh reaches the same decision as a full import.
_REGISTERED_DIVISION_HISTORY: pd.DataFrame | None = None


@contextmanager
def registered_division_seeding_history(history: pd.DataFrame | None):
    """Make a league's past seasons visible to division_seeding_mode for a block."""
    global _REGISTERED_DIVISION_HISTORY
    previous = _REGISTERED_DIVISION_HISTORY
    _REGISTERED_DIVISION_HISTORY = history if history is not None and not history.empty else None
    try:
        yield
    finally:
        _REGISTERED_DIVISION_HISTORY = previous


def _with_registered_history(history: pd.DataFrame | None) -> pd.DataFrame | None:
    registered = _REGISTERED_DIVISION_HISTORY
    if registered is None or "year" not in registered.columns:
        return history
    if history is None or history.empty or "year" not in history.columns:
        return registered
    present = set(pd.to_numeric(history["year"], errors="coerce").dropna().astype(int))
    extra = registered[~pd.to_numeric(registered["year"], errors="coerce").isin(present)]
    if extra.empty:
        return history
    return pd.concat([history, extra[[c for c in extra.columns if c in history.columns]]], ignore_index=True)


def division_seeding_mode(platform, history: pd.DataFrame | None = None, year=None,
                          identity_col: str = "franchise_id") -> str:
    """How divisions affect this league-season's seeds (one of DIVISION_SEEDING_MODES)."""
    key = _norm_platform(platform)
    if key in PLATFORM_DIVISION_SEEDING:
        return PLATFORM_DIVISION_SEEDING[key]
    if key in LEAGUE_CHOSEN_DIVISION_SEEDING_PLATFORMS:
        history = _with_registered_history(history)
        return infer_division_seeding_mode(_same_platform_seasons(history, key), year, identity_col)
    return DIVISIONS_IGNORED


def _same_platform_seasons(history: pd.DataFrame | None, platform: str) -> pd.DataFrame | None:
    """Seasons played on ``platform`` only (a league can move platforms, e.g. the_league ESPN->Sleeper->Yahoo)."""
    if history is None or history.empty or "platform" not in history.columns or "year" not in history.columns:
        return history
    named = history[history["platform"].notna()]
    per_year = named.groupby("year")["platform"].agg(lambda v: {_norm_platform(p) for p in v})
    keep = [year for year, platforms in per_year.items() if platforms == {platform}]
    return history[history["year"].isin(keep)]


def _division_map(frame: pd.DataFrame | None, identity_col: str) -> dict | None:
    """{team: division} when every team has exactly one division and there are 2+."""
    if frame is None or frame.empty or "division_id" not in frame.columns or identity_col not in frame.columns:
        return None
    rows = frame[[identity_col, "division_id"]].copy()
    rows = rows[rows[identity_col].notna() & (rows[identity_col].astype(str).str.strip() != "")]
    rows["division_id"] = rows["division_id"].map(
        lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) or str(v).strip() in {"", "nan", "None"}
        else str(v).strip()
    )
    teams = set(rows[identity_col])
    known = rows.dropna(subset=["division_id"]).drop_duplicates()
    if known.empty or known[identity_col].duplicated().any() or set(known[identity_col]) != teams:
        return None
    mapping = dict(zip(known[identity_col], known["division_id"]))
    return mapping if len(set(mapping.values())) > 1 else None


def seeding_divisions(frame: pd.DataFrame | None, identity_col: str = "franchise_id",
                      mode: str | None = None) -> dict | None:
    """Return {team identity: division} when divisions change this season's seeds, else None.

    ``mode`` is the league-season's division seeding mode; when omitted the
    platform rule applies (ESPN/Sleeper winners_first; a league-chosen platform
    such as Yahoo needs its inferred mode passed in, so it reads as ignored).
    """
    if mode is None:
        mode = PLATFORM_DIVISION_SEEDING.get(frame_platform(frame) or "", DIVISIONS_IGNORED)
    if mode not in (DIVISION_WINNERS_FIRST, DIVISION_WINNERS_QUALIFY):
        return None
    return _division_map(frame, identity_col)


def _winners_qualify(order: list, winners: set, playoff_slots) -> list:
    """Overall ``order`` with every division winner moved into the playoff field.

    Each winner outside the field replaces the lowest non-winner inside it; the
    field stays in overall order (Yahoo "Division winners advance, but seeded by
    overall standings").
    """
    try:
        slots = int(playoff_slots or 0)
    except (TypeError, ValueError):
        slots = 0
    if slots <= 0:
        return list(order)
    field = list(order[:slots])
    missing = [t for t in order[slots:] if t in winners]
    if not missing:
        return list(order)
    drop: set = set()
    for team in reversed(field):
        if len(drop) == len(missing):
            break
        if team not in winners:
            drop.add(team)
    keep = (set(field) - drop) | set(missing[: len(drop)])
    new_field = [t for t in order if t in keep]
    return new_field + [t for t in order if t not in keep]


def division_winners_qualify(order: list, divisions: dict | None, playoff_slots) -> list:
    """Guarantee each division's first-listed (best) team a playoff spot; seeds stay overall."""
    if not divisions:
        return list(order)
    seen: set = set()
    winners = set()
    for team in order:
        division = divisions.get(team)
        if division is not None and division not in seen:
            seen.add(division)
            winners.add(team)
    return _winners_qualify(list(order), winners, playoff_slots)


def apply_division_seeding(order: list, divisions: dict | None, mode: str | None, playoff_slots=None) -> list:
    """Re-seed an overall standings ``order`` by the league's division mode."""
    if not divisions or mode in (None, DIVISIONS_IGNORED):
        return list(order)
    if mode == DIVISION_WINNERS_QUALIFY:
        return division_winners_qualify(order, divisions, playoff_slots)
    return division_winners_first(order, divisions)


def division_winners_first(order: list, divisions: dict | None) -> list:
    """Move each division's first-listed (best) team ahead, keeping relative order."""
    if not divisions:
        return list(order)
    seen: set = set()
    winners, rest = [], []
    for team in order:
        division = divisions.get(team)
        if division is not None and division not in seen:
            seen.add(division)
            winners.append(team)
        else:
            rest.append(team)
    return winners + rest


# ---------------------------------------------------------------------------
# Shared league standings order (one rule for weekly seeds, rank_and_seed and
# every odds simulation).
#
# ESPN, as espn_api's League.standings_weekly reproduces it:
#   win % = (W + T/2) / games; then the league's playoffSeedingRule tiebreaker:
#     H2H_RECORD          -> head-to-head among the tied teams, then points
#     TOTAL_POINTS_SCORED -> points, then head-to-head
#   head-to-head with 3+ tied teams counts only if every pair met equally often.
#   Division winners (same order within each division) take the top seeds.
# Other platforms: win % then points (ties count half), no divisions.
# ---------------------------------------------------------------------------
ESPN_H2H_FIRST_KEYS = ("win_pct", "h2h", "points")
ESPN_POINTS_FIRST_KEYS = ("win_pct", "points", "h2h")
DEFAULT_STANDINGS_KEYS = ("win_pct", "points")


def standings_tiebreak_keys(platform=None, seeding_rule=None) -> tuple[str, ...]:
    """Tiebreak hierarchy for a league's standings."""
    if str(platform or "").strip().lower() == "espn":
        if _normalize_seeding_token(seeding_rule) == "h2h_record":
            return ESPN_H2H_FIRST_KEYS
        return ESPN_POINTS_FIRST_KEYS
    return DEFAULT_STANDINGS_KEYS


def _h2h_scores(group: list, h2h) -> dict | None:
    """Head-to-head wins of each team against the rest of ``group`` (None = tiebreaker invalid)."""
    def pair(a, b):
        value = h2h(a, b) if callable(h2h) else (h2h or {}).get((a, b))
        return value if value else (0.0, 0)

    if len(group) == 2:
        a, b = group
        return {a: pair(a, b)[0], b: pair(b, a)[0]}
    counts = {pair(a, b)[1] for a in group for b in group if a != b}
    if len(counts) != 1:
        return None
    return {a: sum(pair(a, b)[0] for b in group if b != a) for a in group}


def _ordered_by_keys(group: list, keys: tuple, win_pct, points, h2h) -> list:
    if len(group) <= 1 or not keys:
        return list(group)
    key, rest = keys[0], keys[1:]
    if key == "win_pct":
        values = {t: round(float(win_pct.get(t, 0.0)), 9) for t in group}
    elif key == "points":
        values = {t: round(float(points.get(t, 0.0)), 6) for t in group}
    elif key == "h2h":
        scores = _h2h_scores(group, h2h)
        if scores is None:
            return _ordered_by_keys(group, rest, win_pct, points, h2h)
        values = {t: round(float(scores[t]), 6) for t in group}
    else:
        return _ordered_by_keys(group, rest, win_pct, points, h2h)
    ordered = []
    for value in sorted(set(values.values()), reverse=True):
        bucket = [t for t in group if values[t] == value]
        ordered.extend(_ordered_by_keys(bucket, rest, win_pct, points, h2h))
    return ordered


def league_standings_order(
    teams, *, win_pct, points, h2h=None, keys=DEFAULT_STANDINGS_KEYS, divisions=None,
    division_mode: str | None = DIVISION_WINNERS_FIRST, playoff_slots=None,
) -> list:
    """Seed order for ``teams`` (input order is the final, deterministic tiebreak)."""
    teams = list(teams)
    if divisions and division_mode in (DIVISION_WINNERS_FIRST, DIVISION_WINNERS_QUALIFY):
        by_division: dict = {}
        for team in teams:
            by_division.setdefault(divisions.get(team), []).append(team)
        if None not in by_division and len(by_division) > 1:
            winners = [
                _ordered_by_keys(members, keys, win_pct, points, h2h)[0]
                for members in by_division.values()
            ]
            winner_set = set(winners)
            if division_mode == DIVISION_WINNERS_QUALIFY:
                return _winners_qualify(_ordered_by_keys(teams, keys, win_pct, points, h2h), winner_set, playoff_slots)
            rest = [t for t in teams if t not in winner_set]
            return (
                _ordered_by_keys(winners, keys, win_pct, points, h2h)
                + _ordered_by_keys(rest, keys, win_pct, points, h2h)
            )
    return _ordered_by_keys(teams, keys, win_pct, points, h2h)


def _season_standings(season: pd.DataFrame, identity_col: str):
    """(teams, win %, points) from a season's played rows (ties count half)."""
    played = season[season["team_points"].notna() & season["opponent_points"].notna()]
    if "opponent_franchise_id" in played.columns and identity_col == "franchise_id":
        played = played[played["opponent_franchise_id"].notna()]
    if played.empty:
        return [], {}, {}
    tp = pd.to_numeric(played["team_points"], errors="coerce")
    op = pd.to_numeric(played["opponent_points"], errors="coerce")
    result = np.where(tp > op, 1.0, np.where(tp == op, 0.5, 0.0))
    frame = pd.DataFrame({"team": played[identity_col].astype(str).values, "r": result, "pf": tp.values})
    grouped = frame.groupby("team").agg(w=("r", "sum"), g=("r", "size"), pf=("pf", "sum"))
    teams = sorted(grouped.index)
    win_pct = {t: float(grouped.at[t, "w"]) / max(int(grouped.at[t, "g"]), 1) for t in teams}
    points = {t: float(grouped.at[t, "pf"]) for t in teams}
    return teams, win_pct, points


def season_division_evidence(season: pd.DataFrame | None, identity_col: str = "franchise_id") -> frozenset:
    """Division seeding modes consistent with one finished season's real playoffs.

    Uses only what was played: the regular season before the first playoff
    week, which teams played championship-bracket games (is_playoffs), and
    which of them skipped the first playoff week (byes). A season that cannot
    tell the modes apart, or that no mode explains (custom seeding, median
    wins), returns every mode.
    """
    every = frozenset(DIVISION_SEEDING_MODES)
    needed = {"week", identity_col, "team_points", "opponent_points", "division_id", "is_playoffs"}
    if season is None or season.empty or not needed <= set(season.columns):
        return every
    # Fly stores is_playoffs as BOOLEAN; rows fetched this run carry NULL, and
    # fillna(0) on a nullable boolean raises, which aborted bracket tracing.
    flags = season["is_playoffs"].astype(str).str.strip().str.lower().isin({"1", "1.0", "true"})
    weeks = pd.to_numeric(season["week"], errors="coerce")
    if not flags.any():
        return every
    first_week = weeks[flags].min()
    regular = season[weeks < first_week]
    divisions = _division_map(regular, identity_col)
    if not divisions:
        return every
    teams, win_pct, points = _season_standings(regular, identity_col)
    divisions = {str(k): v for k, v in divisions.items()}
    if not teams or set(teams) != set(divisions):
        return every
    overall = _ordered_by_keys(teams, DEFAULT_STANDINGS_KEYS, win_pct, points, None)
    playoff_rows = season[flags]
    field = set(playoff_rows[identity_col].astype(str)) & set(teams)
    if len(field) < 2:
        return every
    first_round = set(playoff_rows.loc[weeks[flags] == first_week, identity_col].astype(str))
    byes = field - first_round
    n, k = len(field), len(byes)
    first = division_winners_first(overall, divisions)
    qualify = division_winners_qualify(overall, divisions, n)
    allowed = set(every)
    if field != set(overall[:n]):
        allowed.discard(DIVISIONS_IGNORED)
    if field != set(first[:n]):
        allowed -= {DIVISION_WINNERS_FIRST, DIVISION_WINNERS_QUALIFY}
    if k:
        if byes != set(first[:k]):
            allowed.discard(DIVISION_WINNERS_FIRST)
        if byes != set(qualify[:k]):
            allowed.discard(DIVISION_WINNERS_QUALIFY)
        if byes != set(overall[:k]):
            allowed.discard(DIVISIONS_IGNORED)
    return frozenset(allowed) if allowed else every


# Preference when a league's seasons never told the modes apart (the seeds came
# out the same either way). winners_first is the mode most Yahoo division
# leagues show (30+ leagues vs ~10 seeding by overall record).
_UNDECIDED_PREFERENCE = (DIVISION_WINNERS_FIRST, DIVISION_WINNERS_QUALIFY, DIVISIONS_IGNORED)


def infer_division_seeding_mode(history: pd.DataFrame | None, year=None,
                                identity_col: str = "franchise_id") -> str:
    """A league-chosen division seeding mode, read from the league's own seasons.

    Walks seasons nearest ``year`` first (earlier before later at equal
    distance), narrowing the modes each finished season allows, and stops where
    a season contradicts the rest (the league changed its setting).
    """
    candidates = frozenset(DIVISION_SEEDING_MODES)
    if history is not None and not history.empty and "year" in history.columns:
        years = sorted({int(y) for y in pd.to_numeric(history["year"], errors="coerce").dropna()})
        target = int(year) if year is not None and not pd.isna(year) else (years[-1] if years else 0)
        year_values = pd.to_numeric(history["year"], errors="coerce")
        for season_year in sorted(years, key=lambda y: (abs(y - target), y > target)):
            evidence = season_division_evidence(history[year_values == season_year], identity_col)
            narrowed = candidates & evidence
            if not narrowed:
                break
            candidates = narrowed
            if len(candidates) == 1:
                break
    for mode in _UNDECIDED_PREFERENCE:
        if mode in candidates:
            return mode
    return DIVISIONS_IGNORED


def h2h_records(frame: pd.DataFrame, team_col: str, opp_col: str) -> dict:
    """{(team, opponent): (wins incl. half ties, games)} from played matchup rows."""
    records: dict = {}
    if frame is None or frame.empty or "team_points" not in frame or "opponent_points" not in frame:
        return records
    rows = frame[[team_col, opp_col, "team_points", "opponent_points"]].dropna()
    for team, opp, pf, pa in rows.itertuples(index=False):
        wins, games = records.get((team, opp), (0.0, 0))
        result = 1.0 if pf > pa else 0.5 if pf == pa else 0.0
        records[(team, opp)] = (wins + result, games + 1)
    return records


def seed_indices_from_totals(
    wins_matrix: np.ndarray, points_matrix: np.ndarray, seeding_rule=None, divisions=None,
    *, tiebreak_keys=None, games=None, h2h_base=None, future_games=None,
    division_mode: str | None = DIVISION_WINNERS_FIRST, playoff_slots=None,
) -> np.ndarray:
    """Return team indices ordered by simulated final seed for each row.

    The output shape matches ``wins_matrix``. Each row contains the team indices
    from seed 1 through seed N.
    """
    wins_matrix = np.asarray(wins_matrix)
    points_matrix = np.asarray(points_matrix)
    if wins_matrix.shape != points_matrix.shape:
        raise ValueError("wins_matrix and points_matrix must have the same shape")

    rule = normalize_playoff_seeding_rule(seeding_rule)
    seeds_idx = np.empty_like(np.argsort(-wins_matrix, axis=1, kind="stable"))
    identity_order = np.arange(wins_matrix.shape[1])

    division_codes = None
    if divisions is not None and rule != POINTS_FIRST_SEEDING:
        codes = list(divisions)
        if len(codes) == wins_matrix.shape[1] and all(code is not None for code in codes) and len(set(codes)) > 1:
            division_codes = {index: code for index, code in enumerate(codes)}

    if tiebreak_keys and rule != POINTS_FIRST_SEEDING:
        # League rule per simulation: win % (ties = 1/2), the league's
        # tiebreaker incl. head-to-head from real + this simulation's games,
        # division winners first.
        n_teams = wins_matrix.shape[1]
        games_matrix = np.broadcast_to(
            np.asarray(games if games is not None else np.ones(n_teams), dtype=float), wins_matrix.shape,
        )
        base = dict(h2h_base or {})
        A = B = A_WINS = None
        if future_games is not None:
            A, B, A_WINS = (np.asarray(x) for x in future_games)
        teams = list(range(n_teams))
        for sim_idx in range(wins_matrix.shape[0]):
            wins_row = wins_matrix[sim_idx]
            denom = np.where(games_matrix[sim_idx] > 0, games_matrix[sim_idx], 1.0)
            pct = {t: float(wins_row[t] / denom[t]) for t in teams}
            pts = {t: float(points_matrix[sim_idx][t]) for t in teams}
            sim_h2h = base
            if A is not None and len(set(np.round(wins_row, 6))) < n_teams:
                sim_h2h = dict(base)
                # A shared fixed schedule is one row broadcast to every simulation.
                def _sim_row(values):
                    if values.ndim == 1:
                        return values
                    return values[sim_idx] if values.shape[0] > 1 else values[0]

                a_row, b_row, w_row = _sim_row(A), _sim_row(B), _sim_row(A_WINS)
                for a, b, aw in zip(a_row.tolist(), b_row.tolist(), w_row.tolist()):
                    wa, ga = sim_h2h.get((a, b), (0.0, 0))
                    wb, gb = sim_h2h.get((b, a), (0.0, 0))
                    sim_h2h[(a, b)] = (wa + aw, ga + 1)
                    sim_h2h[(b, a)] = (wb + (1.0 - aw), gb + 1)
            seeds_idx[sim_idx] = league_standings_order(
                teams, win_pct=pct, points=pts, h2h=sim_h2h, keys=tuple(tiebreak_keys),
                divisions=division_codes, division_mode=division_mode, playoff_slots=playoff_slots,
            )
        return seeds_idx

    for sim_idx in range(wins_matrix.shape[0]):
        if rule == POINTS_FIRST_SEEDING:
            seeds_idx[sim_idx] = np.lexsort((identity_order, -wins_matrix[sim_idx], -points_matrix[sim_idx]))
        else:
            order = np.lexsort((identity_order, -points_matrix[sim_idx], -wins_matrix[sim_idx]))
            if division_codes is not None:
                order = np.asarray(apply_division_seeding(order.tolist(), division_codes, division_mode, playoff_slots))
            seeds_idx[sim_idx] = order

    return seeds_idx


def _identity_columns(df: pd.DataFrame) -> tuple[str, str]:
    """Return (franchise_id, opponent_franchise_id). Raises if df is None/empty or columns are missing."""
    if df is None or df.empty:
        raise KeyError("franchise_id is required for manager identity")
    return get_manager_col(df), get_opponent_col(df)


def _filter_to_played_rows(df: pd.DataFrame, opp_col: str) -> pd.DataFrame:
    """Return rows where the team actually competed.

    Identity-safe predicate: team_points NOT NULL AND <opp_col> NOT NULL.
    Excludes phantom/bye rows of every category. Falls back to opp_col-only
    filtering for legacy fixtures without team_points.
    """
    if "team_points" in df.columns:
        return df[df["team_points"].notna() & df[opp_col].notna()].copy()
    return df[df[opp_col].notna()].copy()


def _display_name_lookup(df: pd.DataFrame | None) -> dict:
    """Build franchise_id -> latest display name mapping.

    Callers (rank_and_seed, history_snapshots) validate franchise_id via
    _identity_columns upstream, so this trusts the precondition and lets
    pandas raise KeyError loudly if either identity column is absent.
    """
    if df is None or df.empty:
        return {}

    display = df.loc[df["franchise_id"].notna() & df["manager"].notna()].copy()
    if display.empty:
        return {}

    cols = ["franchise_id", "manager"]
    if {"year", "week"}.issubset(display.columns):
        cols.extend(["year", "week"])
        display = display[cols].sort_values(["year", "week"]).drop_duplicates(subset=["franchise_id"], keep="last")
    else:
        display = display[cols].drop_duplicates(subset=["franchise_id"], keep="last")

    return dict(zip(display["franchise_id"], display["manager"]))


def _games_played_by_identity(played_df: pd.DataFrame | None) -> pd.Series:
    """Count distinct (franchise_id, year, week) tuples where the team actually competed.

    "Actually played" predicate uses team_points NOT NULL AND opponent_franchise_id
    NOT NULL — the identity-safe row-level "team competed" semantic from the
    2026-04-27 phantom-row policy. Excludes ALL bye rows (championship-eligible
    or not — that distinction lives in clinched_bye / eliminated_from_* and is
    covered separately by Bug #1.5).
    """
    if played_df is None or played_df.empty:
        return pd.Series(dtype=int)

    id_col, opp_col = _identity_columns(played_df)  # raises if franchise_id missing

    # Filter to rows where the team actually competed
    played = _filter_to_played_rows(played_df, opp_col)

    if played.empty:
        return pd.Series(dtype=int)

    frames = [
        played[[id_col, "year", "week"]].rename(columns={id_col: "name"}),
        played[[opp_col, "year", "week"]].rename(columns={opp_col: "name"}),
    ]
    mgr_weeks = pd.concat(frames, ignore_index=True).dropna(subset=["name", "year", "week"])
    if mgr_weeks.empty:
        return pd.Series(dtype=int)
    return mgr_weeks.drop_duplicates().groupby("name").size()


def get_head_to_head_record(team_a, team_b, played_df):
    """
    Calculate head-to-head record between two teams.
    Returns (wins_a, wins_b, ties).

    Optimized: Uses vectorized operations instead of iterrows.
    """
    if played_df is None or played_df.empty:
        return 0, 0, 0

    id_col, opp_col = _identity_columns(played_df)

    # Filter to games from team_a's perspective only (where team_a is manager)
    # This avoids double-counting since each game appears twice in the data.
    team_a_rows = played_df[(played_df[id_col] == team_a) & (played_df[opp_col] == team_b)].copy()

    if team_a_rows.empty:
        return 0, 0, 0

    # Ensure 'win' column exists with proper default
    if "win" not in team_a_rows.columns:
        team_a_rows["win"] = np.nan

    # Count from team_a's perspective
    wins_a = int((team_a_rows["win"] == 1).sum())
    wins_b = int((team_a_rows["win"] == 0).sum())

    # Ties: games where win is neither 0 nor 1 (or NaN)
    total_games = len(team_a_rows)
    ties = total_games - wins_a - wins_b
    ties = max(0, ties)  # Safety check

    return wins_a, wins_b, ties


def compare_by_tiebreaker(team_a, team_b, played_df, stats_df, method):
    """
    Compare two teams by a specific tiebreaker method.
    Returns: 1 if team_a wins, -1 if team_b wins, 0 if still tied.
    """
    if method == "total_points":
        pf_a = stats_df.loc[team_a, "PF"] if team_a in stats_df.index else 0
        pf_b = stats_df.loc[team_b, "PF"] if team_b in stats_df.index else 0
        if pf_a > pf_b:
            return 1
        elif pf_b > pf_a:
            return -1
        return 0

    elif method == "head_to_head":
        wins_a, wins_b, _ = get_head_to_head_record(team_a, team_b, played_df)
        if wins_a > wins_b:
            return 1
        elif wins_b > wins_a:
            return -1
        return 0

    elif method == "points_against":
        # Lower points against is better
        pa_a = stats_df.loc[team_a, "PA"] if team_a in stats_df.index else 0
        pa_b = stats_df.loc[team_b, "PA"] if team_b in stats_df.index else 0
        if pa_a < pa_b:
            return 1
        elif pa_b < pa_a:
            return -1
        return 0

    elif method == "victory_margin":
        margin_a = stats_df.loc[team_a, "avg_margin"] if team_a in stats_df.index else 0
        margin_b = stats_df.loc[team_b, "avg_margin"] if team_b in stats_df.index else 0
        if margin_a > margin_b:
            return 1
        elif margin_b > margin_a:
            return -1
        return 0

    return 0  # Unknown method, no decision


def resolve_tiebreaker(tied_teams, played_df, stats_df, tiebreaker_order=None):
    """
    Resolve ties between multiple teams using ordered tiebreaker methods.

    Args:
        tied_teams: List of team names with same record
        played_df: DataFrame of played games (for H2H calculation)
        stats_df: DataFrame with columns PF, PA, avg_margin indexed by manager
        tiebreaker_order: List of tiebreaker methods in priority order

    Returns:
        List of teams sorted by tiebreaker (best first)
    """
    if tiebreaker_order is None:
        tiebreaker_order = DEFAULT_TIEBREAKER_ORDER

    if len(tied_teams) <= 1:
        return list(tied_teams)

    def compare_teams(a, b):
        for method in tiebreaker_order:
            result = compare_by_tiebreaker(a, b, played_df, stats_df, method)
            if result != 0:
                return -result  # Negative because sorted() is ascending
        return 0  # Still tied after all methods

    return sorted(tied_teams, key=cmp_to_key(compare_teams))


def calculate_standings_stats(played_df):
    """
    Calculate stats needed for tiebreakers from played games.
    Returns DataFrame with PF, PA, avg_margin indexed by franchise_id.

    Filters to "actually played" rows (team_points NOT NULL AND opponent_franchise_id
    NOT NULL) — excludes phantom/bye rows of every category so PF/PA/avg_margin
    tiebreakers are not contaminated by non-games.
    """
    if played_df is None or played_df.empty:
        return pd.DataFrame(columns=["PF", "PA", "avg_margin"])

    _id_col, _opp_col = _identity_columns(played_df)

    # Filter to rows where the team actually competed
    played_df = _filter_to_played_rows(played_df, _opp_col)

    if played_df.empty:
        return pd.DataFrame(columns=["PF", "PA", "avg_margin"])

    # Points For
    pf = played_df.groupby(_id_col)["team_points"].sum()

    # Points Against - try to get from opponent_points column first
    if "opponent_points" in played_df.columns and not played_df["opponent_points"].isna().all():
        pa = played_df.groupby(_id_col)["opponent_points"].sum()
    else:
        # Calculate from opponent's scores by joining
        played_df = played_df.copy()
        try:
            opp_points = played_df.set_index(["year", "week", _id_col])["team_points"].to_dict()
            played_df["opponent_points"] = played_df.apply(
                lambda row: opp_points.get((row["year"], row["week"], row[_opp_col]), np.nan), axis=1
            )
            pa = played_df.groupby(_id_col)["opponent_points"].sum()
        except Exception:
            pa = pd.Series(0.0, index=pf.index)

    # Average margin
    played_df = played_df.copy()
    if "opponent_points" in played_df.columns:
        played_df["margin"] = played_df["team_points"] - played_df["opponent_points"]
        avg_margin = played_df.groupby(_id_col)["margin"].mean()
    else:
        avg_margin = pd.Series(0.0, index=pf.index)

    stats = pd.DataFrame({"PF": pf, "PA": pa, "avg_margin": avg_margin})

    return stats.fillna(0)


@ensure_normalized
def canonicalize(df: pd.DataFrame) -> pd.DataFrame:
    """Reduce to one row per matchup (canonical perspective).

    Requires franchise_id and opponent_franchise_id. Schedule data path
    empirically always has both post-Bug-#1.
    """
    df = df.copy()
    # Filter out bye rows — they have no opponent and aren't real matchups.
    # They are also the source of NaN cells in the id columns in
    # format-changing leagues (pigskin, etc.), which crash min/max below.
    if "opponent" in df.columns:
        df = df[df["opponent"].notna() & (df["opponent"].astype(str).str.strip() != "")]
    if df.empty:
        return df
    id_col, opp_col = _identity_columns(df)
    # Defense-in-depth: coerce id columns to string dtype to protect against
    # any residual NaN that slipped past the bye filter. pandas mixed-dtype
    # .min(axis=1) crashes with "str vs float" on a single NaN cell.
    df[id_col] = df[id_col].fillna("").astype(str)
    df[opp_col] = df[opp_col].fillna("").astype(str)
    df["mA"] = df[[id_col, opp_col]].min(axis=1)
    df["mB"] = df[[id_col, opp_col]].max(axis=1)
    df["match_key"] = list(zip(df["year"], df["week"], df["mA"], df["mB"]))
    return df[df[id_col] == df["mA"]]


def wins_points_to_date(played_raw: pd.DataFrame, use_median: bool = False) -> tuple[pd.Series, pd.Series]:
    """
    Calculate cumulative wins and points for each manager.

    For H2H+Median leagues (use_median=True), also adds median wins from the
    above_league_median column if available.

    Optimized: Uses vectorized operations instead of groupby transform with lambda.

    Args:
        played_raw: DataFrame with matchup data (manager, opponent, team_points, year, week)
        use_median: If True, include above_league_median wins (H2H+Median scoring)
    Returns:
        wins: Series of cumulative wins per manager
        points: Series of cumulative points per manager
    """
    # Use the optimized version from sql_aggregations
    return get_wins_points_to_date_fast(played_raw, use_median=use_median)


def rank_and_seed(
    wins: pd.Series,
    points: pd.Series,
    playoff_slots: int,
    bye_slots: int,
    played_raw: pd.DataFrame,
    tiebreaker_order: list[str] | None = None,
    seeding_rule: str | None = None,
    tiebreak_rule: str | None = None,
    division_mode: str | None = None,
) -> pd.DataFrame:
    """
    Rank managers and determine playoff seeding.

    Seeding is determined by the normalized league setting:
    - default: total wins, then tiebreaker methods
    - points_for: total points, then wins

    Args:
        wins: Series of wins per manager
        points: Series of points per manager
        playoff_slots: Number of playoff spots
        bye_slots: Number of first-round byes
        played_raw: Matchup data for calculating games played and tiebreakers (required, non-empty)
        tiebreaker_order: List of tiebreaker methods (default: ["total_points", "head_to_head"])
        seeding_rule: Normalized setting from league_settings; defaults to record-first

    Returns:
        DataFrame with columns: seed, manager, franchise_id, W, L, PF, made_playoffs, bye

    Raises:
        ValueError: if played_raw is None or empty.
        KeyError: if played_raw lacks franchise_id or opponent_franchise_id (raised by _identity_columns).
    """
    if tiebreaker_order is None:
        tiebreaker_order = DEFAULT_TIEBREAKER_ORDER
    seeding_rule = normalize_playoff_seeding_rule(seeding_rule)

    if played_raw is None or played_raw.empty:
        raise ValueError("rank_and_seed requires non-empty played_raw")

    managers = [m for m in sorted(set(wins.index) | set(points.index)) if pd.notna(m)]
    w = wins.reindex(managers).fillna(0.0)
    pf = points.reindex(managers).fillna(0.0)

    _identity_columns(played_raw)  # raises KeyError if franchise_id absent
    games_played = _games_played_by_identity(played_raw).reindex(managers).fillna(0).astype(int)
    stats_df = calculate_standings_stats(played_raw)
    display_lookup = _display_name_lookup(played_raw)

    l = (games_played - w).clip(lower=0)  # noqa: E741 — domain convention for losses

    if seeding_rule == POINTS_FIRST_SEEDING:
        sorted_managers = sorted(managers, key=lambda m: (-pf.loc[m], -w.loc[m], str(m)))
    else:
        # Group managers by wins
        win_groups = {}
        for m in managers:
            win_count = w.loc[m]
            if win_count not in win_groups:
                win_groups[win_count] = []
            win_groups[win_count].append(m)

        # Sort each win group by tiebreakers
        sorted_managers = []
        for win_count in sorted(win_groups.keys(), reverse=True):
            tied_teams = win_groups[win_count]
            if len(tied_teams) == 1:
                sorted_managers.extend(tied_teams)
            else:
                # Resolve ties using tiebreaker system
                resolved = resolve_tiebreaker(tied_teams, played_raw, stats_df, tiebreaker_order)
                sorted_managers.extend(resolved)
        platform = None
        if "platform" in played_raw.columns and played_raw["platform"].notna().any():
            platform = str(played_raw["platform"].dropna().iloc[0])
        if str(platform or "").strip().lower() == "espn":
            # ESPN: shared league rule (win %, league tiebreaker, divisions).
            team_col, opp_col = _identity_columns(played_raw)
            games = games_played.reindex(managers).fillna(0)
            sorted_managers = league_standings_order(
                sorted(managers, key=str),
                win_pct={m: (float(w.loc[m]) / float(games.loc[m])) if games.loc[m] else 0.0 for m in managers},
                points={m: float(pf.loc[m]) for m in managers},
                h2h=h2h_records(played_raw, team_col, opp_col),
                keys=standings_tiebreak_keys("espn", tiebreak_rule),
                divisions=seeding_divisions(played_raw, mode=division_mode),
                division_mode=division_mode or DIVISION_WINNERS_FIRST,
                playoff_slots=playoff_slots,
            )
        else:
            mode = division_mode or PLATFORM_DIVISION_SEEDING.get(_norm_platform(platform), DIVISIONS_IGNORED)
            sorted_managers = apply_division_seeding(
                sorted_managers, seeding_divisions(played_raw, mode=mode), mode, playoff_slots,
            )

    table = pd.DataFrame(
        {
            "franchise_id": sorted_managers,
            "manager": [display_lookup.get(m, m) for m in sorted_managers],
            "W": [w.loc[m] for m in sorted_managers],
            "L": [l.loc[m] for m in sorted_managers],
            "PF": [pf.loc[m] for m in sorted_managers],
        }
    )
    table["seed"] = np.arange(1, len(table) + 1)
    table["made_playoffs"] = table["seed"] <= playoff_slots
    table["bye"] = table["seed"] <= bye_slots
    return table[["seed", "manager", "franchise_id", "W", "L", "PF", "made_playoffs", "bye"]]


@ensure_normalized
def enforce_playoff_monotonicity(df: pd.DataFrame) -> pd.DataFrame:
    """
    Ensure once playoffs start, all subsequent weeks are marked as playoffs.
    This prevents data inconsistencies where later regular season weeks
    accidentally get marked as non-playoff.
    """
    df = df.copy()
    if "is_playoffs" not in df.columns:
        return df
    for yr in sorted(df["year"].dropna().unique().astype(int)):
        season_mask = df["year"] == yr
        po_weeks = df.loc[season_mask & (df["is_playoffs"] == 1), "week"].dropna()
        if po_weeks.empty:
            continue
        start_po = int(po_weeks.min())
        df.loc[season_mask & (df["week"] >= start_po), "is_playoffs"] = 1
    return df


def schedules_last_regular_week(df_sched: pd.DataFrame, season: int) -> int | None:
    """Find the last regular season week for a given season."""
    # Handle empty schedule or missing required columns
    if df_sched.empty or "year" not in df_sched.columns:
        return None
    s = df_sched[(df_sched["year"] == season)]
    if s.empty:
        return None
    po = s.loc[s["is_playoffs"] == 1, "week"].dropna()
    if not po.empty:
        return int(po.min()) - 1
    return int(s["week"].max())


@ensure_normalized
def future_regular_from_schedule(df_sched: pd.DataFrame, season: int, current_week: int) -> pd.DataFrame:
    """
    Extract future regular season games from schedule.
    Args:
        df_sched: Schedule DataFrame
        season: Current season
        current_week: Current week
    Returns:
        DataFrame with columns: year, week, manager, opponent
    """
    # Handle empty schedule or missing required columns
    if df_sched.empty or "year" not in df_sched.columns:
        return pd.DataFrame(columns=["year", "week", "manager", "opponent"])

    # Guard: schedule must have manager/opponent columns for canonicalization
    if "manager" not in df_sched.columns or "opponent" not in df_sched.columns:
        return pd.DataFrame(columns=["year", "week", "manager", "opponent"])
    s = df_sched[(df_sched["year"] == season) & (df_sched["is_playoffs"] == 0)]
    if s.empty:
        return pd.DataFrame(columns=["year", "week", "manager", "opponent"])
    s = s[s["week"] > current_week].copy()
    if s.empty:
        return s[["year", "week", "manager", "opponent"]]
    # Canonicalize to avoid double-counting matchups
    s = canonicalize(s)
    return s[["year", "week", "manager", "opponent"]].drop_duplicates()


def history_snapshots(all_games: pd.DataFrame, playoff_slots: int, use_median: bool = False) -> pd.DataFrame:
    """
    Generate historical snapshots for kernel-based seed prediction.
    For each season and week, captures:
    - Current record (W, L)
    - Points percentile
    - Final playoff outcome (made_playoffs, final_seed)
    This data is used for empirical seed distribution estimation.
    Args:
        all_games: All historical matchup data
        playoff_slots: Number of playoff spots
        use_median: If True, include above_league_median wins (H2H+Median scoring)
    Returns:
        DataFrame with columns: year, week, manager, W, L, PF_pct, made_playoffs, final_seed
    """
    rows = []
    seasons = sorted(all_games["year"].dropna().unique().astype(int))
    for yr in seasons:
        reg = all_games[(all_games["year"] == yr) & (all_games["is_playoffs"] == 0)]
        if reg.empty:
            continue
        _identity_columns(reg)  # validates franchise_id is present, raises otherwise
        display_lookup = _display_name_lookup(reg)
        # Final standings for this season
        wins_f, pts_f = wins_points_to_date(reg, use_median=use_median)
        final_table = rank_and_seed(
            wins_f, pts_f, playoff_slots, 2, played_raw=reg,
            division_mode=division_seeding_mode(frame_platform(reg), history=all_games, year=yr),
        )
        final_id_col = "franchise_id"
        final_seed_map = dict(zip(final_table[final_id_col], final_table["seed"]))
        made = set(final_table.loc[final_table["made_playoffs"], final_id_col])
        # Snapshot at each week
        weeks = sorted(reg["week"].dropna().unique().astype(int))
        for w in weeks:
            played = reg[reg["week"] <= w]
            wins_w, pts_w = wins_points_to_date(played, use_median=use_median)
            # Games played
            gp = _games_played_by_identity(played)
            mgrs = sorted(set(wins_w.index) | set(gp.index) | set(pts_w.index))
            if not mgrs:
                continue
            W = wins_w.reindex(mgrs).fillna(0.0)
            PF = pts_w.reindex(mgrs).fillna(0.0)
            GP = gp.reindex(mgrs).fillna(0).astype(int)
            L = (GP - W).clip(lower=0).astype(int)
            pf_pct = 100.0 * PF.rank(pct=True)
            for m in mgrs:
                row = {
                    "year": yr,
                    "week": int(w),
                    "manager": display_lookup.get(m, m),
                    "W": float(W.loc[m]),
                    "L": float(L.loc[m]),
                    "PF_pct": float(pf_pct.loc[m]),
                    "made_playoffs": 1.0 if m in made else 0.0,
                    "final_seed": final_seed_map.get(m, np.nan),
                }
                row["franchise_id"] = m
                rows.append(row)
    return pd.DataFrame(rows)


def gaussian_kernel(d2: np.ndarray) -> np.ndarray:
    """Gaussian kernel for distance weighting."""
    return np.exp(-0.5 * d2)


@ensure_normalized
def empirical_kernel_seed_dist(
    played_raw: pd.DataFrame,
    week: int,
    history_snapshots_df: pd.DataFrame,
    n_teams: int,
    h_W: float = 0.9,
    h_L: float = 0.9,
    h_PF: float = 15.0,
    h_week: float = 0.9,
    prior_strength: float = 3.0,
    use_median: bool = False,
) -> pd.DataFrame:
    """
    Empirical kernel-based seed distribution estimation.
    Uses historical snapshots with similar records to predict seed probabilities.
    Args:
        played_raw: Current season games played
        week: Current week
        history_snapshots_df: Historical snapshot data
        n_teams: Number of teams in league
        h_W: Bandwidth for wins
        h_L: Bandwidth for losses
        h_PF: Bandwidth for points percentile
        h_week: Bandwidth for week
        prior_strength: Dirichlet prior strength
        use_median: If True, include above_league_median wins (H2H+Median scoring)
    Returns:
        DataFrame with seed probabilities (managers x seeds)
    """
    if played_raw.empty or history_snapshots_df.empty:
        return pd.DataFrame()
    wins_w, pts_w = wins_points_to_date(played_raw, use_median=use_median)
    gp = _games_played_by_identity(played_raw)
    mgrs = sorted(set(wins_w.index) | set(gp.index) | set(pts_w.index))
    if not mgrs:
        return pd.DataFrame()
    W = wins_w.reindex(mgrs).fillna(0.0)
    PF = pts_w.reindex(mgrs).fillna(0.0)
    GP = gp.reindex(mgrs).fillna(0).astype(int)
    L = (GP - W).clip(lower=0).astype(int)
    pf_pct = 100.0 * PF.rank(pct=True)
    H = history_snapshots_df.dropna(subset=["final_seed"]).copy()
    seeds = np.arange(1, n_teams + 1)
    cols = list(seeds)
    out = pd.DataFrame(0.0, index=mgrs, columns=cols)
    alpha0 = np.ones(n_teams) * (prior_strength / n_teams)
    H_seed = H["final_seed"].to_numpy()
    for m in mgrs:
        xW, xL, xPF, xwk = float(W.loc[m]), float(L.loc[m]), float(pf_pct.loc[m]), float(week)
        # Calculate squared distances
        dW = (H["W"].to_numpy() - xW) / max(1e-6, h_W)
        dL = (H["L"].to_numpy() - xL) / max(1e-6, h_L)
        dPF = (H["PF_pct"].to_numpy() - xPF) / max(1e-6, h_PF)
        dWK = (H["week"].to_numpy() - xwk) / max(1e-6, h_week)
        d2 = dW * dW + dL * dL + dPF * dPF + dWK * dWK
        # Kernel weights
        w = gaussian_kernel(d2)
        # Count weighted occurrences of each seed
        counts = np.zeros(n_teams)
        for k in range(1, n_teams + 1):
            counts[k - 1] = float(w[(H_seed == k)].sum())
        # Bayesian smoothing with Dirichlet prior
        probs = (counts + alpha0) / (counts.sum() + alpha0.sum() + 1e-12)
        out.loc[m, cols] = probs
    return out


@ensure_normalized
def normalize_seed_matrix_to_100(seed_df: pd.DataFrame) -> pd.DataFrame:
    """Normalize seed probability matrix so each seed sums to 100%."""
    if seed_df is None or seed_df.empty:
        return seed_df
    seed_df = seed_df.copy()
    for col in seed_df.columns:
        col_sum = float(seed_df[col].sum())
        seed_df[col] = seed_df[col] * (100.0 / col_sum) if col_sum > 0 else 0.0
    return seed_df


def p_playoffs_from_seeds(seed_df: pd.DataFrame, slots: int) -> pd.Series:
    """Calculate playoff probability from seed distribution."""
    if seed_df is None or seed_df.empty:
        return pd.Series(dtype=float)
    cols = [c for c in seed_df.columns if isinstance(c, int) and 1 <= c <= slots]
    return seed_df[cols].sum(axis=1)


def p_bye_from_seeds(seed_df: pd.DataFrame, bye_slots: int) -> pd.Series:
    """Calculate bye probability from seed distribution."""
    if seed_df is None or seed_df.empty:
        return pd.Series(dtype=float)
    cols = [c for c in seed_df.columns if isinstance(c, int) and 1 <= c <= bye_slots]
    return seed_df[cols].sum(axis=1)
