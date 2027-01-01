"""Small, provider-neutral boundaries for incremental league refreshes.

The refresh worker fetches the current active-season provider payload, but it
must only materialize player rows for NFL games whose statistics are finalized
in ``___ops``.  Yahoo roster calls otherwise expose every player in a live
week with a zero placeholder score.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
from typing import Any

import duckdb
import pandas as pd


class RefreshScopeError(RuntimeError):
    """The refresh input cannot prove a safe finalized-game boundary."""


@contextmanager
def background_refresh_call(call: Callable[[], Any]):
    """Run one independent refresh input alongside the caller's main work."""
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="refresh-input")
    future = executor.submit(call)
    try:
        yield future
    finally:
        executor.shutdown(wait=True, cancel_futures=True)


def start_background_refresh_call(call: Callable[[], Any]):
    """Start one bounded independent call and return its result future."""
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="refresh-input")
    future = executor.submit(call)
    future.add_done_callback(lambda _future: executor.shutdown(wait=False))
    return future


def run_independent_refresh_preflight(
    tasks: Mapping[str, Callable[[], Any]],
) -> dict[str, Any]:
    """Run independent read-only refresh gates in one bounded fan-out.

    These gates protect the same publication but do not depend on each other.
    Running them serially made long-history leagues pay several network round
    trips before provider fetch without adding any safety.
    """
    if not tasks:
        return {}

    def timed(task: Callable[[], Any]) -> tuple[Any, float]:
        started = time.monotonic()
        return task(), time.monotonic() - started

    with ThreadPoolExecutor(
        max_workers=min(4, len(tasks)),
        thread_name_prefix="refresh-preflight",
    ) as executor:
        futures = {name: executor.submit(timed, task) for name, task in tasks.items()}
        results: dict[str, Any] = {}
        for name, future in futures.items():
            value, seconds = future.result()
            print(f"[weekly-refresh-preflight] task={name} seconds={seconds:.3f}")
            results[name] = value
        return results


def finalized_source_boundary(finalized_ops: pd.DataFrame, *, year: int) -> dict[str, Any]:
    """Return a stable finalized-stat receipt, including partial-week changes."""
    required = {"week", "nfl_team", "opponent_nfl_team", "NFL_player_id", "source_revision"}
    missing = sorted(required - set(finalized_ops.columns))
    if missing:
        raise RefreshScopeError("finalized ops payload is missing required columns: " + ", ".join(missing))
    games: set[tuple[int, str, str]] = set()
    revisions: list[str] = []
    for row in finalized_ops.loc[:, sorted(required)].itertuples(index=False):
        try:
            week = int(row.week)
        except (TypeError, ValueError):
            continue
        team = _team_code(row.nfl_team)
        opponent = _team_code(row.opponent_nfl_team)
        if not team or not opponent:
            continue
        low, high = sorted((team, opponent))
        games.add((week, low, high))
        player_id = str(row.NFL_player_id or "").strip()
        revision = str(row.source_revision or "").strip()
        if player_id and revision:
            revisions.append(f"{week}:{low}@{high}:{player_id}:{revision}")
    if not games or not revisions:
        return {
            "source_year": int(year),
            "source_week": None,
            "source_game_count": 0,
            "source_fingerprint": None,
        }
    digest = hashlib.sha256(",".join(sorted(revisions)).encode("utf-8")).hexdigest()
    source_week = max(week for week, _team, _opponent in games)
    return {
        "source_year": int(year),
        "source_week": source_week,
        "source_game_count": len(games),
        "source_fingerprint": f"{int(year)}:{source_week}:{digest}",
    }


def finalized_ops_player_weeks(finalized_ops: pd.DataFrame, *, year: int) -> set[str]:
    """Return player-week identities backed by an authoritative OPS stat row."""
    required = {"NFL_player_id", "week"}
    missing = sorted(required - set(finalized_ops.columns))
    if missing:
        raise RefreshScopeError("finalized ops payload is missing player-week columns: " + ", ".join(missing))
    player_weeks: set[str] = set()
    for player_id, week in finalized_ops.loc[:, ["NFL_player_id", "week"]].itertuples(index=False, name=None):
        raw_player_id = str(player_id or "").strip()
        try:
            week_number = int(week)
        except (TypeError, ValueError):
            continue
        if raw_player_id and week_number > 0:
            player_weeks.add(f"{raw_player_id}_{int(year)}_{week_number}")
    return player_weeks


# ``___ops`` and fantasy providers use different abbreviations for a few
# franchises. Compare them through one canonical team-code map.
_TEAM_CODE_ALIASES = {
    "GNB": "GB",
    "KAN": "KC",
    "LAR": "LA",
    "NOR": "NO",
    "NWE": "NE",
    "SFO": "SF",
    "TAM": "TB",
    "WSH": "WAS",
}

_ACTIVE_PLATFORM_ID_SPECS = {
    "yahoo": (("yahoo_player_id",), "yahoo_player_id", True),
    "sleeper": (("sleeper_player_id", "sleeper_player_id_original"), "sleeper_player_id", True),
    "espn": (("espn_player_id", "espn_player_id_original"), "espn_id", False),
}


def _qident(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _sql_literal(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def active_platform_player_ids(conn: duckdb.DuckDBPyConnection, *, platform: str) -> set[str]:
    """Return the active local provider IDs that need current bio mappings.

    The active local database has already been hydrated and had its provider
    payload merged. Looking only at its current-season player, draft, and
    transaction rows keeps the subsequent Fly lookup tiny and avoids a global
    ``player_bio`` cache refresh on every weekly button press.
    """
    normalized_platform = str(platform).strip().lower()
    if normalized_platform not in _ACTIVE_PLATFORM_ID_SPECS:
        raise RefreshScopeError(f"unsupported player-bio sync platform: {platform!r}")
    local_columns, _bio_column, numeric_ids = _ACTIVE_PLATFORM_ID_SPECS[normalized_platform]
    ids: set[str] = set()
    for table_name in ("player_fantasy", "draft", "transactions"):
        rows = conn.execute(
            """
            SELECT table_schema, column_name
            FROM information_schema.columns
            WHERE table_name = ?
            """,
            [table_name],
        ).fetchall()
        by_column = {str(column): str(schema) for schema, column in rows}
        for column_name in local_columns:
            schema = by_column.get(column_name)
            if schema is None:
                continue
            values = conn.execute(
                f"SELECT DISTINCT {_qident(column_name)} FROM {_qident(schema)}.{_qident(table_name)} "
                f"WHERE {_qident(column_name)} IS NOT NULL"
            ).fetchall()
            for (value,) in values:
                raw = str(value).strip()
                if not raw:
                    continue
                if numeric_ids:
                    try:
                        parsed = float(raw)
                    except ValueError:
                        continue
                    if not parsed.is_integer() or parsed < 0:
                        continue
                    raw = str(int(parsed))
                ids.add(raw)
    return ids


def active_platform_player_names(conn: duckdb.DuckDBPyConnection, *, platform: str) -> set[str]:
    """Return current provider player names as bounded player-bio lookup hints.

    New-season providers can expose a player before its platform-specific ID
    has been promoted to ``player_bio``.  Exact normalized names let the
    active worker hydrate that already-authoritative bio row without scanning
    the entire player directory or guessing through fuzzy matching.
    """
    normalized_platform = str(platform).strip().lower()
    if normalized_platform not in _ACTIVE_PLATFORM_ID_SPECS:
        raise RefreshScopeError(f"unsupported player-bio sync platform: {platform!r}")

    names: set[str] = set()
    for table_name in ("player_fantasy", "draft", "transactions"):
        rows = conn.execute(
            """
            SELECT table_schema, column_name
            FROM information_schema.columns
            WHERE table_name = ?
            """,
            [table_name],
        ).fetchall()
        schemas = {str(schema) for schema, column in rows if str(column) == "player"}
        for schema in schemas:
            values = conn.execute(
                f"SELECT DISTINCT {_qident('player')} FROM {_qident(schema)}.{_qident(table_name)} "
                f"WHERE {_qident('player')} IS NOT NULL"
            ).fetchall()
            for (value,) in values:
                name = str(value).strip()
                if name and name.lower() not in {"unknown", "n/a"}:
                    names.add(name)
    return names


def active_nfl_player_ids(conn: duckdb.DuckDBPyConnection) -> set[str]:
    """Return bounded, already-resolved active NFL identities from local source rows."""
    ids: set[str] = set()
    for table_name in ("player_fantasy", "draft", "transactions"):
        rows = conn.execute(
            """
            SELECT table_schema, column_name
            FROM information_schema.columns
            WHERE table_name = ? AND column_name = 'NFL_player_id'
            """,
            [table_name],
        ).fetchall()
        for schema, _column in rows:
            values = conn.execute(
                f"SELECT DISTINCT NFL_player_id FROM {_qident(schema)}.{_qident(table_name)} "
                "WHERE NFL_player_id IS NOT NULL"
            ).fetchall()
            ids.update(str(value).strip() for (value,) in values if str(value).strip())
    return ids


def active_platform_player_name_hints(
    conn: duckdb.DuckDBPyConnection,
    *,
    platform: str,
) -> dict[str, set[str]]:
    """Return active provider-ID to player-name pairs for bounded fallback lookups."""
    normalized_platform = str(platform).strip().lower()
    if normalized_platform not in _ACTIVE_PLATFORM_ID_SPECS:
        raise RefreshScopeError(f"unsupported player-bio sync platform: {platform!r}")
    local_columns, _bio_column, _numeric_ids = _ACTIVE_PLATFORM_ID_SPECS[normalized_platform]
    hints: dict[str, set[str]] = {}
    for table_name in ("player_fantasy", "draft", "transactions"):
        rows = conn.execute(
            """
            SELECT table_schema, column_name
            FROM information_schema.columns
            WHERE table_name = ?
            """,
            [table_name],
        ).fetchall()
        columns_by_schema: dict[str, set[str]] = {}
        for schema, column in rows:
            columns_by_schema.setdefault(str(schema), set()).add(str(column))
        for schema, columns in columns_by_schema.items():
            if "player" not in columns:
                continue
            for column_name in local_columns:
                if column_name not in columns:
                    continue
                values = conn.execute(
                    f"SELECT DISTINCT {_qident(column_name)}, {_qident('player')} "
                    f"FROM {_qident(schema)}.{_qident(table_name)} "
                    f"WHERE {_qident(column_name)} IS NOT NULL AND {_qident('player')} IS NOT NULL"
                ).fetchall()
                for provider_id, player_name in values:
                    provider = str(provider_id).strip()
                    player = str(player_name).strip()
                    if provider and player and player.lower() not in {"unknown", "n/a"}:
                        hints.setdefault(provider, set()).add(player)
    return hints


def resolve_active_player_nfl_ids_from_bio(
    conn: duckdb.DuckDBPyConnection,
    *,
    db_name: str,
    active_year: int,
    platform: str,
    ops_cache: Path | str | None = None,
) -> int:
    """Resolve current-season provider IDs from the freshly synced bio cache.

    Provider fetchers can load their in-process mapping before the bounded
    ``player_bio`` sync adds a newly promoted identity.  For the active season,
    an exact provider ID with one canonical NFL identity is authoritative even
    when provider and bio display names differ (for example Joshua/Josh Palmer).
    Ambiguous IDs and historical seasons remain untouched.
    """
    normalized_platform = str(platform).strip().lower()
    if normalized_platform not in _ACTIVE_PLATFORM_ID_SPECS:
        raise RefreshScopeError(f"unsupported active player mapping platform: {platform!r}")
    local_columns, bio_column, numeric_ids = _ACTIVE_PLATFORM_ID_SPECS[normalized_platform]
    table_columns = {
        str(row[0]) for row in conn.execute("DESCRIBE public.player_fantasy", []).fetchall()
    }
    provider_column = next((column for column in local_columns if column in table_columns), None)
    required = {"db_name", "year", "NFL_player_id"}
    if provider_column is None or not required <= table_columns:
        return 0

    local_id = f"TRY_CAST(t.{_qident(provider_column)} AS BIGINT)" if numeric_ids else (
        f"COALESCE(CAST(TRY_CAST(t.{_qident(provider_column)} AS BIGINT) AS VARCHAR), "
        f"TRIM(CAST(t.{_qident(provider_column)} AS VARCHAR)))"
    )
    bio_id = f"TRY_CAST({_qident(bio_column)} AS BIGINT)" if numeric_ids else (
        f"COALESCE(CAST(TRY_CAST({_qident(bio_column)} AS BIGINT) AS VARCHAR), "
        f"TRIM(CAST({_qident(bio_column)} AS VARCHAR)))"
    )
    attached_for_lookup = False
    catalogs = {str(row[1]) for row in conn.execute("PRAGMA database_list").fetchall()}
    if "___ops" not in catalogs:
        cache_path = Path(ops_cache or "")
        if not cache_path.is_file():
            raise RefreshScopeError("active player identity lookup requires the local Ops cache")
        conn.execute(f"ATTACH {_sql_literal(cache_path)} AS ___ops (READ_ONLY)")
        attached_for_lookup = True
    try:
        rows = conn.execute(
            f"""
            UPDATE public.player_fantasy AS t
            SET NFL_player_id = mapped.NFL_player_id
            FROM (
                SELECT {bio_id} AS provider_id, MIN(NFL_player_id) AS NFL_player_id
                FROM ___ops.nfl_historical.player_bio
                WHERE {_qident(bio_column)} IS NOT NULL AND NFL_player_id IS NOT NULL
                GROUP BY provider_id
                HAVING provider_id IS NOT NULL AND COUNT(DISTINCT NFL_player_id) = 1
            ) AS mapped
            WHERE t.db_name = ? AND t.year = ?
              AND {local_id} = mapped.provider_id
              AND COALESCE(TRIM(CAST(t.NFL_player_id AS VARCHAR)), '') <> mapped.NFL_player_id
            RETURNING 1
            """,
            [str(db_name), int(active_year)],
        ).fetchall()
        return len(rows)
    finally:
        if attached_for_lookup:
            conn.execute("DETACH ___ops")


def sync_player_bio_cache_from_fly(
    reader: Any,
    *,
    ops_cache: Path | str,
    platform: str,
    provider_ids: set[str],
    player_names: set[str] | None = None,
    nfl_player_ids: set[str] | None = None,
    provider_name_hints: dict[str, set[str]] | None = None,
) -> dict[str, int]:
    """Merge just fetched platform identities from Fly into the local ops cache.

    The durable Actions cache is intentionally static during an import. This
    bounded merge makes a newly promoted roster identity available immediately
    without replacing the complete 38k-row player-bio table or making direct
    writes to Fly.
    """
    normalized_platform = str(platform).strip().lower()
    if normalized_platform not in _ACTIVE_PLATFORM_ID_SPECS:
        raise RefreshScopeError(f"unsupported player-bio sync platform: {platform!r}")
    _local_columns, bio_column, numeric_ids = _ACTIVE_PLATFORM_ID_SPECS[normalized_platform]
    canonical_ids = sorted({str(value).strip() for value in provider_ids if str(value).strip()})
    if numeric_ids:
        normalized_ids: set[str] = set()
        for value in canonical_ids:
            try:
                parsed = float(value)
            except ValueError:
                continue
            if parsed.is_integer() and parsed >= 0:
                normalized_ids.add(str(int(parsed)))
        canonical_ids = sorted(normalized_ids)
    elif normalized_platform == "espn":
        # ESPN frame assembly can coerce provider IDs to floats (``4685526.0``)
        # while ``player_bio`` stores the canonical string (``4685526``).
        # Normalize whole values, including negative team/DST IDs, but retain
        # any non-numeric future provider ID for the existing exact lookup.
        normalized_ids = set()
        for value in canonical_ids:
            try:
                parsed = float(value)
            except ValueError:
                normalized_ids.add(value)
                continue
            normalized_ids.add(str(int(parsed)) if parsed.is_integer() else value)
        canonical_ids = sorted(normalized_ids)
    canonical_names = sorted(
        {
            str(value).strip().lower()
            for value in (player_names or set())
            if str(value).strip() and str(value).strip().lower() not in {"unknown", "n/a"}
        }
    )
    canonical_nfl_ids = sorted(
        {
            str(value).strip()
            for value in (nfl_player_ids or set())
            if str(value).strip()
        }
    )
    if not canonical_ids and not canonical_names and not canonical_nfl_ids:
        return {"provider_ids": 0, "player_bio_rows": 0}

    def normalize_hint_id(value: object) -> str:
        raw = str(value).strip()
        if not raw:
            return ""
        if numeric_ids:
            try:
                parsed = float(raw)
            except ValueError:
                return ""
            return str(int(parsed)) if parsed.is_integer() and parsed >= 0 else ""
        if normalized_platform == "espn":
            try:
                parsed = float(raw)
            except ValueError:
                return raw
            return str(int(parsed)) if parsed.is_integer() else raw
        return raw

    names_by_provider_id: dict[str, set[str]] = {}
    for raw_id, names in (provider_name_hints or {}).items():
        provider_id = normalize_hint_id(raw_id)
        if not provider_id or provider_id not in canonical_ids:
            continue
        normalized_names = {
            str(name).strip().lower()
            for name in names
            if str(name).strip() and str(name).strip().lower() not in {"unknown", "n/a"}
        }
        if normalized_names:
            names_by_provider_id.setdefault(provider_id, set()).update(normalized_names)

    cache_path = Path(ops_cache)
    if not cache_path.is_file():
        raise RefreshScopeError(f"OPS_CACHE_PATH is missing: {cache_path}")
    target = "nfl_historical.player_bio"

    # A restored release cache already contains almost every established
    # provider identity.  Check IDs and names independently: an active player
    # can lack a provider ID even while every other roster ID is cached.  In
    # that case its name is still required for the local SQL rank join.
    missing_ids = canonical_ids
    missing_names = canonical_names
    missing_nfl_ids = canonical_nfl_ids
    if canonical_ids or canonical_names or canonical_nfl_ids:
        cache = duckdb.connect(str(cache_path), read_only=True)
        try:
            cached_ids: set[str] = set()
            if canonical_ids and numeric_ids:
                numeric_id_sql = ", ".join(canonical_ids)
                cached_rows = cache.execute(
                    f"SELECT DISTINCT CAST(TRY_CAST({_qident(bio_column)} AS BIGINT) AS VARCHAR) "
                    f"FROM {target} WHERE TRY_CAST({_qident(bio_column)} AS BIGINT) "
                    f"IN ({numeric_id_sql})"
                ).fetchall()
                cached_ids = {str(value).strip() for (value,) in cached_rows if value is not None}
            elif canonical_ids:
                provider_id_sql = ", ".join(_sql_literal(value) for value in canonical_ids)
                cached_rows = cache.execute(
                    f"SELECT DISTINCT CAST({_qident(bio_column)} AS VARCHAR) FROM {target} "
                    f"WHERE CAST({_qident(bio_column)} AS VARCHAR) IN ({provider_id_sql})"
                ).fetchall()
                cached_ids = {str(value).strip() for (value,) in cached_rows if value is not None}
            cached_names: set[str] = set()
            if canonical_names:
                name_sql = ", ".join(_sql_literal(value) for value in canonical_names)
                cached_name_rows = cache.execute(
                    f"SELECT DISTINCT LOWER(TRIM(player)) FROM {target} "
                    f"WHERE LOWER(TRIM(player)) IN ({name_sql})"
                ).fetchall()
                cached_names = {str(value).strip().lower() for (value,) in cached_name_rows if value is not None}
            cached_nfl_ids: set[str] = set()
            if canonical_nfl_ids:
                nfl_id_sql = ", ".join(_sql_literal(value) for value in canonical_nfl_ids)
                cached_nfl_rows = cache.execute(
                    f"SELECT DISTINCT CAST(NFL_player_id AS VARCHAR) FROM {target} "
                    f"WHERE CAST(NFL_player_id AS VARCHAR) IN ({nfl_id_sql})"
                ).fetchall()
                cached_nfl_ids = {str(value).strip() for (value,) in cached_nfl_rows if value is not None}
        finally:
            cache.close()
        missing_ids = sorted(set(canonical_ids) - cached_ids)
        missing_names = sorted(set(canonical_names) - cached_names)
        missing_nfl_ids = sorted(set(canonical_nfl_ids) - cached_nfl_ids)
        if not missing_ids and not missing_names and not missing_nfl_ids:
            return {"provider_ids": len(canonical_ids), "player_bio_rows": 0}

        # ESPN sometimes publishes a new numeric ID before the central bio
        # table is updated. When the active payload's exact name identifies one
        # and only one local row whose ESPN ID is still blank, the cache already
        # has the authoritative NFL identity needed by SQL enrichment. Fill
        # only that disposable local mapping; duplicate names or an existing
        # conflicting ESPN ID continue through the Fly fallback below.
        if normalized_platform == "espn" and names_by_provider_id:
            locally_resolved: set[str] = set()
            cache = duckdb.connect(str(cache_path))
            try:
                for provider_id in missing_ids:
                    names = names_by_provider_id.get(provider_id, set())
                    if len(names) != 1:
                        continue
                    (player_name,) = tuple(names)
                    matches = cache.execute(
                        f"SELECT NFL_player_id, {_qident(bio_column)} FROM {target} "
                        "WHERE LOWER(TRIM(player)) = ?",
                        [player_name],
                    ).fetchall()
                    if len(matches) != 1:
                        continue
                    nfl_player_id, existing_id = matches[0]
                    if existing_id is not None and str(existing_id).strip():
                        continue
                    cache.execute(
                        f"UPDATE {target} SET {_qident(bio_column)} = ? "
                        f"WHERE NFL_player_id = ? AND ({_qident(bio_column)} IS NULL "
                        f"OR TRIM(CAST({_qident(bio_column)} AS VARCHAR)) = '')",
                        [provider_id, nfl_player_id],
                    )
                    locally_resolved.add(provider_id)
            finally:
                cache.close()
            missing_ids = [provider_id for provider_id in missing_ids if provider_id not in locally_resolved]
            if not missing_ids:
                return {"provider_ids": len(canonical_ids), "player_bio_rows": 0}

        if names_by_provider_id and all(provider_id in names_by_provider_id for provider_id in missing_ids):
            missing_names = sorted(
                set(missing_names)
                | {
                    name
                    for provider_id in missing_ids
                    for name in names_by_provider_id[provider_id]
                }
            )

    canonical_names = missing_names

    predicates: list[str] = []
    if numeric_ids:
        if missing_ids:
            predicates.append(f"TRY_CAST({bio_column} AS BIGINT) IN ({', '.join(missing_ids)})")
    else:
        if missing_ids:
            predicates.append(f"{bio_column} IN ({', '.join(_sql_literal(value) for value in missing_ids)})")
    if canonical_names:
        predicates.append(f"LOWER(TRIM(player)) IN ({', '.join(_sql_literal(value) for value in canonical_names)})")
    if missing_nfl_ids:
        predicates.append(f"NFL_player_id IN ({', '.join(_sql_literal(value) for value in missing_nfl_ids)})")
    predicate = " OR ".join(f"({value})" for value in predicates)
    source = reader.query_df(
        f"SELECT * FROM nfl_historical.player_bio WHERE {predicate}",
        database="___ops",
    )
    if source.empty:
        return {"provider_ids": len(canonical_ids), "player_bio_rows": 0}
    if "NFL_player_id" not in source.columns or source["NFL_player_id"].isna().any():
        raise RefreshScopeError("Fly player_bio sync returned a missing NFL_player_id")
    if source["NFL_player_id"].astype(str).duplicated().any():
        raise RefreshScopeError("Fly player_bio sync returned duplicate NFL_player_id values")

    cache = duckdb.connect(str(cache_path))
    try:
        cache_columns = [str(row[0]) for row in cache.execute(f"DESCRIBE {target}").fetchall()]
        missing_source_columns = [column for column in cache_columns if column not in source.columns]
        if missing_source_columns:
            source = source.assign(**{column: pd.NA for column in missing_source_columns})
        source = source.reindex(columns=cache_columns)
        cache.register("__active_player_bio", source)
        try:
            assignments = ", ".join(
                f"{_qident(column)} = COALESCE(incoming.{_qident(column)}, current.{_qident(column)})"
                for column in cache_columns
                if column != "NFL_player_id"
            )
            if assignments:
                cache.execute(
                    f"UPDATE {target} AS current SET {assignments} "
                    "FROM __active_player_bio AS incoming "
                    "WHERE current.NFL_player_id = incoming.NFL_player_id"
                )
            columns_sql = ", ".join(_qident(column) for column in cache_columns)
            cache.execute(
                f"INSERT INTO {target} ({columns_sql}) "
                f"SELECT {columns_sql} FROM __active_player_bio AS incoming "
                f"WHERE NOT EXISTS (SELECT 1 FROM {target} AS current "
                "WHERE current.NFL_player_id = incoming.NFL_player_id)"
            )
        finally:
            cache.unregister("__active_player_bio")
    finally:
        cache.close()
    return {"provider_ids": len(canonical_ids), "player_bio_rows": int(len(source))}


def sync_sleeper_scored_bio_crosswalk(
    reader: Any, conn: duckdb.DuckDBPyConnection, *, ops_cache: Path | str,
    player_cache: Any, db_name: str, active_year: int,
) -> dict[str, int]:
    """Resolve only scored, unmapped active players using the already fetched cache.

    The NFLverse roster is fetched only if exact cached bio links remain absent.
    Canonical bio remains read-only here; normal refresh uses the disposable Ops
    cache, then its existing exact-ID resolver. No provider/name override exists.
    """
    from multi_league.data_fetchers.live_nfl_ops_refresh import (
        build_sleeper_bio_mapping_rows, load_nflverse_identity_roster, upsert_player_bio_rows,
    )

    candidates = conn.execute("""
        SELECT DISTINCT CAST(TRY_CAST(sleeper_player_id AS BIGINT) AS VARCHAR)
        FROM public.player_fantasy
        WHERE db_name = ? AND year = ? AND fantasy_points <> 0
          AND (NFL_player_id IS NULL OR TRIM(NFL_player_id) = ''
               OR UPPER(NFL_player_id) LIKE 'SLEEPER-%')
          AND TRY_CAST(sleeper_player_id AS BIGINT) IS NOT NULL
    """, [db_name, int(active_year)]).fetchall()
    ids = {value for (value,) in candidates}
    if not ids:
        return {"mapped": 0}
    cache = duckdb.connect(str(ops_cache), read_only=True)
    try:
        known = cache.execute(
            "SELECT CAST(TRY_CAST(sleeper_player_id AS BIGINT) AS VARCHAR) "
            "FROM nfl_historical.player_bio WHERE sleeper_player_id IN ("
            + ",".join(ids) + ") AND NFL_player_id IS NOT NULL"
        ).fetchall()
    finally:
        cache.close()
    ids -= {value for (value,) in known}
    if not ids:
        return {"mapped": 0}
    players = []
    for provider_id in sorted(ids):
        player = player_cache.get_player(provider_id)
        if not player or str(player.get("player_id")) != provider_id:
            # He keeps his points and gets his NFL link on a later update.
            print(f"[player_bio] Sleeper player {provider_id} is not in the player directory yet", flush=True)
            continue
        players.append(player)
    if not players:
        return {"mapped": 0}
    roster = load_nflverse_identity_roster(active_year)
    mappings = build_sleeper_bio_mapping_rows(roster, pd.DataFrame(players))
    sync_player_bio_cache_from_fly(
        reader, ops_cache=ops_cache, platform="sleeper", provider_ids=set(),
        nfl_player_ids=set(mappings["NFL_player_id"]),
    )
    cache = duckdb.connect(str(ops_cache))
    try:
        _, updated = upsert_player_bio_rows(cache, mappings, mapping_only=True)
    finally:
        cache.close()
    return {"mapped": updated}


def _team_code(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    raw = str(value).strip().upper()
    return _TEAM_CODE_ALIASES.get(raw, raw)


def completed_weeks_to_refresh(
    *,
    finalized_weeks: Iterable[int | str],
    last_materialized_week: int | None,
) -> list[int]:
    """Return every finalized week that can still affect active-season data.

    The newest materialized week is deliberately included again. Provider
    corrections can arrive after an earlier refresh, so a safe idempotent
    worker overlaps that boundary instead of assuming a published week is
    immutable. Earlier seasons are never returned or republished.
    """
    weeks: set[int] = set()
    for value in finalized_weeks:
        try:
            week = int(value)
        except (TypeError, ValueError):
            continue
        if week > 0:
            weeks.add(week)

    if not weeks:
        return []

    try:
        watermark = int(last_materialized_week or 0)
    except (TypeError, ValueError):
        watermark = 0
    first_week = max(1, watermark)
    return [week for week in sorted(weeks) if week >= first_week]


# The workflow arms one hard stop: a hang ceiling that real work never reaches
# (Joe 12-15: "refreshes shouldnt hit limits ... we cant introduce artificial
# blockers"). The old 210s window, tightened to 120s for scoped updates, failed
# healthy catch-up rebuilds (l_1st_and_30 from week 10, every_inch_matters_a2ab,
# monsters_of_the_midway) and turned one-minute Fly stalls into failed updates
# (l_24k_goldn_fan_club). A long-running update stays visibly alive through the
# worker heartbeat (league_update_status.start_update_heartbeat).
UPDATE_HANG_CEILING_SECONDS = 1500
# Kept for callers/tests that size the workflow window.
UPDATE_DEADLINE_FULL_SECONDS = UPDATE_HANG_CEILING_SECONDS


def size_update_deadline(
    refresh_weeks: Iterable[int | str], *, arm_hard_exit: bool = True,
) -> float | None:
    """Return this update's remaining time budget in seconds (never narrowed).

    The only bound is the workflow's hang ceiling in
    ``LEAGUE_UPDATE_DEADLINE_EPOCH``; no amount of work earns a shorter one.
    ``refresh_weeks`` and ``arm_hard_exit`` are accepted for the callers'
    existing signature.
    """
    raw = os.environ.get("LEAGUE_UPDATE_DEADLINE_EPOCH", "")
    try:
        deadline = float(raw)
    except ValueError:
        return None
    if not math.isfinite(deadline) or deadline <= 0:
        return None
    return max(0.0, deadline - time.time())


def refresh_weeks_for_run(
    *,
    planned_weeks: Iterable[int | str] | None,
    finalized_weeks: Iterable[int | str],
    last_materialized_week: int | None,
    through_week: int | None = None,
    full_active_season: bool = False,
) -> list[int]:
    """Resolve one run's week scope while honoring an explicit manual ceiling.

    ``full_active_season`` is a manual QA lane: the planned scope plus every
    finalized week, so a scoped run's multi-week derived output can be
    compared against a whole-season rebuild of the same inputs.
    """
    if full_active_season:
        planned = refresh_weeks_for_run(
            planned_weeks=planned_weeks, finalized_weeks=finalized_weeks,
            last_materialized_week=last_materialized_week, through_week=through_week,
        )
        finalized = {week for value in finalized_weeks if (week := _positive_int(value)) is not None}
        if through_week is not None:
            finalized = {week for week in finalized if week <= int(through_week)}
        return sorted(set(planned) | finalized)
    if planned_weeks is None:
        weeks = completed_weeks_to_refresh(
            finalized_weeks=finalized_weeks,
            last_materialized_week=last_materialized_week,
        )
    else:
        weeks = sorted(
            {
                week
                for value in planned_weeks
                if (week := _positive_int(value)) is not None
            }
        )
    if through_week is not None:
        weeks = [week for week in weeks if week <= int(through_week)]
    return weeks


def clip_weeks_to_league_season(weeks: Iterable[int | str], *, final_week: int | None) -> list[int]:
    """Keep only weeks the league itself plays; a post-season Update keeps its last week.

    NFL week 18 (and week 17 for a league that ends in 16) is not a league week.
    Sleeper still lists rosters with points there and ESPN has no matchup period,
    so one such week either failed the Update or would have stored a week the
    league never played. Draft, trade or name changes after the championship
    are still real work, anchored on the final week.
    """
    requested = sorted({week for value in weeks if (week := _positive_int(value)) is not None})
    last = _positive_int(final_week)
    if last is None or not requested:
        return requested
    return [week for week in requested if week <= last] or [last]


def _positive_int(value: object) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def provider_weeks_to_fetch(*, max_week: int, requested_weeks: Iterable[int | str] | None) -> list[int]:
    """Return a bounded, de-duplicated provider fetch scope.

    An active refresh must ask a provider for the finalized weeks it is about
    to replace, never its normal full-season range.  ``None`` retains the
    legacy full-range behavior for a normal import.
    """
    if requested_weeks is None:
        return list(range(1, int(max_week) + 1))
    scoped: set[int] = set()
    for value in requested_weeks:
        try:
            week = int(value)
        except (TypeError, ValueError):
            continue
        if 1 <= week <= int(max_week):
            scoped.add(week)
    return sorted(scoped)


def finalized_roster_weeks(
    *,
    refresh_weeks: Iterable[int | str],
    finalized_ops: pd.DataFrame,
) -> list[int]:
    """Return requested weeks that have authoritative finalized NFL rows."""
    if not isinstance(finalized_ops, pd.DataFrame) or "week" not in finalized_ops.columns:
        return []
    finalized = {
        int(value)
        for value in pd.to_numeric(finalized_ops["week"], errors="coerce").dropna().tolist()
        if int(value) > 0
    }
    return sorted(
        {
            week
            for value in refresh_weeks
            if (week := _positive_int(value)) is not None and week in finalized
        }
    )


def filter_rosters_to_finalized_games(
    rosters: pd.DataFrame,
    finalized_ops: pd.DataFrame,
) -> pd.DataFrame:
    """Keep roster rows only when their NFL team played a finalized game.

    Each team plays one game in a given NFL week.  The caller must therefore
    call this once per ``(year, week)`` and supply the exact finalized ops
    slice for that same week.  Missing ops identity is an unsafe source state,
    not an empty completed slate.
    """
    required_ops = {"nfl_team", "opponent_nfl_team"}
    missing_ops = sorted(required_ops - set(finalized_ops.columns))
    if missing_ops:
        raise RefreshScopeError(
            "finalized ops payload is missing required columns: " + ", ".join(missing_ops)
        )
    if "nfl_team" not in rosters.columns:
        raise RefreshScopeError("roster payload is missing required column: nfl_team")

    if rosters.empty or finalized_ops.empty:
        return rosters.iloc[0:0].copy()

    ops_pairs = finalized_ops[["nfl_team", "opponent_nfl_team"]].copy()
    ops_pairs["nfl_team"] = ops_pairs["nfl_team"].map(_team_code)
    ops_pairs["opponent_nfl_team"] = ops_pairs["opponent_nfl_team"].map(_team_code)
    if (ops_pairs["nfl_team"] == "").any() or (ops_pairs["opponent_nfl_team"] == "").any():
        raise RefreshScopeError("finalized ops payload has a blank team identity")

    finalized_teams = set(ops_pairs["nfl_team"]) | set(ops_pairs["opponent_nfl_team"])
    roster_team_codes = rosters["nfl_team"].map(_team_code)
    return rosters.loc[roster_team_codes.isin(finalized_teams)].copy()


def pending_provider_nfl_teams(
    rosters: pd.DataFrame,
    finalized_ops: pd.DataFrame,
) -> tuple[str, ...]:
    """Identify scored provider rows excluded because the NFL game is not in ops.

    Zero-point bye and not-yet-played players are not evidence of a missing
    score. Once a player has nonzero points, however, the observed provider
    manifest cannot be treated as published until that game's NFL inputs have
    entered the canonical ops snapshot and the roster row can be admitted.
    """
    required_roster = {"nfl_team", "fantasy_points"}
    required_ops = {"nfl_team", "opponent_nfl_team"}
    if not required_roster.issubset(rosters):
        raise RefreshScopeError(
            "roster payload is missing required columns: "
            + ", ".join(sorted(required_roster - set(rosters)))
        )
    if not required_ops.issubset(finalized_ops):
        raise RefreshScopeError(
            "finalized ops payload is missing required columns: "
            + ", ".join(sorted(required_ops - set(finalized_ops)))
        )
    if rosters.empty:
        return ()
    ops_teams = set(finalized_ops["nfl_team"].map(_team_code)) | set(
        finalized_ops["opponent_nfl_team"].map(_team_code)
    )
    points = pd.to_numeric(rosters["fantasy_points"], errors="coerce")
    scored = rosters.loc[points.notna() & points.ne(0), "nfl_team"].map(_team_code)
    if scored.eq("").any():
        raise RefreshScopeError("scored provider roster row has no NFL team identity")
    return tuple(sorted(set(scored) - ops_teams))


def assert_provider_roster_merge(
    local_db: Any,
    incoming: pd.DataFrame,
    *,
    year: int,
    week: int,
    provider_id_column: str,
    stored_id_column: str | None = None,
) -> None:
    """Fail before enrichment if a roster merge silently collapses players.

    ``LocalLeagueDB.merge_table`` normalizes provider frames before applying
    its deduplication keys. A stale pre-normalization key can therefore shrink
    an entire league-week to one row without raising. Prove that every unique
    provider player ID admitted by the finalized-game boundary still exists in
    the canonical local table immediately after the merge.
    """

    if provider_id_column not in incoming.columns:
        raise RefreshScopeError(f"roster payload is missing provider ID column: {provider_id_column}")

    def canonical_id(value: object) -> str:
        if value is None or pd.isna(value):
            return ""
        raw = str(value).strip()
        match = re.fullmatch(r"(-?\d+)\.0+", raw)
        return match.group(1) if match else raw

    expected = {canonical_id(value) for value in incoming[provider_id_column].tolist()}
    expected.discard("")
    if not expected:
        raise RefreshScopeError(
            f"roster payload has no usable provider IDs in {provider_id_column} for {year} week {week}"
        )

    target_column = stored_id_column or provider_id_column
    rows = local_db.connect().execute(
        f"SELECT DISTINCT CAST({_qident(target_column)} AS VARCHAR) "
        "FROM public.player_fantasy "
        "WHERE db_name = ? AND year = ? AND week = ? "
        f"AND {_qident(target_column)} IS NOT NULL",
        [str(local_db.league_name), int(year), int(week)],
    ).fetchall()
    actual = {canonical_id(value) for (value,) in rows}
    actual.discard("")
    missing = expected - actual
    if missing:
        raise RefreshScopeError(
            f"roster merge preserved only {len(expected) - len(missing)}/{len(expected)} "
            f"provider player IDs for {year} week {week} ({target_column})"
        )


def filter_matchups_to_final_results(
    matchups: pd.DataFrame,
    *,
    winner_column: str = "winner_team_key",
) -> pd.DataFrame:
    """Retain scoreboards only after the provider has supplied a final outcome.

    Yahoo exposes live partial matchup scores as soon as the first NFL game
    ends.  The shared matchup transforms interpret any pair of scores as a
    completed win/loss, so those rows must wait until Yahoo marks the matchup
    final. Completed Yahoo ties have no winner key; accept only the explicit
    postevent/is_tied witness carried as transient fetcher metadata.
    """
    if winner_column not in matchups.columns:
        raise RefreshScopeError(f"matchup payload is missing required column: {winner_column}")
    if matchups.empty:
        return matchups.copy()
    outcomes = matchups[winner_column].fillna("").astype(str).str.strip()
    # ESPN exposes a partial matchup scoring period as ``UNDECIDED``.  It
    # cannot be allowed through merely because it is a non-empty string: the
    # shared transforms would turn its partial scores into wins and losses.
    final = outcomes.ne("") & outcomes.str.upper().ne("UNDECIDED")
    final_ties = set(matchups.attrs.get("final_tie_team_weeks") or [])
    if winner_column == "winner_team_key" and final_ties and {"year", "week", "team_key"}.issubset(matchups.columns):
        final |= pd.Series([
            (int(row.year), int(row.week), str(row.team_key)) in final_ties
            if pd.notna(row.year) and pd.notna(row.week) else False
            for row in matchups.itertuples()
        ], index=matchups.index)
    return matchups.loc[final].copy()


def espn_regular_season_bye_team_ids(
    schedule_rows: Iterable[dict[str, Any]],
    *,
    expected_team_ids: Iterable[str] | None,
    period_complete: bool = False,
) -> set[str]:
    """Recognize ESPN regular-season byes only in a complete native graph.

    Regular-season byes have no away side and remain UNDECIDED forever.
    A one-sided row alone cannot distinguish that from a truncated response,
    so a bye is recognized only when every team appears exactly once:

    - an odd-team week with exactly one team alone (the weekly bye), or
    - a week with no head-to-head games at all, every team alone: a schedule
      longer than its round-robin (13 teams over 14 weeks, league 1143436229
      week 14; the_rubes week 14). Nothing in such a week ever resolves, so it
      counts only once its period is over (``period_complete``) and only when
      every team carries a score (played lineups, not unscheduled slots).
    """
    expected = {str(team_id).strip() for team_id in expected_team_ids or ()}
    if len(expected) < 2 or "" in expected:
        return set()
    observed: list[str] = []
    byes: set[str] = set()
    bye_points: list[float | None] = []
    periods: set[int] = set()
    for row in schedule_rows:
        if not isinstance(row, dict) or str(row.get("playoffTierType") or "").strip().upper() != "NONE":
            return set()
        try:
            period = int(row.get("matchupPeriodId"))
        except (TypeError, ValueError):
            return set()
        if period < 1:
            return set()
        periods.add(period)
        home, away = row.get("home"), row.get("away")
        if not isinstance(home, dict):
            return set()
        home_id = str(home.get("teamId") or "").strip()
        if not home_id:
            return set()
        observed.append(home_id)
        if away is None:
            if str(row.get("winner") or "").strip().upper() != "UNDECIDED":
                return set()
            byes.add(home_id)
            try:
                bye_points.append(float(home.get("totalPoints")))
            except (TypeError, ValueError):
                bye_points.append(None)
        elif isinstance(away, dict) and str(away.get("teamId") or "").strip():
            observed.append(str(away["teamId"]).strip())
        else:
            return set()
    if len(periods) != 1 or len(observed) != len(expected) or set(observed) != expected:
        return set()
    if len(byes) == 1 and len(expected) >= 3 and len(expected) % 2 == 1:
        return byes
    if (
        period_complete and byes == expected
        and all(points is not None for points in bye_points) and any(points > 0 for points in bye_points)
    ):
        return byes
    return set()


def espn_schedule_is_final(
    schedule_rows: Iterable[dict[str, Any]],
    *,
    expected_team_ids: Iterable[str] | None = None,
    period_complete: bool = False,
) -> bool:
    """Whether ESPN has resolved every matchup in one scoring period.

    ESPN leaves every pair's ``winner`` as ``UNDECIDED`` while scores are
    live.  The absence of one row or outcome is equally unsafe: no matchup
    results may be materialized until the full period has final outcomes.
    """
    rows = list(schedule_rows)
    if not rows:
        return False
    expected = None if expected_team_ids is None else {str(team_id).strip() for team_id in expected_team_ids}
    regular_byes = espn_regular_season_bye_team_ids(
        rows, expected_team_ids=expected, period_complete=period_complete,
    )
    final_outcomes = {"HOME", "AWAY", "TIE"}
    observed_teams: set[str] = set()
    for row in rows:
        home = row.get("home") or {}
        away = row.get("away")
        home_id = str(home.get("teamId") or "").strip() if isinstance(home, dict) else ""
        away_id = str(away.get("teamId") or "").strip() if isinstance(away, dict) else ""
        playoff_tier = str(row.get("playoffTierType") or "").strip().upper()
        declared_bye = (
            home_id != ""
            and away is None
            and (playoff_tier.endswith(("_BRACKET", "_LADDER")) or home_id in regular_byes)
        )
        outcome = str(row.get("winner") or "").strip().upper()
        if outcome not in final_outcomes and not (declared_bye and outcome == "UNDECIDED"):
            return False
        if expected is not None:
            if not home_id or (not away_id and not declared_bye):
                return False
            if home_id in observed_teams or (away_id and (away_id in observed_teams or away_id == home_id)):
                return False
            observed_teams.add(home_id)
            if away_id:
                observed_teams.add(away_id)
    if expected is not None:
        if not expected or "" in expected or observed_teams != expected:
            return False
    return True


def hydrate_local_refresh_sources(
    local_db: Any,
    source_frames: dict[str, pd.DataFrame],
    *,
    db_name: str,
    active_year: int | None = None,
    expected_platform: str | None = None,
) -> dict[str, int]:
    """Load the target league's existing canonical source state into local DuckDB.

    Aggregates such as career player value and homepage summaries are rebuilt
    from raw history.  The source frames therefore come from Fly before the
    active-season rows are replaced.  Rejecting a mixed ``db_name`` frame is
    deliberate defense-in-depth: the scoped Fly query and the local build
    must agree before a bundle can be created.
    """
    from multi_league.core.aggregate_ddl import AGGREGATE_TABLE_SPECS, ensure_aggregate_table

    hydrated: dict[str, int] = {}
    for table_name in sorted(source_frames):
        frame = source_frames[table_name]
        if "db_name" not in frame.columns:
            raise RefreshScopeError(f"source frame {table_name!r} is missing required column: db_name")

        db_values = {
            str(value).strip()
            for value in frame["db_name"].dropna().tolist()
            if str(value).strip()
        }
        unexpected = sorted(db_values - {db_name})
        if unexpected:
            raise RefreshScopeError(
                f"source frame {table_name!r} contains unexpected db_name values: {', '.join(unexpected)}"
            )

        if (
            active_year is not None
            and expected_platform
            and {"year", "platform"}.issubset(frame.columns)
            and not frame.empty
        ):
            years = pd.to_numeric(frame["year"], errors="coerce")
            platforms = frame["platform"].fillna("").astype(str).str.strip().str.lower()
            stale_active_rows = (years == int(active_year)) & platforms.ne("") & platforms.ne(
                str(expected_platform).strip().lower()
            )
            if stale_active_rows.any():
                conflicting = sorted(set(platforms.loc[stale_active_rows]))
                raise RefreshScopeError(
                    f"source frame {table_name!r} has overlapping active platform rows "
                    f"for {active_year}: {', '.join(conflicting)}"
                )

        local_db.ensure_table(table_name)
        if table_name in AGGREGATE_TABLE_SPECS:
            conn = local_db.connect()
            catalog = str(conn.execute("SELECT current_database()").fetchone()[0])
            ensure_aggregate_table(conn, catalog, table_name)
            canonical_columns = {
                str(name) for name, *_ in conn.execute(f"DESCRIBE public.{table_name}").fetchall()
            }
            unsupported = sorted(set(frame.columns) - canonical_columns)
            if unsupported:
                raise RefreshScopeError(
                    f"source aggregate {table_name!r} has unsupported Fly columns: "
                    + ", ".join(unsupported)
                )
        if not frame.empty:
            if local_db.table_exists(table_name):
                local_db._insert_into_table(table_name, frame)
            else:
                # Non-aggregate tables without registered local DDL retain
                # their bounded Fly column shape for downstream readers.
                local_db.save_table(table_name, frame)
        hydrated[table_name] = int(len(frame))
    return hydrated


def _bind_provider_db_name(
    local_db: Any, table_name: str, normalized: pd.DataFrame
) -> pd.DataFrame:
    """Give an unscoped provider payload its validated local league identity."""
    db_name = str(getattr(local_db, "league_name", "")).strip()
    if not db_name:
        raise RefreshScopeError(f"{table_name} local league identity is missing")
    if "db_name" not in normalized.columns:
        return normalized.assign(db_name=db_name)
    if normalized["db_name"].astype(str).ne(db_name).any():
        raise RefreshScopeError(f"{table_name} provider payload belongs to a different league")
    return normalized


def _select_matchup_identity_witnesses(
    existing: pd.DataFrame,
    incoming: pd.DataFrame,
    key_columns: tuple[str, ...],
) -> pd.DataFrame:
    """Resolve only a legacy duplicate team-week that the provider is replacing.

    Old identity disambiguation could leave two rows for the same provider
    ``team_key`` while assigning them different ``manager_week`` values.  A
    refresh already replaces every row matching the incoming provider key, but
    the preservation overlay first needs one unambiguous derived-value witness.
    Select it by the incoming provider identity; unrelated rows and weeks are
    left untouched, and an ambiguous tie still fails closed.
    """
    keys = list(key_columns)
    if existing.empty or not existing.duplicated(keys, keep=False).any():
        return existing
    if incoming.duplicated(keys, keep=False).any():
        return existing

    identity_columns = [
        column
        for column in (
            "manager_guid", "manager", "team_name", "opponent_team_key", "opponent"
        )
        if column in existing.columns and column in incoming.columns
    ]
    result = existing.copy()
    drop_indexes: list[object] = []

    for _, provider_row in incoming.iterrows():
        mask = pd.Series(True, index=result.index)
        for column in keys:
            mask &= result[column].eq(provider_row[column])
        candidates = result.loc[mask]
        if len(candidates) <= 1:
            continue

        scores: dict[object, int] = {}
        for index, candidate in candidates.iterrows():
            score = 0
            for column in identity_columns:
                incoming_value = provider_row[column]
                existing_value = candidate[column]
                if pd.isna(incoming_value) or pd.isna(existing_value):
                    continue
                if str(existing_value).strip().casefold() == str(incoming_value).strip().casefold():
                    score += 1
            scores[index] = score
        best_score = max(scores.values(), default=0)
        winners = [index for index, score in scores.items() if score == best_score]
        if best_score < 1 or len(winners) != 1:
            raise RefreshScopeError(
                "matchup existing provider-key duplicates do not have one incoming identity match"
            )
        drop_indexes.extend(index for index in candidates.index if index != winners[0])

    if drop_indexes:
        result = result.drop(index=drop_indexes)
    return result


def canonicalize_provider_matchup_rows(
    local_db: Any, incoming: pd.DataFrame, *, platform: str, league_id: str,
) -> pd.DataFrame:
    """Select canonical team-week candidates from an already-validated graph.

    Native Yahoo guillotine graphs contain multiple legitimate perspectives
    per team. Apply the import's existing deterministic SQL policy before the
    ownership overlay, which correctly requires one provider team-week row.
    """
    from multi_league.core.player_week_identity import matchup_publish_dedup_statements

    frame = local_db._normalize_table_frame(
        "matchup", incoming, platform=platform, league_id=league_id,
        log_context="validated provider graph candidates",
    )
    frame = _bind_provider_db_name(local_db, "matchup", frame)
    conn = local_db.connect()
    conn.register("_validated_provider_graph", frame)
    try:
        conn.execute("CREATE OR REPLACE TEMP TABLE _provider_graph_candidates AS SELECT * FROM _validated_provider_graph")
        for _, sql in matchup_publish_dedup_statements(
            '"_provider_graph_candidates"', set(frame.columns), db_filter="TRUE",
            temp_table="_provider_graph_duplicates",
        ):
            conn.execute(sql)
        return conn.execute("SELECT * FROM _provider_graph_candidates").fetchdf()
    finally:
        conn.unregister("_validated_provider_graph")
        conn.execute("DROP TABLE IF EXISTS _provider_graph_candidates")
        conn.execute("DROP TABLE IF EXISTS _provider_graph_duplicates")


def merge_provider_refresh_table(
    local_db: Any,
    table_name: str,
    incoming: pd.DataFrame,
    *,
    platform: str,
    league_id: str,
) -> None:
    """Merge a provider payload without granting it ownership of enrichments."""
    if incoming is None or incoming.empty:
        return
    from multi_league.core.league_update_ownership import (
        overlay_provider_columns,
        table_ownership,
    )
    from dataclasses import replace

    normalized = local_db._normalize_table_frame(
        table_name,
        incoming,
        platform=platform,
        league_id=league_id,
        log_context="provider refresh ownership",
    )
    if normalized is None or normalized.empty:
        raise RefreshScopeError(f"{table_name} provider payload normalized to no rows")
    if table_name == "league_settings" and "_raw" in normalized.columns:
        # flatten_settings retains its nested parse witness, but _raw is not
        # a publishable canonical column. Keep the strict ownership check for
        # every other unexpected field.
        normalized = normalized.drop(columns=["_raw"])
    normalized = _bind_provider_db_name(local_db, table_name, normalized)
    contract = table_ownership(table_name)
    if table_name == "player_fantasy":
        provider_id = {
            "yahoo": "yahoo_player_id",
            "espn": "espn_player_id",
            "sleeper": "sleeper_player_id",
        }.get(str(platform).strip().lower())
        if provider_id is None:
            raise RefreshScopeError(f"unsupported roster provider identity: {platform}")
        provider_keys = ("db_name", "year", "week", "team_key", provider_id)
        missing = sorted(set(provider_keys) - set(normalized))
        if missing:
            raise RefreshScopeError(f"{table_name} provider payload is missing keys: {missing}")
        if normalized[list(provider_keys)].isna().any().any():
            raise RefreshScopeError(f"{table_name} provider payload has null ownership keys")
        contract = replace(contract, key_columns=provider_keys)
        roster_hints = normalized[list(provider_keys)].copy()
        roster_hints["nfl_team_api"] = normalized.get("nfl_team_api")
        # Keep mapping hints only until protected identities can be rebuilt.
        # Every other unknown field still fails the ownership gate below.
        normalized = normalized.drop(
            columns=[column for column in ("eligible_positions", "nfl_team_api") if column in normalized]
        )
    elif table_name == "matchup":
        # ``manager_week`` is rebuilt from franchise identity during shared
        # enrichment.  It is not a stable provider key on a retry: using it
        # makes an identical second update append a duplicate team-week.
        # Every supported provider exposes a per-league ``team_key`` that is
        # stable for the active season, so replace provider rows by that key.
        provider_keys = ("db_name", "year", "week", "team_key")
        missing = sorted(set(provider_keys) - set(normalized))
        if missing:
            raise RefreshScopeError(f"{table_name} provider payload is missing keys: {missing}")
        if normalized[list(provider_keys)].isna().any().any():
            raise RefreshScopeError(f"{table_name} provider payload has null ownership keys")
        contract = replace(contract, key_columns=provider_keys)
    existing = (
        local_db.read_table(table_name)
        if local_db.table_exists(table_name)
        else pd.DataFrame(columns=list(contract.classified_columns))
    )
    if table_name == "matchup" and not existing.empty:
        existing = _select_matchup_identity_witnesses(
            existing, normalized, contract.key_columns
        )
    if table_name == "player_fantasy" and not existing.empty:
        existing = existing.loc[existing[provider_id].notna()].copy()
    protected = overlay_provider_columns(existing, normalized, contract)
    if table_name == "player_fantasy":
        from multi_league.core.canonical_roster import resolve_roster_defense_keys

        # Resolve only registry-backed defense keys AFTER discarding fetcher
        # enrichments. New rows have no preserved NFL identity to carry forward.
        protected = protected.merge(
            roster_hints, on=list(contract.key_columns), how="left", validate="one_to_one",
        )
        protected = resolve_roster_defense_keys(protected, platform).drop(columns=["nfl_team_api"])
    if table_name == "schedule":
        # Provider schedule responses are complete for each requested
        # db/year/week partition.  Replace only those incoming partitions in
        # this disposable local DB so a corrected provider team key cannot
        # coexist with an older display-name-derived key.  The shared identity
        # pipeline subsequently applies canonical aliases and merges.
        scope = normalized[["db_name", "year", "week"]].drop_duplicates()
        conn = local_db.connect()
        conn.register("_schedule_refresh_scope", scope)
        try:
            conn.execute(
                """
                DELETE FROM public.schedule AS target
                USING _schedule_refresh_scope AS source
                WHERE target.db_name = source.db_name
                  AND target.year = source.year
                  AND target.week = source.week
                """
            )
        finally:
            conn.unregister("_schedule_refresh_scope")
    local_db.merge_table(
        table_name,
        protected,
        list(contract.key_columns),
        platform=platform,
        league_id=league_id,
        already_normalized=True,
    )


def _rebind_captured_schedule_opponents(
    captured: pd.DataFrame,
    resolved: pd.DataFrame,
    opponent_ids: pd.Series,
    *,
    active_year: int,
) -> pd.Series:
    """Translate an already resolved pair graph, never trust its old IDs as-is."""
    rebound = pd.Series(pd.NA, index=captured.index, dtype="string")
    required = {"year", "week", "franchise_id", "opponent_franchise_id"}
    if not required.issubset(captured.columns):
        return rebound

    # Work positionally so even a caller's non-unique index cannot join rows.
    graph = captured.loc[:, sorted(required)].reset_index(drop=True).rename(
        columns={"franchise_id": "old", "opponent_franchise_id": "old_opponent"},
    )
    graph["db_name"] = captured["db_name"].to_numpy() if "db_name" in captured else "local"
    graph["new"] = resolved["franchise_id"].to_numpy()
    graph["new_opponent"] = opponent_ids.to_numpy()
    for column in ("db_name", "old", "old_opponent", "new", "new_opponent"):
        values = graph[column].astype("string").str.strip()
        graph[column] = values.mask(values.isin({"", "None", "nan", "<NA>", "--hidden--"}))
    graph["year"] = pd.to_numeric(graph["year"], errors="coerce")
    graph["week"] = pd.to_numeric(graph["week"], errors="coerce")
    graph = graph.loc[
        graph["year"].eq(int(active_year)) & graph["week"].gt(0)
        & graph["week"].mod(1).eq(0) & graph["db_name"].notna()
    ].copy()

    # An old identity split into several current franchises is not a safe
    # translation. Include unresolved own rows in the ambiguity check.
    mapping_rows = graph.dropna(subset=["old"])
    counts = mapping_rows.groupby(["db_name", "old"])["new"].nunique(dropna=False)
    unique_keys = counts.loc[counts.eq(1)].index
    translations = (
        mapping_rows.set_index(["db_name", "old"]).loc[unique_keys, "new"]
        .dropna().to_dict()
    )
    scope = ["db_name", "year", "week"]
    unique = ~graph.duplicated([*scope, "old"], keep=False)
    unique &= ~graph.duplicated([*scope, "new"], keep=False)
    if "opponent_team_key" in captured:
        native = captured["opponent_team_key"].reset_index(drop=True).astype("string").str.strip()
        explicit = native.notna() & ~native.isin({"", "None", "nan", "<NA>", "--", "--hidden--"})
        # An explicit but unresolved native key is not provider redaction.
        unresolved_native = explicit & opponent_ids.reset_index(drop=True).isna()
        unique &= ~unresolved_native.reindex(graph.index)
    if "opponent" in captured:
        # A previously generated TBD slot must never gain a made-up pairing.
        unique &= ~captured["opponent"].reset_index(drop=True).reindex(graph.index).eq("TBD").fillna(False)
    candidates = graph.loc[unique].dropna(subset=["old", "old_opponent", "new"])
    by_team_week = {
        (row.db_name, row.year, row.week, row.old): row
        for row in candidates.itertuples()
    }
    for row in candidates.itertuples():
        other = by_team_week.get((row.db_name, row.year, row.week, row.old_opponent))
        if other is None or other.old_opponent != row.old or row.old == other.old:
            continue
        own = translations.get((row.db_name, row.old))
        opponent = translations.get((row.db_name, other.old))
        if own != row.new or opponent != other.new or own == opponent:
            continue
        # Native/name witnesses on either endpoint may veto the captured edge.
        if pd.notna(row.new_opponent) and row.new_opponent != opponent:
            continue
        if pd.notna(other.new_opponent) and other.new_opponent != own:
            continue
        rebound.iloc[row.Index] = opponent
    return rebound


_BLANK_IDS = {"", "None", "nan", "<NA>"}


def _clean_id_map(values: Mapping[str, str] | None) -> dict[str, str]:
    return {
        str(key).strip(): str(value).strip()
        for key, value in (values or {}).items()
        if key is not None and value is not None and str(value).strip() not in _BLANK_IDS
    }


def _shared_owner_rule_franchises(
    local_db: Any,
    by_team_key: Mapping[str, str],
    *,
    active_year: int,
    identity_rows: pd.DataFrame,
) -> dict[str, str]:
    """Final franchise per team key for owners running several teams, by the import's own rules.

    Layer 1 is the shared-GUID split (``_disambiguate_simultaneous_multi_team_franchise_ids``):
    every team follows its manager over the years with ``yahoo_team_links``, on the
    branches kept in ``franchise_identity_registry``. Layer 2 is the league's saved franchise
    merges (Settings). Enrichment applies exactly these two layers later in the
    same run, so binding the schedule with them yields the ids it publishes
    (the_road_to_glory_232a: t.4 -> pat_1 -> merged into pat_4; t.5 -> pat_2).
    """
    keys_by_native: dict[str, list[str]] = {}
    for key, native in by_team_key.items():
        keys_by_native.setdefault(native, []).append(key)
    shared = {native: keys for native, keys in keys_by_native.items() if len(keys) > 1}
    if not shared or not local_db.table_exists("franchise_identity_registry"):
        return {}
    registry = local_db.read_table("franchise_identity_registry")
    if registry is None or registry.empty or not {
        "base_franchise_id", "branch_key", "resolved_franchise_id",
    } <= set(registry.columns):
        return {}
    from multi_league.core.yahoo_team_links import (
        TeamSeason,
        link_with_published,
        load_published_team_seasons,
        plain_records,
    )

    names = identity_rows.assign(team_key=identity_rows["team_key"].astype("string").str.strip())

    def names_of(key: str, column: str) -> tuple[str, ...]:
        if column not in names.columns:
            return ()
        return tuple(sorted(names.loc[names["team_key"].eq(key), column].dropna().astype(str).str.strip().unique()))

    # Only accounts the registry knows: a first split belongs to the enrichment.
    known_bases = set(registry["base_franchise_id"].dropna().astype(str).str.strip())
    teams = [
        TeamSeason(native, int(active_year), key, names_of(key, "team_name"), names_of(key, "manager"))
        for native, keys in shared.items() if native in known_bases for key in keys
    ]
    db_name = str(getattr(local_db, "league_name", None) or "").strip()
    links = link_with_published(
        teams, plain_records(registry), load_published_team_seasons(db_name) if teams and db_name else (),
    )
    merges: dict[str, str] = {}
    if local_db.table_exists("league_context"):
        context = local_db.read_table("league_context")
        if context is not None and not context.empty and "franchise_merges_json" in context.columns:
            raw = context["franchise_merges_json"].dropna()
            try:
                entries = json.loads(str(raw.iloc[0])) if not raw.empty else []
            except (TypeError, ValueError):
                entries = []
            for entry in entries if isinstance(entries, list) else []:
                if not isinstance(entry, dict):
                    continue
                into = str(entry.get("into_franchise_id") or "").strip()
                if not into:
                    continue
                for source in [entry.get("from_franchise_id"), *(entry.get("franchise_ids") or [])]:
                    source = str(source or "").strip()
                    if source and source != into:
                        merges[source] = into
    resolved: dict[str, str] = {}
    for native, keys in shared.items():
        for key in keys:
            if key not in links:
                continue
            franchise = links[key][1]
            seen: set[str] = set()
            while franchise in merges and franchise not in seen:
                seen.add(franchise)
                franchise = merges[franchise]
            resolved[key] = franchise
    return resolved


def _separate_multi_team_owners(
    by_team_key: dict[str, str],
    rule_franchises: Mapping[str, str] | None,
    published: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Split team keys that share one provider-native franchise (one owner, several teams).

    The import's rules (registry branch + saved merges) decide first; the
    published map, itself produced by those rules at the last publish, is the
    fallback only for an owner the registry does not cover yet. A split must
    give every team its own id that no other team holds, or nothing changes and
    the inventory check fails closed.
    """
    sources = [_clean_id_map(rule_franchises), _clean_id_map(published)]
    if not by_team_key or not any(sources):
        return by_team_key
    keys_by_native: dict[str, list[str]] = {}
    for key, native in by_team_key.items():
        keys_by_native.setdefault(native, []).append(key)
    resolved = dict(by_team_key)
    other_ids = set(by_team_key.values())
    for native, keys in keys_by_native.items():
        if len(keys) < 2:
            continue
        for source in sources:
            split = [source.get(key) for key in keys]
            if any(value is None for value in split) or len(set(split)) != len(keys):
                continue
            if any(value in other_ids - {native} for value in split):
                continue
            for key, value in zip(keys, split):
                resolved[key] = value
            break
    return resolved


def _reciprocal_opponent_ids(result: pd.DataFrame, opponent_ids: pd.Series) -> pd.Series:
    """Make each week's pairings agree from both sides, by franchise.

    One owner with two teams shares a display name across both rows
    (dharma_initiative_ffl 2026: Lail's "Vigilante Justice" and "BHPB"), so a
    name can resolve to the wrong team, to the team itself, or to none.
    - A team never plays itself: a self-resolution is dropped.
    - Pairs whose rows name each other are confirmed. A resolution pointing at
      a team confirmed with someone else is wrong and is dropped.
    - A missing opponent is the one unconfirmed team whose row says it played A.
    - When exactly two teams of a week are left unpaired and one's opponent
      label is the other's manager, they played each other (weeks 3/12: Lail's
      two teams meet; Yahoo labels one side "Lail", the other an old name).
    Anything not unique stays unresolved.
    """
    if not {"year", "week", "franchise_id"} <= set(result.columns):
        return opponent_ids
    frame = pd.DataFrame(
        {
            "year": pd.to_numeric(result["year"], errors="coerce"),
            "week": pd.to_numeric(result["week"], errors="coerce"),
            "fid": result["franchise_id"].astype("string").str.strip(),
            "opp": opponent_ids.astype("string").str.strip(),
        },
        index=result.index,
    )
    frame.loc[frame["opp"].eq(frame["fid"]).fillna(False).astype(bool), "opp"] = pd.NA
    keyed = frame.dropna(subset=["year", "week", "fid"])
    team_rows = keyed.groupby(["year", "week", "fid"]).size()
    single = set(team_rows.loc[team_rows.eq(1)].index)
    own_opp = {
        (y, w, f): (o if isinstance(o, str) else None)
        for y, w, f, o in keyed[["year", "week", "fid", "opp"]].itertuples(index=False)
        if (y, w, f) in single
    }
    confirmed = {
        key for key, theirs in own_opp.items()
        if isinstance(theirs, str) and theirs != key[2] and own_opp.get((key[0], key[1], theirs)) is not None
        and str(own_opp.get((key[0], key[1], theirs))) == key[2]
    }
    opp = frame["opp"].copy()
    for index, (year, week, fid, current) in frame.iterrows():
        if pd.isna(current) or pd.isna(fid) or (year, week, fid) in confirmed:
            continue
        if (year, week, current) in confirmed:
            opp.at[index] = pd.NA
    claims: dict[tuple, set] = {}
    for index, (year, week, fid, current) in frame.assign(opp=opp).iterrows():
        if pd.notna(current) and pd.notna(fid) and (year, week, fid) not in confirmed:
            claims.setdefault((year, week, current), set()).add(fid)
    for index, (year, week, fid, current) in frame.assign(opp=opp).iterrows():
        if pd.notna(current) or pd.isna(fid):
            continue
        claimants = claims.get((year, week, fid), set())
        if len(claimants) == 1 and fid not in claimants:
            opp.at[index] = next(iter(claimants))
    if {"manager", "opponent"} <= set(result.columns):
        managers = result["manager"].astype("string").str.strip().tolist()
        labels = result["opponent"].astype("string").str.strip().tolist()
        fids = frame["fid"].tolist()
        opp_values = opp.tolist()
        open_positions: dict[tuple, list[int]] = {}
        for position, (year, week) in enumerate(zip(frame["year"], frame["week"])):
            label = labels[position]
            if (
                pd.isna(opp_values[position]) and pd.notna(fids[position]) and pd.notna(week)
                and not (isinstance(label, str) and label.upper() in {"TBD", "BYE"})
            ):
                open_positions.setdefault((year, week), []).append(position)
        for positions in open_positions.values():
            if len(positions) != 2:
                continue
            a, b = positions
            if fids[a] == fids[b]:
                continue
            if labels[a] == managers[b] or labels[b] == managers[a]:
                opp_values[a], opp_values[b] = fids[b], fids[a]
        opp = pd.Series(opp_values, index=opp.index, dtype="string")
    return opp.astype("string")


def resolve_active_schedule_franchise_ids(
    local_db: Any,
    schedule: pd.DataFrame,
    *,
    active_year: int,
    allow_provider_guid_initialization: bool = False,
    future_weeks: Iterable[int] = (),
    expected_team_keys: tuple[str, ...] = (),
    provider_identities: pd.DataFrame | None = None,
    rebind_captured_opponents: bool = False,
    fetched_weeks: Iterable[int] = (),
    published_team_franchises: Mapping[str, str] | None = None,
    gaps: Any = None,
) -> pd.DataFrame:
    """Bind a provider's future schedule to the league's canonical franchises.

    Future schedule rows have no completed matchup from which SQL enrichment
    can recover identity.  Reuse the exact current-season provider team keys
    already attached to hydrated canonical matchup/roster rows.  Stable owner
    GUIDs are accepted only when they identify one franchise, which keeps
    multiple-team owners unambiguous and preserves cross-platform merges.

    Only the post-enrichment caller may opt into rebinding a previously
    resolved schedule: its reciprocal edges survive display-name changes, but
    both endpoints must still resolve independently to current franchises.

    ``fetched_weeks`` names the weeks this run just pulled from the provider.
    Those rows still carry provider-native franchise ids, while hydrated rows
    from earlier weeks carry the ids enrichment already canonicalized.  Mixing
    the two makes every re-identified team look ambiguous, so fetched rows are
    the primary witness (exactly what a full-season run sees) and hydrated rows
    only fill teams the fetched weeks do not cover.

    A provider franchise id is the owner's manager GUID, so one owner running
    two teams gives both team keys the same native id (the_road_to_glory_232a
    2026: Pat's t.4/t.5 are both ``yh-nick-pat``). Such shared ids are split by
    the import's own rules - ``yahoo_team_links`` on the registry, then the
    league's saved franchise merges - exactly as enrichment will later in this
    run. ``published_team_franchises`` (the map as published before provider
    rows replaced it) is only the fallback for an owner the registry does not
    cover yet. Nothing unprovable is ever guessed: with ``gaps``
    (``refresh_gaps.RefreshGaps``) such a week is noted and left out, so its
    stored rows stay (after enrichment: the captured identities stay); without
    it the resolution fails.
    """
    future_weeks = tuple(sorted({int(week) for week in future_weeks}))
    fetched = {int(week) for week in fetched_weeks}
    if (schedule is None or schedule.empty) and not future_weeks:
        return schedule
    if schedule is None:
        schedule = pd.DataFrame()

    witnesses: list[pd.DataFrame] = []
    for identity_priority, table_name in enumerate(("matchup", "player_fantasy")):
        if not local_db.table_exists(table_name):
            continue
        frame = local_db.read_table(table_name, year=int(active_year))
        if frame is None or frame.empty or "franchise_id" not in frame.columns:
            continue
        if "year" in frame.columns:
            years = pd.to_numeric(frame["year"], errors="coerce")
            frame = frame.loc[years.eq(int(active_year))].copy()
        # A no-game row (enforce_postseason_flags' playoff bye) is not a played
        # game and carries the canonical id, while refetched weeks carry the
        # provider's. At the same priority it made every bye team's name
        # ambiguous on a full-season refresh (pimps_and_ochos 2026 wk15), so it
        # only fills teams no played row identifies.
        no_game = pd.Series(False, index=frame.index)
        if table_name == "matchup":
            if "opponent" in frame.columns:
                no_game |= frame["opponent"].isna()
            if "is_bye_week" in frame.columns:
                no_game |= frame["is_bye_week"].astype(str).str.strip().str.lower().isin({"1", "1.0", "true"})
        columns = [
            column for column in ("team_key", "manager_guid", "team_name", "manager", "franchise_id")
            if column in frame.columns
        ]
        if "franchise_id" in columns:
            witness = frame.loc[:, columns].copy()
            witness["_identity_priority"] = identity_priority
            if fetched and "week" in frame.columns:
                weeks = pd.to_numeric(frame["week"], errors="coerce")
                hydrated = ~weeks.isin(fetched)
                witness.loc[hydrated.to_numpy(), "_identity_priority"] = identity_priority + 2
            witness.loc[no_game.to_numpy(), "_identity_priority"] = 9
            witnesses.append(witness)
    identity_source = None
    if not witnesses:
        identity_source = provider_identities if provider_identities is not None else schedule
    elif provider_identities is not None and "team_key" in provider_identities:
        covered_keys = {
            str(key).strip() for witness in witnesses if "team_key" in witness
            for key in witness.loc[witness["franchise_id"].notna(), "team_key"].dropna()
        }
        missing_profiles = provider_identities.loc[
            ~provider_identities["team_key"].astype("string").str.strip().isin(covered_keys)
        ]
        if not missing_profiles.empty:
            identity_source = missing_profiles
    if allow_provider_guid_initialization and identity_source is not None:
        required = {"team_key", "manager_guid"}
        if not required.issubset(identity_source.columns):
            raise RefreshScopeError("canonical active-season schedule identity is unavailable")
        seed = identity_source.loc[:, [
            column
            for column in ("team_key", "manager_guid", "team_name", "manager", "franchise_id")
            if column in identity_source.columns
        ]].drop_duplicates().copy()
        from multi_league.core.manager_identity import hidden_manager_guid_mask

        manager_guids = seed["manager_guid"].astype("string").str.strip()
        invalid = manager_guids.isna() | manager_guids.isin({"", "None", "nan", "<NA>"})
        invalid |= hidden_manager_guid_mask(manager_guids)
        if invalid.any():
            raise RefreshScopeError("canonical active-season schedule identity is unavailable")
        if "franchise_id" not in seed:
            seed["franchise_id"] = manager_guids
        seed["_identity_priority"] = 4
        witnesses.append(seed)
    if not witnesses:
        raise RefreshScopeError("canonical active-season schedule identity is unavailable")

    identity_rows = pd.concat(witnesses, ignore_index=True, sort=False)

    def unique_map(column: str) -> dict[str, str]:
        if column not in identity_rows.columns:
            return {}
        scoped = identity_rows.loc[:, [column, "franchise_id", "_identity_priority"]].copy()
        scoped[column] = scoped[column].astype("string").str.strip()
        scoped["franchise_id"] = scoped["franchise_id"].astype("string").str.strip()
        scoped = scoped.loc[
            scoped[column].notna()
            & scoped["franchise_id"].notna()
            & ~scoped[column].isin({"", "None", "nan", "<NA>"})
            & ~scoped["franchise_id"].isin({"", "None", "nan", "<NA>"})
        ]
        if column == "manager_guid":
            from multi_league.core.manager_identity import hidden_manager_guid_mask

            scoped = scoped.loc[~hidden_manager_guid_mask(scoped[column])]
        if scoped.empty:
            return {}
        resolved: dict[str, str] = {}
        # Played matchup identity is the strongest witness. Roster rows fill
        # only keys absent from matchup and cannot overturn them when a stale
        # synthetic roster identity disagrees.
        for priority in sorted(scoped["_identity_priority"].dropna().unique()):
            candidate = scoped.loc[scoped["_identity_priority"].eq(priority)].copy()
            counts = candidate.groupby(column, dropna=False)["franchise_id"].nunique()
            ambiguous = set(counts.loc[counts.gt(1)].index.astype(str))
            candidate = candidate.loc[~candidate[column].astype(str).isin(ambiguous)]
            for key, franchise_id in (
                candidate.drop_duplicates(column)
                .set_index(column)["franchise_id"]
                .astype(str)
                .items()
            ):
                resolved.setdefault(str(key), franchise_id)
        return resolved

    by_team_key = unique_map("team_key")
    by_team_key = _separate_multi_team_owners(
        by_team_key,
        _shared_owner_rule_franchises(
            local_db, by_team_key, active_year=int(active_year), identity_rows=identity_rows,
        ),
        published_team_franchises,
    )
    by_guid = unique_map("manager_guid")
    by_team_name = unique_map("team_name")
    # Yahoo redacts both GUID and team key on some future schedule rows.  A
    # display name is safe only when the played active-season rows prove that
    # it identifies exactly one franchise; duplicate-name managers remain
    # deliberately unresolved rather than being guessed.
    by_manager = unique_map("manager")
    result = schedule.copy()
    if future_weeks:
        # Introducing future slots must not create null db_name values on
        # otherwise valid original rows. Validate the incoming scope first.
        result = _bind_provider_db_name(local_db, "schedule", result)

    active_registry_map: dict[str, str] = {}
    if local_db.table_exists("franchise_identity_registry"):
        registry = local_db.read_table("franchise_identity_registry")
        required_registry_columns = {
            "base_franchise_id", "resolved_franchise_id", "active_years",
        }
        if registry is not None and not registry.empty and required_registry_columns.issubset(registry.columns):
            registry = registry.loc[:, sorted(required_registry_columns)].copy()
            registry = registry.loc[
                registry["active_years"].map(
                    lambda value: int(active_year)
                    in {int(token) for token in re.findall(r"\d{4}", str(value))}
                )
            ]
            registry["base_franchise_id"] = (
                registry["base_franchise_id"].astype("string").str.strip()
            )
            registry["resolved_franchise_id"] = (
                registry["resolved_franchise_id"].astype("string").str.strip()
            )
            registry = registry.dropna(subset=["base_franchise_id", "resolved_franchise_id"])
            counts = registry.groupby("base_franchise_id")["resolved_franchise_id"].nunique()
            unique_bases = set(counts.loc[counts.eq(1)].index.astype(str))
            active_registry_map = (
                registry.loc[registry["base_franchise_id"].astype(str).isin(unique_bases)]
                .drop_duplicates("base_franchise_id")
                .set_index("base_franchise_id")["resolved_franchise_id"]
                .astype(str)
                .to_dict()
            )

    def apply_active_registry(series: pd.Series) -> pd.Series:
        if not active_registry_map:
            return series
        values = series.astype("string").str.strip()
        return values.map(active_registry_map).fillna(values).astype("string")

    def resolve_side(
        *,
        team_column: str,
        guid_column: str,
        team_name_column: str | None = None,
        manager_column: str | None = None,
    ) -> pd.Series:
        resolved = pd.Series(pd.NA, index=result.index, dtype="string")
        if team_column in result.columns and by_team_key:
            keys = result[team_column].astype("string").str.strip()
            resolved = keys.map(by_team_key).astype("string")
        if guid_column in result.columns and by_guid:
            guids = result[guid_column].astype("string").str.strip()
            resolved = resolved.fillna(guids.map(by_guid).astype("string"))
        if team_name_column and team_name_column in result.columns and by_team_name:
            team_names = result[team_name_column].astype("string").str.strip()
            resolved = resolved.fillna(team_names.map(by_team_name).astype("string"))
        if manager_column and manager_column in result.columns and by_manager:
            managers = result[manager_column].astype("string").str.strip()
            resolved = resolved.fillna(managers.map(by_manager).astype("string"))
        return resolved

    result["franchise_id"] = resolve_side(
        team_column="team_key",
        guid_column="manager_guid",
        team_name_column="team_name",
        manager_column="manager",
    )
    result["franchise_id"] = apply_active_registry(result["franchise_id"])
    opponent_ids = resolve_side(
        team_column="opponent_team_key",
        guid_column="opponent_guid",
    )
    # The full schedule is reciprocal. When Yahoo redacts the opponent's keys,
    # reuse the franchise already resolved on that opponent's own row for the
    # same week. This is stronger than a stale roster display-name witness and
    # remains unambiguous when one owner controls multiple teams.
    if all(column in result.columns for column in ("year", "week", "manager", "opponent")):
        reciprocal = pd.DataFrame(
            {
                "year": pd.to_numeric(result["year"], errors="coerce"),
                "week": pd.to_numeric(result["week"], errors="coerce"),
                "manager": result["manager"].astype("string").str.strip(),
                "franchise_id": result["franchise_id"].astype("string").str.strip(),
            }
        ).dropna()
        counts = reciprocal.groupby(["year", "week", "manager"])["franchise_id"].nunique()
        unique_keys = counts.loc[counts.eq(1)].index
        reciprocal = reciprocal.set_index(["year", "week", "manager"]).loc[unique_keys]
        reciprocal_map = reciprocal["franchise_id"].to_dict()
        opponent_keys = zip(
            pd.to_numeric(result["year"], errors="coerce"),
            pd.to_numeric(result["week"], errors="coerce"),
            result["opponent"].astype("string").str.strip(),
            strict=True,
        )
        counterpart_ids = pd.Series(
            [reciprocal_map.get(key, pd.NA) for key in opponent_keys],
            index=result.index,
            dtype="string",
        )
        opponent_ids = opponent_ids.fillna(counterpart_ids)
    if "opponent" in result.columns and by_manager:
        opponent_names = result["opponent"].astype("string").str.strip()
        opponent_ids = opponent_ids.fillna(opponent_names.map(by_manager).astype("string"))
    opponent_ids = apply_active_registry(opponent_ids)
    opponent_ids = _reciprocal_opponent_ids(result, opponent_ids)
    if rebind_captured_opponents and opponent_ids.isna().any():
        opponent_ids = opponent_ids.fillna(_rebind_captured_schedule_opponents(
            schedule, result, opponent_ids, active_year=active_year,
        ))
    result["opponent_franchise_id"] = opponent_ids
    if future_weeks:
        expected = {str(key).strip() for key in expected_team_keys}
        if not expected or len(expected) != len(expected_team_keys) or expected != set(by_team_key):
            raise RefreshScopeError("future schedule requires exact canonical native team inventory")
        profiles = identity_rows.copy()
        profiles["team_key"] = profiles["team_key"].astype("string").str.strip()
        profiles = profiles.loc[profiles["team_key"].isin(expected)].copy()
        profiles["franchise_id"] = profiles["team_key"].map(by_team_key).astype("string")
        profiles["franchise_id"] = apply_active_registry(profiles["franchise_id"])
        profiles = profiles.sort_values("_identity_priority", kind="stable").drop_duplicates("team_key")
        if profiles["franchise_id"].nunique() != len(expected):
            raise RefreshScopeError("future schedule native inventory has conflated franchises")
        canonical_ids = set(profiles["franchise_id"])
        future_frames = []
        for week in future_weeks:
            weekly = result.loc[pd.to_numeric(result.get("week", pd.Series(dtype=float)), errors="coerce").eq(week)].copy()
            for native_column in ("team_key", "opponent_team_key"):
                if native_column not in weekly:
                    continue
                explicit_keys = weekly[native_column].astype("string").str.strip().dropna()
                explicit_keys = set(explicit_keys) - {"", "None", "nan", "<NA>"}
                if explicit_keys - expected:
                    raise RefreshScopeError("future schedule includes a team outside the native inventory")
            # Preserve only reciprocal, uniquely identified provider pairings.
            # Redacted/missing future slots remain TBD, never inferred by name.
            pairs = list(zip(weekly["franchise_id"], weekly["opponent_franchise_id"]))
            good = [
                pd.notna(a) and pd.notna(b) and a != b and a in canonical_ids and b in canonical_ids
                and pairs.count((a, b)) == 1 and pairs.count((b, a)) == 1
                for a, b in pairs
            ]
            known = weekly.loc[good].copy()
            if known["franchise_id"].duplicated().any():
                raise RefreshScopeError("future schedule has conflicting native team pairings")
            remaining = profiles.loc[~profiles["franchise_id"].isin(known["franchise_id"])].copy()
            remaining = remaining.drop(columns="_identity_priority")
            remaining["db_name"] = str(local_db.league_name)
            remaining["year"] = int(active_year)
            remaining["week"] = week
            remaining["manager_week"] = remaining["team_key"].astype(str) + f"_{active_year}_{week}"
            remaining["opponent"] = "TBD"
            for column in ("opponent_guid", "opponent_team_key", "opponent_franchise_id", "team_points", "opponent_points", "win", "loss", "tie"):
                remaining[column] = None
            remaining["is_playoffs"] = False
            remaining["is_consolation"] = False
            remaining["is_bye_week"] = False
            for date_column in ("week_start", "week_end"):
                if date_column in weekly:
                    dates = weekly[date_column].dropna().drop_duplicates()
                    if len(dates) > 1:
                        raise RefreshScopeError("future schedule has ambiguous provider week dates")
                    if len(dates) == 1:
                        remaining[date_column] = dates.iloc[0]
            future_frames.extend((known, remaining))
        retained = result.loc[~pd.to_numeric(result.get("week", pd.Series(dtype=float)), errors="coerce").isin(future_weeks)]
        result = pd.concat([retained, *future_frames], ignore_index=True, sort=False)
    unassigned = pd.Series(False, index=result.index)
    if {"opponent", "opponent_franchise_id"} <= set(result.columns):
        opponent_labels = result["opponent"].astype("string").str.strip().str.upper()
        unassigned = (
            opponent_labels.isin({"TBD", "BYE"}) & result["opponent_franchise_id"].isna()
        )
        result.loc[unassigned, "opponent_franchise_id"] = pd.NA
    missing_team = int(result["franchise_id"].isna().sum())
    missing_opponent = int((result["opponent_franchise_id"].isna() & ~unassigned).sum())
    if missing_team or missing_opponent:
        unresolved = result["franchise_id"].isna() | (result["opponent_franchise_id"].isna() & ~unassigned)
        columns = [c for c in ("week", "manager", "team_name", "team_key", "franchise_id", "opponent",
                               "opponent_team_key", "opponent_franchise_id") if c in result.columns]
        weeks = set(result.loc[unresolved, "week"]) if "week" in result.columns else set()
        context = result.loc[result["week"].isin(weeks), columns] if weeks else result.loc[unresolved, columns]
        if gaps is not None:
            gaps.note(
                f"schedule: {missing_team} teams and {missing_opponent} opponents could not be matched "
                f"in weeks {sorted(int(week) for week in weeks if pd.notna(week))}; the stored rows stay"
            )
            if not rebind_captured_opponents:
                return result.loc[~(result["week"].isin(weeks) if weeks else unresolved)].copy()
            for column in ("franchise_id", "opponent_franchise_id"):
                if column in schedule.columns:
                    result[column] = result[column].fillna(schedule[column].astype("string"))
            return result
        raise RefreshScopeError(
            "unresolved canonical schedule identities "
            f"(teams={missing_team}, opponents={missing_opponent}); unresolved weeks: "
            + chr(10) + context.head(40).to_string(index=False)
        )
    return result


def prune_unfinalized_provider_matchups(
    local_db: Any,
    *,
    year: int,
    requested_weeks: Iterable[int],
    finalized_weeks: Iterable[int],
    platform: str,
    league_id: str,
) -> int:
    """Remove hydrated matchup rows that the provider no longer proves final.

    Refresh workers hydrate the complete league history before overlaying the
    active provider payload. A previously persisted live-week matchup must not
    survive that hydration after the current provider response classifies the
    week as unfinished. The delete is limited to one provider segment and only
    to requested weeks absent from the provider's finalized-week witness.
    """
    requested = {int(week) for week in requested_weeks}
    finalized = {int(week) for week in finalized_weeks}
    unexpected = sorted(finalized - requested)
    if unexpected:
        raise RefreshScopeError(
            f"finalized matchup weeks fall outside requested scope: {unexpected}"
        )
    unfinalized = sorted(requested - finalized)
    if not unfinalized or not local_db.table_exists("matchup"):
        return 0

    scope = pd.DataFrame(
        {
            "db_name": [str(local_db.league_name)] * len(unfinalized),
            "year": [int(year)] * len(unfinalized),
            "week": unfinalized,
            "platform": [str(platform).strip().lower()] * len(unfinalized),
            "league_id": [str(league_id)] * len(unfinalized),
        }
    )
    conn = local_db.connect()
    required = {"db_name", "year", "week", "platform", "league_id"}
    columns = {
        str(row[0])
        for row in conn.execute("DESCRIBE public.matchup").fetchall()
    }
    missing = sorted(required - columns)
    if missing:
        raise RefreshScopeError(f"matchup table is missing refresh scope columns: {missing}")

    conn.register("_unfinalized_matchup_scope", scope)
    try:
        removed = int(
            conn.execute(
                """
                SELECT COUNT(*)
                FROM public.matchup AS target
                JOIN _unfinalized_matchup_scope AS source
                  ON target.db_name = source.db_name
                 AND target.year = source.year
                 AND target.week = source.week
                 AND LOWER(TRIM(target.platform)) = source.platform
                 AND CAST(target.league_id AS VARCHAR) = source.league_id
                """
            ).fetchone()[0]
        )
        if removed:
            conn.execute(
                """
                DELETE FROM public.matchup AS target
                USING _unfinalized_matchup_scope AS source
                WHERE target.db_name = source.db_name
                  AND target.year = source.year
                  AND target.week = source.week
                  AND LOWER(TRIM(target.platform)) = source.platform
                  AND CAST(target.league_id AS VARCHAR) = source.league_id
                """
            )
        return removed
    finally:
        conn.unregister("_unfinalized_matchup_scope")


def active_refresh_publish_tables(
    source: duckdb.DuckDBPyConnection,
    *,
    server_rebuilds_career_rollups: bool = True,
    server_rebuilds_homepage_rollups: bool = False,
) -> list[str]:
    """Return locally-built tables safe to replace in an active-season refresh.

    The normal quick importer builds a current-season DuckDB.  Its tables
    with an active-season cadence are safe to replace at ``(db_name, year)``;
    whole-league rollups (career, homepage, aliases, and settings) must stay
    out of a weekly bundle unless they were rebuilt from full history.
    """
    from multi_league.core.delta_publish import CADENCE_ACTIVE_SEASON, canonical_table_registry
    from multi_league.transformations.aggregation.aggregation_utils import (
        COMPLETE_CHAIN_SEASON_ROLLUP_TABLES,
        HOMEPAGE_ROLLUP_TABLES,
    )

    if server_rebuilds_homepage_rollups and not server_rebuilds_career_rollups:
        raise ValueError("Server homepage rebuilding requires server career rebuilding")

    registry = canonical_table_registry()
    # Frontend-owned configuration is an enrichment input, not active-season
    # provider output.  Weekly workers hydrate keeper_config so a quick rebuild
    # respects the user's rules, but must never publish an empty/current-year
    # partition that could replace those rules.  Yahoo's renewal chain is added
    # explicitly by its worker only when a legacy context needs backfilling.
    excluded_config_tables = {"keeper_config", "league_context", "league_rules", "manager_overrides", "standings_config"}
    rebuilt_rollups = {
        "franchise_identity_audit",
        "franchise_identity_registry",
        "homepage_current_standings",
        "homepage_league_summary",
        "homepage_manager_profiles",
        "homepage_manager_rankings",
        "homepage_top_rivalries",
    }
    if server_rebuilds_homepage_rollups:
        rebuilt_rollups -= set(HOMEPAGE_ROLLUP_TABLES)
        # The server rebuilds these from the just-merged full chain in the same Fly
        # transaction. Uploading scratch copies first is duplicate work and
        # briefly writes values that the server immediately replaces.
        excluded_config_tables |= set(COMPLETE_CHAIN_SEASON_ROLLUP_TABLES)
    available = {
        str(row[0])
        for row in source.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
            """
        ).fetchall()
    }
    return sorted(
        table
        for table, spec in registry.items()
        if (
            table in available
            and table not in excluded_config_tables
            and (
                str(spec["cadence_class"]) == CADENCE_ACTIVE_SEASON
                or table in rebuilt_rollups
            )
        )
    )


def replace_active_season_draft(
    local_db: Any,
    provider_draft: pd.DataFrame | None,
    *,
    year: int,
    platform: str,
    league_id: str,
) -> int:
    """Replace one active draft year from a complete provider payload.

    A provider's complete draft is authoritative for its league/year.  It
    must replace that local partition rather than merge by draft identity:
    older imports may have used a malformed provider ``draft_id`` and would
    otherwise remain beside the corrected rows.  Empty payloads deliberately
    do nothing so an unsuccessful fetch cannot erase retained history.
    """
    if provider_draft is None or provider_draft.empty:
        return 0

    from multi_league.core.league_update_ownership import (
        overlay_provider_columns,
        table_ownership,
    )

    normalized = local_db._normalize_table_frame(
        "draft",
        provider_draft,
        platform=platform,
        league_id=league_id,
        log_context="authoritative provider draft",
    )
    normalized = _bind_provider_db_name(local_db, "draft", normalized)
    existing = (
        local_db.read_table("draft")
        if local_db.table_exists("draft")
        else pd.DataFrame(columns=list(table_ownership("draft").classified_columns))
    )
    protected = overlay_provider_columns(existing, normalized, table_ownership("draft"))
    local_db.save_table(
        "draft",
        protected,
        year=int(year),
        platform=platform,
        league_id=str(league_id),
    )
    return int(len(protected))


def retained_draft_from_captured_revision(
    local_db: Any, *, plan: Any, platform: str, year: int, league_id: str,
    key_columns: tuple[str, ...],
) -> pd.DataFrame | None:
    """Reuse an already published draft only for the identical captured source.

    No plan, changed chain/resource, missing picks or invalid identities use
    the existing authoritative fetch. This is not a provider-error fallback.
    """
    from multi_league.core.league_update_plan import PersistedRefreshPlan, active_provider_league_id

    if not isinstance(plan, PersistedRefreshPlan) or not plan.published_manifest_digest:
        return None
    observed, published = plan.observed_manifest, plan.published_manifest
    if any(
        source.database_name != str(local_db.league_name) or source.active_season != int(year)
        for source in (observed, published)
    ):
        return None
    if any(active_provider_league_id(source, provider=platform) != str(league_id) for source in (observed, published)):
        return None
    revisions = [
        [row for row in source.provider_revisions if (row.provider, row.resource, row.scope) == (platform, "draft", str(year))]
        for source in (observed, published)
    ]
    if any(len(rows) != 1 for rows in revisions):
        return None
    current, previous = revisions[0][0], revisions[1][0]
    if current != previous or current.status != "ok" or not current.revision or current.observed_count is None:
        return None
    if not local_db.table_exists("draft"):
        return None
    draft = local_db.read_table("draft", year=year)
    if draft is None or draft.empty or not {"year", *key_columns} <= set(draft.columns):
        return None
    if not pd.to_numeric(draft["year"], errors="coerce").eq(year).all():
        return None
    if "db_name" in draft and not draft["db_name"].eq(str(local_db.league_name)).all():
        return None
    if "platform" in draft and not draft["platform"].eq(platform).all():
        return None
    league_columns = [column for column in ("league_id", "league_key") if column in draft]
    if not league_columns or any(not draft[column].map(_canonical_draft_key_value).eq(str(league_id)).all() for column in league_columns):
        return None
    if current.observed_count is not None and len(draft) != current.observed_count:
        return None
    try:
        if not provider_draft_manifest_matches(draft, draft, key_columns=key_columns):
            return None
    except RefreshScopeError:
        return None
    return draft


def needs_active_season_draft_fetch(
    local_db: Any,
    *,
    platform: str | None = None,
    provider_manifest: pd.DataFrame | None = None,
    manifest_key_columns: tuple[str, ...] = (),
    year: int | None = None,
) -> bool:
    """Whether a weekly worker still needs the one-time active-season draft.

    Weekly workers hydrate only the active season.  Once that scope already
    has draft rows, the provider's completed draft cannot change and fetching
    it again adds latency without changing the quick rebuild input. Yahoo is
    the exception: its historic draft payload may have rows without Yahoo
    player IDs, which cannot be resolved downstream until the one bulk
    ``draftresults/players`` request is made.
    """
    if not local_db.table_exists("draft"):
        return True
    if year is not None:
        try:
            active_draft = local_db.read_table("draft", year=year)
        except (AttributeError, duckdb.Error):
            return True
        if active_draft.empty:
            return True
    elif int(local_db.row_count("draft") or 0) == 0:
        return True

    if provider_manifest is not None:
        if provider_manifest.empty:
            raise RefreshScopeError("provider draft manifest is empty; cannot prove hydrated draft completeness")
        if not manifest_key_columns:
            raise ValueError("provider draft manifest requires identity columns")
        try:
            hydrated = active_draft if year is not None else local_db.read_table("draft")
        except (AttributeError, duckdb.Error):
            return True
        if missing_provider_draft_keys(
            hydrated,
            provider_manifest,
            key_columns=manifest_key_columns,
        ):
            return True
        if not provider_draft_manifest_matches(
            hydrated,
            provider_manifest,
            key_columns=manifest_key_columns,
        ):
            return True

    if str(platform or "").strip().lower() != "yahoo":
        return False

    try:
        draft = local_db.read_table("draft")
    except (AttributeError, duckdb.Error):
        return False
    if draft.empty or "yahoo_player_id" not in draft.columns:
        return True
    relevant = draft
    if "player" in draft.columns:
        names = draft["player"].astype(str).str.strip().str.lower()
        relevant = draft.loc[~names.isin({"", "unknown", "n/a"})].copy()
    if relevant.empty:
        return False
    ids = relevant["yahoo_player_id"]
    return bool((ids.isna() | (ids.astype(str).str.strip() == "")).any())


def _canonical_draft_key_value(value: object) -> str:
    """Normalize provider identity values without treating ``3`` and ``3.0`` differently."""
    if value is None or pd.isna(value):
        return ""
    text = str(value).strip()
    if re.fullmatch(r"[+-]?\d+\.0+", text):
        return text.split(".", 1)[0]
    return text


def missing_provider_draft_keys(
    hydrated: pd.DataFrame,
    provider: pd.DataFrame,
    *,
    key_columns: tuple[str, ...],
) -> set[tuple[str, ...]]:
    """Return canonical provider draft identities absent from hydrated source rows.

    A completed draft is immutable, but a prior partial fetch can leave a
    nonempty local table missing one or more picks.  The adapters supply a
    cheap provider manifest and use this exact difference to decide whether a
    full draft refetch is necessary.  Blank local key values are intentionally
    excluded, which makes them a repairable missing identity rather than a
    false match.
    """
    columns = tuple(str(column) for column in key_columns)
    if not columns:
        raise ValueError("draft manifest requires at least one key column")
    missing_provider_columns = [column for column in columns if column not in provider.columns]
    if missing_provider_columns:
        raise ValueError("provider draft manifest is missing key columns: " + ", ".join(missing_provider_columns))
    missing_hydrated_columns = [column for column in columns if column not in hydrated.columns]
    if missing_hydrated_columns:
        return {
            tuple(_canonical_draft_key_value(row[column]) for column in columns)
            for _, row in provider.iterrows()
            if all(_canonical_draft_key_value(row[column]) for column in columns)
        }

    def keys(frame: pd.DataFrame) -> set[tuple[str, ...]]:
        return {
            key
            for key in (
                tuple(_canonical_draft_key_value(row[column]) for column in columns)
                for _, row in frame.iterrows()
            )
            if all(key)
        }

    return keys(provider) - keys(hydrated)


def provider_draft_manifest_matches(
    hydrated: pd.DataFrame,
    provider: pd.DataFrame,
    *,
    key_columns: tuple[str, ...],
) -> bool:
    """Whether local draft identities exactly match a complete provider manifest.

    Provider drafts are immutable.  A local key set that has extra rows or
    duplicate keys is therefore just as invalid as one missing a provider
    pick: it usually means a legacy draft ID or partial recovery remains in
    the active-year partition.  The caller must fetch the authoritative
    draft and replace that partition in each of those cases.
    """
    columns = tuple(str(column) for column in key_columns)
    if not columns:
        raise ValueError("draft manifest requires at least one key column")
    missing_provider_columns = [column for column in columns if column not in provider.columns]
    if missing_provider_columns:
        raise ValueError("provider draft manifest is missing key columns: " + ", ".join(missing_provider_columns))
    if any(column not in hydrated.columns for column in columns):
        return False

    def keys(frame: pd.DataFrame) -> list[tuple[str, ...]]:
        return [tuple(_canonical_draft_key_value(row[column]) for column in columns) for _, row in frame.iterrows()]

    provider_keys = keys(provider)
    if not provider_keys or any(not all(key) for key in provider_keys):
        raise RefreshScopeError("provider draft manifest contains blank identity values")
    if len(provider_keys) != len(set(provider_keys)):
        raise RefreshScopeError("provider draft manifest contains duplicate identities")

    hydrated_keys = keys(hydrated)
    return (
        len(hydrated_keys) == len(provider_keys)
        and len(hydrated_keys) == len(set(hydrated_keys))
        and set(hydrated_keys) == set(provider_keys)
    )


def assert_authoritative_draft_refetch(
    fetched: pd.DataFrame | None,
    provider_manifest: pd.DataFrame,
    *,
    key_columns: tuple[str, ...],
    confirmed_no_draft: bool = False,
) -> bool:
    """Admit a full draft refetch only when its pick keys match the provider witness.

    Returns false solely for a provider-confirmed season without any draft.
    A failed or partial fetch must not leave a stale hydrated partition looking
    publishable.
    """
    if provider_manifest is None:
        raise RefreshScopeError("authoritative draft has no provider pick manifest")
    if provider_manifest.empty:
        if confirmed_no_draft and (fetched is None or fetched.empty):
            return False
        raise RefreshScopeError("authoritative draft no-draft status is unconfirmed")
    if fetched is None or fetched.empty:
        raise RefreshScopeError("authoritative draft refetch returned no completed picks")
    try:
        matches = provider_draft_manifest_matches(
            fetched, provider_manifest, key_columns=key_columns
        )
    except ValueError as exc:
        raise RefreshScopeError("authoritative draft refetch lacks pick identities") from exc
    if not matches:
        raise RefreshScopeError("authoritative draft refetch has incomplete pick identities")
    return True


def refresh_authoritative_draft_partition(
    local_db: Any,
    *,
    provider_manifest: pd.DataFrame,
    key_columns: tuple[str, ...],
    fetch_full: Callable[[], pd.DataFrame | None],
    year: int,
    platform: str,
    league_id: str,
    confirmed_no_draft: bool = False,
) -> int:
    """Reuse the quick draft fetch/replacement only after exact-key admission."""
    if provider_manifest.empty and confirmed_no_draft:
        active_draft = (
            local_db.read_table("draft", year=year)
            if local_db.table_exists("draft") else pd.DataFrame()
        )
        if not active_draft.empty:
            raise RefreshScopeError("provider-confirmed no-draft season has retained active picks")
        return 0
    if not needs_active_season_draft_fetch(
        local_db,
        platform=platform,
        provider_manifest=provider_manifest,
        manifest_key_columns=key_columns,
        year=year,
    ):
        return 0
    fetched = fetch_full()
    if not assert_authoritative_draft_refetch(
        fetched,
        provider_manifest,
        key_columns=key_columns,
        confirmed_no_draft=confirmed_no_draft,
    ):
        return 0
    return replace_active_season_draft(
        local_db,
        fetched,
        year=year,
        platform=platform,
        league_id=league_id,
    )


def stage_refresh_partitions(
    source: Any,
    *,
    db_name: str,
    active_year: int,
    tables: Iterable[str] | None = None,
) -> duckdb.DuckDBPyConnection:
    """Copy exactly one league's publishable refresh scope into a new stage.

    ``active_season`` tables carry the complete recomputed current season;
    ``league_rollup`` tables carry the complete refreshed league rollup.  The
    returned connection is intentionally separate from the local build so the
    fleet-publish manifest cannot accidentally include prior seasons, scratch
    tables, or another league.
    """
    from multi_league.core.delta_publish import CADENCE_ACTIVE_SEASON, canonical_table_registry, qident

    registry = canonical_table_registry()
    requested = list(tables) if tables is not None else sorted(registry)
    unknown = sorted(set(requested) - set(registry))
    if unknown:
        raise RefreshScopeError("Unknown canonical refresh table(s): " + ", ".join(unknown))

    available = {
        str(row[0])
        for row in source.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
            """
        ).fetchall()
    }
    # Validation-only Yahoo calendar: live transactions precede final matchup
    # rows. Keep its exact scoped provider dates, but never add it to the manifest.
    from multi_league.core.transaction_periods import YAHOO_TRANSACTION_WINDOWS

    if "transactions" in requested and YAHOO_TRANSACTION_WINDOWS in available:
        requested.append(YAHOO_TRANSACTION_WINDOWS)
    stage = duckdb.connect(":memory:")
    stage.execute("CREATE SCHEMA public")
    try:
        for table in requested:
            if table not in available:
                continue
            spec = registry.get(table)
            table_ref = f"public.{qident(table)}"
            if table == YAHOO_TRANSACTION_WINDOWS or str(spec["cadence_class"]) == CADENCE_ACTIVE_SEASON:
                frame = source.execute(
                    f"SELECT * FROM {table_ref} WHERE db_name = ? AND year = ?",
                    [db_name, int(active_year)],
                ).fetchdf()
            else:
                frame = source.execute(
                    f"SELECT * FROM {table_ref} WHERE db_name = ?",
                    [db_name],
                ).fetchdf()
            stage.register("__refresh_source", frame)
            try:
                stage.execute(f"CREATE TABLE public.{qident(table)} AS SELECT * FROM __refresh_source")
            finally:
                stage.unregister("__refresh_source")
    except Exception:
        stage.close()
        raise
    return stage
