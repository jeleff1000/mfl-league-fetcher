"""Column ownership and preservation gates for active-season refreshes."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
import json
from numbers import Real
from time import perf_counter
from typing import Any

import numpy as np
import pandas as pd
from pandas.api.types import infer_dtype, is_bool_dtype, is_numeric_dtype


class OwnershipContractError(RuntimeError):
    """A publishable table or column has no declared refresh owner."""


class PreservationError(RuntimeError):
    """A refresh would erase history or user-owned configuration."""


class ValueErasedError(PreservationError):
    """A recomputed value is blank or smaller than before: noted, the refresh goes on."""


@dataclass(frozen=True, slots=True)
class TableOwnership:
    table_name: str
    key_columns: tuple[str, ...]
    provider_owned_columns: frozenset[str]
    derived_columns: frozenset[str]
    user_owned_columns: frozenset[str]

    @property
    def classified_columns(self) -> frozenset[str]:
        return self.provider_owned_columns | self.derived_columns | self.user_owned_columns


# Written for every game row by populate_sim_derived_matchup_columns after the
# refresh sims. NULL there is a real answer (week 1 with no projections has no
# pre-game input), so neither the restore step nor the erasure gate may treat a
# recomputed NULL as lost enrichment.
SIM_RECOMPUTED_MATCHUP_COLUMNS = frozenset({
    "expected_spread", "expected_odds", "win_probability", "underdog_wins",
    "favorite_losses", "win_vs_spread", "lose_vs_spread",
})
_RECOMPUTED_NULLABLE_COLUMNS = {"matchup": SIM_RECOMPUTED_MATCHUP_COLUMNS}

_USER_TABLES = {
    "keeper_config",
    "league_context",
    "league_rules",
    "manager_overrides",
    "standings_config",
}

PRESERVATION_WITNESS_TABLES = (
    "draft",
    "draft_manager_career",
    "draft_player_career",
    "franchise_identity_audit",
    "franchise_identity_registry",
    "homepage_current_standings",
    "homepage_league_summary",
    "homepage_manager_profiles",
    "homepage_manager_rankings",
    "homepage_top_rivalries",
    "keeper_config",
    "league_context",
    "league_rules",
    "league_settings",
    "manager_overrides",
    "matchup",
    "matchup_career",
    "matchup_h2h_career",
    "player_fantasy",
    "player_fantasy_career",
    "player_fantasy_career_all",
    "schedule",
    "standings_config",
    "transactions",
    "transaction_manager_career",
    "transaction_player_career",
)

_KEY_COLUMNS: dict[str, tuple[str, ...]] = {
    "player_fantasy": ("db_name", "player_week"),
    "matchup": ("db_name", "manager_week"),
    "draft": ("db_name", "year", "draft_id", "round", "pick"),
    "transactions": ("db_name", "transaction_id", "transaction_sequence"),
    "schedule": ("db_name", "manager_week"),
    "league_settings": ("db_name", "year"),
}

# Older imports can contain a manual historical finish row with no provider
# ``manager_week`` value.  That row still has a stable matchup identity and
# must remain protected by an active-season refresh.
_MATCHUP_PRESERVATION_FALLBACK_KEYS = (
    "db_name", "year", "week", "manager", "team_name", "opponent",
)

_SOURCE_SCHEMAS: dict[str, tuple[str, str]] = {
    "player_fantasy": ("multi_league.core.canonical_player", "PLAYER_FANTASY_SCHEMA"),
    "matchup": ("multi_league.core.canonical_matchup", "MATCHUP_SCHEMA"),
    "draft": ("multi_league.core.canonical_draft", "DRAFT_SCHEMA"),
    "transactions": ("multi_league.core.canonical_transaction", "TRANSACTION_SCHEMA"),
}

_SOURCE_FACT_TABLES = frozenset({
    "draft",
    "league_settings",
    "matchup",
    "player_fantasy",
    "schedule",
    "transactions",
})

# These values are sourced directly from the finalized weekly OPS row. A
# rostered player with no finalized NFL stat row legitimately has no rank or
# NFL PPG for that week; all other derived fields remain preservation-gated.
_OPS_BACKED_PLAYER_RANK_COLUMNS = frozenset({
    "position_rank",
    "position_week_rank",
    "position_season_rank",
    "position_alltime_rank",
    "flex_week_rank",
    "flex_season_rank",
    "flex_alltime_rank",
    "sflex_week_rank",
    "sflex_season_rank",
    "sflex_alltime_rank",
    "season_ppg",
    "alltime_ppg",
})

# These recognized NFL positions have no precomputed fantasy position-rank
# family. Legacy local RANK() windows assigned them misleading all-time ranks.
# Unknown/blank positions are deliberately NOT covered by this exception.
_NFL_POSITIONS_WITHOUT_ALLTIME_RANK = frozenset({"P", "LS", "OL", "C", "G", "T", "OG", "OT"})

# Source witnesses use the established exact canonical comparison until a
# faster implementation is proven semantically identical against live mixed
# historical frames. A refresh must never trade its preservation gate for
# speed.
_FAST_SOURCE_FINGERPRINT_TABLES = frozenset()

# Fly serializes timestamps in JSON without trailing fractional zeroes, while
# DuckDB reads the same values back as Timestamp objects at microsecond
# precision. These are system metadata fields on frontend-owned settings, not
# user-entered text, so compare their instants rather than their transport
# spelling.
_CONFIGURATION_TIMESTAMP_COLUMNS = frozenset({"created_at", "updated_at", "applied_at"})

_CAREER_IDENTITIES: dict[str, tuple[str, ...]] = {
    "draft_manager_career": ("franchise_id", "manager", "draft_category"),
    "draft_player_career": ("player", "position", "draft_category"),
    "matchup_career": ("franchise_id", "manager"),
    "matchup_h2h_career": ("franchise_id", "opponent_franchise_id", "manager", "opponent"),
    "player_fantasy_career": ("NFL_player_id",),
    "player_fantasy_career_all": ("NFL_player_id",),
    "transaction_manager_career": ("franchise_id", "manager"),
    "transaction_player_career": ("player", "position"),
}

_HOMEPAGE_IDENTITIES: dict[str, tuple[str, ...]] = {
    # Current standings, manager profiles, and top rivalries are deliberately
    # rebuilt from the active roster and current scores.  They can legitimately
    # add/drop rows when a manager leaves or the top-N set changes; derived
    # output-health validates the rebuilt result instead of freezing it.
    "homepage_league_summary": ("db_name",),
    "homepage_manager_rankings": ("franchise_id", "manager"),
}

_MONOTONIC_COLUMNS: dict[str, tuple[str, ...]] = {
    "draft_manager_career": ("years_active", "total_picks"),
    "draft_player_career": ("times_drafted",),
    "matchup_career": ("seasons", "games"),
    "matchup_h2h_career": ("games",),
    "player_fantasy_career": ("years_active", "games_rostered"),
    "player_fantasy_career_all": ("years_active", "games_rostered"),
    "transaction_manager_career": ("seasons", "total_moves"),
    "transaction_player_career": ("years_active",),
}


def _source_schema_owners(table_name: str) -> tuple[frozenset[str], frozenset[str]]:
    """Read raw/derived ownership from the canonical DDL declaration."""
    import importlib

    module_name, attribute = _SOURCE_SCHEMAS[table_name]
    schema = getattr(importlib.import_module(module_name), attribute)
    allowed = {"api", "enrichment", "join_key", "sim", "sql", "system"}
    unknown_tags = sorted({str(owner) for _, _, owner in schema} - allowed)
    if unknown_tags:
        raise OwnershipContractError(
            f"{table_name} canonical schema has unknown ownership tags: {unknown_tags}"
        )
    provider = frozenset(
        str(column)
        for column, _, owner in schema
        if owner in {"api", "join_key", "system"}
    )
    derived = frozenset(
        str(column)
        for column, _, owner in schema
        if owner in {"enrichment", "sim", "sql"}
    )
    return provider, derived


def table_ownership(table_name: str) -> TableOwnership:
    """Return a complete ownership contract for one canonical publish table."""
    from multi_league.core.delta_publish import canonical_table_registry

    registry = canonical_table_registry()
    if table_name not in registry:
        raise OwnershipContractError(f"unregistered publish table: {table_name}")
    columns = frozenset(str(column) for column in registry[table_name]["columns"])
    keys = _KEY_COLUMNS.get(table_name, ("db_name",))
    missing_keys = sorted(set(keys) - columns)
    if missing_keys:
        raise OwnershipContractError(
            f"{table_name} ownership key is missing canonical columns: {missing_keys}"
        )

    if table_name in _USER_TABLES:
        provider = frozenset()
        user = columns
    elif table_name in {"league_settings", "schedule"}:
        provider = columns
        derived = frozenset()
        user = frozenset()
    elif table_name in _SOURCE_SCHEMAS:
        provider, derived = _source_schema_owners(table_name)
        provider &= columns
        derived &= columns
        if table_name == "player_fantasy":
            # Provider roster rows do not carry the canonical NFL join key.
            # It is mapped/rebuilt by enrichment and must survive an omitted
            # field on a narrow refresh, not be treated as provider-owned.
            provider -= {"player_week", "NFL_player_id"}
            derived |= {"player_week", "NFL_player_id"}
        user = frozenset()
    else:
        provider = frozenset()
        derived = columns
        user = frozenset()
    if table_name in _USER_TABLES:
        derived = frozenset()
    contract = TableOwnership(table_name, keys, provider, derived, user)
    if contract.classified_columns != columns:
        raise OwnershipContractError(f"{table_name} has unclassified publishable columns")
    return contract


def assert_publish_table_ownership(table_names: list[str]) -> dict[str, int]:
    """Fail bundle construction unless every table has a complete contract."""
    contracts = [table_ownership(table_name) for table_name in sorted(set(table_names))]
    return {
        "tables": len(contracts),
        "columns": sum(len(contract.classified_columns) for contract in contracts),
    }


def overlay_provider_columns(
    existing: pd.DataFrame,
    incoming: pd.DataFrame,
    contract: TableOwnership,
) -> pd.DataFrame:
    """Apply provider fields while carrying protected values only by exact key."""
    missing_keys = sorted(set(contract.key_columns) - set(incoming.columns))
    if missing_keys:
        raise OwnershipContractError(
            f"{contract.table_name} provider payload is missing ownership keys: {missing_keys}"
        )
    unknown = sorted(set(incoming.columns) - contract.classified_columns)
    if unknown:
        raise OwnershipContractError(
            f"{contract.table_name} provider payload has unclassified columns: {unknown}"
        )
    if incoming.duplicated(list(contract.key_columns), keep=False).any():
        raise OwnershipContractError(f"{contract.table_name} provider payload has duplicate ownership keys")

    protected = sorted(
        (contract.derived_columns | contract.user_owned_columns) - set(contract.key_columns)
    )
    if not protected:
        # Fully provider-owned rows are replaced by the validated incoming
        # partition. Stale duplicates in the disposable hydrated snapshot
        # carry nothing that needs preservation and must not block repair.
        return incoming.copy()
    available = [column for column in protected if column in existing.columns]
    old = existing.loc[:, [*contract.key_columns, *available]].copy()
    # Historical provider exports can retain a few bye/placeholder rows with
    # no ownership identity at all. They cannot match an incoming canonical
    # provider row, so they must not make the preservation join ambiguous.
    # Nonblank keys remain strictly one-to-one and still fail closed below.
    complete_key = pd.Series(True, index=old.index)
    for column in contract.key_columns:
        values = old[column]
        complete_key &= values.notna() & ~values.astype(str).str.strip().str.lower().isin(
            {"", "none", "nan", "<na>"}
        )
    old = old.loc[complete_key].copy()
    if old.duplicated(list(contract.key_columns), keep=False).any():
        raise OwnershipContractError(f"{contract.table_name} existing rows have duplicate ownership keys")
    old = old.rename(columns={column: f"__preserved_{column}" for column in available})
    result = incoming.copy().merge(
        old,
        on=list(contract.key_columns),
        how="left",
        validate="one_to_one",
    )
    protected_values = pd.DataFrame(
        {
            column: (
                result[f"__preserved_{column}"]
                if f"__preserved_{column}" in result.columns
                else pd.Series(pd.NA, index=result.index, dtype="object")
            )
            for column in protected
        },
        index=result.index,
    )
    provider_result = result.drop(
        columns=[
            column
            for column in result.columns
            if column in protected or column.startswith("__preserved_")
        ]
    )
    return pd.concat([provider_result, protected_values], axis=1)


def restore_active_derived_source_values(
    local_db: Any,
    source_frames: dict[str, pd.DataFrame],
    *,
    active_year: int,
    authoritative_columns: dict[str, frozenset[str]] | None = None,
) -> dict[str, dict[str, int]]:
    """Restore a prior active derived value only when recomputation erased it.

    ``authoritative_columns`` names columns per table whose recomputed value,
    NULL included, is final for this run (e.g. the sim-derived matchup columns
    once the refresh simulations ran): those are never restored.

    A player can remain rostered while having no current-week OPS fact (for
    example an injured player).  The provider row is still authoritative, but
    a quick recomputation must not turn its previously valid career/all-time
    derived values into NULL.  Restrict restoration to exact canonical source
    keys in the active year; a freshly recomputed non-null value always wins.
    """
    restored: dict[str, dict[str, int]] = {}
    for table_name in sorted(_SOURCE_SCHEMAS & source_frames.keys()):
        source = source_frames[table_name]
        if source.empty or "year" not in source.columns or not local_db.table_exists(table_name):
            continue
        years = pd.to_numeric(source["year"], errors="coerce")
        source_active = source.loc[years.eq(int(active_year))].copy()
        if source_active.empty:
            continue

        contract = table_ownership(table_name)
        keys = list(contract.key_columns)
        if any(column not in source_active.columns for column in keys):
            raise PreservationError(f"active source identity is unavailable in {table_name}: {keys}")
        if source_active.duplicated(keys, keep=False).any():
            raise PreservationError(f"duplicate active source identity in {table_name}: {keys}")

        conn = local_db.connect()
        target_columns = {
            str(column)
            for column, *_ in conn.execute(f'DESCRIBE public."{table_name}"').fetchall()
        }
        derived = sorted(
            (contract.derived_columns & set(source_active.columns) & target_columns)
            - set((authoritative_columns or {}).get(table_name, ()))
        )
        if not derived:
            continue

        source_relation = f"__restore_active_{table_name}"
        conn.register(source_relation, source_active.loc[:, [*keys, *derived]])
        try:
            join = " AND ".join(
                f'target."{column}" = source."{column}"'
                for column in keys
            )
            count_expressions = ", ".join(
                f'''COALESCE(SUM(CASE
                        WHEN target."{column}" IS NULL AND source."{column}" IS NOT NULL
                        THEN 1 ELSE 0 END), 0)::BIGINT AS "restore_{index}"'''
                for index, column in enumerate(derived)
            )
            counts = conn.execute(
                f'''SELECT {count_expressions}
                    FROM public."{table_name}" AS target
                    JOIN {source_relation} AS source ON {join}
                    WHERE target.year = ?''',
                [int(active_year)],
            ).fetchone()
            restored_columns = {
                column: int(count or 0)
                for column, count in zip(derived, counts, strict=True)
                if int(count or 0) > 0
            }
            if restored_columns:
                assignments = ", ".join(
                    f'"{column}" = COALESCE(target."{column}", source."{column}")'
                    for column in restored_columns
                )
                missing = " OR ".join(
                    f'(target."{column}" IS NULL AND source."{column}" IS NOT NULL)'
                    for column in restored_columns
                )
                conn.execute(
                    f'''UPDATE public."{table_name}" AS target
                        SET {assignments}
                        FROM {source_relation} AS source
                        WHERE {join}
                          AND target.year = ?
                          AND ({missing})''',
                    [int(active_year)],
                )
            if restored_columns:
                restored[table_name] = restored_columns
        finally:
            conn.unregister(source_relation)
    return restored


def _frame_fingerprint(frame: pd.DataFrame) -> str:
    """Return an order-independent canonical witness fingerprint.

    Fly may represent integral values as floats while local DuckDB exposes
    nullable integers. Normalize numeric columns first, then use four
    independent vectorized row hashes. This preserves the old dtype-tolerant,
    row-order-independent witness contract without serializing every cell in
    Python during a narrow weekly update.
    """
    columns = sorted(frame.columns)
    normalized: dict[str, pd.Series] = {}
    for column in columns:
        values = frame[column]
        present = values.notna()
        value_kind = infer_dtype(values.loc[present], skipna=True) if present.any() else "empty"
        numeric_values: pd.Series | None = None
        if not is_bool_dtype(values) and value_kind != "boolean":
            try:
                candidate = pd.to_numeric(values, errors="coerce")
            except (TypeError, ValueError):
                candidate = None
            if candidate is not None and (not present.any() or candidate.notna().eq(present).all()):
                numeric_values = candidate.astype("Float64")
        if numeric_values is not None:
            normalized[column] = numeric_values
        elif not present.any():
            normalized[column] = pd.Series("<NULL>", index=values.index, dtype="string")
        else:
            # Source fact tables are scalar, but preserve the previous
            # stringification behavior for any future structured field.
            if values.dtype == object and values.map(
                lambda value: isinstance(value, (dict, list, tuple, set))
            ).any():
                normalized[column] = values.map(
                    lambda value: "<NULL>" if _is_null_preservation_value(value) else str(value)
                ).astype("string")
            else:
                normalized[column] = values.astype("string").fillna("<NULL>")
    canonical = pd.DataFrame(normalized, columns=columns)
    hash_keys = (
        "0123456789abcdef",
        "fedcba9876543210",
        "0011223344556677",
        "8899aabbccddeeff",
    )
    row_hashes = np.column_stack(
        [
            pd.util.hash_pandas_object(
                canonical,
                index=False,
                hash_key=hash_key,
                categorize=True,
            ).to_numpy(dtype="uint64")
            for hash_key in hash_keys
        ]
    )
    if len(row_hashes):
        order = np.lexsort(tuple(row_hashes[:, index] for index in range(row_hashes.shape[1] - 1, -1, -1)))
        row_hashes = row_hashes[order]
    digest = sha256()
    digest.update(json.dumps(columns, separators=(",", ":")).encode("utf-8"))
    digest.update(row_hashes.astype("<u8", copy=False).tobytes())
    return digest.hexdigest()


def _configuration_frame_fingerprint(frame: pd.DataFrame) -> str:
    """Preserve the established exact comparison for small user-owned tables.

    These frames may contain provider-specific mixed objects (notably keeper
    values). They are tiny, so retaining the prior scalar canonicalization is
    safer than broadening the fast source-fact normalization contract.
    """
    def canonical_value(value: Any, *, timestamp_column: bool) -> str:
        if value is None or value is pd.NA:
            return "<NULL>"
        try:
            if bool(pd.isna(value)):
                return "<NULL>"
        except (TypeError, ValueError):
            pass
        if timestamp_column:
            try:
                timestamp = pd.Timestamp(value)
                if pd.notna(timestamp):
                    if timestamp.tzinfo is not None:
                        timestamp = timestamp.tz_convert("UTC")
                        suffix = "+00:00"
                    else:
                        suffix = ""
                    base = timestamp.strftime("%Y-%m-%d %H:%M:%S")
                    if timestamp.microsecond:
                        return f"{base}.{timestamp.microsecond:06d}".rstrip("0") + suffix
                    return base + suffix
            except (TypeError, ValueError, OverflowError):
                pass
        if isinstance(value, Real) and not isinstance(value, bool):
            numeric = float(value)
            if numeric.is_integer():
                return str(int(numeric))
            return format(numeric, ".17g")
        return str(value)

    normalized = pd.DataFrame(
        {
            column: frame[column].map(
                lambda value, is_timestamp=column in _CONFIGURATION_TIMESTAMP_COLUMNS: canonical_value(
                    value,
                    timestamp_column=is_timestamp,
                )
            )
            for column in frame.columns
        },
        index=frame.index,
    ).sort_index(axis=1)
    records = normalized.to_dict("records")
    records.sort(key=lambda row: json.dumps(row, sort_keys=True, separators=(",", ":")))
    return json.dumps(records, sort_keys=True, separators=(",", ":"))


def _source_witness_fingerprint(table_name: str, frame: pd.DataFrame) -> str:
    if table_name in _FAST_SOURCE_FINGERPRINT_TABLES:
        return _frame_fingerprint(frame)
    return _configuration_frame_fingerprint(frame)


def _identity_columns(
    old: pd.DataFrame,
    new: pd.DataFrame,
    candidates: tuple[str, ...],
) -> list[str]:
    """Choose the first stable identity, plus any declared disambiguators."""
    available = [column for column in candidates if column in old.columns and column in new.columns]
    if not available:
        return []
    first = available[0]
    if first.startswith("franchise_id") and old[first].notna().any():
        # Head-to-head and rivalry rollups are identified by a *pair* of
        # franchises.  Keeping only the first ID conflates every opponent of
        # the same manager and makes a legitimate career table look corrupt.
        return [column for column in available if "franchise_id" in column]
    return available


def _is_null_preservation_value(value: Any) -> bool:
    """Treat decoded JSON arrays/objects as present values, not boolean arrays."""
    if value is None or value is pd.NA:
        return True
    if isinstance(value, (dict, list, tuple, set)):
        return False
    try:
        missing = pd.isna(value)
    except (TypeError, ValueError):
        return False
    # ``pd.isna`` returns an array for structured JSON values.  The container
    # itself is a preserved non-null value; only a scalar missing marker means
    # this field was erased.
    if hasattr(missing, "__len__"):
        return False
    return bool(missing)


def _assert_rows_and_values_preserved(
    table_name: str,
    old: pd.DataFrame,
    new: pd.DataFrame,
    *,
    identity_candidates: tuple[str, ...],
    monotonic_columns: tuple[str, ...] = (),
) -> None:
    if old.empty:
        return
    if new.empty:
        raise PreservationError(f"preserved output disappeared in {table_name}")
    identity = _identity_columns(old, new, identity_candidates)
    if not identity:
        raise PreservationError(f"preservation identity is unavailable in {table_name}")
    old_index = old.set_index(identity, drop=False)
    new_index = new.set_index(identity, drop=False)
    if old_index.index.has_duplicates or new_index.index.has_duplicates:
        raise PreservationError(f"duplicate preservation identity in {table_name}: {identity}")
    for key in old_index.index:  # every row first: a lost row outweighs a blank value
        if key not in new_index.index:
            raise PreservationError(f"preserved output disappeared in {table_name}: {key}")
    for key, old_row in old_index.iterrows():
        new_row = new_index.loc[key]
        for column in monotonic_columns:
            if column not in old.columns or column not in new.columns:
                continue
            old_value = pd.to_numeric(pd.Series([old_row[column]]), errors="coerce").iloc[0]
            new_value = pd.to_numeric(pd.Series([new_row[column]]), errors="coerce").iloc[0]
            if pd.notna(old_value) and (pd.isna(new_value) or new_value < old_value):
                raise ValueErasedError(
                    f"career history shrank in {table_name}.{column} for {key}"
                )
        for column, old_value in old_row.items():
            if column == "last_updated" or column not in new_row.index:
                continue
            if not _is_null_preservation_value(old_value) and _is_null_preservation_value(new_row[column]):
                raise ValueErasedError(f"preserved value became null in {table_name}.{column} for {key}")


def _historical_source_witness(frame: pd.DataFrame, table_name: str, active_year: int) -> pd.DataFrame:
    if frame.empty or "year" not in frame.columns:
        return frame.iloc[0:0].copy()
    years = pd.to_numeric(frame["year"], errors="coerce")
    historical = frame.loc[years < int(active_year)].copy()
    return historical.sort_index(axis=1)


def _preservation_identity_columns(
    table_name: str,
    old: pd.DataFrame,
    new: pd.DataFrame,
    default_keys: tuple[str, ...],
) -> list[str]:
    """Choose a complete, unique source identity for the preservation check."""
    keys = list(default_keys)
    old_has_duplicates = old.set_index(keys, drop=False).index.has_duplicates
    new_has_duplicates = new.set_index(keys, drop=False).index.has_duplicates
    if not old_has_duplicates and not new_has_duplicates:
        return keys
    if table_name != "matchup":
        return keys
    fallback = list(_MATCHUP_PRESERVATION_FALLBACK_KEYS)
    if any(column not in old.columns or column not in new.columns for column in fallback):
        return keys
    if (
        not old.set_index(fallback, drop=False).index.has_duplicates
        and not new.set_index(fallback, drop=False).index.has_duplicates
    ):
        return fallback
    return keys


def _assert_derived_values_not_erased(
    table_name: str,
    old: pd.DataFrame,
    new: pd.DataFrame,
    *,
    finalized_ops_player_weeks: set[str] | None = None,
) -> tuple[int, int]:
    """Prevent an active provider refresh from turning valid enrichment into NULL."""
    if old.empty:
        return 0, 0
    contract = table_ownership(table_name)
    derived = sorted(
        (contract.derived_columns & set(old.columns) & set(new.columns))
        - _RECOMPUTED_NULLABLE_COLUMNS.get(table_name, frozenset())
    )
    if not derived:
        return 0, 0
    default_keys = tuple(contract.key_columns)
    if any(column not in old.columns or column not in new.columns for column in default_keys):
        raise PreservationError(f"source identity is unavailable in {table_name}: {list(default_keys)}")
    keys = _preservation_identity_columns(table_name, old, new, default_keys)
    if any(column not in old.columns or column not in new.columns for column in keys):
        raise PreservationError(f"source identity is unavailable in {table_name}: {keys}")
    old_index = old.set_index(keys, drop=False)
    new_index = new.set_index(keys, drop=False)
    if old_index.index.has_duplicates or new_index.index.has_duplicates:
        raise PreservationError(f"duplicate source identity in {table_name}: {keys}")
    optimal_deselections = 0
    ops_rank_deselections = 0
    if (
        table_name == "player_fantasy"
        and {"db_name", "year", "week", "league_wide_optimal_player", "league_wide_optimal_position"}
        <= set(old.columns) & set(new.columns)
    ):
        new_flags = pd.to_numeric(new["league_wide_optimal_player"], errors="coerce").eq(1)
        new_labels = new["league_wide_optimal_position"].fillna("").astype(str).str.strip().ne("")
        if (new_flags & ~new_labels).any():
            raise ValueErasedError("selected league-wide optimal player has no recomputed slot label")
        old_selected = old.loc[
            pd.to_numeric(old["league_wide_optimal_player"], errors="coerce").eq(1),
            ["db_name", "year", "week"],
        ].drop_duplicates()
        new_selected = set(
            map(tuple, new.loc[new_flags, ["db_name", "year", "week"]].itertuples(index=False, name=None))
        )
        if any(tuple(scope) not in new_selected for scope in old_selected.itertuples(index=False, name=None)):
            raise ValueErasedError("league-wide optimal recomputation removed every selected player in a week")
    # Active provider corrections may legitimately remove or re-key a source
    # row. Completeness validation owns row-loss decisions; this gate protects
    # enrichment only when the canonical key remains. Reindex both sides once
    # and compare each derived column as a vector: player_fantasy is wide and
    # row-by-row Series construction made a one-week update take a minute.
    shared_index = old_index.index[old_index.index.isin(new_index.index)]
    if shared_index.empty:
        return optimal_deselections, ops_rank_deselections
    old_shared = old_index.reindex(shared_index)
    new_shared = new_index.reindex(shared_index)
    for column in derived:
        missing = old_shared[column].notna() & new_shared[column].isna()
        if not missing.any():
            continue
        if (
            table_name == "player_fantasy" and column == "position_alltime_rank"
            and "position" in old_shared.columns and "position" in new_shared.columns
        ):
            old_positions = old_shared["position"].astype("string").str.strip().str.upper()
            new_positions = new_shared["position"].astype("string").str.strip().str.upper()
            not_applicable = (
                missing & old_positions.isin(_NFL_POSITIONS_WITHOUT_ALLTIME_RANK)
                & old_positions.eq(new_positions).fillna(False)
            )
            ops_rank_deselections += int(not_applicable.sum())
            missing = missing & ~not_applicable
            if not missing.any():
                continue
        if table_name == "player_fantasy" and column == "league_wide_optimal_position":
            old_flags = pd.to_numeric(
                old_shared["league_wide_optimal_player"], errors="coerce"
            )
            new_flags = pd.to_numeric(
                new_shared["league_wide_optimal_player"], errors="coerce"
            )
            deselected = missing & old_flags.eq(1) & new_flags.eq(0)
            optimal_deselections += int(deselected.sum())
            missing = missing & ~deselected
            if not missing.any():
                continue
        if (
            table_name == "player_fantasy"
            and column in _OPS_BACKED_PLAYER_RANK_COLUMNS
            and finalized_ops_player_weeks is not None
            and "player_week" in old_shared.columns
        ):
            no_finalized_ops_fact = ~old_shared["player_week"].astype(str).isin(finalized_ops_player_weeks)
            deselected = missing & no_finalized_ops_fact
            ops_rank_deselections += int(deselected.sum())
            missing = missing & ~deselected
            if not missing.any():
                continue
        key = missing.index[missing.to_numpy().nonzero()[0][0]]
        raise ValueErasedError(
            f"derived value became null in {table_name}.{column} for {key}"
        )
    return optimal_deselections, ops_rank_deselections


def assert_refresh_preservation(
    before: dict[str, pd.DataFrame],
    after: dict[str, pd.DataFrame],
    *,
    active_year: int,
    finalized_ops_player_weeks: set[str] | None = None,
    gaps: Any = None,
) -> dict[str, Any]:
    """Stop a refresh that erases history or user configuration.

    With ``gaps`` (``refresh_gaps.RefreshGaps``) a blank or smaller recomputed value is
    noted there instead; lost rows, changed past seasons and changed settings still stop.
    """
    def noted(step: Any, *args: Any, otherwise: Any = None, **kwargs: Any) -> Any:
        try:
            return step(*args, **kwargs)
        except ValueErasedError as exc:
            if gaps is None:
                raise
            gaps.note(exc)
            return otherwise

    started_at = perf_counter()
    timing: dict[str, float] = {}
    for table_name in sorted(_USER_TABLES & before.keys()):
        if (
            table_name not in after
            or _configuration_frame_fingerprint(before[table_name])
            != _configuration_frame_fingerprint(after[table_name])
        ):
            raise PreservationError(f"user configuration changed in {table_name}")
    user_configuration_at = perf_counter()
    timing["user_configuration"] = round(user_configuration_at - started_at, 3)

    _assert_active_aliases_preserved(before, after, active_year=active_year)
    aliases_at = perf_counter()
    timing["active_aliases"] = round(aliases_at - user_configuration_at, 3)

    semantic_optimal_deselections = 0
    semantic_ops_rank_deselections = 0
    source_fact_seconds: dict[str, float] = {}
    source_fact_operation_seconds: dict[str, dict[str, float]] = {}
    for table_name in sorted(_SOURCE_FACT_TABLES & before.keys()):
        source_fact_started_at = perf_counter()
        if table_name not in after:
            raise PreservationError(f"historical source table disappeared: {table_name}")
        old_history = _historical_source_witness(before[table_name], table_name, active_year)
        new_history = _historical_source_witness(after[table_name], table_name, active_year)
        if _source_witness_fingerprint(table_name, old_history) != _source_witness_fingerprint(
            table_name, new_history
        ):
            raise PreservationError(f"historical source rows changed in {table_name}")
        historical_fingerprint_at = perf_counter()
        optimal_deselections, ops_rank_deselections = noted(
            _assert_derived_values_not_erased,
            table_name,
            before[table_name],
            after[table_name],
            finalized_ops_player_weeks=finalized_ops_player_weeks,
            otherwise=(0, 0),
        )
        semantic_optimal_deselections += optimal_deselections
        semantic_ops_rank_deselections += ops_rank_deselections
        source_fact_ended_at = perf_counter()
        source_fact_seconds[table_name] = round(source_fact_ended_at - source_fact_started_at, 3)
        source_fact_operation_seconds[table_name] = {
            "historical_fingerprint": round(historical_fingerprint_at - source_fact_started_at, 3),
            "derived_columns": round(source_fact_ended_at - historical_fingerprint_at, 3),
        }
    source_facts_at = perf_counter()
    timing["source_facts"] = round(source_facts_at - aliases_at, 3)

    for table_name, identities in _CAREER_IDENTITIES.items():
        old = before.get(table_name)
        new = after.get(table_name)
        if old is None or old.empty:
            continue
        if new is None or new.empty:
            raise PreservationError(f"career history shrank in {table_name}")
        noted(
            _assert_rows_and_values_preserved,
            table_name,
            old,
            new,
            identity_candidates=identities,
            monotonic_columns=_MONOTONIC_COLUMNS.get(table_name, ()),
        )
    career_rollups_at = perf_counter()
    timing["career_rollups"] = round(career_rollups_at - source_facts_at, 3)

    for table_name, identities in _HOMEPAGE_IDENTITIES.items():
        old = before.get(table_name)
        new = after.get(table_name)
        if old is None or old.empty:
            continue
        if new is None:
            raise PreservationError(f"homepage output disappeared in {table_name}")
        noted(
            _assert_rows_and_values_preserved,
            table_name,
            old,
            new,
            identity_candidates=identities,
        )
    homepage_outputs_at = perf_counter()
    timing["homepage_outputs"] = round(homepage_outputs_at - career_rollups_at, 3)
    timing["total"] = round(homepage_outputs_at - started_at, 3)

    return {
        "historical_rows_preserved": True,
        "homepage_values_preserved": True,
        "user_configuration_preserved": True,
        "semantic_optimal_deselections": semantic_optimal_deselections,
        "semantic_ops_rank_deselections": semantic_ops_rank_deselections,
        "validation_seconds": timing,
        "source_fact_seconds": source_fact_seconds,
        "source_fact_operation_seconds": source_fact_operation_seconds,
    }


def _configured_active_aliases(
    before: dict[str, pd.DataFrame],
    *,
    active_year: int,
) -> dict[tuple[str, str], str]:
    """Bind already-published user aliases to their stable active franchise IDs."""
    contexts = before.get("league_context")
    if contexts is None or contexts.empty or "manager_name_overrides_json" not in contexts:
        return {}
    configured: dict[str, set[str]] = {}
    for row in contexts.itertuples(index=False):
        db_name = str(getattr(row, "db_name", "") or "")
        raw = getattr(row, "manager_name_overrides_json", None)
        if not raw:
            continue
        try:
            overrides = json.loads(raw)
        except (TypeError, ValueError) as error:
            raise PreservationError(f"invalid manager aliases in league_context for {db_name}") from error
        if not isinstance(overrides, dict):
            raise PreservationError(f"invalid manager aliases in league_context for {db_name}")
        aliases = {str(value).strip() for value in overrides.values() if str(value).strip()}
        if aliases:
            configured[db_name] = aliases
    if not configured:
        return {}

    fid_to_alias: dict[tuple[str, str], str] = {}
    for table_name in ("matchup", "schedule", "player_fantasy"):
        frame = before.get(table_name)
        if frame is None or frame.empty or not {"db_name", "year", "manager", "franchise_id"}.issubset(frame):
            continue
        active = frame.loc[frame["year"].eq(active_year), ["db_name", "manager", "franchise_id"]]
        for db_name, manager, fid in active.itertuples(index=False, name=None):
            db_name, manager, fid = str(db_name), str(manager), str(fid)
            if manager not in configured.get(db_name, set()) or not fid or fid == "nan":
                continue
            key = (db_name, fid)
            if key in fid_to_alias and fid_to_alias[key] != manager:
                raise PreservationError(f"conflicting active aliases for franchise {fid} in {db_name}")
            fid_to_alias[key] = manager
    return fid_to_alias


def names_on_file(
    matchup_history: pd.DataFrame | None,
    before: dict[str, pd.DataFrame],
    *,
    db_name: str,
    active_year: int,
) -> dict[str, str]:
    """The name each franchise carries in its latest earlier season.

    The refresh gives a returning person this name again (``_keep_names_on_file``), so
    one person stays one in every table that goes by name. A name the user saved for the
    active season comes first. A name that two franchises carry names nobody.
    """
    names: dict[str, str] = {}
    columns = {"year", "week", "franchise_id", "manager"}
    if matchup_history is not None and not matchup_history.empty and columns.issubset(matchup_history.columns):
        history = matchup_history.loc[
            pd.to_numeric(matchup_history["year"], errors="coerce").lt(int(active_year))
        ].dropna(subset=["franchise_id", "manager"])
        history = history.assign(
            _year=pd.to_numeric(history["year"], errors="coerce"),
            _week=pd.to_numeric(history["week"], errors="coerce"),
        ).sort_values(["_year", "_week"], kind="stable").drop_duplicates("franchise_id", keep="last")
        no_name = {"", "--", "--hidden--", "-- hidden --", "hidden", "unknown", "none", "nan"}
        for fid, name in history[["franchise_id", "manager"]].itertuples(index=False, name=None):
            fid, name = str(fid).strip(), str(name).strip()
            if fid.lower() not in no_name and name.lower() not in no_name:
                names[fid] = name
    for (alias_db, fid), name in _configured_active_aliases(before, active_year=active_year).items():
        if alias_db == str(db_name):
            names[fid] = name
    carried = Counter(name.casefold() for name in names.values())
    return {fid: name for fid, name in names.items() if carried[name.casefold()] == 1}


def restore_active_manager_aliases(
    local_db: Any,
    before: dict[str, pd.DataFrame],
    *,
    active_year: int,
) -> dict[str, int]:
    """Reapply existing user aliases when the provider changes its display name."""
    aliases = _configured_active_aliases(before, active_year=active_year)
    if not aliases:
        return {}
    connection = local_db.connect()
    bindings = pd.DataFrame([
        {"db_name": db, "franchise_id": fid, "manager": manager}
        for (db, fid), manager in aliases.items()
    ])
    connection.register("_refresh_manager_aliases", bindings)
    updated: dict[str, int] = {}
    try:
        for table in ("matchup", "schedule", "player_fantasy", "draft", "transactions"):
            if not local_db.table_exists(table):
                continue
            columns = {row[0] for row in connection.execute(f"DESCRIBE public.{table}").fetchall()}
            if not {"db_name", "year"}.issubset(columns):
                continue
            for name, identity in (
                ("manager", "franchise_id"), ("franchise_name", "franchise_id"),
                ("opponent", "opponent_franchise_id"),
                ("source_manager", "source_franchise_id"),
                ("destination_manager", "destination_franchise_id"),
            ):
                if not {name, identity}.issubset(columns):
                    continue
                count = connection.execute(
                    f"UPDATE public.{table} t SET {name} = a.manager "
                    "FROM _refresh_manager_aliases a "
                    f"WHERE t.db_name = a.db_name AND t.{identity} = a.franchise_id "
                    f"AND t.year = ? AND t.{name} IS DISTINCT FROM a.manager",
                    [int(active_year)],
                ).fetchone()[0]
                updated[table] = updated.get(table, 0) + int(count)
    finally:
        connection.unregister("_refresh_manager_aliases")
    return updated


def _assert_active_aliases_preserved(
    before: dict[str, pd.DataFrame],
    after: dict[str, pd.DataFrame],
    *,
    active_year: int,
) -> None:
    """Check both retained and newly added rows for lost user aliases."""
    fid_to_alias = _configured_active_aliases(before, active_year=active_year)

    for table_name in ("matchup", "schedule", "player_fantasy", "homepage_current_standings"):
        frame = after.get(table_name)
        if frame is None or frame.empty or not {"db_name", "manager", "franchise_id"}.issubset(frame):
            continue
        checked = frame.loc[frame["year"].eq(active_year)] if "year" in frame else frame
        for db_name, manager, fid in checked[["db_name", "manager", "franchise_id"]].itertuples(index=False, name=None):
            expected = fid_to_alias.get((str(db_name), str(fid)))
            if expected is not None and str(manager) != expected:
                raise PreservationError(
                    f"active alias changed in {table_name} for franchise {fid} in {db_name}: "
                    f"expected {expected!r}"
                )


def source_preservation_snapshot(
    source_frames: dict[str, pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    """Copy bounded league-level witnesses before transformations mutate them."""
    return {
        table_name: source_frames[table_name].copy()
        for table_name in PRESERVATION_WITNESS_TABLES
        if table_name in source_frames
    }


def local_preservation_snapshot(
    local_db: Any,
    before: dict[str, pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    """Read corresponding post-transform witnesses from the local build."""
    return {
        table_name: local_db.read_table(table_name)
        for table_name in before
        if local_db.table_exists(table_name)
    }
