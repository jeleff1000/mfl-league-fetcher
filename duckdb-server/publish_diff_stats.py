"""Measure-only diff statistics for league publications.

Every publish replaces a league's scoped rows with DELETE + INSERT, and the
server-side rollups (season/career/homepage, game ranks) rewrite more rows
after that. DuckDB never edits in place, so each rewritten row moves disk
blocks, and Fly volume snapshots bill for changed blocks. This module answers
one question per publish: of the rows a publication touched, how many
actually changed value, in which tables, years and columns?

It never changes what a publish writes. It reads the league's rows on a
separate cursor (its own transaction, so it sees committed state only) once
before the publish transaction and once after the commit, then stores one
summary row in ``merge_admin.publish_diff_stats``. Every failure is logged
and swallowed: measurement must never fail or roll back a publication.

Env:
  PUBLISH_DIFF_STATS=0                 disable entirely (default on)
  PUBLISH_DIFF_STATS_MAX_ROWS=400000   skip publishes whose leagues hold more rows
  PUBLISH_DIFF_STATS_COLUMN_MAX_CELLS=36000000
                                       per table (rows x columns): above it, row counts only
"""

from __future__ import annotations

import json
import logging
import os
import time
from typing import Any

logger = logging.getLogger(__name__)

STATS_SCHEMA = "merge_admin"
STATS_TABLE = "publish_diff_stats"

# Columns stamped by the server on every write; they always "change".
EXCLUDED_COLUMNS = frozenset({"last_updated"})

# Columns that identify a row (not values that a refresh recomputes). A
# column fingerprint hashes (row identity, value), so a rank that moves from
# one player to another is detected even when the set of rank values is equal.
IDENTITY_CANDIDATES = (
    "db_name", "year", "week", "data_year", "data_week", "player_week",
    "NFL_player_id", "yahoo_player_id", "sleeper_player_id", "player_id",
    "franchise_id", "franchise_id_1", "franchise_id_2", "manager", "opponent",
    "team_name", "transaction_id", "round", "pick",
)


def _enabled() -> bool:
    return os.environ.get("PUBLISH_DIFF_STATS", "1").strip().lower() not in {"0", "false", "no", "off"}


def _max_rows() -> int:
    try:
        return int(os.environ.get("PUBLISH_DIFF_STATS_MAX_ROWS", "400000"))
    except ValueError:
        return 400_000


def _column_detail_max_cells() -> int:
    try:
        return int(os.environ.get("PUBLISH_DIFF_STATS_COLUMN_MAX_CELLS", "36000000"))
    except ValueError:
        return 36_000_000


def _q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _league_tables(cur) -> dict[str, list[str]]:
    """Base tables in public that carry a db_name column -> ordered columns."""
    rows = cur.execute(
        """
        SELECT c.table_name, list(c.column_name ORDER BY c.column_index)
        FROM duckdb_columns() c
        JOIN duckdb_tables() t
          ON t.database_name = c.database_name
         AND t.schema_name = c.schema_name
         AND t.table_name = c.table_name
        WHERE c.database_name = current_database()
          AND c.schema_name = 'public'
          AND NOT t.temporary
        GROUP BY c.table_name
        HAVING bool_or(c.column_name = 'db_name')
        ORDER BY c.table_name
        """
    ).fetchall()
    return {str(name): [str(col) for col in cols] for name, cols in rows}


class _Snapshot:
    """Row hashes (temp table) + per-column fingerprints for one phase."""

    def __init__(self) -> None:
        self.columns: dict[str, list[str]] = {}
        # (table, db_name, year) -> {column: fingerprint}
        self.column_fps: dict[tuple[str, str, Any], dict[str, int]] = {}
        self.row_total = 0
        self.database_bytes: int | None = None
        # Tables whose column attribution was skipped (rows x columns over budget).
        self.columns_skipped: list[str] = []


class PublishDiffProbe:
    def __init__(self, conn, db_names: list[str], *, lane: str, bundle_id: str) -> None:
        self.cur = conn.cursor()
        self.db_names = sorted({str(name) for name in db_names if name})
        self.lane = lane
        self.bundle_id = bundle_id
        self.seconds: dict[str, float] = {}
        self.pre: _Snapshot | None = None
        self.closed = False
        # Decided once in the pre-image and reused for the post-image, so both
        # phases attribute columns for exactly the same tables.
        self.column_tables: set[str] | None = None

    # -- capture -------------------------------------------------------------

    def _database_bytes(self) -> int | None:
        row = self.cur.execute(
            "SELECT total_blocks * block_size FROM pragma_database_size() "
            "WHERE database_name = current_database()"
        ).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def _capture(self, phase: str) -> _Snapshot:
        snap = _Snapshot()
        snap.database_bytes = self._database_bytes()
        tables = _league_tables(self.cur)
        for index, (table, all_cols) in enumerate(tables.items()):
            cols = [col for col in all_cols if col not in EXCLUDED_COLUMNS]
            snap.columns[table] = cols
            year_expr = "TRY_CAST(year AS INTEGER)" if "year" in cols else "NULL::INTEGER"
            # Native multi-argument hash is order-sensitive (hash(1,2) != hash(2,1)),
            # so two columns swapping values is a change.
            row_hash = "hash(" + ", ".join(_q(col) for col in cols) + ")"
            temp = f"_pds_{phase}_{index}"
            self.cur.execute(
                f"CREATE OR REPLACE TEMP TABLE {temp} AS "
                f"SELECT CAST(db_name AS VARCHAR) AS db_name, {year_expr} AS year, "
                f"{row_hash} AS h, rowid AS rid "
                f"FROM public.{_q(table)} WHERE db_name IN (SELECT unnest(?::VARCHAR[]))",
                [self.db_names],
            )
            table_rows = int(self.cur.execute(f"SELECT COUNT(*) FROM {temp}").fetchone()[0])
            snap.row_total += table_rows

            if self.column_tables is None:
                wanted = table_rows * len(cols) <= _column_detail_max_cells()
            else:
                wanted = table in self.column_tables
            if not wanted:
                snap.columns_skipped.append(table)
                continue  # row-level counts only; column attribution roughly doubles the cost
            identity = [col for col in IDENTITY_CANDIDATES if col in cols] or ["db_name"]
            id_args = ", ".join(_q(col) for col in identity)
            # Aggregating hash(id, value) with bit_xor lets a value swapped between
            # two rows cancel out; re-hashing the mixed value prevents that.
            fp_exprs = ", ".join(f"bit_xor(hash(xor(_pds_id, hash({_q(col)}))))" for col in cols)
            fp_rows = self.cur.execute(
                f"SELECT CAST(db_name AS VARCHAR), {year_expr}, [{fp_exprs}] "
                f"FROM (SELECT *, hash({id_args}) AS _pds_id FROM public.{_q(table)} "
                f"      WHERE db_name IN (SELECT unnest(?::VARCHAR[]))) "
                f"GROUP BY ALL",
                [self.db_names],
            ).fetchall()
            for db_name, year, fps in fp_rows:
                snap.column_fps[(table, db_name, year)] = dict(zip(cols, (int(v) for v in fps), strict=True))
        return snap

    def _row_total(self) -> int:
        total = 0
        for table in _league_tables(self.cur):
            total += int(
                self.cur.execute(
                    f"SELECT COUNT(*) FROM public.{_q(table)} WHERE db_name IN (SELECT unnest(?::VARCHAR[]))",
                    [self.db_names],
                ).fetchone()[0]
            )
        return total

    def begin(self) -> None:
        start = time.perf_counter()
        rows = self._row_total()
        if rows > _max_rows():
            self.skip_reason = f"{rows} rows exceeds PUBLISH_DIFF_STATS_MAX_ROWS"
            self.pre = None
        else:
            self.pre = self._capture("pre")
            self.column_tables = set(self.pre.columns) - set(self.pre.columns_skipped)
        self.seconds["pre"] = round(time.perf_counter() - start, 3)

    # -- compare -------------------------------------------------------------

    def _compare(self, pre: _Snapshot, post: _Snapshot) -> dict[str, Any]:
        tables: dict[str, Any] = {}
        pre_index = {name: i for i, name in enumerate(pre.columns)}
        post_index = {name: i for i, name in enumerate(post.columns)}
        for table in sorted(set(pre.columns) | set(post.columns)):
            years: dict[str, dict[str, int]] = {}
            if table in pre_index and table in post_index and pre.columns[table] == post.columns[table]:
                rows = self.cur.execute(
                    f"""
                    WITH b AS (SELECT year, h, COUNT(*) AS n FROM _pds_pre_{pre_index[table]} GROUP BY ALL),
                         a AS (SELECT year, h, COUNT(*) AS n FROM _pds_post_{post_index[table]} GROUP BY ALL)
                    SELECT COALESCE(a.year, b.year) AS year,
                           SUM(COALESCE(b.n, 0))::BIGINT,
                           SUM(COALESCE(a.n, 0))::BIGINT,
                           SUM(LEAST(COALESCE(a.n, 0), COALESCE(b.n, 0)))::BIGINT
                    FROM a FULL JOIN b ON a.year IS NOT DISTINCT FROM b.year AND a.h = b.h
                    GROUP BY 1 ORDER BY 1
                    """
                ).fetchall()
                # Same value AND same rowid = the row was not physically rewritten.
                # Rows deleted and re-inserted identical get new rowids.
                in_place = dict(
                    self.cur.execute(
                        f"""
                        SELECT a.year, COUNT(*)::BIGINT
                        FROM _pds_post_{post_index[table]} a
                        JOIN _pds_pre_{pre_index[table]} b ON a.rid = b.rid AND a.h = b.h
                        GROUP BY 1
                        """
                    ).fetchall()
                )
                for year, before, after, unchanged in rows:
                    years[str(year)] = {
                        "before": int(before),
                        "after": int(after),
                        "unchanged": int(unchanged),
                        "rewritten": int(after) - int(in_place.get(year, 0)),
                    }
            schema_changed = pre.columns.get(table) != post.columns.get(table)

            changed_columns: dict[str, list[str]] = {}
            keys = {key for key in pre.column_fps if key[0] == table} | {
                key for key in post.column_fps if key[0] == table
            }
            for key in keys:
                before_fp = pre.column_fps.get(key, {})
                after_fp = post.column_fps.get(key, {})
                for col in set(before_fp) | set(after_fp):
                    if before_fp.get(col) != after_fp.get(col):
                        changed_columns.setdefault(col, []).append(str(key[2]))
            changed_columns = {col: sorted(set(yrs)) for col, yrs in sorted(changed_columns.items())}

            changed_rows = sum(y["after"] - y["unchanged"] for y in years.values())
            removed_rows = sum(y["before"] - y["unchanged"] for y in years.values())
            rewritten_rows = sum(y["rewritten"] for y in years.values())
            if not (changed_rows or removed_rows or rewritten_rows or changed_columns or schema_changed):
                continue  # physically untouched; omitted to keep the row small
            tables[table] = {
                "years": years,
                "rewritten_rows": rewritten_rows,
                "changed_rows": changed_rows,
                "removed_rows": removed_rows,
                "changed_columns": changed_columns,
                "schema_changed": schema_changed,
            }
        return tables

    def finish(self) -> dict[str, Any] | None:
        if self.pre is None:
            self._record({"skipped": getattr(self, "skip_reason", "no pre-image")})
            return None
        start = time.perf_counter()
        post = self._capture("post")
        tables = self._compare(self.pre, post)
        self.seconds["post"] = round(time.perf_counter() - start, 3)
        summary = {
            "league_rows_before": self.pre.row_total,
            "league_rows_after": post.row_total,
            "rewritten_rows": sum(t["rewritten_rows"] for t in tables.values()),
            "changed_rows": sum(t["changed_rows"] for t in tables.values()),
            "removed_rows": sum(t["removed_rows"] for t in tables.values()),
            "database_bytes_before": self.pre.database_bytes,
            "database_bytes_after": post.database_bytes,
            "column_detail_skipped": sorted(self.pre.columns_skipped),
            "tables": tables,
        }
        self._record(summary)
        return summary

    def _record(self, stats: dict[str, Any]) -> None:
        self.cur.execute(f"CREATE SCHEMA IF NOT EXISTS {STATS_SCHEMA}")
        self.cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {STATS_SCHEMA}.{STATS_TABLE} (
                recorded_at TIMESTAMP,
                lane VARCHAR,
                bundle_id VARCHAR,
                db_names VARCHAR[],
                pre_seconds DOUBLE,
                post_seconds DOUBLE,
                rewritten_rows BIGINT,
                changed_rows BIGINT,
                league_rows BIGINT,
                stats_json VARCHAR
            )
            """
        )
        self.cur.execute(
            f"INSERT INTO {STATS_SCHEMA}.{STATS_TABLE} VALUES "
            "(current_timestamp, ?, ?, ?::VARCHAR[], ?, ?, ?, ?, ?, ?)",
            [
                self.lane,
                self.bundle_id,
                self.db_names,
                self.seconds.get("pre"),
                self.seconds.get("post"),
                stats.get("rewritten_rows"),
                stats.get("changed_rows"),
                stats.get("league_rows_after"),
                json.dumps(stats, sort_keys=True, default=str),
            ],
        )

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.cur.close()  # drops the cursor's temp tables
        except Exception:
            pass


def begin(conn, db_names: list[str], *, lane: str, bundle_id: str) -> PublishDiffProbe | None:
    """Capture the pre-image. Returns None when disabled or on any failure."""
    if not _enabled() or not db_names:
        return None
    probe = None
    try:
        probe = PublishDiffProbe(conn, db_names, lane=lane, bundle_id=bundle_id)
        probe.begin()
        return probe
    except Exception as exc:
        logger.warning("publish diff stats: pre-image failed for %s: %s", bundle_id, exc)
        if probe is not None:
            probe.close()
        return None


def finish(probe: PublishDiffProbe | None) -> None:
    """After a successful commit: capture the post-image and record stats."""
    if probe is None:
        return
    try:
        summary = probe.finish()
        if summary is not None:
            logger.info(
                "publish diff stats %s: %s rewritten, %s changed / %s league rows (pre %.1fs, post %.1fs)",
                probe.bundle_id,
                summary["rewritten_rows"],
                summary["changed_rows"],
                summary["league_rows_after"],
                probe.seconds.get("pre", 0.0),
                probe.seconds.get("post", 0.0),
            )
    except Exception as exc:
        logger.warning("publish diff stats: post-image failed for %s: %s", probe.bundle_id, exc)
    finally:
        probe.close()


def abandon(probe: PublishDiffProbe | None) -> None:
    if probe is not None:
        probe.close()
