#!/usr/bin/env python3
"""Repair past seasons' final placements, Sackos and ESPN champions without a re-import.

The bracket fixes of 2026-12-22 (provider final standings -> placement_rank; the
Sacko as the worst placement or worst seed by the league's rule; ESPN single-game
finals decided by the recorded result) only reach a season when the pipeline
re-derives it. Weekly refreshes cover the active season only, so this job
re-derives every completed past season with the same pipeline code:

  1. read the league's stored games and settings from Fly (compact columns);
  2. fetch the platform's own final standings once per season (ESPN
     rankCalculatedFinal, Sleeper's winners/losers brackets, Yahoo standings rank);
  3. run the consolation tracer and Sacko rule locally (ESPN: re-infer the
     champion from the final's recorded result first);
  4. --apply: write only ``placement_rank``, ``sacko`` and ``champion`` where they
     changed, in ``matchup``, ``schedule`` and ``player_fantasy``, then ask the
     server to rebuild the league's derived tables (season, career, standings,
     homepage) from those facts (/rebuild-league-derived).

No schema changes, no provider re-fetch of games. Default is a dry run.

  python scripts/repair_postseason_history.py --platform espn [--db NAME ...] [--limit N] [--apply]
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_ROOT = REPO_ROOT / "fantasy_football_data_scripts"
for path in (SCRIPTS_ROOT, REPO_ROOT / "scripts"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

logger = logging.getLogger("repair_postseason_history")

FACT_COLUMNS = [
    "db_name", "year", "week", "franchise_id", "opponent_franchise_id", "opponent", "manager", "team_key",
    "winner_team_key", "team_points", "opponent_points", "win", "loss", "tie", "is_playoffs", "is_consolation",
    "is_championship", "champion", "playoff_round", "final_playoff_seed", "sacko", "placement_rank",
    "placement_game", "consolation_round", "postseason",
]
REPAIRED_TABLES = ("matchup", "schedule", "player_fantasy")
_TYPES = {
    "db_name": "VARCHAR", "year": "INTEGER", "week": "INTEGER", "franchise_id": "VARCHAR",
    "opponent_franchise_id": "VARCHAR", "opponent": "VARCHAR", "manager": "VARCHAR", "team_key": "VARCHAR",
    "winner_team_key": "VARCHAR", "team_points": "DOUBLE", "opponent_points": "DOUBLE", "win": "INTEGER",
    "loss": "INTEGER", "tie": "INTEGER", "is_playoffs": "INTEGER", "is_consolation": "INTEGER",
    "is_championship": "BOOLEAN", "champion": "INTEGER", "playoff_round": "VARCHAR", "final_playoff_seed": "INTEGER",
    "sacko": "INTEGER", "placement_rank": "INTEGER", "placement_game": "INTEGER", "consolation_round": "VARCHAR",
    "postseason": "INTEGER", "provider_final_rank": "INTEGER", "league_id": "VARCHAR",
}


def sql_literal(value: object) -> str:
    return "'" + str(value).replace("'", "''") + "'"


# --------------------------------------------------------------------------- season plan


def tracer_settings(settings_row: dict[str, Any], sacko_mode: str) -> dict[str, Any] | None:
    """The consolation tracer settings the bracket enrichment builds for one season."""
    from multi_league.transformations.matchup.sql_matchup_enrichments import MatchupEnrichmentsMixin as M

    pt = settings_row.get("num_playoff_teams") or settings_row.get("playoff_teams")
    ps = settings_row.get("playoff_start_week")
    if pt is None or ps is None or pd.isna(pt) or pd.isna(ps) or int(pt) <= 1:
        return None
    pt = int(pt)
    bracket_size = 2 ** math.ceil(math.log2(max(pt, 2)))
    bye = settings_row.get("bye_teams")
    bye = int(bye) if bye is not None and not pd.isna(bye) else bracket_size - pt
    return {
        "playoff_teams": pt,
        "bye_teams": bye,
        "playoff_start_week": int(ps),
        "end_week": int(settings_row.get("end_week") or 17),
        "num_teams": int(settings_row.get("num_teams") or 12),
        "uses_playoff_reseeding": bool(settings_row.get("uses_playoff_reseeding")),
        "has_multiweek_championship": M._truthy_setting(settings_row.get("has_multiweek_championship")),
        "playoff_round_type": M._resolve_playoff_round_type(settings_row, playoff_teams=pt),
        "uses_median": bool(settings_row.get("uses_median")),
        "sacko_mode": sacko_mode,
    }


class _ScopedEnricher:
    """The one enricher hook the champion inference needs, on a single-season table."""

    def _db_filter(self, alias: str | None = None) -> str:
        return "1=1"


def plan_season(
    rows: pd.DataFrame,
    settings: dict[str, Any],
    provider_ranks: dict[str, int],
    *,
    platform: str,
) -> dict[str, Any]:
    """Re-derive one season's champion / placements / Sacko with the pipeline code.

    ``rows``: the season's stored matchup facts (FACT_COLUMNS). ``provider_ranks``:
    {franchise_id: platform final rank}. Returns the before/after per team-week.
    """
    from multi_league.transformations.matchup.modules.playoff_bracket.consolation_tracer_sql import (
        trace_consolation_sql,
    )
    from multi_league.transformations.matchup.sql_matchup_enrichments import MatchupEnrichmentsMixin as M

    year = int(rows["year"].iloc[0])
    frame = rows.copy()
    frame["provider_final_rank"] = frame["franchise_id"].map(provider_ranks).astype("Int64")
    con = duckdb.connect()
    try:
        # Explicit types: a column that is all NULL for a season must not be inferred as INTEGER.
        con.register("frame", frame)
        select = ", ".join(
            f"TRY_CAST({c} AS {_TYPES[c]}) AS {c}" if c in _TYPES else c for c in frame.columns
        )
        con.execute(f"CREATE TABLE matchup AS SELECT {select} FROM frame")
        con.unregister("frame")
        champion_reinferred = False
        if platform == "espn":
            # ESPN's fetcher never supplies a champion flag: an import infers it from
            # the final (now: the recorded result for a single-game final).
            con.execute("UPDATE matchup SET champion = NULL")
            champion_reinferred = M._infer_missing_champion_from_existing_ddl_sql(
                _ScopedEnricher(), con, "matchup", year, settings["playoff_start_week"], set(frame.columns)
            )
        if platform == "espn" and not champion_reinferred:
            # Ambiguous final: keep the stored champion, exactly as before.
            con.register("orig", rows[["week", "franchise_id", "champion"]])
            con.execute(
                "UPDATE matchup SET champion = TRY_CAST(o.champion AS INTEGER) FROM orig o "
                "WHERE o.week = matchup.week AND o.franchise_id = matchup.franchise_id"
            )
        local = dict(settings)
        if con.execute(
            f"SELECT COUNT(*) FROM matchup WHERE week >= {local['playoff_start_week']} "
            "AND COALESCE(TRY_CAST(is_consolation AS INTEGER), 0) = 1"
        ).fetchone()[0]:
            local["preserve_consolation_flags"] = True
        trace_consolation_sql(con, year, local, table="matchup", id_col="franchise_id")
        after = con.execute(
            "SELECT week, franchise_id, COALESCE(TRY_CAST(champion AS INTEGER), 0), COALESCE(TRY_CAST(sacko AS INTEGER), 0), "
            "TRY_CAST(placement_rank AS INTEGER) FROM matchup WHERE franchise_id IS NOT NULL"
        ).fetchall()
    finally:
        con.close()
    before = {
        (int(r.week), str(r.franchise_id)): (
            int(r.champion or 0) if not pd.isna(r.champion) else 0,
            int(r.sacko or 0) if not pd.isna(r.sacko) else 0,
            None if pd.isna(r.placement_rank) else int(r.placement_rank),
        )
        for r in rows.itertuples()
        if r.franchise_id is not None and not pd.isna(r.franchise_id)
    }
    provider_champion = next((f for f, r in provider_ranks.items() if r == 1), None)
    return {
        "year": year,
        "before": before,
        "after": {(int(w), str(f)): (c, s, p) for w, f, c, s, p in after},
        "provider_champion": provider_champion,
    }


def season_changes(plan: dict[str, Any], *, allow_champion: bool) -> dict[str, Any]:
    """What changed in one season: placements per team, Sacko / champion team-weeks."""
    before, after = plan["before"], plan["after"]
    placement_before = {f: v[2] for (w, f), v in before.items()}
    placement_after = {f: v[2] for (w, f), v in after.items()}
    placements = {f: r for f, r in placement_after.items() if r is not None and placement_before.get(f) != r}
    sacko_before = sorted(k for k, v in before.items() if v[1] == 1)
    sacko_after = sorted(k for k, v in after.items() if v[1] == 1)
    champ_before = sorted(k for k, v in before.items() if v[0] == 1)
    champ_after = sorted(k for k, v in after.items() if v[0] == 1)
    teams_before = {f for _w, f in champ_before}
    teams_after = {f for _w, f in champ_after}
    # A champion only changes to the team the platform itself ranks first.
    champion_changed = (
        allow_champion
        and bool(teams_after)
        and teams_after != teams_before
        and plan.get("provider_champion") is not None
        and teams_after == {plan["provider_champion"]}
    )
    return {
        "year": plan["year"],
        "placements": placements,
        "sacko_before": sacko_before,
        "sacko_after": sacko_after,
        "sacko_changed": sacko_after != sacko_before,
        "sacko_team_changed": {f for _w, f in sacko_after} != {f for _w, f in sacko_before},
        "champion_before": champ_before,
        "champion_after": champ_after if champion_changed else champ_before,
        "champion_changed": champion_changed,
    }


def update_statements(db_name: str, table: str, changes: list[dict[str, Any]], columns: set[str]) -> list[str]:
    """db_name-scoped UPDATEs for one table: placement_rank per team-year, and the
    Sacko / champion flags per team-week for every season whose holder changed."""
    db = sql_literal(db_name)
    stmts: list[str] = []
    rank_rows = [(c["year"], f, r) for c in changes for f, r in c["placements"].items()]
    if rank_rows and "placement_rank" in columns:
        values = ", ".join(f"({int(y)}, {sql_literal(f)}, {int(r)})" for y, f, r in rank_rows)
        stmts.append(
            f"UPDATE public.{table} AS t SET placement_rank = v.r FROM (VALUES {values}) AS v(y, f, r) "
            f"WHERE t.db_name = {db} AND t.year = v.y AND CAST(t.franchise_id AS VARCHAR) = v.f"
        )
    for flag, changed_key, after_key in (("sacko", "sacko_changed", "sacko_after"), ("champion", "champion_changed", "champion_after")):
        seasons = [c for c in changes if c[changed_key]]
        if not seasons or flag not in columns:
            continue
        years = ", ".join(str(int(c["year"])) for c in seasons)
        holders = [(c["year"], w, f) for c in seasons for (w, f) in c[after_key]]
        if holders:
            values = ", ".join(f"({int(y)}, {int(w)}, {sql_literal(f)})" for y, w, f in holders)
            flag_expr = (
                f"CASE WHEN EXISTS (SELECT 1 FROM (VALUES {values}) AS v(y, w, f) WHERE v.y = t.year AND v.w = t.week "
                f"AND v.f = CAST(t.franchise_id AS VARCHAR)) THEN 1 ELSE 0 END"
            )
        else:
            flag_expr = "0"
        stmts.append(f"UPDATE public.{table} AS t SET {flag} = {flag_expr} WHERE t.db_name = {db} AND t.year IN ({years})")
    return stmts


# --------------------------------------------------------------------------- provider final standings


def espn_final_ranks(db_name: str, league_id: str, years: list[int], reader) -> dict[int, dict[str, int]]:
    from multi_league.data_fetchers.espn.espn_api_client import ESPNAPIClient
    from multi_league.utils.credential_store import retrieve_espn_credentials

    try:
        creds = retrieve_espn_credentials(db_name, reader=reader) or {}
    except Exception:
        creds = {}
    out: dict[int, dict[str, int]] = {}
    for year in years:
        client = ESPNAPIClient(creds.get("league_id") or league_id, creds.get("espn_s2"), creds.get("swid"))
        out[year] = {str(team_id): rank for team_id, rank in client.get_raw_team_final_rank_map(year).items()}
        time.sleep(0.2)
    return out


def sleeper_final_ranks(rows_by_year: dict[int, pd.DataFrame], league_ids: dict[int, str]) -> dict[int, dict[str, int]]:
    from multi_league.data_fetchers.sleeper.playoff_utils import (
        bracket_final_ranks,
        playoff_weeks_for_round,
        resolve_playoff_structure,
    )
    from multi_league.data_fetchers.sleeper.sleeper_api_client import SleeperAPIClient

    client = SleeperAPIClient()
    out: dict[int, dict[str, int]] = {}
    for year, rows in rows_by_year.items():
        league_id = league_ids.get(year)
        if not league_id:
            continue
        league = client.get_league(league_id) or {}
        structure = resolve_playoff_structure(
            league.get("settings") or {}, season_complete=str(league.get("status") or "").lower() == "complete"
        )
        points = rows.dropna(subset=["team_points"]).groupby([rows["team_key"].astype(str), "week"])["team_points"].sum().to_dict()

        def round_points(round_num, team_a, team_b, structure=structure, points=points):
            first, last = playoff_weeks_for_round(
                structure["playoff_week_start"], round_num, structure["playoff_round_type"], structure["playoff_rounds"]
            )
            if not first:
                return None

            def total(team):
                values = [points.get((str(team), week)) for week in range(first, last + 1)]
                values = [value for value in values if value is not None]
                return sum(values) if values else None

            return total(team_a), total(team_b)

        ranks = bracket_final_ranks(
            client.get_winners_bracket(league_id), client.get_losers_bracket(league_id),
            rows["franchise_id"].nunique(), round_points,
        )
        out[year] = {str(roster_id): rank for roster_id, rank in ranks.items()}
    return out


def yahoo_final_ranks(db_name: str, years: list[int], reader) -> dict[int, dict[str, int]]:
    import contextlib
    import io

    from initial_import_v3 import _build_context_from_fly
    from multi_league.data_fetchers.yahoo.yahoo_final_ranks import fetch_yahoo_final_ranks

    with contextlib.redirect_stdout(io.StringIO()):
        ctx, _ = _build_context_from_fly(
            db_name, data_dir_override=tempfile.mkdtemp(), reader=reader, credential_database_name=db_name
        )
        oauth = ctx.get_oauth_session()
    return {year: fetch_yahoo_final_ranks(oauth, ctx.get_league_id_for_year(year)) for year in years}


def provider_ranks_by_franchise(
    platform: str, db_name: str, rows_by_year: dict[int, pd.DataFrame], reader
) -> dict[int, dict[str, int]]:
    """{year: {franchise_id: final rank}} from the platform, keyed through team_key."""
    years = sorted(rows_by_year)
    if platform == "espn":
        league_id = str(next(iter(rows_by_year.values()))["league_id"].dropna().iloc[0]) if "league_id" in next(iter(rows_by_year.values())) else ""
        by_key = espn_final_ranks(db_name, league_id, years, reader)
    elif platform == "sleeper":
        league_ids = {
            year: str(rows["league_id"].dropna().iloc[0]) for year, rows in rows_by_year.items()
            if "league_id" in rows and rows["league_id"].notna().any()
        }
        by_key = sleeper_final_ranks(rows_by_year, league_ids)
    elif platform == "yahoo":
        by_key = yahoo_final_ranks(db_name, years, reader)
    else:
        return {}
    out: dict[int, dict[str, int]] = {}
    for year, rows in rows_by_year.items():
        key_to_fid = rows.dropna(subset=["team_key"]).groupby(rows["team_key"].astype(str))["franchise_id"].first().to_dict()
        out[year] = {str(key_to_fid[k]): r for k, r in (by_key.get(year) or {}).items() if k in key_to_fid}
    return out


# --------------------------------------------------------------------------- league driver


def _table_columns(reader, table: str) -> set[str]:
    rows = reader.query(
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_catalog = '___leagues' AND table_schema = 'public' AND table_name = {sql_literal(table)}",
        database="___leagues",
    )
    return {str(r["column_name"]) for r in rows}


def repair_league(db_name: str, platform: str, *, reader, current_season: int) -> dict[str, Any]:
    from multi_league.transformations.matchup.modules.playoff_bracket.sacko_rule import normalize_sacko_mode

    db = sql_literal(db_name)
    cols = ", ".join(FACT_COLUMNS + ["league_id"])
    facts = reader.query_df(f"SELECT {cols} FROM public.matchup WHERE db_name = {db} AND year < {int(current_season)}", database="___leagues")
    settings = reader.query_df(f"SELECT * FROM public.league_settings WHERE db_name = {db}", database="___leagues")
    try:
        rules = reader.query(f"SELECT sacko_mode FROM public.league_rules WHERE db_name = {db} LIMIT 1", database="___leagues")
    except Exception:
        rules = []
    sacko_mode = normalize_sacko_mode(rules[0].get("sacko_mode") if rules else None)
    report: dict[str, Any] = {"db": db_name, "platform": platform, "sacko_mode": sacko_mode, "seasons": []}
    if facts.empty:
        return report
    completed = sorted(int(y) for y in facts.loc[pd.to_numeric(facts["champion"], errors="coerce") == 1, "year"].unique())
    rows_by_year = {y: facts[facts["year"] == y].copy() for y in completed}
    try:
        ranks = provider_ranks_by_franchise(platform, db_name, rows_by_year, reader)
    except Exception as exc:  # noqa: BLE001 - placements still re-derive from games
        logger.warning(f"[{db_name}] provider final standings unavailable: {exc}")
        report["provider_error"] = repr(exc)[:200]
        ranks = {}
    settings_by_year = {int(r["year"]): r for r in settings.to_dict("records")}
    for year in completed:
        season_settings = tracer_settings(settings_by_year.get(year, {}), sacko_mode)
        if season_settings is None:
            continue
        plan = plan_season(rows_by_year[year], season_settings, ranks.get(year, {}), platform=platform)
        change = season_changes(plan, allow_champion=platform == "espn")
        change["provider_ranks"] = len(ranks.get(year, {}))
        report["seasons"].append(change)
    return report


def apply_league(report: dict[str, Any], *, writer, reader, run_id: str) -> dict[str, Any]:
    from merge_league_admin import _rebuild_league_derived

    changes = [c for c in report["seasons"] if c["placements"] or c["sacko_changed"] or c["champion_changed"]]
    if not changes:
        return {"applied": False}
    statements = []
    for table in REPAIRED_TABLES:
        statements += update_statements(report["db"], table, changes, _table_columns(reader, table))
    for stmt in statements:
        writer.execute(stmt, database="___leagues", timeout_seconds=300, server_timeout_seconds=280)
    derived = _rebuild_league_derived(target_db=report["db"], run_id=run_id[:200])
    return {"applied": True, "statements": len(statements), "derived_status": derived.get("status")}


def _jsonable(report: dict[str, Any]) -> dict[str, Any]:
    out = dict(report)
    out["seasons"] = [
        {**c, "placements": len(c["placements"]),
         "sacko_before": [f for _w, f in c["sacko_before"]], "sacko_after": [f for _w, f in c["sacko_after"]],
         "champion_before": [f for _w, f in c["champion_before"]], "champion_after": [f for _w, f in c["champion_after"]]}
        for c in report["seasons"]
    ]
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--platform", required=True, choices=["espn", "sleeper", "yahoo"])
    parser.add_argument("--db", action="append", help="League database name (repeatable). Default: every league on the platform.")
    parser.add_argument("--limit", type=int, help="At most N leagues.")
    parser.add_argument("--apply", action="store_true", help="Write the changes and rebuild derived tables. Default: dry run.")
    parser.add_argument("--report", type=Path, default=Path("repair_postseason_history.jsonl"), help="Per-league JSONL report (appended; done leagues are skipped).")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("multi_league").setLevel(logging.ERROR)

    from multi_league.core.date_utils import get_current_nfl_season_year
    from multi_league.core.readers.fly_reader import FlyReader

    reader = FlyReader()
    writer = None
    if args.apply:
        from multi_league.core.fly_writer import FlyWriter

        writer = FlyWriter()
    dbs = args.db or sorted(
        str(r["db_name"]) for r in reader.query(
            f"SELECT DISTINCT db_name FROM public.league_settings WHERE platform = {sql_literal(args.platform)}",
            database="___leagues",
        )
    )
    done = set()
    if args.report.exists():
        for line in args.report.read_text(encoding="utf-8").splitlines():
            rec = json.loads(line)
            if rec.get("applied") or not args.apply:
                done.add(rec["db"])
    todo = [d for d in dbs if d not in done][: args.limit or None]
    current_season = get_current_nfl_season_year()
    logger.info(f"{args.platform}: {len(todo)} leagues ({'apply' if args.apply else 'dry run'}); seasons before {current_season}")
    run_stamp = time.strftime("%Y%m%dT%H%M%S")
    with args.report.open("a", encoding="utf-8") as out:
        for i, db_name in enumerate(todo, 1):
            try:
                report = repair_league(db_name, args.platform, reader=reader, current_season=current_season)
                if args.apply:
                    report.update(apply_league(report, writer=writer, reader=reader, run_id=f"postseason-repair-{run_stamp}-{db_name}"))
                rec = _jsonable(report)
            except Exception as exc:  # noqa: BLE001 - one league never stops the fleet pass
                rec = {"db": db_name, "platform": args.platform, "error": repr(exc)[:400]}
            out.write(json.dumps(rec, default=str) + "\n")
            out.flush()
            seasons = rec.get("seasons") or []
            logger.info(
                f"[{i}/{len(todo)}] {db_name}: {sum(1 for s in seasons if s.get('sacko_team_changed'))} new Sacko "
                f"(+{sum(1 for s in seasons if s['sacko_changed'] and not s.get('sacko_team_changed'))} flag moved), "
                f"{sum(1 for s in seasons if s['champion_changed'])} champion, {sum(s['placements'] for s in seasons)} placement changes"
                + (f" ERROR {rec['error']}" if "error" in rec else "")
                + (f" applied={rec.get('applied')} derived={rec.get('derived_status')}" if args.apply and "error" not in rec else "")
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
