from __future__ import annotations

import duckdb

from multi_league.transformations.aggregation.aggregate_matchup_context import _build_seed_snapshot_select


def test_seed_snapshot_prefers_frozen_final_playoff_seed():
    sql = _build_seed_snapshot_select(has_final_playoff_seed=True)

    assert "COALESCE(ARG_MAX(final_playoff_seed, week) FILTER (WHERE final_playoff_seed IS NOT NULL)" in sql
    assert "COALESCE(CAST(is_consolation AS INT), 0) = 0" in sql
    assert "COALESCE(CAST(is_bye_week AS INT), 0) = 0" in sql


def test_seed_snapshot_can_fallback_without_final_playoff_seed():
    sql = _build_seed_snapshot_select(has_final_playoff_seed=False)

    assert "MAX(final_playoff_seed)" not in sql
    assert "ARG_MAX(" in sql


def test_seed_snapshot_takes_the_latest_week_not_the_worst_seed():
    """kmffl 2026: rows carried stale freezes (Jason 2,3,2), so MAX reported 3."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE m AS SELECT * FROM (VALUES ('Jason', 10, 2, 2), ('Jason', 11, 3, 2), ('Jason', 14, 2, 2))"
        " AS t(franchise_id, week, final_playoff_seed, playoff_seed_to_date)"
    )
    sql = _build_seed_snapshot_select(
        has_final_playoff_seed=True, has_is_playoffs=False, has_is_consolation=False, has_is_bye_week=False
    )
    assert con.execute(f"SELECT franchise_id{sql} FROM m GROUP BY franchise_id").fetchall() == [("Jason", 2)]

