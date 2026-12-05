"""publish_diff_stats measures a publish without changing it.

The scenario mirrors a weekly refresh: one league's active-season rows are
deleted and re-inserted (mostly identical), one value changes, a historical
rank moves between two players, and another league is never touched.
"""

import json

import duckdb
import pytest

import publish_diff_stats


@pytest.fixture
def conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "___leagues.duckdb"))
    conn.execute("CREATE SCHEMA public")
    conn.execute(
        "CREATE TABLE public.player_fantasy (db_name VARCHAR, year INTEGER, week INTEGER, "
        "NFL_player_id VARCHAR, points DOUBLE, pos_rank INTEGER, last_updated TIMESTAMP)"
    )
    rows = []
    for db in ("alpha", "beta"):
        for year in (2025, 2026):
            for week in range(1, 11):
                for pid, rank in (("p1", 1), ("p2", 2)):
                    rows.append((db, year, week, pid, float(week), rank))
    conn.executemany(
        "INSERT INTO public.player_fantasy VALUES (?, ?, ?, ?, ?, ?, current_timestamp)", rows
    )
    conn.execute("CHECKPOINT")
    yield conn
    conn.close()


def _publish(conn):
    """Active-season DELETE+INSERT of alpha with one real change, plus a rank swap in 2025."""
    conn.execute("BEGIN TRANSACTION")
    conn.execute(
        "CREATE TEMP TABLE incoming AS SELECT * FROM public.player_fantasy WHERE db_name='alpha' AND year=2026"
    )
    conn.execute("UPDATE incoming SET points = 99 WHERE week = 10 AND NFL_player_id = 'p1'")
    conn.execute("DELETE FROM public.player_fantasy WHERE db_name='alpha' AND year=2026")
    conn.execute(
        "INSERT INTO public.player_fantasy SELECT db_name, year, week, NFL_player_id, points, pos_rank, "
        "current_timestamp FROM incoming"
    )
    # Rank recompute reaching into history: p1/p2 swap ranks in 2025 week 3.
    conn.execute(
        "UPDATE public.player_fantasy SET pos_rank = 3 - pos_rank "
        "WHERE db_name='alpha' AND year=2025 AND week=3"
    )
    conn.execute("COMMIT")


def _stats(conn):
    rows = conn.execute(
        "SELECT lane, bundle_id, db_names, rewritten_rows, changed_rows, league_rows, stats_json "
        "FROM merge_admin.publish_diff_stats"
    ).fetchall()
    assert len(rows) == 1
    return rows[0]


def test_counts_rewritten_vs_changed_rows_and_columns(conn):
    probe = publish_diff_stats.begin(conn, ["alpha"], lane="fleet", bundle_id="b1")
    assert probe is not None
    _publish(conn)
    publish_diff_stats.finish(probe)

    lane, bundle_id, db_names, rewritten, changed, league_rows, stats_json = _stats(conn)
    assert (lane, bundle_id, db_names) == ("fleet", "b1", ["alpha"])
    stats = json.loads(stats_json)
    table = stats["tables"]["player_fantasy"]

    # 2026: all 20 rows deleted and re-inserted, only 1 actually differs.
    assert table["years"]["2026"] == {"before": 20, "after": 20, "unchanged": 19, "rewritten": 20}
    # 2025: the rank swap changed 2 rows (UPDATE rewrites only those).
    assert table["years"]["2025"]["unchanged"] == 18
    assert changed == 3
    assert rewritten >= 22
    assert league_rows == 40
    # A rank moving between players is caught even though the rank values are the same set.
    assert table["changed_columns"] == {"points": ["2026"], "pos_rank": ["2025"]}
    # last_updated is server-stamped on every write and is not a change.
    assert "last_updated" not in table["changed_columns"]


def test_untouched_league_is_not_measured(conn):
    probe = publish_diff_stats.begin(conn, ["beta"], lane="delta", bundle_id="b2")
    _publish(conn)  # only alpha changes
    publish_diff_stats.finish(probe)
    *_, changed, league_rows, stats_json = _stats(conn)
    assert changed == 0
    assert league_rows == 40
    assert json.loads(stats_json)["tables"] == {}


def test_disabled_and_oversized_publishes_are_skipped(conn, monkeypatch):
    monkeypatch.setenv("PUBLISH_DIFF_STATS", "0")
    assert publish_diff_stats.begin(conn, ["alpha"], lane="fleet", bundle_id="off") is None

    monkeypatch.setenv("PUBLISH_DIFF_STATS", "1")
    monkeypatch.setenv("PUBLISH_DIFF_STATS_MAX_ROWS", "10")
    probe = publish_diff_stats.begin(conn, ["alpha"], lane="fleet", bundle_id="big")
    publish_diff_stats.finish(probe)
    *_, stats_json = _stats(conn)
    assert "exceeds" in json.loads(stats_json)["skipped"]


def test_measurement_failure_never_raises(conn, monkeypatch):
    probe = publish_diff_stats.begin(conn, ["alpha"], lane="fleet", bundle_id="b3")

    def boom(*_args, **_kwargs):
        raise RuntimeError("capture failed")

    monkeypatch.setattr(probe, "_capture", boom)
    _publish(conn)
    publish_diff_stats.finish(probe)  # must not raise
    assert probe.closed


def test_values_swapped_between_columns_are_a_change(conn):
    probe = publish_diff_stats.begin(conn, ["alpha"], lane="fleet", bundle_id="swap")
    conn.execute(
        "UPDATE public.player_fantasy SET points = pos_rank, pos_rank = CAST(points AS INTEGER) "
        "WHERE db_name='alpha' AND year=2025 AND week=2"
    )  # week 2 rows: (points 2.0, rank 1) -> (1.0, 2) and (2.0, 2) -> (2.0, 2) unchanged
    publish_diff_stats.finish(probe)
    *_, changed, _league_rows, stats_json = _stats(conn)
    assert changed == 1
    assert set(json.loads(stats_json)["tables"]["player_fantasy"]["changed_columns"]) == {"points", "pos_rank"}
