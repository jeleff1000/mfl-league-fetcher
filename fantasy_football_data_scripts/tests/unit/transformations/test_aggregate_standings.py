import duckdb
import pytest


def _db_name(conn) -> str:
    return conn.execute("SELECT current_database()").fetchone()[0]


def test_aggregate_standings_raises_when_franchise_id_missing():
    """Bug #1.7: warn-and-skip on missing franchise_id is replaced with a
    loud KeyError so the franchise_id no-fallback invariant fails fast
    rather than producing silently-empty standings_by_year rows."""
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)

    # matchup table has opponent_franchise_id but NOT franchise_id
    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR,
            year INTEGER,
            week INTEGER,
            manager VARCHAR,
            opponent VARCHAR,
            opponent_franchise_id VARCHAR,
            team_points DOUBLE
        )
        """
    )

    with pytest.raises(KeyError, match="franchise_id"):
        aggregate_standings(conn, db_name, [2024])


def test_aggregate_standings_raises_when_opponent_franchise_id_missing():
    """Bug #1.7: warn-and-skip on missing opponent_franchise_id is replaced
    with a loud KeyError."""
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)

    # matchup table has franchise_id but NOT opponent_franchise_id
    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR,
            year INTEGER,
            week INTEGER,
            manager VARCHAR,
            franchise_id VARCHAR,
            opponent VARCHAR,
            team_points DOUBLE
        )
        """
    )

    with pytest.raises(KeyError, match="opponent_franchise_id"):
        aggregate_standings(conn, db_name, [2024])


def test_aggregate_standings_marks_unfinished_active_season_in_progress():
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)
    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR, year INTEGER, week INTEGER, manager VARCHAR,
            team_name VARCHAR, opponent VARCHAR, team_points DOUBLE,
            opponent_points DOUBLE, win INTEGER, loss INTEGER,
            is_playoffs INTEGER, playoff_round VARCHAR,
            consolation_round VARCHAR, champion INTEGER, sacko INTEGER,
            is_consolation INTEGER, final_playoff_seed INTEGER,
            is_bye_week INTEGER, franchise_id VARCHAR,
            opponent_franchise_id VARCHAR, above_league_median INTEGER
        )
        """
    )
    conn.executemany(
        "INSERT INTO public.matchup VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (db_name, 2026, 1, "A", "Alpha", "B", 100.0, 90.0, 1, 0, 0, None, None, 0, 0, 0, None, 0, "fa", "fb", 1),
            (db_name, 2026, 1, "B", "Beta", "A", 90.0, 100.0, 0, 1, 0, None, None, 0, 0, 0, None, 0, "fb", "fa", 0),
        ],
    )

    aggregate_standings(conn, db_name, [2026], active_season=2026)

    assert conn.execute(
        "SELECT DISTINCT final_result FROM public.standings_by_year"
    ).fetchall() == [("In Progress",)]


def test_aggregate_standings_normalizes_text_week_columns():
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)

    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR,
            year INTEGER,
            week VARCHAR,
            manager VARCHAR,
            team_name VARCHAR,
            opponent VARCHAR,
            team_points DOUBLE,
            opponent_points DOUBLE,
            win VARCHAR,
            loss VARCHAR,
            is_playoffs VARCHAR,
            playoff_round VARCHAR,
            consolation_round VARCHAR,
            champion VARCHAR,
            sacko VARCHAR,
            is_consolation VARCHAR,
            final_playoff_seed VARCHAR,
            is_bye_week VARCHAR,
            franchise_id VARCHAR,
            opponent_franchise_id VARCHAR,
            above_league_median VARCHAR
        )
        """
    )
    conn.execute(
        f"""
        CREATE TABLE public.league_settings (
            db_name VARCHAR DEFAULT '{db_name}',
            year INTEGER,
            uses_median BOOLEAN
        )
        """
    )
    conn.execute(f"INSERT INTO public.league_settings VALUES ('{db_name}', 2024, TRUE)")

    rows = [
        (
            db_name,
            2024,
            "1",
            "Alice",
            "Alpha",
            "Bob",
            110.0,
            100.0,
            "1",
            "0",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "1",
            "0",
            "A",
            "B",
            "1",
        ),
        (
            db_name,
            2024,
            "1",
            "Bob",
            "Beta",
            "Alice",
            100.0,
            110.0,
            "0",
            "1",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "2",
            "0",
            "B",
            "A",
            "0",
        ),
        (
            db_name,
            2024,
            "15",
            "Alice",
            "Alpha",
            "Bob",
            120.0,
            90.0,
            "1",
            "0",
            "1",
            "championship",
            None,
            "1",
            "0",
            "0",
            "1",
            "0",
            "A",
            "B",
            "1",
        ),
        (
            db_name,
            2024,
            "15",
            "Bob",
            "Beta",
            "Alice",
            90.0,
            120.0,
            "0",
            "1",
            "1",
            "championship",
            None,
            "0",
            "0",
            "0",
            "2",
            "0",
            "B",
            "A",
            "0",
        ),
    ]
    conn.executemany(
        "INSERT INTO public.matchup VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows
    )

    aggregate_standings(conn, db_name, [2024])

    result = conn.execute(
        """
        SELECT manager, wins, losses, above_median_wins, total_wins, final_result, seed
        FROM public.standings_by_year
        ORDER BY seed
        """
    ).fetchall()

    assert result == [
        ("Alice", 1, 0, 1, 2, "Won Championship", 1),
        ("Bob", 0, 1, 0, 0, "Lost Championship", 2),
    ]


def test_median_record_counts_only_regular_season_games():
    """quarter_mile_league 2025: a consolation-bracket week's median result was added to
    total_wins (moony84 showed 12 total wins; Sleeper's regular season record is 11-17).
    Median wins/losses use the same regular-season scope as head-to-head wins/losses."""
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)
    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR, year INTEGER, week INTEGER, manager VARCHAR, team_name VARCHAR,
            opponent VARCHAR, team_points DOUBLE, opponent_points DOUBLE, win INTEGER, loss INTEGER,
            is_playoffs INTEGER, playoff_round VARCHAR, consolation_round VARCHAR, champion INTEGER,
            sacko INTEGER, is_consolation INTEGER, final_playoff_seed INTEGER, is_bye_week INTEGER,
            franchise_id VARCHAR, opponent_franchise_id VARCHAR, above_league_median INTEGER
        )
        """
    )
    conn.execute(f"CREATE TABLE public.league_settings (db_name VARCHAR, year INTEGER, uses_median BOOLEAN)")
    conn.execute(f"INSERT INTO public.league_settings VALUES ('{db_name}', 2024, TRUE)")
    rows = [
        # Regular season: Alice wins and beats the median.
        (db_name, 2024, 1, "Alice", "Alpha", "Bob", 110.0, 100.0, 1, 0, 0, None, None, 0, 0, 0, 1, 0, "A", "B", 1),
        (db_name, 2024, 1, "Bob", "Beta", "Alice", 100.0, 110.0, 0, 1, 0, None, None, 0, 0, 0, 2, 0, "B", "A", 0),
        # Consolation bracket week: Bob wins and beats the median; not a standings game.
        (db_name, 2024, 15, "Alice", "Alpha", "Bob", 90.0, 120.0, 0, 1, 0, None, "consolation", 0, 0, 1, 1, 0, "A", "B", 0),
        (db_name, 2024, 15, "Bob", "Beta", "Alice", 120.0, 90.0, 1, 0, 0, None, "consolation", 0, 0, 1, 2, 0, "B", "A", 1),
    ]
    conn.executemany(f"INSERT INTO public.matchup VALUES ({', '.join(['?'] * 21)})", rows)

    aggregate_standings(conn, db_name, [2024])

    result = conn.execute(
        """
        SELECT manager, wins, losses, above_median_wins, above_median_losses, total_wins, total_losses
        FROM public.standings_by_year ORDER BY manager
        """
    ).fetchall()
    assert result == [
        ("Alice", 1, 0, 1, 0, 2, 0),
        ("Bob", 0, 1, 0, 1, 0, 2),
    ]


def test_aggregate_standings_keeps_duplicate_manager_names_separate_by_franchise_id():
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)

    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR,
            year INTEGER,
            week VARCHAR,
            manager VARCHAR,
            team_name VARCHAR,
            opponent VARCHAR,
            opponent_franchise_id VARCHAR,
            team_points DOUBLE,
            opponent_points DOUBLE,
            win VARCHAR,
            loss VARCHAR,
            is_playoffs VARCHAR,
            playoff_round VARCHAR,
            consolation_round VARCHAR,
            champion VARCHAR,
            sacko VARCHAR,
            is_consolation VARCHAR,
            final_playoff_seed VARCHAR,
            is_bye_week VARCHAR,
            franchise_id VARCHAR,
            above_league_median VARCHAR
        )
        """
    )
    conn.execute(
        f"""
        CREATE TABLE public.league_settings (
            db_name VARCHAR DEFAULT '{db_name}',
            year INTEGER,
            uses_median BOOLEAN
        )
        """
    )
    conn.execute(f"INSERT INTO public.league_settings VALUES ('{db_name}', 2024, FALSE)")

    rows = [
        (
            db_name,
            2024,
            "1",
            "Alex",
            "Alpha",
            "Bob",
            "fid_b",
            110.0,
            90.0,
            "1",
            "0",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "1",
            "0",
            "fid_a",
            "0",
        ),
        (
            db_name,
            2024,
            "1",
            "Bob",
            "Beta",
            "Alex",
            "fid_a",
            90.0,
            110.0,
            "0",
            "1",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "2",
            "0",
            "fid_b",
            "0",
        ),
        (
            db_name,
            2024,
            "1",
            "Alex",
            "Gamma",
            "Carl",
            "fid_d",
            95.0,
            100.0,
            "0",
            "1",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "3",
            "0",
            "fid_c",
            "0",
        ),
        (
            db_name,
            2024,
            "1",
            "Carl",
            "Delta",
            "Alex",
            "fid_c",
            100.0,
            95.0,
            "1",
            "0",
            "0",
            None,
            None,
            "0",
            "0",
            "0",
            "4",
            "0",
            "fid_d",
            "0",
        ),
    ]
    conn.executemany(
        "INSERT INTO public.matchup VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )

    aggregate_standings(conn, db_name, [2024])

    result = conn.execute(
        """
        SELECT manager, franchise_id, team_name, wins, losses
        FROM public.standings_by_year
        ORDER BY franchise_id
        """
    ).fetchall()

    assert result == [
        ("Alex", "fid_a", "Alpha", 1, 0),
        ("Bob", "fid_b", "Beta", 0, 1),
        ("Alex", "fid_c", "Gamma", 0, 1),
        ("Carl", "fid_d", "Delta", 1, 0),
    ]


def test_in_progress_seed_is_latest_week_not_worst_week():
    # harvest_ffl 2026: final_playoff_seed is a weekly snapshot. Gombita went
    # 4,4,3,2,... to 1 and ROBERT 1,...,1 to 2; MAX showed 4 and 2 - each team's
    # worst seed - producing duplicate, out-of-order standings.
    from multi_league.transformations.aggregation.aggregate_standings import aggregate_standings

    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA IF NOT EXISTS public")
    db_name = _db_name(conn)
    conn.execute(
        """
        CREATE TABLE public.matchup (
            db_name VARCHAR, year INTEGER, week INTEGER, manager VARCHAR,
            team_name VARCHAR, opponent VARCHAR, team_points DOUBLE,
            opponent_points DOUBLE, win INTEGER, loss INTEGER,
            is_playoffs INTEGER, playoff_round VARCHAR,
            consolation_round VARCHAR, champion INTEGER, sacko INTEGER,
            is_consolation INTEGER, final_playoff_seed INTEGER,
            is_bye_week INTEGER, franchise_id VARCHAR,
            opponent_franchise_id VARCHAR, above_league_median INTEGER
        )
        """
    )
    row = lambda week, mgr, opp, pts, opp_pts, win, seed: (  # noqa: E731
        db_name, 2026, week, mgr, mgr + " team", opp, pts, opp_pts, win, 1 - win,
        0, None, None, 0, 0, 0, seed, 0, "f_" + mgr, "f_" + opp, None,
    )
    conn.executemany(
        "INSERT INTO public.matchup VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            row(1, "Gombita", "ROBERT", 90.0, 100.0, 0, 2),
            row(1, "ROBERT", "Gombita", 100.0, 90.0, 1, 1),
            row(2, "Gombita", "ROBERT", 130.0, 100.0, 1, 2),
            row(2, "ROBERT", "Gombita", 100.0, 130.0, 0, 1),
            row(3, "Gombita", "ROBERT", 120.0, 100.0, 1, 1),
            row(3, "ROBERT", "Gombita", 100.0, 120.0, 0, 2),
        ],
    )

    aggregate_standings(conn, db_name, [2026], active_season=2026)

    assert conn.execute(
        "SELECT manager, wins, losses, seed FROM public.standings_by_year ORDER BY seed"
    ).fetchall() == [("Gombita", 2, 1, 1), ("ROBERT", 1, 2, 2)]
