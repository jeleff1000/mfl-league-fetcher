"""Site reads must keep working while the server does its own file housekeeping."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from tests.test_integration import client, data_dir  # noqa: F401


def _query(http_client, sql, database="___leagues"):
    return http_client.post("/query", headers={"Authorization": "Bearer test-read"},
                            json={"database": database, "sql": sql})


def _write(http_client, sql, database="___ops"):
    return http_client.post("/query-rw", headers={"Authorization": "Bearer test-admin"},
                            json={"database": database, "sql": sql})


def _publish_rows(main, sql):
    """Commit like a league merge: its own connection, read pool still open."""
    conn = main.db.connect_database(main.db.get_data_dir() / "___leagues.duckdb",
                                    data_dir=main.db.get_data_dir())
    try:
        conn.execute(sql)
    finally:
        conn.close()


def _checkpoint(http_client, main):
    async def run():
        return await main._checkpoint_if_due("test", force=True)

    return http_client.portal.start_task_soon(run)


def test_reads_continue_and_league_writes_wait_during_checkpoints(client, monkeypatch):  # noqa: F811
    import main

    assert _write(client, "CREATE TABLE public.canary (v INTEGER); INSERT INTO public.canary VALUES (7)").status_code == 200
    _publish_rows(main, "INSERT INTO public.matchup VALUES (2025, 1, 'Cara')")
    wal = {name: main.db.get_data_dir() / f"{name}.duckdb.wal" for name in ("___leagues", "___ops")}
    assert _write(client, "INSERT INTO public.canary VALUES (8)").status_code == 200
    assert all(path.exists() and path.stat().st_size for path in wal.values())

    names, seen = ("___ops.duckdb", "___leagues.duckdb"), []
    entered = {name: threading.Event() for name in names}
    release = {name: threading.Event() for name in names}
    real = main._checkpoint_connection_if_wal_large

    def paused(conn, path, **kwargs):
        seen.append(path.name)
        entered[path.name].set()
        assert release[path.name].wait(20)
        return real(conn, path, **kwargs)

    monkeypatch.setattr(main, "_checkpoint_connection_if_wal_large", paused)
    done = _checkpoint(client, main)
    try:
        for name in names:
            assert entered[name].wait(20)
            ready = client.get("/ready")
            assert ready.status_code == 200 and ready.json()["accepting_queries"] is True
            league = _query(client, "SELECT COUNT(*) AS n FROM public.matchup")
            assert (league.status_code, league.json()) == (200, [{"n": 3}])
            ops = _query(client, "SELECT MAX(v) AS v FROM public.canary", "___ops")
            assert (ops.status_code, ops.json()) == (200, [{"v": 8}])
            assert main._merge_lock.locked()  # Every league writer queues behind this.
            release[name].set()
    finally:
        for event in release.values():
            event.set()
    assert done.result(timeout=30) is True
    assert seen == list(names)
    assert main._checkpoint_telemetry["status"] == "succeeded"
    assert not any(path.exists() and path.stat().st_size for path in wal.values())
    assert _query(client, "SELECT COUNT(*) AS n FROM public.matchup").json() == [{"n": 3}]
    assert not main._ops_rebuild_shared.is_set() and not main._ops_rebuild_lock.locked()
    # The control connection was not disturbed and still accepts writes.
    assert _write(client, "INSERT INTO public.canary VALUES (9)").status_code == 200
    assert _query(client, "SELECT COUNT(*) AS n FROM public.canary", "___ops").json() == [{"n": 3}]


def test_checkpoint_runs_beside_an_open_read_transaction(client):  # noqa: F811
    import main

    reader = main.db.acquire_connection()
    try:
        reader.execute("BEGIN")
        assert reader.execute("SELECT COUNT(*) FROM public.matchup").fetchone() == (2,)
        _publish_rows(main, "DELETE FROM public.matchup WHERE week=1; INSERT INTO public.matchup VALUES (2025, 1, 'Cara'), (2025, 2, 'Dan')")
        assert _checkpoint(client, main).result(timeout=30) is True
        # The open reader keeps its own snapshot; new readers see the publish.
        assert reader.execute("SELECT COUNT(*) FROM public.matchup").fetchone() == (2,)
        assert _query(client, "SELECT COUNT(*) AS n FROM public.matchup").json() == [{"n": 3}]
        reader.execute("COMMIT")
    finally:
        main.db.release_connection(reader)


def test_checkpoint_blocked_by_a_writer_is_retried_not_fatal(client):  # noqa: F811
    import main

    _publish_rows(main, "INSERT INTO public.matchup VALUES (2024, 3, 'Eve')")  # Leaves a WAL.
    writer = main.db.connect_database(main.db.get_data_dir() / "___leagues.duckdb",
                                      data_dir=main.db.get_data_dir())
    try:
        writer.execute("BEGIN")
        # A plain insert does not block DuckDB's checkpoint; an update does.
        writer.execute("UPDATE public.matchup SET manager = 'Bobby' WHERE manager = 'Bob'")
        states = {"___leagues": main._storage_wal_states()["___leagues"]}
        assert main._checkpoint_due_databases(states, reason="test", force=True) is False
        assert main._checkpoint_telemetry["status"] == "deferred"
        assert main._storage_health.snapshot()["healthy"] is True
        writer.execute("COMMIT")
    finally:
        writer.close()
    assert _checkpoint(client, main).result(timeout=30) is True
    assert _query(client, "SELECT COUNT(*) AS n FROM public.matchup").json() == [{"n": 3}]


def test_metadata_reads_wait_only_until_a_publish_shares_ops(client):  # noqa: F811
    import main

    assert _write(client, "CREATE TABLE public.canary (v INTEGER); INSERT INTO public.canary VALUES (7)").status_code == 200
    with ThreadPoolExecutor(max_workers=1) as pool:
        with main._ops_rebuild_lock:
            waiting = pool.submit(_query, client, "SELECT v FROM public.canary", "___ops")
            time.sleep(0.4)
            assert not waiting.done()  # Exclusive work still holds reads back.
            with main._ops_shared_phase():
                assert waiting.result(timeout=10).json() == [{"v": 7}]
                assert _query(client, "SELECT v FROM public.canary", "___ops").json() == [{"v": 7}]
            assert main._ops_rebuild_lock.locked()
    assert not main._ops_rebuild_lock.locked()


def test_a_connection_goes_back_to_the_pool_without_an_open_read(client):  # noqa: F811
    import main

    conn = main.db.acquire_connection(timeout=5)
    assert conn.execute("SELECT manager FROM public.matchup").fetchone()
    main.db.release_connection(conn)
    _publish_rows(main, "UPDATE public.matchup SET manager = 'Bobby' WHERE manager = 'Bob'")
    assert _checkpoint(client, main).result(timeout=30) is True
    assert main._checkpoint_telemetry["status"] == "succeeded"
