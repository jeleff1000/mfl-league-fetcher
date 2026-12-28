"""Admin autocommit writes may checkpoint without an explicit CHECKPOINT SQL."""

import threading

import pytest

from tests.test_integration import client, data_dir  # noqa: F401


def _write(http_client, database, sql):
    return http_client.post("/query-rw", headers={"Authorization": "Bearer test-admin"},
                       json={"database": database, "sql": sql})


@pytest.mark.parametrize("database", ["___leagues", "___ops"])
def test_autocommit_checkpoint_does_not_arm_process_exit(client, data_dir, monkeypatch, database):  # noqa: F811
    import main

    create = _write(client, database,
                    "CREATE TABLE public.timer_canary (db_name VARCHAR, value INTEGER)")
    assert create.status_code == 200, create.text
    timers, exits, wal_sizes = [], [], []
    real_start = threading.Timer.start

    def start(timer):
        if timer.function.__name__ == "hard_exit":
            timer.interval = 0
            timers.append(timer)  # Fire deterministically at the autocommit boundary.
        else:
            real_start(timer)

    real_connect = main.db.connect_database
    wrapped = False
    insert = "INSERT INTO public.timer_canary VALUES ('timer_canary', 7)"

    class Connection:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, sql, *args, **kwargs):
            if sql == insert:
                for timer in timers:
                    timer.run()
            result = self.conn.execute(sql, *args, **kwargs)
            if sql == insert:
                wal = data_dir / f"{database}.duckdb.wal"
                wal_sizes.append(wal.stat().st_size if wal.exists() else 0)
            return result

    def connect(path, **kwargs):
        nonlocal wrapped
        conn = real_connect(path, **kwargs)
        if not wrapped and path.name == f"{database}.duckdb":
            wrapped = True
            conn.execute("SET checkpoint_threshold='1B'")
            return Connection(conn)
        return conn

    monkeypatch.setattr(threading.Timer, "start", start)
    monkeypatch.setattr(main.os, "_exit", exits.append)
    monkeypatch.setattr(main.db, "connect_database", connect)
    if database == "___ops":
        main.db.get_ops_connection().execute("SET checkpoint_threshold='1B'")
    response = _write(client, database, insert)
    assert response.status_code == 200, response.text
    if database == "___ops":
        wal = data_dir / "___ops.duckdb.wal"
        wal_sizes.append(wal.stat().st_size if wal.exists() else 0)
    assert wal_sizes == [0], "The insert must actually checkpoint, not just leave a WAL"
    persisted = _write(client, database,
                       "SELECT value FROM public.timer_canary WHERE db_name='timer_canary'")
    assert persisted.status_code == 200, persisted.text
    assert persisted.json() == [{"value": 7}]
    assert exits == []
    assert timers == []


@pytest.mark.parametrize("database", ["___leagues", "___ops"])
def test_admin_write_interrupt_still_returns_timeout_and_rolls_back(client, monkeypatch, database):  # noqa: F811
    import main

    create = _write(client, database,
                    "CREATE TABLE public.interrupt_canary (db_name VARCHAR, value HUGEINT)")
    assert create.status_code == 200, create.text
    monkeypatch.setattr(main, "ADMIN_QUERY_TIMEOUT", 0.02)
    response = _write(client, database,
                      "INSERT INTO public.interrupt_canary "
                      "SELECT 'interrupt_canary', SUM(i) FROM range(1000000000000) t(i)")
    assert response.status_code == 504, response.text
    monkeypatch.setattr(main, "ADMIN_QUERY_TIMEOUT", 5)
    persisted = _write(client, database,
                       "SELECT COUNT(*) AS n FROM public.interrupt_canary "
                       "WHERE db_name='interrupt_canary'")
    assert persisted.status_code == 200, persisted.text
    assert persisted.json() == [{"n": 0}]
    assert client.get("/ready").json()["ready"] is True


_RECEIPT = (
    "UPDATE merge_admin.league_delta_merge_state SET result_json = '{\"note\":\"a;b DROP\"}' "
    "WHERE db_name = 'league_a' AND bundle_id = 'b1' RETURNING bundle_id"
)


def _seed_receipt(http_client):
    created = _write(
        http_client, "___leagues",
        "CREATE SCHEMA IF NOT EXISTS merge_admin;"
        "CREATE TABLE IF NOT EXISTS merge_admin.league_delta_merge_state "
        "(db_name VARCHAR, bundle_id VARCHAR, result_json VARCHAR);"
        "INSERT INTO merge_admin.league_delta_merge_state (db_name, bundle_id, result_json) "
        "VALUES ('league_a', 'b1', '{}'), ('league_b', 'b2', '{}')",
    )
    assert created.status_code == 200, created.text


def _read(http_client, sql):
    return http_client.post("/query", headers={"Authorization": "Bearer test-read"},
                            json={"database": "___leagues", "sql": sql})


def test_import_receipt_commits_while_site_reads_keep_running(client, monkeypatch):  # noqa: F811
    """The site must answer while a finished import records its receipt."""
    import main

    _seed_receipt(client)
    closes, during = [], []
    real_close, real_write = main.db.close_all, main._execute_query_rw

    def write(sql, database):
        # The pool must still be serving at the moment the receipt is written.
        during.append((main._state["status"], main.db._pool.qsize()))
        response = _read(client, "SELECT COUNT(*) AS n FROM merge_admin.league_delta_merge_state")
        during.append((response.status_code, response.json()))
        return real_write(sql, database)

    monkeypatch.setattr(main.db, "close_all", lambda: (closes.append(1), real_close()))
    monkeypatch.setattr(main, "_execute_query_rw", write)
    response = _write(client, "___leagues", _RECEIPT)
    assert response.status_code == 200, response.text
    assert response.json() == [{"bundle_id": "b1"}]
    assert closes == []
    assert during == [("serving", main.db.POOL_SIZE), (200, [{"n": 2}])]
    saved = _read(client, "SELECT bundle_id, result_json FROM merge_admin.league_delta_merge_state ORDER BY 1")
    assert saved.json() == [
        {"bundle_id": "b1", "result_json": '{"note":"a;b DROP"}'},
        {"bundle_id": "b2", "result_json": "{}"},
    ]


def test_online_receipt_survives_a_later_close_and_reopen(client):  # noqa: F811
    _seed_receipt(client)
    assert _write(client, "___leagues", _RECEIPT).status_code == 200
    # Any other admin write still closes and reopens the league file.
    assert _write(client, "___leagues", "CREATE TABLE public.reopen_canary (i INTEGER)").status_code == 200
    saved = _read(client, "SELECT result_json FROM merge_admin.league_delta_merge_state WHERE bundle_id = 'b1'")
    assert saved.json() == [{"result_json": '{"note":"a;b DROP"}'}]


@pytest.mark.parametrize("database,sql", [
    ("___ops", _RECEIPT),
    ("___leagues", _RECEIPT + "; DELETE FROM public.matchup"),
    ("___leagues", _RECEIPT + "; CHECKPOINT"),
    ("___leagues", "UPDATE merge_admin.league_publish_generations SET generation = 1"),
    ("___leagues", "UPDATE public.matchup SET manager = 'merge_admin.league_delta_merge_state SET'"),
    ("___leagues", "DELETE FROM merge_admin.league_delta_merge_state"),
    ("___leagues", "ALTER TABLE merge_admin.league_delta_merge_state ADD COLUMN x INTEGER"),
])
def test_only_a_single_receipt_update_skips_the_drain(database, sql):
    import main

    assert main._is_import_receipt_update(_RECEIPT, "___leagues") is True
    assert main._is_import_receipt_update(sql, database) is False
