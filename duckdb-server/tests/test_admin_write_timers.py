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
    # An explicit checkpoint still closes and reopens the league file.
    assert _write(client, "___leagues", "CHECKPOINT").status_code == 200
    saved = _read(client, "SELECT result_json FROM merge_admin.league_delta_merge_state WHERE bundle_id = 'b1'")
    assert saved.json() == [{"result_json": '{"note":"a;b DROP"}'}]


# What the site sends when an owner saves league settings (settings-tables.ts,
# league-rules, keeper-config/apply and manager-settings routes).
_SETTINGS_SAVES = [
    "CREATE TABLE IF NOT EXISTS ___leagues.public.league_rules (db_name VARCHAR, sacko_mode VARCHAR, "
    "faab_budget DOUBLE, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);\n"
    "CREATE TABLE IF NOT EXISTS ___leagues.public.league_context (db_name VARCHAR, league_name VARCHAR);\n"
    "ALTER TABLE ___leagues.public.league_context ADD COLUMN IF NOT EXISTS is_private BOOLEAN DEFAULT FALSE",
    "ALTER TABLE ___leagues.public.league_rules ALTER COLUMN faab_budget SET DATA TYPE DOUBLE",
    "BEGIN TRANSACTION;\nDELETE FROM ___leagues.public.league_rules WHERE db_name = 'a';\n"
    "INSERT INTO ___leagues.public.league_rules (db_name, sacko_mode, updated_at) "
    "VALUES ('a', 'last; CHECKPOINT', CAST(CURRENT_TIMESTAMP AS TIMESTAMP));\nCOMMIT",
    "BEGIN TRANSACTION;\n-- rename a manager\nUPDATE ___leagues.public.matchup SET manager = 'Bobby' "
    "WHERE manager = 'Bob';\nUPDATE ___leagues.public.matchup SET manager = 'Bob' WHERE manager = 'Bobby';\nCOMMIT",
]


def test_settings_saves_never_interrupt_site_reads(client, monkeypatch):  # noqa: F811
    import main

    closes, answers, failures = [], [], []
    stop, real_close = threading.Event(), main.db.close_all
    monkeypatch.setattr(main.db, "close_all", lambda: (closes.append(1), real_close()))

    def browse():
        while not stop.is_set():
            response = _read(client, "SELECT COUNT(*) AS n, COUNT(DISTINCT manager) AS m FROM public.matchup")
            (answers if response.status_code == 200 else failures).append(response.json())

    browsers = [threading.Thread(target=browse) for _ in range(2)]  # The test pool has two connections.
    for thread in browsers:
        thread.start()
    try:
        for _ in range(4):
            for sql in _SETTINGS_SAVES:
                saved = _write(client, "___leagues", sql)
                assert saved.status_code == 200, saved.text
    finally:
        stop.set()
        for thread in browsers:
            thread.join(30)
    assert closes == [] and failures == []
    assert len(answers) > 10
    # A rename and its undo commit together, so no page ever sees half of one.
    assert {(row["n"], row["m"]) for rows in answers for row in rows} == {(2, 2)}
    rules = _read(client, "SELECT db_name, sacko_mode FROM public.league_rules")
    assert rules.json() == [{"db_name": "a", "sacko_mode": "last; CHECKPOINT"}]


def test_a_failed_settings_save_changes_nothing(client):  # noqa: F811
    with pytest.raises(Exception, match="no_such_table"):
        _write(client, "___leagues", "BEGIN TRANSACTION; DELETE FROM public.matchup; "
                                     "INSERT INTO public.no_such_table VALUES (1); COMMIT")
    assert _read(client, "SELECT COUNT(*) AS n FROM public.matchup").json() == [{"n": 2}]
    assert client.get("/ready").json()["ready"] is True
    assert _write(client, "___leagues", "INSERT INTO public.matchup VALUES (2024, 3, 'Eve')").status_code == 200


@pytest.mark.parametrize("database,sql,online", [
    ("___leagues", _RECEIPT, True),
    *[("___leagues", sql, True) for sql in _SETTINGS_SAVES],
    ("___leagues", _RECEIPT + "; CHECKPOINT", False),
    ("___leagues", "FORCE CHECKPOINT", False),
    ("___leagues", "VACUUM", False),
    ("___leagues", "SET memory_limit = '1GB'", False),
    ("___leagues", "ATTACH 'x.duckdb' AS x; INSERT INTO public.matchup SELECT * FROM x.t", False),
    ("___leagues", "/* note */ PRAGMA database_size", False),
    ("___leagues", " ; ", False),
    ("___ops", _RECEIPT, False),
    ("___ops_nfl", "UPDATE t SET a = 1", False),
])
def test_only_file_and_connection_statements_still_drain_reads(database, sql, online):
    import main

    assert main._league_write_stays_online(sql, database) is online
