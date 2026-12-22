"""Yahoo's own playoff seeds replace computed ones only after brackets are shaped
and only when they agree with the bracket actually played (Joe 12-15)."""

import duckdb
import pandas as pd

from multi_league.data_fetchers.yahoo.yahoo_provider_seeds import (
    apply_yahoo_provider_seeds,
    fetch_standings_seeds,
    parse_standings_seeds,
    resolve_season_seeds,
)

TEAMS = ["a", "b", "c", "d", "e", "f", "g", "h"]


def _season(year=2025, platform="yahoo", playoffs=True, round2=True, ours=None):
    """8 teams, 6-team bracket: a,b byes; round 1 c-f, d-e (seeds 3v6, 4v5)."""
    ours = ours or {t: i + 1 for i, t in enumerate(TEAMS)}
    rows = []
    for t in TEAMS:
        for week in range(1, 4):
            rows.append(dict(db_name="lg", year=year, week=week, franchise_id=t, team_key=f"k.{t}",
                             opponent_franchise_id="x", is_playoffs=0, team_points=100.0,
                             final_playoff_seed=ours[t], platform=platform, placement_rank=None))
    if playoffs:
        for t, o in (("c", "f"), ("f", "c"), ("d", "e"), ("e", "d")):
            rows.append(dict(db_name="lg", year=year, week=4, franchise_id=t, team_key=f"k.{t}",
                             opponent_franchise_id=o, is_playoffs=1, team_points=100.0,
                             final_playoff_seed=ours[t], platform=platform, placement_rank=None))
        if round2:
            for t, o in (("a", "d"), ("d", "a"), ("b", "c"), ("c", "b")):
                rows.append(dict(db_name="lg", year=year, week=5, franchise_id=t, team_key=f"k.{t}",
                                 opponent_franchise_id=o, is_playoffs=1, team_points=100.0,
                                 final_playoff_seed=ours[t], platform=platform, placement_rank=None))
    return pd.DataFrame(rows)


YAHOO = {"k.b": 1, "k.a": 2, "k.c": 3, "k.d": 4, "k.e": 5, "k.f": 6, "k.g": None, "k.h": None}


def test_parse_standings_reads_playoff_seed_by_team_key():
    payload = {"fantasy_content": {"league": [{}, {"standings": [{"teams": {
        "0": {"team": [[{"team_key": "k.a"}], {}, {"team_standings": {"playoff_seed": "2", "rank": 1}}]},
        "1": {"team": [[{"team_key": "k.g"}], {}, {"team_standings": {"rank": 7}}]},
        "count": 2,
    }}]}]}}
    assert parse_standings_seeds(payload) == {"k.a": 2, "k.g": None}


def test_finished_season_takes_yahoo_seeds_and_numbers_unseeded_teams_after_them():
    seeds, outcome = resolve_season_seeds(_season(), YAHOO, playoff_teams=6)
    assert outcome == "applied"
    # Yahoo swaps a/b (both byes); g, h (no postseason game) keep our order after 6.
    assert seeds == {"b": 1, "a": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8}


def test_mid_playoffs_validates_from_round_one_before_byes_have_played():
    seeds, outcome = resolve_season_seeds(_season(round2=False), YAHOO, playoff_teams=6)
    assert outcome == "applied" and seeds["b"] == 1


def test_yahoo_seeds_that_contradict_the_played_bracket_are_not_used():
    wrong = dict(YAHOO, **{"k.c": 1, "k.b": 3})  # c played round 1, so cannot be a top-2 bye
    assert resolve_season_seeds(_season(), wrong, playoff_teams=6) == (None, "first_round_field_mismatch")


def test_in_season_takes_yahoo_seeds_when_every_playoff_slot_is_seeded():
    full = {f"k.{t}": i + 1 for i, t in enumerate(reversed(TEAMS))}
    seeds, outcome = resolve_season_seeds(_season(playoffs=False), full, playoff_teams=6)
    assert outcome == "applied" and seeds["h"] == 1
    # Without a consolation bracket Yahoo seeds only the playoff field
    # (killian_s_league 2026: 8 of 12); the rest keep our order after it.
    seeds, outcome = resolve_season_seeds(_season(playoffs=False), YAHOO, playoff_teams=6)
    assert outcome == "applied" and seeds == {"b": 1, "a": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8}


def test_in_season_rejects_seeds_short_of_the_playoff_field():
    short = {"k.a": 1, "k.b": 2, "k.c": 3, "k.d": 4}
    assert resolve_season_seeds(_season(playoffs=False), short, playoff_teams=6) == (None, "incomplete_in_season")
    # Unknown playoff size: Yahoo must seed the whole league.
    assert resolve_season_seeds(_season(playoffs=False), YAHOO, playoff_teams=None) == (None, "incomplete_in_season")


def test_seeds_with_a_gap_are_not_used():
    gap = dict(YAHOO, **{"k.f": 7})
    assert resolve_season_seeds(_season(), gap, playoff_teams=6) == (None, "seed_gap")
    assert resolve_season_seeds(_season(playoffs=False), gap, playoff_teams=6) == (None, "seed_gap")


class _Enricher:
    def __init__(self, con):
        self.con = con

    def _get_connection(self):
        return self.con

    def _qualified_name(self, table):
        return f"lg.public.{table}"

    def _get_table_columns(self, table):
        return {r[0] for r in self.con.execute(f"DESCRIBE lg.public.{table}").fetchall()}

    def _table_exists(self, table):
        return True

    def _db_filter(self, alias=""):
        return f"{alias + '.' if alias else ''}db_name = 'lg'"


class _Ctx:
    def get_oauth_session(self):
        return object()

    def get_league_id_for_year(self, year):
        return f"470.l.{year}"


def _db(frame):
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lg")
    con.execute("CREATE SCHEMA lg.public")
    con.register("src", frame)
    con.execute("CREATE TABLE lg.public.matchup AS SELECT * FROM src")
    con.execute("CREATE TABLE lg.public.league_settings AS SELECT 'lg' AS db_name, 2025 AS year, 6 AS playoff_teams "
                "UNION ALL SELECT 'lg', 2024, 6")
    return con


def test_apply_changes_only_final_playoff_seed_for_yahoo_seasons():
    frame = pd.concat([_season(), _season(year=2024, platform="espn")])
    con = _db(frame)
    other = [c for c in frame.columns if c != "final_playoff_seed"]
    before = con.execute(f"SELECT {', '.join(other)} FROM lg.public.matchup ORDER BY ALL").fetchall()

    outcomes = apply_yahoo_provider_seeds(_Enricher(con), _Ctx(), fetch=lambda session, key: YAHOO)

    assert outcomes == {2025: "applied"}  # the ESPN season is not Yahoo's to seed
    assert con.execute(f"SELECT {', '.join(other)} FROM lg.public.matchup ORDER BY ALL").fetchall() == before
    seeds = dict(con.execute(
        "SELECT franchise_id, max(final_playoff_seed) FROM lg.public.matchup WHERE year = 2025 GROUP BY 1").fetchall())
    assert seeds == {"b": 1, "a": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8}
    assert con.execute("SELECT count(DISTINCT final_playoff_seed) FROM lg.public.matchup WHERE year = 2025 "
                       "GROUP BY franchise_id ORDER BY 1 DESC LIMIT 1").fetchone()[0] == 1


def test_a_fetch_failure_keeps_our_seeds():
    con = _db(_season())
    before = con.execute("SELECT * FROM lg.public.matchup ORDER BY ALL").fetchall()

    def boom(session, key):
        raise TimeoutError("Yahoo down")

    assert apply_yahoo_provider_seeds(_Enricher(con), _Ctx(), fetch=boom) == {2025: "fetch_failed:TimeoutError"}
    assert con.execute("SELECT * FROM lg.public.matchup ORDER BY ALL").fetchall() == before


def test_fetch_gets_json_through_a_cookie_auth_session():
    """The cookie session defaults a missing format param to xml; ours asks for json."""
    from requests.cookies import RequestsCookieJar

    from multi_league.data_fetchers.yahoo.cookie_api_session import CookieYahooApiSession

    class Raw:
        def __init__(self):
            self.headers, self.cookies, self.calls = {}, RequestsCookieJar(), []

        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            if url.endswith("/crumb"):
                return type("R", (), {"status_code": 200, "content": b"<x><crumb>c</crumb></x>"})()
            return type("R", (), {"status_code": 200, "json": lambda self: {"teams": {
                "0": {"team": [[{"team_key": "k.a"}], {"team_standings": {"playoff_seed": "1"}}]}}}})()

    raw = Raw()
    session = CookieYahooApiSession({"cookies": [{"domain": ".yahoo.com", "name": "T", "value": "s"}]}, raw_session=raw)

    assert fetch_standings_seeds(session, "470.l.1") == {"k.a": 1}
    url, kwargs = raw.calls[-1]
    assert url.endswith("/league/470.l.1/standings") and kwargs["params"] == {"format": "json"}


def test_apply_runs_through_the_real_sql_enrichments_the_refresh_builds(tmp_path):
    """The import and refresh pass a real SQLEnrichments; its helpers must serve this step."""
    from multi_league.transformations.sql_enrichments import SQLEnrichments

    con = duckdb.connect()
    con.execute("CREATE SCHEMA public")
    con.register("src", _season())
    con.execute("CREATE TABLE public.matchup AS SELECT * FROM src")
    con.execute("CREATE TABLE public.league_settings AS SELECT 'lg' AS db_name, 2025 AS year, 6 AS playoff_teams")
    enricher = SQLEnrichments(db_name="lg", data_dir=str(tmp_path), quick=True, conn=con)

    assert apply_yahoo_provider_seeds(enricher, _Ctx(), fetch=lambda session, key: YAHOO) == {2025: "applied"}
    assert dict(con.execute("SELECT franchise_id, max(final_playoff_seed) FROM public.matchup GROUP BY 1").fetchall()) == {
        "b": 1, "a": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8}


# --- The seed step inside run_all (12-22): later seed copies and the Sacko see it ---

import inspect
import re

from multi_league.transformations.matchup.modules.playoff_bracket.sacko_rule import apply_sacko_rule

YAHOO_ALL = dict(YAHOO, **{"k.g": 8, "k.h": 7})  # Yahoo seeds every team; g, not h, is last


def _run_all_step_names():
    from multi_league.transformations.sql_enrichments import SQLEnrichments

    return re.findall(r'\(\s*"(\w+)",\s*(?:self\.|lambda)', inspect.getsource(SQLEnrichments.run_all))


def test_seed_step_runs_after_both_bracket_tracers_and_before_every_seed_copy():
    names = _run_all_step_names()
    step = names.index("apply_provider_seeds")
    assert names.index("shape_playoff_bracket_local") < names.index("shape_consolation_bracket_local") < step
    # Steps that copy or freeze final_playoff_seed must run after Yahoo's seed lands.
    for later in ("cumulative_records", "matchup_to_player", "build_schedule_from_matchup", "compute_season_result"):
        assert step < names.index(later), later


def _sacko_enricher(tmp_path, mode):
    from multi_league.transformations.sql_enrichments import SQLEnrichments

    con = duckdb.connect()
    con.execute("CREATE SCHEMA public")
    con.register("src", _season().assign(sacko=0, is_consolation=0, champion=0, loss=0))
    con.execute("CREATE TABLE public.matchup AS SELECT * FROM src")
    con.execute("CREATE TABLE public.league_settings AS SELECT 'lg' AS db_name, 2025 AS year, 6 AS playoff_teams")
    con.execute(f"CREATE TABLE public.league_rules AS SELECT 'lg' AS db_name, '{mode}' AS sacko_mode")
    return con, SQLEnrichments(db_name="lg", data_dir=str(tmp_path), quick=True, conn=con)


def _sacko(con):
    return con.execute("SELECT franchise_id, week FROM public.matchup WHERE sacko = 1 ORDER BY ALL").fetchall()


def test_seed_step_moves_the_regular_season_sacko_to_yahoos_last_seed(tmp_path):
    con, enricher = _sacko_enricher(tmp_path, "regular_season_last")
    # As the consolation tracer leaves it: our seeds make h (8) the regular-season last.
    apply_sacko_rule(con, "public.matchup", 2025, "regular_season_last", db_filter="db_name = 'lg'")
    assert _sacko(con) == [("h", 3)]

    enricher.provider_seed_hook = lambda enr: apply_yahoo_provider_seeds(enr, _Ctx(), fetch=lambda s, k: YAHOO_ALL)
    assert enricher.apply_provider_seeds() == 1

    assert _sacko(con) == [("g", 3)]  # Yahoo's last seed, on its last regular-season game


def test_seed_step_leaves_the_consolation_sacko_alone(tmp_path):
    con, enricher = _sacko_enricher(tmp_path, "consolation_bracket")
    con.execute("UPDATE public.matchup SET sacko = 1 WHERE franchise_id = 'h' AND week = 3")

    enricher.provider_seed_hook = lambda enr: apply_yahoo_provider_seeds(enr, _Ctx(), fetch=lambda s, k: YAHOO_ALL)
    assert enricher.apply_provider_seeds() == 1

    assert _sacko(con) == [("h", 3)]  # placement decides this mode; seeds do not


def test_seed_step_never_fails_the_import(tmp_path):
    con, enricher = _sacko_enricher(tmp_path, "regular_season_last")
    before = con.execute("SELECT * FROM public.matchup ORDER BY ALL").fetchall()

    assert enricher.apply_provider_seeds() == 0  # no hook: Sleeper, ESPN, corpus runs

    def boom(_enricher):
        raise RuntimeError("Yahoo down")

    enricher.provider_seed_hook = boom
    assert enricher.apply_provider_seeds() == 0
    assert con.execute("SELECT * FROM public.matchup ORDER BY ALL").fetchall() == before


def test_a_failed_seed_write_keeps_our_seeds_and_does_not_raise():
    con = _db(_season())
    before = con.execute("SELECT * FROM lg.public.matchup ORDER BY ALL").fetchall()

    class BrokenWrite(_Enricher):
        def _db_filter(self, alias=""):
            return "m.no_such_column = 1" if alias == "m" else super()._db_filter(alias)

    outcomes = apply_yahoo_provider_seeds(BrokenWrite(con), _Ctx(), fetch=lambda s, k: YAHOO)

    assert outcomes[2025].startswith("write_failed:")
    assert con.execute("SELECT * FROM lg.public.matchup ORDER BY ALL").fetchall() == before
