"""The Sacko rule the pipeline uses is the one last saved in Settings."""

from __future__ import annotations

import duckdb
import pytest

import multi_league.transformations.matchup.sql_matchup_enrichments as sme
from initial_import_v3 import _overlay_saved_league_rules
from multi_league.transformations.matchup.sql_matchup_enrichments import MatchupEnrichmentsMixin


class _Enricher:
    db_name = "good_old_boys_20"

    def __init__(self, conn, has_table=True):
        self.conn, self.has_table = conn, has_table

    def _table_exists(self, name):
        return self.has_table

    def _get_connection(self):
        return self.conn

    def _qualified_name(self, name):
        return name


def _local(mode):
    conn = duckdb.connect()
    conn.execute("CREATE TABLE league_rules (db_name VARCHAR, sacko_mode VARCHAR)")
    if mode is not None:
        conn.execute("INSERT INTO league_rules VALUES ('good_old_boys_20', ?)", [mode])
    return conn


class _Reader:
    def __init__(self, rows=None, exc=None):
        self.rows, self.exc = rows, exc
        self.MAX_RETRIES = self.TIMEOUT_SECONDS = None

    def query(self, sql, database=None):
        if self.exc:
            raise self.exc
        return self.rows


@pytest.fixture
def fly(monkeypatch):
    holder = {"reader": _Reader(rows=[])}
    monkeypatch.setattr(sme, "FlyReader", lambda: holder["reader"])
    return holder


def test_local_league_rules_row_wins(fly):
    fly["reader"] = _Reader(rows=[{"sacko_mode": "consolation_bracket"}])

    assert MatchupEnrichmentsMixin._resolve_sacko_mode(_Enricher(_local("regular_season_last"))) == "regular_season_last"


def test_fly_row_is_used_when_no_local_row(fly):
    fly["reader"] = _Reader(rows=[{"sacko_mode": "regular_season_last"}])

    assert MatchupEnrichmentsMixin._resolve_sacko_mode(_Enricher(_local(None))) == "regular_season_last"


def test_unreadable_rules_mean_the_default(fly):
    fly["reader"] = _Reader(exc=RuntimeError("fly down"))

    assert MatchupEnrichmentsMixin._resolve_sacko_mode(_Enricher(duckdb.connect(), has_table=False)) == "consolation_bracket"


def test_reimport_keeps_the_settings_choice_over_the_import_time_json():
    # good_old_boys_20: imported with regular_season_last, then changed in Settings.
    reader = _Reader(rows=[{"sacko_mode": "consolation_bracket", "faab_budget": None, "league_format": "redraft"}])

    merged = _overlay_saved_league_rules(reader, "good_old_boys_20", {"sacko_mode": "regular_season_last"})

    assert merged == {"sacko_mode": "consolation_bracket", "league_format": "redraft"}


def test_reimport_falls_back_to_the_json_copy_when_the_table_is_unreadable():
    rules = {"sacko_mode": "regular_season_last"}

    assert _overlay_saved_league_rules(_Reader(exc=RuntimeError("no table")), "x", rules) == rules
    assert _overlay_saved_league_rules(_Reader(rows=[]), "x", rules) == rules
    assert _overlay_saved_league_rules(_Reader(rows=[]), "x", None) is None
