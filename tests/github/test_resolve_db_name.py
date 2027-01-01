from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path

import pytest


SCRIPT_PATH = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "resolve_db_name.py"


def load_module():
    spec = importlib.util.spec_from_file_location("resolve_db_name_under_test", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(("names_with_games", "expected"), [
    ({"yk_jff_vilde_hatzooleh_league"}, "yk_jff_vilde_hatzooleh_league"),
    (set(), "make_ff_great_again_2"),
    ({"make_ff_great_again_2"}, "make_ff_great_again_2"),
    ({"yk_jff_vilde_hatzooleh_league", "make_ff_great_again_2"}, "make_ff_great_again_2"),
])
@pytest.mark.parametrize("registered_in", ["inventory", "mapping table"])
def test_the_name_that_already_has_games_wins_over_the_requested_name(
    monkeypatch, names_with_games, expected, registered_in,
):
    module = load_module()
    monkeypatch.setenv("DATABASE_SERVER_URL", "https://example.test")
    monkeypatch.setenv("DATABASE_READ_TOKEN", "token")
    stored = "yk_jff_vilde_hatzooleh_league"
    owner = {"database_name": stored, "platform": "yahoo", "league_id": "461.l.724709"}

    def query(sql, database="___ops"):
        if "FROM public.matchup WHERE db_name = " in sql:
            assert database == "___leagues"
            return [{"1": 1}] if any(f"'{name}'" in sql for name in names_with_games) else []
        if sql.startswith("SELECT database_name FROM accounts.league_inventory"):
            return [{"database_name": stored}] if registered_in == "inventory" else []
        return []

    monkeypatch.setattr(module, "fly_query", query)
    monkeypatch.setattr(module, "lookup_inventory_owner", lambda name: owner if name == stored else None)
    monkeypatch.setattr(module, "lookup_mapping_table", lambda *args: stored if registered_in == "mapping table" else None)

    resolved = module.resolve(
        league_id="461.l.724709",
        league_name="'Make FF great again'",
        platform="yahoo",
        pre_computed_db="make_ff_great_again_2",
    )

    assert resolved == expected


def test_a_mapping_that_belongs_to_another_league_never_takes_the_import(monkeypatch):
    """Yahoo reuses league numbers between seasons, so the mapping alone proves nothing."""
    module = load_module()
    monkeypatch.setattr(module, "fly_query", lambda sql, database="___ops": [{"1": 1}] if "public.matchup" in sql else [])
    monkeypatch.setattr(module, "lookup_mapping_table", lambda *args: "somebody_elses_league")
    monkeypatch.setattr(module, "lookup_inventory_owner", lambda name: {
        "database_name": name, "platform": "yahoo", "league_id": "449.l.724709"})

    assert module.stored_name("461.l.724709", "yahoo", "make_ff_great_again") is None


def test_precomputed_name_is_trusted_without_catalog_when_no_collision(monkeypatch):
    module = load_module()
    monkeypatch.setenv("DATABASE_SERVER_URL", "https://example.test")
    monkeypatch.setenv("DATABASE_READ_TOKEN", "token")
    monkeypatch.setattr(module, "lookup_inventory_identity", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "lookup_inventory_owner", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "lookup_mapping_table", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "check_registry_collision", lambda *args, **kwargs: False)
    monkeypatch.setattr(module, "check_db_exists", lambda *args, **kwargs: False)

    resolved = module.resolve(
        league_id="461.l.724709",
        league_name="'Make FF great again'",
        platform="yahoo",
        pre_computed_db="yk_jff_vilde_hatzooleh_league",
    )

    assert resolved == "yk_jff_vilde_hatzooleh_league"


def test_precomputed_collision_still_hashes_to_safe_name(monkeypatch):
    module = load_module()
    monkeypatch.setenv("DATABASE_SERVER_URL", "https://example.test")
    monkeypatch.setenv("DATABASE_READ_TOKEN", "token")
    monkeypatch.setattr(module, "lookup_inventory_identity", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "lookup_inventory_owner", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "lookup_mapping_table", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "slugify", lambda name: "make_ff_great_again")
    monkeypatch.setattr(module, "check_db_exists", lambda *args, **kwargs: False)

    def fake_collision(name, league_id, platform):
        return name in {"legacy_claimed_name", "make_ff_great_again"}

    monkeypatch.setattr(module, "check_registry_collision", fake_collision)

    league_id = "461.l.724709"
    resolved = module.resolve(
        league_id=league_id,
        league_name="'Make FF great again'",
        platform="yahoo",
        pre_computed_db="legacy_claimed_name",
    )

    expected = f"make_ff_great_again_{hashlib.md5(f'yahoo:{league_id}'.encode()).hexdigest()[:4]}"
    assert resolved == expected


def test_a_registered_name_with_games_wins_over_a_stale_requested_name(monkeypatch):
    module = load_module()
    monkeypatch.setenv("DATABASE_SERVER_URL", "https://example.test")
    monkeypatch.setenv("DATABASE_READ_TOKEN", "token")
    monkeypatch.setattr(module, "lookup_names_on_file", lambda *args: ["fantasy_elite_4e58"])
    monkeypatch.setattr(module, "has_stored_games", lambda name: name == "fantasy_elite_4e58")
    monkeypatch.setattr(module, "lookup_inventory_owner", lambda *args, **kwargs: None)
    monkeypatch.setattr(module, "lookup_mapping_table", lambda *args, **kwargs: "fantasy_elite")

    resolved = module.resolve(
        league_id="414.l.381184",
        league_name="Fantasy Elite",
        platform="yahoo",
        pre_computed_db="fantasy_elite",
    )

    assert resolved == "fantasy_elite_4e58"
