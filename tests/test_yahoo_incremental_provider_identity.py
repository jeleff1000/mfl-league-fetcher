import pandas as pd

from scripts.refresh_yahoo_active_season import (
    derive_yahoo_active_franchise_merges,
    derive_yahoo_in_season_owner_merges,
    normalize_yahoo_roster_provider_identity,
    yahoo_active_identity_repair_count,
    yahoo_identity_repair_week,
)


def test_raw_yahoo_player_id_is_promoted_to_canonical_provider_identity() -> None:
    raw = pd.DataFrame(
        {
            "player_id": ["33477", "33501"],
            "player_name": ["Player One", "Player Two"],
            "year": [2026, 2026],
            "week": [1, 1],
        }
    )

    normalized = normalize_yahoo_roster_provider_identity(raw)

    assert normalized["yahoo_player_id"].tolist() == ["33477", "33501"]
    assert "yahoo_player_id" not in raw.columns


def test_existing_canonical_identity_is_preserved_and_only_blanks_are_filled() -> None:
    raw = pd.DataFrame(
        {
            "player_id": ["raw-1", "raw-2"],
            "yahoo_player_id": ["canonical-1", None],
        }
    )

    normalized = normalize_yahoo_roster_provider_identity(raw)

    assert normalized["yahoo_player_id"].tolist() == ["canonical-1", "raw-2"]


def test_active_synthetic_owner_reuses_unique_historical_franchise() -> None:
    active = pd.DataFrame(
        {
            "manager": ["Abelv", "Alexander"],
            "manager_guid": ["yh-nick-abelv", "yh-nick-alexander"],
            "franchise_id": ["yh-nick-abelv", "yh-nick-alexander"],
            "year": [2026, 2026],
        }
    )
    historical = pd.DataFrame(
        {
            "manager": ["Abel Velasco", "Alex Taylor"],
            "franchise_id": ["GUID-ABEL", "GUID-ALEX"],
            "last_year": [2025, 2025],
        }
    )

    merges = derive_yahoo_active_franchise_merges(
        active,
        historical,
        manager_name_overrides={"Abelv": "Abel Velasco", "Alexander": "Alex Taylor"},
    )

    assert merges == [
        {"display_name": "Abel Velasco", "owner_ids": ["GUID-ABEL", "yh-nick-abelv"]},
        {"display_name": "Alex Taylor", "owner_ids": ["GUID-ALEX", "yh-nick-alexander"]},
    ]


def test_active_identity_reconciliation_fails_closed_for_ambiguous_manager_name() -> None:
    active = pd.DataFrame(
        {
            "manager": ["David"],
            "manager_guid": ["yh-nick-david"],
            "franchise_id": ["yh-nick-david"],
            "year": [2026],
        }
    )
    historical = pd.DataFrame(
        {
            "manager": ["David", "David"],
            "franchise_id": ["GUID-DAVID-1", "GUID-DAVID-2"],
            "last_year": [2025, 2025],
        }
    )

    assert derive_yahoo_active_franchise_merges(active, historical) == []


def test_active_identity_reconciliation_requires_saved_alias_intent() -> None:
    active = pd.DataFrame(
        {
            "manager": ["David"],
            "manager_guid": ["yh-nick-david"],
            "franchise_id": ["yh-nick-david"],
            "year": [2026],
        }
    )
    historical = pd.DataFrame(
        {"manager": ["David"], "franchise_id": ["GUID-DAVID"], "last_year": [2025]}
    )

    assert derive_yahoo_active_franchise_merges(active, historical) == []


def test_active_identity_reconciliation_does_not_rewrite_real_yahoo_guid() -> None:
    active = pd.DataFrame(
        {
            "manager": ["Abel Velasco"],
            "manager_guid": ["REAL-GUID"],
            "franchise_id": ["REAL-GUID"],
            "year": [2026],
        }
    )
    historical = pd.DataFrame(
        {"manager": ["Abel Velasco"], "franchise_id": ["OLD-GUID"], "last_year": [2025]}
    )

    assert derive_yahoo_active_franchise_merges(active, historical) == []


def test_active_identity_reconciliation_accepts_missing_guid_and_uses_synthetic_franchise() -> None:
    active = pd.DataFrame(
        {
            "manager": ["Abel Velasco"],
            "manager_guid": [pd.NA],
            "franchise_id": ["yh-nick-abelv"],
            "year": [2026],
        }
    )
    historical = pd.DataFrame(
        {"manager": ["Abel Velasco"], "franchise_id": ["GUID-ABEL"], "last_year": [2025]}
    )

    assert derive_yahoo_active_franchise_merges(
        active,
        historical,
        manager_name_overrides={"Abel Velasco": "Abel Velasco"},
    ) == [
        {"display_name": "Abel Velasco", "owner_ids": ["GUID-ABEL", "yh-nick-abelv"]}
    ]


def test_active_identity_reconciliation_preserves_explicit_merge_and_avoids_duplicates() -> None:
    active = pd.DataFrame(
        {
            "manager": ["Abelv"],
            "manager_guid": ["yh-nick-abelv"],
            "franchise_id": ["yh-nick-abelv"],
            "year": [2026],
        }
    )
    historical = pd.DataFrame(
        {"manager": ["Abel Velasco"], "franchise_id": ["GUID-ABEL"], "last_year": [2025]}
    )
    existing = [{"display_name": "Abel Velasco", "owner_ids": ["GUID-ABEL", "yh-nick-abelv"]}]

    assert derive_yahoo_active_franchise_merges(
        active,
        historical,
        manager_name_overrides={"Abelv": "Abel Velasco"},
        existing_merges=existing,
    ) == existing


def test_identity_repair_check_is_one_bounded_active_history_query() -> None:
    class Reader:
        def __init__(self) -> None:
            self.sql = ""
            self.database = ""

        def query_scalar(self, sql: str, *, database: str):
            self.sql = sql
            self.database = database
            return 12

    reader = Reader()

    assert yahoo_active_identity_repair_count(
        reader, database_name="pimps_and_ochos", active_year=2026
    ) == 12
    assert reader.database == "___leagues"
    assert "public.homepage_manager_rankings" in reader.sql
    assert "last_year = 2026" in reader.sql
    assert "first_year < 2026" in reader.sql
    assert "LIKE 'yh-%'" in reader.sql


def test_identity_repair_replays_only_latest_finalized_week_within_ceiling() -> None:
    assert yahoo_identity_repair_week(
        repair_count=12,
        finalized_weeks=[1, 2, 3],
        through_week=2,
    ) == 2
    assert yahoo_identity_repair_week(
        repair_count=0,
        finalized_weeks=[1, 2, 3],
        through_week=2,
    ) is None


def test_active_identity_reconciliation_never_merges_one_owners_shared_synthetic_id() -> None:
    """the_road_to_glory_232a 2026: Pat runs t.4 and t.5, both under yh-nick-pat.
    Merging that id into either team's franchise folded both teams together."""
    active = pd.DataFrame(
        {
            "manager": ["Pat - Dumpster Fire", "Pat - Oops All Saints"],
            "manager_guid": ["yh-nick-pat", "yh-nick-pat"],
            "franchise_id": ["yh-nick-pat", "yh-nick-pat"],
            "team_key": ["470.l.751539.t.4", "470.l.751539.t.5"],
            "year": [2026, 2026],
        }
    )
    historical = pd.DataFrame(
        {
            "manager": ["Pat - Dumpster Fire", "Pat - Oops All Saints"],
            "franchise_id": ["yh-nick-pat_4", "yh-nick-pat_2"],
            "last_year": [2025, 2025],
        }
    )
    overrides = {"Pat - Dumpster Fire": "Pat - Dumpster Fire", "Pat - Oops All Saints": "Pat - Oops All Saints"}

    assert derive_yahoo_active_franchise_merges(active, historical, manager_name_overrides=overrides) == []


IMG = "yh-img-pa-1cb54222-f6b44102"


def _season(rows):
    return pd.DataFrame(rows, columns=["team_key", "franchise_id", "week", "manager"])


def _published_then_photo(switch_week=12):
    rows = []
    for week in range(1, 14):
        rows.append(("t.9", "yh-nick-ryan" if week < switch_week else IMG, week, "Ryan"))
        rows.append(("t.8", "yh-nick-matt_2" if week < switch_week else "yh-nick-matt", week, "Matt"))
        rows.append(("t.6", "yh-nick-derek", week, "Derek"))
    return _season(rows)


def test_owner_who_adds_a_photo_mid_season_keeps_the_established_franchise() -> None:
    # every_inch_matters_a2ab 2026: published weeks say yh-nick-ryan, re-fetched
    # weeks say the photo id; the schedule could not bind team t.9.
    merges = derive_yahoo_in_season_owner_merges(_published_then_photo())

    assert merges == [{"display_name": "Ryan", "owner_ids": ["yh-nick-ryan", IMG]}]


def test_team_index_suffix_is_not_an_identity_change() -> None:
    frame = _published_then_photo()
    frame = frame.loc[frame["team_key"].ne("t.9")]

    assert derive_yahoo_in_season_owner_merges(frame) == []


def test_name_change_on_the_slot_is_left_alone() -> None:
    frame = _published_then_photo()
    frame.loc[frame["franchise_id"].eq(IMG), "manager"] = "Someone Else"

    assert derive_yahoo_in_season_owner_merges(frame) == []


def test_ids_that_alternate_are_not_one_clean_switch() -> None:
    frame = _published_then_photo()
    frame.loc[(frame["team_key"] == "t.9") & (frame["week"] == 13), "franchise_id"] = "yh-nick-ryan"

    assert derive_yahoo_in_season_owner_merges(frame) == []


def test_id_held_by_another_team_is_never_merged() -> None:
    frame = pd.concat([
        _published_then_photo(),
        _season([("t.4", IMG, week, "Ryan") for week in range(1, 14)]),
    ])

    assert derive_yahoo_in_season_owner_merges(frame) == []


def test_real_provider_guids_are_never_merged() -> None:
    frame = _season([("t.1", "REALGUIDA" if week < 5 else "REALGUIDB", week, "Pat") for week in range(1, 9)])

    assert derive_yahoo_in_season_owner_merges(frame) == []


def test_existing_saved_merge_is_kept_and_not_duplicated() -> None:
    existing = [{"display_name": "Ryan", "owner_ids": ["yh-nick-ryan", IMG]}]

    assert derive_yahoo_in_season_owner_merges(_published_then_photo(), existing_merges=existing) == existing
