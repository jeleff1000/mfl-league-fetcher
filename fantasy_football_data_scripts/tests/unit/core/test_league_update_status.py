import json

import pandas as pd
import pytest
import duckdb

from multi_league.core.league_refresh import finalized_source_boundary
from multi_league.core.league_update_manifest import manifest_digest, source_manifest_from_mapping
from multi_league.core.league_update_status import (
    assert_league_update_entitled,
    record_league_update_status,
    start_league_update_execution,
)


def test_finalized_source_boundary_is_deterministic_and_game_scoped():
    rows = pd.DataFrame([
        {"week": 2, "nfl_team": "KC", "opponent_nfl_team": "LV", "NFL_player_id": "p1", "source_revision": "11"},
        {"week": 1, "nfl_team": "MIA", "opponent_nfl_team": "BUF", "NFL_player_id": "p2", "source_revision": "22"},
        {"week": 2, "nfl_team": "LV", "opponent_nfl_team": "KC", "NFL_player_id": "p3", "source_revision": "33"},
    ])
    first = finalized_source_boundary(rows, year=2026)
    second = finalized_source_boundary(rows.iloc[::-1], year=2026)
    assert first == second
    assert first["source_year"] == 2026
    assert first["source_week"] == 2
    assert first["source_game_count"] == 2
    assert first["source_fingerprint"].startswith("2026:2:")


def test_same_week_new_finalized_game_changes_fingerprint():
    one = pd.DataFrame([{"week": 2, "nfl_team": "KC", "opponent_nfl_team": "LV", "NFL_player_id": "p1", "source_revision": "11"}])
    two = pd.concat([
        one,
        pd.DataFrame([{"week": 2, "nfl_team": "BUF", "opponent_nfl_team": "MIA", "NFL_player_id": "p2", "source_revision": "22"}]),
    ], ignore_index=True)
    assert finalized_source_boundary(one, year=2026)["source_fingerprint"] != \
        finalized_source_boundary(two, year=2026)["source_fingerprint"]


def test_same_player_stat_revision_changes_midweek_fingerprint():
    before = pd.DataFrame([{
        "week": 2, "nfl_team": "KC", "opponent_nfl_team": "LV",
        "NFL_player_id": "p1", "source_revision": "11",
    }])
    after = before.assign(source_revision="12")

    assert finalized_source_boundary(before, year=2026)["source_fingerprint"] != \
        finalized_source_boundary(after, year=2026)["source_fingerprint"]


class Writer:
    def __init__(self):
        self.sql = ""

    def execute(self, sql, *, database):
        self.sql = sql
        assert database == "___ops"
        return [("the_league",)]


def test_start_execution_combines_entitlement_and_running_claim():
    class Reader:
        def query_scalar(self, sql, *, database):
            assert "league_inventory" in sql
            assert database == "___ops"
            return 1

    writer = Writer()
    assert start_league_update_execution(
        Reader(),
        writer,
        database_name="the_league",
        platform="sleeper",
        dispatch_token="opaque",
        attempt_id="attempt",
        claim_version=3,
        workflow_run_id=42,
    )
    assert "status = 'running'" in writer.sql
    assert "dispatch_token = 'opaque'" in writer.sql
    assert "workflow_run_id = COALESCE(workflow_run_id, 42)" in writer.sql


def test_tokened_execution_claims_without_a_second_entitlement_read():
    class UnavailableReader:
        def query_scalar(self, *_args, **_kwargs):
            raise TimeoutError("Fly reader timed out")

    writer = Writer()
    assert start_league_update_execution(
        UnavailableReader(),
        writer,
        database_name="the_league",
        platform="yahoo",
        dispatch_token="already-claimed",
        attempt_id="attempt",
    )
    assert "status = 'running'" in writer.sql
    assert "dispatch_token = 'already-claimed'" in writer.sql


def test_league_update_status_hot_path_is_dml_only():
    writer = Writer()

    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        workflow_run_id=42,
    )

    upper_sql = writer.sql.upper()
    assert "CREATE SCHEMA" not in upper_sql
    assert "CREATE TABLE" not in upper_sql
    assert "ALTER TABLE" not in upper_sql
    assert "DROP TABLE" not in upper_sql


def test_start_execution_keeps_direct_execute_entitlement_without_status_write():
    class Reader:
        def query_scalar(self, sql, *, database):
            assert "league_inventory" in sql
            assert database == "___ops"
            return 1

    writer = Writer()
    assert start_league_update_execution(
        Reader(),
        writer,
        database_name="the_league",
        platform="espn",
        dispatch_token=None,
    )
    assert writer.sql == ""


def test_entitlement_uses_only_active_paid_fly_rows():
    class Reader:
        def __init__(self, value):
            self.value = value
            self.calls = 0

        def query_scalar(self, sql, *, database):
            self.calls += 1
            assert "tier, '')) = 'paid'" in sql
            assert "tier, '')) = 'grandfathered'" not in sql
            assert "ORDER BY updated_at DESC NULLS LAST LIMIT 1" in sql
            assert database == "___ops"
            return self.value

    broad_legacy = Reader(0)
    with pytest.raises(PermissionError):
        assert_league_update_entitled(broad_legacy, database_name="nyu_ffl")
    explicit = Reader(0)
    with pytest.raises(PermissionError):
        assert_league_update_entitled(explicit, database_name="tfl_of_extraordinary_gentleman")
    assert explicit.calls == 1


def test_success_requires_committed_receipt_and_cache_verification():
    writer = Writer()
    with pytest.raises(ValueError, match="COMMITTED"):
        record_league_update_status(
            writer,
            database_name="the_league",
            platform="yahoo",
            status="succeeded",
            dispatch_token="opaque",
            receipt={"status": "DRY_RUN_READY"},
            cache_verified=True,
        )
    with pytest.raises(ValueError, match="cache verification"):
        record_league_update_status(
            writer,
            database_name="the_league",
            platform="yahoo",
            status="succeeded",
            dispatch_token="opaque",
            receipt={"status": "COMMITTED", "source_year": 2026, "source_week": 2,
                     "source_fingerprint": "fp", "bundle_id": "bundle"},
            cache_verified=False,
        )


def test_verified_success_advances_fingerprint_with_token_guard():
    writer = Writer()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="succeeded",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt={"status": "COMMITTED", "source_year": 2026, "source_week": 2,
                 "source_fingerprint": "fp", "bundle_id": "bundle"},
        cache_verified=True,
    )
    assert "observed_manifest_digest" in writer.sql
    assert "dispatch_token = 'opaque'" in writer.sql
    assert "claim_version" in writer.sql
    assert "status IN (" in writer.sql
    assert "cache_state = 'succeeded', healthy = TRUE" in writer.sql
    assert "TRUE" in writer.sql


def test_manifest_aware_commit_promotes_only_the_exact_observed_snapshot():
    writer = Writer()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="committed",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt={
            "status": "COMMITTED",
            "source_year": 2026,
            "source_week": 2,
            "source_manifest_digest": "manifest-digest",
            "bundle_id": "bundle",
        },
    )
    assert "published_manifest_json = observed_manifest_json" in writer.sql
    assert "published_manifest_digest = 'manifest-digest'" in writer.sql
    assert "observed_manifest_digest = 'manifest-digest'" in writer.sql
    assert "published_at = NOW()" in writer.sql


def test_incomplete_publication_cache_success_does_not_require_manifest_row():
    writer = Writer()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="succeeded",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt={
            "status": "COMMITTED",
            "executed": True,
            "source_year": 2026,
            "source_week": 1,
            "source_manifest_digest": "partial-digest",
            "source_manifest_complete": False,
            "bundle_id": "bundle",
            "base_generation": 3,
        },
        cache_verified=True,
    )
    assert "WHERE EXISTS (SELECT 1 FROM accounts.league_update_manifests m" not in writer.sql


@pytest.mark.parametrize("status", ["committed_cache_pending", "succeeded"])
def test_recovery_receipt_requires_durable_matching_publication_and_generation(status):
    from multi_league.core.league_update_status import build_cache_recovery_receipt

    manifest = {"schema_version": 1, "database_name": "the_league", "active_season": 2026}
    # The parser validates the actual manifest shape and digest in the publication recorder.
    row = {
        "database_name": "the_league", "platform": "yahoo", "status": status,
        "healthy": True, "cache_state": "succeeded", "cache_verified_at": "2026-11-05T13:36:33",
        "dispatch_token": "opaque", "attempt_id": "opaque", "claim_version": 2,
        "source_year": 2026, "source_week": 1, "source_fingerprint": "digest",
        "bundle_id": "bundle", "base_generation": "3", "workflow_run_id": 42,
        "published_manifest_digest": "digest", "published_manifest_json": json.dumps(manifest),
        "publication_receipt_json": json.dumps({
            "status": "COMMITTED", "executed": True, "source_year": 2026,
            "source_week": 1, "source_manifest_digest": "digest",
            "source_manifest_json": json.dumps(manifest),
            "source_manifest_complete": True, "bundle_id": "bundle",
            "base_generation": 3,
        }),
    }
    receipt = build_cache_recovery_receipt(row, current_generation=4)
    assert receipt["status"] == "COMMITTED"
    assert receipt["source_manifest_digest"] == "digest"
    assert receipt["bundle_id"] == "bundle"
    with pytest.raises(ValueError, match="newer publication"):
        build_cache_recovery_receipt(row, current_generation=5)
    with pytest.raises(ValueError, match="published manifest"):
        build_cache_recovery_receipt(row | {"published_manifest_digest": "other"}, current_generation=4)
    with pytest.raises(ValueError, match="cache recovery"):
        build_cache_recovery_receipt(row | {"status": "running"}, current_generation=4)
    if status == "succeeded":
        for invalid in (
            {"healthy": False}, {"healthy": None}, {"cache_state": "committed_cache_pending"},
            {"cache_state": None}, {"cache_verified_at": None}, {"cache_verified_at": ""},
        ):
            with pytest.raises(ValueError, match="cache recovery"):
                build_cache_recovery_receipt(row | invalid, current_generation=4)
    partial = json.loads(row["publication_receipt_json"])
    partial["source_manifest_complete"] = False
    recovered = build_cache_recovery_receipt(
        row | {
            "publication_receipt_json": json.dumps(partial),
            "published_manifest_digest": "older",
        },
        current_generation=4,
    )
    assert recovered["source_manifest_complete"] is False
    partial.pop("source_manifest_json")
    recovered = build_cache_recovery_receipt(
        row | {
            "publication_receipt_json": json.dumps(partial),
            "published_manifest_digest": None,
        },
        current_generation=4,
    )
    assert recovered["source_manifest_complete"] is False


def test_partial_commit_cache_recovery_keeps_the_committed_delta_baseline():
    from pathlib import Path
    from multi_league.core.league_update_manifest import canonical_manifest_json
    from multi_league.core.league_update_status import build_cache_recovery_receipt

    fixture = json.loads(
        (Path(__file__).resolve().parents[2] / "fixtures" / "league_update_manifest_v1.json").read_text()
    )
    source = fixture["manifest"] | {"database_name": "the_league"}
    manifest = source_manifest_from_mapping(source)
    digest = manifest_digest(manifest)
    receipt = {
        "status": "COMMITTED", "executed": True,
        "source_year": 2026, "source_week": 1,
        "source_manifest_digest": digest,
        "source_manifest_json": canonical_manifest_json(manifest),
        "source_manifest_complete": False,
        "source_manifest_scope_complete": True,
        "bundle_id": "bundle-4", "base_generation": 3,
    }
    writer = LocalWriter()
    assert record_league_update_status(
        writer, database_name="the_league", platform="yahoo", status="running",
        dispatch_token="opaque", workflow_run_id=42, claim_version=2,
    )
    _seed_observed_manifest(writer, digest=digest)
    assert record_league_update_status(
        writer, database_name="the_league", platform="yahoo",
        status="committed_cache_pending", dispatch_token="opaque",
        workflow_run_id=42, claim_version=2, receipt=receipt,
    )
    row = writer.connection.execute(
        "SELECT d.*, m.published_manifest_digest "
        "FROM accounts.league_update_dispatches d "
        "JOIN accounts.league_update_manifests m ON m.database_name = d.database_name "
        "WHERE d.database_name = 'the_league'"
    ).df().iloc[0].to_dict()
    recovered = build_cache_recovery_receipt(row, current_generation=4)
    assert recovered["source_manifest_complete"] is False
    assert record_league_update_status(
        writer, database_name="the_league", platform="yahoo",
        status="succeeded", dispatch_token="opaque", workflow_run_id=42,
        claim_version=2, receipt=recovered, cache_verified=True,
    )
    status = writer.connection.execute(
        "SELECT status FROM accounts.league_update_dispatches "
        "WHERE database_name = 'the_league'"
    ).fetchone()[0]
    published = writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests "
        "WHERE database_name = 'the_league'"
    ).fetchone()[0]
    assert status == "succeeded"
    assert published == digest


def test_running_claim_has_a_short_crash_recovery_lease():
    writer = Writer()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
    )
    assert "INTERVAL '3 minutes'" in writer.sql
    assert "135 minutes" not in writer.sql


class LocalWriter:
    def __init__(self):
        self.connection = duckdb.connect(":memory:")
        self.connection.execute("""
            CREATE SCHEMA accounts;
            CREATE TABLE accounts.league_update_manifests (
              database_name VARCHAR PRIMARY KEY,
              platform VARCHAR, active_season INTEGER, through_week INTEGER,
              observed_manifest_json VARCHAR, observed_manifest_digest VARCHAR,
              published_manifest_json VARCHAR, published_manifest_digest VARCHAR,
              published_at TIMESTAMP,
              probe_status VARCHAR NOT NULL DEFAULT 'unknown', probe_error_code VARCHAR,
              last_attempt_at TIMESTAMP, last_success_at TIMESTAMP,
              updated_at TIMESTAMP NOT NULL DEFAULT NOW()
            );
            CREATE TABLE accounts.league_update_dispatches (
              database_name VARCHAR PRIMARY KEY, platform VARCHAR NOT NULL, status VARCHAR NOT NULL,
              workflow_file VARCHAR, workflow_run_id BIGINT, dispatch_token VARCHAR,
              source_year INTEGER, source_week INTEGER, source_fingerprint VARCHAR,
              publish_generation VARCHAR, healthy BOOLEAN DEFAULT FALSE,
              dispatched_at TIMESTAMP, started_at TIMESTAMP, completed_at TIMESTAMP,
              lease_expires_at TIMESTAMP, updated_at TIMESTAMP DEFAULT NOW(), error VARCHAR,
              attempt_id VARCHAR, claim_version BIGINT DEFAULT 0, heartbeat_at TIMESTAMP,
              observed_manifest_digest VARCHAR, base_generation VARCHAR, bundle_id VARCHAR,
              cache_state VARCHAR, committed_at TIMESTAMP, cache_verified_at TIMESTAMP,
              publication_receipt_json VARCHAR
            )
        """)

    def execute(self, sql, *, database):
        assert database == "___ops"
        return self.connection.execute(sql)


def _seed_observed_manifest(writer: LocalWriter, *, digest: str = "manifest-digest") -> None:
    writer.connection.execute(
        "INSERT INTO accounts.league_update_manifests "
        "(database_name, observed_manifest_json, observed_manifest_digest) "
        "VALUES ('the_league', '{\"schema_version\":1}', ?)",
        [digest],
    )


def _committed_receipt():
    return {
        "status": "COMMITTED",
        "source_year": 2026,
        "source_week": 2,
        "source_fingerprint": "manifest-digest",
        "bundle_id": "bundle-1",
        "source_manifest_complete": True,
    }


def test_committed_publication_promotes_matching_observed_manifest():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        workflow_run_id=42,
    )
    _seed_observed_manifest(writer)
    receipt = _committed_receipt() | {"source_manifest_digest": "manifest-digest"}

    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="committed",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=receipt,
    )
    assert writer.connection.execute(
        "SELECT published_manifest_json, published_manifest_digest "
        "FROM accounts.league_update_manifests WHERE database_name = 'the_league'"
    ).fetchone() == ('{"schema_version":1}', "manifest-digest")


def test_missing_source_completeness_never_promotes_an_observed_manifest():
    writer = LocalWriter()
    assert record_league_update_status(
        writer, database_name="the_league", platform="sleeper", status="running",
        dispatch_token="opaque", workflow_run_id=42,
    )
    _seed_observed_manifest(writer)
    receipt = _committed_receipt() | {"source_manifest_digest": "manifest-digest"}
    receipt.pop("source_manifest_complete")
    assert record_league_update_status(
        writer, database_name="the_league", platform="sleeper", status="committed",
        dispatch_token="opaque", workflow_run_id=42, receipt=receipt,
    )
    assert writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests "
        "WHERE database_name = 'the_league'"
    ).fetchone() == (None,)


def test_partial_espn_score_publication_becomes_the_next_delta_baseline():
    """A validated partial week must not force the next refresh to replay it."""
    writer = LocalWriter()
    assert record_league_update_status(
        writer, database_name="the_league", platform="espn", status="running",
        dispatch_token="opaque", workflow_run_id=42,
    )
    _seed_observed_manifest(writer)
    receipt = _committed_receipt() | {
        "source_manifest_digest": "manifest-digest",
        "source_manifest_complete": False,
        "source_manifest_scope_complete": True,
        "pending_nfl_teams": ["DEN", "KC"],
    }

    assert record_league_update_status(
        writer, database_name="the_league", platform="espn", status="committed",
        dispatch_token="opaque", workflow_run_id=42, receipt=receipt,
    )
    assert writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests "
        "WHERE database_name = 'the_league'"
    ).fetchone() == ("manifest-digest",)
    assert writer.connection.execute(
        "SELECT status, publish_generation FROM accounts.league_update_dispatches "
        "WHERE database_name = 'the_league'"
    ).fetchone() == ("committed", "bundle-1")
    for status in ("cache_verified", "succeeded"):
        assert record_league_update_status(
            writer, database_name="the_league", platform="espn", status=status,
            dispatch_token="opaque", workflow_run_id=42, receipt=receipt,
            cache_verified=True,
        )
    assert writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests "
        "WHERE database_name = 'the_league'"
    ).fetchone() == ("manifest-digest",)


def test_commit_rejects_manifest_that_changed_after_dispatch():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        workflow_run_id=42,
    )
    _seed_observed_manifest(writer, digest="newer-probe")
    receipt = _committed_receipt() | {"source_manifest_digest": "dispatched-probe"}

    assert not record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="committed",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=receipt,
    )
    assert writer.connection.execute(
        "SELECT status FROM accounts.league_update_dispatches WHERE database_name = 'the_league'"
    ).fetchone()[0] == "running"
    assert writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests "
        "WHERE database_name = 'the_league'"
    ).fetchone()[0] is None


def test_captured_manifest_can_publish_while_a_newer_probe_remains_observed():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        workflow_run_id=42,
    )
    _seed_observed_manifest(writer, digest="newer-probe")
    source_json = (
        '{"active_season":2026,"database_name":"the_league",'
        '"nfl_revisions":[],"provider_revisions":[],"schema_version":1,'
        '"segments":[]}'
    )
    source_digest = manifest_digest(source_manifest_from_mapping(json.loads(source_json)))
    receipt = _committed_receipt() | {
        "source_manifest_digest": source_digest,
        "source_manifest_json": source_json,
    }
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="committed",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=receipt,
    )
    assert writer.connection.execute(
        "SELECT observed_manifest_digest, published_manifest_digest "
        "FROM accounts.league_update_manifests WHERE database_name = 'the_league'"
    ).fetchone() == ("newer-probe", source_digest)


def test_captured_manifest_digest_must_match_its_payload():
    writer = Writer()
    with pytest.raises(ValueError, match="digest does not match"):
        record_league_update_status(
            writer,
            database_name="the_league",
            platform="yahoo",
            status="committed",
            dispatch_token="opaque",
            receipt=_committed_receipt() | {
                "source_manifest_digest": "wrong",
                "source_manifest_json": (
                    '{"active_season":2026,"database_name":"the_league",'
                    '"nfl_revisions":[],"provider_revisions":[],"schema_version":1,'
                    '"segments":[]}'
                ),
            },
        )


def test_terminal_attempt_cannot_be_rewritten_by_same_token():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="succeeded",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=_committed_receipt(),
        cache_verified=True,
    )

    assert not record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="failed",
        dispatch_token="opaque",
        workflow_run_id=42,
        error="late callback",
    )
    status = writer.connection.execute(
        "SELECT status FROM accounts.league_update_dispatches WHERE database_name = 'the_league'"
    ).fetchone()[0]
    assert status == "succeeded"

    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="succeeded",
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=_committed_receipt(),
        cache_verified=True,
        error="must not replace the terminal receipt",
    )
    persisted_error = writer.connection.execute(
        "SELECT error FROM accounts.league_update_dispatches WHERE database_name = 'the_league'"
    ).fetchone()[0]
    assert persisted_error is None


def test_workflow_run_cannot_take_over_an_existing_attempt():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        workflow_run_id=42,
    )

    assert not record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="failed",
        dispatch_token="opaque",
        workflow_run_id=43,
        error="wrong owner",
    )


def test_attempt_and_claim_version_are_both_compare_and_swap_guards():
    writer = LocalWriter()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="running",
        dispatch_token="opaque",
        attempt_id="attempt-2",
        claim_version=2,
        workflow_run_id=42,
    )
    assert not record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="failed",
        dispatch_token="opaque",
        attempt_id="old-attempt",
        claim_version=2,
        workflow_run_id=42,
    )
    assert not record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status="failed",
        dispatch_token="opaque",
        attempt_id="attempt-2",
        claim_version=1,
        workflow_run_id=42,
    )


def test_committed_cache_retry_can_finish_without_republishing():
    writer = LocalWriter()
    common = {
        "database_name": "the_league",
        "platform": "yahoo",
        "dispatch_token": "opaque",
        "attempt_id": "attempt-1",
        "claim_version": 1,
        "workflow_run_id": 42,
        "receipt": _committed_receipt(),
    }
    assert record_league_update_status(writer, status="committed", **common)
    assert record_league_update_status(writer, status="committed_cache_pending", **common)
    assert record_league_update_status(
        writer,
        status="cache_verified",
        cache_verified=True,
        **common,
    )
    assert record_league_update_status(
        writer,
        status="succeeded",
        cache_verified=True,
        **common,
    )


def test_cache_failure_after_an_ambiguous_commit_status_write_keeps_publication_recoverable():
    writer = LocalWriter()
    common = {
        "database_name": "the_league", "platform": "yahoo",
        "dispatch_token": "opaque", "attempt_id": "attempt-1",
        "claim_version": 1, "workflow_run_id": 42,
    }
    assert record_league_update_status(writer, status="running", **common)
    assert record_league_update_status(
        writer, status="committed_cache_pending", receipt=_committed_receipt(), **common,
    )
    assert writer.connection.execute(
        "SELECT status FROM accounts.league_update_dispatches WHERE database_name = 'the_league'"
    ).fetchone()[0] == "committed_cache_pending"


def test_paid_manual_no_change_preserves_the_last_healthy_publication():
    writer = LocalWriter()
    common = {
        "database_name": "the_league", "platform": "yahoo",
        "dispatch_token": "manual-42-1", "attempt_id": "manual-42-1",
        "claim_version": 1, "workflow_run_id": 42,
    }
    assert record_league_update_status(writer, status="running", **common)
    writer.connection.execute(
        "UPDATE accounts.league_update_dispatches SET "
        "publication_receipt_json='old-commit', publish_generation='old-generation', "
        "source_fingerprint='old-digest' WHERE database_name='the_league'"
    )
    assert record_league_update_status(writer, status="no_change", **common)
    assert writer.connection.execute(
        "SELECT status, publication_receipt_json, publish_generation, "
        "source_fingerprint, healthy, lease_expires_at "
        "FROM accounts.league_update_dispatches WHERE database_name = 'the_league'"
    ).fetchone() == (
        "no_change", "old-commit", "old-generation", "old-digest", True, None,
    )


@pytest.mark.parametrize(
    "status",
    ["committed", "cache_verified", "committed_cache_pending", "cancelled"],
)
def test_attempt_lifecycle_accepts_recovery_and_cancellation_states(status):
    writer = Writer()
    assert record_league_update_status(
        writer,
        database_name="the_league",
        platform="yahoo",
        status=status,
        dispatch_token="opaque",
        workflow_run_id=42,
        receipt=_committed_receipt() if status in {"committed", "cache_verified", "committed_cache_pending"} else None,
        cache_verified=status == "cache_verified",
    )


def _seed_demo_manifest(writer: LocalWriter, *, observed: str, published: str | None) -> None:
    writer.connection.execute(
        "INSERT INTO accounts.league_update_manifests "
        "(database_name, observed_manifest_json, observed_manifest_digest, "
        " published_manifest_json, published_manifest_digest) "
        "VALUES ('demo_league', '{\"weeks\":12}', ?, '{\"weeks\":2}', ?)",
        [observed, published],
    )


def test_scheduled_demo_promotes_exactly_its_planned_observation():
    from multi_league.core.league_update_status import promote_scheduled_demo_manifest

    writer = LocalWriter()
    _seed_demo_manifest(writer, observed="obs-12", published="stale-2")
    assert promote_scheduled_demo_manifest(writer, database_name="demo_league", observed_digest="obs-12")
    row = writer.connection.execute(
        "SELECT published_manifest_json, published_manifest_digest, published_at IS NOT NULL "
        "FROM accounts.league_update_manifests WHERE database_name = 'demo_league'"
    ).fetchone()
    assert row == ('{"weeks":12}', "obs-12", True)


def test_scheduled_demo_does_not_promote_a_newer_observation_it_did_not_publish():
    from multi_league.core.league_update_status import promote_scheduled_demo_manifest

    writer = LocalWriter()
    _seed_demo_manifest(writer, observed="obs-13", published="stale-2")
    assert not promote_scheduled_demo_manifest(writer, database_name="demo_league", observed_digest="obs-12")
    assert writer.connection.execute(
        "SELECT published_manifest_digest FROM accounts.league_update_manifests"
    ).fetchone() == ("stale-2",)


def test_scheduled_demo_promotion_is_limited_to_demo_league():
    from multi_league.core.league_update_status import promote_scheduled_demo_manifest

    with pytest.raises(PermissionError):
        promote_scheduled_demo_manifest(LocalWriter(), database_name="the_league", observed_digest="x")
    with pytest.raises(ValueError):
        promote_scheduled_demo_manifest(LocalWriter(), database_name="demo_league", observed_digest="")


def test_update_heartbeat_keeps_a_long_update_alive_until_it_loses_the_claim(monkeypatch):
    """Joe 12-15: refreshes are no longer time-boxed, so a long catch-up rebuild
    re-records `running` to keep the app's 3-minute lease and heartbeat fresh, and
    stops as soon as it no longer owns the claim."""
    import threading
    from multi_league.core import league_update_status as status

    beats = []
    done = threading.Event()
    owner_answers = iter([True, True, False])
    writers = []

    def record(writer, **kwargs):
        beats.append((writer, kwargs["status"], kwargs["dispatch_token"], kwargs["claim_version"]))
        answer = next(owner_answers)
        if not answer:
            done.set()
        return answer

    monkeypatch.setattr(status, "record_league_update_status", record)
    status.start_update_heartbeat(
        lambda: writers.append(object()) or writers[-1],
        database_name="l_1st_and_30", platform="espn", dispatch_token="tok",
        attempt_id="a1", claim_version=3, workflow_run_id=1, interval_seconds=0.01,
    )
    assert done.wait(5)
    assert [b[1:] for b in beats] == [("running", "tok", 3)] * 3
    assert len(writers) == 1 and all(b[0] is writers[0] for b in beats)  # its own writer, made once


def test_update_heartbeat_survives_a_failed_write_and_can_be_stopped(monkeypatch):
    import threading
    from multi_league.core import league_update_status as status

    calls = []
    second = threading.Event()

    def record(writer, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("Fly stalled")
        second.set()
        return True

    monkeypatch.setattr(status, "record_league_update_status", record)
    stop = status.start_update_heartbeat(
        lambda: object(), database_name="kmffl", platform="yahoo", dispatch_token="tok",
        attempt_id=None, claim_version=1, workflow_run_id=None, interval_seconds=0.01,
    )
    assert second.wait(5)
    stop.set()

