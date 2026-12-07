"""A queued refresh replaced by a newer request exits cleanly, never as a failure.

the_league_irl 2026-12-07: four Update clicks queued behind a full import; the
first three started after the fourth took the claim and went red with
"Worker no longer owns this league update claim" although nothing was wrong.
"""
from __future__ import annotations

import pytest

from multi_league.core import league_update_status as status


def _lost_claim(monkeypatch):
    monkeypatch.setattr(status, "record_league_update_status", lambda *a, **k: False)


def test_lost_start_claim_is_superseded(monkeypatch):
    _lost_claim(monkeypatch)
    with pytest.raises(status.LeagueUpdateSuperseded, match="no longer owns"):
        status.start_league_update_execution(
            None, object(), database_name="x", platform="yahoo", dispatch_token="t", claim_version=1,
        )


def test_superseded_worker_exits_zero_and_flags_the_step(monkeypatch, tmp_path):
    _lost_claim(monkeypatch)
    out = tmp_path / "out"
    monkeypatch.setenv("GITHUB_OUTPUT", str(out))

    def main(argv):
        status.start_league_update_execution(
            None, object(), database_name="x", platform="yahoo", dispatch_token="t",
        )
        return 9

    assert status.run_refresh_main(main) == 0
    assert "superseded=true" in out.read_text()


def test_real_failures_still_fail(monkeypatch):
    def main(argv):
        raise RuntimeError("Yahoo returned nothing")

    with pytest.raises(RuntimeError, match="Yahoo returned nothing"):
        status.run_refresh_main(main)
