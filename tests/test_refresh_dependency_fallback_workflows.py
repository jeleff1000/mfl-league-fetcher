"""A setup-uv outage (GitHub API rate limit) must not fail a league refresh."""
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def _steps(platform):
    wf = yaml.safe_load((ROOT / f".github/workflows/{platform}_incremental_refresh_worker.yml").read_text(encoding="utf-8"))
    return {s.get("name"): s for job in wf["jobs"].values() for s in job.get("steps", [])}


@pytest.mark.parametrize("platform", ["yahoo", "sleeper", "espn"])
def test_uv_setup_failure_falls_back_to_pip(platform):
    steps = _steps(platform)
    assert steps["Setup cached uv"].get("continue-on-error") is True
    install = steps["Install dependencies"]["run"]
    assert "command -v uv" in install
    assert f"python -m pip install --quiet --disable-pip-version-check -r requirements-weekly-update-{platform}.txt" in install


@pytest.mark.parametrize("platform", ["yahoo", "sleeper", "espn"])
def test_failure_record_installs_its_own_dependency(platform):
    run = _steps(platform)["Fail league update"]["run"]
    guard = run.index("python -c 'import requests'")
    assert guard < run.index("python scripts/league_update_workflow_receipt.py")
    assert guard < run.index("python scripts/record_league_update_status.py")
