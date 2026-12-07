"""Superseded refresh workers skip publication instead of failing (all platforms)."""
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("platform", ["yahoo", "sleeper", "espn"])
def test_superseded_refresh_skips_publication(platform):
    wf = yaml.safe_load((ROOT / f".github/workflows/{platform}_incremental_refresh_worker.yml").read_text(encoding="utf-8"))
    steps = [s for job in wf["jobs"].values() for s in job.get("steps", [])]
    publication = next(s for s in steps if s.get("id") == "publication")
    assert "steps.refresh.outputs.superseded != 'true'" in publication["if"]
    script = (ROOT / f"scripts/refresh_{platform}_active_season.py").read_text(encoding="utf-8")
    assert "raise SystemExit(run_refresh_main(main))" in script
