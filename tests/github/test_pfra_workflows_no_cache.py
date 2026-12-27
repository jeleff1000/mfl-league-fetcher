"""PFRA workflows must never touch the Actions cache (the repo's 10 GB LRU holds the fleet's caches) and must never
overwrite or delete releases: upload-only, read-only downloads."""
from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

WF = Path(__file__).resolve().parents[2] / ".github" / "workflows"
PFRA = sorted([*WF.glob("pfra_*.yml"), *WF.glob("newspaper_*.yml")])

FORBIDDEN = [
    (r"actions/cache", "actions/cache step"),
    (r"\bgh\s+cache\b", "gh cache command"),
    (r"actions/caches", "cache REST API"),
    (r"--clobber", "release asset overwrite"),
    (r"\bgh\s+release\s+delete", "release delete"),
    (r"\bgh\s+release\s+edit", "release edit"),
    (r"delete-asset|DELETE\s+/repos/.+/releases", "release asset delete"),
]


def test_pfra_workflows_exist():
    assert PFRA, "expected at least one pfra_*.yml workflow"


@pytest.mark.parametrize("path", PFRA, ids=lambda p: p.name)
def test_no_cache_or_release_mutation(path: Path):
    text = path.read_text(encoding="utf-8")
    body = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    for pat, what in FORBIDDEN:
        assert not re.search(pat, body), f"{path.name}: {what} is forbidden in PFRA workflows"


@pytest.mark.parametrize("path", PFRA, ids=lambda p: p.name)
def test_setup_actions_have_no_cache_option(path: Path):
    wf = yaml.safe_load(path.read_text(encoding="utf-8"))
    for job in (wf.get("jobs") or {}).values():
        for step in job.get("steps") or []:
            uses = str(step.get("uses", ""))
            if uses.startswith("actions/setup-"):
                w = step.get("with") or {}
                assert "cache" not in w and "cache-dependency-path" not in w, f"{path.name}: {uses} must not set cache"


@pytest.mark.parametrize("path", PFRA, ids=lambda p: p.name)
def test_parallelism_capped_at_ten(path: Path):
    wf = yaml.safe_load(path.read_text(encoding="utf-8"))
    for name, job in (wf.get("jobs") or {}).items():
        strat = job.get("strategy") or {}
        if "matrix" in strat:
            mp = strat.get("max-parallel")
            assert isinstance(mp, int) and mp <= 10, f"{path.name}:{name} needs max-parallel <= 10"
