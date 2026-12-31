"""The learning round (pfra_round.yml) keeps its three holdings apart: the package key never meets the exam key, and the
one job that may write a release holds no key and runs no code of a package. A state's manifest goes up last."""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WF = yaml.safe_load((ROOT / ".github" / "workflows" / "pfra_round.yml").read_text(encoding="utf-8"))
JOBS = WF["jobs"]


def _text(step: dict) -> str:
    return "\n".join(str(v) for v in (step.get("run", ""), step.get("env", ""), step.get("with", ""), step.get("uses", "")))


def _steps(job: str) -> list[dict]:
    return JOBS[job]["steps"]


def test_only_the_state_job_may_write():
    assert WF["permissions"] == {"contents": "read"}
    assert JOBS["state"]["permissions"] == {"contents": "write"}
    assert "permissions" not in JOBS["work"] and "permissions" not in JOBS["score"]
    assert set(JOBS) == {"work", "score", "state"}


def test_the_state_job_holds_no_key_and_runs_no_code_of_a_package():
    for s in _steps("state"):
        t = _text(s)
        assert "secrets." not in t, "the job that may write holds no secret"
        assert "package_box" not in t, "the job that may write opens and runs no package"
    assert "secrets." not in str(JOBS["state"].get("env", ""))
    runs = "\n".join(s.get("run", "") for s in _steps("state"))
    assert [l.split()[1] for l in runs.splitlines() if l.strip().startswith("python ")] == ["scripts/pfra/round_state.py"] * 2


def test_no_step_holds_both_keys_and_the_exam_key_stands_in_one_step():
    holders = {"PFRA_PACKAGE_KEY": [], "PFRA_EXAM_KEY": []}
    for job in JOBS:
        assert "secrets." not in str(JOBS[job].get("env", "")), "a key belongs to a step, never to a whole job"
        for s in _steps(job):
            env = str(s.get("env", ""))
            assert not ("secrets.PFRA_PACKAGE_KEY" in env and "secrets.PFRA_EXAM_KEY" in env)
            for k in holders:
                if f"secrets.{k}" in env:
                    holders[k].append((job, s["name"]))
    assert "secrets." not in str(WF.get("env", ""))
    assert [j for j, _ in holders["PFRA_EXAM_KEY"]] == ["score"]
    assert [j for j, _ in holders["PFRA_PACKAGE_KEY"]] == ["work", "score"]
    assert holders["PFRA_EXAM_KEY"][0][1] != holders["PFRA_PACKAGE_KEY"][1][1]


def test_the_training_job_never_sees_the_exam():
    for s in _steps("work"):
        t = _text(s)
        assert "PFRA_EXAM_KEY" not in t and "pfra-exam-" not in t


def test_a_failed_job_leaves_no_state():
    assert JOBS["state"]["needs"] == ["work", "score"] and JOBS["score"]["needs"] == "work"
    cond = JOBS["state"]["if"]
    assert "!failure()" in cond and "!cancelled()" in cond and "needs.score.result == 'success'" in cond
    for job in ("work", "score"):                         # the sealed log goes home, then the job ends as its work ended
        names = [s.get("name", s.get("uses", "")) for s in _steps(job)]
        up = next(i for i, s in enumerate(_steps(job)) if str(s.get("uses", "")).startswith("actions/upload-artifact"))
        assert _steps(job)[up]["if"] == "always()" and up == len(names) - 2 and "own end" in names[-1]


def test_the_manifest_goes_up_last_and_only_after_the_release_was_held_against_it():
    run = _steps("state")[-1]["run"]
    create, held, manifest = run.index("gh release create"), run.index("round_state.py held"), run.index("out/state.json", run.index("gh release upload"))
    assert create < held < manifest
    assert "out/state.json" not in run[create:held] and "out/assets/*" in run[create:held], "the manifest is not among the first assets"
    assert run.count("gh release upload") == 1


def test_one_round_at_a_time_from_one_parent_and_at_most_six_variants():
    assert WF["concurrency"] == {"group": "pfra-round-${{ inputs.parent }}", "cancel-in-progress": False}
    assert JOBS["work"]["strategy"]["max-parallel"] == 6


def test_no_check_that_decides_can_be_switched_off():
    # Python drops assert statements under -O or PYTHONOPTIMIZE: the round's checks are raised, and the workflow sets neither
    text = (ROOT / ".github" / "workflows" / "pfra_round.yml").read_text(encoding="utf-8")
    body = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    assert "PYTHONOPTIMIZE" not in body and not re.search(r"python[0-9.]*\s+(-\w*\s+)*-\w*O", body)
    for name in ("round_state.py", "round_promote.py", "round_must.py"):
        assert not re.search(r"^\s*assert\b", (ROOT / "scripts" / "pfra" / name).read_text(encoding="utf-8"), re.M), f"{name}: a check written as an assert statement"
    code = f"import sys; sys.path.insert(0, {str(ROOT / 'scripts' / 'pfra')!r}); import round_promote as P; P.decide([], ['a'])"
    for flags in ([], ["-O"], ["-OO"]):                    # a variant without a gate line is refused with the optimiser on too
        r = subprocess.run([sys.executable, *flags, "-c", code], capture_output=True, text=True)
        assert r.returncode != 0 and "Refused" in r.stderr, (flags, r.stderr[-300:])
