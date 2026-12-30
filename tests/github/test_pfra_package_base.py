"""Base packages (pfra_package.yml, scripts/pfra/package_base.py): sealed inputs published once and named by later packages.
A base is pinned, is bound to its own name, never says what runs, and a package that names no base takes the steps it
always took."""
from __future__ import annotations

import hashlib
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "pfra"))
import package_base as PB  # noqa: E402

WF = yaml.safe_load((ROOT / ".github" / "workflows" / "pfra_package.yml").read_text(encoding="utf-8"))
STEPS = WF["jobs"]["package"]["steps"]
KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="        # a made-up key (32 bytes), never a real one
PIN = "ab" * 32


# ---- the workflow -----------------------------------------------------------------------------------------------------
def test_the_key_stands_in_one_step_and_the_bases_are_fetched_without_it():
    with_key = [s for s in STEPS if "secrets." in str(s.get("env", ""))]
    assert [s["name"] for s in with_key] == ["Open, run, seal"] and "secrets." not in str(WF["jobs"]["package"].get("env", "")) + str(WF.get("env", ""))
    download = next(s for s in STEPS if s.get("name", "").startswith("Download the package"))
    assert "package_base.py fetch box" in download["run"] and "env" not in download
    assert WF["permissions"] == {"contents": "read"}


def test_no_check_that_decides_can_be_switched_off():
    # Python drops assert statements under -O or PYTHONOPTIMIZE: the checks are raised, and the workflow sets neither
    text = (ROOT / ".github" / "workflows" / "pfra_package.yml").read_text(encoding="utf-8")
    body = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    assert "PYTHONOPTIMIZE" not in body and not re.search(r"python[0-9.]*\s+(-\w*\s+)*-\w*O", body)
    src = (ROOT / "scripts" / "pfra" / "package_base.py").read_text(encoding="utf-8")
    assert not re.search(r"^\s*assert\b", src, re.M), "a check written as an assert statement"
    four = json.dumps(dict(name="p", parts={}, base=[dict(name=f"b{i}", in_json_sha256=PIN) for i in range(4)]))
    code = f"import sys; sys.path.insert(0, {str(ROOT / 'scripts' / 'pfra')!r}); import json, package_base as PB; PB.bases(json.loads({four!r}))"
    for flags in ([], ["-O"], ["-OO"]):                    # the same refusal with the optimiser on
        r = subprocess.run([sys.executable, *flags, "-c", code], capture_output=True, text=True)
        assert r.returncode != 0 and "Refused" in r.stderr, flags


def test_a_package_without_a_base_takes_the_steps_it_always_took():
    run = next(s for s in STEPS if s.get("name") == "Open, run, seal")["run"]
    plain = 'python scripts/pfra/package_box.py open box/in work "$NAME"'
    assert plain in run and run.index("else") < run.index(plain) < run.index("fi")      # the old line, in the branch of a package that names no base
    assert run.index('package_base.py open box work "$NAME"') < run.index("else")
    assert run.count("package_base.py has-base box/in.json") == 1 and 'bases=$(' in run   # an assignment: a script that cannot say stops the step
    order = [run.index(x) for x in ("package_box.py run work result", "cp bases.json result/bases.json", "package_box.py seal result")]
    assert order == sorted(order)                         # the record of the bases goes into the result before it is sealed


# ---- what a package may name ------------------------------------------------------------------------------------------
def test_a_package_names_at_most_three_bases_each_with_a_name_and_a_pin():
    ok = dict(name="pkg", parts={}, base=[dict(name=f"b{i}", in_json_sha256=PIN) for i in range(3)])
    assert [b["name"] for b in PB.bases(ok)] == ["b0", "b1", "b2"] and PB.bases(dict(name="pkg", parts={})) == []
    for bad in ([dict(name=f"b{i}", in_json_sha256=PIN) for i in range(4)],                      # more than three
                [],                                                                              # a list of none
                [dict(name="Bad Name", in_json_sha256=PIN)], [dict(name="../x", in_json_sha256=PIN)],          # a bad base name
                [dict(name="b", in_json_sha256="12")], [dict(name="b")], [dict(name="b", in_json_sha256=PIN, more=1)],
                [dict(name="b", in_json_sha256=PIN)] * 2,                                         # one base twice
                [dict(name="pkg", in_json_sha256=PIN)],                                          # its own base
                "b"):
        with pytest.raises(PB.Refused):
            PB.bases(dict(name="pkg", parts={}, base=bad))


def test_a_base_is_held_against_its_pin_and_its_parts_have_the_names_of_parts():
    raw = json.dumps(dict(name="b", parts={"in.000": dict(sha256=PIN, size=3)})).encode()
    pin = dict(name="b", in_json_sha256=hashlib.sha256(raw).hexdigest())
    assert PB.held(pin, raw)["name"] == "b"
    with pytest.raises(PB.Refused):                    # a hash that differs: another base than the one the package was built on
        PB.held(dict(pin, in_json_sha256=PIN), raw)
    for other in (dict(name="b", parts={"../in.000": dict(sha256=PIN, size=3)}), dict(name="b", parts={"in.0000": dict(sha256=PIN, size=3)}),      # a bad part name
                  dict(name="c", parts={"in.000": dict(sha256=PIN, size=3)}),                    # another name inside
                  dict(name="b", parts={}), dict(name="b", parts={"in.000": dict(sha256=PIN, size=3)}, base=[dict(name="x", in_json_sha256=PIN)])):      # a base of a base
        r = json.dumps(other).encode()
        with pytest.raises(PB.Refused):
            PB.held(dict(name="b", in_json_sha256=hashlib.sha256(r).hexdigest()), r)


# ---- fetched, opened, and never run -----------------------------------------------------------------------------------
def _release(d: Path, name: str, files: dict) -> dict:
    """a sealed package as a release would hold it: releases/pfra-pkg-<name>/in.json + parts -> its pin"""
    import package_box as BOX
    src = d / "src" / name
    for rel, text in files.items():
        (src / rel).parent.mkdir(parents=True, exist_ok=True)
        (src / rel).write_text(text)
    BOX.seal(src, d / "releases" / f"pfra-pkg-{name}" / "in", name)
    return PB.pin(d / "releases" / f"pfra-pkg-{name}" / "in.json")


def _box(d: Path, name: str, pins: list) -> Path:
    """what the download step leaves: the package's own in.json (with its bases) and parts"""
    box = d / "box"
    shutil.rmtree(box, ignore_errors=True)
    shutil.copytree(d / "releases" / f"pfra-pkg-{name}", box)
    if pins:
        PB.name_bases(box / "in.json", pins)
    return box


def _local(d: Path):
    def get(url: str, to: Path) -> None:
        shutil.copyfile(d / "releases" / Path(*url.split("/")[-2:]), to)
    return get


def test_bases_are_opened_in_order_the_package_last_and_a_base_never_says_what_runs(tmp_path, monkeypatch, capsys):
    pytest.importorskip("cryptography")
    monkeypatch.setenv("PFRA_PACKAGE_KEY", KEY)
    monkeypatch.chdir(tmp_path)
    b1 = _release(tmp_path, "inputs-a", {"data/a.txt": "a of the first base", "data/both.txt": "the first base's", "job.json": '{"cmd": ["python", "-c", "raise SystemExit(9)"]}'})
    b2 = _release(tmp_path, "inputs-b", {"data/b.txt": "b of the second base", "data/both.txt": "the second base's", "code/x.py": "the base's code"})
    _release(tmp_path, "run-1", {"job.json": '{"cmd": ["python", "code/x.py"]}', "code/x.py": "the package's own code"})
    box = _box(tmp_path, "run-1", [b1, b2])
    got = PB.fetch(box, "https://example.invalid/releases/download", get=_local(tmp_path))
    assert [g["name"] for g in got] == ["inputs-a", "inputs-b"] and (box / "base" / "1" / "in.000").exists()
    capsys.readouterr()
    PB.open_all(box, tmp_path / "work", "run-1")
    said = capsys.readouterr().out                         # the step's own log says what the run was built on: each base's name and pin
    assert f"base 1 of 2: inputs-a  pin {b1['in_json_sha256'][:16]}" in said and f"base 2 of 2: inputs-b  pin {b2['in_json_sha256'][:16]}" in said
    w = tmp_path / "work"
    assert (w / "data" / "a.txt").read_text() == "a of the first base" and (w / "data" / "b.txt").read_text() == "b of the second base"
    assert (w / "data" / "both.txt").read_text() == "the second base's"                          # in order: a later base over an earlier one
    assert (w / "code" / "x.py").read_text() == "the package's own code"                        # the package last: its files win
    assert json.loads((w / "job.json").read_text())["cmd"] == ["python", "code/x.py"]           # the package's instructions, not the base's
    rec = json.loads((tmp_path / "bases.json").read_text())                                     # the record, beside the work folder
    assert [(r["name"], r["in_json_sha256"]) for r in rec] == [(b1["name"], b1["in_json_sha256"]), (b2["name"], b2["in_json_sha256"])]

    # A PACKAGE WITHOUT ITS OWN INSTRUCTIONS is refused, though a base brought some
    _release(tmp_path, "run-2", {"code/y.py": "no job.json here"})
    box = _box(tmp_path, "run-2", [b1])
    PB.fetch(box, "https://example.invalid/releases/download", get=_local(tmp_path))
    with pytest.raises(PB.Refused):
        PB.open_all(box, tmp_path / "work2", "run-2")
    assert not (tmp_path / "work2" / "job.json").exists()                                       # the base's instructions were removed, not kept for the run

    # A BASE UPLOADED AGAIN WITH OTHER CONTENT is not the base the package was built on
    stale = dict(b1)
    _release(tmp_path / "again", "inputs-a", {"data/a.txt": "another a"})
    shutil.copytree(tmp_path / "again" / "releases" / "pfra-pkg-inputs-a", tmp_path / "releases" / "pfra-pkg-inputs-a", dirs_exist_ok=True)
    box = _box(tmp_path, "run-1", [stale])
    with pytest.raises(PB.Refused):
        PB.fetch(box, "https://example.invalid/releases/download", get=_local(tmp_path))

    # A PART THAT IS NOT WHAT THE BASE'S in.json LISTS (cut short on the way)
    box = _box(tmp_path, "run-1", [b2])
    def short(url: str, to: Path) -> None:
        _local(tmp_path)(url, to)
        if to.name == "in.000":
            to.write_bytes(to.read_bytes()[:-1])
    with pytest.raises(PB.Refused):
        PB.fetch(box, "https://example.invalid/releases/download", get=short)

    # A BASE IS BOUND TO ITS OWN NAME: the same sealed bytes under another name do not open
    shutil.copytree(tmp_path / "releases" / "pfra-pkg-inputs-b", tmp_path / "releases" / "pfra-pkg-renamed")
    meta = json.loads((tmp_path / "releases" / "pfra-pkg-renamed" / "in.json").read_text())
    (tmp_path / "releases" / "pfra-pkg-renamed" / "in.json").write_text(json.dumps(dict(meta, name="renamed")))
    box = _box(tmp_path, "run-1", [PB.pin(tmp_path / "releases" / "pfra-pkg-renamed" / "in.json")])
    PB.fetch(box, "https://example.invalid/releases/download", get=_local(tmp_path))
    with pytest.raises(Exception):
        PB.open_all(box, tmp_path / "work3", "run-1")


def test_has_base_says_yes_or_no_and_stops_on_a_file_it_cannot_read(tmp_path):
    f = tmp_path / "in.json"
    say = lambda: subprocess.run([sys.executable, str(ROOT / "scripts" / "pfra" / "package_base.py"), "has-base", str(f)], capture_output=True, text=True)
    f.write_text(json.dumps(dict(name="p", parts={"in.000": {}})))
    assert (say().stdout.strip(), say().returncode) == ("no", 0)
    f.write_text(json.dumps(dict(name="p", parts={}, base=[dict(name="b", in_json_sha256=PIN)])))
    assert (say().stdout.strip(), say().returncode) == ("yes", 0)
    f.write_text(json.dumps(dict(name="p", parts={}, base=[dict(name="b", in_json_sha256=PIN)] * 4)))
    assert say().returncode != 0 and say().stdout.strip() == ""                                 # neither yes nor no: the step stops
    f.write_text("{ not json")
    assert say().returncode != 0
