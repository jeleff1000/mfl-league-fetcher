"""BASE PACKAGES: sealed inputs published once and named by later packages (the repo as the memory, applied to packages).
A package that would send the same sealed inputs with every run names up to three BASES instead; the worker fetches
them, holds each against its pin, opens them in order into the work folder and opens the package itself last, so the
package's files win. (Fleet copy: scripts/pfra/package_base.py, the same bytes; workflow pfra_package.yml.)

    package_base.py has-base IN_JSON          prints yes or no
    package_base.py fetch BOX ROOT            worker, WITHOUT the key: every base named by BOX/in.json is downloaded from
                                              ROOT/pfra-pkg-<base>/ into BOX/base/<n>/ and held against its pin
    package_base.py open BOX WORK NAME        worker, the step that holds the key: the bases opened in order, each bound to
                                              ITS OWN name, a base's instructions removed, the package opened last
    package_base.py pin IN_JSON               laptop: the pin of a sealed base, for a package's in.json
    package_base.py name IN_JSON PIN ...      laptop: writes "base" into a sealed package's in.json (PIN: a file `pin` wrote)

WHAT A PACKAGE'S in.json CARRIES:   "base": [{"name": "<base>", "in_json_sha256": "<64 hex>"}, ...]     at most three
THE PIN is the sha256 of the base's own in.json as it lies on its release. That file lists every sealed part with its
sha256 and size, and each downloaded part is held against it, so the pin names the base's content to the byte. A run
therefore says exactly what it was built on; a base is a new tag and is never uploaded again under a used one.
A BASE NEVER RUNS. What runs is said by job.json of the work folder. After the bases are opened and before the package
is, job.json is removed; after the package is opened it must be there, and then it can only be the package's own.
A base names no base of its own. The seal and the key are package_box.py's, unchanged; the key reaches only the step
that opens, never the job's code. Nothing here touches the Actions cache.
EVERY CHECK THAT DECIDES IS RAISED, NEVER ASSERTED: Python drops assert statements under -O or PYTHONOPTIMIZE, and one
line in an env block would then switch off the pin without a test failing. `must` raises Refused.
THE STEP'S OWN LOG SAYS WHAT A RUN WAS BUILT ON: each base's name and the first 16 hex of its pin are printed by the step
that opens (names and pins are public already: in.json lies in the clear on its release). bases.json in the result is the
full record; the step's log is the one the job cannot touch.
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
import time
import urllib.request
from pathlib import Path

NAME = re.compile(r"[a-z0-9-]+")
PART = re.compile(r"in\.[0-9]{3}")
SHA = re.compile(r"[0-9a-f]{64}")
MOST = 3
RUNS = "job.json"                         # what package_box.run reads: the one file that says what runs


class Refused(Exception):
    """a check that decides did not hold"""


def must(ok, why: str) -> None:
    """a check that decides: raised, never asserted (see the head of this file)"""
    if not ok:
        raise Refused(why)


def bases(meta: dict) -> list[dict]:
    """the bases a package's in.json names, each checked; [] when it names none"""
    b = meta.get("base")
    if b is None:
        return []
    must(isinstance(b, list) and 1 <= len(b) <= MOST, f"base: a list of one to {MOST} bases")
    seen = {meta.get("name")}
    for x in b:
        must(isinstance(x, dict) and set(x) == {"name", "in_json_sha256"}, "a base is {name, in_json_sha256}")
        must(isinstance(x["name"], str) and NAME.fullmatch(x["name"]), "bad base name")
        must(isinstance(x["in_json_sha256"], str) and SHA.fullmatch(x["in_json_sha256"]), "a pin is the sha256 of the base's in.json, 64 hex")
        must(x["name"] not in seen, "a base is named once, and a package is not its own base")
        seen.add(x["name"])
    return b


def held(base: dict, raw: bytes) -> dict:
    """a base's in.json as downloaded, against its pin -> what it lists"""
    got = hashlib.sha256(raw).hexdigest()
    must(got == base["in_json_sha256"], f"the base {base['name']} is not the one this package was built on: its in.json hashes to {got[:16]}, the pin says {base['in_json_sha256'][:16]}")
    m = json.loads(raw)
    must(isinstance(m, dict) and m.get("name") == base["name"], "the base's in.json carries another name")
    must("base" not in m, "a base names no base of its own")
    must(isinstance(m.get("parts"), dict) and m["parts"], "a base without parts")
    for p, x in m["parts"].items():
        must(isinstance(p, str) and PART.fullmatch(p), "bad part name")
        must(isinstance(x, dict) and SHA.fullmatch(str(x.get("sha256", ""))) and isinstance(x.get("size"), int), "a part is listed with its sha256 and size")
    return m


def _get(url: str, to: Path, tries: int = 8) -> None:
    for i in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=300) as r, open(to, "wb") as f:
                while b := r.read(2**22):
                    f.write(b)
            return
        except OSError as e:
            print("again", url.rsplit("/", 2)[-2:], repr(e)[:100], flush=True)
            time.sleep(15)
    raise SystemExit(f"{url} did not come")


def _sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while b := f.read(2**22):
            h.update(b)
    return h.hexdigest()


def fetch(box: Path, root: str, get=_get) -> list[dict]:
    """every base the package names, downloaded and held against its pin; BOX/bases.json says what was fetched"""
    out = []
    for i, b in enumerate(bases(json.loads((box / "in.json").read_text(encoding="utf-8")))):
        d = box / "base" / str(i)
        d.mkdir(parents=True, exist_ok=True)
        url = f"{root.rstrip('/')}/pfra-pkg-{b['name']}"
        get(f"{url}/in.json", d / "in.json")
        m = held(b, (d / "in.json").read_bytes())
        for p, x in m["parts"].items():
            get(f"{url}/{p}", d / p)
            must((d / p).stat().st_size == x["size"] and _sha(d / p) == x["sha256"], f"{p} of the base {b['name']} is not what its in.json lists")
        out.append(dict(name=b["name"], in_json_sha256=b["in_json_sha256"], parts=m["parts"]))
        print("base", b["name"], "fetched and held against its pin:", len(m["parts"]), "parts,", sum(x["size"] for x in m["parts"].values()) // 2**20, "MB", flush=True)
    (box / "bases.json").write_text(json.dumps(out), encoding="utf-8")
    return out


def open_all(box: Path, work: Path, name: str, record: Path = Path("bases.json")) -> list[dict]:
    """the bases in order, each bound to its own name, then the package: its files win, and only it says what runs"""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import package_box as BOX
    named = bases(json.loads((box / "in.json").read_text(encoding="utf-8")))
    opened = json.loads((box / "bases.json").read_text(encoding="utf-8"))
    must(named and [(o["name"], o["in_json_sha256"]) for o in opened] == [(b["name"], b["in_json_sha256"]) for b in named], "what was fetched is not what the package names")
    for i, o in enumerate(opened):
        BOX.unseal(box / "base" / str(i) / "in", work, o["name"])
        (work / RUNS).unlink(missing_ok=True)           # A BASE NEVER RUNS: its instructions, if it brought any, are gone before the package is opened
        print(f"BUILT ON base {i + 1} of {len(opened)}: {o['name']}  pin {o['in_json_sha256'][:16]}", flush=True)      # the step's own log: the job cannot touch it
    BOX.unseal(box / "in", work, name)
    must((work / RUNS).is_file(), f"the package brings no {RUNS} of its own: a base never says what runs")
    record.write_text(json.dumps(opened), encoding="utf-8")      # beside the work folder, not in it: the job cannot rewrite what it was built on
    print("opened", len(opened), "bases, then the package", flush=True)
    return opened


def pin(in_json: Path) -> dict:
    """laptop: the pin of a sealed base"""
    raw = in_json.read_bytes()
    b = dict(name=json.loads(raw)["name"], in_json_sha256=hashlib.sha256(raw).hexdigest())
    held(b, raw)
    return b


def name_bases(in_json: Path, pins: list[dict]) -> dict:
    """laptop: a sealed package's in.json gets its bases (the file is in the clear and lists the sealed parts; the seal is not touched)"""
    m = json.loads(in_json.read_text(encoding="utf-8"))
    m["base"] = [dict(name=p["name"], in_json_sha256=p["in_json_sha256"]) for p in pins]
    bases(m)
    in_json.write_text(json.dumps(m), encoding="utf-8")
    return m


if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["has-base"] and len(a) == 2:
        print("yes" if bases(json.loads(Path(a[1]).read_text(encoding="utf-8"))) else "no")
    elif a[:1] == ["fetch"] and len(a) == 3:
        fetch(Path(a[1]), a[2])
    elif a[:1] == ["open"] and len(a) == 4:
        open_all(Path(a[1]), Path(a[2]), a[3])
    elif a[:1] == ["pin"] and len(a) == 2:
        print(json.dumps(pin(Path(a[1]))))
    elif a[:1] == ["name"] and len(a) >= 3:
        print(json.dumps(name_bases(Path(a[1]), [json.loads(Path(f).read_text(encoding="utf-8")) for f in a[2:]])))
    else:
        raise SystemExit(__doc__)
