"""A ROUND WRITES THE NEXT STATE: the fixed, public code of the round workflow's jobs (fleet copy: scripts/pfra/round_state.py,
the same bytes). The state's format is keys_exam/state.py's ("pfra state 1": one format, one verify); this file makes a
state FROM a state inside a job and never changes what a field means.

    round_state.py seal-part RESULT BACK ROUND VARIANT      job `work`, the step that holds the package key: a variant's
                                                            result becomes a part of the next state, sealed under that
                                                            part's own key; BACK gets its assets, its entry, its summary
    round_state.py lay ROUND PARENT VARIANTS IN TO          job `score`, the step that holds the package key (never the
                                                            exam's): the candidates' parts opened into TO/cand/<variant>,
                                                            the readers they stand against into TO/readers/<n>
    round_state.py write --round R --parent P --variants JSON --in IN --out OUT [--package X] [--exam E]
                                                            job `state` (no key, no package's code, the only job that may
                                                            write): the promotion rule on the score lines, the manifest,
                                                            OUT/assets/* to upload first and OUT/state.json to upload LAST
    round_state.py held OUT/state.json ASSETS.json          job `state`, between the two uploads: the release holds what the
                                                            manifest says lies on this tag, and nothing else

WHAT A STATE IS: a state exists when its state.json exists and every sha256 in it is right. The manifest goes up last; a
release that broke off before it is no state, and its tag is dead: a tag is never reused, edited or deleted.
A PART THAT DID NOT CHANGE IS NAMED, NOT COPIED: its entry keeps the tag it lies on. A round's own parts are named
round-<round>-<variant>, so no two parts of any two tags share an asset name.
A ROUND WITH NO VARIANT learns nothing: every part of the parent named, a new manifest. It proves the write path.

`write`, `held` and `child` use the standard library alone: the job that may write installs nothing.
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import hmac
import json
import os
import re
import shutil
import sys
import time
import urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))      # the helper lies beside this file, wherever the file is run from
from round_must import must  # noqa: E402

FORMAT = "pfra state 1"
ASSET = 400 * 2**20                      # a sealed part is cut into assets of this size, as keys_exam/state.py cuts them
NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")
LINE = "honest digits"
F9 = "crnn_team_f9"                      # the reader that reads pages today: scored beside a candidate, decides nothing


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(2**22), b""):
            h.update(b)
    return h.hexdigest()


def repo() -> str:
    return os.environ.get("GITHUB_REPOSITORY") or "jeleff1000/mfl-league-fetcher"


def state_tag(round_: str) -> str:
    must(NAME.fullmatch(round_), "a round's name: small letters, digits, hyphens")
    return f"pfra-state-{round_}"


def part_name(round_: str, variant: str) -> str:
    must(NAME.fullmatch(round_) and NAME.fullmatch(variant), "names of a round and a variant: small letters, digits, hyphens")
    return f"round-{round_}-{variant}"


def part_key(package_key: str, lies_on: str, part: str) -> str:
    """a part's own key, as keys_exam/state.py makes it: HMAC-SHA256(package key, 'state|<the tag it lies on>|<part>')"""
    k = base64.b64decode(package_key.strip())
    must(len(k) == 32, "the package key is 32 bytes")
    return base64.b64encode(hmac.new(k, f"state|{lies_on}|{part}".encode(), hashlib.sha256).digest()).decode()


def get(tag: str, name: str, to: Path, tries: int = 8) -> Path:
    """one asset of a release, by its plain address (a release is public; what matters in it is sealed)"""
    to.parent.mkdir(parents=True, exist_ok=True)
    for i in range(tries):
        try:
            with urllib.request.urlopen(f"https://github.com/{repo()}/releases/download/{tag}/{name}", timeout=300) as r, open(to, "wb") as f:
                shutil.copyfileobj(r, f, 2**20)
            return to
        except OSError as e:
            print("again", tag, name, repr(e)[:120], flush=True)
            time.sleep(5 * (i + 1))
    raise SystemExit(f"{name} of {tag} did not come")


def manifest_of(tag: str, to: Path) -> dict:
    man = json.loads(get(tag, "state.json", to).read_text(encoding="utf-8"))
    must(man.get("format") == FORMAT and man.get("state") == tag, f"{tag}: not a state of format {FORMAT!r}")
    return man


# ---- sealing and opening a part (the steps that hold the package key) -------------------------------------------------
def _box():
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))          # in the private repo package_box.py lies one folder up
    import package_box as BOX
    return BOX


def seal_part(result: Path, back: Path, round_: str, variant: str) -> dict:
    BOX = _box()
    tag, part = state_tag(round_), part_name(round_, variant)
    done = json.loads((result / "done.json").read_text())
    back.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(result / "done.json", back / f"{part}.done.json")     # the end of the job: the public run page shows as much
    if (result / "summary.json").exists():
        shutil.copyfile(result / "summary.json", back / f"{part}.summary.json")      # counts only, in the clear
    if (result / "leave_out.parquet").exists():
        shutil.copyfile(result / "leave_out.parquet", back / f"{part}.leave_out.parquet")      # the newer list the round used: clear, as every list is
    home = result.parent / "_part"
    shutil.rmtree(home, ignore_errors=True)
    home.mkdir()
    result.rename(home / part)                                            # the files are named <part>/... inside the seal
    holds = [dict(name=p.relative_to(home).as_posix(), bytes=p.stat().st_size, sha256=sha(p)) for p in sorted(home.rglob("*")) if p.is_file()]
    package_key, was = os.environ["PFRA_PACKAGE_KEY"], BOX.PART
    os.environ["PFRA_PACKAGE_KEY"], BOX.PART = part_key(package_key, tag, part), ASSET
    try:
        BOX.seal(home, back / part, f"{tag}:{part}")
    finally:
        os.environ["PFRA_PACKAGE_KEY"], BOX.PART = package_key, was
    (back / f"{part}.json").unlink()                                      # package_box's own note; the entry below says more
    sealed = {p.name: dict(bytes=p.stat().st_size, sha256=sha(p)) for p in sorted(back.glob(part + ".*")) if p.suffix[1:].isdigit()}
    entry = dict(kind="weights", what=f"variant {variant} of round {round_}: the reader's weights (model.pt), the pages it was taught on "
                                      "(lessons.parquet), its epochs (metrics.json), its counts (summary.json), the job's log",
                 built_by="scripts/pfra_extract/rounds/round_train.py inside the round's sealed package; sealed by scripts/pfra/round_state.py",
                 lies_on=tag, sealed_as=f"{tag}:{part}", files=len(holds), bytes=sum(h["bytes"] for h in holds), holds=holds, sealed=sealed,
                 job_ended_with=done["rc"])
    (back / f"{part}.part.json").write_text(json.dumps(entry, indent=1), encoding="utf-8")
    print(f"{part}: {len(holds)} files sealed into {len(sealed)} assets; the job ended with {done['rc']}", flush=True)
    return entry


def open_part(man: dict, part: str, to: Path, box: Path, here: Path | None = None) -> None:
    """a part of a state, fetched from the tag it lies on (or taken from `here`), held against the manifest, opened.
    For the workflow's own steps, which hold the package key and make the part's key from it. INSIDE A JOB a state is
    opened by keys_exam/state.py's open_state, with the keys the job's package carries: one way there, and not this one."""
    BOX = _box()
    p = man["parts"][part]
    lies = p.get("lies_on") or man["state"]
    for name, g in p["sealed"].items():
        f = (here / name) if here and (here / name).exists() else get(lies, name, box / name)
        if f.parent != box:
            box.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(f, box / name)
        must((box / name).stat().st_size == g["bytes"] and sha(box / name) == g["sha256"], f"{name} is not the manifest's")
    package_key = os.environ["PFRA_PACKAGE_KEY"]
    os.environ["PFRA_PACKAGE_KEY"] = part_key(package_key, lies, part)
    try:
        BOX.unseal(box / part, to, p.get("sealed_as") or f"{lies}:{part}")
    finally:
        os.environ["PFRA_PACKAGE_KEY"] = package_key
    for name in p["sealed"]:
        (box / name).unlink()
    wrong = [h["name"] for h in p["holds"] if not (to / h["name"]).exists() or (to / h["name"]).stat().st_size != h["bytes"]]
    must(not wrong, f"{part}: not as the manifest says after opening: {wrong[:5]}")


def lay(round_: str, parent: str, variants: list, src: Path, to: Path) -> dict:
    """for the scoring step: cand/<variant>/ and readers/<n>/, and readers/against.json that says which is which"""
    tag, box = state_tag(round_), to / "_box"
    man = manifest_of(parent, box / "state.json")
    for v in variants:
        part = part_name(round_, v)
        entry = json.loads((src / f"{part}.part.json").read_text(encoding="utf-8"))
        open_part(dict(state=tag, parts={part: entry}), part, to / "_cand", box, here=src)
        (to / "cand").mkdir(parents=True, exist_ok=True)
        (to / "_cand" / part).rename(to / "cand" / v)
    head = ((man.get("lines") or {}).get(LINE) or {}).get("head")
    against = dict(line=LINE, against=head, also=[F9], readers={})
    by_name = {r["reader"]: r for r in man["readers"]}
    opened: set = set()
    for i, name in enumerate([n for n in (head, F9) if n]):
        r = by_name[name]
        parts = [r["part"]] if r.get("part") else ["readers", "labels"]       # a reader of state 0: its weights and its lessons lie in two parts
        for p in parts:
            if p not in opened:
                open_part(man, p, to / "_state", box)
                opened.add(p)
        against["readers"][name] = dict(folder=f"readers/{i}", weights=r["weights"], lessons=r["lessons"]["table"], root="_state")
    (to / "readers").mkdir(parents=True, exist_ok=True)
    (to / "readers" / "against.json").write_text(json.dumps(against, indent=1), encoding="utf-8")
    shutil.rmtree(box, ignore_errors=True)
    print(json.dumps(against), flush=True)
    return against


# ---- the manifest of the next state (standard library alone) ----------------------------------------------------------
def child(parent: dict, tag: str, made: str, made_from: dict, record: dict, new_parts: dict, new_readers: list, leave_out: dict,
          head: str | None = None) -> dict:
    """the parent's manifest with only what a round changes. A part of the parent keeps the tag it lies on."""
    must(parent.get("format") == FORMAT, f"the parent is not of format {FORMAT!r}")
    was = parent["state"]
    must(tag != was and tag.startswith("pfra-state-"), "the next state is a new tag")
    must("code_commit" in made_from, "made_from says the commit of the code that made the state")
    man = json.loads(json.dumps(parent))
    man.update(state=tag, parent=was, made=made, made_from=made_from, round=record, sealed=made)
    # labels_by_how, leave_out_failures and exam_check stand as the state that counted them wrote them, while the labels part is that state's
    man["carried_from"] = parent.get("carried_from") or was
    for name, p in man["parts"].items():
        p["lies_on"] = p.get("lies_on") or was
        p["sealed_as"] = p.get("sealed_as") or f"{p['lies_on']}:{name}"
    used = {a for p in man["parts"].values() for a in (p.get("sealed") or {})}
    for name, p in new_parts.items():
        must(name not in man["parts"], f"a part named {name} is in the parent")
        must(p["lies_on"] == tag, f"{name}: a round's own part lies on its own tag")
        # a part under a part key is bound to its tag and name; one sealed with another key (the exam's own) says so and keeps its own binding
        must(p.get("sealed_with") or p["sealed_as"] == f"{tag}:{name}", f"{name}: sealed as {p['sealed_as']!r}, not as a part of {tag}")
        must(p["sealed"] and not set(p["sealed"]) & used, f"{name}: an asset name is taken by another part")
        used |= set(p["sealed"])
        man["parts"][name] = p
    names = [r["reader"] for r in man["readers"]] + [r["reader"] for r in new_readers]
    must(len(names) == len(set(names)), "a reader's name stands once in a state")
    man["readers"] = man["readers"] + new_readers
    man["clear"]["leave_out.parquet"] = leave_out
    lines = dict(man.get("lines") or {})
    if head:
        must(head in names, "the head of a line is a reader of the state")
        lines[LINE] = dict(head=head, since=tag, before=(lines.get(LINE) or {}).get("head"))
    man["lines"] = lines
    return man


def reader_entry(summary: dict, part: str, starts_from: str | None) -> dict:
    return dict(reader=summary["reader"], kind="the one digit reader, every exam game left out: a round's candidate", line=summary["line"],
                weights=[f"{part}/model.pt"], part=part, starts_from=starts_from,
                lessons=dict(table=f"{part}/lessons.parquet", pages=summary["taught_on_pages"], games=summary["taught_on_games"],
                             through=["the choice of the epoch", "training"], how_known="exact: written by the job that taught it"))


def write(round_: str, parent_tag: str, variants: list, src: Path, out: Path, package: str = "", exam: str = "",
          parent: dict | None = None) -> dict:
    from round_promote import decide
    tag = state_tag(round_)
    must(len(variants) <= 6 and len(set(variants)) == len(variants), "at most six variants, each once")
    (out / "assets").mkdir(parents=True, exist_ok=True)
    parent = parent or manifest_of(parent_tag, out / "_parent.json")
    must(parent["state"] == parent_tag, 'a check did not hold: parent["state"] == parent_tag')
    lo = out / "assets" / "leave_out.parquet"
    newer = sorted(src.glob("*.leave_out.parquet"))        # a newer list the round's package brought (it holds the state's own: a list only grows)
    if newer:
        must(len({sha(f) for f in newer}) == 1 and len(newer) == len(variants), "the variants of one round used one leave-out list")
        shutil.copyfile(newer[0], lo)
    else:
        get(parent_tag, "leave_out.parquet", lo)
    was = parent["clear"]["leave_out.parquet"]
    same = lo.stat().st_size == was["bytes"] and sha(lo) == was["sha256"]
    must(same or variants, "a round that learns nothing carries the parent's list as it is")
    asked = ((parent.get("round") or {}).get("exam_asked") or {}).get("now", 0)
    new_parts, new_readers, summaries, scored, decision, head = {}, [], {}, None, None, None
    old_head = ((parent.get("lines") or {}).get(LINE) or {}).get("head")
    for v in variants:
        part = part_name(round_, v)
        entry = json.loads((src / f"{part}.part.json").read_text(encoding="utf-8"))
        must(entry.pop("job_ended_with") == 0, f"variant {v} ended badly: a failed round writes no state")
        for a, g in entry["sealed"].items():
            f = src / a
            must(f.stat().st_size == g["bytes"] and sha(f) == g["sha256"], f"{a} is not what its job sealed")
            shutil.copyfile(f, out / "assets" / a)
        s = json.loads((src / f"{part}.summary.json").read_text(encoding="utf-8"))
        must(s["variant"] == v and s["line"] == LINE and s["leave_out_check"]["clean"], f"variant {v}: no clean leave-out check in its summary")
        new_parts[part], summaries[v] = entry, s
        new_readers.append(reader_entry(s, part, old_head if s["start"] == "parent" else None))
    if variants:
        scored = json.loads((src / "score_lines.json").read_text(encoding="utf-8"))      # the exam's own words: carried whole into the record
        decision = decide(scored["lines"], variants, {v: s["held_back_right"] for v, s in summaries.items()}, against=old_head)
        if decision["decision"] in ("promoted", "head"):
            head = summaries[decision["candidate"]]["reader"]
        if not same:                                       # the list grew: its rows are the work jobs' own count
            n = {json.dumps(s["leave_out_list"], sort_keys=True) for s in summaries.values()}
            must(len(n) == 1, "the variants of one round used one leave-out list")
            ll = next(iter(summaries.values()))["leave_out_list"]
            was = dict(was, rows=ll["pages"] + ll["games"])
        for f in sorted(src.glob("exam-boxes-*")):          # the box-by-box table, sealed under the exam's own key
            shutil.copyfile(f, out / "assets" / f.name)
    boxes = {f.name: dict(bytes=f.stat().st_size, sha256=sha(f)) for f in sorted((out / "assets").glob("exam-boxes-*"))}
    if boxes:
        name = f"exam-boxes-{round_}"
        new_parts[name] = dict(kind="record", what=f"round {round_}: the score box by box. SEALED UNDER THE EXAM'S OWN KEY, not a part key: only the "
                                                   "keeper of the exam opens it", built_by="the exam's own sealed package, in the round's score job",
                               lies_on=tag, sealed_as=f"{exam}:boxes:{round_}", sealed_with="the exam's own key, not a part key",
                               files=0, bytes=0, holds=[], sealed=boxes)
    made = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()
    record = dict(round=round_, package=package or None, exam=exam or None, variants=variants,
                  what=("a round that learns nothing: every part of the parent is named, none is copied; it proves that a job can write a state"
                        if not variants else "the one digit reader taught on the parent's labels, every exam game left out"),
                  summaries=summaries, scored=scored, decision=decision,
                  exam_asked=dict(before=asked, this_round=len(variants), now=asked + len(variants),
                                  what="candidates scored along this line of states; the exam's own count for its version is in scored.asked"),
                  said_with_every_score=parent.get("said_with_every_score"))
    made_from = dict(code_commit=os.environ.get("GITHUB_SHA", "not in a job"), tool="scripts/pfra/round_state.py (the round workflow's state job)",
                     repo=repo(), workflow_run=os.environ.get("GITHUB_RUN_ID"))
    man = child(parent, tag, made, made_from, record, new_parts, new_readers,
                dict(was, bytes=lo.stat().st_size, sha256=sha(lo)), head)
    (out / "state.json").write_text(json.dumps(man, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(dict(state=tag, parent=parent_tag, variants=variants, decision=decision, new_parts=sorted(new_parts),
                          assets=sorted(p.name for p in (out / "assets").iterdir())), indent=1), flush=True)
    return man


def held(state_json: Path, listing: Path) -> int:
    """the release against the manifest, before the manifest goes up: every asset that lies on this tag, by name and size"""
    man = json.loads(state_json.read_text(encoding="utf-8"))
    there = {a["name"]: a["size"] for a in json.loads(listing.read_text(encoding="utf-8"))["assets"]}
    want = {"leave_out.parquet": man["clear"]["leave_out.parquet"]["bytes"]}
    for p in man["parts"].values():
        if (p.get("lies_on") or man["state"]) == man["state"]:
            want.update({k: v["bytes"] for k, v in p["sealed"].items()})
    bad = [f"{k}: {there.get(k)} bytes in the release, {v} in the manifest" for k, v in sorted(want.items()) if there.get(k) != v]
    bad += [f"{k}: in the release and not in the manifest" for k in sorted(set(there) - set(want))]
    for b in bad:
        print("FAULT:", b, flush=True)
    print(f"{man['state']}: {len(want)} assets lie on this tag; " + ("the release holds them" if not bad else f"{len(bad)} faults: the manifest does NOT go up"), flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    a = sys.argv[1:]
    if not a or a[0] not in ("seal-part", "lay", "write", "held"):
        raise SystemExit(__doc__)
    if a[0] == "seal-part":
        seal_part(Path(a[1]), Path(a[2]), a[3], a[4])
    elif a[0] == "lay":
        lay(a[1], a[2], json.loads(a[3]), Path(a[4]), Path(a[5]))
    elif a[0] == "held":
        raise SystemExit(held(Path(a[1]), Path(a[2])))
    else:
        import argparse
        ap = argparse.ArgumentParser()
        ap.add_argument("cmd"); ap.add_argument("--round", required=True); ap.add_argument("--parent", required=True)
        ap.add_argument("--variants", default="[]"); ap.add_argument("--in", dest="src", required=True); ap.add_argument("--out", required=True)
        ap.add_argument("--package", default=""); ap.add_argument("--exam", default="")
        g = ap.parse_args()
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        write(g.round, g.parent, json.loads(g.variants), Path(g.src), Path(g.out), g.package, g.exam)
