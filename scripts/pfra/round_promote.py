"""THE PROMOTION RULE of a learning round: which candidate, if any, takes a reader's place.

Fixed code, public and small. The `state` job of the round workflow runs it on the score lines alone: that job holds no key,
runs no package's code and never sees a box. (Fleet copy: scripts/pfra/round_promote.py, the same bytes; the name is its own so that no other module of a folder on the path can stand in for it.)

THE RULE (the orchestrator's rulings of 2026-12-30, from Joe's rules):
  the boxes     Joe's boxes that are clean for BOTH the candidate and the reader it would replace (neither was taught on
                a page of the box's game), counted box by box on the same boxes: right both / right only the candidate
                (a win) / right only the reader (a loss) / right neither. Two percentages side by side are never compared.
  the half      THE EXAM IS SPLIT ONCE, BY GAME, INTO A GATE HALF AND A REPORT HALF. Only lines of the gate half are read
                here. The report half is scored every round and decides nothing, so the score that is quoted is never
                the one a reader was chosen by. `decide` does not look at a line of another half.
  the bar       a one-sided sign test on wins against losses: p = P(at least so many wins of wins + losses fair coins).
                A candidate passes at p <= 0.05 / k, k = the variants of the round (the best of six rises by chance).
  the floor     under 20 boxes clean for both in the gate half there is no decision: the reader stays.
  several pass  the one with the most wins over losses; equal there, the better share on the label games the round held
                back from its own training (measured in the round, not on the exam); equal there too, the reader stays:
                nothing measured tells them apart and nothing else may.
  a new line    a line of readers with no reader yet (the first honest reader) takes its head without a bar: the
                candidate right on the most gate boxes (at least the floor), ties as above.
A round that found no better reader is a round like any other: the reader stays and the attempt is the record.

    decide(lines, variants, validation=None)  ->  {"decision", "candidate", "why", "table"}
    python round_promote.py SCORE_LINES.json VARIANTS.json [VALIDATION.json]      prints the decision as JSON
A score line (the exam's own package writes them; only these fields are read):
    {"candidate": name, "half": "gate", "against": reader or null, "boxes": n,
     "right_both": a, "right_only_candidate": b, "right_only_reader": c, "right_neither": d}     against a reader
    {"candidate": name, "half": "gate", "against": null, "boxes": n, "right": r}                   a line with no reader yet
"""
from __future__ import annotations

import json
import sys
from math import comb

LEVEL = 0.05
FLOOR = 20
GATE = "gate"


def sign_test(wins: int, losses: int) -> float:
    """P(at least `wins` heads in wins + losses fair throws). No box differs: 1.0 (nothing was shown)."""
    n = wins + losses
    if n == 0:
        return 1.0
    return sum(comb(n, i) for i in range(wins, n + 1)) / 2 ** n


def _best(rows: list[dict], key: str, validation: dict) -> tuple[dict | None, str]:
    """the one row that leads on `key`; among equals the better share on the held-back label games; else none"""
    top = max(r[key] for r in rows)
    lead = [r for r in rows if r[key] == top]
    if len(lead) == 1:
        return lead[0], ""
    val = {r["candidate"]: validation.get(r["candidate"]) for r in lead}
    if any(v is None for v in val.values()):
        return None, "equal on the gate boxes and no share on the held-back label games to tell them apart"
    best = max(val.values())
    lead = [r for r in lead if val[r["candidate"]] == best]
    if len(lead) == 1:
        return lead[0], " (equal on the gate boxes; chosen by the held-back label games)"
    return None, "equal on the gate boxes and on the held-back label games: nothing measured tells them apart"


def decide(lines: list[dict], variants: list[str], validation: dict | None = None, level: float = LEVEL, floor: int = FLOOR) -> dict:
    validation = validation or {}
    assert variants and len(set(variants)) == len(variants), "the round's variants, each once"
    gate = [l for l in lines if l.get("half") == GATE]
    by = {}
    for l in gate:
        assert l["candidate"] in variants, f"a score line for {l['candidate']}, which is no variant of this round"
        assert l["candidate"] not in by, f"two gate lines for {l['candidate']}"
        by[l["candidate"]] = l
    missing = [v for v in variants if v not in by]
    assert not missing, f"no gate line for {missing}: a round whose variant was not scored decides nothing"
    readers = {l.get("against") for l in gate}
    assert len(readers) == 1, f"the candidates of one round stand against one reader, not {sorted(map(str, readers))}"
    against = readers.pop()
    bar = level / len(variants)
    table = []
    if against is None:                                    # a new line: its head, without a bar
        for v in variants:
            l = by[v]
            table.append(dict(candidate=v, boxes=l["boxes"], right=l["right"], enough=l["boxes"] >= floor, validation=validation.get(v)))
        can = [r for r in table if r["enough"]]
        if not can:
            return dict(decision="no head", candidate=None, against=None, bar=None, table=table,
                        why=f"no candidate has {floor} gate boxes clean for it")
        best, how = _best(can, "right", validation)
        if best is None:
            return dict(decision="no head", candidate=None, against=None, bar=None, table=table, why=how)
        return dict(decision="head", candidate=best["candidate"], against=None, bar=None, table=table,
                    why=f"the first reader of its line, no bar: right on {best['right']} of {best['boxes']} gate boxes{how}")
    for v in variants:
        l = by[v]
        wins, losses = l["right_only_candidate"], l["right_only_reader"]
        assert l["right_both"] + wins + losses + l["right_neither"] == l["boxes"], f"{v}: the four counts are not the boxes"
        p = sign_test(wins, losses)
        table.append(dict(candidate=v, boxes=l["boxes"], wins=wins, losses=losses, net=wins - losses, p=p,
                          enough=l["boxes"] >= floor, passes=l["boxes"] >= floor and p <= bar, validation=validation.get(v)))
    can = [r for r in table if r["passes"]]
    if not can:
        few = all(not r["enough"] for r in table)
        return dict(decision="stays", candidate=None, against=against, bar=bar, table=table,
                    why=(f"under {floor} gate boxes clean for both: no decision" if few else
                         f"no candidate's wins over its losses pass the bar of {level} / {len(variants)} variants"))
    best, how = _best(can, "net", validation)
    if best is None:
        return dict(decision="stays", candidate=None, against=against, bar=bar, table=table, why=how)
    return dict(decision="promoted", candidate=best["candidate"], against=against, bar=bar, table=table,
                why=f"{best['wins']} wins against {best['losses']} losses on {best['boxes']} gate boxes clean for both, "
                    f"p = {best['p']:.4g} under the bar {bar:.4g}{how}")


if __name__ == "__main__":
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    args = [json.load(open(f, encoding="utf-8")) for f in sys.argv[1:4]]
    print(json.dumps(decide(*args), indent=1))
