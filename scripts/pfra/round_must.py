"""A CHECK THAT DECIDES IS RAISED, NEVER ASSERTED. Python drops assert statements under -O or PYTHONOPTIMIZE: one line in
an env block would then switch off the leave-out of exam games, the pin of a part or the promotion rule's own guards
without a test failing. Every check of the round's code goes through `must`. (Fleet copy: scripts/pfra/round_must.py,
the same bytes, beside round_state.py and round_promote.py.)"""
from __future__ import annotations


class Refused(Exception):
    """a check that decides did not hold"""


def must(ok, why: str) -> None:
    if not ok:
        raise Refused(why)
