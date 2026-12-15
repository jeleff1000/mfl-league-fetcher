"""Updates are never time-boxed by the amount of work (Joe 12-15).

History: a flat 120s stop killed bohannon_s_league_ng's full-season rebuild
mid-download (runs 45433062679, 45433763568); the 210s/120s split that replaced
it still failed healthy catch-up rebuilds (l_1st_and_30 from week 10,
every_inch_matters_a2ab, monsters_of_the_midway on 12-15). The only bound left
is the workflow's hang ceiling, which a refresh's own plan never narrows.
"""

import pytest

from multi_league.core import league_refresh as lr


@pytest.fixture
def window(monkeypatch):
    monkeypatch.setattr(lr.time, "time", lambda: 1000.0)
    monkeypatch.setenv("LEAGUE_UPDATE_DEADLINE_EPOCH", str(1000 + lr.UPDATE_HANG_CEILING_SECONDS))


def test_the_ceiling_is_a_hang_guard_not_a_work_budget():
    assert lr.UPDATE_HANG_CEILING_SECONDS >= 20 * 60


@pytest.mark.parametrize("weeks", [[11], [10, 11, 12], list(range(1, 16))])
def test_no_plan_narrows_the_window(window, weeks):
    assert lr.size_update_deadline(weeks, arm_hard_exit=False) == lr.UPDATE_HANG_CEILING_SECONDS
    assert lr.os.environ["LEAGUE_UPDATE_DEADLINE_EPOCH"] == str(1000 + lr.UPDATE_HANG_CEILING_SECONDS)


def test_scoped_update_arms_no_early_hard_exit(window, monkeypatch):
    import threading

    def refuse(*args, **kwargs):
        raise AssertionError("no scoped hard exit may be armed")

    monkeypatch.setattr(threading, "Timer", refuse)
    lr.size_update_deadline([11])


def test_no_deadline_outside_update_workers(monkeypatch):
    monkeypatch.delenv("LEAGUE_UPDATE_DEADLINE_EPOCH", raising=False)
    assert lr.size_update_deadline([11], arm_hard_exit=False) is None
    assert "LEAGUE_UPDATE_DEADLINE_EPOCH" not in lr.os.environ
