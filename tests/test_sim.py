"""The simulated lag/outage scenario from bench/router_sim.py, as assertions."""

from __future__ import annotations

import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location("router_sim", Path(__file__).parent.parent / "bench" / "router_sim.py")
sim = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sim)


def _total(res, key):
    return sum(st[key] for st in res["stats"].values())


def test_naive_split_is_stale_and_fails_but_lag_aware_is_neither():
    naive = sim.simulate("naive-split")
    fixed = sim.simulate("lag-aware")
    assert _total(naive, "ryw_stale") > 1000  # the baseline bug is real in this scenario
    assert _total(naive, "read_errors") > 1000  # every read fails while the replica is down
    assert _total(fixed, "ryw_stale") == 0
    assert _total(fixed, "read_errors") == 0
    assert _total(fixed, "ryw_reads") == _total(sim.simulate("primary-only"), "ryw_reads")  # same workload, all served


def test_lag_aware_keeps_most_reads_on_the_replica_when_healthy():
    st = sim.simulate("lag-aware")["stats"]["normal"]
    assert st["primary_reads"] / st["reads"] < 0.10
    spike = sim.simulate("lag-aware")["stats"]["lag spike (3 s)"]
    assert spike["primary_reads"] / spike["reads"] > 0.9  # the replica is 3 s behind: stop using it
