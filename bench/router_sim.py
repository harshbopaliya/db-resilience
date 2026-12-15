"""Read/write routing under replica lag and a replica outage, simulated (no Postgres needed).

The real ``Router`` / ``NaiveRouter`` code runs against simulated nodes on a simulated clock:

- the primary commits writes and advances its WAL LSN;
- the replica replays each WAL record ``lag(t)`` seconds after it was committed: normally
  5-40 ms, but 3 s during a lag spike (t in [60, 90) s: a long report holding replay back), and it
  is unreachable for t in [120, 150) s;
- 200 requests/s for 180 s: 20% are "write, then read your own data 10 ms later", 80% are reads by
  users who did not just write.

It counts, per phase: stale read-your-writes reads, failed reads, and the share of reads served by
the primary. Writes bench/results_router_sim.txt.

    python bench/router_sim.py
"""

from __future__ import annotations

import bisect
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

from dbres.router import NaiveRouter, NodeDown, Router, RouterConfig, Session

DURATION = 180.0
RATE = 200.0
SPIKE = (60.0, 90.0)
OUTAGE = (120.0, 150.0)


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class SimCluster:
    def __init__(self, clock: Clock, rng: random.Random):
        self.clock = clock
        self.rng = rng
        self.lsn = 0
        self.visible_at: list[float] = []  # replica-visible time of record i (monotone)
        self.lsns: list[int] = []
        self.committed_at: list[float] = []
        self.data: dict[int, int] = {}  # key -> lsn of its latest write
        self.primary = SimNode(self, "primary")
        self.replica = SimNode(self, "replica")

    def lag(self, t: float) -> float:
        return 3.0 if SPIKE[0] <= t < SPIKE[1] else self.rng.uniform(0.005, 0.040)

    def commit(self, key: int) -> int:
        t = self.clock()
        self.lsn += 1
        # replay is in order: a record can't become visible before the one in front of it
        vis = max(t + self.lag(t), self.visible_at[-1] if self.visible_at else 0.0)
        self.visible_at.append(vis)
        self.lsns.append(self.lsn)
        self.committed_at.append(t)
        self.data[key] = self.lsn
        return self.lsn

    def staleness(self, upto: int) -> float:
        """How old is a snapshot at ``upto``: time since the oldest commit it is missing (lsn == index + 1)."""
        return self.clock() - self.committed_at[upto] if upto < self.lsn else 0.0

    def replayed(self) -> int:
        i = bisect.bisect_right(self.visible_at, self.clock())
        return self.lsns[i - 1] if i else 0


class SimNode:
    def __init__(self, cluster: SimCluster, name: str):
        self.c = cluster
        self.name = name

    def _up(self):
        if self.name == "replica" and OUTAGE[0] <= self.c.clock() < OUTAGE[1]:
            raise NodeDown("replica unreachable")

    def read(self, fn):
        self._up()
        upto = self.c.lsn if self.name == "primary" else self.c.replayed()
        return fn(upto)

    def write(self, fn):
        self._up()
        return fn(None), self.c.lsn

    def wal_lsn(self):
        self._up()
        return self.c.lsn if self.name == "primary" else self.c.replayed()


def phase(t: float) -> str:
    if SPIKE[0] <= t < SPIKE[1]:
        return "lag spike (3 s)"
    if OUTAGE[0] <= t < OUTAGE[1]:
        return "replica down"
    return "normal"


def simulate(kind: str, seed: int = 7) -> dict:
    rng = random.Random(seed)
    clock = Clock()
    cluster = SimCluster(clock, random.Random(seed + 1))
    if kind == "primary-only":
        router = Router(cluster.primary, None)
    elif kind == "naive-split":
        router = NaiveRouter(cluster.primary, cluster.replica)
    else:
        router = Router(cluster.primary, cluster.replica, RouterConfig(ryw_wait_s=0.05, ryw_poll_s=0.005,
                                                                         lag_cache_s=0.2, breaker_cooldown_s=5.0,
                                                                         # sim LSNs count records, not bytes: 50 ~ 1.2 s of writes
                                                                         max_lag_bytes=50),
                        clock=clock, sleep=clock.sleep)
    stats: dict[str, Counter] = defaultdict(Counter)
    wait_s = 0.0
    t = 0.0
    while True:
        t += rng.expovariate(RATE)
        if t >= DURATION:
            break
        # requests are concurrent in reality: one request's RYW wait must not delay the next arrival
        clock.t = t
        ph = phase(clock.t)
        st = stats[ph]
        key = rng.randrange(1_000_000)
        if rng.random() < 0.2:
            s = Session()
            mine = router.write(s, lambda _u, key=key: cluster.commit(key))
            clock.t += 0.010
            before = clock.t
            try:
                seen = router.read(s, lambda upto, key=key: cluster.data.get(key, 0) if cluster.data.get(key, 0) <= upto else 0)
                st["ryw_reads"] += 1
                st["ryw_stale"] += seen < mine
            except NodeDown:
                st["read_errors"] += 1
            wait_s += clock.t - before
        else:
            try:
                upto = router.read(Session(), lambda upto: upto, consistency="session")
                st["stale_over_1s"] += cluster.staleness(upto) > 1.0
            except NodeDown:
                st["read_errors"] += 1
        st["reads"] += 1
        if router.last_route and router.last_route[0] == "primary" and router.last_route[1] != "write":
            st["primary_reads"] += 1
    return {"stats": stats, "wait_s": wait_s, "routes": dict(router.stats.reasons) if hasattr(router, "stats") else {}}


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    lines = [f"simulated: {RATE:.0f} req/s for {DURATION:.0f} s; 20% write-then-read-own-data, 80% plain reads;",
             f"replica lag 5-40 ms normally, 3 s during t={SPIKE}, replica unreachable during t={OUTAGE}.",
             "Runs the real Router/NaiveRouter code on a simulated clock; no Postgres involved.", ""]
    hdr = f"{'router':13s} {'phase':16s} {'reads':>6s} {'stale own-write reads':>21s} {'failed reads':>12s} {'reads on primary':>17s} {'plain reads >1 s stale':>23s}"
    lines.append(hdr)
    for kind in ("primary-only", "naive-split", "lag-aware"):
        res = simulate(kind)
        for ph in ("normal", "lag spike (3 s)", "replica down"):
            st = res["stats"][ph]
            stale = f"{st['ryw_stale']}/{st['ryw_reads']}"
            share = st["primary_reads"] / st["reads"] if st["reads"] else 0
            lines.append(f"{kind:13s} {ph:16s} {st['reads']:6d} {stale:>21s} {st['read_errors']:12d} {share:17.1%} {st['stale_over_1s']:23d}")
        if kind == "lag-aware":
            n = sum(s["ryw_reads"] for s in res["stats"].values())
            lines.append(f"{'':13s} router decisions: {res['routes']}")
            lines.append(f"{'':13s} time spent waiting for the replica on read-your-writes reads: "
                         f"{res['wait_s']:.1f} s total over {n} such reads ({res['wait_s'] / max(n, 1) * 1000:.1f} ms mean)")
    text = "\n".join(lines) + "\n"
    print(text)
    (Path(__file__).resolve().parent / "results_router_sim.txt").write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
