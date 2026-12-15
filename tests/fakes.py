"""In-memory primary + asynchronously replicated replica, with a controllable clock."""

from __future__ import annotations

from collections.abc import Callable

from dbres.router import NodeDown


class FakeClock:
    def __init__(self) -> None:
        self.t = 1000.0
        self.on_sleep: Callable[[], None] | None = None
        self.sleeps = 0

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s
        self.sleeps += 1
        if self.on_sleep:
            self.on_sleep()


class FakeCluster:
    """The primary appends to a WAL; the replica applies it only when told to (``catch_up``)."""

    def __init__(self) -> None:
        self.wal: list[tuple[int, dict]] = []  # (lsn after this record, changes)
        self.lsn = 1000
        self.replayed = 1000
        self.primary = FakeNode(self, "primary")
        self.replica = FakeNode(self, "replica")

    def catch_up(self, upto: int | None = None) -> None:
        self.replayed = self.lsn if upto is None else upto

    def state(self, upto: int) -> dict:
        out: dict = {}
        for lsn, changes in self.wal:
            if lsn <= upto:
                out.update(changes)
        return out


class FakeNode:
    def __init__(self, cluster: FakeCluster, name: str):
        self.cluster = cluster
        self.name = name
        self.down = False
        self.reads = 0
        self.lsn_probes = 0

    def _check(self) -> None:
        if self.down:
            raise NodeDown(f"{self.name} is down")

    def read(self, fn):
        self._check()
        self.reads += 1
        return fn(self.cluster.state(self.wal_lsn_unprobed()))

    def write(self, fn):
        self._check()
        assert self.name == "primary"
        changes: dict = {}
        result = fn(changes)
        self.cluster.lsn += 100
        self.cluster.wal.append((self.cluster.lsn, changes))
        return result, self.cluster.lsn

    def wal_lsn_unprobed(self) -> int:
        return self.cluster.lsn if self.name == "primary" else self.cluster.replayed

    def wal_lsn(self) -> int:
        self._check()
        self.lsn_probes += 1
        return self.wal_lsn_unprobed()
