"""Read/write splitting with replica-lag awareness, read-your-writes, and replica-down fallback.

The router only needs a tiny interface from each node (``Node``), so the policy is unit-tested
with in-memory fakes and run for real against Postgres through ``dbres.nodes.PgNode``.

Routing rules for a read:

1. ``consistency="strong"`` -> primary.
2. Replica circuit breaker open (recent connection failures) -> primary.
3. ``consistency="session"`` and this session wrote at LSN ``w``: the replica must have replayed
   ``w``. If it has not, poll for up to ``ryw_wait_s``; still behind -> primary.
4. Otherwise, replica lag (primary WAL LSN - replica replay LSN, in bytes) above
   ``max_lag_bytes`` -> primary.
5. Else replica. A connection-level failure on the replica opens the breaker (after
   ``breaker_failures`` in a row) and the read is retried on the primary.
"""

from __future__ import annotations

import threading
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, TypeVar

T = TypeVar("T")
Consistency = Literal["eventual", "session", "strong"]


class NodeDown(Exception):
    """Connection-level failure: the node is unreachable (not a query error)."""


class PrimaryUnavailable(Exception):
    """The primary could not be reached; there is nothing to fall back to."""


class Node(Protocol):
    name: str

    def read(self, fn: Callable[[Any], T]) -> T: ...

    def write(self, fn: Callable[[Any], T]) -> tuple[T, int]:
        """Run ``fn`` in a transaction, commit, and return (result, WAL LSN at or after the commit)."""
        ...

    def wal_lsn(self) -> int:
        """Primary: current WAL write LSN. Replica: last replayed LSN."""
        ...


def parse_lsn(text: str) -> int:
    """'16/B374D848' -> 0x16B374D848 (Postgres pg_lsn text form: two 32-bit hex halves)."""
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def format_lsn(value: int) -> str:
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


@dataclass
class Session:
    """Per end-user session. ``last_write_lsn`` is the read-your-writes token.

    In the HTTP API it travels as a header/cookie so it survives across requests and app instances.
    """

    last_write_lsn: int | None = None


class CircuitBreaker:
    """closed -> (N consecutive failures) -> open -> (cooldown) -> half-open: one trial request."""

    def __init__(self, failures: int, cooldown_s: float, clock: Callable[[], float]):
        self.failures_to_open = failures
        self.cooldown_s = cooldown_s
        self.clock = clock
        self.consecutive_failures = 0
        self.opened_at: float | None = None
        self._trial_in_flight = False
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        if self.clock() - self.opened_at >= self.cooldown_s:
            return "half_open"
        return "open"

    def allow(self) -> bool:
        with self._lock:
            st = self.state
            if st == "closed":
                return True
            if st == "half_open" and not self._trial_in_flight:
                self._trial_in_flight = True
                return True
            return False

    def success(self) -> None:
        with self._lock:
            self.consecutive_failures = 0
            self.opened_at = None
            self._trial_in_flight = False

    def failure(self) -> None:
        with self._lock:
            self.consecutive_failures += 1
            self._trial_in_flight = False
            if self.opened_at is not None or self.consecutive_failures >= self.failures_to_open:
                self.opened_at = self.clock()  # (re)open; a failed half-open trial restarts the cooldown


@dataclass
class RouterConfig:
    max_lag_bytes: int = 8 * 1024 * 1024
    ryw_wait_s: float = 0.05  # how long a read-your-writes read may wait for the replica
    ryw_poll_s: float = 0.005
    lag_cache_s: float = 0.2  # replica/primary LSN probes are cached this long
    breaker_failures: int = 3
    breaker_cooldown_s: float = 5.0


@dataclass
class _Probe:
    value: int = 0
    at: float = float("-inf")


@dataclass
class RouteStats:
    reasons: Counter = field(default_factory=Counter)

    def record(self, reason: str) -> None:
        self.reasons[reason] += 1


class Router:
    def __init__(
        self,
        primary: Node,
        replica: Node | None,
        config: RouterConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.primary = primary
        self.replica = replica
        self.cfg = config or RouterConfig()
        self.clock = clock
        self.sleep = sleep
        self.breaker = CircuitBreaker(self.cfg.breaker_failures, self.cfg.breaker_cooldown_s, clock)
        self.stats = RouteStats()
        self._replica_lsn = _Probe()
        self._primary_lsn = _Probe()
        self._lock = threading.Lock()
        self.last_route: tuple[str, str] | None = None  # (node name, reason), for tests and logs

    # -- writes ------------------------------------------------------------------------------
    def write(self, session: Session | None, fn: Callable[[Any], T]) -> T:
        result, lsn = self.primary.write(fn)
        if session is not None:
            session.last_write_lsn = max(session.last_write_lsn or 0, lsn)
        with self._lock:  # a write we just did is a free lower bound for the primary LSN
            if lsn > self._primary_lsn.value:
                self._primary_lsn = _Probe(lsn, self.clock())
        self._route("primary", "write")
        return result

    # -- reads -------------------------------------------------------------------------------
    def read(self, session: Session | None, fn: Callable[[Any], T], consistency: Consistency = "session") -> T:
        if consistency == "strong" or self.replica is None:
            return self._on_primary(fn, "strong" if self.replica is not None else "no_replica")
        if not self.breaker.allow():
            return self._on_primary(fn, "replica_down")
        try:
            need = session.last_write_lsn if (consistency == "session" and session is not None) else None
            if need is not None:
                replay = self._replica_replay_lsn(max_age=self.cfg.lag_cache_s)
                reason = "replica"
                if replay < need:  # the cached position may just be old: look again before waiting
                    replay = self._replica_replay_lsn(max_age=0)
                if replay < need:
                    deadline = self.clock() + self.cfg.ryw_wait_s
                    while replay < need and self.clock() < deadline:
                        self.sleep(self.cfg.ryw_poll_s)
                        replay = self._replica_replay_lsn(max_age=0)
                    if replay < need:
                        self.breaker.success()
                        return self._on_primary(fn, "ryw_fallback")
                    reason = "ryw_waited"
            else:
                lag = self.lag_bytes()
                if lag > self.cfg.max_lag_bytes:
                    self.breaker.success()
                    return self._on_primary(fn, "lag")
                reason = "replica"
            result = self.replica.read(fn)
        except NodeDown:
            self.breaker.failure()
            return self._on_primary(fn, "replica_error")
        self.breaker.success()
        self._route(self.replica.name, reason)
        return result

    def lag_bytes(self) -> int:
        """Primary WAL position minus replica replay position (both probes cached ``lag_cache_s``)."""
        replay = self._replica_replay_lsn(max_age=self.cfg.lag_cache_s)
        primary = self._primary_wal_lsn(max_age=self.cfg.lag_cache_s)
        return max(0, primary - replay)

    # -- helpers -----------------------------------------------------------------------------
    def _replica_replay_lsn(self, max_age: float) -> int:
        assert self.replica is not None
        now = self.clock()
        if max_age > 0 and now - self._replica_lsn.at <= max_age:
            return self._replica_lsn.value
        value = self.replica.wal_lsn()  # may raise NodeDown
        with self._lock:
            self._replica_lsn = _Probe(value, now)
        return value

    def _primary_wal_lsn(self, max_age: float) -> int:
        now = self.clock()
        if max_age > 0 and now - self._primary_lsn.at <= max_age:
            return self._primary_lsn.value
        try:
            value = self.primary.wal_lsn()
        except NodeDown as e:  # not the replica's fault: must not trip the replica breaker
            raise PrimaryUnavailable(str(e)) from e
        with self._lock:
            self._primary_lsn = _Probe(max(value, self._primary_lsn.value), now)
        return self._primary_lsn.value

    def _on_primary(self, fn: Callable[[Any], T], reason: str) -> T:
        result = self.primary.read(fn)
        self._route(self.primary.name, reason)
        return result

    def _route(self, node: str, reason: str) -> None:
        self.last_route = (node, reason)
        self.stats.record(reason)


class NaiveRouter:
    """The usual first attempt: every read goes to the replica, no lag check, no fallback."""

    def __init__(self, primary: Node, replica: Node):
        self.primary = primary
        self.replica = replica
        self.stats = RouteStats()
        self.last_route: tuple[str, str] | None = None

    def write(self, session: Session | None, fn: Callable[[Any], T]) -> T:
        result, _ = self.primary.write(fn)
        self.last_route = ("primary", "write")
        self.stats.record("write")
        return result

    def read(self, session: Session | None, fn: Callable[[Any], T], consistency: Consistency = "session") -> T:
        result = self.replica.read(fn)
        self.last_route = (self.replica.name, "replica")
        self.stats.record("replica")
        return result
