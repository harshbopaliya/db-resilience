"""Routing policy against in-memory fakes: runs without Docker."""

from __future__ import annotations

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolTimeout

from dbres.nodes import is_connection_error
from dbres.router import NaiveRouter, NodeDown, PrimaryUnavailable, Router, RouterConfig, Session, format_lsn, parse_lsn

from .fakes import FakeClock, FakeCluster


def make(cfg: RouterConfig | None = None):
    cluster = FakeCluster()
    clock = FakeClock()
    router = Router(cluster.primary, cluster.replica, cfg or RouterConfig(), clock=clock, sleep=clock.sleep)
    return cluster, clock, router


def put(key, value):
    def fn(tx):
        tx[key] = value
        return value
    return fn


def get(key):
    return lambda state: state.get(key)


# -- LSN text form --------------------------------------------------------------------------

def test_lsn_roundtrip_and_ordering():
    assert parse_lsn("16/B374D848") == 0x16B374D848
    assert format_lsn(parse_lsn("16/B374D848")) == "16/B374D848"
    assert parse_lsn("0/0") == 0
    # numeric, not string, ordering: "9/..." < "10/..."
    assert parse_lsn("9/FFFFFFFF") < parse_lsn("10/0")
    assert parse_lsn("0/FFFFFFFF") + 1 == parse_lsn("1/0")


# -- basic routing --------------------------------------------------------------------------

def test_writes_go_to_primary_and_set_the_session_token():
    cluster, _, router = make()
    s = Session()
    router.write(s, put("a", 1))
    assert router.last_route == ("primary", "write")
    assert s.last_write_lsn == cluster.lsn


def test_reads_go_to_replica_when_caught_up():
    cluster, _, router = make()
    router.write(None, put("a", 1))
    cluster.catch_up()
    assert router.read(Session(), get("a")) == 1
    assert router.last_route == ("replica", "replica")


def test_strong_reads_always_hit_primary():
    cluster, _, router = make()
    cluster.catch_up()
    router.read(Session(), get("a"), consistency="strong")
    assert router.last_route == ("primary", "strong")
    assert cluster.replica.reads == 0


# -- read-your-writes -----------------------------------------------------------------------

def test_naive_split_returns_stale_data_after_own_write():
    """The baseline bug: write, then read your own write from a lagging replica."""
    cluster = FakeCluster()
    naive = NaiveRouter(cluster.primary, cluster.replica)
    s = Session()
    naive.write(s, put("cart", "3 items"))
    assert naive.read(s, get("cart")) is None  # stale: the user's own write is missing


def test_read_your_writes_falls_back_to_primary_when_replica_lags():
    cluster, clock, router = make(RouterConfig(ryw_wait_s=0.05, ryw_poll_s=0.01))
    s = Session()
    router.write(s, put("cart", "3 items"))
    t0 = clock()
    assert router.read(s, get("cart")) == "3 items"
    assert router.last_route == ("primary", "ryw_fallback")
    # bounded wait: it polled for ryw_wait_s and gave up, never longer
    assert clock() - t0 == pytest.approx(0.05, abs=0.011)
    assert cluster.replica.reads == 0


def test_read_your_writes_waits_briefly_for_the_replica_to_catch_up():
    cluster, clock, router = make(RouterConfig(ryw_wait_s=0.05, ryw_poll_s=0.01))
    s = Session()
    router.write(s, put("cart", "3 items"))
    clock.on_sleep = lambda: cluster.catch_up() if clock.sleeps >= 2 else None
    assert router.read(s, get("cart")) == "3 items"
    assert router.last_route == ("replica", "ryw_waited")
    assert cluster.primary.reads == 0


def test_other_sessions_are_not_penalised_by_someone_elses_write():
    """Session A wrote; session B never did, so B may read the (slightly stale) replica."""
    cluster, _, router = make()
    router.write(Session(), put("price", 10))
    cluster.catch_up()
    a = Session()
    router.write(a, put("price", 12))  # replica not caught up with this one
    b = Session()
    assert router.read(b, get("price")) == 10  # eventual consistency for B, cheap
    assert router.last_route == ("replica", "replica")
    assert router.read(a, get("price")) == 12  # A sees its own write
    assert router.last_route == ("primary", "ryw_fallback")


def test_token_older_than_replica_position_reads_replica_without_waiting():
    cluster, clock, router = make()
    s = Session()
    router.write(s, put("x", 1))
    router.write(None, put("y", 2))
    cluster.catch_up()
    sleeps = clock.sleeps
    assert router.read(s, get("x")) == 1
    assert router.last_route == ("replica", "replica")
    assert clock.sleeps == sleeps


# -- lag threshold --------------------------------------------------------------------------

def test_lag_above_threshold_routes_reads_to_primary():
    cluster, clock, router = make(RouterConfig(max_lag_bytes=250, lag_cache_s=0.0))
    for i in range(2):
        router.write(None, put(i, i))
    assert router.lag_bytes() == 200
    router.read(Session(), get(0))
    assert router.last_route == ("replica", "replica")
    router.write(None, put(3, 3))  # 300 bytes behind now
    clock.t += 1
    router.read(Session(), get(0))
    assert router.last_route == ("primary", "lag")
    cluster.catch_up()
    clock.t += 1
    router.read(Session(), get(0))
    assert router.last_route == ("replica", "replica")


def test_lsn_probes_are_cached():
    cluster, clock, router = make(RouterConfig(lag_cache_s=0.2))
    cluster.catch_up()
    for _ in range(50):
        router.read(Session(), get("a"))
    assert cluster.replica.lsn_probes == 1
    clock.t += 0.3
    router.read(Session(), get("a"))
    assert cluster.replica.lsn_probes == 2


# -- replica down ---------------------------------------------------------------------------

def test_replica_down_falls_back_to_primary_and_opens_breaker():
    cluster, clock, router = make(RouterConfig(breaker_failures=3, breaker_cooldown_s=5.0))
    router.write(None, put("a", 1))
    cluster.catch_up()
    cluster.replica.down = True
    for _ in range(3):
        assert router.read(Session(), get("a")) == 1
        assert router.last_route == ("primary", "replica_error")
    assert router.breaker.state == "open"
    probes = cluster.replica.lsn_probes
    for _ in range(10):  # breaker open: the replica is not even tried (no timeout per request)
        assert router.read(Session(), get("a")) == 1
        assert router.last_route == ("primary", "replica_down")
    assert cluster.replica.lsn_probes == probes

    # after the cooldown one trial request goes to the replica; it is back, so the breaker closes
    cluster.replica.down = False
    clock.t += 5.0
    assert router.breaker.state == "half_open"
    assert router.read(Session(), get("a")) == 1
    assert router.last_route == ("replica", "replica")
    assert router.breaker.state == "closed"


def test_failed_half_open_trial_reopens_breaker():
    cluster, clock, router = make(RouterConfig(breaker_failures=1, breaker_cooldown_s=5.0))
    cluster.replica.down = True
    router.read(Session(), get("a"))
    assert router.breaker.state == "open"
    clock.t += 5.0
    router.read(Session(), get("a"))  # trial fails
    assert router.last_route == ("primary", "replica_error")
    assert router.breaker.state == "open"
    clock.t += 4.9
    assert router.breaker.state == "open"


def test_half_open_admits_a_single_trial():
    _, clock, router = make(RouterConfig(breaker_failures=1, breaker_cooldown_s=1.0))
    router.breaker.failure()
    clock.t += 1.0
    assert router.breaker.allow() is True
    assert router.breaker.allow() is False  # a second concurrent request does not pile onto the replica


def test_naive_split_fails_when_replica_is_down():
    cluster = FakeCluster()
    naive = NaiveRouter(cluster.primary, cluster.replica)
    cluster.replica.down = True
    with pytest.raises(NodeDown):
        naive.read(Session(), get("a"))


def test_primary_probe_failure_does_not_blame_the_replica():
    cluster, _, router = make(RouterConfig(breaker_failures=1))
    cluster.catch_up()
    cluster.primary.down = True
    with pytest.raises(PrimaryUnavailable):
        router.read(Session(), get("a"))
    assert router.breaker.state == "closed"


def test_no_replica_configured_uses_primary():
    cluster = FakeCluster()
    router = Router(cluster.primary, None)
    router.read(Session(), get("a"))
    assert router.last_route == ("primary", "no_replica")


# -- what counts as "node down" ---------------------------------------------------------------

def test_query_errors_are_not_connection_errors():
    """statement_timeout / lock_timeout raise OperationalError subclasses too; they must not trip the breaker."""
    assert not is_connection_error(errors.QueryCanceled("canceling statement due to statement timeout"))
    assert not is_connection_error(errors.LockNotAvailable("could not obtain lock"))
    assert not is_connection_error(errors.UniqueViolation("dup"))
    assert is_connection_error(psycopg.OperationalError("connection refused"))  # no SQLSTATE
    assert is_connection_error(errors.AdminShutdown("terminating connection"))  # 57P01
    assert is_connection_error(errors.ConnectionFailure("08006"))
    assert is_connection_error(PoolTimeout("couldn't get a connection"))
