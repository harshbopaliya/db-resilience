"""Against the real docker compose stack (primary + streaming replica + pgbouncer).

Skipped cleanly when the stack is not reachable: ``docker compose up -d`` first.
"""

from __future__ import annotations

import time
import uuid

import psycopg
import pytest
from psycopg import errors

from dbres import schema
from dbres.nodes import PgNode
from dbres.router import NaiveRouter, Router, RouterConfig, Session


def _reachable() -> str | None:
    for dsn in (schema.PRIMARY_ADMIN_DSN, schema.REPLICA_ADMIN_DSN, schema.BOUNCER_PRIMARY_DSN):
        try:
            psycopg.connect(dsn, connect_timeout=2).close()
        except Exception as e:
            return f"compose stack not reachable ({dsn.split('@')[-1]}): {type(e).__name__}"
    return None


_why = _reachable()
pytestmark = [pytest.mark.integration, pytest.mark.skipif(_why is not None, reason=_why or "")]


@pytest.fixture(scope="module")
def admin():
    p = schema.connect_admin(schema.PRIMARY_ADMIN_DSN)
    r = schema.connect_admin(schema.REPLICA_ADMIN_DSN)
    p.execute("CREATE TABLE IF NOT EXISTS itest_kv (k text PRIMARY KEY, v text)")
    p.execute("GRANT ALL ON itest_kv TO app")
    schema.wait_replica_caught_up(p, r)
    yield p, r
    r.execute("SELECT pg_wal_replay_resume()")
    p.close()
    r.close()


@pytest.fixture
def paused_replica(admin):
    _, r = admin
    r.execute("SELECT pg_wal_replay_pause()")
    try:
        yield
    finally:
        r.execute("SELECT pg_wal_replay_resume()")


@pytest.fixture(scope="module")
def nodes(admin):
    primary = PgNode("primary", schema.BOUNCER_PRIMARY_DSN, role="primary", max_size=4)
    replica = PgNode("replica", schema.BOUNCER_REPLICA_DSN, role="replica", max_size=4)
    yield primary, replica
    primary.close()
    replica.close()


def put(k, v):
    return lambda c: c.execute("INSERT INTO itest_kv VALUES (%s, %s) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v", (k, v))


def get(k):
    def fn(c):
        row = c.execute("SELECT v FROM itest_kv WHERE k = %s", (k,)).fetchone()
        return row[0] if row else None
    return fn


def test_streaming_replication_works(admin, nodes):
    p, r = admin
    k = uuid.uuid4().hex
    p.execute("INSERT INTO itest_kv VALUES (%s, 'hello')", (k,))
    schema.wait_replica_caught_up(p, r, timeout=10)
    assert r.execute("SELECT v FROM itest_kv WHERE k = %s", (k,)).fetchone()[0] == "hello"
    assert r.execute("SELECT pg_is_in_recovery()").fetchone()[0] is True


def test_read_your_writes_with_a_lagging_replica(nodes, paused_replica):
    primary, replica = nodes
    router = Router(primary, replica, RouterConfig(ryw_wait_s=0.1))
    naive = NaiveRouter(primary, replica)
    k = uuid.uuid4().hex
    s = Session()
    router.write(s, put(k, "mine"))
    assert s.last_write_lsn and s.last_write_lsn > 0

    assert naive.read(s, get(k)) is None  # the bug: own write invisible on the replica
    t0 = time.perf_counter()
    assert router.read(s, get(k)) == "mine"
    assert router.last_route == ("primary", "ryw_fallback")
    assert time.perf_counter() - t0 < 1.0  # bounded wait, then primary
    # a different user (no token) still gets the replica
    assert router.read(Session(), get(k), consistency="session") is None
    assert router.last_route[0] == "replica"


def test_read_your_writes_waits_for_replay(admin, nodes):
    primary, replica = nodes
    router = Router(primary, replica, RouterConfig(ryw_wait_s=2.0, ryw_poll_s=0.005))
    k = uuid.uuid4().hex
    s = Session()
    router.write(s, put(k, "v1"))
    assert router.read(s, get(k)) == "v1"
    assert router.last_route[0] == "replica"  # streaming replication normally replays within ms


def test_lag_threshold_sends_reads_to_primary(nodes, paused_replica):
    primary, replica = nodes
    router = Router(primary, replica, RouterConfig(max_lag_bytes=64 * 1024, lag_cache_s=0))
    for _ in range(3):
        router.write(None, lambda c: c.execute("INSERT INTO itest_kv SELECT md5(random()::text) || g, repeat('x', 200) "
                                              "FROM generate_series(1, 300) g"))
    assert router.lag_bytes() > 64 * 1024
    router.read(Session(), get("nope"), consistency="eventual")
    assert router.last_route == ("primary", "lag")


def test_replica_down_falls_back_to_primary(nodes):
    primary, _ = nodes
    dead = PgNode("replica", "postgresql://app:apppass@127.0.0.1:55499/shop?connect_timeout=1", role="replica",
                  min_size=0, max_size=2, timeout=1.0)
    try:
        router = Router(primary, dead, RouterConfig(breaker_failures=2, breaker_cooldown_s=60))
        k = uuid.uuid4().hex
        router.write(None, put(k, "x"))
        for _ in range(2):
            assert router.read(Session(), get(k)) == "x"
            assert router.last_route == ("primary", "replica_error")
        t0 = time.perf_counter()
        assert router.read(Session(), get(k)) == "x"
        assert router.last_route == ("primary", "replica_down")
        assert time.perf_counter() - t0 < 0.5  # breaker open: no connect timeout per request
        with pytest.raises(Exception):  # noqa: B017 - the naive split just fails
            NaiveRouter(primary, dead).read(Session(), get(k))
    finally:
        dead.close()


# -- pgbouncer transaction pooling pitfalls ------------------------------------------------------

def test_session_set_leaks_across_clients_in_transaction_pooling():
    """shop_one has a single server connection, so two clients share one backend."""
    a = psycopg.connect(schema.BOUNCER_ONE_DSN, autocommit=True)
    b = psycopg.connect(schema.BOUNCER_ONE_DSN, autocommit=True)
    try:
        a.execute("SET statement_timeout = '1234ms'")
        assert b.execute("SHOW statement_timeout").fetchone()[0] == "1234ms"  # leaked into B's "session"
        a.execute("RESET statement_timeout")
        with a.transaction():
            a.execute("SET LOCAL statement_timeout = '4321ms'")  # the safe form: dies with the transaction
        assert b.execute("SHOW statement_timeout").fetchone()[0] != "4321ms"
    finally:
        a.execute("RESET ALL")
        a.close()
        b.close()


def test_session_advisory_lock_is_not_exclusive_through_pgbouncer():
    a = psycopg.connect(schema.BOUNCER_ONE_DSN, autocommit=True)
    b = psycopg.connect(schema.BOUNCER_ONE_DSN, autocommit=True)
    try:
        assert a.execute("SELECT pg_try_advisory_lock(4242)").fetchone()[0] is True
        # B is a different client, yet "gets" the lock: it is running on the same backend session
        assert b.execute("SELECT pg_try_advisory_lock(4242)").fetchone()[0] is True
    finally:
        a.execute("SELECT pg_advisory_unlock_all()")
        a.close()
        b.close()
    # direct connections behave correctly, as do transaction-scoped locks through pgbouncer
    d1 = psycopg.connect(schema.PRIMARY_DSN, autocommit=True)
    d2 = psycopg.connect(schema.PRIMARY_DSN, autocommit=True)
    x1 = psycopg.connect(schema.BOUNCER_PRIMARY_DSN, autocommit=True)
    x2 = psycopg.connect(schema.BOUNCER_PRIMARY_DSN, autocommit=True)
    try:
        assert d1.execute("SELECT pg_try_advisory_lock(4243)").fetchone()[0] is True
        assert d2.execute("SELECT pg_try_advisory_lock(4243)").fetchone()[0] is False
        with x1.transaction():
            assert x1.execute("SELECT pg_try_advisory_xact_lock(4244)").fetchone()[0] is True
            with x2.transaction():
                assert x2.execute("SELECT pg_try_advisory_xact_lock(4244)").fetchone()[0] is False
    finally:
        for c in (d1, d2, x1, x2):
            c.close()


def test_prepared_statements_work_through_pgbouncer():
    """psycopg prepares server-side after 5 runs; pgbouncer >= 1.21 with max_prepared_statements maps them per server conn."""
    conns = [psycopg.connect(schema.BOUNCER_PRIMARY_DSN, autocommit=True, prepare_threshold=0) for _ in range(6)]
    try:
        for i in range(60):
            assert conns[i % 6].execute("SELECT %s::int + 1", (i,)).fetchone()[0] == i + 1
    finally:
        for c in conns:
            c.close()


# -- connection limits and timeouts ------------------------------------------------------------

def test_connection_per_client_exhausts_max_connections_but_pgbouncer_does_not():
    direct, err = [], None
    try:
        for _ in range(80):
            direct.append(psycopg.connect(schema.PRIMARY_DSN, connect_timeout=5))
    except psycopg.OperationalError as e:
        err = e
    finally:
        for c in direct:
            c.close()
    # non-superusers hit "remaining connection slots are reserved..." (superuser_reserved_connections) first
    assert err is not None and ("too many clients" in str(err) or "remaining connection slots" in str(err))
    assert len(direct) < 50

    pooled = [psycopg.connect(schema.BOUNCER_PRIMARY_DSN, autocommit=True) for _ in range(150)]
    try:
        for c in pooled[:: 10]:
            assert c.execute("SELECT 1").fetchone()[0] == 1
    finally:
        for c in pooled:
            c.close()


def test_lock_timeout_fails_fast_and_idle_in_transaction_is_killed(admin):
    p, _ = admin
    k = uuid.uuid4().hex
    p.execute("INSERT INTO itest_kv VALUES (%s, 'v')", (k,))
    holder = psycopg.connect(schema.PRIMARY_DSN)
    waiter = psycopg.connect(schema.PRIMARY_DSN, autocommit=True)
    try:
        holder.execute("SET idle_in_transaction_session_timeout = '700ms'")
        holder.execute("UPDATE itest_kv SET v = 'held' WHERE k = %s", (k,))  # now idle in transaction
        waiter.execute("SET lock_timeout = '200ms'")
        t0 = time.perf_counter()
        with pytest.raises(errors.LockNotAvailable):
            waiter.execute("UPDATE itest_kv SET v = 'w' WHERE k = %s", (k,))
        assert time.perf_counter() - t0 < 0.7
        time.sleep(1.2)  # the holder is killed by the server, releasing the lock
        with pytest.raises(errors.IdleInTransactionSessionTimeout):
            holder.execute("SELECT 1")
        waiter.execute("UPDATE itest_kv SET v = 'w' WHERE k = %s", (k,))
    finally:
        holder.close()
        waiter.close()
