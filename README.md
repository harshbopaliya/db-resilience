# Database Resilience: Replicas, Pooling, Slow Queries

## Overview

"Production is slow at 2am." This is a small shop backend on Postgres with the usual 2am problems
planted in it, the tools to diagnose them, and the fixes.

## Features

- **Indexes and query rewrites** for a missing index, an expression the index can't serve, and N+1
  queries.
- **pgbouncer in transaction pooling mode**, with its pitfalls tested.
- **Read/write splitting to a streaming replica**, with:
  - replica-lag awareness
  - read-your-writes via WAL LSN tokens
  - replica-down fallback behind a circuit breaker
- **Server-side guard rails:** `statement_timeout`, `lock_timeout`,
  `idle_in_transaction_session_timeout`.

```python
from dbres.app import FixedApp
from dbres.router import Session

shop = FixedApp()                          # pgbouncer -> primary, pgbouncer -> replica
s = Session()                              # carries the read-your-writes token (WAL LSN)
order_id = shop.place_order(s, customer_id=42, items=[(3, 1), (17, 2)])   # primary; s.last_write_lsn set
shop.customer_orders(s, 42)                # replica if it has replayed s.last_write_lsn, else waits ≤50 ms, else primary
shop.revenue_report()                      # replica, with its own SET LOCAL statement_timeout
```

> **Status of the measurements, up front.** Docker Desktop on the build machine ran only for a few
> minutes at a time: it was quit repeatedly while other work was going on. During one window the
> full compose stack came up (Postgres 16 primary + streaming replica + **PgBouncer 1.26.1**) and
> **all 10 integration tests passed against it**. Docker then went away during the 1M-order seed.
> As a result, **the Postgres load test (`bench/run_2am.py`) has not been run, and this README
> contains no Postgres throughput or latency numbers.** The only numbers below come from the
> routing simulation, which runs the real router code on a simulated clock, and are labelled as
> such. See [Limits](#limits).

## Tech stack

- Python 3.11+
- PostgreSQL 16 (`postgres:16` in `docker-compose.yml`) with a streaming replica
- PgBouncer (`edoburu/pgbouncer` image; the pitfalls below were verified on 1.26.1)
- psycopg 3 (`psycopg[binary]`) and `psycopg-pool`
- FastAPI and uvicorn (`api` extra)
- pytest and ruff (`dev` extra), Docker Compose, GitHub Actions

## Project structure

```
src/dbres/
  app.py        NaiveApp (the "before") and FixedApp (the "after") shop logic
  api.py        FastAPI app; carries the X-Last-Write-LSN token
  router.py     read/write routing, LSN read-your-writes, lag check, circuit breaker
  nodes.py      Postgres node wrapper; SQLSTATE-based connection-error classification
  schema.py     schema, deterministic seed, FIX_INDEXES, FIX_ROLE_SETTINGS
  diagnose.py   pg_stat_statements, EXPLAIN and lock-wait reports
bench/
  router_sim.py           routing simulation on a simulated clock
  results_router_sim.txt  output of the routing simulation
  run_2am.py              Postgres before/after load test (not yet run)
infra/
  pgbouncer/pgbouncer.ini transaction pooling configuration
  primary-init.sh         primary init script for the compose stack
docker-compose.yml        primary, streaming replica, PgBouncer
tests/                    router, API and simulation tests (no Docker); test_integration.py (compose stack)
.github/workflows/ci.yml  ruff, then docker compose up and pytest
```

## The 2am scenario

```mermaid
flowchart LR
    subgraph before ["before (NaiveApp)"]
      W1[64 request threads] -- "new connection per request" --> P1[(primary<br/>max_connections=50)]
      R1[2 report threads] -- "heavy 90-day report" --> P1
      B1[batch job] -- "locks hot rows, idle in tx 4 s" --> P1
    end
    subgraph after ["after (FixedApp)"]
      W2[64 request threads] --> CP[client pool] --> PGB[pgbouncer<br/>transaction mode<br/>20 server conns per db]
      PGB -- writes, RYW fallback --> P2[(primary)]
      PGB -- reads, reports --> RP[(streaming replica)]
      P2 -. WAL .-> RP
      B2[batch job] -- "killed after 2 s idle in tx" --> P2
    end
```

### Data

Seeded by `schema.create_and_seed` with `generate_series`, so it is deterministic:

- 200k customers
- 2k products
- 1M orders, spread over a year
- ~2.5M order items

Products 1 to 20 are best sellers, and every order touches two of them.

### Planted problems

| # | Problem | Where | Symptom you'd see |
|---|---|---|---|
| 1 | **Missing index** on `orders(customer_id)` | "my orders" page | Parallel seq scan over 1M rows per page view; `pg_stat_statements` top query by total time |
| 2 | **Index can't be used**: `WHERE lower(email) = lower($1)` with only a plain `email` index | login | Seq scan on `customers` |
| 3 | **N+1**: 1 query for orders, then 1 per order for its items | "my orders" | Many `calls`, each cheap: round trips dominate |
| 4 | **Connection per request**, straight to a primary with `max_connections=50` | everything | `FATAL: remaining connection slots are reserved…` / `too many clients` under load |
| 5 | **Idle-in-transaction batch job** locks 5 hot product rows, then waits 4 s on "an HTTP call" | checkout | Writers queue behind it in `pg_stat_activity` (`wait_event_type=Lock`, `pg_blocking_pids`), holding connections and making #4 worse |
| 6 | **Rows locked in arbitrary order** (two hot products per order) | checkout | `deadlock detected` |
| 7 | **Expensive report on the primary** (90-day revenue by category/week with `count(DISTINCT)`) | dashboard | CPU and I/O taken from OLTP traffic |

### Fixes

| # | Fix | Code |
|---|---|---|
| 1 | `CREATE INDEX orders_customer_created ON orders (customer_id, created_at DESC)`: serves the filter *and* the `ORDER BY … LIMIT 10` | `schema.FIX_INDEXES` |
| 2 | Expression index `ON customers (lower(email))` | same |
| 3 | One query: top-10 orders in a subquery, joined to items, `json_agg`. 1 round trip instead of 1+N | `app.ORDERS_WITH_ITEMS` |
| 4 | psycopg pool → **pgbouncer** (transaction mode, 20 server connections per database, `max_client_conn=1000`) | `infra/pgbouncer/pgbouncer.ini` |
| 5 | Role-level `idle_in_transaction_session_timeout=2s` (the server kills the stuck job) and `lock_timeout=1s` (waiters fail fast instead of piling up) | `schema.FIX_ROLE_SETTINGS` |
| 6 | Lock hot rows in product-id order | `FixedApp.place_order` |
| 7 | Report runs on the **replica**, with `SET LOCAL statement_timeout='20s'` overriding the role's 2 s, plus an `orders(created_at)` index | `FixedApp.revenue_report` |
| – | Role-level `statement_timeout=2s` for every OLTP query: one bad plan can't hold a connection for minutes | `schema.FIX_ROLE_SETTINGS` |

## Read/write routing (`dbres/router.py`)

```mermaid
flowchart TD
    R[read] --> S{consistency?}
    S -- strong --> PRI[(primary)]
    S -- session / eventual --> BR{replica breaker open?}
    BR -- yes --> PRI
    BR -- no --> T{session has a write token w?}
    T -- yes --> L{replica replay LSN ≥ w?<br/>cached probe, then a fresh one}
    L -- yes --> REP[(replica)]
    L -- no --> WAIT[poll ≤ ryw_wait_s = 50 ms] --> L2{caught up?}
    L2 -- yes --> REP
    L2 -- no --> PRI
    T -- no --> LAG{primary LSN − replay LSN > max_lag_bytes?}
    LAG -- yes --> PRI
    LAG -- no --> REP
    REP -. connection error .-> FB[breaker.failure, retry on primary]
```

### Read-your-writes by LSN, not by timer

- After a write commits, the node reads `pg_current_wal_lsn()` on the same connection. That value
  is ≥ the commit record. It is stored in the user's `Session`.
- The HTTP API sends it back as `X-Last-Write-LSN`, so the token works across requests and app
  instances.
- A read for that session goes to the replica only if `pg_last_wal_replay_lsn() ≥ token`.
- A common alternative is "after a write, read from the primary for N seconds". That is either too
  long (wasted primary load) or too short (stale during a lag spike). The LSN check is exact.
- **Users who did not write are not penalised.** Another user's write doesn't move your reads to
  the primary (tested).

### Lag threshold

Plain reads also check the replica's lag in bytes (primary WAL LSN − replica replay LSN). Above
`max_lag_bytes`, they go to the primary.

I used **bytes** rather than `now() - pg_last_xact_replay_timestamp()`. That timestamp keeps
growing on an idle primary, where no transactions means a "large lag" that isn't real.

Both LSN probes are cached for 200 ms, so the routing overhead is a few small queries per second,
not one per request. A test checks that 50 reads cause 1 probe.

### Replica down

- A connection-level failure on the replica moves the read to the primary *in the same call*.
- After 3 consecutive failures the breaker opens. Reads then skip the replica entirely, so there is
  no connect timeout per request.
- After 5 s, **one** trial request goes to the replica (half-open). A test checks that a second
  concurrent request is not let through.

### "Connection error" has to be classified carefully

In psycopg, `QueryCanceled` (statement_timeout) and `LockNotAvailable` (lock_timeout) are
**subclasses of `OperationalError`**, the same base class as "connection refused". Catching
`OperationalError` as "replica down" would open the breaker on every slow query.

`nodes.is_connection_error` decides by SQLSTATE instead:

- **Connection error:** none (client-side), class `08`, `57P01-03`, or a pool timeout.
- **Not a connection error:** everything else.

A unit test pins this.

A probe that fails on the *primary* raises `PrimaryUnavailable` and does not count against the
replica's breaker (tested).

## pgbouncer transaction pooling: pitfalls (each one has an integration test)

In transaction mode a client owns a server connection only for the length of one transaction.
Anything session-scoped therefore leaks to, or is lost for, other clients. The `shop_one` database
in `pgbouncer.ini` has `pool_size=1`, so the tests can show this deterministically.

| Pitfall | What happens | What this project does |
|---|---|---|
| Session `SET` | Client A runs `SET statement_timeout='1234ms'`; client B's `SHOW statement_timeout` returns `1234ms` (verified on PgBouncer 1.26.1) | Settings live on the **role** (`ALTER ROLE app SET …`), which applies to every server session. Per-transaction overrides use `SET LOCAL` (tested: it doesn't leak) |
| Session advisory locks | A takes `pg_try_advisory_lock(4242)`; B, a different client, *also* gets it, because it runs on the same backend. Mutual exclusion is silently broken | Use `pg_advisory_xact_lock` (tested: exclusive through pgbouncer), or a direct connection for session locks |
| Prepared statements | psycopg prepares server-side after 5 executions (`prepare_threshold`). Before PgBouncer 1.21, the next transaction may land on a backend without that statement: `prepared statement "_pg3_x" does not exist` | `max_prepared_statements = 200` (PgBouncer ≥ 1.21 tracks and re-prepares per server connection). Tested with `prepare_threshold=0` across 6 clients. On older PgBouncer, set `prepare_threshold=None` |
| Startup `options=-c …` | Not forwarded in transaction mode | Role-level settings instead |
| `LISTEN/NOTIFY`, temp tables, `WITH HOLD` cursors | Session state is lost between transactions | Not used. Would need a session-mode pool or a direct connection |

## Diagnosis toolkit (`dbres/diagnose.py`)

`bench/run_2am.py` writes these into `diagnostics/`:

- `top_statements_<mode>_{primary,replica}.txt`: `pg_stat_statements` by total exec time (calls,
  mean, rows, blocks).
- `explain_<query>_{before,after}.txt`: `EXPLAIN (ANALYZE, BUFFERS)` for "my orders" (naive and
  rewritten), login, and the report.
- `locks_<mode>.txt`: `pg_stat_activity` by state, plus blockers and waiters with
  `pg_blocking_pids`, `xact_age`, and `wait_event`. Taken 1.5 s after the batch job takes its
  locks.

The primary also runs with `log_min_duration_statement=500`, `log_lock_waits=on`, and
`track_io_timing=on`.

> These files are **not in the repo yet**, because the load test could not be run (see the status
> note at the top).

## Results

### Routing under lag and outage: simulated (`bench/router_sim.py` → `bench/results_router_sim.txt`)

What the simulation does:

- **The code:** the real `Router` and `NaiveRouter`, against simulated nodes and a simulated clock.
- **Traffic:** 200 requests/s for 180 s. 20% write and then read their own data 10 ms later; 80%
  are plain reads.
- **Normal replica lag:** 5 to 40 ms.
- **Lag spike:** 3 s of lag for t ∈ [60, 90).
- **Outage:** the replica is unreachable for t ∈ [120, 150).
- **Replay:** in order, so the backlog after the spike drains in the "normal" phase.

| Router | Phase | Reads | Stale own-write reads | Failed reads | Reads on primary | Plain reads > 1 s stale |
|---|---|---|---|---|---|---|
| primary only | normal | 23,797 | 0/4,833 | 0 | 100% | 0 |
| | lag spike | 5,937 | 0/1,210 | 0 | 100% | 0 |
| | replica down | 6,127 | 0/1,245 | 0 | 100% | 0 |
| naive split (all reads → replica) | normal | 23,797 | **4,411/4,832** | 1 | 0% | 480 |
| | lag spike | 5,937 | **1,210/1,210** | 0 | 0% | **4,575** |
| | replica down | 6,127 | n/a | **6,127** | 0% | 0 |
| **lag-aware router** | normal | 23,797 | **0/4,833** | **0** | 2.6% | 1 |
| | lag spike | 5,937 | **0/1,210** | **0** | 96.9% | 31 |
| | replica down | 6,127 | **0/1,245** | **0** | 100% | 0 |

How to read the table:

- **Naive split, normal phase:** 91% of read-your-writes reads are stale even at 5 to 40 ms lag.
  The read comes 10 ms after the write, so it usually beats replay.
- **Lag-aware router, whole run:**
  - 4,277 RYW reads waited and were then served by the replica.
  - 1,344 RYW reads fell back to the primary. Most of these are in the spike, which has 1,210 RYW
    reads.
  - The mean wait across all 7,288 RYW reads was 20.8 ms; the cap is 50 ms.
  - In the normal phase, only 2.6% of all reads hit the primary.
- **The 31 plain reads > 1 s stale during the spike** are the cost of caching the lag probe for
  200 ms. A read can use a lag value up to 200 ms old before the router notices the replica is
  behind.
- **The 1 failed read in naive's "normal" phase** is a request that arrived at t = 119.99 s and
  read at 120.00 s, the start of the outage.
- **Replica down:** `replica_error` occurs 9 times over 30 s, and each of those reads is retried
  on the primary. That is 3 failures to open the breaker, then one failed half-open trial every 5 s.

This simulates replication; it does not measure it. It shows the *policy* is right given a lag
model. The real-replica behaviour is covered by the integration tests below, which passed against
a real streaming replica with replay paused.

### Postgres before/after load test (`bench/run_2am.py`): NOT RUN

The script is complete. It does the following:

1. Seeds the database.
2. Saves EXPLAIN before and after.
3. Runs the same workload three times for 40 s each: **naive**, **fixed**, and **split-naive**
   (fixed, but with the RYW check off).
4. Reports for each run:
   - throughput, and p50/p99 per operation
   - errors by cause (`too_many_clients`, `lock_timeout`, `statement_timeout`, `deadlock`,
     `idle_tx_killed`, …)
   - stale read-after-write count
   - router decisions
   - the batch job's fate
   - primary vs replica `pg_stat_statements` exec time and `docker stats` CPU

It needs the compose stack, which was unavailable (see the status note). The first attempt
surfaced one real bug: the seed's `g * 104729` overflowed `int4` at 1M rows; it now uses a
`bigint` series. Docker then went away during the seed. **There are no numbers for it in this
README, and none should be quoted until it has been run.**

## Getting started

Prerequisites: Python 3.11 or newer. The API needs the `api` extra (`pip install -e ".[api]"`).
Docker with Compose is needed for the integration tests and the load test; the routing tests and
the simulation run without it.

```bash
pip install -e ".[dev]"
pytest                                   # 32 tests; the 10 integration tests skip without the stack
python bench/router_sim.py               # routing simulation, ~2 s

docker compose up -d --wait              # project "dbres17": primary :55432, replica :55433, pgbouncer :56432
pytest -rs                               # now the integration tests run too (~20 s)
python bench/run_2am.py                  # seed (first run) + naive / fixed / split-naive, 40 s each
DBRES_MODE=fixed uvicorn --factory dbres.api:create_app --port 8077
```

The replica bootstraps itself with `pg_basebackup -R` on first boot. PgBouncer authenticates with
SCRAM, and its admin console is at `postgresql://app:apppass@127.0.0.1:56432/pgbouncer`
(`SHOW POOLS`). Credentials are local-only demo values.

## Tests

**22 run without Docker.**

- `test_router.py` (18):
  - LSN parsing and ordering (`9/FFFFFFFF < 10/0`)
  - writes → primary and set the token
  - caught-up reads → replica; strong reads → primary
  - **the naive split returns stale data after your own write**, the baseline bug
  - RYW falls back to the primary after a bounded wait (checked on a fake clock)
  - RYW waits and then uses the replica when it catches up mid-wait
  - other sessions are not penalised; an old token doesn't wait
  - the lag threshold switches reads to the primary and back
  - probe caching
  - replica down: fallback, the breaker opens, no probes while open, a half-open trial, the
    breaker closes again
  - a failed trial reopens the breaker; half-open admits exactly one request
  - **the naive split raises when the replica is down**
  - a primary probe failure doesn't trip the replica breaker
  - SQLSTATE classification
- `test_api.py` (2): the `X-Last-Write-LSN` header round-trip through FastAPI (without it, a
  client misses its own order; with it, the order is served); input validation.
- `test_sim.py` (2): the simulation as assertions. The naive split is stale more than 1,000 times
  and fails more than 1,000 times; the lag-aware router has 0 stale reads and 0 failures, keeps
  more than 90% of healthy-phase reads on the replica, and sends more than 90% to the primary
  during the spike.

**10 integration tests**, `test_integration.py`, against the compose stack. They **passed (10/10)
against Postgres 16 + PgBouncer 1.26.1** during the window when Docker was up. Two assertions were
corrected on that run, to match real server behaviour:

- non-superusers hit "remaining connection slots are reserved" before "too many clients"
- an idle-in-transaction kill surfaces as `IdleInTransactionSessionTimeout`

What they cover:

- streaming replication works, and `pg_is_in_recovery()` is true on the replica
- **with replay paused** (`pg_wal_replay_pause()`):
  - the naive split misses your own write
  - the router serves it from the primary in under 1 s
  - a different user still reads the replica
- RYW normally replays in time to use the replica
- with replay paused, the lag threshold sends reads to the primary
- with the replica at a dead port: fallback, then the breaker opens and requests take < 0.5 s
  with no connect timeout; the naive split raises
- session `SET` leaks through transaction pooling, and `SET LOCAL` doesn't
- session advisory locks are not exclusive through PgBouncer, but are on direct connections and
  as `xact` locks
- prepared statements work through PgBouncer with `prepare_threshold=0`
- **80 direct connections fail with fewer than 50 opened**, while 150 PgBouncer client
  connections all work
- `lock_timeout` fails a blocked `UPDATE` in under 0.7 s
- `idle_in_transaction_session_timeout` kills the holder, and the lock is released

CI (`.github/workflows/ci.yml`) runs `docker compose up -d --wait` before pytest, so the
integration tests run there rather than skip.

## Limits

- **No Postgres load-test numbers.** The before/after throughput, p50/p99, connection-error,
  CPU-share and EXPLAIN artifacts are produced by `bench/run_2am.py`, which has not been run (see
  the status note). The script is untested beyond `--help` and lint. Expect to fix small things on
  its first real run.
- **The routing numbers come from a simulation.** The lag model (uniform 5 to 40 ms plus a 3 s
  spike) is an assumption, not a measurement of this replica.
- **The router is in-process.** Each app instance has its own breaker and LSN cache, which is fine
  at this scale. With many instances, the probes multiply (a few per second each).
- **Failover is not covered.** If the *primary* dies, the router raises `PrimaryUnavailable`;
  promotion (Patroni and the like) is out of scope. The replica-down drill here uses a dead port,
  not `docker stop`.
- **RYW tokens are per-session.** One user's write in one tab is visible to their other tabs only
  if the token is shared, for example as a cookie.
- **On the replica, `hot_standby_feedback=on`** prevents long reports from being cancelled by
  recovery conflicts, at the cost of some bloat on the primary.
  `max_standby_streaming_delay=30s` bounds how far a long query can hold up replay. Neither was
  measured here.
- `max_connections=50` is deliberately small to make the exhaustion easy to reproduce.
- Other benchmarks were running on this machine at the same time. Any future absolute timings will
  be noisy; compare naive and fixed rather than reading the absolute values.

## License

MIT, as declared in `pyproject.toml`.
