"""The 2am scenario, before and after.

Runs the same workload three times against the docker compose stack:

  naive        - NaiveApp, planted problems in place (no indexes, no timeouts, no pooling, N+1,
                 report on the primary, unordered row locks)
  fixed        - FixedApp + schema.apply_fix (indexes, role timeouts, pgbouncer, lag-aware routing)
  split-naive  - like fixed, but every read goes to the replica with no read-your-writes check:
                 measures how often a user cannot see the order they just placed

Workload per run: W client threads (60% "my orders", 20% "login by email", 20% "place order, then
reload my orders"), 2 dashboard threads running the revenue report in a loop, and a buggy batch job
that every 6 s locks 5 best-selling products and then sits idle in transaction for 4 s.

Writes bench/results.txt and diagnostics/*.txt.

    docker compose up -d
    python bench/run_2am.py [--duration 40] [--workers 64] [--reseed]
"""

from __future__ import annotations

import argparse
import contextlib
import random
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from pathlib import Path

import psycopg
from psycopg import errors
from psycopg_pool import PoolTimeout

from dbres import app as shop
from dbres import diagnose, schema
from dbres.router import NodeDown, Session

ROOT = Path(__file__).resolve().parent.parent
DIAG = ROOT / "diagnostics"
CONTAINERS = ("dbres17-primary", "dbres17-replica")


def classify(e: BaseException) -> str:
    msg = str(e)
    if isinstance(e, NodeDown) and e.__cause__ is not None:
        return classify(e.__cause__)
    if "too many clients" in msg or "remaining connection slots" in msg:
        return "too_many_clients"
    for cls, name in ((errors.QueryCanceled, "statement_timeout"), (errors.LockNotAvailable, "lock_timeout"),
                      (errors.DeadlockDetected, "deadlock"),
                      (errors.IdleInTransactionSessionTimeout, "idle_tx_killed"), (PoolTimeout, "pool_timeout")):
        if isinstance(e, cls):
            return name
    if isinstance(e, psycopg.OperationalError):
        return "connection_error"
    return type(e).__name__


def pct(xs: list[float], p: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, round(p / 100 * (len(xs) - 1)))]


class CpuSampler(threading.Thread):
    """Samples `docker stats` for the two Postgres containers (each call takes ~1-2 s)."""

    def __init__(self):
        super().__init__(daemon=True)
        self.samples: dict[str, list[float]] = defaultdict(list)
        self.stop = threading.Event()

    def run(self):
        while not self.stop.is_set():
            try:
                out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}},{{.CPUPerc}}", *CONTAINERS],
                                     capture_output=True, text=True, timeout=15).stdout
            except Exception:
                return
            for line in out.strip().splitlines():
                name, cpu = line.split(",")
                with contextlib.suppress(ValueError):
                    self.samples[name].append(float(cpu.rstrip("%")))

    def mean(self, name: str) -> float:
        xs = self.samples.get(name, [])
        return statistics.mean(xs) if xs else float("nan")


class Run:
    def __init__(self, app, duration: float, workers: int, mode: str):
        self.app, self.duration, self.workers, self.mode = app, duration, workers, mode
        self.lat: dict[str, list[float]] = defaultdict(list)
        self.ok: Counter = Counter()
        self.err: dict[str, Counter] = defaultdict(Counter)
        self.stale = 0
        self.readbacks = 0
        self.batch = Counter()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.lock_snapshot: str | None = None

    def _timed(self, kind: str, fn):
        t0 = time.perf_counter()
        try:
            out = fn()
        except Exception as e:
            with self.lock:
                self.err[kind][classify(e)] += 1
            return None, False
        dt = (time.perf_counter() - t0) * 1000
        with self.lock:
            self.lat[kind].append(dt)
            self.ok[kind] += 1
        return out, True

    def worker(self, wid: int):
        rng = random.Random(wid)
        session = Session()
        while not self.stop.is_set():
            r = rng.random()
            cid = rng.randint(1, schema.N_CUSTOMERS)
            if r < 0.6:
                self._timed("my_orders", lambda c=cid: self.app.customer_orders(session, c))
            elif r < 0.8:
                self._timed("login", lambda c=cid: self.app.find_customer(session, f"user{c}@example.com"))
            else:
                hot = rng.sample(range(1, schema.HOT_PRODUCTS + 1), 2)
                items = [(hot[0], 1), (hot[1], 1), (rng.randint(schema.HOT_PRODUCTS + 1, schema.N_PRODUCTS), 1)]
                oid, ok = self._timed("place_order", lambda c=cid, it=items: self.app.place_order(session, c, it))
                if ok:
                    orders, ok2 = self._timed("my_orders", lambda c=cid: self.app.customer_orders(session, c))
                    if ok2:
                        with self.lock:
                            self.readbacks += 1
                            if oid not in {o["id"] for o in orders}:
                                self.stale += 1

    def reporter(self):
        while not self.stop.is_set():
            self._timed("report", self.app.revenue_report)

    def batch_job(self):
        """A cron job with a bug: it opens a transaction, locks hot rows, then waits on something else."""
        while not self.stop.wait(1.0):
            try:
                conn = psycopg.connect(schema.PRIMARY_DSN, connect_timeout=5)
            except Exception as e:
                self.batch["connect_failed:" + classify(e)] += 1
                continue
            try:
                conn.execute("UPDATE products SET stock = stock WHERE id <= 5")
                self.batch["locked_hot_rows"] += 1
                if self.lock_snapshot is None:
                    threading.Timer(1.5, self._snapshot).start()
                time.sleep(4.0)  # "waiting for an HTTP call" while idle in transaction
                conn.commit()
                self.batch["committed"] += 1
            except Exception as e:
                self.batch["killed:" + classify(e)] += 1
            finally:
                conn.close()
            self.stop.wait(5.0)

    def _snapshot(self):
        try:
            with schema.connect_admin() as c:
                self.lock_snapshot = (f"-- pg_stat_activity, {self.mode} run, 1.5 s after the batch job took its locks\n"
                                      + diagnose.activity(c) + "\n\n-- blockers and waiters\n" + diagnose.lock_waits(c))
        except Exception as e:
            self.lock_snapshot = f"snapshot failed: {e}"

    def go(self):
        threads = [threading.Thread(target=self.worker, args=(i,), daemon=True) for i in range(self.workers)]
        threads += [threading.Thread(target=self.reporter, daemon=True) for _ in range(2)]
        threads.append(threading.Thread(target=self.batch_job, daemon=True))
        t0 = time.perf_counter()
        for t in threads:
            t.start()
        time.sleep(self.duration)
        self.stop.set()
        for t in threads:
            t.join(timeout=60)
        self.elapsed = time.perf_counter() - t0


def reset_sessions(admin: psycopg.Connection) -> None:
    """Kill every `app` session (incl. pgbouncer's server connections) so new role settings apply."""
    admin.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'app' AND pid <> pg_backend_pid()")
    time.sleep(0.5)


def explain_all(p: psycopg.Connection, tag: str) -> list[str]:
    plans = {
        "my_orders_naive": (shop.ORDERS_FOR_CUSTOMER, (4242,)),
        "my_orders_fixed": (shop.ORDERS_WITH_ITEMS, (4242,)),
        "login": (shop.FIND_CUSTOMER, ("user4242@example.com",)),
        "report": (shop.REVENUE_REPORT, ()),
    }
    out = []
    for name, (sql, params) in plans.items():
        if tag == "before" and name == "my_orders_fixed":
            continue
        text = diagnose.explain(p, sql, params)
        (DIAG / f"explain_{name}_{tag}.txt").write_text(f"-- EXPLAIN (ANALYZE, BUFFERS), {tag} the fix\n{sql.strip()}\n\n{text}\n")
        last = [line for line in text.splitlines() if "Execution Time" in line]
        out.append(f"{name:16s} {tag:6s} {last[0].strip() if last else ''}")
    return out


def one_mode(mode: str, args, p, r) -> dict:
    print(f"\n=== {mode} ===", flush=True)
    if mode == "naive":
        schema.revert_fix(p)
        app = shop.NaiveApp()
    else:
        schema.apply_fix(p)
        app = shop.FixedApp(pool_size=args.workers + 4, naive_split=(mode == "split-naive"))
    schema.wait_replica_caught_up(p, r)
    reset_sessions(p)
    for c in (p, r):
        diagnose.reset_statements(c)
    cpu = CpuSampler()
    cpu.start()
    run = Run(app, args.duration, args.workers, mode)
    run.go()
    cpu.stop.set()
    pc, pms = diagnose.load_totals(p)
    rc, rms = diagnose.load_totals(r)
    (DIAG / f"top_statements_{mode}_primary.txt").write_text(diagnose.top_statements(p, 12) + "\n")
    (DIAG / f"top_statements_{mode}_replica.txt").write_text(diagnose.top_statements(r, 12) + "\n")
    if run.lock_snapshot:
        (DIAG / f"locks_{mode}.txt").write_text(run.lock_snapshot + "\n")
    routes = dict(getattr(getattr(app, "router", None), "stats", None).reasons) if hasattr(app, "router") else {}
    app.close()
    reset_sessions(p)
    return {"mode": mode, "run": run, "cpu": (cpu.mean(CONTAINERS[0]), cpu.mean(CONTAINERS[1])),
            "load": (pc, pms, rc, rms), "routes": routes}


def render(results: list[dict], args, explains: list[str], seed_note: str) -> str:
    L = []
    L.append(f"2am scenario: {args.workers} client threads + 2 report threads + 1 buggy batch job, {args.duration:.0f} s per mode")
    L.append(f"data: {schema.N_CUSTOMERS:,} customers, {schema.N_PRODUCTS:,} products, {schema.N_ORDERS:,} orders, ~2.5M order_items. {seed_note}")
    L.append("NOTE: other benchmarks were running on this machine at the same time; absolute timings are noisy.\n")
    L.append(f"{'mode':12s} {'ok ops/s':>9s} {'errors':>7s} {'my_orders p50/p99 ms':>21s} {'login p50/p99':>15s} "
             f"{'place_order p50/p99':>20s} {'reports ok':>10s} {'report p50 ms':>13s}")
    for res in results:
        run = res["run"]
        ok = sum(v for k, v in run.ok.items() if k != "report")
        errs = sum(sum(c.values()) for c in run.err.values())

        def pp(kind, run=run):
            return f"{pct(run.lat[kind], 50):.1f}/{pct(run.lat[kind], 99):.1f}"
        L.append(f"{res['mode']:12s} {ok / run.elapsed:9.1f} {errs:7d} {pp('my_orders'):>21s} {pp('login'):>15s} "
                 f"{pp('place_order'):>20s} {run.ok['report']:10d} {pct(run.lat['report'], 50):13.0f}")
    L.append("")
    L.append("errors by operation and cause:")
    for res in results:
        run = res["run"]
        parts = [f"{k}: {dict(v)}" for k, v in run.err.items() if v]
        L.append(f"  {res['mode']:12s} " + ("; ".join(parts) if parts else "none"))
    L.append("")
    L.append("database load (pg_stat_statements over the run; CPU = mean of `docker stats` samples):")
    L.append(f"  {'mode':12s} {'primary calls':>13s} {'primary exec ms':>15s} {'replica calls':>13s} {'replica exec ms':>15s} "
             f"{'primary share of exec time':>27s} {'CPU% primary':>12s} {'CPU% replica':>12s}")
    for res in results:
        pc, pms, rc, rms = res["load"]
        share = pms / (pms + rms) if (pms + rms) else float("nan")
        L.append(f"  {res['mode']:12s} {pc:13d} {pms:15.0f} {rc:13d} {rms:15.0f} {share:27.1%} "
                 f"{res['cpu'][0]:12.0f} {res['cpu'][1]:12.0f}")
    L.append("")
    L.append("read-your-writes (place an order, immediately reload 'my orders'):")
    for res in results:
        run = res["run"]
        L.append(f"  {res['mode']:12s} {run.stale} of {run.readbacks} reloads did not show the order just placed")
    L.append("")
    L.append("router decisions:")
    for res in results:
        if res["routes"]:
            L.append(f"  {res['mode']:12s} {dict(res['routes'])}")
    L.append("")
    L.append("batch job (locks 5 hot products, then idle in transaction for 4 s):")
    for res in results:
        L.append(f"  {res['mode']:12s} {dict(res['run'].batch)}")
    L.append("")
    L.append("EXPLAIN ANALYZE (single run on an idle-ish primary, see diagnostics/explain_*.txt):")
    L.extend("  " + e for e in explains)
    return "\n".join(L) + "\n"


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=40)
    ap.add_argument("--workers", type=int, default=64)
    ap.add_argument("--reseed", action="store_true")
    ap.add_argument("--modes", default="naive,fixed,split-naive")
    args = ap.parse_args()
    DIAG.mkdir(exist_ok=True)
    p = schema.connect_admin(schema.PRIMARY_ADMIN_DSN)
    r = schema.connect_admin(schema.REPLICA_ADMIN_DSN)
    seed_note = "(already seeded)"
    if args.reseed or not schema.is_seeded(p):
        t0 = time.perf_counter()
        schema.create_and_seed(p)
        lag = schema.wait_replica_caught_up(p, r, timeout=600)
        seed_note = f"(seeded in {time.perf_counter() - t0:.0f} s; replica caught up {lag:.1f} s after the seed finished)"
    print(seed_note, flush=True)

    schema.revert_fix(p)
    explains = explain_all(p, "before")
    schema.apply_fix(p)
    explains += explain_all(p, "after")

    results = [one_mode(m, args, p, r) for m in args.modes.split(",")]
    text = render(results, args, explains, seed_note)
    print(text)
    (ROOT / "bench" / "results.txt").write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
