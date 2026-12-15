"""Diagnosis helpers: the queries you run when the pager goes off.

- ``top_statements``: pg_stat_statements ranked by total time (what is eating the database?)
- ``explain``: EXPLAIN (ANALYZE, BUFFERS) for one query (why is it slow?)
- ``activity`` / ``lock_waits``: pg_stat_activity + pg_blocking_pids (who is waiting on whom?)
"""

from __future__ import annotations

import psycopg

TOP_STATEMENTS = """
SELECT calls, round(total_exec_time::numeric, 1) AS total_ms, round(mean_exec_time::numeric, 2) AS mean_ms,
       rows, shared_blks_hit + shared_blks_read AS blks, left(regexp_replace(query, '\\s+', ' ', 'g'), 110) AS query
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND query NOT ILIKE '%%pg_stat_statements%%' AND query NOT ILIKE 'EXPLAIN%%'
ORDER BY total_exec_time DESC
LIMIT %s
"""

LOAD_TOTALS = """
SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time), 0)::float8
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND query NOT ILIKE '%%pg_stat_statements%%'
"""

ACTIVITY = """
SELECT state, count(*) FROM pg_stat_activity
WHERE backend_type = 'client backend' AND datname = current_database()
GROUP BY state ORDER BY count(*) DESC
"""

LOCK_WAITS = """
SELECT a.pid, a.usename, a.state, a.wait_event_type, a.wait_event,
       round(extract(epoch FROM now() - a.xact_start)::numeric, 1) AS xact_age_s,
       round(extract(epoch FROM now() - a.state_change)::numeric, 1) AS in_state_s,
       pg_blocking_pids(a.pid) AS blocked_by,
       left(regexp_replace(a.query, '\\s+', ' ', 'g'), 80) AS query
FROM pg_stat_activity a
WHERE a.datname = current_database() AND a.backend_type = 'client backend'
  AND (cardinality(pg_blocking_pids(a.pid)) > 0 OR a.state = 'idle in transaction'
       OR a.pid IN (SELECT unnest(pg_blocking_pids(b.pid)) FROM pg_stat_activity b))
ORDER BY a.xact_start NULLS LAST
"""


def table(header: list[str], rows: list[tuple]) -> str:
    cells = [[str(c) for c in header]] + [["" if c is None else str(c) for c in r] for r in rows]
    widths = [max(len(r[i]) for r in cells) for i in range(len(header))]
    lines = ["  ".join(c.ljust(w) for c, w in zip(r, widths, strict=True)).rstrip() for r in cells]
    lines.insert(1, "  ".join("-" * w for w in widths))
    return "\n".join(lines)


def reset_statements(conn: psycopg.Connection) -> None:
    conn.execute("SELECT pg_stat_statements_reset()")


def top_statements(conn: psycopg.Connection, n: int = 10) -> str:
    rows = conn.execute(TOP_STATEMENTS, (n,)).fetchall()
    return table(["calls", "total_ms", "mean_ms", "rows", "blocks", "query"], rows)


def load_totals(conn: psycopg.Connection) -> tuple[int, float]:
    """(statement calls, total execution ms) recorded by pg_stat_statements since the last reset."""
    calls, ms = conn.execute(LOAD_TOTALS).fetchone()
    return int(calls), float(ms)


def explain(conn: psycopg.Connection, sql: str, params: tuple = ()) -> str:
    rows = conn.execute("EXPLAIN (ANALYZE, BUFFERS) " + sql, params).fetchall()
    return "\n".join(r[0] for r in rows)


def activity(conn: psycopg.Connection) -> str:
    return table(["state", "count"], conn.execute(ACTIVITY).fetchall())


def lock_waits(conn: psycopg.Connection) -> str:
    rows = conn.execute(LOCK_WAITS).fetchall()
    return table(["pid", "user", "state", "wait_type", "wait_event", "xact_age_s", "in_state_s", "blocked_by", "query"], rows)
