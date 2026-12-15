"""Postgres-backed ``Node`` for the router, on top of a psycopg connection pool."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypeVar

import psycopg
from psycopg_pool import ConnectionPool, PoolTimeout

from .router import NodeDown, parse_lsn

T = TypeVar("T")

# SQLSTATEs that mean "this server is going away / not accepting connections" rather than
# "your query failed". Class 08 = connection exception.
_DOWN_STATES = {"57P01", "57P02", "57P03"}


def is_connection_error(exc: BaseException) -> bool:
    """True for failures that say nothing about the query and everything about the server.

    Careful: in psycopg, QueryCanceled (statement_timeout) and LockNotAvailable (lock_timeout) are
    also OperationalError subclasses. Treating those as "replica down" would trip the breaker on
    every slow query, so they are excluded by looking at the SQLSTATE.
    """
    if isinstance(exc, PoolTimeout):
        return True
    if isinstance(exc, psycopg.OperationalError):
        state = getattr(exc, "sqlstate", None)
        return state is None or state.startswith("08") or state in _DOWN_STATES
    return False


class PgNode:
    def __init__(self, name: str, dsn: str, *, role: str, min_size: int = 2, max_size: int = 20,
                 timeout: float = 5.0, kwargs: dict | None = None):
        if role not in ("primary", "replica"):
            raise ValueError(role)
        self.name = name
        self.role = role
        self.pool = ConnectionPool(
            dsn, min_size=min_size, max_size=max_size, timeout=timeout, open=False,
            kwargs={"autocommit": True, **(kwargs or {})}, name=name,
        )
        self.pool.open(wait=False)

    def close(self) -> None:
        self.pool.close()

    def _run(self, fn: Callable[[Any], T], want_lsn: bool) -> tuple[T, int]:
        try:
            with self.pool.connection() as conn:
                with conn.transaction():
                    result = fn(conn)
                lsn = 0
                if want_lsn:
                    # after COMMIT: the current WAL write position is >= the commit record's LSN
                    row = conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()
                    lsn = parse_lsn(row[0])
                return result, lsn
        except Exception as e:
            if is_connection_error(e):
                raise NodeDown(f"{self.name}: {e}") from e
            raise

    def read(self, fn: Callable[[Any], T]) -> T:
        return self._run(fn, want_lsn=False)[0]

    def write(self, fn: Callable[[Any], T]) -> tuple[T, int]:
        return self._run(fn, want_lsn=True)

    def wal_lsn(self) -> int:
        sql = "SELECT pg_current_wal_lsn()::text" if self.role == "primary" else "SELECT pg_last_wal_replay_lsn()::text"

        def q(conn):
            return conn.execute(sql).fetchone()[0]

        return parse_lsn(self.read(q))
