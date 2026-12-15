"""The shop's data-access layer, twice: the version that pages someone at 2am, and the fixed one.

``NaiveApp``  - new connection per request, straight to the primary; N+1 queries; lower(email)
               with no expression index; locks hot product rows in arbitrary order; the heavy
               report runs on the primary with no timeout.
``FixedApp``  - pooled connections through pgbouncer (transaction mode); one query per page;
               hot rows locked in id order; reads routed by ``Router`` to the replica with lag
               awareness and read-your-writes; the report runs on the replica with its own
               ``SET LOCAL statement_timeout``. Indexes and role timeouts come from ``schema.apply_fix``.
"""

from __future__ import annotations

from typing import Any

import psycopg

from . import schema
from .nodes import PgNode
from .router import NaiveRouter, Router, RouterConfig, Session

ORDERS_FOR_CUSTOMER = (
    "SELECT id, created_at, total_cents FROM orders WHERE customer_id = %s ORDER BY created_at DESC LIMIT 10"
)
ITEMS_FOR_ORDER = (
    "SELECT p.name, i.qty, i.price_cents FROM order_items i JOIN products p ON p.id = i.product_id WHERE i.order_id = %s"
)
# one round trip instead of 1 + N
ORDERS_WITH_ITEMS = """
SELECT o.id, o.created_at, o.total_cents,
       json_agg(json_build_object('product', p.name, 'qty', i.qty, 'price_cents', i.price_cents) ORDER BY i.id)
FROM (SELECT id, created_at, total_cents FROM orders WHERE customer_id = %s ORDER BY created_at DESC LIMIT 10) o
JOIN order_items i ON i.order_id = o.id
JOIN products p ON p.id = i.product_id
GROUP BY o.id, o.created_at, o.total_cents
ORDER BY o.created_at DESC
"""
FIND_CUSTOMER = "SELECT id, email, name FROM customers WHERE lower(email) = lower(%s)"
REVENUE_REPORT = """
SELECT p.category, date_trunc('week', o.created_at) AS week,
       sum(i.qty * i.price_cents) AS revenue_cents, count(DISTINCT o.customer_id) AS buyers
FROM orders o
JOIN order_items i ON i.order_id = o.id
JOIN products p ON p.id = i.product_id
WHERE o.created_at >= now() - interval '90 days'
GROUP BY 1, 2
ORDER BY 1, 2
"""


def _place_order(conn: psycopg.Connection, customer_id: int, items: list[tuple[int, int]]) -> int:
    total = 0
    priced = []
    for product_id, qty in items:
        price = conn.execute(
            "UPDATE products SET stock = stock - %s WHERE id = %s RETURNING price_cents", (qty, product_id)
        ).fetchone()[0]
        priced.append((product_id, qty, price))
        total += qty * price
    order_id = conn.execute(
        "INSERT INTO orders (customer_id, status, created_at, total_cents) VALUES (%s, 'paid', now(), %s) RETURNING id",
        (customer_id, total),
    ).fetchone()[0]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO order_items (order_id, product_id, qty, price_cents) VALUES (%s, %s, %s, %s)",
            [(order_id, p, q, pr) for p, q, pr in priced],
        )
    return order_id


class NaiveApp:
    name = "naive"

    def __init__(self, dsn: str = schema.PRIMARY_DSN):
        self.dsn = dsn

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, connect_timeout=10)

    def customer_orders(self, session: Session, customer_id: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            orders = conn.execute(ORDERS_FOR_CUSTOMER, (customer_id,)).fetchall()
            out = []
            for oid, created, total in orders:  # N+1: one more round trip per order
                items = conn.execute(ITEMS_FOR_ORDER, (oid,)).fetchall()
                out.append({"id": oid, "created_at": created, "total_cents": total,
                            "items": [{"product": n, "qty": q, "price_cents": p} for n, q, p in items]})
            return out

    def find_customer(self, session: Session, email: str) -> tuple | None:
        with self._connect() as conn:
            return conn.execute(FIND_CUSTOMER, (email,)).fetchone()

    def place_order(self, session: Session, customer_id: int, items: list[tuple[int, int]]) -> int:
        with self._connect() as conn:  # commits on clean exit
            return _place_order(conn, customer_id, items)

    def revenue_report(self) -> list[tuple]:
        with self._connect() as conn:
            return conn.execute(REVENUE_REPORT).fetchall()

    def close(self) -> None:
        pass


class FixedApp:
    name = "fixed"

    def __init__(self, primary_dsn: str = schema.BOUNCER_PRIMARY_DSN, replica_dsn: str | None = schema.BOUNCER_REPLICA_DSN,
                 pool_size: int = 32, router_config: RouterConfig | None = None, naive_split: bool = False,
                 replica_timeout: float = 2.0):
        self.primary = PgNode("primary", primary_dsn, role="primary", max_size=pool_size)
        self.replica = (PgNode("replica", replica_dsn, role="replica", max_size=pool_size, timeout=replica_timeout)
                        if replica_dsn else None)
        if naive_split:
            assert self.replica is not None
            self.router: Router | NaiveRouter = NaiveRouter(self.primary, self.replica)
            self.name = "split-naive"
        else:
            self.router = Router(self.primary, self.replica, router_config)

    def customer_orders(self, session: Session, customer_id: int) -> list[dict[str, Any]]:
        def q(conn):
            return [{"id": oid, "created_at": c, "total_cents": t, "items": items}
                    for oid, c, t, items in conn.execute(ORDERS_WITH_ITEMS, (customer_id,)).fetchall()]
        return self.router.read(session, q, consistency="session")

    def find_customer(self, session: Session, email: str) -> tuple | None:
        return self.router.read(session, lambda conn: conn.execute(FIND_CUSTOMER, (email,)).fetchone(),
                                consistency="eventual")

    def place_order(self, session: Session, customer_id: int, items: list[tuple[int, int]]) -> int:
        # lock rows in a global order (product id) so two orders can never deadlock each other
        ordered = sorted(items)
        return self.router.write(session, lambda conn: _place_order(conn, customer_id, ordered))

    def revenue_report(self) -> list[tuple]:
        def q(conn):
            # transaction-scoped override: safe under pgbouncer transaction pooling, unlike SET
            conn.execute("SET LOCAL statement_timeout = '20s'")
            return conn.execute(REVENUE_REPORT).fetchall()
        return self.router.read(None, q, consistency="eventual")

    def close(self) -> None:
        self.primary.close()
        if self.replica is not None:
            self.replica.close()
