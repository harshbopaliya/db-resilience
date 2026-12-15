"""Schema, seed data, and the "2am" fixes (indexes + role-level timeouts)."""

from __future__ import annotations

import os
import time

import psycopg

PRIMARY_ADMIN_DSN = os.environ.get("DBRES_PRIMARY_ADMIN_DSN", "postgresql://postgres:postgres@127.0.0.1:55432/shop")
REPLICA_ADMIN_DSN = os.environ.get("DBRES_REPLICA_ADMIN_DSN", "postgresql://postgres:postgres@127.0.0.1:55433/shop")
# the app role, straight to the servers (the naive app does this) ...
PRIMARY_DSN = os.environ.get("DBRES_PRIMARY_DSN", "postgresql://app:apppass@127.0.0.1:55432/shop")
REPLICA_DSN = os.environ.get("DBRES_REPLICA_DSN", "postgresql://app:apppass@127.0.0.1:55433/shop")
# ... and through pgbouncer (the fixed app does this)
BOUNCER_PRIMARY_DSN = os.environ.get("DBRES_BOUNCER_PRIMARY_DSN", "postgresql://app:apppass@127.0.0.1:56432/shop")
BOUNCER_REPLICA_DSN = os.environ.get("DBRES_BOUNCER_REPLICA_DSN", "postgresql://app:apppass@127.0.0.1:56432/shop_ro")
BOUNCER_ONE_DSN = os.environ.get("DBRES_BOUNCER_ONE_DSN", "postgresql://app:apppass@127.0.0.1:56432/shop_one")
BOUNCER_ADMIN_DSN = os.environ.get("DBRES_BOUNCER_ADMIN_DSN", "postgresql://app:apppass@127.0.0.1:56432/pgbouncer")

N_CUSTOMERS = 200_000
N_PRODUCTS = 2_000
N_ORDERS = 1_000_000
HOT_PRODUCTS = 20  # product ids 1..20 are the best sellers: most orders touch them

SCHEMA = """
CREATE TABLE IF NOT EXISTS customers (
    id          bigint PRIMARY KEY,
    email       text NOT NULL,
    name        text NOT NULL,
    created_at  timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS products (
    id           int PRIMARY KEY,
    sku          text NOT NULL UNIQUE,
    name         text NOT NULL,
    category     text NOT NULL,
    price_cents  int NOT NULL,
    stock        int NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    id           bigserial PRIMARY KEY,
    customer_id  bigint NOT NULL REFERENCES customers(id),
    status       text NOT NULL,
    created_at   timestamptz NOT NULL,
    total_cents  int NOT NULL
);
CREATE TABLE IF NOT EXISTS order_items (
    id           bigserial PRIMARY KEY,
    order_id     bigint NOT NULL REFERENCES orders(id),
    product_id   int NOT NULL REFERENCES products(id),
    qty          int NOT NULL,
    price_cents  int NOT NULL
);
-- present from day one: a plain index on email, and the FK index on order_items.
CREATE INDEX IF NOT EXISTS customers_email ON customers (email);
CREATE INDEX IF NOT EXISTS order_items_order_id ON order_items (order_id);
"""

SEED = f"""
INSERT INTO customers
SELECT g, 'User' || g || '@Example.com', 'Customer ' || g, now() - (g % 1000) * interval '1 day'
FROM generate_series(1, {N_CUSTOMERS}) g;

INSERT INTO products
SELECT g, 'SKU-' || lpad(g::text, 6, '0'), 'Product ' || g,
       (ARRAY['books','games','garden','kitchen','music','office','sports','toys'])[1 + g % 8],
       199 + (g * 37) % 20000, 1000000
FROM generate_series(1, {N_PRODUCTS}) g;

-- deterministic pseudo-random spread: customers via a multiplicative hash, dates over 365 days
INSERT INTO orders (id, customer_id, status, created_at, total_cents)
SELECT g, 1 + (g * 7919) % {N_CUSTOMERS}, (ARRAY['paid','shipped','delivered'])[1 + g % 3],
       now() - ((g * 104729) % (365 * 24 * 60)) * interval '1 minute', 0
FROM generate_series(1::bigint, {N_ORDERS}) g;
SELECT setval('orders_id_seq', {N_ORDERS});

INSERT INTO order_items (order_id, product_id, qty, price_cents)
SELECT o, CASE WHEN k = 1 THEN 1 + (o * 31) % {HOT_PRODUCTS} ELSE 1 + (o * 131 + k * 17) % {N_PRODUCTS} END,
       1 + (o + k) % 3, 199 + ((o + k) * 37) % 20000
FROM generate_series(1::bigint, {N_ORDERS}) o, LATERAL generate_series(1, 1 + o % 4) k;

UPDATE orders o SET total_cents = s.t
FROM (SELECT order_id, sum(qty * price_cents) t FROM order_items GROUP BY order_id) s
WHERE s.order_id = o.id;
"""

# The fixes for the planted problems.
FIX_INDEXES = {
    # "recent orders for a customer": was a parallel seq scan over 1M orders
    "orders_customer_created": "CREATE INDEX IF NOT EXISTS orders_customer_created ON orders (customer_id, created_at DESC)",
    # login by email uses lower(email); the plain email index can't serve it
    "customers_lower_email": "CREATE INDEX IF NOT EXISTS customers_lower_email ON customers (lower(email))",
    # the report filters on created_at
    "orders_created_at": "CREATE INDEX IF NOT EXISTS orders_created_at ON orders (created_at)",
}

# Role-level settings apply to every new server session, so they survive pgbouncer transaction
# pooling (a client-side `SET` would not: it sticks to whichever server connection ran it).
FIX_ROLE_SETTINGS = {
    "statement_timeout": "2s",
    "lock_timeout": "1s",
    "idle_in_transaction_session_timeout": "2s",
}


def connect_admin(dsn: str = PRIMARY_ADMIN_DSN, **kw) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5, **kw)


def is_seeded(conn: psycopg.Connection) -> bool:
    row = conn.execute("SELECT to_regclass('public.order_items') IS NOT NULL").fetchone()
    if not row[0]:
        return False
    return conn.execute("SELECT count(*) FROM orders").fetchone()[0] >= N_ORDERS


def create_and_seed(conn: psycopg.Connection, log=print) -> None:
    t0 = time.perf_counter()
    conn.execute("DROP TABLE IF EXISTS order_items, orders, products, customers CASCADE")
    conn.execute(SCHEMA)
    with conn.transaction():
        for stmt in [s for s in SEED.split(";\n") if s.strip()]:
            conn.execute(stmt)
    conn.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app")
    conn.execute("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO app")
    conn.execute("VACUUM ANALYZE")
    log(f"seeded in {time.perf_counter() - t0:.1f}s")


def apply_fix(conn: psycopg.Connection) -> None:
    for sql in FIX_INDEXES.values():
        conn.execute(sql)
    conn.execute("ANALYZE customers, orders")
    for k, v in FIX_ROLE_SETTINGS.items():
        conn.execute(f"ALTER ROLE app SET {k} = '{v}'")


def revert_fix(conn: psycopg.Connection) -> None:
    for name in FIX_INDEXES:
        conn.execute(f"DROP INDEX IF EXISTS {name}")
    conn.execute("ANALYZE customers, orders")
    conn.execute("ALTER ROLE app RESET ALL")


def wait_replica_caught_up(primary: psycopg.Connection, replica: psycopg.Connection, timeout: float = 120) -> float:
    """Block until the replica has replayed everything the primary has written. Returns seconds waited."""
    t0 = time.perf_counter()
    target = primary.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    while True:
        ok = replica.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (str(target),)).fetchone()[0]
        if ok:
            return time.perf_counter() - t0
        if time.perf_counter() - t0 > timeout:
            raise TimeoutError("replica did not catch up")
        time.sleep(0.2)
