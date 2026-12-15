"""HTTP layer: the read-your-writes token round-trips through the X-Last-Write-LSN header."""

from __future__ import annotations

from fastapi.testclient import TestClient

from dbres.api import LSN_HEADER, create_app
from dbres.router import Router, RouterConfig, Session, format_lsn

from .fakes import FakeClock, FakeCluster


class FakeShop:
    """Same surface as FixedApp, backed by the fake cluster: orders[customer_id] = [order ids]."""

    def __init__(self):
        self.cluster = FakeCluster()
        clock = FakeClock()
        self.router = Router(self.cluster.primary, self.cluster.replica, RouterConfig(ryw_wait_s=0.01), clock=clock,
                             sleep=clock.sleep)
        self.next_id = 1

    def customer_orders(self, session: Session, customer_id: int):
        return self.router.read(session, lambda st: [{"id": i} for i in st.get(customer_id, [])])

    def find_customer(self, session, email):
        return (1, email, "x") if email == "a@b.c" else None

    def place_order(self, session, customer_id, items):
        oid = self.next_id
        self.next_id += 1

        def fn(tx):
            prev = self.cluster.state(self.cluster.lsn).get(customer_id, [])
            tx[customer_id] = [*prev, oid]
            return oid
        return self.router.write(session, fn)

    def revenue_report(self):
        return []


def test_write_returns_token_and_next_read_sees_the_write():
    shop = FakeShop()
    c = TestClient(create_app(shop))
    r = c.post("/orders", json={"customer_id": 7, "items": [[1, 2]]})
    assert r.status_code == 201
    token = r.headers[LSN_HEADER]
    assert token == format_lsn(shop.cluster.lsn)

    # without the token the client may read the lagging replica (and miss its order) ...
    assert c.get("/customers/7/orders").json() == []
    # ... with it, the router knows the replica is behind and reads the primary
    r = c.get("/customers/7/orders", headers={LSN_HEADER: token})
    assert r.json() == [{"id": 1}]
    assert shop.router.last_route == ("primary", "ryw_fallback")
    assert r.headers[LSN_HEADER] == token  # echoed so the client keeps it

    shop.cluster.catch_up()
    assert c.get("/customers/7/orders", headers={LSN_HEADER: token}).json() == [{"id": 1}]
    assert shop.router.last_route == ("replica", "replica")


def test_bad_token_and_validation():
    c = TestClient(create_app(FakeShop()))
    assert c.get("/customers/7/orders", headers={LSN_HEADER: "nonsense"}).status_code == 400
    assert c.post("/orders", json={"customer_id": 0, "items": [[1, 1]]}).status_code == 422
    assert c.post("/orders", json={"customer_id": 1, "items": []}).status_code == 422
    assert c.get("/customers", params={"email": "nobody"}).status_code == 404
    assert c.get("/customers", params={"email": "a@b.c"}).json()["id"] == 1
    assert "write" in c.get("/router/stats").json() or c.get("/router/stats").json() == {}
