"""HTTP API over the shop. The read-your-writes token travels in the ``X-Last-Write-LSN`` header.

    DBRES_MODE=fixed uvicorn --factory dbres.api:create_app --port 8077

A write returns ``X-Last-Write-LSN: 0/3A0F1B8``; a client (or the browser, as a cookie) sends it
back on its next requests, so any app instance can tell whether the replica has caught up with
*that user's* writes. Users who did not write anything just read from the replica.
"""

from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field

from .router import Session, format_lsn, parse_lsn

LSN_HEADER = "X-Last-Write-LSN"


class OrderIn(BaseModel):
    customer_id: int = Field(gt=0)
    items: list[tuple[int, int]] = Field(min_length=1, max_length=50)


def _session(token: str | None) -> Session:
    if not token:
        return Session()
    try:
        return Session(last_write_lsn=parse_lsn(token))
    except ValueError as e:
        raise HTTPException(400, f"bad {LSN_HEADER}") from e


def _echo(resp: Response, session: Session) -> None:
    if session.last_write_lsn is not None:
        resp.headers[LSN_HEADER] = format_lsn(session.last_write_lsn)


def create_app(shop: Any = None) -> FastAPI:
    if shop is None:
        from .app import FixedApp, NaiveApp

        shop = NaiveApp() if os.environ.get("DBRES_MODE", "fixed") == "naive" else FixedApp()

    api = FastAPI(title="dbres shop")

    @api.get("/customers/{customer_id}/orders")
    def customer_orders(customer_id: int, response: Response, x_last_write_lsn: str | None = Header(None)):
        s = _session(x_last_write_lsn)
        out = shop.customer_orders(s, customer_id)
        _echo(response, s)
        return out

    @api.get("/customers")
    def find_customer(email: str, response: Response, x_last_write_lsn: str | None = Header(None)):
        s = _session(x_last_write_lsn)
        row = shop.find_customer(s, email)
        if row is None:
            raise HTTPException(404)
        _echo(response, s)
        return {"id": row[0], "email": row[1], "name": row[2]}

    @api.post("/orders", status_code=201)
    def place_order(body: OrderIn, response: Response, x_last_write_lsn: str | None = Header(None)):
        s = _session(x_last_write_lsn)
        order_id = shop.place_order(s, body.customer_id, [tuple(i) for i in body.items])
        _echo(response, s)
        return {"order_id": order_id}

    @api.get("/reports/revenue")
    def revenue():
        return [{"category": c, "week": w, "revenue_cents": r, "buyers": b} for c, w, r, b in shop.revenue_report()]

    @api.get("/router/stats")
    def router_stats():
        router = getattr(shop, "router", None)
        return dict(router.stats.reasons) if router is not None else {}

    return api
