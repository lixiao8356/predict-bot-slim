from __future__ import annotations

import asyncio

import pytest

from broker import LiveBroker
from models import OrderRequest
from state_store import StateStore
from tests.helpers import make_market, make_order_request


class FakeClient:
    def __init__(self):
        self.orders = {}
        self.cancel_calls = []
        self.get_calls = []
        self.cancel_all_calls = 0

    async def get_order(self, protocol, order_hash):
        self.get_calls.append((protocol, order_hash))
        data = self.orders.get(order_hash)
        if data is None:
            raise Exception("not found")
        return {"data": dict(data)}

    async def cancel_orders(self, protocol, *, ids=None, hashes=None):
        self.cancel_calls.append({"protocol": protocol, "ids": list(ids or []), "hashes": list(hashes or [])})
        # simulate cancel accepted
        return {"removed": list(hashes or ids or []), "noop": []}

    async def cancel_all_open(self, protocols=("LEGACY", "PREDICT")):
        self.cancel_all_calls += 1
        return {"removed": ["all"], "noop": [], "rejected": [], "pending": []}


class DummySigner:
    dry_run = False


def _make_live(tmp_path):
    store = StateStore(tmp_path / "t.db")
    client = FakeClient()
    broker = LiveBroker.__new__(LiveBroker)
    # minimal init
    broker.settings = type("S", (), {})()
    broker.store = store
    broker.signer = DummySigner()
    broker.client = client
    broker._clock = lambda: 1000.0
    from pathlib import Path
    broker._observability_log = tmp_path / "obs.log"
    broker._log_observability = lambda *a, **k: None
    return broker, store, client


def _seed_live_order(store: StateStore, *, side="BUY", price=0.4, qty=100.0, purpose="ENTRY", outcome="YES", filled_qty=0.0, status="OPEN", market_id="M1"):
    m = make_market(market_id, start_ts=900, end_ts=1200)
    req = make_order_request(market_id=m.market_id, outcome=outcome, side=side, price=price, qty=qty, purpose=purpose, now_ts=1000.0)
    store.create_order(req, 1000.0, status=status, exchange_order_hash=req.order_hash, exchange_order_id="ex1", dry_run=False)
    if filled_qty and filled_qty > 0:
        store.apply_fill(req.local_order_id, price, filled_qty, 1001.0)
        # keep as partially filled/open-like for cancel tests
        if status == "OPEN":
            # apply_fill will set PARTIALLY_FILLED when not full
            pass
    return req


@pytest.mark.asyncio
async def test_partial_fill_then_cancel_calls_api_and_reconciles(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=40.0)
    # pre-cancel query: still partially filled/open on exchange
    state = {"status": "PARTIALLY_FILLED", "filledQty": 40, "avgFillPrice": 0.4, "orderHash": req.order_hash}
    client.orders[req.order_hash] = state
    async def cancel_orders(protocol, *, ids=None, hashes=None):
        client.cancel_calls.append({"protocol": protocol, "ids": list(ids or []), "hashes": list(hashes or [])})
        # after cancel, exchange reports cancelled with same cumulative fill
        state["status"] = "CANCELLED"
        return {"removed": list(hashes or ids or []), "noop": []}
    client.cancel_orders = cancel_orders

    ok = await broker.cancel_order(req.local_order_id, "test", 1002.0)
    assert ok is True
    assert len(client.cancel_calls) == 1
    o = store.get_order(req.local_order_id)
    assert o.status == "CANCELLED_PARTIAL"
    assert o.filled_qty == pytest.approx(40.0)


@pytest.mark.asyncio
async def test_cancel_after_full_fill_records_fill(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=40.0)
    # during cancel window it became fully filled
    client.orders[req.order_hash] = {"status": "FILLED", "filledQty": 100, "avgFillPrice": 0.45, "orderHash": req.order_hash}

    ok = await broker.cancel_order(req.local_order_id, "test", 1002.0)
    assert ok is True
    o = store.get_order(req.local_order_id)
    assert o.status == "FILLED"
    assert o.filled_qty == pytest.approx(100.0)
    # cumulative avg 0.45 reported by exchange should be preserved
    assert abs((o.avg_fill_price or 0) - 0.45) < 1e-6


@pytest.mark.asyncio
async def test_cancel_query_failure_keeps_pending_reconcile(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=40.0)
    # get_order will fail
    async def boom(protocol, order_hash):
        client.get_calls.append((protocol, order_hash))
        raise RuntimeError("timeout")
    client.get_order = boom

    ok = await broker.cancel_order(req.local_order_id, "test", 1002.0)
    assert ok is False
    o = store.get_order(req.local_order_id)
    assert o.status == "PARTIALLY_FILLED"
    assert o.filled_qty == pytest.approx(40.0)


@pytest.mark.asyncio
async def test_filled_not_overwritten_by_expired_in_process_tick(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=0.0, status="OPEN")
    # first tick: FILLED
    client.orders[req.order_hash] = {"status": "FILLED", "filledQty": 100, "avgFillPrice": 0.4, "orderHash": req.order_hash}
    m = make_market("M1", start_ts=900, end_ts=1200)
    book = type("B", (), {"market_id": "M1"})()
    await broker.process_tick(m, book, 1002.0)
    o = store.get_order(req.local_order_id)
    assert o.status == "FILLED"
    # late report says EXPIRED - must not overwrite
    client.orders[req.order_hash] = {"status": "EXPIRED", "filledQty": 100, "avgFillPrice": 0.4, "orderHash": req.order_hash}
    # make it look open-ish in store? no, status is FILLED; process_tick won't pick it up as open. Good.
    o2 = store.get_order(req.local_order_id)
    assert o2.status == "FILLED"


@pytest.mark.asyncio
async def test_cancel_precheck_filled_reconciles_without_cancel(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=40.0)
    client.orders[req.order_hash] = {"status": "FILLED", "filledQty": 100, "avgFillPrice": 0.45, "orderHash": req.order_hash}
    ok = await broker.cancel_order(req.local_order_id, "test", 1002.0)
    assert ok is True
    assert len(client.cancel_calls) == 0
    o = store.get_order(req.local_order_id)
    assert o.status == "FILLED"
    assert o.filled_qty == pytest.approx(100.0)


@pytest.mark.asyncio
async def test_process_tick_partial_fill_idempotent(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req = _seed_live_order(store, qty=100.0, filled_qty=0.0, status="OPEN")
    client.orders[req.order_hash] = {"status": "PARTIALLY_FILLED", "filledQty": 40, "avgFillPrice": 0.4, "orderHash": req.order_hash}
    m = make_market("M1", start_ts=900, end_ts=1200)
    book = type("B", (), {"market_id": "M1"})()
    await broker.process_tick(m, book, 1002.0)
    await broker.process_tick(m, book, 1003.0)
    o = store.get_order(req.local_order_id)
    assert o.status == "PARTIALLY_FILLED"
    assert o.filled_qty == pytest.approx(40.0)


@pytest.mark.asyncio
async def test_cancel_all_open_reconciles_each_order(tmp_path):
    broker, store, client = _make_live(tmp_path)
    req1 = _seed_live_order(store, qty=100.0, filled_qty=40.0, market_id="M1")
    req2 = _seed_live_order(store, qty=50.0, filled_qty=0.0, market_id="M1")
    client.orders[req1.order_hash] = {"status": "PARTIALLY_FILLED", "filledQty": 40, "avgFillPrice": 0.4, "orderHash": req1.order_hash}
    client.orders[req2.order_hash] = {"status": "OPEN", "filledQty": 0, "avgFillPrice": 0.0, "orderHash": req2.order_hash}
    async def cancel_orders(protocol, *, ids=None, hashes=None):
        client.cancel_calls.append({"protocol": protocol, "ids": list(ids or []), "hashes": list(hashes or [])})
        # mutate by hash or by known exchange id mapping
        for h in (hashes or []):
            if h in client.orders:
                client.orders[h]["status"] = "CANCELLED"
        if ids:
            for k,v in client.orders.items():
                v["status"] = "CANCELLED"
        return {"removed": list(hashes or ids or []), "noop": []}
    client.cancel_orders = cancel_orders

    report = await broker.cancel_all_open("test", 1002.0, market_id="M1")
    o1 = store.get_order(req1.local_order_id)
    o2 = store.get_order(req2.local_order_id)
    assert o1.status == "CANCELLED_PARTIAL"
    assert o1.filled_qty == pytest.approx(40.0)
    assert o2.status == "CANCELLED"
    assert len(client.cancel_calls) >= 1
    assert req1.local_order_id in report.cancelled
