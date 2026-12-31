from __future__ import annotations

import pytest

from tests.helpers import Clock, StubDiscovery, build_core, build_engine, make_book, make_market, make_settings


BASE = 1_000_000.0


async def _mk(tmp_path, clock: Clock, *, market=None, book=None, running=True, config=None):
    settings = make_settings(tmp_path, poll_interval=0.05)
    core = build_core(settings, clock)
    base_cfg = {"streak_enabled": False}
    if config:
        base_cfg.update(config)
    await core.config_manager.update(base_cfg)
    market = market or make_market("M-FULL", start_ts=clock.value, end_ts=clock.value + 300.0)
    book = book or make_book(market, bid=0.26, ask=0.30, ts=clock.value)
    stub = StubDiscovery(market, book)
    engine = build_engine(core, stub, clock=clock)
    if running:
        assert await engine.set_running(True, clock.value) is True
    return core, stub, engine, market


@pytest.mark.asyncio
async def test_full_take_profit_closes_all_remaining(tmp_path, clock):
    market = make_market("M-TPFULL", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine, market = await _mk(tmp_path, clock, market=market)
    store = core.store

    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "OPEN" and pos.remaining_qty == pytest.approx(18.51)

    stub.book = make_book(market, bid=0.45, ask=0.47, ts=BASE + 120.0)
    await engine.step(BASE + 120.0)
    pos2 = store.get_position(market.market_id)
    assert pos2.state == "FLAT"
    assert pos2.remaining_qty == 0.0
    sells = [o for o in store.list_orders() if o.side == "SELL" and o.purpose == "TP"]
    assert len(sells) == 1
    assert sells[0].qty == pytest.approx(18.51)
    assert sells[0].status == "FILLED"


@pytest.mark.asyncio
async def test_full_stop_loss_closes_all_remaining(tmp_path, clock):
    market = make_market("M-SLFULL", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine, market = await _mk(tmp_path, clock, market=market)
    store = core.store

    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    # enter 5m stop window (last 60s) and bid <= stop_price
    stub.book = make_book(market, bid=0.19, ask=0.21, ts=BASE + 250.0)
    await engine.step(BASE + 250.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "FLAT"
    assert pos.remaining_qty == 0.0
    stops = [o for o in store.list_orders() if o.side == "SELL" and o.purpose == "STOP"]
    assert len(stops) == 1
    assert stops[0].qty == pytest.approx(18.51)
    assert stops[0].status == "FILLED"


@pytest.mark.asyncio
async def test_exit_failure_keeps_position_and_can_retry(tmp_path, clock):
    market = make_market("M-EXITFAIL", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine, market = await _mk(tmp_path, clock, market=market)
    store = core.store

    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    orig_submit = engine.broker.submit

    async def fail_sell(request, market_, book_, now):
        if request.side == "SELL":
            class R:
                accepted = False
                message = "simulated_sell_fail"
                fill = None
            return R()
        return await orig_submit(request, market_, book_, now)

    engine.broker.submit = fail_sell  # type: ignore[assignment]
    stub.book = make_book(market, bid=0.45, ask=0.47, ts=BASE + 120.0)
    await engine.step(BASE + 120.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "OPEN"
    assert pos.remaining_qty == pytest.approx(18.51)

    engine.broker.submit = orig_submit  # type: ignore[assignment]
    await engine.step(BASE + 121.0)
    pos2 = store.get_position(market.market_id)
    assert pos2.state == "FLAT"
    assert pos2.remaining_qty == 0.0


@pytest.mark.asyncio
async def test_restart_recovers_open_position_and_exits(tmp_path, clock):
    market = make_market("M-RESTART", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine, market = await _mk(tmp_path, clock, market=market)
    store = core.store

    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    settings = make_settings(tmp_path, poll_interval=0.05)
    core2 = build_core(settings, clock)
    await core2.config_manager.update({"streak_enabled": False})
    stub2 = StubDiscovery(market, make_book(market, bid=0.45, ask=0.47, ts=BASE + 130.0))
    engine2 = build_engine(core2, stub2, clock=clock)
    assert await engine2.set_running(True, BASE + 130.0) is True
    await engine2.step(BASE + 130.0)

    pos = core2.store.get_position(market.market_id)
    assert pos.state == "FLAT"
    assert pos.remaining_qty == 0.0


@pytest.mark.asyncio
async def test_no_duplicate_exit_orders_when_open_exit_exists(tmp_path, clock):
    market = make_market("M-NODUP", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine, market = await _mk(tmp_path, clock, market=market)
    store = core.store

    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    async def pending_sell(request, market_, book_, now):
        if request.side == "SELL":
            core.store.create_order(request, now, status="OPEN", exchange_order_hash=request.order_hash, exchange_order_id=f"paper-{request.local_order_id}", dry_run=True)
            class R:
                accepted = True
                message = "open"
                fill = None
                exchange_order_hash = request.order_hash
                exchange_order_id = f"paper-{request.local_order_id}"
            return R()
        class R2:
            accepted = False
            message = "unexpected"
            fill = None
        return R2()

    engine.broker.submit = pending_sell  # type: ignore[assignment]
    stub.book = make_book(market, bid=0.45, ask=0.47, ts=BASE + 120.0)
    await engine.step(BASE + 120.0)
    open_sells_1 = [o for o in store.list_open_orders(market.market_id) if o.side == "SELL"]
    assert len(open_sells_1) == 1

    await engine.step(BASE + 121.0)
    open_sells_2 = [o for o in store.list_open_orders(market.market_id) if o.side == "SELL"]
    assert len(open_sells_2) == 1
