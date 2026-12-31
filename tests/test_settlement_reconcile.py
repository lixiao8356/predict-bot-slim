from __future__ import annotations

import pytest

from tests.helpers import Clock, StubDiscovery, build_core, build_engine, make_book, make_market, make_settings


BASE = 1_000_000.0


async def _mk(tmp_path, clock: Clock, *, market=None, book=None, running: bool = True, config: dict | None = None):
    settings = make_settings(tmp_path, poll_interval=0.05)
    core = build_core(settings, clock)
    stub = StubDiscovery(market, book)
    engine = build_engine(core, stub)
    core.engine = engine
    if config:
        await core.config_manager.update(config)
    engine._running = running
    return core, stub, engine


def _insert_store_position(store, market_id: str, *, state: str = "OPEN", outcome: str = "YES", entry_price: float = 0.4, total_qty: float = 10.0, remaining_qty: float = 10.0, realized_pnl: float = 0.0, end_ts: float = BASE + 10.0):
    now = "2026-01-01T00:00:00Z"
    store._conn.execute(
        """
        INSERT OR REPLACE INTO positions
        (market_id, market_title, timeframe, outcome, state, entry_price, total_qty, remaining_qty, realized_pnl, end_ts, opened_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (market_id, "T", "5m", outcome, state, float(entry_price), float(total_qty), float(remaining_qty), float(realized_pnl), float(end_ts), now, now),
    )
    store._conn.commit()


@pytest.mark.asyncio
async def test_expired_open_position_moves_to_pending_and_settles_idempotent(tmp_path, clock):
    market = make_market("M-EXPIRED-OPEN", start_ts=BASE, end_ts=BASE + 10.0)
    book = make_book(market, bid=0.99, ask=1.0, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            "entry_window_ratio": 0.5,
            "max_entry_price": 0.45,
            "min_depth_usdt": 1.0,
            "order_usdt": 5.0,
            "base_order_usdt": 5.0,
            "money_management_mode": "FLAT",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    # store position still OPEN (expired)
    _insert_store_position(core.store, market.market_id, state="OPEN", outcome="YES", entry_price=0.40, total_qty=2.0, remaining_qty=2.0, realized_pnl=0.0, end_ts=market.end_ts)
    # aux OPEN row (expired)
    engine.aux.start_cycle(
        market=market,
        market_id=market.market_id,
        title=market.title,
        timeframe=market.timeframe,
        outcome="YES",
        entry_price=0.40,
        qty=2.0,
        end_ts=market.end_ts,
        now=BASE,
        grace_seconds=0.0,
        cycle_base_realized=0.0,
    )

    await engine.step(BASE + 20.0)
    await engine.step(BASE + 21.0)

    row = engine.aux.get_position("M-EXPIRED-OPEN")
    assert row is not None
    assert row["phase"] == "SETTLED"
    assert row["outcome_result"] == "YES"
    assert row["settlement_key"]
    net1 = float(row["net_pnl"])

    # idempotent: no duplicate pnl / no duplicate ledger effect
    ledger_before = engine.aux.list_ledger(limit=50)
    pnl_before = float(core.store.get_daily_stats(BASE + 21.0).realized_pnl)
    await engine.step(BASE + 22.0)
    row3 = engine.aux.get_position("M-EXPIRED-OPEN")
    ledger_after = engine.aux.list_ledger(limit=50)
    pnl_after = float(core.store.get_daily_stats(BASE + 22.0).realized_pnl)
    assert row3["phase"] == "SETTLED"
    assert float(row3["net_pnl"]) == net1
    assert len(ledger_after) == len(ledger_before)
    assert pnl_after == pnl_before


@pytest.mark.asyncio
async def test_expired_tp1_done_remaining_settles_without_double_count(tmp_path, clock):
    # TP1_DONE in state_store means remaining qty reduced and some realized pnl already booked.
    # Aux still OPEN with remaining qty only; settlement must settle remaining only.
    market = make_market("M-TP1-EXPIRE", start_ts=BASE, end_ts=BASE + 10.0)
    book = make_book(market, bid=0.99, ask=1.0, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=True,
        config={
            "exit_policy": "AUTO_TP_SL",
            "settlement_grace_seconds": 0.0,
            "entry_window_ratio": 0.5,
            "max_entry_price": 0.45,
            "min_depth_usdt": 1.0,
            "money_management_mode": "FLAT",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    # store shows TP1_DONE with 5 shares remaining, 1.0 USDT realized already
    _insert_store_position(core.store, "M-TP1-EXPIRE", state="TP1_DONE", outcome="YES", entry_price=0.40, total_qty=10.0, remaining_qty=5.0, realized_pnl=1.0, end_ts=market.end_ts)
    # aux tracks remaining 5 shares; cycle_base_realized captures realized before settlement cycle close
    engine.aux.start_cycle(
        market=market,
        market_id="M-TP1-EXPIRE",
        title=market.title,
        timeframe=market.timeframe,
        outcome="YES",
        entry_price=0.40,
        qty=10.0,
        end_ts=market.end_ts,
        now=BASE,
        grace_seconds=0.0,
        cycle_base_realized=0.0,
    )
    engine.aux.update_remaining("M-TP1-EXPIRE", 5.0, BASE + 5.0)

    await engine.step(BASE + 20.0)
    await engine.step(BASE + 21.0)

    aux = engine.aux.get_position("M-TP1-EXPIRE")
    assert aux is not None
    assert aux["phase"] == "SETTLED"
    assert float(aux["remaining_qty"]) == 0.0
    # remaining 5 shares won at 1.0 payout vs 0.4 entry => net 3.0 for remaining
    assert float(aux["net_pnl"]) == pytest.approx(3.0, abs=1e-6)

    # idempotent no double apply
    ledger_before = engine.aux.list_ledger(limit=50)
    await engine.step(BASE + 22.0)
    ledger_after = engine.aux.list_ledger(limit=50)
    aux2 = engine.aux.get_position("M-TP1-EXPIRE")
    assert len(ledger_after) == len(ledger_before)
    assert float(aux2["net_pnl"]) == pytest.approx(3.0, abs=1e-6)


@pytest.mark.asyncio
async def test_stale_pending_manual_request_is_cleared_without_changing_position(tmp_path, clock):
    market = make_market("M-STALE-MANUAL", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.40, ask=0.41, ts=BASE)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=False,
        config={"exit_policy": "AUTO_TP_SL", "max_daily_loss_usdt": 999.0, "entry_window_ratio": 0.5, "max_entry_price": 0.45, "min_depth_usdt": 1.0},
    )
    _insert_store_position(core.store, "M-STALE-MANUAL", state="OPEN", outcome="YES", entry_price=0.40, total_qty=2.0, remaining_qty=2.0, realized_pnl=0.0, end_ts=market.end_ts)
    engine.aux.start_cycle(
        market=market,
        market_id="M-STALE-MANUAL",
        title=market.title,
        timeframe=market.timeframe,
        outcome="YES",
        entry_price=0.40,
        qty=2.0,
        end_ts=market.end_ts,
        now=BASE,
        grace_seconds=0.0,
        cycle_base_realized=0.0,
    )

    engine.aux.set_pending_manual_request("M-STALE-MANUAL", "hung-req")
    engine.aux._conn.execute("UPDATE settlement_positions SET updated_at=? WHERE market_id=?", (BASE + 10.0, "M-STALE-MANUAL"))
    engine.aux._conn.commit()

    engine._reconcile_flat_positions(BASE + 200.0, core.config_manager.get())
    row = engine.aux.get_position("M-STALE-MANUAL")
    assert row is not None
    assert row["pending_manual_request_id"] is None

    pos_after = core.store.get_position("M-STALE-MANUAL")
    assert pos_after is not None
    assert pos_after.state == "OPEN"
    assert float(pos_after.remaining_qty) == pytest.approx(2.0, abs=1e-6)


def test_frontend_contains_distinct_settlement_labels():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert '历史未回写（需人工确认）' in html
    assert ('TP1_DONE' in html and ('历史兼容仓位' in html or '全仓已退出/结算' in html or '待结算' in html))
    assert ('持仓中' in html)
    assert ('已结算' in html)
    assert 'id="cancelAllBtn"' in html
    assert 'cancel-one-btn' in html
