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


def _insert_store_position(store, market_id: str, *, state: str = "OPEN", outcome: str = "YES", entry_price: float = 0.4, total_qty: float = 2.0, remaining_qty: float = 2.0, realized_pnl: float = 0.0, end_ts: float = BASE + 10.0):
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
async def test_pending_settlement_polls_before_marking_unresolved(tmp_path, clock):
    market = make_market("M-POLL", start_ts=BASE, end_ts=BASE + 10.0)
    # no resolvable outcome (mid price, not extreme)
    book = make_book(market, bid=0.45, ask=0.55, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            "entry_window_ratio": 0.5,
            "max_entry_price": 0.45,
            "min_depth_usdt": 1.0,
            "money_management_mode": "FLAT",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    _insert_store_position(core.store, market.market_id, end_ts=market.end_ts)
    engine.aux.start_cycle(market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
                           outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
                           grace_seconds=0.0, cycle_base_realized=0.0)
    # first pass: should be pending polling, not unresolved red
    await engine.step(BASE + 20.0)
    row = engine.aux.get_position(market.market_id)
    assert row is not None
    assert row["phase"] == "PENDING_SETTLEMENT"
    assert (row.get("close_reason") or "") != "EXPIRED_UNRESOLVED"

    # after long threshold and seen-unresolved window: default sim_fallback_mode=disabled
    # must NOT fabricate a full-loss ledger entry; it should remain unresolved (no fake PnL write).
    clock.set(BASE + 20.0 + 1900.0)
    await engine.step(BASE + 20.0 + 1900.0)
    row2 = engine.aux.get_position(market.market_id)
    assert row2 is not None
    assert row2["phase"] == "PENDING_SETTLEMENT"
    assert str(row2.get("close_reason") or "").upper() == "EXPIRED_UNRESOLVED"
    assert engine.aux.list_ledger(limit=10) == []


@pytest.mark.asyncio
async def test_resolved_field_mapping_settles_idempotently(tmp_path, clock):
    # market raw contains resolved/winner style fields -> should map
    market = make_market("M-RESOLVED", start_ts=BASE, end_ts=BASE + 10.0)
    market.raw["status"] = "RESOLVED"
    market.raw["winner"] = "YES"
    book = make_book(market, bid=0.45, ask=0.55, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            "entry_window_ratio": 0.5,
            "max_entry_price": 0.45,
            "min_depth_usdt": 1.0,
            "money_management_mode": "FLAT",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    _insert_store_position(core.store, market.market_id, end_ts=market.end_ts)
    engine.aux.start_cycle(market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
                           outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
                           grace_seconds=0.0, cycle_base_realized=0.0)
    await engine.step(BASE + 20.0)
    row = engine.aux.get_position(market.market_id)
    assert row is not None
    assert row["phase"] == "SETTLED"
    assert row["outcome_result"] == "YES"
    k = row["settlement_key"]
    pnl = float(row["net_pnl"])
    await engine.step(BASE + 21.0)
    row2 = engine.aux.get_position(market.market_id)
    assert row2["settlement_key"] == k
    assert float(row2["net_pnl"]) == pnl


def test_frontend_position_card_is_compact():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert '当期/最新活跃仓位' in html
    assert '历史仓位' in html and ('details' in html.lower())
    # compact / fold markers
    assert ('details' in html.lower() or 'toggleSettlementRows' in html)
    assert '已结算（K线）' in html
    assert '待结算（轮询中）' in html
    assert 'id="cancelAllBtn"' in html
    assert 'cancel-one-btn' in html
