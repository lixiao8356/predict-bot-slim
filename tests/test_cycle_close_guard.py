from __future__ import annotations

import dataclasses

import pytest

from settlement_store import AuxStore
from state_store import Position
from tests.helpers import Clock, StubDiscovery, build_core, build_engine, make_book, make_market, make_order_request, make_settings


BASE = 1_000_000.0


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


async def _mk(tmp_path, clock: Clock, *, market=None, book=None, config: dict | None = None, dry_run: bool = True):
    settings = make_settings(tmp_path, poll_interval=0.05, dry_run=dry_run)
    core = build_core(settings, clock)
    stub = StubDiscovery(market, book)
    engine = build_engine(core, stub)
    core.engine = engine
    if config:
        await core.config_manager.update(config)
    engine._running = True
    return core, stub, engine


@pytest.mark.asyncio
async def test_partial_exit_does_not_finalize_or_advance_stair(tmp_path, clock):
    market = make_market("M-PARTIAL", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=None,
        config={
            "money_management_mode": "STAIR",
            "base_order_usdt": 10.0,
            "stair_ladder": [1.0, 2.0, 3.0],
            "stair_win_policy": "STEP_DOWN_ON_WIN",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 10.0)
    # seed aux OPEN cycle and store position with remaining shares (partial exit state)
    engine.aux.start_cycle(
        market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
        outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
        grace_seconds=0.0, cycle_base_realized=0.0,
    )
    store_pos = Position(
        market_id=market.market_id, market_title=market.title, timeframe=market.timeframe,
        outcome="YES", state="OPEN", entry_price=0.4, total_qty=2.0, remaining_qty=1.0,
        realized_pnl=0.2, end_ts=market.end_ts, opened_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z",
    )
    # fabricate a minimal order record-like object
    class _O:
        market_id = market.market_id
        purpose = "TP"
    res = engine._finalize_closed_trade(_O(), store_pos, core.config_manager.get(), clock())
    assert isinstance(res, dict)
    assert res.get("skipped_partial") is True
    assert res.get("remaining_qty") == pytest.approx(1.0)
    # no ledger row created, stair unchanged
    assert engine.aux.get_ledger(f"CLOSE:{market.market_id}:{int(round(BASE*1000))}") is None
    stair = engine.aux.get_stair_state()
    assert int(stair.get("ladder_idx") or 0) == 0


@pytest.mark.asyncio
async def test_whole_cycle_close_idempotent_and_flat_no_step(tmp_path, clock):
    market = make_market("M-FLAT", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=None,
        config={
            "money_management_mode": "STAIR",
            "base_order_usdt": 10.0,
            "stair_ladder": [1.0, 2.0, 3.0],
            "stair_win_policy": "STEP_DOWN_ON_WIN",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 10.0)
    engine.aux.start_cycle(
        market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
        outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
        grace_seconds=0.0, cycle_base_realized=0.0,
    )
    # fully closed, near-zero pnl (fee jitter) -> FLAT_NO_STEP
    store_pos = Position(
        market_id=market.market_id, market_title=market.title, timeframe=market.timeframe,
        outcome="YES", state="FLAT", entry_price=0.4, total_qty=2.0, remaining_qty=0.0,
        realized_pnl=0.000000001, end_ts=market.end_ts, opened_at="2026-01-01T00:00:00Z", updated_at="2026-01-01T00:00:00Z",
    )

    class _O:
        market_id = market.market_id
        purpose = "TP"

    res1 = engine._finalize_closed_trade(_O(), store_pos, core.config_manager.get(), clock())
    assert res1.get("applied") is True
    assert res1.get("pnl_class") == "FLAT_NO_STEP"
    assert res1.get("stair_idx_before") == 0
    assert res1.get("stair_idx_after") == 0
    assert res1.get("stair_policy") == "FLAT_HOLD"

    # second call is idempotent (no duplicate stair/ledger side effect)
    res2 = engine._finalize_closed_trade(_O(), store_pos, core.config_manager.get(), clock())
    assert res2.get("applied") is False
    assert res2.get("already_applied") is True
    stair = engine.aux.get_stair_state()
    assert int(stair.get("ladder_idx") or 0) == 0
    # only one ledger row for the cycle key
    rows = [r for r in engine.aux.list_ledger(limit=10) if r.get("market_id") == market.market_id]
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_sim_fallback_disabled_by_default_no_ledger_write(tmp_path, clock):
    market = make_market("M-SIM-NOFALLBACK", start_ts=BASE, end_ts=BASE + 10.0)
    book = make_book(market, bid=0.45, ask=0.55, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, dry_run=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            # sim_fallback_mode omitted on purpose -> default disabled
            "sim_fallback_after_grace_sec": 1.0,
            "sim_fallback_unseen_sec": 0.0,
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    _insert_store_position(core.store, market.market_id, outcome="YES", end_ts=market.end_ts)
    engine.aux.start_cycle(
        market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
        outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
        grace_seconds=0.0, cycle_base_realized=0.0,
    )
    await engine.step(BASE + 20.0)
    await engine.step(BASE + 20.0 + 120.0)
    await engine.step(BASE + 20.0 + 1900.0)
    row = engine.aux.get_position(market.market_id)
    assert row["phase"] == "PENDING_SETTLEMENT"
    assert str(row.get("close_reason") or "").upper() != "SIM_FALLBACK_LOSS"
    assert str(row.get("close_reason") or "").upper() != "SIM_FALLBACK_MID"
    assert engine.aux.list_ledger(limit=10) == []


@pytest.mark.asyncio
async def test_sim_short_fallback_settles_and_advances_stair(tmp_path, clock):
    market = make_market("M-SIM-FB", start_ts=BASE, end_ts=BASE + 10.0)
    book = make_book(market, bid=0.45, ask=0.55, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, dry_run=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            "sim_fallback_mode": "loss",
            "sim_fallback_after_grace_sec": 60.0,
            "sim_fallback_unseen_sec": 10.0,
            "money_management_mode": "STAIR",
            "base_order_usdt": 10.0,
            "stair_ladder": [1.0, 2.0, 3.0],
            "stair_win_policy": "STEP_DOWN_ON_WIN",
            "max_daily_loss_usdt": 999.0,
        },
    )
    clock.set(BASE + 20.0)
    _insert_store_position(core.store, market.market_id, outcome="YES", end_ts=market.end_ts)
    engine.aux.start_cycle(
        market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
        outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
        grace_seconds=0.0, cycle_base_realized=0.0,
    )
    # before short threshold: should remain pending polling
    await engine.step(BASE + 20.0)
    row = engine.aux.get_position(market.market_id)
    assert row["phase"] == "PENDING_SETTLEMENT"

    # after short threshold: explicit SIM fallback settles and stair advances
    await engine.step(BASE + 20.0 + 120.0)
    row2 = engine.aux.get_position(market.market_id)
    assert row2["phase"] == "SETTLED"
    assert str(row2.get("close_reason") or "").upper() == "SIM_FALLBACK_LOSS"
    stair = engine.aux.get_stair_state()
    assert int(stair.get("ladder_idx") or 0) == 1
    ledger = [r for r in engine.aux.list_ledger(limit=10) if r.get("market_id") == market.market_id]
    assert len(ledger) == 1
    assert str(ledger[0].get("close_reason") or "").upper() == "SIM_FALLBACK_LOSS"


@pytest.mark.asyncio
async def test_live_long_window_unresolved_not_short_fallback(tmp_path, clock):
    market = make_market("M-LIVE-UNRES", start_ts=BASE, end_ts=BASE + 10.0)
    book = make_book(market, bid=0.45, ask=0.55, ts=BASE + 20.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, dry_run=True,
        config={
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 0.0,
            "sim_fallback_after_grace_sec": 1.0,
            "sim_fallback_unseen_sec": 0.0,
            "money_management_mode": "STAIR",
            "base_order_usdt": 10.0,
            "stair_ladder": [1.0, 2.0, 3.0],
            "stair_win_policy": "STEP_DOWN_ON_WIN",
            "max_daily_loss_usdt": 999.0,
        },
    )
    # force LIVE-like context (no SIM/DRY_RUN fallback)
    engine.trading_mode = "LIVE"
    engine.settings = dataclasses.replace(engine.settings, dry_run=False)

    async def _no_outcome(*args, **kwargs):
        return None, "no_official_result"

    engine._resolve_settlement_outcome = _no_outcome  # type: ignore[method-assign]

    clock.set(BASE + 20.0)
    _insert_store_position(core.store, market.market_id, outcome="YES", end_ts=market.end_ts)
    engine.aux.start_cycle(
        market=market, market_id=market.market_id, title=market.title, timeframe=market.timeframe,
        outcome="YES", entry_price=0.40, qty=2.0, end_ts=market.end_ts, now=BASE,
        grace_seconds=0.0, cycle_base_realized=0.0,
    )
    # short SIM threshold would have passed, but LIVE must NOT take SIM fallback
    await engine.step(BASE + 20.0)
    await engine.step(BASE + 20.0 + 120.0)
    row = engine.aux.get_position(market.market_id)
    assert row["phase"] == "PENDING_SETTLEMENT"
    assert str(row.get("close_reason") or "").upper() != "SIM_FALLBACK_LOSS"
    assert str(row.get("close_reason") or "").upper() != "SIM_FALLBACK"
    # stair should not advance
    stair = engine.aux.get_stair_state()
    assert int(stair.get("ladder_idx") or 0) == 0
    assert engine.aux.list_ledger(limit=10) == []
