from __future__ import annotations

import pytest

from tests.helpers import Clock, StubDiscovery, build_core, build_engine, make_book, make_market, make_settings

BASE = 1_000_000.0


def _mk(tmp_path, clock):
    settings = make_settings(tmp_path, dry_run=True)
    core = build_core(settings, clock)
    market = make_market("M-DUMMY", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.45, ask=0.48, ts=BASE + 30.0)
    stub = StubDiscovery(market, book)
    engine = build_engine(core, stub, clock=clock)
    return core, engine


def _insert_aux_position(aux, *, market_id: str, outcome: str, entry_price: float, qty: float, remaining_qty: float, end_ts: float):
    cols = [r[1] for r in aux._conn.execute("PRAGMA table_info(settlement_positions)").fetchall()]
    row = {
        "market_id": market_id,
        "market_title": market_id,
        "timeframe": "5m",
        "outcome": outcome,
        "phase": "PENDING_SETTLEMENT",
        "entry_price": float(entry_price),
        "original_qty": float(qty),
        "remaining_qty": float(remaining_qty),
        "cycle_base_realized": 0.0,
        "end_ts": float(end_ts),
        "opened_at": float(BASE + 10.0),
        "grace_seconds": 20.0,
        "settlement_key": None,
        "outcome_result": None,
        "payout": None,
        "net_pnl": None,
        "close_reason": "EXPIRED_UNRESOLVED",
        "resolved_at": None,
        "updated_at": float(BASE + 301.0),
        "created_at": float(BASE + 10.0),
        "pending_manual_request_id": None,
    }
    use = [c for c in cols if c in row]
    sql = f"INSERT OR REPLACE INTO settlement_positions ({', '.join(use)}) VALUES ({', '.join(['?']*len(use))})"
    aux._conn.execute(sql, [row[c] for c in use])
    aux._conn.commit()


def _insert_store_position(store, market_id: str, *, title: str = "T", state: str = "OPEN", outcome: str = "YES", entry_price: float = 0.4, total_qty: float = 10.0, remaining_qty: float = 10.0, realized_pnl: float = 0.0, end_ts: float = BASE + 10.0):
    now = "2026-01-01T00:00:00Z"
    store._conn.execute(
        """
        INSERT OR REPLACE INTO positions
        (market_id, market_title, timeframe, outcome, state, entry_price, total_qty, remaining_qty, realized_pnl, end_ts, opened_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (market_id, title, "5m", outcome, state, float(entry_price), float(total_qty), float(remaining_qty), float(realized_pnl), float(end_ts), now, now),
    )
    store._conn.commit()


@pytest.mark.asyncio
async def test_sim_estimate_pnl_for_unresolved_expired_position(tmp_path, clock):
    core, engine = _mk(tmp_path, clock)
    clock.set(BASE + 400.0)

    market = make_market("M-SIM-EST", start_ts=BASE, end_ts=BASE + 300.0)
    _insert_store_position(core.store, market.market_id, title=market.title, state="OPEN", outcome="YES", entry_price=0.42, total_qty=10.0, remaining_qty=10.0, realized_pnl=0.0, end_ts=market.end_ts)
    _insert_aux_position(engine.aux, market_id='M-SIM-EST', outcome='YES', entry_price=0.42, qty=10.0, remaining_qty=10.0, end_ts=BASE + 300.0)

    snap = engine.snapshot()
    pos = next(p for p in snap["positions"] if p["market_id"] == market.market_id)
    est = pos["sim_estimate"]
    assert est["eligible"] is True
    assert est["display_as_terminal_estimate"] is True
    assert est["is_reference_only"] is False
    assert est["qty"] == pytest.approx(10.0)
    assert est["win_pnl_total"] == pytest.approx((1.0 - 0.42) * 10.0)
    assert est["lose_pnl_total"] == pytest.approx((-0.42) * 10.0)
    assert pos["lifecycle_state"] == "PENDING_SETTLEMENT"
    assert pos["close_reason"] == "EXPIRED_UNRESOLVED"
    assert snap["daily"]["realized_pnl"] == pytest.approx(0.0)
    assert snap["sim_reconciliation"]["is_reference_only"] is False
    assert snap["sim_reconciliation"]["count"] == 1


@pytest.mark.asyncio
async def test_sim_estimate_tp1_done_residual_uses_remaining_and_adds_realized(tmp_path, clock):
    core, engine = _mk(tmp_path, clock)
    clock.set(BASE + 400.0)

    market = make_market("M-TP1-RES", start_ts=BASE, end_ts=BASE + 300.0)
    _insert_store_position(core.store, market.market_id, title=market.title, state="TP1_DONE", outcome="YES", entry_price=0.40, total_qty=10.0, remaining_qty=4.0, realized_pnl=1.2, end_ts=market.end_ts)
    _insert_aux_position(engine.aux, market_id='M-TP1-RES', outcome='YES', entry_price=0.4, qty=10.0, remaining_qty=4.0, end_ts=BASE + 300.0)

    snap = engine.snapshot()
    pos = next(p for p in snap["positions"] if p["market_id"] == market.market_id)
    est = pos["sim_estimate"]
    assert est["qty"] == pytest.approx(4.0)
    assert est["qty_basis"] == "remaining_qty"
    assert est["win_pnl_total"] == pytest.approx((1.0 - 0.40) * 4.0 + 1.2)
    assert est["lose_pnl_total"] == pytest.approx((-0.40) * 4.0 + 1.2)
    assert est["realized_pnl_already_booked"] == pytest.approx(1.2)
    assert snap["daily"]["realized_pnl"] == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_live_mode_estimate_is_reference_only_and_does_not_change_phase(tmp_path, clock):
    core, engine = _mk(tmp_path, clock)
    # View-only flag for logic; no live broker instantiated.
    engine.trading_mode = "LIVE"
    try:
        object.__setattr__(engine.settings, "dry_run", False)
    except Exception:
        from dataclasses import replace
        engine.settings = replace(engine.settings, dry_run=False)
    clock.set(BASE + 400.0)

    market = make_market("M-LIVE-REF", start_ts=BASE, end_ts=BASE + 300.0)
    _insert_store_position(core.store, market.market_id, title=market.title, state="OPEN", outcome="YES", entry_price=0.50, total_qty=10.0, remaining_qty=10.0, realized_pnl=0.0, end_ts=market.end_ts)
    _insert_aux_position(engine.aux, market_id='M-LIVE-REF', outcome='YES', entry_price=0.5, qty=10.0, remaining_qty=10.0, end_ts=BASE + 300.0)

    snap = engine.snapshot()
    pos = next(p for p in snap["positions"] if p["market_id"] == market.market_id)
    assert pos["lifecycle_state"] == "PENDING_SETTLEMENT"
    assert pos["close_reason"] == "EXPIRED_UNRESOLVED"
    est = pos["sim_estimate"]
    assert est["is_reference_only"] is True
    assert est["display_as_terminal_estimate"] is False
    assert "estimated_pnl_ref" in pos
    assert "sim_estimated_pnl_win" not in pos
    assert snap["sim_reconciliation"]["is_reference_only"] is True
    assert snap["daily"]["realized_pnl"] == pytest.approx(0.0)


def test_frontend_has_null_guards_and_sim_reconcile_view():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert 'function safeRender(name, fn)' in html
    assert "warnDomOnce(" in html
    assert "if (wrap) wrap.innerHTML = html" in html
    assert "模拟估算结算 / 对账视图（参考）" in html
    assert "SIM_EST" in html
    assert "EST_REF" in html
    assert 'id="statusExecMode" style="display:none"' in html
