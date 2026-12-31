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


@pytest.mark.asyncio
async def test_auto_entry_reject_cooldown_and_backoff(tmp_path, clock):
    market = make_market("M-REJECT", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.26, ask=0.27, ts=BASE + 30.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, book=book, running=True,
        config={
            "entry_window_ratio": 0.5,
            "max_entry_price": 0.45,
            "min_depth_usdt": 1.0,
            "max_daily_loss_usdt": 999.0,
            "money_management_mode": "FLAT",
            "base_order_usdt": 5.0,
            "order_usdt": 5.0,
            # Keep legacy outcome-streak path for this cooldown test (kline streak is tested separately).
            "streak_enabled": False,
        },
    )
    # force an entry decision by making streak takeover deterministic
    engine._streak_cfg["enabled"] = True
    engine._streak_cfg["discount_ticks"] = 0
    engine._streak_state = {"streak": 1, "last_market_id": "prev", "last_outcome": "YES", "last_resolved_direction": "UP"}

    calls = {"n": 0}

    async def fake_submit(request, market_, book_, now):
        calls["n"] += 1
        class R:
            accepted = False
            message = "risk_rejected"
            fill = None
        return R()

    engine.broker.submit = fake_submit  # type: ignore[assignment]

    clock.set(BASE + 30.0)
    await engine.step(BASE + 30.0)  # first reject
    assert calls["n"] == 1
    await engine.step(BASE + 31.0)  # should be cooled down
    assert calls["n"] == 1
    await engine.step(BASE + 61.0)  # after 30s cooldown may retry
    assert calls["n"] == 2


def test_frontend_full_mode_and_contract_markers():
    html = open('static/index.html', 'r', encoding='utf-8').read()
    assert '全仓止盈 / 全仓止损 / 到期自动结算' in html
    # split TP/SL controls must not be shown in main panel
    assert 'SPLIT · 分批止盈（已停用）' not in html
    assert 'data-seg="exit_mode"' not in html
    # 30-key compat fields remain in hidden compat container
    assert 'id="exitCompatHidden"' in html
    assert 'data-key="exit_mode"' in html
    assert 'data-key="tp1_ratio"' in html
    assert 'data-key="tp2_price"' in html
    assert 'data-key="tp1_price"' in html
    assert 'id="cancelAllBtn"' in html
    assert 'cancel-one-btn' in html
