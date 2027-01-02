from __future__ import annotations

import asyncio
import math
from typing import Any

import pytest

from models import BookLevel, OrderBook, SideBook
from tests.helpers import (
    Clock,
    StubDiscovery,
    build_core,
    build_engine,
    make_book,
    make_market,
    make_order_request,
    make_settings,
)

BASE = 1_000_000.0


async def _mk(
    tmp_path,
    clock: Clock,
    *,
    market=None,
    book=None,
    running: bool = True,
    config: dict[str, Any] | None = None,
    settings_options: dict[str, Any] | None = None,
):
    settings = make_settings(tmp_path, poll_interval=0.05, **(settings_options or {}))
    core = build_core(settings, clock)
    # Most legacy engine tests exercise price/TP/SL mechanics; disable kline streak by default
    # so they don't depend on external kline data. Streak-specific tests set it explicitly.
    base_cfg: dict[str, Any] = {"streak_enabled": False}
    if config:
        base_cfg.update(config)
    await core.config_manager.update(base_cfg)
    market = market or make_market("M-1", start_ts=clock.value, end_ts=clock.value + 300.0)
    book = book or make_book(market, bid=0.26, ask=0.30, ts=clock.value)
    stub = StubDiscovery(market, book)
    engine = build_engine(core, stub, clock=clock)
    if running:
        assert await engine.set_running(True, clock.value) is True
    return core, stub, engine


def _open_entries(core, market_id: str | None = None):
    return core.store.list_open_orders(market_id, purpose="ENTRY", side="BUY")


async def test_entry_allowed_at_exact_half_ratio_maker_fill_and_snapshot(tmp_path, clock):
    market = make_market("M-ENTRY", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.26, ask=0.30, ask_size=150.0, ts=BASE)
    core, stub, engine = await _mk(tmp_path, clock, market=market, book=book)
    store = core.store

    # 恰好 ratio == 0.5：仍属于允许建仓窗口（<= entry_window_ratio）
    await engine.step(BASE + 150.0)
    orders = store.list_orders()
    assert len(orders) == 1
    order = orders[0]
    assert order.status == "OPEN" and order.side == "BUY" and order.purpose == "ENTRY"
    assert order.outcome == "YES" and order.price == 0.27 and order.qty == 18.51
    assert order.notional_usdt == pytest.approx(4.9977)
    # 限价 = min(卖一 0.30 - tick 0.01, 上限 0.32, 买一 0.26 + tick 0.01) = 0.27
    assert order.is_post_only is True and order.protocol == "PREDICT" and order.dry_run is True
    assert order.exchange_order_id == f"paper-{order.local_order_id}"
    assert order.exchange_order_hash and order.exchange_order_hash.startswith("0x")
    assert order.raw["exchange_path"] == "/v2/orders"
    assert order.raw["is_post_only"] is True
    # Maker 只挂单，不立即成交
    assert store.get_position(market.market_id).state == "FLAT"
    assert order.status == "OPEN"
    assert "已挂 Maker 入场买单" in engine.last_reason
    assert store.get_daily_stats(BASE + 150).trades == 0

    # 停止自动交易前的快照字段检查（尚未成交）
    clock.set(BASE + 150.0)
    snap = engine.snapshot()
    expected_top = {
        "server_time",
        "server_time_iso",
        "running",
        "dry_run",
        "mode",
        "mode_label",
        "data_source",
        "data_source_label",
        "feed_error",
        "fallback_reason",
        "api_base",
        "api_key_configured",
        "config",
        "config_meta",
        "market",
        "timeline",
        "orderbook",
        "breakeven",
        "position",
        "positions",
        "orders",
        "pnl_log",
        "daily",
        "daily_history",
        "breaker",
        "auth",
        "last_reason",
        "logs",
        "stats",
    }
    assert expected_top.issubset(snap.keys())
    assert snap["running"] is True and snap["dry_run"] is True and snap["mode"] == "DRY_RUN"
    assert snap["data_source"] == "synthetic" and snap["api_key_configured"] is False
    assert snap["market"]["market_id"] == "M-ENTRY" and snap["market"]["timeframe"] == "5m"
    assert snap["config"]["max_entry_price"] == 0.32 and snap["config"]["effective_stop_minutes"] == 1.0
    assert snap["config_meta"]["loaded_from_runtime"] is True
    tl = snap["timeline"]
    assert tl["valid"] is True and tl["start_ts"] == BASE and tl["end_ts"] == BASE + 300.0
    assert tl["elapsed_ratio"] == pytest.approx(0.5) and tl["progress_ratio"] == pytest.approx(0.5)
    assert tl["in_entry_window"] is True and tl["in_stop_window"] is False
    assert tl["entry_end_ratio"] == 0.5 and tl["stop_start_ratio"] == pytest.approx(0.8)
    assert tl["stop_zone_seconds"] == 60.0 and tl["stop_zone_minutes"] == 1.0
    assert tl["overlap"] is False and tl["zones"][2]["key"] == "stop"
    # 恰好 0.5 时 phase 仍为 entry（允许建仓）；活动段指针在边界上归入 manage
    assert tl["phase"] == "entry" and [s["key"] for s in tl["segments"]] == ["entry", "manage", "stop"]

    ob = snap["orderbook"]
    assert ob["market_id"] == "M-ENTRY" and ob["source"] == "synthetic"
    assert ob["yes"]["best_ask"]["price"] == 0.30 and ob["yes"]["best_bid"]["price"] == 0.26
    assert ob["yes"]["asks"][0]["notional"] == pytest.approx(45.0)
    assert ob["no"]["best_ask"]["price"] == 0.74 and ob["no"]["best_bid"]["price"] == 0.70
    be = snap["breakeven"]
    assert be["cheapest"] == "YES" and be["cheapest_ask"] == 0.30 and be["cheapest_breakeven_pct"] == 30.0
    assert be["yes"]["eligible"] is True and be["yes"]["meets_price"] is True and be["yes"]["meets_depth"] is True
    assert be["yes"]["depth_usdt"] == pytest.approx(45.0) and be["yes"]["discount_pct"] == 70.0
    assert be["no"]["eligible"] is False and be["no"]["meets_price"] is False
    assert be["position"] is None and be["max_entry_breakeven_pct"] == 32.0
    assert snap["position"] is None and snap["positions"] == []
    assert snap["orders"][0]["status"] == "OPEN" and snap["orders"][0]["is_post_only"] is True
    assert snap["pnl_log"] == []
    assert snap["daily"]["trades"] == 0 and snap["daily"]["loss_used_usdt"] == 0.0
    assert snap["daily"]["buffer_usdt"] == pytest.approx(20.0)
    assert snap["breaker"]["active"] is False and snap["breaker"]["latched"] is False
    assert snap["auth"]["mode"] == "DRY_RUN" and snap["auth"]["skipped"] is True
    assert snap["stats"]["open_orders"] == 1 and snap["stats"]["active_positions"] == 0
    assert snap["logs"] and snap["logs"][-1]["message"].startswith("折价触发")
    assert "isPostOnly=True" in snap["logs"][-1]["message"]

    # 下一 tick 卖一回落至 0.27 <= 限价：影子盘 Maker 按挂单限价整单成交
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 151.0)
    await engine.step(BASE + 151.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "OPEN" and pos.outcome == "YES" and pos.entry_price == 0.27
    assert pos.total_qty == pytest.approx(18.51) and pos.remaining_qty == pytest.approx(18.51)
    assert pos.opened_at is not None and pos.realized_pnl == 0.0
    filled = store.get_order(order.local_order_id)
    assert filled.status == "FILLED" and filled.avg_fill_price == 0.27 and filled.filled_qty == pytest.approx(18.51)
    assert store.get_daily_stats(BASE + 151).trades == 1
    assert _open_entries(core) == []
    assert any("入场成交" in log["message"] for log in engine.logs)

    clock.set(BASE + 151.0)
    snap2 = engine.snapshot()
    assert snap2["position"]["state"] == "OPEN" and snap2["position"]["is_current"] is True
    assert snap2["position"]["outcome"] == "YES" and snap2["position"]["entry_price"] == 0.27
    assert snap2["position"]["current_bid"] == 0.23
    assert snap2["position"]["unrealized_pnl"] == pytest.approx((0.23 - 0.27) * 18.51)
    assert snap2["breakeven"]["position"]["entry_price"] == 0.27
    assert snap2["breakeven"]["position"]["tp1_gain_pct"] == pytest.approx(66.67)
    assert snap2["breakeven"]["position"]["tp2_gain_pct"] == pytest.approx(122.22)
    assert snap2["breakeven"]["position"]["stop_loss_pct"] == pytest.approx(-25.93)
    assert len(snap2["pnl_log"]) == 1 and snap2["pnl_log"][0]["label"] == "建仓"
    assert snap2["pnl_log"][0]["market_title"] == market.title
    assert snap2["stats"]["open_orders"] == 0 and snap2["stats"]["active_positions"] == 1

    # 已有持仓时同一市场不再发第二笔入场单，也不在 0.5 之后追单
    await engine.step(BASE + 152.0)
    assert len(store.list_orders()) == 1
    # 盘口再次折价到 0.26 也不会加仓
    stub.book = make_book(market, bid=0.24, ask=0.26, ts=BASE + 153.0)
    await engine.step(BASE + 153.0)
    assert len(store.list_orders()) == 1


async def test_over_half_ratio_cancels_open_entry_and_forbids_new_entry(tmp_path, clock):
    market = make_market("M-LATE", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.26, ask=0.30, ts=BASE)
    core, stub, engine = await _mk(tmp_path, clock, market=market, book=book)
    await engine.step(BASE + 150.0)
    assert len(_open_entries(core)) == 1

    # 超过 0.5 一个 tick 的极小步长：撤掉未成交入场挂单并禁止重挂
    await engine.step(BASE + 150.1)
    orders = core.store.list_orders()
    assert len(orders) == 1 and orders[0].status == "CANCELLED"
    assert _open_entries(core) == []
    assert core.store.get_position(market.market_id).state == "FLAT"
    assert "后半期严格禁止开仓" in engine.last_reason
    assert "时间进度 50.0%" in engine.last_reason
    assert any("撤销入场挂单" in log["message"] and "超过允许建仓的前半期窗口" in log["message"] for log in engine.logs)

    # 新引擎从零开始在 0.5 之后绝不发单（即使卖一深度充足且价格便宜）
    core2, stub2, engine2 = await _mk(tmp_path / "fresh", clock)
    stub2.book = make_book(stub2.current_market, bid=0.20, ask=0.24, ts=BASE + 160.0)
    await engine2.step(BASE + 160.0)
    assert core2.store.list_orders() == []
    assert "后半期严格禁止开仓" in engine2.last_reason


async def test_entry_price_limit_and_depth_checks(tmp_path, clock):
    market = make_market("M-FILTER", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market)

    # 1) 卖一高于 max_entry_price：等待折价
    stub.book = make_book(market, bid=0.25, ask=0.33, ts=BASE + 10.0)
    await engine.step(BASE + 10.0)
    assert core.store.list_orders() == []
    assert "等待折价" in engine.last_reason and "0.330" in engine.last_reason and "0.320" in engine.last_reason

    # 2) 价格达标但首档深度不足：不挂单
    stub.book = make_book(market, bid=0.26, ask=0.30, ask_size=20.0, bid_size=150.0, ts=BASE + 12.0)
    await engine.step(BASE + 12.0)
    assert core.store.list_orders() == []
    assert "卖一深度不足" in engine.last_reason and "YES" in engine.last_reason and "6.00 USDT" in engine.last_reason

    # 3) YES/NO 两侧都价格达标但深度都不足：提示必须同时列出两侧（不能因首侧不足提前 break）
    both_short = OrderBook(
        market_id=market.market_id,
        yes=SideBook(bids=[BookLevel(0.26, 150.0)], asks=[BookLevel(0.30, 20.0)]),
        no=SideBook(bids=[BookLevel(0.68, 150.0)], asks=[BookLevel(0.31, 20.0)]),
        ts=BASE + 14.0,
        source="synthetic",
    )
    stub.book = both_short
    await engine.step(BASE + 14.0)
    assert core.store.list_orders() == []
    assert "YES 卖一" in engine.last_reason and "NO 卖一" in engine.last_reason
    assert "6.00 USDT" in engine.last_reason and "6.20 USDT" in engine.last_reason

    # 4) 无买一价（盘口只有卖盘）：仍能以 min(卖一-tick, 上限) 挂 Maker 单
    ask_only = OrderBook(
        market_id=market.market_id,
        yes=SideBook(bids=[], asks=[BookLevel(0.30, 150.0)]),
        no=SideBook(bids=[], asks=[]),
        ts=BASE + 20.0,
        source="synthetic",
    )
    stub.book = ask_only
    await engine.step(BASE + 20.0)
    orders = core.store.list_orders()
    assert len(orders) == 1
    assert orders[0].price == 0.29 and orders[0].qty == 17.24 and orders[0].is_post_only is True
    assert orders[0].side == "BUY" and orders[0].purpose == "ENTRY" and orders[0].outcome == "YES"

    # 5) 价格刚好等于 max_entry_price 也允许（<=）；选择更便宜的 NO 侧
    core2, stub2, engine2 = await _mk(tmp_path / "equality", Clock(BASE))
    m2 = stub2.current_market
    # YES ask=0.70 / bid=0.68，NO ask=0.32 / bid=0.30；NO 恰好等于上限
    stub2.book = make_book(m2, outcome="YES", bid=0.68, ask=0.70, ts=BASE + 25.0)
    # make_book(YES: bid .68 ask .70) => NO bid .30, NO ask .32
    await engine2.step(BASE + 25.0)
    orders2 = core2.store.list_orders()
    assert len(orders2) == 1
    assert orders2[0].outcome == "NO" and orders2[0].price == 0.31
    assert orders2[0].qty == 16.12  # floor(5 / 0.31, 0.01)


async def test_market_entry_skips_max_entry_price_but_keeps_order_cap(tmp_path, clock):
    market = make_market("M-MKT", start_ts=BASE, end_ts=BASE + 300.0)
    # YES ask=0.40 > max_entry_price=0.32; NO ask=0.66. MARKET 模式应跳过价格上限但保留预算/单笔上限。
    book = make_book(market, bid=0.34, ask=0.40, ask_size=150.0, ts=BASE)
    core, stub, engine = await _mk(
        tmp_path,
        clock,
        market=market,
        book=book,
        config={
            "auto_order_type": "MARKET",
            "max_entry_price": 0.32,
            "order_usdt": 5.0,
            "max_order_usdt": 2.5,
        },
    )
    await engine.step(BASE + 10.0)
    orders = core.store.list_orders()
    assert len(orders) == 1
    order = orders[0]
    # 以卖一 0.40 作为价格/份数基准：qty=floor(2.5/0.40, 0.01)=6.25，不按折价 0.39 或上限 0.32 计算
    assert order.outcome == "YES" and order.side == "BUY" and order.purpose == "ENTRY"
    assert order.price == 0.40 and order.qty == pytest.approx(6.25)
    assert order.notional_usdt == pytest.approx(2.5)
    assert order.is_post_only is False
    assert order.raw["is_post_only"] is False
    # 影子盘主动买入立即成交，持仓成本与预算一致
    pos = core.store.get_position(market.market_id)
    assert pos.state == "OPEN" and pos.outcome == "YES"
    assert pos.entry_price == 0.40 and pos.total_qty == pytest.approx(6.25)
    assert "市价" in engine.last_reason
    assert any("市价入场" in log["message"] and "MARKET 不设折价上限" in log["message"] for log in engine.logs)
    assert any("isPostOnly=False" in log["message"] for log in engine.logs)


async def test_market_entry_still_blocked_by_reject_cooldown(tmp_path, clock):
    market = make_market("M-MKT-CD", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.34, ask=0.40, ask_size=150.0, ts=BASE)
    core, stub, engine = await _mk(
        tmp_path,
        clock,
        market=market,
        book=book,
        config={"auto_order_type": "MARKET", "max_entry_price": 0.32},
    )
    engine._ensure_reject_maps()
    engine._reject_cooldowns[engine._reject_key(market.market_id, "YES", "auto_entry_precheck")] = BASE + 100.0
    await engine.step(BASE + 10.0)
    assert core.store.list_orders() == []
    assert core.store.get_position(market.market_id).state == "FLAT"
    assert "拒单冷却" in engine.last_reason


async def test_tp1_then_tp2_one_action_per_tick_even_if_bid_jumps_to_tp2(tmp_path, clock):
    market = make_market("M-TP", start_ts=BASE, end_ts=BASE + 300.0)
    book = make_book(market, bid=0.26, ask=0.30, ts=BASE)
    core, stub, engine = await _mk(tmp_path, clock, market=market, book=book)
    store = core.store
    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    # bid jumps to 0.62 (>= configured take-profit) -> full take-profit in one action (no staged split)
    stub.book = make_book(market, bid=0.62, ask=0.64, ts=BASE + 150.0)
    await engine.step(BASE + 150.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "FLAT"
    assert pos.remaining_qty == 0.0 and pos.total_qty == pytest.approx(18.51)
    assert pos.realized_pnl == pytest.approx(6.4785)
    orders = store.list_orders()
    assert len(orders) == 2
    tp = next(o for o in orders if o.purpose == "TP")
    assert tp.side == "SELL" and tp.outcome == "YES" and tp.status == "FILLED"
    assert tp.price == 0.62 and tp.qty == 18.51
    assert tp.is_post_only is False and tp.avg_fill_price == 0.62
    assert tp.realized_pnl == pytest.approx(6.4785)
    assert not any(o.purpose == "TP2" for o in orders)
    assert store.get_open_exit_order(market.market_id) is None
    daily = store.get_daily_stats(BASE + 150)
    assert daily.trades == 2 and daily.realized_pnl == pytest.approx(6.4785)
    await engine.step(BASE + 150.1)
    assert len(store.list_orders()) == 2

async def test_tp1_exact_threshold_and_tp2_exact_threshold(tmp_path, clock):
    market = make_market("M-EXACT", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market)
    await engine.step(BASE + 50.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 51.0)
    await engine.step(BASE + 51.0)
    # below threshold: no exit
    stub.book = make_book(market, bid=0.44, ask=0.46, ts=BASE + 60.0)
    await engine.step(BASE + 60.0)
    assert core.store.get_position(market.market_id).state == "OPEN"
    assert core.store.get_open_exit_order(market.market_id) is None
    # exact threshold: full take-profit
    stub.book = make_book(market, bid=0.45, ask=0.47, ts=BASE + 62.0)
    await engine.step(BASE + 62.0)
    pos = core.store.get_position(market.market_id)
    assert pos.state == "FLAT" and pos.remaining_qty == 0.0

async def test_5m_stop_window_only_last_60_seconds_and_stop_price_condition(tmp_path, clock):
    market = make_market("M-STOP", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market)
    store = core.store
    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    # 5m 固定止损窗 1 分钟：剩 60.1 秒时即使买一 0.15 也不止损
    stub.book = make_book(market, bid=0.15, ask=0.19, ts=BASE + 239.9)
    await engine.step(BASE + 239.9)
    assert store.get_position(market.market_id).state == "OPEN"
    assert store.list_open_orders() == []
    assert not any(o.purpose == "STOP" for o in store.list_orders())

    # 剩 60 秒内但买一 0.25 > 止损线 0.20：不止损
    stub.book = make_book(market, bid=0.25, ask=0.27, ts=BASE + 240.5)
    await engine.step(BASE + 240.5)
    assert store.get_position(market.market_id).state == "OPEN"
    assert not any(o.purpose == "STOP" for o in store.list_orders())

    # 剩 60 秒内且买一 0.15 <= 0.20：以当前买一主动限价全平
    stub.book = make_book(market, bid=0.15, ask=0.19, ts=BASE + 241.0)
    await engine.step(BASE + 241.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "FLAT" and pos.remaining_qty == 0.0
    assert pos.realized_pnl == pytest.approx(-2.2212)
    stop = next(o for o in store.list_orders() if o.purpose == "STOP")
    assert stop.status == "FILLED" and stop.side == "SELL" and stop.outcome == "YES"
    assert stop.price == 0.15 and stop.qty == 18.51 and stop.is_post_only is False
    assert stop.realized_pnl == pytest.approx(-2.2212)
    daily = store.get_daily_stats(BASE + 241)
    assert daily.trades == 2 and daily.realized_pnl == pytest.approx(-2.2212)
    assert daily.circuit_breaker is False  # 默认日亏损上限 20 USDT 未触及
    assert store.get_open_exit_order(market.market_id) is None
    assert any(("尾盘止损" in log["message"] or "全仓止损" in log["message"]) and "STOP" in log["message"] for log in engine.logs)


async def test_tp1_done_position_can_stop_loss_remaining_in_tail(tmp_path, clock):
    """Legacy TP1_DONE residual (historical) must remain compatible: stop-loss can close remaining fully."""
    market = make_market("M-TP1-STOP", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market, config={"tp1_price": 0.80, "tp2_price": 0.85})
    store = core.store
    store.upsert_market_position_meta(market.market_id, market.title, "5m", market.end_ts, BASE)
    req = make_order_request(market.market_id, side="BUY", outcome="YES", purpose="ENTRY", price=0.27, qty=18.51, now_ts=BASE + 100.0)
    store.create_order(req, BASE + 100.0, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="paper-entry", dry_run=True)
    store.apply_fill(req.local_order_id, 0.27, 18.51, BASE + 100.0, max_daily_loss_usdt=100.0)
    tp1_req = make_order_request(market.market_id, side="SELL", outcome="YES", purpose="TP1", price=0.46, qty=9.25, now_ts=BASE + 150.0, is_post_only=False)
    store.create_order(tp1_req, BASE + 150.0, status="OPEN", exchange_order_hash=tp1_req.order_hash, exchange_order_id="paper-tp1", dry_run=True)
    store.apply_fill(tp1_req.local_order_id, 0.46, 9.25, BASE + 150.0, max_daily_loss_usdt=100.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "TP1_DONE" and pos.remaining_qty == pytest.approx(9.26)

    stub.book = make_book(market, bid=0.46, ask=0.48, ts=BASE + 151.0)
    await engine.step(BASE + 151.0)
    assert store.get_position(market.market_id).state == "TP1_DONE"
    assert len([o for o in store.list_orders() if o.purpose in ("TP1","TP2","STOP")]) == 1

    stub.book = make_book(market, bid=0.15, ask=0.19, ts=BASE + 240.0)
    await engine.step(BASE + 240.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "FLAT" and pos.remaining_qty == 0.0
    assert pos.realized_pnl == pytest.approx((0.46 - 0.27) * 9.25 + (0.15 - 0.27) * 9.26)
    stop = next(o for o in store.list_orders() if o.purpose == "STOP")
    assert stop.status == "FILLED" and stop.qty == 9.26 and stop.price == 0.15

async def test_breaker_cancels_all_markets_blocks_entry_latches_and_resets_next_utc_day(tmp_path, clock):
    market = make_market("M-BREAK", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(
        tmp_path,
        clock,
        market=market,
        config={"max_daily_loss_usdt": 5.0},
    )
    store = core.store
    await engine.step(BASE + 100.0)
    stub.book = make_book(market, bid=0.23, ask=0.27, ts=BASE + 101.0)
    await engine.step(BASE + 101.0)
    assert store.get_position(market.market_id).state == "OPEN"

    # 其他市场存在未成交挂单：熔断时必须一并撤销所有市场挂单
    other_req = make_order_request(
        "M-OTHER-MARKET", side="BUY", outcome="NO", purpose="ENTRY", price=0.28, qty=17.85, now_ts=BASE + 235.0
    )
    store.create_order(
        other_req,
        BASE + 235.0,
        status="OPEN",
        exchange_order_hash=other_req.order_hash,
        exchange_order_id="paper-other",
        dry_run=True,
    )

    # 单笔预算夹断链：5.0 USDT 预算 / 日剩余额度 5.0 均不夹断，止损后日盈亏 -2.2212
    stub.book = make_book(market, bid=0.15, ask=0.19, ts=BASE + 240.0)
    await engine.step(BASE + 240.0)
    daily = store.get_daily_stats(BASE + 240)
    assert daily.realized_pnl == pytest.approx(-2.2212) and daily.circuit_breaker is False

    # 将当日亏损上限收紧到 2.0（-2.2212 <= -2.0）：下一轮立即锁存熔断并撤掉所有市场挂单
    await core.config_manager.update({"max_daily_loss_usdt": 2.0})
    await engine.step(BASE + 240.5)
    assert store.get_daily_stats(BASE + 240).circuit_breaker is True
    assert store.get_order(other_req.local_order_id).status == "CANCELLED"
    assert store.list_open_orders() == []
    assert any("熔断生效" in log["message"] and "撤销全部挂单" in log["message"] for log in engine.logs)
    assert engine.snapshot()["breaker"]["latched"] is True and engine.snapshot()["breaker"]["active"] is True

    # 同一 UTC 日内切到新市场：价格与时间都满足入场，但熔断禁止开仓
    next_day_start = (math.floor((BASE + 240.0) / 86400.0) + 1) * 86400.0
    assert next_day_start > BASE + 240.0
    market2 = make_market("M-BLOCKED", start_ts=BASE + 240.0, end_ts=next_day_start + 600.0)
    book2 = make_book(market2, bid=0.26, ask=0.30, ts=BASE + 241.0)
    stub.current_market = market2
    stub.book = book2
    await engine.step(BASE + 241.0)
    assert [o for o in store.list_orders() if o.market_id == "M-BLOCKED"] == []
    assert "日内亏损熔断已锁存" in engine.last_reason and "禁止开仓" in engine.last_reason
    # 熔断期间重复 step 不再重复撤单/发单
    await engine.step(BASE + 242.0)
    assert [o for o in store.list_orders() if o.market_id == "M-BLOCKED"] == []

    # 进入新 UTC 交易日：放宽上限后锁自动解除，恢复折价入场（5.0 预算恢复全量 18.51 份）
    await core.config_manager.update({"max_daily_loss_usdt": 5.0})
    next_now = next_day_start + 10.0
    clock.set(next_now)
    market3 = make_market("M-NEXTDAY", start_ts=next_day_start, end_ts=next_day_start + 300.0)
    book3 = make_book(market3, bid=0.26, ask=0.30, ts=next_now)
    stub.current_market = market3
    stub.book = book3
    await engine.step(next_now)
    new_entries = _open_entries(core, "M-NEXTDAY")
    assert len(new_entries) == 1 and new_entries[0].price == 0.27 and new_entries[0].qty == 18.51
    new_daily = store.get_daily_stats(next_now)
    assert new_daily.circuit_breaker is False and new_daily.trades == 0 and new_daily.realized_pnl == 0.0
    assert store.get_daily_stats(BASE + 240).circuit_breaker is True  # 前一日锁存记录不被清除
    assert any("进入新 UTC 交易日" in log["message"] and "熔断锁自动解除" in log["message"] for log in engine.logs)
    assert engine.snapshot()["breaker"]["latched"] is False


async def test_breaker_still_allows_tp_exits_and_profit_does_not_unlatch(tmp_path, clock):
    market = make_market("M-EXIT-BREAKER", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, config={"max_daily_loss_usdt": 1.0}, running=False
    )
    store = core.store
    store.upsert_market_position_meta(market.market_id, market.title, "5m", market.end_ts, BASE)
    req = make_order_request(market.market_id, side="BUY", outcome="YES", purpose="ENTRY", price=0.27, qty=10.0, now_ts=BASE + 50.0)
    store.create_order(req, BASE + 50.0, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="paper-pre", dry_run=True)
    store.apply_fill(req.local_order_id, 0.27, 10.0, BASE + 50.0, max_daily_loss_usdt=1.0)
    store.set_circuit_breaker(BASE + 60.0)
    await engine.set_running(True, BASE + 60.0)

    # breaker active: allow exit for existing position, block new entries
    stub.book = make_book(market, bid=0.46, ask=0.48, ts=BASE + 70.0)
    await engine.step(BASE + 70.0)
    pos = store.get_position(market.market_id)
    assert pos.state == "FLAT" and pos.remaining_qty == 0.0
    assert pos.realized_pnl == pytest.approx((0.46 - 0.27) * 10.0)
    assert any(o.purpose == "TP" and o.status == "FILLED" for o in store.list_orders())
    daily = store.get_daily_stats(BASE + 70)
    assert daily.circuit_breaker is True  # profit does not unlatch breaker

    stub.current_market = make_market("M-AFTER-EXIT", start_ts=BASE + 70.0, end_ts=BASE + 370.0)
    stub.book = make_book(stub.current_market, bid=0.26, ask=0.30, ts=BASE + 81.0)
    await engine.step(BASE + 81.0)
    assert [o for o in store.list_orders() if o.market_id == "M-AFTER-EXIT"] == []

async def test_hot_update_lower_limit_cancels_old_entry_then_reenters_with_new_limit(tmp_path, clock):
    market = make_market("M-HOT", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market)
    store = core.store
    await engine.step(BASE + 30.0)
    old = store.list_open_orders(market.market_id, purpose="ENTRY")[0]
    assert old.price == 0.27 and old.status == "OPEN"

    # 热更新收紧折价上限：旧挂单 0.27 > 0.25 被撤销，当前卖一 0.30 不满足新上限
    cfg = await core.config_manager.update({"max_entry_price": 0.25})
    assert cfg.max_entry_price == 0.25
    await engine.step(BASE + 31.0)
    assert store.get_order(old.local_order_id).status == "CANCELLED"
    assert _open_entries(core) == []
    assert "等待折价" in engine.last_reason and "0.250" in engine.last_reason
    assert any("挂单限价高于最新折价上限" in log["message"] for log in engine.logs)

    # 放宽上限且卖一 0.26 <= 0.31：下一 tick 按最新参数重新挂单
    await core.config_manager.update({"max_entry_price": 0.31})
    stub.book = make_book(market, bid=0.24, ask=0.26, ts=BASE + 32.0)
    await engine.step(BASE + 32.0)
    new_orders = _open_entries(core, market.market_id)
    assert len(new_orders) == 1
    new = new_orders[0]
    assert new.local_order_id != old.local_order_id
    assert new.price == 0.25 and new.qty == 20.00  # limit=min(0.25, 0.31, 0.25)=0.25
    assert new.is_post_only is True
    assert len(store.list_orders()) == 2


async def test_stop_toggle_cancels_orders_and_prevents_new_orders(tmp_path, clock):
    market = make_market("M-TOGGLE", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(tmp_path, clock, market=market, running=False)
    store = core.store
    # 未启动时只监控，不发单
    await engine.step(BASE + 30.0)
    assert store.list_orders() == []
    assert "自动交易已停止" in engine.last_reason

    assert await engine.toggle(BASE + 31.0) is True
    assert engine.running is True
    await engine.step(BASE + 31.0)
    open_order = _open_entries(core, market.market_id)
    assert len(open_order) == 1
    order_id = open_order[0].local_order_id

    # 单一启停：再次 toggle 关闭，立即撤销全部未成交挂单
    assert await engine.toggle(BASE + 32.0) is False
    assert engine.running is False
    assert store.get_order(order_id).status == "CANCELLED"
    assert store.list_open_orders() == []
    assert any("自动交易已停止：已撤销 1 笔本地挂单" in log["message"] for log in engine.logs)

    # 停止后即使出现折价盘口也不再发单
    stub.book = make_book(market, bid=0.20, ask=0.24, ts=BASE + 33.0)
    await engine.step(BASE + 33.0)
    assert len(store.list_orders()) == 1
    assert "自动交易已停止" in engine.last_reason

    # 显式 set_running(False) 幂等
    assert await engine.set_running(False, BASE + 34.0) is False


async def test_background_loop_runs_and_shutdown_cancels_open_orders(tmp_path, clock):
    market = make_market("M-LOOP", start_ts=BASE, end_ts=BASE + 300.0)
    core, stub, engine = await _mk(
        tmp_path, clock, market=market, settings_options={"auto_start": True}
    )
    # _mk() explicitly starts running for tests; engine.start() starts background loop.
    assert engine.running is True and engine.task is None
    await engine.start()
    assert engine.task is not None and not engine.task.done()
    # wait for loop step to place a maker entry
    for _ in range(60):
        if core.store.list_open_orders(market.market_id):
            break
        await asyncio.sleep(0.02)
    assert len(_open_entries(core, market.market_id)) == 1
    assert any(("安全默认" in log.get("message", "")) or ("AUTO_START" in log.get("message", "")) or ("引擎已启动" in log.get("message", "")) for log in engine.logs)

    await engine.shutdown()
    assert engine.task is None
    assert core.store.list_open_orders() == []
    assert any(("已撤" in log.get("message", "") or "撤" in log.get("message", "")) for log in engine.logs)
