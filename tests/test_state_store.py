from __future__ import annotations

import math
from pathlib import Path

import pytest

from state_store import StateStore, StateStoreError, utc_date_str
from tests.helpers import make_order_request

DAY0 = 1_767_225_600.0  # 2026-01-01 00:00:00 UTC
DAY1 = DAY0 + 86_400.0


@pytest.fixture
def store(tmp_path):
    s = StateStore(tmp_path / "bot.db")
    yield s
    s.close()


def _open_order(store: StateStore, now: float, **kw):
    req = make_order_request(**kw)
    return store.create_order(req, now, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="paper-" + req.local_order_id)


def test_schema_has_exactly_three_core_tables_with_required_columns(store):
    tables = store.schema_tables()
    assert set(tables) == {"positions", "orders", "daily_stats"}
    assert {"market_id", "state", "entry_price", "total_qty", "remaining_qty", "realized_pnl", "outcome", "timeframe", "end_ts"}.issubset(
        tables["positions"]
    )
    assert {
        "local_order_id",
        "exchange_order_hash",
        "exchange_order_id",
        "market_id",
        "side",
        "outcome",
        "purpose",
        "price",
        "qty",
        "status",
        "is_post_only",
        "protocol",
        "dry_run",
        "created_at",
        "updated_at",
    }.issubset(tables["orders"])
    assert {"trade_date", "realized_pnl", "trades", "circuit_breaker", "updated_at"}.issubset(tables["daily_stats"])
    # CHECK 约束存在
    ddl = "\n".join(r["sql"] or "" for r in store.execute_readonly("SELECT sql FROM sqlite_master WHERE type='table'"))
    assert "'FLAT', 'OPEN', 'TP1_DONE'" in ddl
    assert "'BUY', 'SELL'" in ddl
    assert "'YES', 'NO'" in ddl


def test_tp1_tp2_state_machine_and_daily_stats(store):
    m = "market-A"
    now = DAY0 + 100
    store.upsert_market_position_meta(m, "Bitcoin Up or Down - 5m", "5m", now + 300, now)
    pos = store.get_position(m)
    assert pos is not None and pos.state == "FLAT" and pos.remaining_qty == 0.0

    entry = _open_order(store, now, market_id=m, side="BUY", outcome="YES", purpose="ENTRY", price=0.27, qty=18.51)
    assert entry.status == "OPEN" and entry.is_post_only is True and entry.dry_run is True
    assert store.has_active_entry(m) is True
    fill = store.apply_fill(entry.local_order_id, 0.27, 18.51, now, max_daily_loss_usdt=20.0)
    assert fill.state_before == "FLAT" and fill.state_after == "OPEN"
    assert fill.realized_delta == 0.0
    assert fill.order.status == "FILLED" and fill.order.avg_fill_price == 0.27 and fill.order.filled_qty == 18.51
    pos = fill.position
    assert pos.state == "OPEN" and pos.outcome == "YES" and pos.entry_price == 0.27
    assert math.isclose(pos.total_qty, 18.51) and math.isclose(pos.remaining_qty, 18.51)
    assert pos.opened_at is not None and pos.realized_pnl == 0.0
    assert fill.daily.trades == 1 and fill.daily.realized_pnl == 0.0 and fill.daily.circuit_breaker is False
    assert store.has_active_entry(m) is False

    # TP1 平 50%：向下取整到 0.01 份 => 9.25 份
    tp1 = _open_order(store, now + 10, market_id=m, side="SELL", outcome="YES", purpose="TP1", price=0.45, qty=9.25)
    fill1 = store.apply_fill(tp1.local_order_id, 0.45, 9.25, now + 10, max_daily_loss_usdt=20.0)
    assert fill1.state_before == "OPEN" and fill1.state_after == "TP1_DONE"
    assert math.isclose(fill1.realized_delta, 1.665, abs_tol=1e-9)
    assert fill1.order.realized_pnl == 1.665
    assert math.isclose(fill1.position.realized_pnl, 1.665)
    assert math.isclose(fill1.position.remaining_qty, 9.26)
    assert math.isclose(fill1.position.total_qty, 18.51)
    assert fill1.daily.trades == 2 and math.isclose(fill1.daily.realized_pnl, 1.665)
    assert fill1.daily.circuit_breaker is False

    # TP2 必须全平剩余 9.26 份
    tp2 = _open_order(store, now + 20, market_id=m, side="SELL", outcome="YES", purpose="TP2", price=0.60, qty=9.26)
    fill2 = store.apply_fill(tp2.local_order_id, 0.60, 9.26, now + 20, max_daily_loss_usdt=20.0)
    assert fill2.state_before == "TP1_DONE" and fill2.state_after == "FLAT"
    assert math.isclose(fill2.realized_delta, 3.0558, abs_tol=1e-9)
    assert fill2.position.remaining_qty == 0.0
    assert math.isclose(fill2.position.realized_pnl, 4.7208, abs_tol=1e-7)
    assert fill2.daily.trades == 3 and math.isclose(fill2.daily.realized_pnl, 4.7208, abs_tol=1e-7)
    assert store.list_open_orders() == []


def test_stop_loss_full_close_and_partial_stop_rejected(store):
    m = "market-stop"
    now = DAY0 + 10
    entry = _open_order(store, now, market_id=m, side="BUY", outcome="NO", purpose="ENTRY", price=0.27, qty=18.51)
    store.apply_fill(entry.local_order_id, 0.27, 18.51, now)

    # 部分止损不被允许，事务回滚，订单仍为 OPEN
    partial = _open_order(store, now + 1, market_id=m, side="SELL", outcome="NO", purpose="STOP", price=0.15, qty=5.0)
    with pytest.raises(StateStoreError, match="全平"):
        store.apply_fill(partial.local_order_id, 0.15, 5.0, now + 1)
    assert store.get_order(partial.local_order_id).status == "OPEN"
    pos = store.get_position(m)
    assert pos.state == "OPEN" and math.isclose(pos.remaining_qty, 18.51)
    assert store.get_daily_stats(now + 1).trades == 1
    store.update_order_status(partial.local_order_id, "CANCELLED", now + 2)

    stop = _open_order(store, now + 3, market_id=m, side="SELL", outcome="NO", purpose="STOP", price=0.15, qty=18.51)
    fill = store.apply_fill(stop.local_order_id, 0.15, 18.51, now + 3)
    assert fill.state_after == "FLAT"
    assert math.isclose(fill.realized_delta, -2.2212, abs_tol=1e-9)
    assert math.isclose(fill.position.realized_pnl, -2.2212)
    assert fill.position.remaining_qty == 0.0
    assert fill.daily.trades == 2


def test_duplicate_and_invalid_fills_are_rejected_atomically(store):
    m = "market-dup"
    now = DAY0 + 10
    buy1 = _open_order(store, now, market_id=m, side="BUY", purpose="ENTRY", qty=10.0)
    # 非整单成交
    with pytest.raises(StateStoreError, match="整单"):
        store.apply_fill(buy1.local_order_id, 0.27, 5.0, now)
    assert store.get_order(buy1.local_order_id).status == "OPEN"
    assert store.get_daily_stats(now).trades == 0

    # 价格越界
    for bad_price in (0.0, 1.0, -0.1, 1.2):
        with pytest.raises(StateStoreError, match="成交价"):
            store.apply_fill(buy1.local_order_id, bad_price, 10.0, now)

    store.apply_fill(buy1.local_order_id, 0.27, 10.0, now)
    assert store.get_daily_stats(now).trades == 1

    # 同一订单重复记账
    with pytest.raises(StateStoreError, match="已成交"):
        store.apply_fill(buy1.local_order_id, 0.27, 10.0, now + 1)
    assert store.get_daily_stats(now).trades == 1

    # 已持仓时第二笔 BUY 记账被拒，订单保持 OPEN，不重复开仓
    buy2 = _open_order(store, now + 2, market_id=m, side="BUY", purpose="ENTRY", qty=10.0)
    with pytest.raises(StateStoreError, match="已有持仓"):
        store.apply_fill(buy2.local_order_id, 0.25, 10.0, now + 2)
    assert store.get_order(buy2.local_order_id).status == "OPEN"
    pos = store.get_position(m)
    assert pos.state == "OPEN" and math.isclose(pos.remaining_qty, 10.0)
    assert store.get_daily_stats(now).trades == 1

    # 成交数量与订单 qty 不一致
    with pytest.raises(StateStoreError, match="整单"):
        store.apply_fill(buy2.local_order_id, 0.25, 9.99, now + 3)

    # 已取消订单不允许记账
    store.update_order_status(buy2.local_order_id, "CANCELLED", now + 4)
    with pytest.raises(StateStoreError, match="不允许成交"):
        store.apply_fill(buy2.local_order_id, 0.25, 10.0, now + 4)

    # 卖出超过剩余份数、方向不一致、无持仓均被拒绝
    oversell = _open_order(store, now + 5, market_id=m, side="SELL", outcome="YES", purpose="STOP", qty=11.0)
    with pytest.raises(StateStoreError, match="超过剩余持仓"):
        store.apply_fill(oversell.local_order_id, 0.20, 11.0, now + 5)
    wrong_outcome = _open_order(store, now + 6, market_id=m, side="SELL", outcome="NO", purpose="STOP", qty=10.0)
    with pytest.raises(StateStoreError, match="方向"):
        store.apply_fill(wrong_outcome.local_order_id, 0.20, 10.0, now + 6)
    no_pos = _open_order(store, now + 7, market_id="other", side="SELL", outcome="YES", purpose="STOP", qty=10.0)
    with pytest.raises(StateStoreError, match="无持仓"):
        store.apply_fill(no_pos.local_order_id, 0.20, 10.0, now + 7)
    unknown = _open_order(store, now + 8, market_id=m, side="SELL", outcome="YES", purpose="STOP", qty=10.0, local_order_id="missing-id")
    with pytest.raises(StateStoreError, match="不存在"):
        store.apply_fill("no-such-order", 0.2, 10.0, now + 8)
    assert store.get_order(unknown.local_order_id).status == "OPEN"

    # TP1 之后的剩余仓位 TP2 必须全平
    tp1 = _open_order(store, now + 9, market_id=m, side="SELL", outcome="YES", purpose="TP1", price=0.45, qty=5.0)
    r = store.apply_fill(tp1.local_order_id, 0.45, 5.0, now + 9)
    assert r.position.state == "TP1_DONE" and math.isclose(r.position.remaining_qty, 5.0)
    tp2_short = _open_order(store, now + 10, market_id=m, side="SELL", outcome="YES", purpose="TP2", price=0.60, qty=4.0)
    with pytest.raises(StateStoreError, match="全平"):
        store.apply_fill(tp2_short.local_order_id, 0.60, 4.0, now + 10)
    assert store.get_position(m).state == "TP1_DONE"
    assert math.isclose(store.get_position(m).remaining_qty, 5.0)
    assert store.get_order(tp2_short.local_order_id).status == "OPEN"


def test_breaker_latches_within_utc_day_and_resets_next_day(store):
    now = DAY0 + 100
    m1 = "market-loss"
    entry = _open_order(store, now, market_id=m1, side="BUY", outcome="YES", purpose="ENTRY", price=0.27, qty=18.51)
    store.apply_fill(entry.local_order_id, 0.27, 18.51, now, max_daily_loss_usdt=1.0)
    stop = _open_order(store, now + 5, market_id=m1, side="SELL", outcome="YES", purpose="STOP", price=0.15, qty=18.51)
    res = store.apply_fill(stop.local_order_id, 0.15, 18.51, now + 5, max_daily_loss_usdt=1.0)
    assert res.daily.circuit_breaker is True
    assert res.daily.realized_pnl < -1.0
    assert utc_date_str(now) == "2026-01-01"
    assert res.daily.trade_date == "2026-01-01"

    # 同日后续盈利不能解除熔断锁
    m2 = "market-win"
    buy = _open_order(store, now + 10, market_id=m2, side="BUY", outcome="YES", purpose="ENTRY", price=0.25, qty=10.0)
    store.apply_fill(buy.local_order_id, 0.25, 10.0, now + 10, max_daily_loss_usdt=1.0)
    sell = _open_order(store, now + 20, market_id=m2, side="SELL", outcome="YES", purpose="STOP", price=0.80, qty=10.0)
    win = store.apply_fill(sell.local_order_id, 0.80, 10.0, now + 20, max_daily_loss_usdt=1.0)
    assert win.realized_delta == pytest.approx(5.5)
    assert win.daily.circuit_breaker is True
    assert win.daily.realized_pnl == pytest.approx(-2.2212 + 5.5, abs=1e-6)
    assert store.get_daily_stats(DAY0 + 200).circuit_breaker is True

    # 手动锁存接口
    latched = store.set_circuit_breaker(now + 30)
    assert latched.circuit_breaker is True

    # UTC 次日：自动使用新行，无熔断
    next_day = store.get_daily_stats(DAY1 + 5)
    assert next_day.trade_date == "2026-01-02"
    assert next_day.circuit_breaker is False and next_day.trades == 0 and next_day.realized_pnl == 0.0
    assert store.get_daily_stats(DAY0 + 10).circuit_breaker is True  # 前一日锁存仍保留
    history = store.get_daily_history()
    assert [d.trade_date for d in history] == ["2026-01-01"]

    # 新交易日成交建立新行
    m3 = "market-next-day"
    b3 = _open_order(store, DAY1 + 10, market_id=m3, side="BUY", outcome="YES", purpose="ENTRY", price=0.30, qty=5.0)
    f3 = store.apply_fill(b3.local_order_id, 0.30, 5.0, DAY1 + 10, max_daily_loss_usdt=1.0)
    assert f3.daily.trade_date == "2026-01-02"
    assert f3.daily.trades == 1 and f3.daily.circuit_breaker is False
    assert store.get_daily_stats(DAY0 + 10).trades == 4  # 旧日统计不变（入场、止损、盈利单入场/出场）
    assert [d.trade_date for d in store.get_daily_history()] == ["2026-01-02", "2026-01-01"]


def test_restart_persistence_prevents_duplicate_orders(tmp_path):
    db = tmp_path / "persist.db"
    now = DAY0 + 50
    s1 = StateStore(db)
    m = "market-persist"
    s1.upsert_market_position_meta(m, "BTC Up or Down 5m", "5m", now + 300, now)
    req = make_order_request(m, side="BUY", price=0.27, qty=18.51, local_order_id="ord_persist_1")
    s1.create_order(req, now, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="paper-1")
    s1.close()

    s2 = StateStore(db)
    try:
        open_entry = s2.get_open_entry_order(m)
        assert open_entry is not None and open_entry.local_order_id == "ord_persist_1"
        assert open_entry.exchange_order_hash == req.order_hash
        assert open_entry.status == "OPEN" and open_entry.is_post_only is True
        assert s2.has_active_entry(m) is True
        # 重启后重复使用相同本地订单号会被主键拒绝
        import sqlite3

        with pytest.raises(sqlite3.IntegrityError):
            s2.create_order(req, now + 1, status="OPEN")
        # 继续成交并再次重启
        s2.apply_fill("ord_persist_1", 0.27, 18.51, now + 2)
        s2.close()
        s3 = StateStore(db)
        try:
            pos = s3.get_position(m)
            assert pos is not None and pos.state == "OPEN" and math.isclose(pos.remaining_qty, 18.51)
            assert s3.has_active_entry(m) is False
            assert s3.get_order("ord_persist_1").status == "FILLED"
            assert s3.get_daily_stats(now + 2).trades == 1
        finally:
            s3.close()
    finally:
        try:
            s2.close()
        except Exception:
            pass


def test_open_order_queries_and_limit(store):
    now = DAY0
    for i in range(5):
        _open_order(store, now + i, market_id="m1", side="BUY", purpose="ENTRY", local_order_id=f"b{i}")
    _open_order(store, now + 10, market_id="m2", side="BUY", purpose="ENTRY", local_order_id="other")
    assert [o.local_order_id for o in store.list_open_orders("m1", purpose="ENTRY", side="BUY")] == ["b0", "b1", "b2", "b3", "b4"]
    assert len(store.list_open_orders()) == 6
    assert len(store.list_orders(limit=3)) == 3
    assert store.list_open_orders("missing") == []
    assert store.get_order("nope") is None
