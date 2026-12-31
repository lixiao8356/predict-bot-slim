from __future__ import annotations

from types import SimpleNamespace

from kline_provider import (
    Candle,
    KlineFetchResult,
    SkipReason,
    detect_streak_count,
    evaluate_kline_signal,
    normalize_closed_candles,
)
from config import StrategyConfig


def _candles(directions: list[str]) -> list[Candle]:
    """directions: list of 'U'/'D'/'=' for up/down/doji candles."""
    out: list[Candle] = []
    t = 1_700_000_000_000
    step = 300_000  # 5m
    price = 100.0
    for i, d in enumerate(directions):
        o = price
        if d == "U":
            c = price + 1.0
        elif d == "D":
            c = price - 1.0
        else:
            c = price
        out.append(
            Candle(
                open_time_ms=t + i * step,
                close_time_ms=t + (i + 1) * step - 1,
                open=o,
                high=max(o, c) + 0.5,
                low=min(o, c) - 0.5,
                close=c,
                volume=1.0,
            )
        )
        price = c
    return out


def _signal(candles: list[Candle], **cfg_overrides):
    cfg = StrategyConfig.model_validate({**{"streak_enabled": True, "entry_signal_mode": "PRICE_ONLY"}, **cfg_overrides})
    kr = KlineFetchResult(
        candles=candles,
        source="binance",
        stale=False,
        reason=SkipReason.NONE,
        detail="",
        continuous=True,
        gap_trimmed=False,
        anchor_ms=candles[-1].close_time_ms if candles else 0,
    )
    return evaluate_kline_signal(kr, cfg)


class TestStreakCountRules:
    def test_one_up_candle_buys_no(self):
        sig = _signal(_candles(["U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 1
        assert sig.target_outcome == "NO"
        assert sig.allow_down is True
        assert sig.allow_up is False
        assert sig.override_active is False

    def test_two_up_candles_buy_no(self):
        sig = _signal(_candles(["D", "U", "U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 2
        assert sig.target_outcome == "NO"
        assert sig.override_active is False

    def test_three_up_candles_override_to_buy_yes(self):
        sig = _signal(_candles(["D", "U", "U", "U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 3
        assert sig.target_outcome == "YES"
        assert sig.allow_up is True
        assert sig.allow_down is False
        assert sig.override_active is True
        assert sig.override_mode == "BUY_YES"

    def test_four_up_candles_still_override_buy_yes(self):
        sig = _signal(_candles(["U"] * 4))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 4
        assert sig.target_outcome == "YES"
        assert sig.override_active is True

    def test_bearish_after_3up_clears_override_and_buys_yes(self):
        # 3 UP activates override (BUY_YES), then a DOWN appears => override cleared, normal DOWN => BUY_YES
        sig = _signal(_candles(["U", "U", "U", "D"]))
        assert sig.streak_direction == "DOWN"
        assert sig.streak_count == 1
        assert sig.target_outcome == "YES"
        assert sig.override_active is False

    def test_one_down_candle_buys_yes(self):
        sig = _signal(_candles(["D"]))
        assert sig.streak_direction == "DOWN"
        assert sig.streak_count == 1
        assert sig.target_outcome == "YES"
        assert sig.allow_up is True
        assert sig.allow_down is False
        assert sig.override_active is False

    def test_two_down_candles_buy_yes(self):
        sig = _signal(_candles(["U", "D", "D"]))
        assert sig.streak_direction == "DOWN"
        assert sig.streak_count == 2
        assert sig.target_outcome == "YES"
        assert sig.override_active is False

    def test_three_down_candles_override_to_buy_no(self):
        sig = _signal(_candles(["U", "D", "D", "D"]))
        assert sig.streak_direction == "DOWN"
        assert sig.streak_count == 3
        assert sig.target_outcome == "NO"
        assert sig.allow_up is False
        assert sig.allow_down is True
        assert sig.override_active is True
        assert sig.override_mode == "BUY_NO"

    def test_four_down_candles_still_override_buy_no(self):
        sig = _signal(_candles(["D"] * 4))
        assert sig.streak_direction == "DOWN"
        assert sig.streak_count == 4
        assert sig.target_outcome == "NO"
        assert sig.override_active is True

    def test_bullish_after_3down_clears_override_and_buys_no(self):
        # 3 DOWN activates override (BUY_NO), then an UP appears => override cleared, normal UP => BUY_NO
        sig = _signal(_candles(["D", "D", "D", "U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 1
        assert sig.target_outcome == "NO"
        assert sig.override_active is False

    def test_doji_does_not_count_and_does_not_reset(self):
        # U,U,DOJI => effective streak is still 2 UP, doji ignored
        sig = _signal(_candles(["U", "U", "="]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 2
        assert sig.target_outcome == "NO"
        assert sig.override_active is False

    def test_doji_in_middle_does_not_break_count(self):
        # UP, DOJI, UP => treated as 2 consecutive UP (doji ignored)
        sig = _signal(_candles(["U", "=", "U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 2
        assert sig.target_outcome == "NO"

    def test_doji_does_not_clear_override(self):
        # 3 UP => override active, then doji appears => still override active
        sig = _signal(_candles(["U", "U", "U", "="]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 3
        assert sig.target_outcome == "YES"
        assert sig.override_active is True

    def test_alternating_resets_to_latest_count(self):
        sig = _signal(_candles(["U", "D", "U"]))
        assert sig.streak_direction == "UP"
        assert sig.streak_count == 1
        assert sig.target_outcome == "NO"

    def test_actual_count_not_fixed_window(self):
        d, count, reason, detail = detect_streak_count(_candles(["D", "U", "U", "U", "U", "U"]), doji_policy="SKIP")
        assert d == "UP"
        assert count == 5
        assert reason == SkipReason.NONE


class TestClosedCandleOnlyAndGaps:
    def test_normalize_uses_only_closed_candles(self):
        candles = _candles(["U", "U", "U"])
        # anchor before last candle closes => last should be excluded
        anchor = (candles[-1].close_time_ms - 1) / 1000.0
        closed, gap = normalize_closed_candles(candles, "5m", anchor_ts=anchor)
        assert len(closed) == 2
        assert all(c.close_time_ms <= int(anchor * 1000) for c in closed)

    def test_gap_trims_to_contiguous_tail(self):
        candles = _candles(["U", "U", "U", "U"])
        # remove middle candle to create gap
        broken = [candles[0], candles[1], candles[3]]
        closed, gap_trimmed = normalize_closed_candles(broken, "5m", anchor_ts=candles[-1].close_time_ms / 1000.0 + 1)
        # should keep only contiguous tail
        assert gap_trimmed is True
        assert len(closed) == 1
        assert closed[-1].close_time_ms == candles[3].close_time_ms

    def test_stale_or_missing_data_blocks_signal(self):
        cfg = StrategyConfig.model_validate({"streak_enabled": True, "entry_signal_mode": "PRICE_ONLY"})
        kr = KlineFetchResult(candles=[], source="none", stale=True, reason=SkipReason.SKIP_STALE_QUOTE, detail="no data", continuous=True)
        sig = evaluate_kline_signal(kr, cfg)
        assert sig.ok is False
        assert sig.target_outcome is None
        assert sig.allow_up is False
        assert sig.allow_down is False


from settlement_store import AuxStore


class TestStairRules:
    def _cfg(self, **overrides):
        base = {
            "money_management_mode": "STAIR",
            "base_order_usdt": 5.0,
            "stair_ladder": [1.0, 2.0, 3.0, 5.0],
            "stair_win_policy": "RESET_ON_WIN",
            "max_order_usdt": 100.0,
            "max_daily_loss_usdt": 20.0,
        }
        base.update(overrides)
        return SimpleNamespace(**base)

    def test_loss_steps_up_profit_resets(self):
        cfg = self._cfg(stair_win_policy="RESET_ON_WIN")
        idx, reason = AuxStore._next_stair_index(0, -1.0, cfg, breaker_active=False, daily_pnl_before=0.0)
        assert (idx, reason) == (1, "STEP_UP_ON_LOSS")
        idx2, reason2 = AuxStore._next_stair_index(idx, -1.0, cfg, breaker_active=False, daily_pnl_before=-1.0)
        assert (idx2, reason2) == (2, "STEP_UP_ON_LOSS")
        idx3, reason3 = AuxStore._next_stair_index(idx2, 1.0, cfg, breaker_active=False, daily_pnl_before=-2.0)
        assert (idx3, reason3) == (0, "RESET_ON_WIN")

    def test_step_down_on_win_policy(self):
        cfg = self._cfg(stair_win_policy="STEP_DOWN_ON_WIN")
        idx, reason = AuxStore._next_stair_index(2, 1.0, cfg, breaker_active=False, daily_pnl_before=0.0)
        assert (idx, reason) == (1, "STEP_DOWN_ON_WIN")
        idx2, reason2 = AuxStore._next_stair_index(0, 1.0, cfg, breaker_active=False, daily_pnl_before=0.0)
        assert (idx2, reason2) == (0, "STEP_DOWN_ON_WIN")

    def test_breaker_holds_ladder_on_loss(self):
        cfg = self._cfg(stair_win_policy="RESET_ON_WIN")
        idx, reason = AuxStore._next_stair_index(2, -1.0, cfg, breaker_active=True, daily_pnl_before=-19.5)
        assert (idx, reason) == (2, "BREAKER_HOLD")

    def test_flat_pnl_holds(self):
        cfg = self._cfg()
        idx, reason = AuxStore._next_stair_index(2, 0.0, cfg, breaker_active=False, daily_pnl_before=0.0)
        assert (idx, reason) == (2, "FLAT_HOLD")


from state_store import StateStore
from tests.helpers import make_market, make_order_request


class TestPartialFillsStore:
    def _mk_store(self, tmp_path):
        return StateStore(tmp_path / "t.db")

    def _seed_buy(self, store, now=1000.0):
        m = make_market("M-PART", start_ts=now-10, end_ts=now+300)
        req = make_order_request(market_id=m.market_id, outcome="YES", side="BUY", price=0.4, qty=10.0, purpose="ENTRY", now_ts=now)
        store.create_order(req, now, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="ex1", dry_run=False)
        return m, req

    def _seed_sell(self, store, m, now=1100.0):
        req = make_order_request(market_id=m.market_id, outcome="YES", side="SELL", price=0.6, qty=10.0, purpose="TP", now_ts=now)
        store.create_order(req, now, status="OPEN", exchange_order_hash=req.order_hash, exchange_order_id="ex2", dry_run=False)
        return req

    def test_partial_buy_then_fill(self, tmp_path):
        store = self._mk_store(tmp_path)
        m, buy = self._seed_buy(store)
        r1 = store.apply_fill(buy.local_order_id, 0.4, 4.0, 1001.0)
        assert r1.order.status == "PARTIALLY_FILLED"
        assert r1.order.filled_qty == 4.0
        assert r1.position.remaining_qty == 4.0
        r2 = store.apply_fill(buy.local_order_id, 0.4, 0.0, 1002.0, cumulative_filled_qty=4.0, cumulative_avg_price=0.4)
        assert r2.order.filled_qty == 4.0
        r3 = store.apply_fill(buy.local_order_id, 0.4, 6.0, 1003.0)
        assert r3.order.status == "FILLED"
        assert r3.order.filled_qty == 10.0
        assert r3.position.remaining_qty == 10.0

    def test_two_fills_weighted_avg_price(self, tmp_path):
        store = self._mk_store(tmp_path)
        m, buy = self._seed_buy(store)
        store.apply_fill(buy.local_order_id, 0.4, 4.0, 1001.0)
        r = store.apply_fill(buy.local_order_id, 0.5, 6.0, 1002.0)
        assert r.order.status == "FILLED"
        assert abs((r.order.avg_fill_price or 0) - 0.46) < 1e-6

    def test_sell_partial_reduces_remaining(self, tmp_path):
        store = self._mk_store(tmp_path)
        m, buy = self._seed_buy(store)
        store.apply_fill(buy.local_order_id, 0.4, 10.0, 1001.0)
        sell = self._seed_sell(store, m)
        r1 = store.apply_fill(sell.local_order_id, 0.6, 4.0, 1101.0)
        assert r1.order.status == "PARTIALLY_FILLED"
        assert r1.position.remaining_qty == 6.0
        assert r1.position.state == "OPEN"
        assert r1.position.realized_pnl > 0
        r2 = store.apply_fill(sell.local_order_id, 0.6, 6.0, 1102.0)
        assert r2.order.status == "FILLED"
        assert r2.position.remaining_qty == 0.0
        assert r2.position.state == "FLAT"

    def test_cumulative_avg_price_delta_not_double_counted(self, tmp_path):
        store = self._mk_store(tmp_path)
        m, buy = self._seed_buy(store)
        store.apply_fill(buy.local_order_id, 0.4, 0.0, 1001.0, cumulative_filled_qty=4.0, cumulative_avg_price=0.4)
        r = store.apply_fill(buy.local_order_id, 0.46, 0.0, 1002.0, cumulative_filled_qty=10.0, cumulative_avg_price=0.46)
        assert r.order.status == "FILLED"
        assert abs((r.order.avg_fill_price or 0) - 0.46) < 1e-6
        assert abs(r.position.total_qty - 10.0) < 1e-6
