from __future__ import annotations

from dataclasses import dataclass, asdict
from decimal import Decimal, ROUND_DOWN
from typing import Any, Literal

Direction = Literal["UP", "DOWN"]
Outcome = Literal["YES", "NO"]


def outcome_for_direction(direction: Direction) -> Outcome:
    return "YES" if direction == "UP" else "NO"


def direction_for_outcome(outcome: str) -> Direction | None:
    o = str(outcome or "").upper()
    if o == "YES":
        return "UP"
    if o == "NO":
        return "DOWN"
    return None


@dataclass(slots=True)
class StreakState:
    streak: int = 0  # positive=UP streak, negative=DOWN streak
    last_market_id: str = ""
    last_outcome: str = ""  # YES/NO
    last_resolved_direction: str = ""  # UP/DOWN

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def update_streak(state: StreakState, *, market_id: str, resolved_outcome: str) -> StreakState:
    """Update streak from a settled/resolved market outcome. Idempotent by market_id."""
    mid = str(market_id or "")
    outcome = str(resolved_outcome or "").upper()
    if not mid or outcome not in ("YES", "NO"):
        return state
    if state.last_market_id == mid:
        return state
    direction = "UP" if outcome == "YES" else "DOWN"
    if state.last_resolved_direction == direction:
        streak = state.streak + 1 if direction == "UP" else state.streak - 1
    else:
        streak = 1 if direction == "UP" else -1
    return StreakState(streak=streak, last_market_id=mid, last_outcome=outcome, last_resolved_direction=direction)


def decide_streak_action(streak: int) -> dict[str, Any]:
    """Return target direction and rule based on streak.

    streak > 0 means previous periods resolved UP (YES) consecutively.
    streak < 0 means previous periods resolved DOWN (NO) consecutively.

    Rules (always reverse by streak direction):
    - 1~2 连阳 (streak 1..2)   -> 买跌 (NO)
    - 1~2 连阴 (streak -1..-2) -> 买涨 (YES)
    - >=3 连阳 (streak >= 3)   -> 买跌 (NO)
    - <=-3 连阴 (streak <= -3) -> 买涨 (YES)
    """
    s = int(streak)
    if s == 0:
        return {"rule": "NONE", "target_direction": None, "target_outcome": None, "reason": "no_history"}
    if s >= 3:
        return {"rule": "REVERSE_3PLUS", "target_direction": "DOWN", "target_outcome": "NO", "reason": f"streak_up_{s}_reverse"}
    if s <= -3:
        return {"rule": "REVERSE_3PLUS", "target_direction": "UP", "target_outcome": "YES", "reason": f"streak_down_{abs(s)}_reverse"}
    if s > 0:
        # 1~2 连阳 -> 买跌
        return {"rule": "REVERSE_1_2", "target_direction": "DOWN", "target_outcome": "NO", "reason": f"streak_up_{s}_reverse"}
    # 1~2 连阴 -> 买涨
    return {"rule": "REVERSE_1_2", "target_direction": "UP", "target_outcome": "YES", "reason": f"streak_down_{abs(s)}_reverse"}


def discount_entry_price(*, best_ask: float, discount_ticks: int, tick_size: float, cap_price: float | None = None) -> dict[str, Any]:
    """Compute a discounted maker buy price.

    discount_ticks >= 0 means bid lower than ask by that many ticks.
    cap_price (optional) is an absolute max entry price.
    Returns dict with ok/price/reason.
    """
    tick = Decimal(str(tick_size))
    ask = Decimal(str(best_ask))
    if ask <= 0 or ask >= 1:
        return {"ok": False, "price": None, "reason": "bad_ask"}
    dt = max(0, int(discount_ticks))
    price = (ask - (Decimal(dt) * tick)).quantize(tick, rounding=ROUND_DOWN)
    if price <= 0:
        return {"ok": False, "price": None, "reason": "discount_too_deep"}
    if cap_price is not None:
        cap = Decimal(str(cap_price)).quantize(tick, rounding=ROUND_DOWN)
        if price > cap:
            return {"ok": False, "price": float(price), "reason": "discount_cap_exceeded", "cap": float(cap)}
    return {"ok": True, "price": float(price), "reason": "ok"}


def double_take_profit_price(*, avg_fill_price: float, tick_size: float, cap: float = 0.99) -> float:
    tick = Decimal(str(tick_size))
    entry = Decimal(str(avg_fill_price))
    raw = entry * Decimal("2")
    # round down to tick to avoid invalid over-precision/over-cap surprises
    px = (raw / tick).to_integral_value(rounding=ROUND_DOWN) * tick
    cap_d = Decimal(str(cap)).quantize(tick, rounding=ROUND_DOWN)
    if px > cap_d:
        px = cap_d
    if px <= 0:
        px = tick
    return float(px)
