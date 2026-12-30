"""共享数据模型：市场、盘口、订单与成交事件。

只使用标准库 dataclass，方便引擎、撮合层、持久化层与测试之间解耦。
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Literal

Outcome = Literal["YES", "NO"]
OrderSide = Literal["BUY", "SELL"]
Protocol = Literal["LEGACY", "PREDICT"]
PositionState = Literal["FLAT", "OPEN", "TP1_DONE"]

TIMEFRAME_SECONDS: dict[str, int] = {
    "5m": 5 * 60,
    "15m": 15 * 60,
    "1h": 60 * 60,
    "4h": 4 * 60 * 60,
    "24h": 24 * 60 * 60,
}

TIMEFRAMES: tuple[str, ...] = tuple(TIMEFRAME_SECONDS.keys())


def timeframe_minutes(timeframe: str) -> float:
    return TIMEFRAME_SECONDS[timeframe] / 60.0


@dataclass(slots=True)
class Market:
    market_id: str
    title: str
    condition_id: str
    timeframe: str
    start_ts: float
    end_ts: float
    yes_token_id: str
    no_token_id: str
    protocol: Protocol = "LEGACY"
    category_slug: str = ""
    series_slug: str = ""
    decimal_precision: int = 2
    fee_rate_bps: int = 0
    maker_fee_bps: int = 0
    is_neg_risk: bool = False
    is_yield_bearing: bool = False
    source: str = "live"  # "live" = 官方行情， "synthetic" = 本地模拟行情
    question: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def duration_seconds(self) -> float:
        return max(1.0, float(TIMEFRAME_SECONDS.get(self.timeframe, int(self.end_ts - self.start_ts))))

    @property
    def is_synthetic(self) -> bool:
        return self.source == "synthetic"

    def token_id(self, outcome: str) -> str:
        return self.yes_token_id if outcome == "YES" else self.no_token_id

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data.pop("raw", None)
        data["duration_seconds"] = self.duration_seconds
        data["is_synthetic"] = self.is_synthetic
        data["source_label"] = "本地模拟行情" if self.is_synthetic else "Predict 主网只读行情"
        data["yes_token_short"] = _short(self.yes_token_id)
        data["no_token_short"] = _short(self.no_token_id)
        data["condition_short"] = _short(self.condition_id)
        return data


def _short(value: str, head: int = 8, tail: int = 6) -> str:
    if not value:
        return "—"
    return value if len(value) <= head + tail + 3 else f"{value[:head]}…{value[-tail:]}"


@dataclass(slots=True)
class BookLevel:
    price: float
    size: float

    @property
    def notional(self) -> float:
        return self.price * self.size

    def to_list(self) -> list[float]:
        return [round(self.price, 6), round(self.size, 6)]

    def to_dict(self) -> dict[str, float]:
        return {"price": round(self.price, 6), "size": round(self.size, 6), "notional": round(self.notional, 4)}


@dataclass(slots=True)
class SideBook:
    bids: list[BookLevel] = field(default_factory=list)
    asks: list[BookLevel] = field(default_factory=list)

    def best_bid(self) -> BookLevel | None:
        return self.bids[0] if self.bids else None

    def best_ask(self) -> BookLevel | None:
        return self.asks[0] if self.asks else None

    def to_dict(self) -> dict[str, Any]:
        bid = self.best_bid()
        ask = self.best_ask()
        return {
            "bids": [level.to_dict() for level in self.bids[:5]],
            "asks": [level.to_dict() for level in self.asks[:5]],
            "best_bid": bid.to_dict() if bid else None,
            "best_ask": ask.to_dict() if ask else None,
        }


@dataclass(slots=True)
class OrderBook:
    market_id: str
    yes: SideBook
    no: SideBook
    ts: float
    source: str = "live"

    def side(self, outcome: str) -> SideBook:
        return self.yes if outcome == "YES" else self.no

    def best_bid(self, outcome: str) -> BookLevel | None:
        return self.side(outcome).best_bid()

    def best_ask(self, outcome: str) -> BookLevel | None:
        return self.side(outcome).best_ask()

    def to_dict(self) -> dict[str, Any]:
        return {
            "market_id": self.market_id,
            "ts": self.ts,
            "source": self.source,
            "yes": self.yes.to_dict(),
            "no": self.no.to_dict(),
        }


@dataclass(slots=True)
class OrderRequest:
    """签名适配器构造出的完整下单请求（与交易所协议解耦）。"""

    local_order_id: str
    market_id: str
    protocol: Protocol
    outcome: Outcome
    side: OrderSide
    purpose: str  # ENTRY / TP1 / TP2 / STOP
    price: float
    qty: float
    notional_usdt: float
    is_post_only: bool
    exchange_path: str
    request_body: dict[str, Any]
    order_hash: str
    signature: str
    expiration: int
    simulated: bool
    created_at: float
    typed_data: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def token_or_position_id(self) -> str:
        order = self.request_body.get("data", {}).get("order") or self.request_body.get("order") or {}
        return str(order.get("tokenId") or order.get("positionId") or "")

    def to_meta(self) -> dict[str, Any]:
        return {
            "local_order_id": self.local_order_id,
            "exchange_path": self.exchange_path,
            "order_hash": self.order_hash,
            "is_post_only": self.is_post_only,
            "protocol": self.protocol,
            "purpose": self.purpose,
            "outcome": self.outcome,
            "simulated": self.simulated,
            "expiration": self.expiration,
        }


@dataclass(slots=True)
class FillEvent:
    local_order_id: str
    fill_price: float
    fill_qty: float
    reason: str = ""


@dataclass(slots=True)
class BrokerSubmitResult:
    accepted: bool
    local_order_id: str
    exchange_order_hash: str | None = None
    exchange_order_id: str | None = None
    fill: FillEvent | None = None
    message: str = ""


@dataclass(slots=True)
class BrokerTick:
    fills: list[FillEvent] = field(default_factory=list)
    messages: list[tuple[str, str]] = field(default_factory=list)  # (level, message)


@dataclass(slots=True)
class CancelReport:
    cancelled: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    remote_removed: int = 0
    remote_noop: int = 0
    remote_rejected: int = 0


@dataclass(slots=True)
class Position:
    market_id: str
    market_title: str
    timeframe: str
    outcome: str
    state: PositionState
    entry_price: float
    total_qty: float
    remaining_qty: float
    realized_pnl: float
    end_ts: float | None
    opened_at: str | None
    updated_at: str

    @property
    def cost_basis(self) -> float:
        return self.entry_price * self.remaining_qty

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["cost_basis"] = round(self.cost_basis, 6)
        data["unrealized_pnl"] = 0.0
        return data


@dataclass(slots=True)
class OrderRecord:
    local_order_id: str
    exchange_order_hash: str | None
    exchange_order_id: str | None
    market_id: str
    side: str
    outcome: str
    purpose: str
    price: float
    qty: float
    notional_usdt: float
    filled_qty: float
    avg_fill_price: float | None
    realized_pnl: float
    status: str
    is_post_only: bool
    protocol: str
    dry_run: bool
    created_at: str
    updated_at: str
    raw: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "local_order_id": self.local_order_id,
            "exchange_order_hash": self.exchange_order_hash,
            "exchange_order_hash_short": _short(self.exchange_order_hash or ""),
            "exchange_order_id": self.exchange_order_id,
            "market_id": self.market_id,
            "side": self.side,
            "outcome": self.outcome,
            "purpose": self.purpose,
            "price": self.price,
            "qty": self.qty,
            "notional_usdt": self.notional_usdt,
            "filled_qty": self.filled_qty,
            "avg_fill_price": self.avg_fill_price,
            "realized_pnl": round(self.realized_pnl, 8),
            "status": self.status,
            "is_post_only": self.is_post_only,
            "protocol": self.protocol,
            "dry_run": self.dry_run,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(slots=True)
class DailyStats:
    trade_date: str
    realized_pnl: float
    trades: int
    circuit_breaker: bool
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class FillResult:
    order: OrderRecord
    position: Position
    realized_delta: float
    daily: DailyStats
    state_before: str
    state_after: str
