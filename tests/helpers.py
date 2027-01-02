"""测试共享工具：临时配置、固定时钟、市场/盘口/订单构造、核心组件装配。"""
from __future__ import annotations

import dataclasses
import hashlib
import secrets
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from api_client import PredictClient
from auth_signer import AuthSigner
from broker import PaperBroker
from config import ConfigManager, Settings
from engine import TradingEngine
from market_discovery import MarketDiscovery
from models import BookLevel, Market, OrderBook, OrderRequest, SideBook
from state_store import StateStore


class Clock:
    def __init__(self, value: float = 1_000_000.0) -> None:
        self.value = float(value)

    def __call__(self) -> float:
        return self.value

    def set(self, value: float) -> float:
        self.value = float(value)
        return self.value

    def advance(self, delta: float) -> float:
        self.value += float(delta)
        return self.value


def make_settings(base_dir: Path | str, **overrides: Any) -> Settings:
    base = Path(base_dir)
    settings = Settings(
        api_key="",
        private_key="",
        wallet_address="",
        chain_id=56,
        api_base="https://api.predict.fun",
        ws_base="wss://ws.predict.fun/ws",
        dry_run=True,
        auto_start=False,
        allow_synthetic_fallback=True,
        host="127.0.0.1",
        port=0,
        log_level="WARNING",
        db_path=str(base / "predict_bot.db"),
        runtime_config_path=str(base / "runtime_config.json"),
        backup_dir=str(base / "backups"),
        env_file=str(base / ".env"),
        request_timeout=1.0,
        max_retries=2,
        retry_base_delay=0.0,
        retry_max_delay=0.0,
        poll_interval=0.2,
        discovery_interval=1.0,
        http_max_pages=2,
    )
    return dataclasses.replace(settings, **overrides)


def make_market(
    market_id: str = "M-1",
    *,
    timeframe: str = "5m",
    start_ts: float = 1000.0,
    end_ts: float = 1300.0,
    protocol: str = "PREDICT",
    source: str = "synthetic",
    title: str | None = None,
    yes_token_id: str = "1111111111111111111",
    no_token_id: str = "2222222222222222222",
    decimal_precision: int = 2,
    fee_rate_bps: int = 0,
    maker_fee_bps: int = 0,
) -> Market:
    return Market(
        market_id=market_id,
        title=title or f"Bitcoin Up or Down - {timeframe}",
        condition_id="0x" + "ab" * 32,
        timeframe=timeframe,
        start_ts=float(start_ts),
        end_ts=float(end_ts),
        yes_token_id=yes_token_id,
        no_token_id=no_token_id,
        protocol=protocol,  # type: ignore[arg-type]
        category_slug=f"bitcoin-up-or-down-{timeframe}",
        series_slug=f"btc-updown-{timeframe}",
        decimal_precision=decimal_precision,
        fee_rate_bps=fee_rate_bps,
        maker_fee_bps=maker_fee_bps,
        source=source,
        question=title or f"Bitcoin Up or Down - {timeframe}",
    )


def _side(bid: float | None, ask: float | None, ask_size: float, bid_size: float) -> SideBook:
    bids = [BookLevel(float(bid), float(bid_size))] if bid is not None else []
    asks = [BookLevel(float(ask), float(ask_size))] if ask is not None else []
    return SideBook(bids=bids, asks=asks)


def make_book(
    market: Market,
    *,
    outcome: str = "YES",
    bid: float | None = 0.26,
    ask: float | None = 0.30,
    ask_size: float = 150.0,
    bid_size: float = 150.0,
    ts: float = 1000.0,
) -> OrderBook:
    """构造与官方 YES 轴互补一致的盘口。

    YES ask=ask、YES bid=bid 时：NO ask=1-YES bid、NO bid=1-YES ask。
    若指定 outcome="NO"，则上述 ask/bid 表示 NO 方向的卖一/买一。
    """
    if outcome == "YES":
        yes = _side(bid, ask, ask_size, bid_size)
        no = _side(
            round(1.0 - ask, 4) if ask is not None else None,
            round(1.0 - bid, 4) if bid is not None else None,
            ask_size,
            bid_size,
        )
    else:
        no = _side(bid, ask, ask_size, bid_size)
        yes = _side(
            round(1.0 - ask, 4) if ask is not None else None,
            round(1.0 - bid, 4) if bid is not None else None,
            ask_size,
            bid_size,
        )
    return OrderBook(market_id=market.market_id, yes=yes, no=no, ts=float(ts), source=market.source)


def make_order_request(
    market_id: str = "M-1",
    *,
    side: str = "BUY",
    outcome: str = "YES",
    purpose: str = "ENTRY",
    price: float = 0.27,
    qty: float = 18.51,
    is_post_only: bool | None = None,
    protocol: str = "PREDICT",
    local_order_id: str | None = None,
    now_ts: float = 1000.0,
    simulated: bool = True,
) -> OrderRequest:
    oid = local_order_id or f"ord_{secrets.token_hex(8)}"
    if is_post_only is None:
        is_post_only = purpose == "ENTRY"
    order_hash = "0x" + hashlib.sha256(oid.encode("utf-8")).hexdigest()
    if protocol == "PREDICT":
        body: dict[str, Any] = {"order": {"tokenId": "111", "positionId": "111"}, "isPostOnly": is_post_only}
        path = "/v2/orders"
    else:
        body = {"data": {"order": {"tokenId": "111"}, "isPostOnly": is_post_only}}
        path = "/v1/orders"
    return OrderRequest(
        local_order_id=oid,
        market_id=market_id,
        protocol=protocol,  # type: ignore[arg-type]
        outcome=outcome,  # type: ignore[arg-type]
        side=side,  # type: ignore[arg-type]
        purpose=purpose,
        price=float(price),
        qty=float(qty),
        notional_usdt=round(float(price) * float(qty), 8),
        is_post_only=bool(is_post_only),
        exchange_path=path,
        request_body=body,
        order_hash=order_hash,
        signature="0x" + "00" * 65,
        expiration=0,
        simulated=simulated,
        created_at=float(now_ts),
    )


def build_core(settings: Settings, clock: Clock, *, with_engine: bool = True) -> SimpleNamespace:
    """装配真实组件（不启动后台循环、不访问网络）。"""
    config_manager = ConfigManager(settings)
    config_manager.ensure_runtime_file()
    store = StateStore(settings.db_path)
    client = PredictClient(settings)
    signer = AuthSigner(settings, client, clock=clock)
    client.attach_auth(signer)
    broker = PaperBroker(settings, store, signer, clock=clock)
    discovery = MarketDiscovery(settings, client, broker, config_manager, clock=clock)
    engine = TradingEngine(settings, config_manager, store, signer, client, broker, discovery, clock=clock) if with_engine else None
    return SimpleNamespace(
        settings=settings,
        config_manager=config_manager,
        store=store,
        client=client,
        signer=signer,
        broker=broker,
        discovery=discovery,
        engine=engine,
    )


class StubDiscovery:
    """引擎测试用可控市场发现：不访问网络，直接返回给定 market / book。"""

    def __init__(self, market: Market | None, book: OrderBook | None) -> None:
        self.current_market = market
        self.book = book
        self.events: list[tuple[str, str]] = []
        self.last_error: str | None = None
        self.fallback_reason: str | None = None
        self.fail_book = False
        self.refresh_calls = 0

    @property
    def data_source(self) -> str:
        if self.current_market is None:
            return "none"
        return "synthetic" if self.current_market.is_synthetic else "live"

    def drain_events(self) -> list[tuple[str, str]]:
        events, self.events = self.events, []
        return events

    async def refresh(self, now_ts: float | None = None, *, force: bool = False) -> Market | None:
        self.refresh_calls += 1
        return self.current_market

    async def get_book(self, market: Market, now_ts: float | None = None) -> OrderBook:
        if self.fail_book or self.book is None:
            raise RuntimeError("stub book unavailable")
        return self.book


def build_engine(core: SimpleNamespace, discovery: StubDiscovery, **engine_overrides: Any) -> TradingEngine:
    """用 StubDiscovery 替换真实发现组件，其余仍为真实组件。"""
    kwargs: dict[str, Any] = dict(
        settings=core.settings,
        config_manager=core.config_manager,
        store=core.store,
        signer=core.signer,
        client=core.client,
        broker=core.broker,
        discovery=discovery,
        clock=core.engine._clock if core.engine is not None else simple_clock(core),
    )
    kwargs.update(engine_overrides)
    return TradingEngine(**kwargs)


def simple_clock(core: SimpleNamespace):
    return core.broker._clock
