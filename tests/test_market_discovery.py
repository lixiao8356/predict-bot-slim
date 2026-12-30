from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from api_client import PredictAPIError
from config import ConfigManager
from market_discovery import (
    MarketDiscovery,
    MarketDiscoveryError,
    SyntheticMarketFeed,
    detect_timeframe,
    is_btc_updown,
    parse_orderbook_payload,
    parse_ts,
)
from models import BookLevel, CancelReport, Market, OrderBook, SideBook
from tests.helpers import make_book, make_market, make_settings


def _iso(ts: float) -> str:
    from datetime import datetime, timezone

    return datetime.fromtimestamp(ts, timezone.utc).isoformat().replace("+00:00", "Z")


def _configured_manager(tmp_path: Path, **cfg: Any) -> ConfigManager:
    settings = make_settings(tmp_path)
    runtime = tmp_path / "runtime_config.json"
    runtime.write_text(json.dumps(cfg), encoding="utf-8") if cfg else None
    return ConfigManager(settings)


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.series: dict[str, Any] = {}
        self.markets: list[Any] = []
        self.category: dict[str, Any] = {}
        self.orderbook: Any = None
        self.default_error = PredictAPIError(404, "not found", code="not_found")

    async def get_series_rounds(self, slug: str, params: dict[str, Any] | None = None):
        self.calls.append(("series", slug, params))
        value = self.series.get(slug)
        if value is None:
            raise self.default_error
        if isinstance(value, Exception):
            raise value
        return value

    async def get_markets(self, params: dict[str, Any] | None = None):
        self.calls.append(("markets", params))
        if not self.markets:
            raise self.default_error
        value = self.markets.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    async def get_category(self, slug: str):
        self.calls.append(("category", slug))
        value = self.category.get(slug)
        if value is None:
            raise self.default_error
        if isinstance(value, Exception):
            raise value
        return value

    async def get_orderbook(self, market_id: str):
        self.calls.append(("orderbook", market_id))
        if self.orderbook is None:
            raise self.default_error
        if isinstance(self.orderbook, Exception):
            raise self.orderbook
        return self.orderbook


class FakeBroker:
    def __init__(self, report: CancelReport | None = None, exc: Exception | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.report = report if report is not None else CancelReport(cancelled=["old-open-1"])
        self.exc = exc

    async def cancel_all_open(self, reason: str, now_ts: float, market_id: str | None = None) -> CancelReport:
        self.calls.append({"reason": reason, "now_ts": now_ts, "market_id": market_id})
        if self.exc is not None:
            raise self.exc
        return self.report


def _round(
    market_id: str = "101",
    *,
    start: float = 2000.0,
    end: float = 5600.0,
    protocol: str = "PREDICT",
    title: str = "Bitcoin Up or Down - 1 Hour",
    slug: str = "round-slug",
    trading_status: str = "OPEN",
    condition: str = "0x" + "cd" * 32,
) -> dict[str, Any]:
    return {
        "startsAt": _iso(start),
        "endsAt": _iso(end),
        "protocol": protocol,
        "slug": slug,
        "seriesSlug": "btc-updown-1h",
        "markets": [
            {
                "id": market_id,
                "conditionId": condition,
                "title": title,
                "tradingStatus": trading_status,
                "decimalPrecision": 2,
                "feeRateBps": 0,
                "outcomes": [
                    {"name": "Up", "onChainId": "1111111111111111111"},
                    {"name": "Down", "onChainId": "2222222222222222222"},
                ],
            }
        ],
    }


def _legacy_market(
    market_id: str = "legacy-1",
    *,
    title: str = "Bitcoin Up or Down - 1 Hour",
    category: str = "bitcoin-up-or-down-1-hour",
    protocol: str = "PREDICT",
) -> dict[str, Any]:
    return {
        "id": market_id,
        "conditionId": "0x" + "ef" * 32,
        "question": title,
        "title": title,
        "categorySlug": category,
        "protocol": protocol,
        "tradingStatus": "OPEN",
        "status": "REGISTERED",
        "createdAt": "2026-01-01T00:00:00Z",
        "decimalPrecision": 2,
        "outcomes": [
            {"name": "Yes", "onChainId": "3333333333333333333"},
            {"name": "No", "onChainId": "4444444444444444444"},
        ],
    }


def _live_discovery(tmp_path: Path, client: FakeClient, broker: FakeBroker | None = None, *, now: float = 2500.0, **settings_overrides: Any):
    settings = make_settings(
        tmp_path,
        api_key="test-key-123",
        dry_run=True,
        discovery_interval=1.0,
        **settings_overrides,
    )
    cm = _configured_manager(tmp_path, timeframe="1h")
    broker = broker or FakeBroker()
    discovery = MarketDiscovery(settings, client, broker, cm, clock=lambda: now)
    return discovery, broker, cm


def test_parse_ts_handles_formats():
    assert parse_ts(None) is None and parse_ts("") is None and parse_ts(True) is None and parse_ts("garbage") is None
    assert parse_ts(1_767_225_600) == 1_767_225_600.0
    assert parse_ts(1_767_225_600_000) == 1_767_225_600.0
    assert parse_ts("1767225600") == 1_767_225_600.0
    assert parse_ts("1767225600000") == 1_767_225_600.0
    assert parse_ts("2026-01-01T00:00:00Z") == 1_767_225_600.0
    assert parse_ts("2026-01-01T08:00:00+08:00") == 1_767_225_600.0


@pytest.mark.parametrize(
    "fields,expected",
    [
        (["btc-updown-5m"], "5m"),
        (["btc-updown-15m"], "15m"),
        (["btc-updown-1h"], "1h"),
        (["btc-updown-4h"], "4h"),
        (["btc-updown-24h"], "24h"),
        (["btc-updown-1d"], "24h"),
        (["Bitcoin Up or Down - 5 minutes"], "5m"),
        (["Bitcoin Up or Down - 15 min"], "15m"),
        (["Bitcoin Up or Down - 1 Hour"], "1h"),
        (["Bitcoin Up or Down - 4 hours"], "4h"),
        (["Bitcoin Up or Down - 24 hours"], "24h"),
        (["Bitcoin Up or Down - 1 day"], "24h"),
        (["Bitcoin Up or Down - hourly"], "1h"),
        (["Bitcoin Up or Down - daily"], "24h"),
        (["btc-updown-1h | btc-updown-24h"], "1h"),  # 明确 slug 优先
        (["Bitcoin Up or Down"], None),
        (["btc-updown-25m"], None),
    ],
)
def test_detect_timeframe(fields, expected):
    assert detect_timeframe(fields) == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ({"title": "Bitcoin Up or Down - 1 Hour"}, True),
        ({"question": "BTC Up or Down - 5 minutes"}, True),
        ({"title": "Bitcoin Up or Down", "seriesSlug": "btc-updown-1h"}, True),
        ({"title": "Ethereum Up or Down - 1 Hour"}, False),
        ({"title": "Solana Up or Down - 5 minutes"}, False),
        ({"title": "Bitcoin Up or Down vs Ethereum Up or Down"}, False),
        ({"title": "Bitcoin price prediction"}, False),
        ({}, False),
    ],
)
def test_is_btc_updown(raw, expected):
    assert is_btc_updown(raw) is expected


def test_parse_orderbook_yes_axis_and_no_complement():
    market = make_market("OB-1", decimal_precision=2)
    payload = {
        "success": True,
        "data": {
            "asks": [[0.30, 100], [0.28, 50]],
            "bids": [{"price": "0.26", "size": "150"}, {"price": 0.24, "size": 200}],
        },
    }
    book = parse_orderbook_payload(payload, market, 1234.5)
    assert book.market_id == "OB-1" and book.source == "live" and book.ts == 1234.5
    assert [(l.price, l.size) for l in book.yes.asks] == [(0.28, 50.0), (0.30, 100.0)]
    assert [(l.price, l.size) for l in book.yes.bids] == [(0.26, 150.0), (0.24, 200.0)]
    # NO ask = 1 - YES bid（升序、数量不变）；NO bid = 1 - YES ask（降序、数量不变）
    assert [(l.price, l.size) for l in book.no.asks] == [(0.74, 150.0), (0.76, 200.0)]
    assert [(l.price, l.size) for l in book.no.bids] == [(0.72, 50.0), (0.70, 100.0)]
    assert book.best_ask("YES").price == 0.28 and book.best_bid("YES").price == 0.26
    assert book.best_ask("NO").price == 0.74 and book.best_bid("NO").price == 0.72

    # 支持 data.orderbook 包装与 dict 级数据，忽略非法档位
    wrapped = {"data": {"orderbook": {"asks": [{"price": 0.40, "size": 10}, [1.0, 5], [0.0, 5], [0.35, 0]], "bids": []}}}
    book2 = parse_orderbook_payload(wrapped, market, 1.0)
    assert [(l.price, l.size) for l in book2.yes.asks] == [(0.40, 10.0)]
    assert book2.yes.bids == [] and book2.no.asks == [] and [(l.price, l.size) for l in book2.no.bids] == [(0.60, 10.0)]

    with pytest.raises(MarketDiscoveryError):
        parse_orderbook_payload({"data": []}, market, 1.0)  # type: ignore[arg-type]
    with pytest.raises(MarketDiscoveryError):
        parse_orderbook_payload(None, market, 1.0)  # type: ignore[arg-type]


def test_synthetic_feed_deterministic_six_scenario_cycle():
    feed = SyntheticMarketFeed(origin_ts=1000.0, clock=lambda: 1000.0)
    # cycle 0: YES win，ratio=0.10 -> fair 0.28 -> ask 0.30 / bid 0.26
    m0 = feed.market_at("5m", 1030.0)
    assert m0.market_id == "SYN-5m-1000-0" and m0.start_ts == 1000.0 and m0.end_ts == 1300.0
    assert m0.source == "synthetic" and m0.is_synthetic and m0.protocol == "PREDICT"
    assert m0.yes_token_id.isdigit() and m0.no_token_id.isdigit() and m0.yes_token_id != m0.no_token_id
    assert "YES 胜" in m0.title
    b0 = feed.book_at(m0, 1030.0)
    assert b0.source == "synthetic"
    assert b0.best_ask("YES").price == 0.30 and b0.best_bid("YES").price == 0.26
    assert b0.best_ask("YES").size == 150.0
    assert [l.price for l in b0.yes.asks] == [0.30, 0.31, 0.32]
    assert [l.size for l in b0.yes.asks] == [150.0, 220.0, 300.0]
    assert b0.best_ask("NO").price == 0.74 and b0.best_bid("NO").price == 0.70

    # ratio=0.17 -> fair 0.24 -> ask 0.26 可触发影子 Maker 成交（限价 0.27）
    b_fill = feed.book_at(m0, 1000.0 + 0.17 * 300.0)
    assert b_fill.best_ask("YES").price == 0.26

    # ratio=0.60 -> fair 0.47 -> bid 0.45（TP1）
    b_tp1 = feed.book_at(m0, 1000.0 + 0.60 * 300.0)
    assert b_tp1.best_bid("YES").price == 0.45 and b_tp1.best_ask("YES").price == 0.49
    # ratio=0.80 -> fair 0.62 -> bid 0.60（TP2）
    b_tp2 = feed.book_at(m0, 1000.0 + 0.80 * 300.0)
    assert b_tp2.best_bid("YES").price == 0.60

    # cycle 1: NO loss -> NO 折价，ratio 0.10 时 NO ask=0.30
    m1 = feed.market_at("5m", 1300.0 + 30.0)
    assert m1.market_id == "SYN-5m-1000-1" and "NO 亏" in m1.title and m1.yes_token_id != m0.yes_token_id
    b1 = feed.book_at(m1, 1300.0 + 30.0)
    assert b1.best_ask("NO").price == 0.30 and b1.best_bid("NO").price == 0.26
    # cycle 1 尾盘 ratio=0.85 -> NO fair 0.17, bid 0.15 <= 止损 0.20
    b1_stop = feed.book_at(m1, 1300.0 + 0.85 * 300.0)
    assert b1_stop.best_bid("NO").price == 0.15

    # cycle 2/5: 无入场横盘 -> fair 0.50 -> ask 0.52（高于上限 0.32）
    m2 = feed.market_at("5m", 1600.0 + 60.0)
    assert "无入场" in m2.title and "横盘" in m2.title
    b2 = feed.book_at(m2, 1600.0 + 60.0)
    assert b2.best_ask("YES").price == 0.52 and b2.best_ask("NO").price == 0.52
    # cycle 3: YES loss；cycle 4: NO win；cycle 6 回到 cycle 0 场景
    assert "YES 亏" in feed.market_at("5m", 1900.0 + 10.0).title
    assert "NO 胜" in feed.market_at("5m", 2200.0 + 10.0).title and feed.book_at(feed.market_at("5m", 2200.0 + 30.0), 2230.0).best_ask("NO").price == 0.30
    assert "无入场" in feed.market_at("5m", 2500.0 + 10.0).title
    m6 = feed.market_at("5m", 2800.0 + 30.0)
    assert m6.market_id == "SYN-5m-1000-6" and "YES 胜" in m6.title
    # 其他周期按各自周期秒数划分
    m15 = feed.market_at("15m", 1000.0 + 900.0 + 100.0)
    assert m15.market_id == "SYN-15m-1000-1" and m15.end_ts - m15.start_ts == 900.0


async def test_live_series_round_selection_uses_starts_ends_and_skips_inactive(tmp_path):
    client = FakeClient()
    now = 1_767_225_600.0 + 3600.0 + 100.0  # 2026-01-01 01:01:40 UTC
    expired = _round("expired", start=now - 7200, end=now - 3600)
    future = _round("future", start=now + 600, end=now + 4200)
    closed = _round("closed", start=now - 100, end=now + 3500, trading_status="CLOSED")
    not_btc = _round("eth", start=now - 100, end=now + 3500, title="Ethereum Up or Down - 1 Hour")
    valid = _round("active-101", start=now - 100, end=now + 3500, slug="btc-updown-1h-0100")
    valid["markets"].append(
        {
            "id": "missing-condition",
            "title": "Bitcoin Up or Down - 1 Hour",
            "outcomes": [{"name": "Yes", "onChainId": "1"}, {"name": "No", "onChainId": "2"}],
        }
    )
    client.series["btc-updown-1h"] = {"data": [expired, future, closed, not_btc, valid]}
    discovery, broker, _ = _live_discovery(tmp_path, client, now=now)

    market = await discovery.refresh(now)
    assert market is not None and market.market_id == "active-101"
    assert market.timeframe == "1h" and market.protocol == "PREDICT"
    assert market.start_ts == now - 100 and market.end_ts == now + 3500
    assert market.condition_id == "0x" + "cd" * 32
    assert market.yes_token_id == "1111111111111111111" and market.no_token_id == "2222222222222222222"
    assert market.category_slug == "btc-updown-1h-0100" and market.series_slug == "btc-updown-1h"
    assert market.source == "live" and market.is_synthetic is False
    assert market.title == "Bitcoin Up or Down - 1 Hour"
    assert broker.calls == []  # 首次激活无旧单可撤
    assert discovery.data_source == "live"
    assert discovery.last_switch_ts == now
    switch_ts = discovery.last_switch_ts
    assert any(call[0] == "series" and call[1] == "btc-updown-1h" and call[2] == {"first": 10} for call in client.calls)
    assert all(call[0] != "markets" for call in client.calls)
    events = discovery.drain_events()
    assert any("已发现市场" in msg for _, msg in events)

    # 同一市场强制刷新：不撤单、不更新 last_switch_ts、不重复打印已发现日志
    market2 = await discovery.refresh(now + 0.5, force=True)
    assert market2 is not None and market2.market_id == "active-101"
    assert broker.calls == []
    assert discovery.last_switch_ts == switch_ts
    assert discovery.drain_events() == []
    assert discovery.last_error is None


async def test_live_series_falls_back_to_legacy_markets_and_category(tmp_path):
    client = FakeClient()
    now = 1_767_225_600.0 + 3700.0  # 2026-01-01 01:01:40 UTC
    # series 只有已过期轮次 -> 没有活跃候选，回退旧版市场
    client.series["btc-updown-1h"] = {"data": [_round("old", start=now - 7200, end=now - 3600)]}
    client.markets = [
        {
            "success": True,
            "cursor": "next",
            "data": [
                {"id": "eth-1", "title": "Ethereum Up or Down - 1 Hour", "categorySlug": "eth"},
                {"id": "btc-5m", "title": "Bitcoin Up or Down - 5 minutes", "categorySlug": "btc-5m"},
                _legacy_market("legacy-1"),
            ],
        }
    ]
    client.category["bitcoin-up-or-down-1-hour"] = {
        "data": {
            "category": {
                "startsAt": _iso(1_767_225_600.0 + 3600.0),
                "endsAt": _iso(1_767_225_600.0 + 7200.0),
                "protocol": "LEGACY",
                "seriesSlug": "btc-updown-1h",
            }
        }
    }
    discovery, broker, _ = _live_discovery(tmp_path, client, now=now)

    market = await discovery.refresh(now)
    assert market is not None and market.market_id == "legacy-1"
    assert market.timeframe == "1h" and market.protocol == "PREDICT"  # 市场自身 protocol 优先于 category
    assert market.start_ts == 1_767_225_600.0 + 3600.0
    assert market.end_ts == 1_767_225_600.0 + 7200.0
    assert market.yes_token_id == "3333333333333333333" and market.no_token_id == "4444444444444444444"
    assert market.source == "live" and market.category_slug == "bitcoin-up-or-down-1-hour"
    # 1h 依次尝试 btc-updown-1h 与 btc-updown-60m 两个轮次 slug，均无活跃轮次后回退旧版市场
    assert [c[1] for c in client.calls if c[0] == "series"] == ["btc-updown-1h", "btc-updown-60m"]
    assert [c[0] for c in client.calls].count("markets") == 1
    assert [c[0] for c in client.calls].count("category") == 1
    # get_category 结果缓存 300 秒
    client.series.clear()
    client.markets = [{"data": [_legacy_market("legacy-2")]}]
    await discovery.refresh(now + 100, force=True)  # 新 market id -> 撤销旧挂单
    assert [c[0] for c in client.calls].count("category") == 1
    assert discovery.current_market.market_id == "legacy-2"
    assert len(broker.calls) == 1 and broker.calls[0]["market_id"] == "legacy-1"


async def test_live_series_5m_slug_request(tmp_path):
    """5m 周期直接请求 btc-updown-5m 轮次，不再猜测 created_at 对齐。"""
    client = FakeClient()
    now = 1000.0
    rnd = _round("m5", start=900.0, end=1200.0, title="Bitcoin Up or Down - 5 minutes")
    rnd["seriesSlug"] = "btc-updown-5m"
    client.series["btc-updown-5m"] = {"data": [rnd]}
    settings = make_settings(tmp_path, api_key="test-key-123", dry_run=True)
    cm = _configured_manager(tmp_path)  # 默认 5m
    discovery = MarketDiscovery(settings, client, FakeBroker(), cm, clock=lambda: now)
    market = await discovery.refresh(now)
    assert market is not None and market.market_id == "m5" and market.timeframe == "5m"
    assert market.start_ts == 900.0 and market.end_ts == 1200.0
    assert client.calls[0][0] == "series" and client.calls[0][1] == "btc-updown-5m"


async def test_no_api_key_dry_run_uses_synthetic_and_switches_with_cancel(tmp_path):
    class ExplodingClient:
        async def get_series_rounds(self, *a, **k):
            raise AssertionError("无 Key 的 DRY_RUN 不应访问官方私有/公共接口")

        async def get_markets(self, *a, **k):
            raise AssertionError("不应调用")

    settings = make_settings(tmp_path, api_key="", dry_run=True, discovery_interval=1.0)
    cm = _configured_manager(tmp_path)
    broker = FakeBroker(CancelReport(cancelled=["syn-old"]))
    discovery = MarketDiscovery(settings, ExplodingClient(), broker, cm, clock=lambda: 1000.0)

    m0 = await discovery.refresh(1000.0)
    assert m0 is not None and m0.market_id == "SYN-5m-1000-0" and m0.is_synthetic
    assert discovery.data_source == "synthetic" and discovery.using_synthetic
    assert discovery.fallback_reason and "API_KEY" in discovery.fallback_reason
    assert discovery.last_error is None and broker.calls == []
    assert discovery.last_switch_ts == 1000.0

    # 同一周期内刷新：不撤单
    m0b = await discovery.refresh(1001.0)
    assert m0b is not None and m0b.market_id == m0.market_id
    assert broker.calls == []

    # 进入下一周期：先撤上一场未成交挂单再切换
    m1 = await discovery.refresh(1300.0)
    assert m1 is not None and m1.market_id == "SYN-5m-1000-1"
    assert len(broker.calls) == 1
    assert broker.calls[0]["market_id"] == "SYN-5m-1000-0"
    assert broker.calls[0]["now_ts"] == 1300.0
    assert "切换" in broker.calls[0]["reason"]
    events = discovery.drain_events()
    assert any("切换前清理旧周期挂单" in msg for _, msg in events)
    assert any("切换市场" in msg for _, msg in events)
    # 模拟盘口来自同一 feed
    book = await discovery.get_book(m1, 1330.0)
    assert book.source == "synthetic" and book.best_ask("NO").price == 0.30


async def test_live_failure_dry_run_falls_back_to_synthetic_when_no_live_market(tmp_path):
    class FailingClient:
        async def get_series_rounds(self, *a, **k):
            raise PredictAPIError(401, "invalid api key", code="unauthorized", path="/v1/series/btc-updown-1h/rounds")

        async def get_markets(self, *a, **k):
            raise PredictAPIError(503, "down", code="unavailable")

        async def get_category(self, *a, **k):
            raise AssertionError("不应调用")

    settings = make_settings(tmp_path, api_key="test-key-123", dry_run=True, allow_synthetic_fallback=True)
    cm = _configured_manager(tmp_path, timeframe="1h")
    broker = FakeBroker()
    discovery = MarketDiscovery(settings, FailingClient(), broker, cm, clock=lambda: 5000.0)
    market = await discovery.refresh(5000.0)
    assert market is not None and market.is_synthetic and market.timeframe == "1h"
    assert market.market_id == "SYN-1h-5000-0"
    assert discovery.data_source == "synthetic"
    assert discovery.last_error and "PredictAPIError" in discovery.last_error
    assert discovery.fallback_reason and "回退本地模拟行情" in discovery.fallback_reason
    assert broker.calls == []
    events = discovery.drain_events()
    assert any(level == "warning" and "官方行情获取失败" in msg for level, msg in events)


async def test_live_failure_keeps_unexpired_live_market_without_synthetic_mix(tmp_path):
    class FailingClient:
        async def get_series_rounds(self, *a, **k):
            raise PredictAPIError(503, "down", code="unavailable")

        async def get_markets(self, *a, **k):
            raise PredictAPIError(503, "down", code="unavailable")

    now = 1500.0
    live = make_market("live-1", protocol="PREDICT", start_ts=1000.0, end_ts=2000.0, source="live")
    for allow_fallback in (True, False):
        client = FailingClient()
        settings = make_settings(tmp_path, api_key="test-key-123", dry_run=True, allow_synthetic_fallback=allow_fallback)
        cm = _configured_manager(tmp_path, timeframe="5m")
        broker = FakeBroker()
        discovery = MarketDiscovery(settings, client, broker, cm, clock=lambda: now)
        discovery.current_market = live
        discovery.next_refresh_ts = 2000.0  # 未到定时刷新
        # 未到刷新时间直接复用，不访问接口
        assert await discovery.refresh(now) is live
        # 强制刷新失败：旧 live 尚未过期 -> 保留旧市场，绝不切换为模拟盘口
        result = await discovery.refresh(now, force=True)
        assert result is live and result.is_synthetic is False
        assert discovery.current_market is live and discovery.data_source == "live"
        assert discovery.last_error is not None
        assert broker.calls == []
        events = discovery.drain_events()
        assert any(level == "warning" for level, _ in events)


async def test_live_failure_with_expired_old_market_cancels_before_clearing(tmp_path):
    class FailingClient:
        async def get_series_rounds(self, *a, **k):
            raise PredictAPIError(503, "down", code="unavailable")

        async def get_markets(self, *a, **k):
            raise PredictAPIError(503, "down", code="unavailable")

    now = 2500.0
    old = make_market("live-old", protocol="PREDICT", start_ts=1000.0, end_ts=2000.0, source="live")

    # 旧单清理成功 -> 当前市场清空（禁止模拟回退，不混用假盘口）
    settings = make_settings(tmp_path, api_key="test-key-123", dry_run=True, allow_synthetic_fallback=False)
    broker_ok = FakeBroker(CancelReport(cancelled=["old-1"]))
    discovery = MarketDiscovery(settings, FailingClient(), broker_ok, _configured_manager(tmp_path, timeframe="5m"), clock=lambda: now)
    discovery.current_market = old
    result = await discovery.refresh(now, force=True)
    assert result is None and discovery.current_market is None
    assert len(broker_ok.calls) == 1 and broker_ok.calls[0]["market_id"] == "live-old"
    assert broker_ok.calls[0]["reason"] == "旧周期到期清理未成交挂单"
    assert any("旧周期到期清理挂单" in msg for _, msg in discovery.drain_events())

    # 旧单清理失败 -> 保留旧市场等待下一轮重试，不误以为已清空
    broker_fail = FakeBroker(CancelReport(failed=["old-1"]))
    discovery2 = MarketDiscovery(settings, FailingClient(), broker_fail, _configured_manager(tmp_path, timeframe="5m"), clock=lambda: now)
    discovery2.current_market = old
    result2 = await discovery2.refresh(now, force=True)
    assert result2 is old and discovery2.current_market is old
    assert len(broker_fail.calls) == 1
    events = discovery2.drain_events()
    assert any(level == "error" and "旧周期挂单清理未完成" in msg for level, msg in events)


async def test_live_switch_cancels_old_orders_and_blocks_on_failure(tmp_path):
    client = FakeClient()
    now = 2500.0
    client.series["btc-updown-1h"] = {"data": [_round("101", start=2000.0, end=5600.0)]}
    broker = FakeBroker(CancelReport(cancelled=["old-1"]))
    discovery, _, _ = _live_discovery(tmp_path, client, broker, now=now)
    m1 = await discovery.refresh(now)
    assert m1.market_id == "101"
    discovery.drain_events()

    # 切换到新轮次 -> 先撤旧市场挂单
    client.series["btc-updown-1h"] = {"data": [_round("102", start=2000.0, end=5600.0)]}
    m2 = await discovery.refresh(now + 1.0, force=True)
    assert m2 is not None and m2.market_id == "102"
    assert len(broker.calls) == 1 and broker.calls[0]["market_id"] == "101"
    assert "切换" in broker.calls[0]["reason"]
    assert discovery.last_switch_ts == now + 1.0
    events = discovery.drain_events()
    assert any("切换前清理旧周期挂单" in msg for _, msg in events)
    assert any("切换市场" in msg for _, msg in events)

    # 撤单失败（report.failed）-> 保留旧市场，不激活新市场
    client.series["btc-updown-1h"] = {"data": [_round("103", start=2000.0, end=5600.0)]}
    broker.report = CancelReport(failed=["old-2"])
    result = await discovery.refresh(now + 2.0, force=True)
    assert result is not None and result.market_id == "102"
    assert discovery.current_market.market_id == "102"
    assert "撤单失败" in (discovery.last_error or "")
    assert len(broker.calls) == 2 and broker.calls[-1]["market_id"] == "102"
    events = discovery.drain_events()
    assert any(level == "error" and "切换前撤单失败" in msg for level, msg in events)

    # 撤单抛异常 -> 同样不切换
    broker.exc = RuntimeError("network down")
    result = await discovery.refresh(now + 3.0, force=True)
    assert result is not None and result.market_id == "102"
    assert "撤单异常" in (discovery.last_error or "") or "撤单失败" in (discovery.last_error or "")
    assert len(broker.calls) == 3
    events = discovery.drain_events()
    assert any(level == "error" and "切换前撤单异常" in msg for level, msg in events)


async def test_live_fetch_exception_never_returns_stale_book_for_new_cycle(tmp_path):
    """新周期切换失败（旧周期仍有效）时保留旧市场；旧市场盘口由 next step 重新拉取。"""
    client = FakeClient()
    now = 2500.0
    client.series["btc-updown-1h"] = {"data": [_round("101", start=2000.0, end=5600.0)]}
    broker = FakeBroker(CancelReport(failed=["x"]))
    discovery, _, _ = _live_discovery(tmp_path, client, broker, now=now)
    assert (await discovery.refresh(now)).market_id == "101"
    client.series["btc-updown-1h"] = {"data": [_round("102", start=2000.0, end=5600.0)]}
    # 撤单失败，返回旧市场（不会把 102 设为 current）
    res = await discovery.refresh(now + 1.0, force=True)
    assert res.market_id == "101"
    # 盘口读取仍使用传入 market，解析正常
    client.orderbook = {"data": {"asks": [[0.30, 100]], "bids": [[0.26, 100]]}}
    book = await discovery.get_book(res, now + 1.0)
    assert book.market_id == "101" and book.source == "live"
