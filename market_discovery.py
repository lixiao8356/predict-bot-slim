"""多周期市场发现与盘口归一化。

数据来源：
- 实盘数据：Predict 官方 REST。优先读取 BTC Up/Down 周期系列
  ``GET /v1/series/{slug}/rounds``（轮次自带 startsAt / endsAt / protocol），
  再回退到 ``GET /v1/markets?status=OPEN`` 的旧版市场列表。
- 本地模拟：仅在 DRY_RUN 且未配置可用 API Key（或明确允许回退）时启用，
  行情带 ``source="synthetic"`` 标记，绝不冒充官方数据。

切换周期/市场前，先调用 broker.cancel_all_open 清理上一场未成交挂单，再激活新市场。
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timezone
from typing import Any, Iterable

from api_client import PredictAPIError
from config import ConfigManager, Settings
from models import (
    TIMEFRAME_SECONDS,
    TIMEFRAMES,
    BookLevel,
    Market,
    OrderBook,
    Protocol,
    SideBook,
)

logger = logging.getLogger("predict.discovery")

SERIES_SLUGS_BY_TIMEFRAME: dict[str, tuple[str, ...]] = {
    "5m": ("btc-updown-5m",),
    "15m": ("btc-updown-15m",),
    "1h": ("btc-updown-1h", "btc-updown-60m"),
    "4h": ("btc-updown-4h",),
    "24h": ("btc-updown-24h", "btc-updown-1d"),
}

_TF_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("24h", re.compile(r"(?<![a-z0-9])(?:24h|24[- ]?hours?|1d|1[- ]?days?|daily)(?![a-z0-9])")),
    ("4h", re.compile(r"(?<![a-z0-9])(?:4h|4[- ]?hours?)(?![a-z0-9])")),
    ("15m", re.compile(r"(?<![a-z0-9])(?:15m|15[- ]?min(?:ute)?s?)(?![a-z0-9])")),
    ("5m", re.compile(r"(?<![a-z0-9])(?:5m|5[- ]?min(?:ute)?s?)(?![a-z0-9])")),
    ("1h", re.compile(r"(?<![a-z0-9])(?:1h|60m|1[- ]?hours?|hourly)(?![a-z0-9])")),
]


class MarketDiscoveryError(RuntimeError):
    pass


def parse_ts(value: Any) -> float | None:
    """解析 ISO-8601 / 秒 / 毫秒时间戳为 UTC 秒。"""
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return number / 1000.0 if number > 1e12 else number
    text = str(value).strip()
    if not text:
        return None
    try:
        number = float(text)
        return number / 1000.0 if number > 1e12 else number
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _metadata_fields(raw: dict[str, Any], extra: Iterable[str] = ()) -> list[str]:
    fields: list[str] = list(extra)
    for key in ("seriesSlug", "categorySlug", "slug", "shortTitle", "title", "question", "name"):
        value = raw.get(key)
        if isinstance(value, str):
            fields.append(value)
    tags = raw.get("tags")
    if isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, dict) and isinstance(tag.get("name"), str):
                fields.append(tag["name"])
    return fields


def detect_timeframe(fields: Iterable[str]) -> str | None:
    """从 slug / 标题 / 标签中识别周期；24h 必须先于 4h、15m 必须先于 5m 匹配。"""
    joined = " | ".join(str(item) for item in fields if item).lower()
    # 同时出现多个周期标记时，以明确包含 "updown" 的 slug 为准
    slug_match = re.search(r"btc-updown-(5m|15m|1h|4h|24h|1d)\b", joined)
    if slug_match:
        token = slug_match.group(1)
        return "24h" if token == "1d" else token
    for timeframe, pattern in _TF_PATTERNS:
        if pattern.search(joined):
            return timeframe
    return None


def is_btc_updown(raw: dict[str, Any], extra: Iterable[str] = ()) -> bool:
    fields = _metadata_fields(raw, extra)
    joined = " | ".join(fields).lower()
    if not re.search(r"(?:bitcoin|btc)\s+up\s+or\s+down", joined):
        return False
    # 排除 ETH / BNB / SOL 等其他资产的 Up or Down
    for other in ("ethereum", " eth ", "bnb", "solana", " xrp", "dogecoin"):
        if re.search(rf"(?:^|[^a-z]){other.strip()}\s+up\s+or\s+down", joined):
            return False
    return True


def parse_orderbook_payload(payload: dict[str, Any], market: Market, now_ts: float) -> OrderBook:
    """官方 REST 盘口以 YES 为轴；转换出 NO 侧：NO ask = 1 - YES bid，NO bid = 1 - YES ask。"""
    if not isinstance(payload, dict):
        raise MarketDiscoveryError("盘口响应不是 JSON 对象")
    data: Any = payload.get("data", payload)
    if isinstance(data, dict) and isinstance(data.get("orderbook"), dict):
        data = data["orderbook"]
    if not isinstance(data, dict):
        raise MarketDiscoveryError("盘口响应缺少 data")

    precision = max(0, min(int(market.decimal_precision), 6))

    def _levels(items: Any) -> list[BookLevel]:
        levels: list[BookLevel] = []
        if not isinstance(items, list):
            return levels
        for item in items:
            if isinstance(item, dict):
                price_raw, size_raw = item.get("price"), item.get("size")
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                price_raw, size_raw = item[0], item[1]
            else:
                continue
            try:
                price, size = float(price_raw), float(size_raw)
            except (TypeError, ValueError):
                continue
            if 0.0 < price < 1.0 and size > 0.0:
                levels.append(BookLevel(price=round(price, 8), size=size))
        return levels

    yes_bids = sorted(_levels(data.get("bids")), key=lambda lv: lv.price, reverse=True)
    yes_asks = sorted(_levels(data.get("asks")), key=lambda lv: lv.price)

    def _complement(levels: list[BookLevel]) -> list[BookLevel]:
        result: list[BookLevel] = []
        for lv in levels:
            price = round(1.0 - lv.price, precision)
            if 0.0 < price < 1.0:
                result.append(BookLevel(price=price, size=lv.size))
        return result

    no_asks = sorted(_complement(yes_bids), key=lambda lv: lv.price)  # 由 YES 买盘推导，升序
    no_bids = sorted(_complement(yes_asks), key=lambda lv: lv.price, reverse=True)  # 由 YES 卖盘推导，降序
    return OrderBook(
        market_id=market.market_id,
        yes=SideBook(bids=yes_bids, asks=yes_asks),
        no=SideBook(bids=no_bids, asks=no_asks),
        ts=now_ts,
        source="live",
    )


def _extract_outcomes(raw: dict[str, Any]) -> tuple[str, str]:
    outcomes = raw.get("outcomes")
    if not isinstance(outcomes, list) or len(outcomes) < 2:
        raise MarketDiscoveryError(f"市场 {raw.get('id')} 缺少两个 outcome")
    mapped: dict[str, str] = {}
    ordered: list[str] = []
    for item in outcomes:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip().lower()
        token = str(item.get("onChainId") or item.get("positionId") or item.get("tokenId") or "").strip()
        if not token:
            continue
        ordered.append(token)
        if name in ("yes", "up", "higher", "over"):
            mapped["YES"] = token
        elif name in ("no", "down", "lower", "under"):
            mapped["NO"] = token
        elif item.get("indexSet") in (1, "1"):
            mapped.setdefault("YES", token)
        elif item.get("indexSet") in (2, "2"):
            mapped.setdefault("NO", token)
    if not mapped.get("YES") and len(ordered) >= 1:
        mapped["YES"] = ordered[0]
    if not mapped.get("NO") and len(ordered) >= 2:
        mapped["NO"] = ordered[1]
    if not mapped.get("YES") or not mapped.get("NO") or mapped["YES"] == mapped["NO"]:
        raise MarketDiscoveryError(f"市场 {raw.get('id')} 的 Up/Down token 无法映射")
    return mapped["YES"], mapped["NO"]


def _protocol_of(value: Any) -> Protocol:
    return "PREDICT" if str(value or "").upper() == "PREDICT" else "LEGACY"


def _build_market(
    raw: dict[str, Any],
    *,
    timeframe: str,
    start_ts: float,
    end_ts: float,
    protocol: Any,
    series_slug: str = "",
    category_slug: str = "",
) -> Market:
    if end_ts <= start_ts:
        raise MarketDiscoveryError(f"市场 {raw.get('id')} 的时间窗口无效：{start_ts} -> {end_ts}")
    market_id = raw.get("id")
    if market_id is None or str(market_id).strip() == "":
        raise MarketDiscoveryError("市场缺少 id")
    condition_id = str(raw.get("conditionId") or raw.get("condition_id") or "")
    if not condition_id:
        raise MarketDiscoveryError(f"市场 {market_id} 缺少 conditionId")
    yes_token, no_token = _extract_outcomes(raw)
    title = str(raw.get("title") or raw.get("question") or raw.get("name") or f"BTC Up or Down {timeframe}")
    question = str(raw.get("question") or title)
    try:
        precision = max(0, min(int(raw.get("decimalPrecision", 2)), 6))
    except (TypeError, ValueError):
        precision = 2
    try:
        fee_rate_bps = int(raw.get("feeRateBps") or 0)
    except (TypeError, ValueError):
        fee_rate_bps = 0
    try:
        maker_fee_bps = int(raw.get("makerFeeBps") or 0)
    except (TypeError, ValueError):
        maker_fee_bps = 0
    return Market(
        market_id=str(market_id),
        title=title,
        condition_id=condition_id,
        timeframe=timeframe,
        start_ts=float(start_ts),
        end_ts=float(end_ts),
        yes_token_id=yes_token,
        no_token_id=no_token,
        protocol=_protocol_of(protocol),
        category_slug=str(raw.get("categorySlug") or category_slug or ""),
        series_slug=str(raw.get("seriesSlug") or series_slug or ""),
        decimal_precision=precision,
        fee_rate_bps=fee_rate_bps,
        maker_fee_bps=maker_fee_bps,
        is_neg_risk=bool(raw.get("isNegRisk")),
        is_yield_bearing=bool(raw.get("isYieldBearing")),
        source="live",
        question=question,
        raw=raw,
    )


# ====================================================================== 本地模拟行情
SCENARIOS: list[dict[str, Any]] = [
    {"key": "yes_win", "name": "YES 胜 · TP1 → TP2", "direction": "YES", "kind": "win"},
    {"key": "no_loss", "name": "NO 亏 · 尾盘止损", "direction": "NO", "kind": "loss"},
    {"key": "none_a", "name": "无入场 · 横盘", "direction": None, "kind": "none"},
    {"key": "yes_loss", "name": "YES 亏 · 尾盘止损", "direction": "YES", "kind": "loss"},
    {"key": "no_win", "name": "NO 胜 · TP1 → TP2", "direction": "NO", "kind": "win"},
    {"key": "none_b", "name": "无入场 · 横盘", "direction": None, "kind": "none"},
]

# (起始比例, 结束比例, 方向侧 fair)。方向侧的卖一 = fair + 0.02，买一 = fair - 0.02。
# 0.08 触发折价观察 -> 挂 Maker 买单（limit = bid + tick = 0.27）
# 0.16 fair 降到 0.24，卖一 0.26 <= 0.27，模拟 Maker 成交
# 0.50 起 fair 0.47，买一 0.45 -> TP1；0.74 起 fair 0.62，买一 0.60 -> TP2
_WIN_SEGMENTS: list[tuple[float, float, float]] = [
    (0.00, 0.08, 0.50),
    (0.08, 0.16, 0.28),
    (0.16, 0.22, 0.24),
    (0.22, 0.50, 0.28),
    (0.50, 0.74, 0.47),
    (0.74, 1.01, 0.62),
]

# 0.80 起进入 5m 的尾盘止损窗（最后 1 分钟），买一跌到 0.15 <= 0.20 -> 止损全平
_LOSS_SEGMENTS: list[tuple[float, float, float]] = [
    (0.00, 0.08, 0.50),
    (0.08, 0.16, 0.28),
    (0.16, 0.22, 0.24),
    (0.22, 0.50, 0.28),
    (0.50, 0.80, 0.30),
    (0.80, 1.01, 0.17),
]


def _segment_fair(segments: list[tuple[float, float, float]], ratio: float) -> float:
    for start, end, fair in segments:
        if start <= ratio < end:
            return fair
    return segments[-1][2]


class SyntheticMarketFeed:
    """确定性的 6 周期循环场景：YES 胜、NO 亏、无入场、YES 亏、NO 胜、无入场。"""

    def __init__(self, origin_ts: float, clock=time.time) -> None:
        self.origin_ts = float(origin_ts)
        self._clock = clock

    def cycle_info(self, timeframe: str, now_ts: float) -> dict[str, Any]:
        period = float(TIMEFRAME_SECONDS[timeframe])
        cycle = int((now_ts - self.origin_ts) // period)
        start_ts = self.origin_ts + cycle * period
        end_ts = start_ts + period
        scenario = SCENARIOS[cycle % len(SCENARIOS)]
        return {
            "cycle": cycle,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "scenario": scenario,
            "elapsed_ratio": max(0.0, min(1.0, (now_ts - start_ts) / period)),
        }

    def market_at(self, timeframe: str, now_ts: float | None = None) -> Market:
        now = float(now_ts if now_ts is not None else self._clock())
        info = self.cycle_info(timeframe, now)
        cycle = int(info["cycle"])
        scenario = info["scenario"]
        title = f"BTC Up or Down · {timeframe} · 本地模拟 #{cycle + 1} · {scenario['name']}"
        base = 900_000_000_000_000_000 + (abs(cycle) * 10)
        condition_id = "0x" + f"{abs(cycle) + 1:064x}"
        return Market(
            market_id=f"SYN-{timeframe}-{int(self.origin_ts)}-{cycle}",
            title=title,
            condition_id=condition_id,
            timeframe=timeframe,
            start_ts=float(info["start_ts"]),
            end_ts=float(info["end_ts"]),
            yes_token_id=str(base + 1),
            no_token_id=str(base + 2),
            protocol="PREDICT",
            category_slug=f"synthetic-btc-updown-{timeframe}",
            series_slug=f"btc-updown-{timeframe}",
            decimal_precision=2,
            fee_rate_bps=0,
            maker_fee_bps=0,
            source="synthetic",
            question=title,
            raw={"synthetic": True, "scenario": scenario["key"], "cycle": cycle},
        )

    def fair_yes(self, timeframe: str, now_ts: float) -> tuple[float, dict[str, Any]]:
        info = self.cycle_info(timeframe, now_ts)
        scenario = info["scenario"]
        ratio = float(info["elapsed_ratio"])
        kind = scenario["kind"]
        if kind == "none":
            base = 0.50
        elif kind == "win":
            base = _segment_fair(_WIN_SEGMENTS, ratio)
        else:
            base = _segment_fair(_LOSS_SEGMENTS, ratio)
        if scenario["direction"] == "NO":
            yes_fair = 1.0 - base
        else:
            yes_fair = base
        return yes_fair, info

    def book_at(self, market: Market, now_ts: float) -> OrderBook:
        yes_fair, _ = self.fair_yes(market.timeframe, now_ts)
        no_fair = 1.0 - yes_fair
        sizes = (150.0, 220.0, 300.0)

        def _side(fair: float) -> SideBook:
            ask0 = round(fair + 0.02, 2)
            bid0 = round(fair - 0.02, 2)
            asks: list[BookLevel] = []
            bids: list[BookLevel] = []
            for i, size in enumerate(sizes):
                ask_price = round(ask0 + 0.01 * i, 2)
                bid_price = round(bid0 - 0.01 * i, 2)
                if 0.0 < ask_price < 1.0:
                    asks.append(BookLevel(price=ask_price, size=size))
                if 0.0 < bid_price < 1.0:
                    bids.append(BookLevel(price=bid_price, size=size))
            return SideBook(bids=bids, asks=asks)

        return OrderBook(
            market_id=market.market_id,
            yes=_side(yes_fair),
            no=_side(no_fair),
            ts=now_ts,
            source="synthetic",
        )


# ====================================================================== 市场发现
class MarketDiscovery:
    def __init__(
        self,
        settings: Settings,
        client: Any,
        broker: Any,
        config_manager: ConfigManager,
        *,
        clock=time.time,
    ) -> None:
        self.settings = settings
        self.client = client
        self.broker = broker
        self.config_manager = config_manager
        self._clock = clock

        self.current_market: Market | None = None
        self.last_error: str | None = None
        self.fallback_reason: str | None = None
        self.last_refresh_ts: float | None = None
        self.next_refresh_ts: float = 0.0
        self.last_switch_ts: float | None = None
        self._synthetic_feed: SyntheticMarketFeed | None = None
        self._category_cache: dict[str, tuple[float, dict[str, Any] | None]] = {}
        self._events: list[tuple[str, str]] = []
        self._error_logged: str | None = None

    # ------------------------------------------------------------------ 对外属性
    @property
    def using_synthetic(self) -> bool:
        return self.current_market is not None and self.current_market.is_synthetic

    @property
    def data_source(self) -> str:
        if self.current_market is None:
            return "none"
        return "synthetic" if self.current_market.is_synthetic else "live"

    def _record(self, level: str, message: str) -> None:
        self._events.append((level, message))
        if len(self._events) > 100:
            del self._events[:-100]

    def drain_events(self) -> list[tuple[str, str]]:
        events, self._events = self._events, []
        return events

    # ------------------------------------------------------------------ 刷新入口
    async def refresh(self, now_ts: float | None = None, *, force: bool = False) -> Market | None:
        now = float(now_ts if now_ts is not None else self._clock())
        cfg = self.config_manager.get()
        timeframe = cfg.timeframe
        current = self.current_market

        needs_refresh = (
            force
            or current is None
            or current.timeframe != timeframe
            or now >= current.end_ts
            or now >= self.next_refresh_ts
        )
        if not needs_refresh:
            return current

        interval = float(self.settings.discovery_interval)
        live_allowed = self.settings.has_usable_api_key() or not self.settings.dry_run

        if not live_allowed:
            # DRY_RUN 且无可用 API Key：明确使用本地模拟行情，不访问主网私有接口
            candidate = self._synthetic_market(timeframe, now)
            self.fallback_reason = "未配置可用的 PREDICT_API_KEY；DRY_RUN 使用本地模拟行情（不访问真实下单）"
            self.last_error = None
            try:
                await self._activate(candidate, now)
            except Exception as exc:  # 模拟盘撤单理论上不会失败，仍保持防御
                self.last_error = str(exc)
                self.next_refresh_ts = now + interval
                self._record("error", f"切换模拟市场失败：{exc}")
                return current
            self.last_refresh_ts = now
            self.next_refresh_ts = now + interval
            return self.current_market

        try:
            candidate = await self._discover_live(timeframe, now)
        except Exception as exc:
            live_error = f"{type(exc).__name__}: {exc}"
            self.last_error = live_error
            self.next_refresh_ts = now + interval
            can_fallback = bool(self.settings.dry_run and self.settings.allow_synthetic_fallback)
            if not can_fallback:
                # 实盘/禁止回退：未过期的旧市场继续管理，不混用模拟盘口
                if current is not None and now < current.end_ts and current.timeframe == timeframe:
                    self._log_error_once(live_error, now)
                    return current
                if current is not None and now >= current.end_ts:
                    # 旧周期已到期但新行情暂不可用：先清理旧周期挂单，失败则保留旧市场等待重试
                    if await self._cancel_old_cycle_orders(current, now):
                        self.current_market = None
                    else:
                        return current
                self._log_error_once(live_error, now)
                return None
            # DRY_RUN 可回退：旧 live 市场尚未过期时先保留（绝不混用假盘口）
            self._log_error_once(live_error, now)
            if current is not None and not current.is_synthetic and now < current.end_ts and current.timeframe == timeframe:
                return current
            candidate = self._synthetic_market(timeframe, now)
            self.fallback_reason = f"官方行情暂不可用（{live_error[:180]}）；DRY_RUN 已回退本地模拟行情"
            try:
                await self._activate(candidate, now)
            except Exception as cancel_exc:
                self.last_error = f"{live_error}；切换撤单失败：{cancel_exc}"
                self._record("error", f"切换市场失败：{cancel_exc}")
                return current
            self.last_refresh_ts = now
            return self.current_market

        # 官方行情成功
        if current is not None and current.market_id == candidate.market_id:
            # 同一市场：刷新元数据对象即可，不重复撤单
            self.current_market = candidate
            self.last_refresh_ts = now
            self.next_refresh_ts = now + interval
            self.last_error = None
            self.fallback_reason = None
            self._error_logged = None
            return candidate
        try:
            await self._activate(candidate, now)
        except Exception as exc:
            switch_error = f"切换市场前撤单失败，保留旧市场：{exc}"
            self.last_error = switch_error
            self._log_error_once(switch_error, now)
            if current is not None and now < current.end_ts and current.timeframe == timeframe:
                return current
            return None
        self.last_refresh_ts = now
        self.next_refresh_ts = now + interval
        self.last_error = None
        self.fallback_reason = None
        self._error_logged = None
        return self.current_market

    def _log_error_once(self, message: str, now: float) -> None:
        if self._error_logged == message:
            return
        self._error_logged = message
        self._record("warning", f"官方行情获取失败：{message[:260]}")
        logger.warning("官方行情获取失败：%s", message)

    def _synthetic_market(self, timeframe: str, now: float) -> Market:
        if self._synthetic_feed is None:
            self._synthetic_feed = SyntheticMarketFeed(origin_ts=now, clock=self._clock)
        return self._synthetic_feed.market_at(timeframe, now)

    async def _cancel_old_cycle_orders(self, old: Market, now: float) -> bool:
        """旧周期到期/市场异常时清理其未成交挂单；返回是否已确认清理成功。"""
        try:
            report = await self.broker.cancel_all_open("旧周期到期清理未成交挂单", now, market_id=old.market_id)
        except Exception as exc:
            self._throttle_error_event(f"旧周期挂单清理异常：{type(exc).__name__}: {exc}")
            return False
        if report.failed:
            self._throttle_error_event(f"旧周期挂单清理未完成：{len(report.failed)} 笔，下一轮重试")
            return False
        if report.cancelled or report.remote_removed or report.remote_noop:
            self._record(
                "info",
                f"旧周期到期清理挂单：本地撤销 {len(report.cancelled)} 笔"
                + (f"，远端 removed={report.remote_removed} noop={report.remote_noop}" if report.remote_removed or report.remote_noop else ""),
            )
        return True

    def _throttle_error_event(self, message: str) -> None:
        # 同一错误事件在 discovery 层只保留一条，避免每个 tick 刷屏
        if self._events and self._events[-1] == ("error", message):
            return
        self._record("error", message)

    async def _activate(self, candidate: Market, now: float) -> None:
        """激活新市场；若 market_id 变化，先撤销上一场所有未成交挂单。"""
        old = self.current_market
        if old is not None and old.market_id != candidate.market_id:
            try:
                report = await self.broker.cancel_all_open(
                    "切换市场/周期前清理未成交挂单", now, market_id=old.market_id
                )
            except Exception as exc:
                self._record("error", f"切换前撤单异常：{type(exc).__name__}: {exc}")
                raise MarketDiscoveryError(f"切换前撤单异常：{type(exc).__name__}: {exc}") from exc
            if report.failed:
                self._record("error", f"切换前撤单失败 {len(report.failed)} 笔，暂不切换市场")
                raise MarketDiscoveryError(f"切换前撤单失败：{', '.join(report.failed[:3])}")
            if report.cancelled or report.remote_removed or report.remote_noop:
                self._record(
                    "info",
                    f"切换前清理旧周期挂单：本地撤销 {len(report.cancelled)} 笔"
                    + (f"，远端 removed={report.remote_removed} noop={report.remote_noop}" if report.remote_removed or report.remote_noop else ""),
                )
            self._record(
                "info",
                f"切换市场：{self._short_title(old)} → {self._short_title(candidate)} [{candidate.timeframe}]",
            )
            self.last_switch_ts = now
        elif old is None:
            self._record(
                "info",
                f"已发现市场：{self._short_title(candidate)} [{candidate.timeframe}]"
                + ("（本地模拟行情）" if candidate.is_synthetic else "（官方行情）"),
            )
            self.last_switch_ts = now
        self.current_market = candidate

    @staticmethod
    def _short_title(market: Market) -> str:
        title = market.title or market.market_id
        return title if len(title) <= 36 else title[:33] + "…"

    # ------------------------------------------------------------------ 官方行情解析
    async def _discover_live(self, timeframe: str, now: float) -> Market:
        errors: list[str] = []

        # 1) 新协议 / 周期系列：/v1/series/{slug}/rounds
        for slug in SERIES_SLUGS_BY_TIMEFRAME.get(timeframe, ()):
            try:
                payload = await self.client.get_series_rounds(slug, {"first": 10})
            except Exception as exc:
                errors.append(f"{slug}: {type(exc).__name__}: {exc}")
                continue
            rounds = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(rounds, list):
                errors.append(f"{slug}: 响应缺少 rounds data")
                continue
            candidates: list[Market] = []
            for rnd in rounds:
                if not isinstance(rnd, dict):
                    continue
                start_ts = parse_ts(rnd.get("startsAt"))
                end_ts = parse_ts(rnd.get("endsAt"))
                if start_ts is None or end_ts is None or not (start_ts <= now < end_ts):
                    continue
                protocol = rnd.get("protocol") or ""
                series_slug = str(rnd.get("seriesSlug") or slug)
                category_slug = str(rnd.get("slug") or "")
                round_markets = rnd.get("markets")
                if not isinstance(round_markets, list):
                    continue
                for raw in round_markets:
                    if not isinstance(raw, dict):
                        continue
                    if not is_btc_updown(raw, (series_slug,)):
                        continue
                    trading_status = str(raw.get("tradingStatus") or "OPEN").upper()
                    if trading_status != "OPEN":
                        continue
                    try:
                        candidates.append(
                            _build_market(
                                raw,
                                timeframe=timeframe,
                                start_ts=start_ts,
                                end_ts=end_ts,
                                protocol=protocol,
                                series_slug=series_slug,
                                category_slug=category_slug,
                            )
                        )
                    except MarketDiscoveryError as exc:
                        errors.append(f"{slug}: {exc}")
            if candidates:
                return candidates[0]
            errors.append(f"{slug}: 当前没有活跃的 BTC Up or Down 轮次")

        # 2) 旧版市场列表：/v1/markets?status=OPEN
        try:
            legacy = await self._discover_legacy(timeframe, now)
            if legacy is not None:
                return legacy
            errors.append("legacy /v1/markets: 当前没有匹配的活跃市场")
        except Exception as exc:
            errors.append(f"legacy /v1/markets: {type(exc).__name__}: {exc}")

        raise MarketDiscoveryError("；".join(errors[-4:]) if errors else "未找到活跃的 BTC Up or Down 市场")

    async def _get_category(self, slug: str, now: float) -> dict[str, Any] | None:
        if not slug:
            return None
        cached = self._category_cache.get(slug)
        if cached is not None and now - cached[0] < 300.0:
            return cached[1]
        try:
            payload = await self.client.get_category(slug)
            data = payload.get("data") if isinstance(payload, dict) else None
            if isinstance(data, dict) and isinstance(data.get("category"), dict):
                data = data["category"]
            result = data if isinstance(data, dict) else None
        except Exception as exc:
            logger.info("读取旧版分类 %s 失败：%s", slug, type(exc).__name__)
            result = None
        self._category_cache[slug] = (now, result)
        return result

    @staticmethod
    def _aligned_window(created_ts: float, timeframe: str, now: float) -> tuple[float, float]:
        interval = float(TIMEFRAME_SECONDS[timeframe])
        end = (int(created_ts // interval) + 1) * interval
        while end <= now:
            end += interval
        return end - interval, end

    async def _discover_legacy(self, timeframe: str, now: float) -> Market | None:
        after: str | None = None
        seen: set[str] = set()
        max_pages = max(1, int(self.settings.http_max_pages))
        for _ in range(max_pages):
            params: dict[str, Any] = {"status": "OPEN", "first": 100}
            if after:
                params["after"] = after
            payload = await self.client.get_markets(params)
            items = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(items, list):
                break
            for raw in items:
                if not isinstance(raw, dict):
                    continue
                market_key = str(raw.get("id"))
                if market_key in seen:
                    continue
                seen.add(market_key)
                if not is_btc_updown(raw):
                    continue
                if detect_timeframe(_metadata_fields(raw)) != timeframe:
                    continue
                trading_status = str(raw.get("tradingStatus") or "OPEN").upper()
                if trading_status != "OPEN":
                    continue
                if str(raw.get("status") or "REGISTERED").upper() in ("RESOLVED", "REMOVED", "REJECTED"):
                    continue
                category_slug = str(raw.get("categorySlug") or "")
                category = await self._get_category(category_slug, now) if category_slug else None
                category = category or {}
                protocols = raw.get("protocol") or category.get("protocol") or "LEGACY"
                start_ts = parse_ts(raw.get("startsAt")) or parse_ts(category.get("startsAt"))
                end_ts = parse_ts(raw.get("endsAt")) or parse_ts(category.get("endsAt"))
                if start_ts is None or end_ts is None or end_ts <= start_ts:
                    created = parse_ts(raw.get("createdAt")) or now
                    aligned_start, aligned_end = self._aligned_window(created, timeframe, now)
                    start_ts = start_ts if start_ts is not None else aligned_start
                    end_ts = end_ts if end_ts is not None else (start_ts + TIMEFRAME_SECONDS[timeframe])
                if not (start_ts <= now < end_ts):
                    continue
                try:
                    return _build_market(
                        raw,
                        timeframe=timeframe,
                        start_ts=start_ts,
                        end_ts=end_ts,
                        protocol=protocols,
                        series_slug=str(raw.get("seriesSlug") or category.get("seriesSlug") or ""),
                        category_slug=category_slug,
                    )
                except MarketDiscoveryError:
                    continue
            cursor = payload.get("cursor") if isinstance(payload, dict) else None
            if not cursor or cursor == after:
                break
            after = str(cursor)
        return None

    # ------------------------------------------------------------------ 盘口
    async def get_book(self, market: Market, now_ts: float | None = None) -> OrderBook:
        now = float(now_ts if now_ts is not None else self._clock())
        if market.is_synthetic:
            feed = self._synthetic_feed
            if feed is None:
                feed = SyntheticMarketFeed(origin_ts=now, clock=self._clock)
                self._synthetic_feed = feed
            return feed.book_at(market, now)
        payload = await self.client.get_orderbook(market.market_id)
        return parse_orderbook_payload(payload, market, now)
