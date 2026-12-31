"""独立 K 线拉取、内存 TTL 缓存与形态/布林信号过滤。

- 主源：Binance 现货 REST API（``/api/v3/klines``）
- 备源：OKX 现货 REST API（``/api/v5/market/candles``）
- 短超时；主源失败自动降级到备源；全部失败返回空结果并标记 SKIP_STALE_QUOTE，不抛异常中断主循环
- 严格锚定“当前周期起点 T 之前已收盘”的 K 线：只接受 ``close_time <= T`` 且已确认收盘的 bar
- 时间戳连续性校验：不连续时仅保留最近一段连续序列，并记录 gap
- doji_policy：SKIP 跳过十字星 / CARRY 沿用前一根非十字星方向
- 形态：阳阳阴阳阴 -> 买涨；阴阴阳阴阳 -> 买跌；连阳买涨 / 连阴买跌
- 布林带中轨过滤：close > MB 只买涨，close < MB 只买跌，等于 MB 跳过
"""
from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Iterable, Literal

import aiohttp

from models import TIMEFRAME_SECONDS

logger = logging.getLogger("kline_provider")


class SkipReason(str, Enum):
    """结构化跳过 / 拒单原因。字符串枚举，JSON 序列化为原因代码。"""

    NONE = "NONE"
    SKIP_BOLL_MID = "SKIP_BOLL_MID"
    SKIP_PATTERN_MISMATCH = "SKIP_PATTERN_MISMATCH"
    SKIP_STALE_QUOTE = "SKIP_STALE_QUOTE"
    COOLDOWN_SHARES = "COOLDOWN_SHARES"
    SKIP_KLINE_UNAVAILABLE = "SKIP_KLINE_UNAVAILABLE"
    SKIP_TIMESTAMP_GAP = "SKIP_TIMESTAMP_GAP"
    SKIP_DOJI = "SKIP_DOJI"
    SKIP_PRICE_LIMIT = "SKIP_PRICE_LIMIT"
    SKIP_DEPTH = "SKIP_DEPTH"
    SKIP_ENTRY_WINDOW = "SKIP_ENTRY_WINDOW"
    SKIP_BREAKER = "SKIP_BREAKER"
    SKIP_POSITION_OPEN = "SKIP_POSITION_OPEN"
    SKIP_PENDING_SETTLEMENT = "SKIP_PENDING_SETTLEMENT"
    SKIP_DUPLICATE_CYCLE = "SKIP_DUPLICATE_CYCLE"
    REJECT_EXCHANGE = "REJECT_EXCHANGE"


# 五根已收盘 K 线方向：True=阳线（close>open），False=阴线（close<open）
PATTERN_UP: tuple[bool, bool, bool, bool, bool] = (True, True, False, True, False)       # 阳阳阴阳阴 -> 买涨
PATTERN_DOWN: tuple[bool, bool, bool, bool, bool] = (False, False, True, False, True)   # 阴阴阳阴阳 -> 买跌

BINANCE_INTERVALS: dict[str, str] = {
    "5m": "5m",
    "15m": "15m",
    "1h": "1h",
    "4h": "4h",
    "24h": "1d",
}
OKX_BARS: dict[str, str] = {
    "5m": "5m",
    "15m": "15m",
    "1h": "1H",
    "4h": "4H",
    "24h": "1D",
}

_ASSET_SYMBOLS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("btc", "bitcoin"), "BTCUSDT"),
    (("eth", "ethereum"), "ETHUSDT"),
    (("sol", "solana"), "SOLUSDT"),
    (("xrp", "ripple"), "XRPUSDT"),
    (("bnb",), "BNBUSDT"),
    (("doge", "dogecoin"), "DOGEUSDT"),
)


def _tf_ms(timeframe: str) -> int:
    if timeframe not in TIMEFRAME_SECONDS:
        raise ValueError(f"不支持的 timeframe：{timeframe}")
    return int(TIMEFRAME_SECONDS[timeframe] * 1000)


def resolve_symbols(market: Any) -> tuple[str, str]:
    """返回 (Binance symbol, OKX instId)。默认 BTCUSDT / BTC-USDT。"""
    raw = getattr(market, "raw", None)
    raw = raw if isinstance(raw, dict) else {}
    custom_binance = str(raw.get("kline_symbol") or "").strip().upper()
    custom_okx = str(raw.get("kline_inst_id") or "").strip().upper()
    if custom_binance:
        base = custom_binance.replace("-", "")
        okx = custom_okx or (f"{base[:-4]}-USDT" if base.endswith("USDT") and len(base) > 4 else base)
        return custom_binance, okx
    if custom_okx:
        base = custom_okx.replace("-", "")
        return (base if base.endswith("USDT") else f"{base}USDT"), custom_okx
    # 标题优先于分类别名（有些市场标题写 Ethereum 但分类仍是通用 bitcoin 占位）。
    for field_value in (
        getattr(market, "title", ""),
        getattr(market, "category_slug", ""),
        getattr(market, "series_slug", ""),
    ):
        haystack = str(field_value or "").lower()
        if not haystack:
            continue
        for aliases, symbol in _ASSET_SYMBOLS:
            if any(alias in haystack for alias in aliases):
                return symbol, f"{symbol[:-4]}-USDT"
    return "BTCUSDT", "BTC-USDT"


@dataclass(frozen=True, slots=True)
class Candle:
    open_time_ms: int
    close_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0

    @property
    def is_doji(self) -> bool:
        return abs(self.close - self.open) <= 1e-9 * max(1.0, abs(self.close), abs(self.open))

    def to_dict(self) -> dict[str, Any]:
        return {
            "open_time_ms": self.open_time_ms,
            "close_time_ms": self.close_time_ms,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "is_doji": self.is_doji,
        }


@dataclass(slots=True)
class KlineFetchResult:
    candles: list[Candle] = field(default_factory=list)
    source: str = "none"
    stale: bool = True
    reason: SkipReason = SkipReason.SKIP_STALE_QUOTE
    detail: str = ""
    fetched_at: float = 0.0
    from_cache: bool = False
    continuous: bool = True
    gap_trimmed: bool = False
    anchor_ms: int = 0
    binance_symbol: str = "BTCUSDT"
    okx_inst_id: str = "BTC-USDT"
    timeframe: str = "5m"


@dataclass(frozen=True, slots=True)
class BollingerBand:
    mid: float
    upper: float
    lower: float
    period: int
    std: float
    close: float


@dataclass(slots=True)
class KlineSignal:
    ok: bool = True
    allow_up: bool = True
    allow_down: bool = True
    up_signal: bool = True
    down_signal: bool = True
    boll_mid: float | None = None
    boll_upper: float | None = None
    boll_lower: float | None = None
    close: float | None = None
    boll_position: str = "UNKNOWN"  # ABOVE / BELOW / AT / UNKNOWN
    reason: SkipReason = SkipReason.NONE
    detail: str = ""
    up_block_reason: SkipReason = SkipReason.NONE
    down_block_reason: SkipReason = SkipReason.NONE
    up_detail: str = ""
    down_detail: str = ""
    source: str = "none"
    stale: bool = False
    candles_used: int = 0

    # Streak reversal strategy (consecutive closed candles)
    streak_direction: str | None = None   # "UP"=consecutive bullish, "DOWN"=consecutive bearish
    streak_count: int = 0                  # actual consecutive count
    target_outcome: str | None = None      # "NO" for UP streak, "YES" for DOWN streak
    last_candle_close_ms: int | None = None
    last_candle_open_ms: int | None = None

    # Override state machine (spec): 3+ same-direction activates override until opposite candle
    override_active: bool = False
    override_mode: str | None = None       # "BUY_YES" / "BUY_NO" when active
    override_streak_count: int = 0
    anchor_close_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "allow_up": self.allow_up,
            "allow_down": self.allow_down,
            "up_signal": self.up_signal,
            "down_signal": self.down_signal,
            "boll_mid": self.boll_mid,
            "boll_upper": self.boll_upper,
            "boll_lower": self.boll_lower,
            "close": self.close,
            "boll_position": self.boll_position,
            "reason": self.reason.value,
            "detail": self.detail,
            "up_block_reason": self.up_block_reason.value,
            "down_block_reason": self.down_block_reason.value,
            "up_detail": self.up_detail,
            "down_detail": self.down_detail,
            "source": self.source,
            "stale": self.stale,
            "candles_used": self.candles_used,
            "streak_direction": self.streak_direction,
            "streak_count": self.streak_count,
            "target_outcome": self.target_outcome,
            "last_candle_close_ms": self.last_candle_close_ms,
            "last_candle_open_ms": self.last_candle_open_ms,
            "override_active": self.override_active,
            "override_mode": self.override_mode,
            "override_streak_count": self.override_streak_count,
            "anchor_close_ms": self.anchor_close_ms,
        }


# ---------------------------------------------------------------------------
# 纯函数：K 线解析 / 校验 / 形态 / 布林
# ---------------------------------------------------------------------------

def parse_binance_klines(rows: Any, timeframe: str) -> list[Candle]:
    out: list[Candle] = []
    tf_ms = _tf_ms(timeframe)
    if not isinstance(rows, list):
        return out
    for row in rows:
        try:
            open_ms = int(row[0])
            open_p = float(row[1])
            high = float(row[2])
            low = float(row[3])
            close = float(row[4])
            volume = float(row[5]) if len(row) > 5 and row[5] is not None else 0.0
            close_ms = int(row[6]) if len(row) > 6 else open_ms + tf_ms - 1
            # 防御性修正：Binance close_time 应为 bar 最后 1ms
            if close_ms < open_ms:
                close_ms = open_ms + tf_ms - 1
            if min(open_p, high, low, close) <= 0:
                continue
            out.append(Candle(open_ms, close_ms, open_p, high, low, close, volume))
        except (TypeError, ValueError, IndexError):
            continue
    return out


def parse_okx_candles(rows: Any, timeframe: str) -> list[Candle]:
    out: list[Candle] = []
    tf_ms = _tf_ms(timeframe)
    if not isinstance(rows, list):
        return out
    for row in rows:
        try:
            # OKX: [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm]
            open_ms = int(row[0])
            open_p = float(row[1])
            high = float(row[2])
            low = float(row[3])
            close = float(row[4])
            volume = float(row[5]) if len(row) > 5 and row[5] is not None else 0.0
            confirm = str(row[8]) if len(row) > 8 and row[8] is not None else "1"
            if confirm != "1":
                continue
            if min(open_p, high, low, close) <= 0:
                continue
            out.append(Candle(open_ms, open_ms + tf_ms, open_p, high, low, close, volume))
        except (TypeError, ValueError, IndexError):
            continue
    return out


def normalize_closed_candles(
    candles: Iterable[Candle],
    timeframe: str,
    anchor_ts: float,
) -> tuple[list[Candle], bool]:
    """严格过滤 close_time <= anchor 的已收盘 K 线；排序去重并裁剪到最后一段连续序列。

    返回 (contiguous_tail_candles, gap_trimmed)。
    """
    tf_ms = _tf_ms(timeframe)
    anchor_ms = int(round(float(anchor_ts) * 1000))
    by_close: dict[int, Candle] = {}
    for candle in candles:
        if candle.close_time_ms <= anchor_ms and candle.open_time_ms < anchor_ms:
            by_close[candle.close_time_ms] = candle
    ordered = [by_close[k] for k in sorted(by_close)]
    if not ordered:
        return [], False
    tail: list[Candle] = [ordered[-1]]
    for candle in reversed(ordered[:-1]):
        expected_close = tail[-1].open_time_ms
        # 连续：前一根的收盘边界 == 后一根的开盘时间
        if candle.close_time_ms == expected_close or (candle.open_time_ms + tf_ms == tail[-1].open_time_ms):
            tail.append(candle)
        else:
            break
    tail.reverse()
    return tail, len(tail) != len(ordered)


def candle_directions(candles: Iterable[Candle], doji_policy: str = "SKIP") -> tuple[list[bool | None], bool]:
    """返回方向序列（True=阳/False=阴/None=SKIP 策略下未定义的十字星）和是否出现被跳过的十字星。"""
    dirs: list[bool | None] = []
    last: bool | None = None
    saw_skipped_doji = False
    for candle in candles:
        if candle.is_doji:
            if str(doji_policy).upper() == "CARRY" and last is not None:
                dirs.append(last)
            else:
                dirs.append(None)
                saw_skipped_doji = True
            continue
        direction = candle.close > candle.open
        last = direction
        dirs.append(direction)
    return dirs, saw_skipped_doji


def detect_pattern(
    candles: Iterable[Candle],
    pattern: tuple[bool, ...],
    doji_policy: str = "SKIP",
) -> tuple[bool, SkipReason, str]:
    seq = list(candles)
    need = len(pattern)
    if len(seq) < need:
        return False, SkipReason.SKIP_PATTERN_MISMATCH, f"K 线不足 {need} 根（当前 {len(seq)} 根）"
    # CARRY 需要窗口前一根作为首个十字星的沿用方向
    context = seq[-(need + 1):] if str(doji_policy).upper() == "CARRY" else seq[-need:]
    dirs, saw_skipped = candle_directions(context, doji_policy)
    if str(doji_policy).upper() == "CARRY":
        # 去掉窗口前一根的上下文，只保留最后 need 根
        if len(context) == need + 1:
            dirs = dirs[-need:]
        if any(d is None for d in dirs):
            return False, SkipReason.SKIP_DOJI, "窗口内十字星前无可用方向（CARRY 无法沿用）"
    else:
        if saw_skipped:
            return False, SkipReason.SKIP_DOJI, "窗口内出现十字星，doji_policy=SKIP"
    if len(dirs) != need:
        return False, SkipReason.SKIP_PATTERN_MISMATCH, f"K 线不足 {need} 根"
    matched = tuple(d for d in dirs) == tuple(pattern)
    if matched:
        return True, SkipReason.NONE, ""
    return False, SkipReason.SKIP_PATTERN_MISMATCH, "五连 K 线形态不匹配"


def detect_streak_count(
    candles: Iterable[Candle],
    doji_policy: str = "SKIP",
) -> tuple[str | None, int, SkipReason, str]:
    """Count actual consecutive same-direction closed candles from latest backward.

    Returns (direction, count, reason, detail).
    direction is "UP" for consecutive bullish candles, "DOWN" for consecutive bearish.
    count is the actual number of consecutive candles (>=1 when detected).
    Doji handling:
      - SKIP: a doji breaks the streak (count resets at doji boundary). If latest is doji -> no signal.
      - CARRY: doji inherits previous non-doji direction.
    """
    seq = list(candles)
    if not seq:
        return None, 0, SkipReason.SKIP_KLINE_UNAVAILABLE, "no klines"
    policy = str(doji_policy).upper()
    dirs, _ = candle_directions(seq, policy)
    if not dirs:
        return None, 0, SkipReason.SKIP_KLINE_UNAVAILABLE, "no klines"
    last = dirs[-1]
    if last is None:
        return None, 0, SkipReason.SKIP_DOJI, "latest candle is doji (SKIP)"
    count = 0
    for d in reversed(dirs):
        if d is None:
            break
        if d == last:
            count += 1
        else:
            break
    if count <= 0:
        return None, 0, SkipReason.SKIP_PATTERN_MISMATCH, "no consecutive streak"
    direction = "UP" if last is True else "DOWN"
    return direction, count, SkipReason.NONE, ""


def evaluate_streak_override(
    candles: Iterable[Candle],
    doji_epsilon: float = 0.0,
    override_threshold: int = 3,
) -> dict[str, Any]:
    """Override state machine over closed candles (oldest -> newest).

    Rules:
      - Doji (abs(close-open) <= epsilon) does NOT count and does NOT reset count/override.
      - Bullish: close > open + epsilon. Bearish: close < open - epsilon.
      - Normal: bullish -> BUY_NO, bearish -> BUY_YES.
      - >=N consecutive bullish activates BUY_YES override until a bearish candle appears.
      - >=N consecutive bearish activates BUY_NO override until a bullish candle appears.
    """
    seq = list(candles)
    state = {
        "ok": False,
        "reason": SkipReason.SKIP_KLINE_UNAVAILABLE,
        "detail": "no klines",
        "streak_direction": None,
        "streak_count": 0,
        "target_outcome": None,
        "override_active": False,
        "override_mode": None,
        "override_streak_count": 0,
        "anchor_close_ms": None,
        "last_non_doji_dir": None,
    }
    if not seq:
        return state

    streak_dir: str | None = None
    streak_count = 0
    override_active = False
    override_mode: str | None = None
    last_non_doji_dir: str | None = None
    last_anchor: int | None = None
    eps = float(doji_epsilon or 0.0)
    thr = max(1, int(override_threshold or 3))

    for c in seq:
        o = float(c.open)
        cl = float(c.close)
        if cl > o + eps:
            d = "UP"
        elif cl < o - eps:
            d = "DOWN"
        else:
            # doji: ignore (no count, no reset, no override change)
            continue

        last_non_doji_dir = d
        last_anchor = int(c.close_time_ms)
        if streak_dir is None:
            streak_dir = d
            streak_count = 1
        elif d == streak_dir:
            streak_count += 1
        else:
            # opposite direction: clears override (if any) and returns to normal with count=1
            streak_dir = d
            streak_count = 1
            override_active = False
            override_mode = None

        # activate override when threshold reached
        if streak_count >= thr:
            if d == "UP":
                override_active = True
                override_mode = "BUY_YES"  # override: pause buy-down, buy up
            elif d == "DOWN":
                override_active = True
                override_mode = "BUY_NO"   # override: pause buy-up, buy down

    if last_non_doji_dir is None:
        state.update({
            "ok": False,
            "reason": SkipReason.SKIP_DOJI,
            "detail": "latest effective candle is doji (ignored)",
            "anchor_close_ms": int(seq[-1].close_time_ms) if seq else None,
        })
        return state

    # target outcome
    if override_active and override_mode == "BUY_YES":
        target = "YES"
    elif override_active and override_mode == "BUY_NO":
        target = "NO"
    else:
        # normal: bullish -> buy down (NO), bearish -> buy up (YES)
        target = "NO" if last_non_doji_dir == "UP" else "YES"

    state.update({
        "ok": True,
        "reason": SkipReason.NONE,
        "detail": "",
        "streak_direction": streak_dir,
        "streak_count": streak_count,
        "target_outcome": target,
        "override_active": override_active,
        "override_mode": override_mode,
        "override_streak_count": streak_count if override_active else 0,
        "anchor_close_ms": last_anchor,
        "last_non_doji_dir": last_non_doji_dir,
    })
    return state
def detect_streak(
    candles: Iterable[Candle],
    length: int,
    doji_policy: str = "SKIP",
) -> tuple[str | None, SkipReason, str]:
    """Backward-compatible wrapper: checks whether the latest streak is at least length.

    Note: per product spec the strategy uses actual consecutive count (1+). This wrapper
    preserves old call sites while delegating to detect_streak_count().
    """
    need = max(1, int(length))
    direction, count, reason, detail = detect_streak_count(candles, doji_policy=doji_policy)
    if direction is None:
        seq = list(candles)
        if len(seq) < need and reason != SkipReason.SKIP_DOJI:
            return None, SkipReason.SKIP_PATTERN_MISMATCH, f"K 线不足 {need} 根（当前 {len(seq)} 根）"
        return None, reason, detail
    if count >= need:
        return direction, SkipReason.NONE, ""
    return None, SkipReason.SKIP_PATTERN_MISMATCH, f"连续{('阳' if direction=='UP' else '阴')}线仅 {count} 根，未达到 {need} 根"


def compute_bollinger(candles: Iterable[Candle], period: int, std_mult: float) -> BollingerBand | None:
    seq = list(candles)
    p = int(period)
    if p <= 0 or len(seq) < p:
        return None
    closes = [float(c.close) for c in seq[-p:]]
    mid = sum(closes) / p
    variance = sum((x - mid) ** 2 for x in closes) / p
    std = math.sqrt(max(0.0, variance))
    upper = mid + float(std_mult) * std
    lower = mid - float(std_mult) * std
    return BollingerBand(mid=mid, upper=upper, lower=lower, period=p, std=std, close=closes[-1])


def evaluate_kline_signal(result: KlineFetchResult | None, cfg: Any) -> KlineSignal:
    """结合配置评估 K 线形态 + 布林过滤，返回双向可入场性与结构化的跳过原因。"""
    mode = str(getattr(cfg, "entry_signal_mode", "PRICE_ONLY") or "PRICE_ONLY").upper()
    boll_enabled = bool(getattr(cfg, "boll_enabled", False))
    boll_mode = str(getattr(cfg, "boll_mode", "OFF") or "OFF").upper()
    boll_filter = boll_enabled and boll_mode == "MID_FILTER"
    exit_on_boll = bool(getattr(cfg, "exit_on_boll_mid", False))
    pattern_up = bool(getattr(cfg, "pattern_up_enabled", True))
    pattern_down = bool(getattr(cfg, "pattern_down_enabled", True))
    streak_enabled = bool(getattr(cfg, "streak_enabled", False))
    streak_len = int(getattr(cfg, "streak_len", 3) or 3)
    boll_period = int(getattr(cfg, "boll_period", 20) or 20)
    boll_std = float(getattr(cfg, "boll_std", 2.0) or 2.0)
    doji_policy = str(getattr(cfg, "doji_policy", "SKIP") or "SKIP").upper()

    needs_kline = bool(streak_enabled) or mode != "PRICE_ONLY" or boll_filter or exit_on_boll
    sig = KlineSignal(source="none", stale=True)
    if not needs_kline:
        return sig  # 纯价格模式且未启用布林/连阳连阴：无需 K 线，允许双向

    if result is None:
        sig.ok = False
        sig.allow_up = sig.allow_down = False
        sig.reason = SkipReason.SKIP_STALE_QUOTE
        sig.up_block_reason = sig.down_block_reason = SkipReason.SKIP_STALE_QUOTE
        sig.detail = "K 线数据不可用（降级跳过）"
        sig.up_detail = sig.down_detail = sig.detail
        return sig

    sig.source = result.source + ("|cache" if result.from_cache else "")
    sig.stale = result.stale
    sig.close = result.candles[-1].close if result.candles else None
    sig.candles_used = len(result.candles)
    if result.candles:
        sig.last_candle_close_ms = result.candles[-1].close_time_ms
        sig.last_candle_open_ms = result.candles[-1].open_time_ms

    if result.stale or not result.candles:
        sig.ok = False
        sig.allow_up = sig.allow_down = False
        code = SkipReason.SKIP_STALE_QUOTE
        detail = result.detail or "K 线过期或拉取失败（主备源均不可用）"
        sig.reason = sig.up_block_reason = sig.down_block_reason = code
        sig.detail = sig.up_detail = sig.down_detail = detail
        return sig

    if not result.continuous:
        sig.ok = False
        sig.allow_up = sig.allow_down = False
        code = SkipReason.SKIP_TIMESTAMP_GAP
        detail = "K 线时间戳不连续（存在缺口）"
        sig.reason = sig.up_block_reason = sig.down_block_reason = code
        sig.detail = sig.up_detail = sig.down_detail = detail
        return sig

    band: BollingerBand | None = None
    if boll_filter or exit_on_boll:
        band = compute_bollinger(result.candles, boll_period, boll_std)
        if band is not None:
            sig.boll_mid = band.mid
            sig.boll_upper = band.upper
            sig.boll_lower = band.lower
            tol = 1e-12
            if band.close > band.mid + tol:
                sig.boll_position = "ABOVE"
            elif band.close < band.mid - tol:
                sig.boll_position = "BELOW"
            else:
                sig.boll_position = "AT"
            sig.close = band.close
        else:
            sig.boll_position = "UNKNOWN"
            if boll_filter:
                sig.ok = False
                sig.allow_up = sig.allow_down = False
                code = SkipReason.SKIP_STALE_QUOTE
                detail = f"布林带需要至少 {boll_period} 根连续 K 线（当前 {len(result.candles)} 根）"
                sig.reason = sig.up_block_reason = sig.down_block_reason = code
                sig.detail = sig.up_detail = sig.down_detail = detail
                return sig

    # --- Streak reversal strategy (spec) ---
    streak_dir: str | None = None
    streak_count = 0
    streak_reason = SkipReason.NONE
    streak_detail = ""
    if streak_enabled:
        st = evaluate_streak_override(result.candles, doji_epsilon=0.0, override_threshold=3)
        streak_dir = st.get("streak_direction")
        streak_count = int(st.get("streak_count") or 0)
        sig.streak_direction = streak_dir
        sig.streak_count = streak_count
        sig.target_outcome = st.get("target_outcome")
        sig.override_active = bool(st.get("override_active"))
        sig.override_mode = st.get("override_mode")
        sig.override_streak_count = int(st.get("override_streak_count") or 0)
        sig.anchor_close_ms = st.get("anchor_close_ms") or sig.last_candle_close_ms
        streak_reason = st.get("reason") or SkipReason.NONE
        streak_detail = st.get("detail") or ""
        # keep anchor for dedupe
        if sig.anchor_close_ms is not None:
            sig.last_candle_close_ms = int(sig.anchor_close_ms)

    if mode == "PRICE_ONLY" and not streak_enabled:
        up_signal = down_signal = True
        set_reason = SkipReason.NONE
        set_detail = ""
    elif streak_enabled:
        # Authoritative signal with override state machine.
        if sig.target_outcome == "YES":
            up_signal, down_signal = True, False
        elif sig.target_outcome == "NO":
            up_signal, down_signal = False, True
        else:
            up_signal = down_signal = False
        if up_signal or down_signal:
            set_reason, set_detail = SkipReason.NONE, ""
        else:
            if streak_reason == SkipReason.SKIP_DOJI:
                set_reason, set_detail = SkipReason.SKIP_DOJI, streak_detail or "latest candle is doji"
            elif streak_reason == SkipReason.SKIP_KLINE_UNAVAILABLE:
                set_reason, set_detail = streak_reason, streak_detail or "kline unavailable"
            else:
                set_reason, set_detail = SkipReason.SKIP_PATTERN_MISMATCH, streak_detail or "no streak signal"
    else:
        up_pattern_ok, up_pattern_reason, up_pattern_detail = (False, SkipReason.SKIP_PATTERN_MISMATCH, "未启用形态")
        down_pattern_ok, down_pattern_reason, down_pattern_detail = (False, SkipReason.SKIP_PATTERN_MISMATCH, "未启用形态")
        if pattern_up:
            up_pattern_ok, up_pattern_reason, up_pattern_detail = detect_pattern(result.candles, PATTERN_UP, doji_policy)
        if pattern_down:
            down_pattern_ok, down_pattern_reason, down_pattern_detail = detect_pattern(result.candles, PATTERN_DOWN, doji_policy)
        up_signal = up_pattern_ok
        down_signal = down_pattern_ok
        if up_signal or down_signal:
            set_reason, set_detail = SkipReason.NONE, ""
        else:
            reasons = [up_pattern_reason, down_pattern_reason]
            if SkipReason.SKIP_DOJI in reasons:
                set_reason, set_detail = SkipReason.SKIP_DOJI, "K线窗口内十字星按 doji_policy=SKIP 跳过"
            else:
                set_reason, set_detail = SkipReason.SKIP_PATTERN_MISMATCH, up_pattern_detail or down_pattern_detail or "形态条件不满足"

    sig.up_signal = up_signal
    sig.down_signal = down_signal
    sig.allow_up = bool(up_signal)
    sig.allow_down = bool(down_signal)
    if mode == "PRICE_ONLY":
        sig.up_block_reason = SkipReason.NONE if sig.allow_up else set_reason
        sig.down_block_reason = SkipReason.NONE if sig.allow_down else set_reason
        sig.up_detail = "" if sig.allow_up else set_detail
        sig.down_detail = "" if sig.allow_down else set_detail
    else:
        # 各方向使用自己独立的原因，避免一个方向成功时把另一个方向的结构化原因覆盖成 NONE。
        up_doji = (pattern_up and up_pattern_reason is SkipReason.SKIP_DOJI) or (
            streak_enabled and streak_reason is SkipReason.SKIP_DOJI
        )
        down_doji = (pattern_down and down_pattern_reason is SkipReason.SKIP_DOJI) or (
            streak_enabled and streak_reason is SkipReason.SKIP_DOJI
        )
        sig.up_block_reason = SkipReason.NONE if sig.allow_up else (
            SkipReason.SKIP_DOJI if up_doji else SkipReason.SKIP_PATTERN_MISMATCH
        )
        sig.down_block_reason = SkipReason.NONE if sig.allow_down else (
            SkipReason.SKIP_DOJI if down_doji else SkipReason.SKIP_PATTERN_MISMATCH
        )
        sig.up_detail = "" if sig.allow_up else (
            "K 线窗口内十字星按 doji_policy=SKIP 跳过" if up_doji else up_pattern_detail or streak_detail
        )
        sig.down_detail = "" if sig.allow_down else (
            "K 线窗口内十字星按 doji_policy=SKIP 跳过" if down_doji else down_pattern_detail or streak_detail
        )

    if boll_filter and band is not None:
        if sig.boll_position == "AT":
            sig.allow_up = sig.allow_down = False
            sig.up_block_reason = sig.down_block_reason = SkipReason.SKIP_BOLL_MID
            sig.up_detail = sig.down_detail = f"最新收盘 {band.close:.6f} 位于布林中轨 {band.mid:.6f}，方向不明跳过"
            sig.reason = SkipReason.SKIP_BOLL_MID
            sig.detail = sig.up_detail
            sig.ok = False
            return sig
        if sig.boll_position == "ABOVE":
            sig.allow_down = False
            sig.down_block_reason = SkipReason.SKIP_BOLL_MID
            sig.down_detail = f"close {band.close:.6f} > MB {band.mid:.6f}，只允许买涨"
        elif sig.boll_position == "BELOW":
            sig.allow_up = False
            sig.up_block_reason = SkipReason.SKIP_BOLL_MID
            sig.up_detail = f"close {band.close:.6f} < MB {band.mid:.6f}，只允许买跌"

    if not sig.allow_up and not sig.allow_down:
        sig.ok = False
        # 若方向被布林过滤全挡，用布林原因；否则用形态原因
        if sig.up_block_reason == sig.down_block_reason == SkipReason.SKIP_BOLL_MID:
            sig.reason = SkipReason.SKIP_BOLL_MID
            sig.detail = sig.up_detail or sig.down_detail
        else:
            sig.reason = set_reason if set_reason != SkipReason.NONE else SkipReason.SKIP_PATTERN_MISMATCH
            sig.detail = set_detail
        return sig

    sig.ok = True
    sig.reason = SkipReason.NONE
    sig.detail = ""
    return sig


def should_exit_on_boll_mid(outcome: str, signal: KlineSignal | None) -> bool:
    """持仓方向反向穿越布林中轨：YES 持仓 close<MB / NO 持仓 close>MB。"""
    if signal is None or signal.boll_mid is None or signal.close is None:
        return False
    if signal.boll_position == "UNKNOWN":
        return False
    if str(outcome).upper() == "YES":
        return signal.close < signal.boll_mid
    if str(outcome).upper() == "NO":
        return signal.close > signal.boll_mid
    return False


# ---------------------------------------------------------------------------
# KlineProvider：Binance 主源 / OKX 备源 / 内存 TTL 缓存
# ---------------------------------------------------------------------------

class KlineProvider:
    def __init__(
        self,
        *,
        binance_base: str = "https://api.binance.com",
        okx_base: str = "https://www.okx.com",
        timeout: float = 2.0,
        cache_ttl: float = 15.0,
        failure_cache_ttl: float = 3.0,
        limit: int = 120,
        clock=time.time,
        session_factory: Any | None = None,
    ) -> None:
        self.binance_base = binance_base.rstrip("/")
        self.okx_base = okx_base.rstrip("/")
        self.timeout = max(0.1, float(timeout))
        self.cache_ttl = max(0.0, float(cache_ttl))
        self.failure_cache_ttl = max(0.0, float(failure_cache_ttl))
        self.limit = max(30, int(limit))
        self._clock = clock
        self._session_factory = session_factory
        self._session: aiohttp.ClientSession | None = None
        self._cache: dict[tuple[str, str, int, int], tuple[float, KlineFetchResult]] = {}
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ 生命周期
    async def close(self) -> None:
        session, self._session = self._session, None
        if session is not None and not session.closed:
            await session.close()

    def invalidate(self) -> None:
        self._cache.clear()

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.timeout)
            if self._session_factory is not None:
                try:
                    self._session = self._session_factory(timeout=timeout)
                except TypeError:
                    self._session = self._session_factory()
            else:
                self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session

    async def _http_get_json(self, url: str, params: dict[str, Any]) -> Any:
        session = self._ensure_session()
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        async with session.get(url, params=params, timeout=timeout) as response:
            if response.status != 200:
                text = await response.text()
                raise RuntimeError(f"HTTP {response.status}: {text[:120]}")
            return await response.json(content_type=None)

    # ------------------------------------------------------------------ 交易所请求
    async def _fetch_binance(self, symbol: str, timeframe: str, anchor_ms: int, limit: int) -> list[Candle]:
        interval = BINANCE_INTERVALS.get(timeframe)
        if not interval:
            raise ValueError(f"Binance 不支持 timeframe={timeframe}")
        params: dict[str, Any] = {
            "symbol": symbol,
            "interval": interval,
            "limit": max(1, min(int(limit), 1000)),
            # endTime 作用于 open_time；anchored bar 的 open_time 为 anchor - tf_ms
            "endTime": max(0, int(anchor_ms) - 1),
        }
        payload = await self._http_get_json(f"{self.binance_base}/api/v3/klines", params)
        return parse_binance_klines(payload, timeframe)

    async def _fetch_okx(self, inst_id: str, timeframe: str, anchor_ms: int, limit: int) -> list[Candle]:
        bar = OKX_BARS.get(timeframe)
        if not bar:
            raise ValueError(f"OKX 不支持 timeframe={timeframe}")
        params: dict[str, Any] = {
            "instId": inst_id,
            "bar": bar,
            "limit": max(1, min(int(limit), 300)),
            "after": str(max(0, int(anchor_ms))),
        }
        payload = await self._http_get_json(f"{self.okx_base}/api/v5/market/candles", params)
        if not isinstance(payload, dict):
            raise RuntimeError("OKX 返回格式异常")
        if str(payload.get("code", "")) not in ("", "0"):
            raise RuntimeError(f"OKX code={payload.get('code')} msg={payload.get('msg')}")
        return parse_okx_candles(payload.get("data"), timeframe)

    # ------------------------------------------------------------------ 缓存查询
    async def get_closed_candles(
        self,
        market: Any,
        anchor_ts: float | None = None,
        now_ts: float | None = None,
        *,
        limit: int | None = None,
    ) -> KlineFetchResult:
        """获取锚定在周期起点 anchor_ts（默认 market.start_ts）之前已收盘的 K 线。"""
        timeframe = str(getattr(market, "timeframe", "5m") or "5m")
        anchor = float(market.start_ts if anchor_ts is None else anchor_ts)
        now = float(self._clock() if now_ts is None else now_ts)
        anchor_ms = int(round(anchor * 1000))
        binance_symbol, okx_inst = resolve_symbols(market)
        req_limit = max(self.limit, int(limit or 0))
        key = (binance_symbol, timeframe, anchor_ms, req_limit)
        cached = self._cache.get(key)
        if cached is not None and now < cached[0]:
            hit = cached[1]
            return replace(hit, from_cache=True)

        async with self._lock:
            now = float(self._clock() if now_ts is None else now_ts)
            cached = self._cache.get(key)
            if cached is not None and now < cached[0]:
                return replace(cached[1], from_cache=True)

            errors: list[str] = []
            result: KlineFetchResult | None = None
            for source in ("binance", "okx"):
                try:
                    if source == "binance":
                        raw_candles = await self._fetch_binance(binance_symbol, timeframe, anchor_ms, req_limit)
                    else:
                        raw_candles = await self._fetch_okx(okx_inst, timeframe, anchor_ms, req_limit)
                except Exception as exc:  # 单个数据源失败 -> 降级到下一个
                    errors.append(f"{source}: {type(exc).__name__}: {str(exc)[:120]}")
                    logger.info("K 线主备源降级 %s：%s", source, type(exc).__name__)
                    continue
                all_closed = [c for c in raw_candles if c.close_time_ms <= anchor_ms]
                tail, gap_trimmed = normalize_closed_candles(all_closed, timeframe, anchor)
                if not tail:
                    errors.append(f"{source}: 锚点 {anchor:.3f} 之前无已收盘 K 线")
                    continue
                result = KlineFetchResult(
                    candles=tail,
                    source=source,
                    stale=False,
                    reason=SkipReason.NONE,
                    detail="",
                    fetched_at=now,
                    from_cache=False,
                    continuous=not gap_trimmed,
                    gap_trimmed=gap_trimmed,
                    anchor_ms=anchor_ms,
                    binance_symbol=binance_symbol,
                    okx_inst_id=okx_inst,
                    timeframe=timeframe,
                )
                break

            if result is None:
                result = KlineFetchResult(
                    candles=[],
                    source="none",
                    stale=True,
                    reason=SkipReason.SKIP_STALE_QUOTE,
                    detail="; ".join(errors) or "K 线主备源均不可用",
                    fetched_at=now,
                    anchor_ms=anchor_ms,
                    binance_symbol=binance_symbol,
                    okx_inst_id=okx_inst,
                    timeframe=timeframe,
                )
                ttl = self.failure_cache_ttl
            else:
                ttl = self.cache_ttl
            self._cache[key] = (now + ttl, result)
            # 控制内存缓存规模，清理过期条目
            if len(self._cache) > 64:
                expired = [k for k, (exp, _) in self._cache.items() if exp <= now]
                for k in expired:
                    self._cache.pop(k, None)
            return result

    def evaluate(self, result: KlineFetchResult | None, cfg: Any) -> KlineSignal:
        return evaluate_kline_signal(result, cfg)


__all__ = [
    "SkipReason",
    "Candle",
    "KlineFetchResult",
    "BollingerBand",
    "KlineSignal",
    "KlineProvider",
    "PATTERN_UP",
    "PATTERN_DOWN",
    "resolve_symbols",
    "parse_binance_klines",
    "parse_okx_candles",
    "normalize_closed_candles",
    "candle_directions",
    "detect_pattern",
    "detect_streak",
    "compute_bollinger",
    "evaluate_kline_signal",
    "should_exit_on_boll_mid",
]
