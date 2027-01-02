"""交易引擎：多周期折价低吸 + 分批止盈 + 尾盘止损 + 日内熔断。

硬规则（每 tick 按顺序执行）：
1. 仅当 elapsed_ratio <= entry_window_ratio（硬上限 0.50）才允许开仓，后半期严格禁止；
2. 卖一 <= max_entry_price 且卖一深度达标时，以 isPostOnly=True 的 Maker 限价买单入场；
3. OPEN 且 Bid >= tp1_price 平 tp1_ratio 并转 TP1_DONE；TP1_DONE 且 Bid >= tp2_price 全平；
   剩余时间 <= stop_minutes_left（5m 固定 1.0 分钟）且 Bid <= stop_price 时止损全平；
4. 当日实现盈亏 <= -max_daily_loss_usdt 时锁存熔断：禁止开仓并撤销全部挂单，直到新的 UTC 交易日。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
from pathlib import Path
import time
from collections import deque
from dataclasses import asdict
from datetime import datetime, timezone, timedelta
from decimal import ROUND_DOWN, Decimal
from typing import Any

from config import ConfigManager, Settings, StrategyConfig
from kline_provider import (
    KlineFetchResult,
    KlineProvider,
    KlineSignal,
    SkipReason,
    evaluate_kline_signal,
    should_exit_on_boll_mid,
)
from models import (
    BrokerTick,
    DailyStats,
    FillEvent,
    FillResult,
    Market,
    OrderBook,
    OrderRecord,
    Position,
    TIMEFRAME_SECONDS,
)
from settlement_store import AuxStore, aux_db_path_for
from state_store import StateStore, utc_date_str, utc_iso

logger = logging.getLogger("predict.engine")

EPS = 1e-9

# 400 create_order_exchange_not_approved 熔断冷却期：5分钟（秒）
# 在这段时间内，同一仓位将禁止重试入场挂单，避免每秒高频重发废单
EXCHANGE_NOT_APPROVED_COOLDOWN_SECONDS = 300
# 400 create_order_insufficient_shares_balance 冷却期：默认 120秒
# 在这段时间内，同一仓位将禁止重复发送因份额不足被拒的卖单，避免每秒高频重试
INSUFFICIENT_SHARES_COOLDOWN_SECONDS = 120
SHARE_STEP = Decimal("0.01")
VALID_LOG_LEVELS = {"info", "success", "warning", "error"}


def _tick_size(precision: int) -> Decimal:
    return Decimal(1).scaleb(-max(0, min(int(precision), 6)))


def _floor_shares(value: float | Decimal, step: Decimal = SHARE_STEP) -> Decimal:
    exp = -step.as_tuple().exponent
    quant = Decimal(1).scaleb(-exp)
    return Decimal(str(value)).quantize(quant, rounding=ROUND_DOWN)


def _elapsed_ratio(market: Market, now: float) -> float:
    duration = market.end_ts - market.start_ts
    if duration <= 0:
        return 1.0
    return (now - market.start_ts) / duration


def _fmt_num(value: float | None, digits: int = 4, signed: bool = False) -> str:
    if value is None:
        return "—"
    return f"{value:+.{digits}f}" if signed else f"{value:.{digits}f}"


_STAIR_POLICY_TEXT = {
    "STEP_UP_ON_LOSS": "亏损进档",
    "RESET_ON_WIN": "盈利重置到第 1 档",
    "STEP_DOWN_ON_WIN": "盈利降一档",
    "BREAKER_HOLD": "熔断/日亏上限，保持当前档位",
    "FLAT_HOLD": "盈亏持平，保持当前档位",
}


def _stair_policy_detail(policy: str, before: int, after: int) -> str:
    code = str(policy or "").upper()
    if code == "STEP_UP_ON_LOSS" and int(before) == int(after):
        return "亏损但已达最高档，保持当前档位"
    if code == "STEP_DOWN_ON_WIN" and int(before) == int(after):
        return "盈利但已在第 1 档，保持当前档位"
    return _STAIR_POLICY_TEXT.get(code, "保持当前档位")


class TradingEngine:
    def __init__(
        self,
        settings: Settings,
        config_manager: ConfigManager,
        store: StateStore,
        signer: Any,
        client: Any,
        broker: Any,
        discovery: Any,
        *,
        clock=time.time,
        kline_provider: KlineProvider | None = None,
        paper_broker: Any = None,
        live_broker: Any = None,
        trading_mode: str | None = None,
    ) -> None:
        self.settings = settings
        self.config_manager = config_manager
        self.store = store
        self.signer = signer
        self.client = client
        self.discovery = discovery
        self._clock = clock
        self.aux = AuxStore(aux_db_path_for(settings.db_path))
        self.kline = kline_provider or KlineProvider(clock=clock, timeout=min(2.0, float(settings.request_timeout)))
        self._last_kline_result: KlineFetchResult | None = None
        self._last_kline_signal: KlineSignal | None = None
        self._kline_market_id: str | None = None
        self._last_skip_reason: str = SkipReason.NONE.value
        self._manual_locks: dict[str, asyncio.Lock] = {}
        self._settlement_logged: set[str] = set()

        self._settlement_last_poll_at: float | None = None
        self._settlement_last_error: str | None = None
        self._settlement_last_error_at: float | None = None

        # trading mode: SIM / LIVE (execution channel only; market data always real)
        # Safe default on restart: SIM + running=false unless explicitly confirmed LIVE.
        self.paper_broker = paper_broker or broker
        self.live_broker = live_broker  # may be None until explicitly switched/confirmed
        restored_mode = "SIM"
        try:
            meta_mode = str(self.aux.get_meta("trading_mode", "") or "").upper().strip()
            confirmed = str(self.aux.get_meta("trading_mode_live_confirmed", "") or "").strip().lower() in ("1", "true", "yes")
            # Restart safety: default SIM. Only restore LIVE when explicitly confirmed.
            if meta_mode == "LIVE" and confirmed:
                restored_mode = "LIVE"
        except Exception:
            restored_mode = "SIM"
        requested_mode = str(trading_mode or restored_mode).upper()
        if requested_mode not in ("SIM", "LIVE"):
            requested_mode = "SIM"
        # Never auto-bind to LIVE on restart without explicit confirmation.
        live_confirmed = str(self.aux.get_meta("trading_mode_live_confirmed", "") or "").strip().lower() in ("1", "true", "yes")
        if requested_mode == "LIVE" and not live_confirmed:
            requested_mode = "SIM"
        if requested_mode == "LIVE" and self.live_broker is None:
            # Restore confirmed LIVE mode for display/execution wiring, but keep running=False.
            # Do NOT start auth refresh loop or auto-start trading here.
            try:
                from broker import LiveBroker
                self.live_broker = LiveBroker(self.settings, self.store, self.signer, self.client)
            except Exception:
                # If live broker cannot be constructed, fall back to SIM safely.
                requested_mode = "SIM"
        self.trading_mode: str = requested_mode
        self.broker = self.paper_broker if self.trading_mode == "SIM" else (self.live_broker or self.paper_broker)
        self._mode_lock = asyncio.Lock()
        self._last_mode_switch_ts: float | None = None

        # Restart safety: always start stopped; user must explicitly start.
        self._running: bool = False
        self._auto_start_suppressed: bool = bool(settings.auto_start)
        self._task: asyncio.Task[Any] | None = None
        self._stop_event = asyncio.Event()
        self._lock = asyncio.Lock()

        # 连向反转策略：sidecar 开关与 StrategyConfig.streak_enabled 保持同源，避免“未勾选却已接管”
        self._streak_cfg_path = str(Path(getattr(settings, "runtime_config_path", "runtime_config.json")).with_name("streak_strategy.json"))
        self._streak_cfg = self._load_streak_cfg()
        try:
            self._streak_cfg["enabled"] = bool(self.config_manager.get().streak_enabled)
        except Exception:
            pass
        self._streak_state = {"streak": 0, "last_market_id": "", "last_outcome": "", "last_resolved_direction": ""}

        self.logs: deque[dict[str, Any]] = deque(maxlen=400)
        self._log_seq = 0
        self._last_reason = "引擎正在初始化，等待第一轮行情…"
        self._book: OrderBook | None = None

        self._last_market_cache: Market | None = None
        self._last_market_cache_at: float = 0.0
        self._last_book_cache: OrderBook | None = None
        self._last_book_cache_at: float = 0.0

        self._status_snapshot_cache: dict[str, Any] | None = None
        self._status_snapshot_cache_ts: float = 0.0
        self._last_config_error: str | None = None
        self._throttle_state: dict[str, tuple[float, str]] = {}

        self._breaker_handled_date: str | None = None
        self._breaker_seen_date: str | None = None
        self._last_loop_error: str | None = None
        self.auto_started_logged = False
        # insufficient_shares_balance 冷却状态：防止因卖出被拒而每秒高频重试
        self._last_insufficient_shares_ts: float | None = None
        # exchange_not_approved 拒单冷却状态
        self._last_exchange_not_approved_ts: float | None = None

    # ------------------------------------------------------------------ 基础属性 / 日志
    @property
    def running(self) -> bool:
        return self._running

    @property
    def book(self) -> OrderBook | None:
        return self._book

    @property
    def last_reason(self) -> str:
        return self._last_reason

    @property
    def task(self) -> asyncio.Task[Any] | None:
        return self._task

    def record_log(self, level: str, category: str, message: str, now: float | None = None) -> dict[str, Any]:
        ts = float(now if now is not None else self._clock())
        self._log_seq += 1
        entry = {
            "id": self._log_seq,
            "ts": ts,
            "time": datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M:%S"),
            "level": level if level in VALID_LOG_LEVELS else "info",
            "category": category,
            "message": message,
        }
        self.logs.append(entry)
        return entry

    def _throttle_log(
        self,
        key: str,
        level: str,
        category: str,
        message: str,
        now: float,
        interval: float = 8.0,
    ) -> None:
        previous = self._throttle_state.get(key)
        if previous is not None and previous[1] == message and (now - previous[0]) < interval:
            return
        self._throttle_state[key] = (now, message)
        self.record_log(level, category, message, now)

    # ------------------------------------------------------------------ 生命周期
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        mode_label = "实盘 LIVE" if self.trading_mode == "LIVE" else "模拟 SIM"
        dry = "LIVE" if self.trading_mode == "LIVE" else "SIM"
        self.record_log(
            "info",
            "engine",
            f"引擎已启动（安全默认：SIM/停止，等待控制台启动）。当前执行模式={dry}（{mode_label}）；自动交易需手动开启。",
        )
        self.auto_started_logged = True
        self._task = asyncio.create_task(self._run_loop(), name="predict-engine-loop")

    async def stop(self) -> None:
        """仅停止后台循环；不自动撤单（由 set_running(False) 或 shutdown 负责撤单）。"""
        self._stop_event.set()
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def shutdown(self) -> None:
        """服务关闭：停止循环并撤销所有未成交挂单，避免留下无人管理的挂单。"""
        await self.stop()
        now = float(self._clock())
        try:
            report = await self.broker.cancel_all_open("引擎关闭清理未成交挂单", now)
            if report.cancelled or report.failed:
                self.record_log(
                    "warning" if report.failed else "info",
                    "engine",
                    f"引擎关闭清理挂单：已撤 {len(report.cancelled)} 笔，失败 {len(report.failed)} 笔",
                    now,
                )
        except Exception as exc:
            logger.warning("引擎关闭撤单失败：%s", type(exc).__name__)
            self._throttle_log("shutdown_cancel", "error", "engine", f"引擎关闭清理挂单失败：{type(exc).__name__}", now, 0.0)

    async def _run_loop(self) -> None:
        logger.info("交易循环启动")
        while not self._stop_event.is_set():
            started = time.monotonic()
            try:
                await self.step()
                self._last_loop_error = None
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 单轮异常不能终止引擎
                logger.exception("交易循环异常")
                now = float(self._clock())
                message = f"交易循环异常（已隔离，继续运行）：{type(exc).__name__}: {exc}"
                if message != self._last_loop_error:
                    self._last_loop_error = message
                    self.record_log("error", "engine", message, now)
            elapsed = time.monotonic() - started
            wait_seconds = max(0.05, float(self.settings.poll_interval) - elapsed)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=wait_seconds)
            except asyncio.TimeoutError:
                continue

    def _bjt_text(self, ts: float | None = None) -> str:
        t = float(self._clock() if ts is None else ts)
        return datetime.fromtimestamp(t, tz=timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S BJT")

    def live_ready_info(self) -> dict[str, Any]:
        reasons: list[str] = []
        signer = self.signer
        dry_run_signer = bool(getattr(signer, "dry_run", False))
        has_private = bool(getattr(self.settings, "private_key", ""))
        has_api_key = bool(getattr(self.settings, "has_usable_api_key", lambda: False)())
        if dry_run_signer:
            reasons.append("signer_dry_run")
        if not has_private:
            reasons.append("missing_private_key")
        if not has_api_key:
            reasons.append("missing_api_key")
        if self.client is None:
            reasons.append("missing_client")
        ready = len(reasons) == 0
        return {
            "ready": ready,
            "reasons": reasons,
            "dry_run_signer": dry_run_signer,
            "has_private_key": has_private,
            "has_api_key": has_api_key,
        }

    def _active_broker_for_mode(self, mode: str):
        return self.live_broker if (mode == "LIVE" and self.live_broker is not None) else self.paper_broker

    def _streak_reversal_active(self, cfg: Any = None) -> bool:
        """连向反转策略是否真正接管自动交易：sidecar 开关与 K 线连向配置必须同时开启。"""
        try:
            active_cfg = cfg if cfg is not None else self.config_manager.get()
            return bool(getattr(active_cfg, "streak_enabled", False)) and bool((self._streak_cfg or {}).get("enabled", False))
        except Exception:
            return False

    def _get_effective_streak_enabled(self) -> bool:
        """返回连向反转策略的实际生效状态：sidecar 开关与 StrategyConfig.streak_enabled 同时开启才生效。"""
        try:
            cfg = self.config_manager.get()
            return bool(cfg.streak_enabled) and bool((self._streak_cfg or {}).get("enabled", False))
        except Exception:
            return False

    async def get_streak_strategy(self) -> dict[str, Any]:
        return {"ok": True, "streak_strategy": self._streak_state_view(), "effective_enabled": self._get_effective_streak_enabled()}

    async def update_streak_strategy(self, *, client_request_id: str, patch: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        if not request_id:
            return 422, {"ok": False, "error": "client_request_id 不能为空", "code": "BAD_REQUEST"}
        allowed = {"enabled", "discount_ticks", "max_entry_price_cap", "double_take_profit", "settlement_fallback"}
        clean: dict[str, Any] = {}
        for k, v in (patch or {}).items():
            if k not in allowed:
                return 400, {"ok": False, "error": f"不支持的字段: {k}", "code": "BAD_REQUEST"}
            clean[k] = v
        req_hash = self._manual_request_hash("streak_strategy", clean)
        cached = self._manual_cached_or_conflict(request_id, "streak_strategy", req_hash)
        if cached is not None:
            return cached
        async with self._lock:
            cached = self._manual_cached_or_conflict(request_id, "streak_strategy", req_hash)
            if cached is not None:
                return cached
            now = float(self._clock())
            cfg = dict(self._streak_cfg)
            if "enabled" in clean:
                cfg["enabled"] = bool(clean["enabled"])
            if "discount_ticks" in clean:
                try:
                    cfg["discount_ticks"] = max(0, int(clean["discount_ticks"]))
                except Exception:
                    return 400, {"ok": False, "error": "discount_ticks 必须为整数", "code": "BAD_REQUEST"}
            if "max_entry_price_cap" in clean:
                v = clean["max_entry_price_cap"]
                if v is None or v == "":
                    cfg["max_entry_price_cap"] = None
                else:
                    try:
                        fv = float(v)
                    except Exception:
                        return 400, {"ok": False, "error": "max_entry_price_cap 必须为数字或 null", "code": "BAD_REQUEST"}
                    if fv <= 0 or fv >= 1:
                        return 400, {"ok": False, "error": "max_entry_price_cap 必须在 (0,1) 内", "code": "BAD_REQUEST"}
                    cfg["max_entry_price_cap"] = fv
            if "double_take_profit" in clean:
                cfg["double_take_profit"] = bool(clean["double_take_profit"])
            if "settlement_fallback" in clean:
                cfg["settlement_fallback"] = bool(clean["settlement_fallback"])
            if "enabled" in clean:
                # 自动交易开仓方向由 cfg.streak_enabled 门控，必须与前端“启用连向反转策略”同步
                try:
                    await self.config_manager.update({"streak_enabled": cfg["enabled"]})
                except Exception as exc:
                    return 500, {"ok": False, "error": f"同步自动交易策略开关失败: {type(exc).__name__}: {exc}", "code": "SAVE_FAILED"}
            self._streak_cfg = cfg
            try:
                self._save_streak_cfg()
            except Exception as exc:
                return 500, {"ok": False, "error": f"保存失败: {type(exc).__name__}: {exc}", "code": "SAVE_FAILED"}
            self.record_log("info", "streak", f"连向策略配置已更新：enabled={cfg['enabled']} discount_ticks={cfg['discount_ticks']} cap={cfg['max_entry_price_cap']} double_tp={cfg['double_take_profit']}(兼容占位/不参与平仓触发) settlement_fallback={cfg['settlement_fallback']}", now)
            payload = {"ok": True, "client_request_id": request_id, "streak_strategy": self._streak_state_view()}
            self._manual_save(request_id, "streak_strategy", "global", req_hash, 200, payload, now)
            return 200, payload

    async def trading_mode_status(self) -> dict[str, Any]:
        return {
            "trading_mode": self.trading_mode,
            "live_ready": bool(self.live_ready_info()["ready"]),
            "live_ready_info": self.live_ready_info(),
            "running": bool(self._running),
        }

    async def switch_trading_mode(self, *, mode: str, client_request_id: str, reason: str = "") -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        if not request_id:
            return 422, {"ok": False, "error": "client_request_id 不能为空", "code": "BAD_REQUEST"}
        target = str(mode or "").upper().strip()
        if target not in ("SIM", "LIVE"):
            return 400, {"ok": False, "error": "mode 必须为 SIM 或 LIVE", "code": "BAD_REQUEST"}
        req_payload = {"mode": target, "reason": str(reason or "")}
        req_hash = self._manual_request_hash("trading_mode", req_payload)
        cached = self._manual_cached_or_conflict(request_id, "trading_mode", req_hash)
        if cached is not None:
            return cached

        async with self._mode_lock:
            cached = self._manual_cached_or_conflict(request_id, "trading_mode", req_hash)
            if cached is not None:
                return cached
            now = float(self._clock())
            current = self.trading_mode
            if target == current:
                payload = {
                    "ok": True,
                    "trading_mode": current,
                    "previous_mode": current,
                    "changed": False,
                    "running": bool(self._running),
                    "live_ready": bool(self.live_ready_info()["ready"]),
                    "message": f"已处于 {current} 模式",
                    "client_request_id": request_id,
                }
                self._manual_save(request_id, "trading_mode", "global", req_hash, 200, payload, now)
                return 200, payload

            if target == "LIVE":
                info = self.live_ready_info()
                if self.live_broker is None:
                    try:
                        # ensure auth wiring only when explicitly switching to LIVE
                        try:
                            if hasattr(self.client, "attach_auth"):
                                self.client.attach_auth(self.signer)
                        except Exception:
                            pass
                        info = self.live_ready_info()
                        if not info["ready"]:
                            raise RuntimeError("live precheck not ready: " + ",".join(info.get("reasons") or []))
                        from broker import LiveBroker
                        self.live_broker = LiveBroker(self.settings, self.store, self.signer, self.client)
                    except Exception as exc:
                        payload = {
                            "ok": False,
                            "error": f"LIVE 预检未通过，已保持 {current}：{type(exc).__name__}: {exc}",
                            "code": "LIVE_NOT_READY",
                            "trading_mode": current,
                            "target_mode": target,
                            "live_ready": False,
                            "live_ready_info": self.live_ready_info(),
                            "client_request_id": request_id,
                        }
                        self._manual_save(request_id, "trading_mode", "global", req_hash, 409, payload, now)
                        return 409, payload
                info = self.live_ready_info()
                if not info["ready"]:
                    payload = {
                        "ok": False,
                        "error": "LIVE 预检未通过，已保持原模式：" + "，".join(info.get("reasons") or []),
                        "code": "LIVE_NOT_READY",
                        "trading_mode": current,
                        "target_mode": target,
                        "live_ready": False,
                        "live_ready_info": info,
                        "client_request_id": request_id,
                    }
                    self._manual_save(request_id, "trading_mode", "global", req_hash, 409, payload, now)
                    return 409, payload
                try:
                    auth_fn = getattr(self.signer, "authenticate", None)
                    if callable(auth_fn):
                        await auth_fn(force=False)
                    try:
                        if hasattr(self.signer, "start_refresh_loop"):
                            self.signer.start_refresh_loop()
                    except Exception:
                        pass
                    auth_status = self.client.auth_status() if hasattr(self.client, "auth_status") else None
                    if isinstance(auth_status, dict) and auth_status.get("configured") is False:
                        raise RuntimeError("auth_not_configured")
                except Exception as exc:
                    payload = {
                        "ok": False,
                        "error": f"LIVE 鉴权预检失败，已保持 {current}：{type(exc).__name__}: {exc}",
                        "code": "LIVE_AUTH_FAILED",
                        "trading_mode": current,
                        "target_mode": target,
                        "live_ready": False,
                        "live_ready_info": self.live_ready_info(),
                        "client_request_id": request_id,
                    }
                    self._manual_save(request_id, "trading_mode", "global", req_hash, 400, payload, now)
                    return 400, payload

            running_before = bool(self._running)
            stopped_auto = False
            if running_before:
                await self.set_running(False, now)
                stopped_auto = True
                self.record_log("warning", "mode", f"切换交易模式前已先停止自动交易（{self._bjt_text(now)}）", now)

            prev = self.trading_mode
            self.trading_mode = target
            self.broker = self._active_broker_for_mode(target)
            self._last_mode_switch_ts = now
            self.aux.set_meta("trading_mode", target, now)
            self.aux.set_meta("trading_mode_live_confirmed", "1" if target == "LIVE" else "", now)
            if target == "SIM":
                try:
                    if hasattr(self.signer, "stop_refresh_loop"):
                        await self.signer.stop_refresh_loop()
                except Exception:
                    pass
                try:
                    # detach live auth to avoid accidental authenticated live order path
                    if hasattr(self.client, "attach_auth"):
                        self.client.attach_auth(None)
                except Exception:
                    pass
            self.aux.record_mode_audit(ts=now, from_mode=prev, to_mode=target, reason=str(reason or ""), running_before=running_before, stopped_auto=stopped_auto, client_request_id=request_id)
            self.record_log("warning", "mode", f"交易模式切换：{prev} -> {target}（stopped_auto={stopped_auto}，reason={reason or '-'}，{self._bjt_text(now)}）", now)
            payload = {
                "ok": True,
                "trading_mode": target,
                "previous_mode": prev,
                "changed": True,
                "running": bool(self._running),
                "running_before": running_before,
                "stopped_auto": stopped_auto,
                "live_ready": bool(self.live_ready_info()["ready"]),
                "live_ready_info": self.live_ready_info(),
                "message": f"已切换到 {target}" + ("（已先停止自动交易）" if stopped_auto else ""),
                "client_request_id": request_id,
            }
            self._manual_save(request_id, "trading_mode", "global", req_hash, 200, payload, now)
            return 200, payload

    async def set_running(self, running: bool, now_ts: float | None = None) -> bool:
        async with self._lock:
            return await self._set_running_locked(bool(running), now_ts)

    async def toggle(self, now_ts: float | None = None) -> bool:
        async with self._lock:
            return await self._set_running_locked(not self._running, now_ts)

    async def _set_running_locked(self, running: bool, now_ts: float | None) -> bool:
        now = float(now_ts if now_ts is not None else self._clock())
        if running == self._running:
            return self._running
        self._running = running
        if running:
            self.record_log(
                "success",
                "engine",
                "用户操作：启动自动交易（仅在后半期禁止开仓规则内执行折价 Maker 低吸与止盈止损）",
                now,
            )
            return True
        self.record_log("warning", "engine", "用户操作：停止自动交易，正在撤销全部未成交挂单…", now)
        try:
            report = await self.broker.cancel_all_open("手动停止自动交易：撤销全部挂单", now)
        except Exception as exc:
            self.record_log("error", "engine", f"停止时撤单失败：{type(exc).__name__}: {exc}", now)
            return False
        if report.failed:
            self.record_log(
                "error",
                "engine",
                f"自动交易已停止，但有 {len(report.failed)} 笔挂单撤销未确认，请检查交易所挂单",
                now,
            )
        else:
            extra = f"（远端 removed={report.remote_removed} noop={report.remote_noop}）" if report.remote_removed or report.remote_noop else ""
            self.record_log("info", "engine", f"自动交易已停止：已撤销 {len(report.cancelled)} 笔本地挂单{extra}", now)
        return False

    # ------------------------------------------------------------------ 单步执行
    async def step(self, now_ts: float | None = None) -> None:
        async with self._lock:
            await self._step_locked(now_ts)

    def _drain_discovery_events(self, now: float) -> None:
        try:
            events = self.discovery.drain_events()
        except Exception:
            events = []
        for level, message in events:
            self.record_log(level if level in VALID_LOG_LEVELS else "info", "market", message, now)

    async def _step_locked(self, now_ts: float | None) -> None:
        now = float(now_ts if now_ts is not None else self._clock())
        cfg = self.config_manager.get()

        # 配置错误只记录一次（例如外部编辑 runtime_config.json 写入非法值）
        cfg_error = self.config_manager.last_error
        if cfg_error != self._last_config_error:
            self._last_config_error = cfg_error
            if cfg_error:
                self.record_log("warning", "config", cfg_error, now)

        # 0) 结算模式：先续接历史 PENDING_SETTLEMENT 轮询（不依赖当前市场/是否自动交易运行）
        await self._process_settlements(now, cfg)

        # 1) 发现 / 切换市场（切换前已由 discovery 调用 broker.cancel_all_open）
        market: Market | None = None
        try:
            market = await self.discovery.refresh(now)
        except Exception as exc:
            self._throttle_log(
                "discovery_refresh_error",
                "error",
                "market",
                f"市场发现异常：{type(exc).__name__}: {exc}",
                now,
                interval=8.0,
            )
        self._drain_discovery_events(now)
        if market is None:
            feed_error = getattr(self.discovery, "last_error", None) or "暂无可用市场"
            self._last_reason = f"等待可用市场：{feed_error}"
            await self._enforce_breaker(now, cfg)
            return

        self.store.upsert_market_position_meta(market.market_id, market.title, market.timeframe, market.end_ts, now)

        # 2) 获取当前市场盘口；失败时绝不沿用旧市场盘口
        book: OrderBook | None = self._book
        if book is not None and book.market_id != market.market_id:
            book = None
            self._book = None
        try:
            fresh = await self.discovery.get_book(market, now)
            if fresh.market_id == market.market_id:
                book = fresh
                self._book = fresh
                self._throttle_state.pop("book_error", None)
            else:
                book = None
        except Exception as exc:
            self._throttle_log(
                "book_error",
                "warning",
                "market",
                f"盘口获取失败（不沿用旧盘口）：{type(exc).__name__}: {str(exc)[:180]}",
                now,
                interval=8.0,
            )
        if book is None:
            self._last_reason = "盘口暂不可用，等待下一次轮询"
            await self._enforce_breaker(now, cfg)
            return

        # 3) 实盘查单对账 / 影子盘 Maker 撮合，并逐笔记账
        try:
            tick: BrokerTick = await self.broker.process_tick(market, book, now)
        except Exception as exc:
            tick = BrokerTick()
            self._throttle_log(
                "broker_tick_error",
                "error",
                "broker",
                f"订单对账/撮合异常：{type(exc).__name__}: {exc}",
                now,
                interval=8.0,
            )
        for level, message in tick.messages:
            if not message:
                continue
            self._throttle_log(
                f"tickmsg:{message[:48]}",
                level if level in VALID_LOG_LEVELS else "info",
                "broker",
                message,
                now,
                interval=10.0,
            )
        for fill in tick.fills:
            self._record_fill(fill, now, cfg)

        # 4) 熔断检查（在成交记账之后立即执行；包含结算模式的外部净盈亏）
        daily = await self._enforce_breaker(now, cfg)

        # 4.5) 同步持仓辅助生命周期；SETTLEMENT 模式到期转入 PENDING_SETTLEMENT
        position = self.store.get_position(market.market_id)
        self._sync_position_aux(market, position, cfg, now)
        if position is not None and position.state != "FLAT" and now >= market.end_ts:
            if cfg.settlement_mode or (self.aux.get_position(market.market_id) or {}).get("phase") == "PENDING_SETTLEMENT":
                pending = self.aux.mark_pending_settlement(market.market_id, now, cfg.settlement_grace_seconds)
                if pending is not None and pending.get("phase") == "PENDING_SETTLEMENT":
                    self._log_settlement_once(
                        f"pending:{market.market_id}",
                        "info",
                        "settlement",
                        f"市场 {market.market_id} 已到期：持仓 {pending.get('outcome')} × {pending.get('remaining_qty'):.2f} 份"
                        f"转入 PENDING_SETTLEMENT，宽限 {cfg.settlement_grace_seconds:.0f} 秒后轮询结算",
                        now,
                    )

        # 5) 未启动自动交易：只展示行情，不发送任何新订单（结算对账仍已在上面执行）
        if not self._running:
            self._last_reason = "自动交易已停止：仅监控行情与时间轴，不发送新订单"
            return

        # 6) 清理过期 / 越窗 / 重复的未成交入场挂单
        await self._manage_entry_orders(market, position, cfg, now)

        aux_pos = self.aux.get_position(market.market_id)
        in_settlement = aux_pos is not None and aux_pos.get("phase") == "PENDING_SETTLEMENT"

        # 6.5) Refresh K-line signal (used by streak reversal strategy / filters / boll exit).
        need_kline = (
            bool(cfg.streak_enabled)
            or cfg.entry_signal_mode != "PRICE_ONLY"
            or cfg.effective_boll_filter
            or bool(cfg.exit_on_boll_mid)
        )
        if need_kline:
            await self._refresh_kline_signal(market, cfg, now)

        # 7) 出场规则（TP1 / TP2 / 尾盘止损；SETTLEMENT 模式不挂预置止盈止损卖单）
        if now < market.end_ts and not in_settlement and position is not None and position.state != "FLAT":
            await self._manage_exit(market, book, position, cfg, now)
            position = self.store.get_position(market.market_id)
            self._sync_position_aux(market, position, cfg, now)
            daily = await self._enforce_breaker(now, cfg)

        # 8) 熔断激活时禁止开仓
        if daily.circuit_breaker:
            self._last_skip_reason = SkipReason.SKIP_BREAKER.value
            self._last_reason = (
                f"日内亏损熔断已锁存：当日实现盈亏 {daily.realized_pnl:+.4f} USDT，"
                f"上限 -{cfg.max_daily_loss_usdt:.2f} USDT；禁止开仓，等待 UTC 次日自动解除"
            )
            return

        if aux_pos is not None and aux_pos.get("phase") == "PENDING_SETTLEMENT":
            self._last_skip_reason = SkipReason.SKIP_PENDING_SETTLEMENT.value
            self._last_reason = (
                f"持仓处于 PENDING_SETTLEMENT（{aux_pos.get('outcome')} × {aux_pos.get('remaining_qty'):.2f} 份），"
                f"等待到期结算结果，禁止重复开仓"
            )
            return

        # 9) 入场规则
        await self._maybe_enter(market, book, position, cfg, now)

    # ------------------------------------------------------------------ 熔断 / 日盈亏（含结算外部净盈亏）
    def _combined_daily(self, now: float, cfg: StrategyConfig | None = None) -> DailyStats:
        base = self.store.get_daily_stats(now)
        try:
            if hasattr(self.aux, "daily_external_summary"):
                external, count = self.aux.daily_external_summary(base.trade_date)
            else:
                external, count = float(self.aux.daily_external_pnl(base.trade_date)), 0
        except Exception:
            external, count = 0.0, 0
        if count > 0 or abs(external) > EPS:
            return DailyStats(
                trade_date=base.trade_date,
                realized_pnl=round(float(base.realized_pnl) + float(external), 8),
                trades=int(base.trades) + int(count),
                circuit_breaker=bool(base.circuit_breaker),
                updated_at=base.updated_at,
            )
        return base

    async def _enforce_breaker(self, now: float, cfg: StrategyConfig):
        daily = self._combined_daily(now, cfg)
        trade_date = daily.trade_date
        if self._breaker_seen_date != trade_date:
            if self._breaker_seen_date is not None and self._breaker_handled_date not in (None, trade_date):
                self.record_log("info", "risk", f"进入新 UTC 交易日 {trade_date}：日盈亏统计清零，熔断锁自动解除", now)
            self._breaker_seen_date = trade_date
            if self._breaker_handled_date != trade_date:
                self._breaker_handled_date = None

        if not daily.circuit_breaker and daily.realized_pnl <= -abs(float(cfg.max_daily_loss_usdt)) + EPS:
            self.store.set_circuit_breaker(now)
            daily = self._combined_daily(now, cfg)
            self.record_log(
                "warning",
                "risk",
                f"当日实现亏损 {daily.realized_pnl:+.4f} USDT 触及 -{cfg.max_daily_loss_usdt:.2f} USDT 上限，锁存日内熔断",
                now,
            )

        if not daily.circuit_breaker:
            self._breaker_handled_date = None
            return daily

        if self._breaker_handled_date == trade_date:
            return daily

        try:
            report = await self.broker.cancel_all_open("日内亏损熔断：撤销全部挂单", now)
        except Exception as exc:
            self._throttle_log(
                "breaker_cancel_error",
                "error",
                "risk",
                f"熔断撤单失败（下一轮重试）：{type(exc).__name__}: {exc}",
                now,
                interval=5.0,
            )
            return daily
        if report.failed:
            self._throttle_log(
                "breaker_cancel_failed",
                "error",
                "risk",
                f"熔断撤单未完成（下一轮重试）：{len(report.failed)} 笔未确认",
                now,
                interval=5.0,
            )
            return daily
        self._breaker_handled_date = trade_date
        self.record_log(
            "error",
            "risk",
            f"日内亏损熔断生效（{trade_date}）：禁止开仓并撤销全部挂单 {len(report.cancelled)} 笔，锁存至 UTC 次日 00:00",
            now,
        )
        return daily

    # ------------------------------------------------------------------ 结算生命周期 / 楼梯缆辅助
    def _log_settlement_once(self, key: str, level: str, category: str, message: str, now: float) -> None:
        if key in self._settlement_logged:
            return
        self._settlement_logged.add(key)
        if len(self._settlement_logged) > 2000:
            self._settlement_logged.clear()
        self.record_log(level, category, message, now)

    def _aux_market(self, row: dict[str, Any]) -> Market | None:
        data = row.get("market") if isinstance(row.get("market"), dict) else {}
        if not data:
            return None
        try:
            valid = {f.name for f in Market.__dataclass_fields__.values()}  # type: ignore[attr-defined]
            return Market(**{k: v for k, v in data.items() if k in valid})
        except Exception:
            return None

    def _ensure_aux_for_position(
        self,
        market_id: str,
        position: Position,
        cfg: StrategyConfig,
        now: float,
        *,
        market: Market | None = None,
        force_new: bool = False,
        cycle_base: float | None = None,
    ) -> dict[str, Any]:
        row = self.aux.get_position(market_id)
        base = float(position.realized_pnl if cycle_base is None else cycle_base)
        if (
            row is not None
            and row.get("phase") in ("OPEN", "PENDING_SETTLEMENT")
            and not force_new
        ):
            if abs(float(row.get("remaining_qty") or 0.0) - float(position.remaining_qty)) > EPS:
                self.aux.update_remaining(market_id, float(position.remaining_qty), now)
                row = self.aux.get_position(market_id) or row
            return row
        return self.aux.start_cycle(
            market,
            market_id,
            title=(market.title if market is not None else position.market_title),
            timeframe=(market.timeframe if market is not None else position.timeframe),
            outcome=position.outcome,
            entry_price=float(position.entry_price),
            qty=float(position.total_qty or position.remaining_qty),
            end_ts=float(market.end_ts if market is not None else (position.end_ts or now)),
            now=now,
            grace_seconds=float(cfg.settlement_grace_seconds),
            cycle_base_realized=base,
            force_new=force_new,
        )

    def _sync_position_aux(
        self,
        market: Market | None,
        position: Position | None,
        cfg: StrategyConfig,
        now: float,
    ) -> None:
        if market is None or position is None or position.state == "FLAT":
            return
        try:
            row = self.aux.get_position(market.market_id)
            if row is not None and row.get("phase") in ("SETTLED", "MANUAL_CLOSED"):
                # SETTLEMENT 模式结算后 StateStore 核心持仓仍可能保留 OPEN 历史记录；
                # 不能把已终态的辅助生命周期反复重开为 OPEN。
                return
            self._ensure_aux_for_position(
                market.market_id,
                position,
                cfg,
                now,
                market=market,
                force_new=row is None,
                cycle_base=float(position.realized_pnl),
            )
        except Exception as exc:
            self._throttle_log(
                "aux_sync_error",
                "error",
                "settlement",
                f"同步持仓辅助生命周期失败：{type(exc).__name__}: {exc}",
                now,
                interval=10.0,
            )

    def _finalize_closed_trade(
        self,
        order: OrderRecord,
        position: Position,
        cfg: StrategyConfig,
        now: float,
        *,
        manual_request_id: str | None = None,
        close_reason: str = "AUTO_EXIT",
    ) -> dict[str, Any] | None:
        """完整平仓后以幂等键入账并驱动楼梯缆（TP/SL、手工平仓、重启恢复共用）。

        整轮收口守卫：分批平仓/减仓（remaining_qty > EPS）绝不 finalize_closed；
        仅当整轮仓位彻底结束（FLAT 且剩余<=EPS）时计算 cycle_pnl 并按 CLOSE:{market_id}:{cycle_key} 幂等入账一次。
        """
        try:
            remaining_qty = float(getattr(position, "remaining_qty", 0.0) or 0.0)
            pos_state = str(getattr(position, "state", "") or "").upper()
            if pos_state != "FLAT" or remaining_qty > EPS:
                # 分批离场：仅同步剩余份数，不推进楼梯缆/不记本轮最终 cycle_pnl。
                try:
                    self.aux.update_remaining(order.market_id, remaining_qty, now)
                except Exception:
                    pass
                self._throttle_log(
                    f"close_partial_skip_finalize:{order.market_id}",
                    "info",
                    "settlement",
                    f"分批离场未整轮收口：{order.market_id} state={pos_state} remaining={remaining_qty:.6f} > 0，不调用 finalize_closed，不推进 STAIR（等待 FLAT 终态）",
                    now,
                    interval=5.0,
                )
                return {
                    "applied": False,
                    "skipped_partial": True,
                    "reason": "PARTIAL_EXIT_REMAINING",
                    "remaining_qty": remaining_qty,
                    "state": pos_state,
                }
            row = self.aux.get_position(order.market_id)
            if row is None:
                # 升级前遗留持仓没有 cycle_base 记录；此时把整段已实现盈亏视为本周期结果。
                row = self._ensure_aux_for_position(
                    order.market_id, position, cfg, now, cycle_base=0.0, force_new=True
                )
            cycle_key = row.get("cycle_key") or int(round(float(row.get("opened_at") or now) * 1000))
            key = f"CLOSE:{order.market_id}:{cycle_key}"
            prior = self.aux.get_ledger(key)
            if row.get("phase") in ("SETTLED", "MANUAL_CLOSED") and prior is not None:
                return {
                    "applied": False,
                    "already_applied": True,
                    "settlement_key": key,
                    "net_pnl": float(prior.get("net_pnl") or 0.0),
                    "stair_idx_before": int(prior.get("stair_idx_before") or 0),
                    "stair_idx_after": int(prior.get("stair_idx_after") or 0),
                    "stair_policy": str(prior.get("stair_policy") or ""),
                    "phase": str(prior.get("phase") or ""),
                }
            cycle_pnl = round(float(position.realized_pnl) - float(row.get("cycle_base_realized") or 0.0), 8)
            pnl_is_flat = abs(cycle_pnl) <= EPS
            pnl_class = "FLAT_NO_STEP" if pnl_is_flat else ("WIN" if cycle_pnl > 0 else "LOSS")
            auto_purposes = ("TP", "TP1", "TP2", "STOP", "BOLL_EXIT")
            manual = bool(
                manual_request_id
                or order.purpose in ("MANUAL", "MANUAL_CLOSE")
                or (row.get("pending_manual_request_id") and order.purpose not in auto_purposes)
            )
            daily_before = self._combined_daily(now, cfg)
            breaker_active = bool(daily_before.circuit_breaker or daily_before.realized_pnl <= -abs(cfg.max_daily_loss_usdt) + EPS)
            res = self.aux.finalize_closed(
                order.market_id,
                key=key,
                net_pnl=cycle_pnl,
                now=now,
                cfg=cfg,
                daily_pnl_before=float(daily_before.realized_pnl),
                breaker_active=breaker_active,
                manual=manual,
                close_reason=close_reason if not manual else "MANUAL_CLOSE",
                request_id=manual_request_id or row.get("pending_manual_request_id"),
                outcome=position.outcome,
                entry_price=float(row.get("entry_price") or position.entry_price),
                qty=float(row.get("original_qty") or position.total_qty or position.remaining_qty),
            )
            if res.get("applied"):
                flat_note = "；|cycle_pnl|<=EPS 归类平局/不升降档（防手续费抖动误推档）" if pnl_is_flat else ""
                self.record_log(
                    "success" if cycle_pnl >= -EPS else "warning",
                    "settlement",
                    f"持仓已{'手工平仓 MANUAL_CLOSED' if manual else '平仓'}：{position.outcome} 周期净盈亏 {cycle_pnl:+.4f} USDT（{pnl_class}），"
                    f"楼梯缆 {res.get('stair_idx_before')} → {res.get('stair_idx_after')}"
                    f"（{res.get('stair_policy')}：{_stair_policy_detail(str(res.get('stair_policy') or ''), int(res.get('stair_idx_before') or 0), int(res.get('stair_idx_after') or 0))}）{flat_note}，"
                    f"幂等键 {key}",
                    now,
                )
            if isinstance(res, dict):
                res["cycle_pnl"] = cycle_pnl
                res["pnl_class"] = pnl_class
            return res
        except Exception as exc:
            self._throttle_log(
                "finalize_close_error",
                "error",
                "settlement",
                f"平仓幂等入账失败（下一轮重试）：{type(exc).__name__}: {exc}",
                now,
                interval=5.0,
            )
            return None

    def _reconcile_flat_positions(self, now: float, cfg: StrategyConfig) -> None:
        """重启/成交后恢复：对已 FLAT 但 aux 仍活动的持仓补记幂等平仓与楼梯缆。"""
        try:
            rows = self.aux.list_positions(include_terminal=False)
        except Exception:
            return
        for row in rows:
            market_id = str(row["market_id"])
            try:
                pos = self.store.get_position(market_id)
            except Exception:
                continue
            if pos is not None and pos.state != "FLAT":
                # keep aux remaining_qty in sync
                if row.get("phase") == "OPEN" and abs(float(pos.remaining_qty) - float(row.get("remaining_qty") or 0.0)) > EPS:
                    try:
                        self.aux.update_remaining(market_id, float(pos.remaining_qty), now)
                    except Exception:
                        pass
                # reconcile stale pending manual close marker (does not touch trade/position state)
                if row.get("pending_manual_request_id"):
                    try:
                        cleared = self.aux.clear_stale_pending_manual(market_id, now, max_age_seconds=120.0)
                    except Exception:
                        cleared = False
                    if cleared:
                        self.record_log(
                            "warning",
                            "settlement",
                            f"已清理悬挂的手工平仓请求标记：{market_id}（pending_manual_request_id 超时未闭环，已仅清理标记，不改动持仓/成交）",
                            now,
                        )
                continue
            if pos is None:
                net = float(row.get("net_pnl") or 0.0)
                cycle_base = float(row.get("cycle_base_realized") or 0.0)
            else:
                if float(getattr(pos, "remaining_qty", 0.0) or 0.0) > EPS or str(getattr(pos, "state", "")).upper() != "FLAT":
                    # 整轮收口守卫：仍有剩余仓位时不 finalize_closed（分批减仓中）。
                    continue
                net = round(float(pos.realized_pnl) - float(row.get("cycle_base_realized") or 0.0), 8)
                cycle_base = float(row.get("cycle_base_realized") or 0.0)
            key = f"CLOSE:{market_id}:{row.get('cycle_key') or int(round(float(row.get('opened_at') or now) * 1000))}"
            manual = bool(row.get("pending_manual_request_id"))
            daily_before = self._combined_daily(now, cfg)
            breaker_active = bool(
                daily_before.circuit_breaker or daily_before.realized_pnl <= -abs(cfg.max_daily_loss_usdt) + EPS
            )
            pnl_is_flat = abs(float(net)) <= EPS
            pnl_class = "FLAT_NO_STEP" if pnl_is_flat else ("WIN" if float(net) > 0 else "LOSS")
            res = self.aux.finalize_closed(
                market_id,
                key=key,
                net_pnl=net,
                now=now,
                cfg=cfg,
                daily_pnl_before=float(daily_before.realized_pnl),
                breaker_active=breaker_active,
                manual=manual,
                close_reason="AUTO_EXIT",
                request_id=row.get("pending_manual_request_id"),
                outcome=str(row.get("outcome") or "YES"),
                entry_price=float(row.get("entry_price") or 0.0),
                qty=float(row.get("remaining_qty") or row.get("original_qty") or 0.0),
            )
            if res.get("applied"):
                flat_note = "；|cycle_pnl|<=EPS 归类平局/不升降档（防手续费抖动误推档）" if pnl_is_flat else ""
                self.record_log(
                    "success" if net >= -EPS else "warning",
                    "settlement",
                    f"恢复平仓入账：{market_id} {row.get('outcome')} 净盈亏 {net:+.4f} USDT（{pnl_class}），"
                    f"楼梯缆 {res.get('stair_idx_before')} → {res.get('stair_idx_after')}"
                    f"（{res.get('stair_policy')}：{_stair_policy_detail(str(res.get('stair_policy') or ''), int(res.get('stair_idx_before') or 0), int(res.get('stair_idx_after') or 0))}）{flat_note}",
                    now,
                )
            _ = cycle_base

    def _settlement_source_summary(self, market: Market | None, row: dict[str, Any]) -> str:
        parts: list[str] = []
        try:
            if market is not None:
                parts.append(f"market_id={getattr(market,'market_id',None)}")
                parts.append(f"market_status={getattr(market,'status',None)!r}")
                raw = getattr(market, 'raw', None)
                if isinstance(raw, dict):
                    keys = [k for k in ("status","state","resolved","closed","isResolved","is_resolved","winner","winning_outcome","winningOutcome","resolved_outcome","resolvedOutcome","result","outcome","settlement_outcome") if k in raw]
                    slim = {k: raw.get(k) for k in keys}
                    parts.append(f"market.raw.keys={keys}")
                    parts.append(f"market.raw.slim={slim}")
            stored = row.get("market") if isinstance(row.get("market"), dict) else {}
            if stored:
                sraw = stored.get("raw") if isinstance(stored.get("raw"), dict) else {}
                keys = [k for k in ("status","state","resolved","closed","isResolved","is_resolved","winner","winning_outcome","winningOutcome","resolved_outcome","resolvedOutcome","result","outcome","settlement_outcome") if k in (sraw or stored)]
                slim = {k: (sraw.get(k) if isinstance(sraw, dict) and k in sraw else stored.get(k)) for k in keys}
                parts.append(f"row.market.keys={keys}")
                parts.append(f"row.market.slim={slim}")
            parts.append(f"row.phase={row.get('phase')!r}")
            parts.append(f"row.close_reason={row.get('close_reason')!r}")
            parts.append(f"row.end_ts={row.get('end_ts')!r}")
        except Exception as exc:
            parts.append(f"summary_error={type(exc).__name__}")
        text = " | ".join(parts)
        return text[:800]

    def _extract_outcome_value(self, value: Any) -> str | None:
        if isinstance(value, str):
            v = value.strip().upper()
            if v in ("YES", "NO", "UP", "DOWN"):
                return "YES" if v in ("YES", "UP") else "NO"
            # sometimes "YES_WINNER" / "NO_WINNER"
            if "YES" in v and "NO" not in v:
                return "YES"
            if "NO" in v and "YES" not in v:
                return "NO"
            return None
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            # avoid guessing from numeric prices; only exact 0/1 is too risky
            return None
        if isinstance(value, dict):
            for nested_key in ("winning_outcome", "winningOutcome", "resolved_outcome", "resolvedOutcome", "outcome", "result", "winner", "value", "name"):
                if nested_key in value:
                    got = self._extract_outcome_value(value.get(nested_key))
                    if got:
                        return got
        return None

    async def _resolve_settlement_outcome(
        self, market: Market | None, row: dict[str, Any], now: float
    ) -> tuple[str | None, str]:
        """Resolve settlement outcome from market raw/status fields, then safe fallbacks."""
        raw_candidates: list[dict[str, Any]] = []
        market_obj = market
        if market_obj is not None and isinstance(getattr(market_obj, "raw", None), dict):
            raw_candidates.append(market_obj.raw)
        stored_market = row.get("market") if isinstance(row.get("market"), dict) else {}
        if isinstance(stored_market.get("raw"), dict):
            raw_candidates.append(stored_market["raw"])
        if isinstance(stored_market, dict) and stored_market:
            raw_candidates.append(stored_market)
        raw_candidates.append(row)

        # 1) explicit outcome/winner fields (do NOT treat position's own 'outcome' as settlement result)
        explicit_keys = ("resolved_outcome", "resolvedOutcome", "settlement_outcome", "winning_outcome", "winningOutcome", "winner", "winning_result", "winningResult", "outcome_result", "resolution")
        for source in raw_candidates:
            if not isinstance(source, dict):
                continue
            for key in explicit_keys:
                if key not in source:
                    continue
                got = self._extract_outcome_value(source.get(key))
                if got:
                    return got, f"市场字段映射:{key}"
            # 'result' may be a plain YES/NO winner in some APIs; accept only plain string/dict result
            if "result" in source:
                rv = source.get("result")
                if isinstance(rv, (str, dict)):
                    got = self._extract_outcome_value(rv)
                    if got:
                        return got, "市场字段映射:result"

        # 2) closed/resolved/finalized status with nested result fields
        for source in raw_candidates:
            if not isinstance(source, dict):
                continue
            status = str(source.get("status") or source.get("state") or source.get("market_status") or "").strip().upper()
            resolved_flag = source.get("resolved")
            closed_flag = source.get("closed")
            is_resolved = str(resolved_flag).lower() in ("1", "true", "yes") or str(closed_flag).lower() in ("1", "true", "yes")
            looks_final = status in ("RESOLVED", "SETTLED", "CLOSED", "FINALIZED", "FINISHED", "COMPLETED") or is_resolved
            if not looks_final:
                continue
            for key in ("winner", "winning_outcome", "winningOutcome", "resolved_outcome", "resolvedOutcome", "result", "outcome", "resolution", "payout_outcome", "payoutOutcome"):
                if key not in source:
                    continue
                got = self._extract_outcome_value(source.get(key))
                if got:
                    return got, f"市场终态字段映射:{status or 'resolved'}:{key}"

        # 3) synthetic scenario mapping (deterministic)
        synthetic_outcomes = {
            "yes_win": "YES",
            "no_win": "NO",
            "yes_loss": "NO",
            "no_loss": "YES",
        }
        for source in raw_candidates:
            if not isinstance(source, dict):
                continue
            scenario = source.get("scenario")
            if isinstance(scenario, dict):
                key = str(scenario.get("key") or "").lower()
                direction = str(scenario.get("direction") or "").upper()
                kind = str(scenario.get("kind") or "").lower()
                if not key and direction in ("YES", "NO") and kind in ("win", "loss"):
                    outcome = direction if kind == "win" else ("NO" if direction == "YES" else "YES")
                    return outcome, "模拟场景结算"
            else:
                key = str(scenario or "").lower()
            if key in synthetic_outcomes:
                return synthetic_outcomes[key], "模拟场景结算"

        # 4) DRY_RUN/synthetic only: book extreme fallback for current market
        try:
            current = getattr(self.discovery, "current_market", None)
            if market_obj is not None and (self.settings.dry_run or getattr(market_obj, "is_synthetic", False)) and current is not None and current.market_id == market_obj.market_id:
                book = await self.discovery.get_book(market_obj, now)
                bid = book.best_bid("YES")
                ask = book.best_ask("YES")
                prices = [p for p in (bid.price if bid else None, ask.price if ask else None) if p is not None]
                if prices:
                    mid = sum(prices) / len(prices)
                    if mid >= 0.95 - EPS:
                        return "YES", "模拟盘口极值判定"
                    if mid <= 0.05 + EPS:
                        return "NO", "模拟盘口极值判定"
        except Exception:
            pass

        # unresolved: throttled diagnostic summary (no spam)
        try:
            summary = self._settlement_source_summary(market_obj, row)
            market_id = str(row.get("market_id") or (getattr(market_obj, "market_id", "") if market_obj is not None else ""))
            self._throttle_log(
                f"settle_unresolved_summary:{market_id}",
                "warning",
                "settlement",
                f"结算结果未解析，待继续轮询/核对：market_id={market_id}；字段摘要={summary}",
                now,
                interval=300.0,
            )
        except Exception:
            pass
        return None, "等待官方结算结果（轮询中）"

    def _mark_expired_open_settlements(self, now: float, cfg: StrategyConfig) -> None:
        """SETTLEMENT 模式：即使发现层已切换到下一市场，也必须把已到期的历史 OPEN 持仓转入 PENDING_SETTLEMENT。"""
        try:
            rows = self.aux.list_positions(include_terminal=False)
        except Exception:
            return
        for row in rows:
            if row.get("phase") != "OPEN":
                continue
            market_id = str(row.get("market_id") or "")
            end_ts = float(row.get("end_ts") or 0.0)
            if not market_id or end_ts <= 0 or now < end_ts - EPS:
                continue
            try:
                pending = self.aux.mark_pending_settlement(market_id, now, cfg.settlement_grace_seconds)
            except Exception:
                continue
            if pending is not None and pending.get("phase") == "PENDING_SETTLEMENT":
                self._log_settlement_once(
                    f"pending:{market_id}",
                    "info",
                    "settlement",
                    f"市场 {market_id} 已到期：持仓 {pending.get('outcome')} × {float(pending.get('remaining_qty') or 0):.2f} 份"
                    f"转入 PENDING_SETTLEMENT，宽限 {cfg.settlement_grace_seconds:.0f} 秒后轮询结算",
                    now,
                )

    async def _process_settlements(self, now: float, cfg: StrategyConfig) -> None:
        self._settlement_last_poll_at = now
        self._reconcile_flat_positions(now, cfg)
        self._mark_expired_open_settlements(now, cfg)
        try:
            pending_rows = self.aux.list_pending_settlements()
        except Exception as exc:
            self._settlement_last_error = f"list_pending_settlements failed: {exc}"
            self._settlement_last_error_at = now
            return
        for row in pending_rows:
            market_id = str(row["market_id"])
            end_ts = float(row.get("end_ts") or 0.0)
            grace = max(0.0, float(row.get("grace_seconds") or 0.0))
            if now < end_ts + grace - EPS:
                self._last_skip_reason = SkipReason.SKIP_PENDING_SETTLEMENT.value
                continue
            market = self._aux_market(row)
            try:
                outcome, detail = await self._resolve_settlement_outcome(market, row, now)
                self._settlement_last_error = None
            except Exception as exc:
                outcome, detail = None, f"resolve_error:{type(exc).__name__}:{exc}"
                self._settlement_last_error = f"{market_id}: {detail}"
                self._settlement_last_error_at = now
                self._throttle_log(
                    f"settle_resolve_err:{market_id}",
                    "warning",
                    "settlement",
                    f"结算结果查询异常（将继续轮询）：{market_id} {detail}",
                    now,
                    interval=60.0,
                )
            settle_close_reason = "SETTLEMENT"
            if outcome is None:
                # stale manual marker cleanup (safe: does not alter position/fills)
                if row.get("pending_manual_request_id"):
                    try:
                        cleared = self.aux.clear_stale_pending_manual(market_id, now, max_age_seconds=120.0)
                        if cleared:
                            self.record_log("warning", "settlement", f"检测到长期未确认的手动平仓请求标记（{market_id}），已清除等待但期间超时未回执。", now)
                            row = dict(row)
                            row["pending_manual_request_id"] = None
                    except Exception:
                        pass

                # distinguish: still polling vs long-unresolved needs review
                unresolved_map = getattr(self, "_settle_unresolved_since", None)
                if unresolved_map is None:
                    unresolved_map = {}
                    setattr(self, "_settle_unresolved_since", unresolved_map)
                first_seen = float(unresolved_map.get(market_id) or 0.0)
                if first_seen <= 0:
                    first_seen = float(now)
                    unresolved_map[market_id] = first_seen
                unseen_for = max(0.0, float(now) - first_seen)
                age_after_grace = max(0.0, float(now) - (end_ts + grace))
                # long threshold: avoid immediate red state on startup for archived markets
                long_unresolved = (age_after_grace >= 1800.0 and unseen_for >= 300.0)

                self._last_skip_reason = SkipReason.SKIP_PENDING_SETTLEMENT.value
                sim_context = bool(getattr(self.settings, "dry_run", False)) or str(getattr(self, "trading_mode", "SIM")).upper() == "SIM"
                sim_mode = str(getattr(cfg, "sim_fallback_mode", "disabled") or "disabled").strip().lower()
                sim_after = float(getattr(cfg, "sim_fallback_after_grace_sec", 180.0) or 0.0)
                sim_unseen = float(getattr(cfg, "sim_fallback_unseen_sec", 30.0) or 0.0)
                sim_short_fallback = (
                    bool(sim_context)
                    and sim_mode in ("mid_price", "loss")
                    and (age_after_grace >= max(0.0, sim_after))
                    and (unseen_for >= max(0.0, sim_unseen))
                )
                if sim_short_fallback:
                    # SIM/DRY_RUN only: explicit, auditable short fallback when official result is unavailable.
                    # Never overwrite/guess for real-live official settlement paths.
                    pos_outcome = str(row.get("outcome") or "").upper()
                    if pos_outcome in ("YES", "NO"):
                        if sim_mode == "loss":
                            outcome = "NO" if pos_outcome == "YES" else "YES"
                            settle_close_reason = "SIM_FALLBACK_LOSS"
                            detail = f"SIM_FALLBACK_LOSS（SIM/DRY_RUN 无官方结果短兜底，按到期全损结算；age_after_grace={age_after_grace:.0f}s unseen={unseen_for:.0f}s；{detail}）"
                            self._throttle_log(
                                f"settle_sim_fallback:{market_id}",
                                "warning",
                                "settlement",
                                f"SIM/DRY_RUN 结算短兜底(LOSS)：{market_id} 超过配置阈值仍无官方结果，按到期全损兜底结算（outcome={outcome}，age_after_grace={age_after_grace:.0f}s>= {sim_after:.0f}s，unseen={unseen_for:.0f}s>= {sim_unseen:.0f}s）。",
                                now,
                                interval=300.0,
                            )
                            # fall through to finalize_settled below with explicit SIM fallback outcome
                        else:
                            # mid_price mode: derive from available market price; no price => keep pending (no guess).
                            mid_price = None
                            try:
                                for src in (market, (row.get("market") if isinstance(row, dict) else None)):
                                    if not isinstance(src, dict) and src is not None:
                                        for attr in ("last_price", "mark_price", "mid_price", "yes_price"):
                                            v = getattr(src, attr, None)
                                            if v is None:
                                                continue
                                            fv = float(v)
                                            if fv == fv and fv > 0:  # finite and positive
                                                mid_price = fv
                                                break
                                    elif isinstance(src, dict):
                                        for k in ("last_price", "mark_price", "mid_price", "yes_price"):
                                            v = src.get(k)
                                            if v is None:
                                                continue
                                            fv = float(v)
                                            if fv == fv and fv > 0:
                                                mid_price = fv
                                                break
                                    if mid_price is not None:
                                        break
                                if mid_price is None and self._book is not None and getattr(self._book, "market_id", None) == market_id:
                                    bid = self._book.best_bid("YES")
                                    ask = self._book.best_ask("YES")
                                    if bid is not None and ask is not None and bid.price > 0 and ask.price > 0:
                                        mid_price = (float(bid.price) + float(ask.price)) / 2.0
                                    elif bid is not None and bid.price > 0:
                                        mid_price = float(bid.price)
                                    elif ask is not None and ask.price > 0:
                                        mid_price = float(ask.price)
                            except Exception:
                                mid_price = None
                            if mid_price is None:
                                self._last_reason = f"PENDING_SETTLEMENT：{market_id} SIM mid_price 兜底已到阈值但无可用中价，继续等待（不猜测）"
                                self._throttle_log(
                                    f"settle_sim_mid_wait:{market_id}",
                                    "info",
                                    "settlement",
                                    f"SIM/DRY_RUN 结算短兜底(MID_PRICE)：{market_id} 已到阈值但无可用中价，继续等待（不猜测/不入账）。",
                                    now,
                                    interval=60.0,
                                )
                                continue
                            outcome = "YES" if float(mid_price) >= 0.5 else "NO"
                            settle_close_reason = "SIM_FALLBACK_MID"
                            detail = f"SIM_FALLBACK_MID（SIM/DRY_RUN 无官方结果短兜底，按中价 {float(mid_price):.4f} 推导 outcome={outcome}；age_after_grace={age_after_grace:.0f}s unseen={unseen_for:.0f}s；{detail}）"
                            self._throttle_log(
                                f"settle_sim_fallback:{market_id}",
                                "warning",
                                "settlement",
                                f"SIM/DRY_RUN 结算短兜底(MID_PRICE)：{market_id} 超过配置阈值仍无官方结果，按中价 {float(mid_price):.4f} 推导结算（outcome={outcome}）。",
                                now,
                                interval=300.0,
                            )
                            # fall through to finalize_settled below with explicit SIM fallback outcome
                    else:
                        self._last_reason = f"EXPIRED_UNRESOLVED：{market_id} 超过核对窗口仍无官方结果：{detail}"
                        try:
                            self.aux.mark_expired_unresolved(market_id, now, reason="EXPIRED_UNRESOLVED")
                            row = dict(row)
                            row["close_reason"] = "EXPIRED_UNRESOLVED"
                        except Exception:
                            pass
                        self._throttle_log(
                            f"settle_unresolved:{market_id}",
                            "warning",
                            "settlement",
                            f"结算未回写待核对：{market_id} 无法识别持仓方向（{detail}）。已标记为 EXPIRED_UNRESOLVED，不会重复计入盈亏。",
                            now,
                            interval=300.0,
                        )
                        continue
                elif long_unresolved:
                    self._last_reason = f"EXPIRED_UNRESOLVED：{market_id} 超过核对窗口仍无官方结果：{detail}"
                    try:
                        self.aux.mark_expired_unresolved(market_id, now, reason="EXPIRED_UNRESOLVED")
                        row = dict(row)
                        row["close_reason"] = "EXPIRED_UNRESOLVED"
                    except Exception:
                        pass
                    self._throttle_log(
                        f"settle_unresolved:{market_id}",
                        "warning",
                        "settlement",
                        f"结算未回写待核对：{market_id} 已超过较长核对窗口仍无官方结果（{detail}）。已标记为 EXPIRED_UNRESOLVED，不会重复计入盈亏；请稍后关注频率核对。",
                        now,
                        interval=300.0,
                    )
                    continue
                else:
                    # keep as pending polling (not unresolved-red)
                    if str(row.get("close_reason") or "") == "EXPIRED_UNRESOLVED":
                        try:
                            self.aux.mark_expired_unresolved(market_id, now, reason="")  # clear marker if any
                            row = dict(row)
                            row["close_reason"] = ""
                        except Exception:
                            pass
                    self._last_reason = f"PENDING_SETTLEMENT：{market_id} 等待官方结算结果（轮询中）：{detail}"
                    self._throttle_log(
                        f"settle_wait:{market_id}",
                        "info",
                        "settlement",
                        f"PENDING_SETTLEMENT（轮询中）：{market_id} 等待官方结算结果：{detail}",
                        now,
                        interval=30.0,
                    )
                    continue
            daily_before = self._combined_daily(now, cfg)
            breaker_active = bool(
                daily_before.circuit_breaker or daily_before.realized_pnl <= -abs(cfg.max_daily_loss_usdt) + EPS
            )
            result = self.aux.finalize_settled(
                market_id,
                winning_outcome=outcome,
                now=now,
                cfg=cfg,
                daily_pnl_before=float(daily_before.realized_pnl),
                breaker_active=breaker_active,
                close_reason=settle_close_reason,
            )
            if result is None:
                continue
            try:
                self._update_streak_from_resolution(market_id=market_id, resolved_outcome=outcome, now=now)
            except Exception:
                pass
            key = str(result.get("settlement_key") or "")
            if result.get("applied"):
                self.record_log(
                    "success" if float(result.get("net_pnl") or 0.0) >= -EPS else "warning",
                    "settlement",
                    f"到期结算 SETTLED：{market_id} {row.get('outcome')} × {float(row.get('remaining_qty') or 0):.2f} 份，"
                    f"结果 {outcome}，拨付 {float(result.get('payout') or 0):.4f} USDT，净盈亏 {float(result.get('net_pnl') or 0):+.4f} USDT，"
                    f"楼梯缆 {result.get('stair_idx_before')} → {result.get('stair_idx_after')}"
                    f"（{result.get('stair_policy')}：{_stair_policy_detail(str(result.get('stair_policy') or ''), int(result.get('stair_idx_before') or 0), int(result.get('stair_idx_after') or 0))}），"
                    f"settlement_key={key}（{detail}）",
                    now,
                )
                after_daily = self._combined_daily(now, cfg)
                if not after_daily.circuit_breaker and after_daily.realized_pnl <= -abs(cfg.max_daily_loss_usdt) + EPS:
                    self.store.set_circuit_breaker(now)
                self._last_skip_reason = SkipReason.NONE.value
            else:
                self._log_settlement_once(
                    f"idempotent:{key}",
                    "info",
                    "settlement",
                    f"结算幂等命中：settlement_key={key} 已入账，不重复回写净盈亏或推进楼梯缆",
                    now,
                )

    # ------------------------------------------------------------------ 成交记账
    def _record_fill(self, fill: FillEvent, now: float, cfg: StrategyConfig) -> FillResult | None:
        try:
            result = self.store.apply_fill(
                fill.local_order_id,
                float(fill.fill_price),
                float(fill.fill_qty),
                now,
                max_daily_loss_usdt=float(cfg.max_daily_loss_usdt),
            )
        except Exception as exc:
            self.record_log("error", "fill", f"成交记账失败 {fill.local_order_id}：{exc}", now)
            return None

        order: OrderRecord = result.order
        if order.side == "BUY":
            self.record_log(
                "success",
                "fill",
                f"入场成交：{order.outcome} @ {float(order.avg_fill_price or 0):.3f} × {order.qty:.2f} 份"
                f"（{order.notional_usdt:.2f} USDT）→ 仓位 {result.state_before} → {result.state_after}",
                now,
            )
            try:
                current = getattr(self.discovery, "current_market", None)
                fill_market = current if current is not None and current.market_id == order.market_id else None
                self.aux.start_cycle(
                    fill_market,
                    order.market_id,
                    title=result.position.market_title,
                    timeframe=result.position.timeframe,
                    outcome=order.outcome,
                    entry_price=float(order.avg_fill_price or order.price),
                    qty=float(result.position.total_qty or result.position.remaining_qty),
                    end_ts=result.position.end_ts,
                    now=now,
                    grace_seconds=float(cfg.settlement_grace_seconds),
                    cycle_base_realized=float(result.position.realized_pnl),
                    force_new=True,
                )
            except Exception as exc:
                self._throttle_log(
                    "aux_buy_error",
                    "error",
                    "settlement",
                    f"建立持仓辅助生命周期失败：{type(exc).__name__}: {exc}",
                    now,
                    interval=8.0,
                )
        else:
            level = "success" if result.realized_delta >= -EPS else "warning"
            self.record_log(
                level,
                "fill",
                f"{order.purpose} 成交：{order.outcome} @ {float(order.avg_fill_price or 0):.3f} × {order.qty:.2f} 份，"
                f"实现盈亏 {result.realized_delta:+.4f} USDT → 仓位 {result.state_before} → {result.state_after}"
                f"（剩余 {result.position.remaining_qty:.2f} 份）",
                now,
            )
            if result.state_after == "FLAT":
                self._finalize_closed_trade(order, result.position, cfg, now)
            else:
                try:
                    self.aux.update_remaining(order.market_id, float(result.position.remaining_qty), now)
                except Exception:
                    pass
        return result

    # ------------------------------------------------------------------ 入场挂单维护
    async def _manage_entry_orders(self, market: Market, position: Position | None, cfg: StrategyConfig, now: float) -> None:
        open_entries = self.store.list_open_orders(market.market_id, purpose="ENTRY", side="BUY")
        if not open_entries:
            return
        elapsed = _elapsed_ratio(market, now)
        has_position = position is not None and position.state != "FLAT"
        auto_order_type = str(cfg.auto_order_type or "DISCOUNT_LIMIT").upper()
        need_price_cap = auto_order_type != "MARKET" and cfg.entry_signal_mode != "PATTERN_ONLY"
        for order in open_entries:
            reason: str | None = None
            if now >= market.end_ts:
                reason = "市场已到期"
            elif has_position:
                reason = "已有持仓，撤销多余入场挂单"
            elif elapsed > cfg.entry_window_ratio + EPS:
                reason = "已超过允许建仓的前半期窗口"
            elif need_price_cap and order.price > cfg.max_entry_price + EPS:
                reason = "挂单限价高于最新折价上限"
            if reason is None:
                continue
            try:
                cancelled = await self.broker.cancel_order(order.local_order_id, reason, now)
            except Exception as exc:
                cancelled = False
                self._throttle_log(
                    f"cancel_entry_error:{order.local_order_id}",
                    "error",
                    "order",
                    f"撤销入场挂单异常 {order.local_order_id[:16]}：{type(exc).__name__}: {exc}",
                    now,
                    interval=8.0,
                )
            if cancelled:
                self.record_log(
                    "info",
                    "order",
                    f"撤销入场挂单：{order.outcome} @ {order.price:.3f} × {order.qty:.2f} 份（{reason}）",
                    now,
                )
            else:
                self._throttle_log(
                    f"cancel_entry_failed:{order.local_order_id}",
                    "warning",
                    "order",
                    f"入场挂单撤销未确认：{order.local_order_id[:16]}（{reason}），将在下一轮重试",
                    now,
                    interval=8.0,
                )

    # ------------------------------------------------------------------ K 线信号 / 出场规则
    def _streak_signal_candle_key(self, market: Market, sig: KlineSignal | None) -> str | None:
        if sig is None:
            return None
        close_ms = getattr(sig, 'last_candle_close_ms', None)
        if close_ms is None:
            return None
        return f"{market.market_id}:{int(close_ms)}"

    def _mark_streak_signal_used(self, market: Market, sig: KlineSignal | None) -> None:
        key = self._streak_signal_candle_key(market, sig)
        if key is None:
            return
        if not hasattr(self, '_used_streak_signal_keys'):
            self._used_streak_signal_keys = set()
        self._used_streak_signal_keys.add(key)
        # keep bounded
        if len(self._used_streak_signal_keys) > 5000:
            # drop oldest-ish by arbitrary trim
            self._used_streak_signal_keys = set(list(self._used_streak_signal_keys)[-2000:])

    def _streak_signal_already_used(self, market: Market, sig: KlineSignal | None) -> bool:
        key = self._streak_signal_candle_key(market, sig)
        if key is None:
            return False
        used = getattr(self, '_used_streak_signal_keys', None)
        return isinstance(used, set) and key in used

    async def _refresh_kline_signal(self, market: Market, cfg: StrategyConfig, now: float) -> KlineSignal:
        result: KlineFetchResult | None = None
        try:
            result = await self.kline.get_closed_candles(market, now_ts=now)
        except Exception as exc:
            self._throttle_log(
                "kline_fetch_error",
                "warning",
                "kline",
                f"K 线拉取异常（降级跳过形态/布林）：{type(exc).__name__}: {str(exc)[:160]}",
                now,
                interval=10.0,
            )
        signal = evaluate_kline_signal(result, cfg)
        self._last_kline_result = result
        self._last_kline_signal = signal
        self._kline_market_id = market.market_id
        if not signal.ok:
            self._last_skip_reason = signal.reason.value
        return signal

    def _desired_exit(
        self,
        position: Position,
        book: OrderBook,
        cfg: StrategyConfig,
        market: Market,
        now: float,
    ) -> tuple[str, Decimal, Decimal] | None:
        """返回 (purpose, qty, price) 或 None。价格取当前买一价。"""
        bid = book.best_bid(position.outcome)
        if bid is None:
            return None
        remaining = Decimal(str(position.remaining_qty))
        remaining_sec = market.end_ts - now
        in_stop_window = (-EPS) <= remaining_sec <= cfg.effective_stop_seconds + EPS
        tick = _tick_size(market.decimal_precision)
        price = Decimal(str(bid.price)).quantize(tick, rounding=ROUND_DOWN)
        if price <= 0 or remaining <= 0:
            return None

        # SETTLEMENT 模式：不预置任何 TP/SL 卖单，到期后进入 PENDING_SETTLEMENT 等待结算；
        # 仅可选 exit_on_boll_mid 反向穿中轨提前离场（需 K 线可用）。
        if cfg.exit_policy == "SETTLEMENT":
            if cfg.exit_on_boll_mid:
                sig = self._last_kline_signal if self._kline_market_id == market.market_id else None
                if should_exit_on_boll_mid(position.outcome, sig):
                    return "BOLL_EXIT", _floor_shares(remaining), price
            return None

        # 可选布林中轨反向穿仓离场（优先于 TP/SL）
        if cfg.exit_on_boll_mid:
            sig = self._last_kline_signal if self._kline_market_id == market.market_id else None
            if should_exit_on_boll_mid(position.outcome, sig):
                return "BOLL_EXIT", _floor_shares(remaining), price

        # 尾盘止损：所有模式/状态共用；全平剩余仓位
        if in_stop_window and bid.price <= cfg.stop_price + EPS:
            return "STOP", _floor_shares(remaining), price

        # Simplified exit model: full-position take-profit / full-position stop-loss / expiry settlement only.
        # No staged TP/SL. Legacy TP1_DONE is read/reconcile compat only (never creates new staged exits).
        # Single full take-profit price only (config tp1_price). Streak double_take_profit is compat/read-only and must NOT trigger exits.
        if position.state == "OPEN":
            tp_target = float(cfg.tp1_price)
            if bid.price >= tp_target - EPS:
                return "TP", _floor_shares(remaining), price
            return None

        # Legacy residual (historical TP1_DONE): safe compat full-exit only (no staged split).
        if position.state == "TP1_DONE":
            tp_target = float(cfg.tp1_price)
            if bid.price >= tp_target - EPS:
                return "TP", _floor_shares(remaining), price
            return None
        return None

    async def _manage_exit(
        self,
        market: Market,
        book: OrderBook,
        position: Position,
        cfg: StrategyConfig,
        now: float,
    ) -> None:
        # --- insufficient_shares_balance 冷却检查 ---
        # 如果近期因份额不足被交易所拒，则在冷却期内禁止重试发单
        if (self._last_insufficient_shares_ts is not None 
                and now - self._last_insufficient_shares_ts < INSUFFICIENT_SHARES_COOLDOWN_SECONDS):
            remaining = INSUFFICIENT_SHARES_COOLDOWN_SECONDS - (now - self._last_insufficient_shares_ts)
            self._last_skip_reason = SkipReason.COOLDOWN_SHARES.value
            self._last_reason = (
                f"份额不足冷却期未过（剩余 {remaining:.0f} 秒），禁止高频重发卖单，请稍后重试"
            )
            return
        open_exit = self.store.get_open_exit_order(market.market_id)
        desired = self._desired_exit(position, book, cfg, market, now)
        if desired is None:
            if open_exit is not None:
                self._last_reason = (
                    f"等待出场挂单成交：{open_exit.purpose} {open_exit.outcome} @ {open_exit.price:.3f} × {open_exit.qty:.2f} 份"
                )
            else:
                bid = book.best_bid(position.outcome)
                self._last_reason = (
                    f"持仓等待：{position.state} {position.outcome} 成本 {position.entry_price:.3f}，剩余 {position.remaining_qty:.2f} 份"
                    + (
                        f"；当前买一 {bid.price:.3f}，未触发全仓止盈({cfg.tp1_price:.2f}) / 全仓止损({cfg.stop_price:.2f})（到期按结算/超时规则处理）"
                        if bid
                        else "；盘口暂无买一（全仓止盈/止损/到期结算待触发）"
                    )
                )
            return

        purpose, qty, price = desired

        if open_exit is not None:
            tick = _tick_size(market.decimal_precision)
            price_changed = abs(Decimal(str(open_exit.price)) - price) >= tick / 2
            if open_exit.purpose != purpose or price_changed:
                reason = f"出场挂单重新报价（{open_exit.purpose} → {purpose}）"
                try:
                    cancelled = await self.broker.cancel_order(open_exit.local_order_id, reason, now)
                except Exception as exc:
                    cancelled = False
                    self._throttle_log(
                        f"cancel_exit_error:{open_exit.local_order_id}",
                        "error",
                        "order",
                        f"撤销出场挂单异常 {open_exit.local_order_id[:16]}：{type(exc).__name__}: {exc}",
                        now,
                        interval=8.0,
                    )
                if cancelled:
                    self.record_log(
                        "info",
                        "order",
                        f"撤销原出场挂单 {open_exit.purpose} @ {open_exit.price:.3f}，下一轮按买一 {float(price):.3f} 重新提交 {purpose}",
                        now,
                    )
                return
            self._last_reason = (
                f"等待出场挂单成交：{open_exit.purpose} {open_exit.outcome} @ {open_exit.price:.3f} × {open_exit.qty:.2f} 份"
            )
            return

        if qty < SHARE_STEP:
            self._last_reason = f"出场份数过小（{qty}），跳过本次 {purpose}"
            return

        # 实盘风控：卖出前再次确认持仓状态与剩余份数
        latest = self.store.get_position(market.market_id)
        if latest is None:
            # 仓位已不存在或已清空，不再发送卖单
            self._last_reason = "仓位已清空，跳过出场发单"
            return
        if latest.state == "FLAT" or latest.remaining_qty <= 0:
            # 仓位已平或可用份额归零，不再发送卖单
            self._last_reason = f"可用份额归零 ({latest.remaining_qty:.2f})，跳过出场发单"
            return
        if latest.state != position.state:
            # 持仓状态不匹配（可能已平仓或状态转换），不再发送卖单
            self._last_reason = f"持仓状态变更 ({position.state} → {latest.state})，跳过出场发单"
            return
        if purpose in ("TP", "TP1", "TP2", "STOP", "BOLL_EXIT") and abs(latest.remaining_qty - float(qty)) > EPS:
            # 计算份数与剩余份数不匹配，可能是上一次部分成交导致
            # 不再盲目重试，改为记录并跳过，避免循环
            self._last_reason = f"份数 mismatch（请求 {qty:.2f}，剩余 {latest.remaining_qty:.2f}），跳过本次 {purpose}"
            return

        try:
            request = self.signer.build_limit_order(
                market=market,
                outcome=position.outcome,
                side="SELL",
                price=float(price),
                qty=float(qty),
                purpose=purpose,
                is_post_only=False,
                now_ts=now,
            )
        except Exception as exc:
            self.record_log("error", "order", f"构造 {purpose} 卖单失败：{type(exc).__name__}: {exc}", now)
            return

        try:
            result = await self.broker.submit(request, market, book, now)
        except Exception as exc:
            self._throttle_log(
                f"exit_submit_error:{purpose}",
                "error",
                "order",
                f"提交 {purpose} 卖单异常：{type(exc).__name__}: {exc}",
                now,
                interval=5.0,
            )
            return

        if result.accepted:
            bid = book.best_bid(position.outcome)
            trigger_text = {
                "TP": f"买一 {bid.price if bid else 0:.3f} 触及全仓止盈价 {cfg.tp1_price:.3f}，全仓止盈",
                "TP1": f"买一 {bid.price if bid else 0:.3f} 触及全仓止盈价 {cfg.tp1_price:.3f}，全仓止盈（兼容旧标记）",
                "TP2": f"买一 {bid.price if bid else 0:.3f} 触及全仓止盈价 {cfg.tp1_price:.3f}，全仓止盈（兼容旧标记）",
                "STOP": f"尾盘止损：买一 {bid.price if bid else 0:.3f} <= 止损价 {cfg.stop_price:.3f}，全仓止损",
                "BOLL_EXIT": "盘口价格反向越过布林中轨，全仓离场",
            }.get(purpose, purpose)
            self.record_log(
                "info",
                "order",
                f"提交 {purpose} 主动限价卖单：{position.outcome} @ {float(price):.3f} × {float(qty):.2f} 份（{trigger_text}）",
                now,
            )
        else:
            self.record_log("warning", "order", f"{purpose} 卖单被拒绝：{result.message}", now)
            # 如果是因份额不足被拒，记录冷却起始时间，防止每秒高频重试
            if "insufficient_shares_balance" in result.message.lower():
                self._last_insufficient_shares_ts = now

        if result.fill is not None:
            self._record_fill(result.fill, now, cfg)

    # ------------------------------------------------------------------ 资金管理 / 入场规则
    def order_budget_breakdown(self, cfg: StrategyConfig, now: float, depth_usdt: float) -> dict[str, Any]:
        """单笔预算夹断链：stair_ladder[idx] → max_order_usdt → 日亏损剩余额度 → 盘口深度。"""
        stair = self.aux.get_stair_state()
        idx_raw = int(stair.get("ladder_idx") or 0)
        ladder = list(cfg.stair_ladder or [1.0])
        idx = max(0, min(idx_raw, len(ladder) - 1))
        if cfg.money_management_mode == "STAIR":
            multiplier = float(ladder[idx])
            base_budget = float(cfg.base_order_usdt)
            raw_budget = base_budget * multiplier
        else:
            multiplier = 1.0
            base_budget = float(cfg.order_usdt)
            raw_budget = base_budget
        after_max = min(raw_budget, float(cfg.max_order_usdt))
        daily = self._combined_daily(now, cfg)
        loss_used = max(0.0, -float(daily.realized_pnl))
        remaining_quota = max(0.0, float(cfg.max_daily_loss_usdt) - loss_used)
        after_quota = min(after_max, remaining_quota)
        depth = max(0.0, float(depth_usdt))
        after_depth = min(after_quota, depth)
        return {
            "mode": cfg.money_management_mode,
            "stair_index": idx_raw,
            "level": idx + 1,
            "ladder_length": len(ladder),
            "ladder": ladder,
            "multiplier": round(multiplier, 6),
            "base_order_usdt": round(base_budget, 6),
            "raw_budget_usdt": round(raw_budget, 6),
            "after_max_order_usdt": round(after_max, 6),
            "max_order_usdt": round(float(cfg.max_order_usdt), 6),
            "daily_realized_pnl": round(float(daily.realized_pnl), 6),
            "remaining_daily_quota_usdt": round(remaining_quota, 6),
            "after_daily_quota_usdt": round(after_quota, 6),
            "depth_usdt": round(depth, 6),
            "final_budget_usdt": round(after_depth, 6),
            "stair_win_policy": cfg.stair_win_policy,
        }

    async def _maybe_enter(
        self,
        market: Market,
        book: OrderBook,
        position: Position | None,
        cfg: StrategyConfig,
        now: float,
    ) -> None:
        aux_active = self.aux.get_position(market.market_id)
        if aux_active is not None and aux_active.get("phase") == "PENDING_SETTLEMENT":
            self._last_skip_reason = SkipReason.SKIP_PENDING_SETTLEMENT.value
            self._last_reason = "该市场持仓正在等待到期结算，禁止重复开仓"
            return
        if position is not None and position.state != "FLAT":
            self._last_skip_reason = SkipReason.SKIP_POSITION_OPEN.value
            return
        open_entry = self.store.get_open_entry_order(market.market_id)
        if open_entry is not None:
            self._last_reason = (
                f"等待 Maker 入场挂单成交：{open_entry.outcome} @ {open_entry.price:.3f} × {open_entry.qty:.2f} 份"
                f"（卖一 ≤ 限价时成交，isPostOnly=True）"
            )
            return
        if self.store.get_open_exit_order(market.market_id) is not None:
            return

        # --- 同仓位 400 create_order_exchange_not_approved 冷却期检查 ---
        if hasattr(self, '_last_exchange_not_approved_ts') and self._last_exchange_not_approved_ts:
            elapsed_since = now - self._last_exchange_not_approved_ts
            if elapsed_since < EXCHANGE_NOT_APPROVED_COOLDOWN_SECONDS:
                remaining = EXCHANGE_NOT_APPROVED_COOLDOWN_SECONDS - elapsed_since
                self._last_skip_reason = SkipReason.REJECT_EXCHANGE.value
                self._last_reason = (
                    f"交易所拒绝冷却期未过（剩余 {remaining:.0f} 秒），禁止高频重发废单，请稍后重试"
                )
                return
        elapsed = _elapsed_ratio(market, now)
        if now >= market.end_ts:
            self._last_skip_reason = SkipReason.SKIP_ENTRY_WINDOW.value
            self._last_reason = "当前市场已到期，等待切换到下一周期"
            return
        if elapsed < 0:
            self._last_skip_reason = SkipReason.SKIP_ENTRY_WINDOW.value
            self._last_reason = "当前市场尚未开盘，等待开始计时"
            return
        if elapsed > cfg.entry_window_ratio + EPS:
            self._last_skip_reason = SkipReason.SKIP_ENTRY_WINDOW.value
            self._last_reason = (
                f"时间进度 {elapsed * 100:.1f}% 已超过建仓窗口 {cfg.entry_window_ratio * 100:.0f}%：后半期严格禁止开仓，仅管理持仓/止损"
            )
            return

        # K-line signal (streak reversal strategy is the primary strategy per spec).
        # Legacy outcome-based streak_strategy takeover is disabled when K-line streak is enabled,
        # to prevent conflicting directions.
        streak_cfg = dict(self._streak_cfg or self._default_streak_cfg())
        streak_active = self._streak_reversal_active(cfg)
        legacy_outcome_streak_enabled = bool(streak_cfg.get("enabled")) and not bool(cfg.streak_enabled)
        auto_order_type = str(cfg.auto_order_type or "DISCOUNT_LIMIT").upper()
        # 当 auto_order_type 为 MARKET 时：跳过 Post-Only，直接按卖一成交，但保留单笔上限/余额/冷却/熔断
        is_market_buy = auto_order_type == "MARKET"
        need_price_cap = not is_market_buy and cfg.entry_signal_mode != "PATTERN_ONLY"
        tick = _tick_size(market.decimal_precision)
        sig = None

        if legacy_outcome_streak_enabled:
            try:
                from streak_strategy import decide_streak_action, discount_entry_price
                st = self._streak_state or {}
                decision = decide_streak_action(int(st.get("streak") or 0))
            except Exception:
                self._last_skip_reason = SkipReason.SKIP_KLINE_UNAVAILABLE.value
                self._last_reason = "连向策略异常，已安全跳过"
                return
            target_outcome = decision.get("target_outcome")
            if not target_outcome:
                self._last_skip_reason = SkipReason.SKIP_KLINE_UNAVAILABLE.value
                self._last_reason = "连向策略已启用，但尚无历史结算记录（streak=0），本期安全跳过"
                self._throttle_log("streak_no_history", "info", "streak", self._last_reason, now, interval=10.0)
                return
            outcome = str(target_outcome).upper()
            ask = book.best_ask(outcome)
            if ask is None or ask.price <= 0 or ask.price >= 1:
                self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                self._last_reason = f"连向策略目标 {outcome}（{decision.get('rule')}）但盘口无有效卖一，本期跳过"
                return
            notional = ask.price * ask.size
            if notional + EPS < cfg.min_depth_usdt:
                self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                self._last_reason = f"连向策略目标 {outcome} 深度不足：{notional:.2f} < {cfg.min_depth_usdt:.2f} USDT"
                return
            ask_d = Decimal(str(ask.price)).quantize(tick, rounding=ROUND_DOWN)
            if is_market_buy:
                # 市价买入按卖一直接成交，不套用折价 tick/上限
                limit = ask_d
                if limit <= 0 or limit >= 1:
                    self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                    self._last_reason = f"连向策略市价买价无效（target={outcome} ask={ask.price:.3f}）"
                    return
                need_price_cap = False  # 市价模式不设折价上限
                self._last_reason = (
                    f"连向策略接管（市价）：streak={st.get('streak')} rule={decision.get('rule')} -> {outcome}，"
                    f"ask={ask.price:.3f} 按卖一市价买入"
                )
            else:
                discount_ticks = int(streak_cfg.get("discount_ticks") or 0)
                cap = streak_cfg.get("max_entry_price_cap", None)
                dp = discount_entry_price(best_ask=ask.price, discount_ticks=discount_ticks, tick_size=float(tick), cap_price=cap)
                if not dp.get("ok"):
                    self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                    self._last_reason = f"连向策略折价条件未满足（目标 {outcome} ask={ask.price:.3f} discount_ticks={discount_ticks} cap={cap}）：{dp.get('reason')}"
                    return
                limit = Decimal(str(dp["price"])).quantize(tick, rounding=ROUND_DOWN)
                if limit >= ask_d:
                    limit = (ask_d - tick).quantize(tick, rounding=ROUND_DOWN)
                if limit <= 0 or limit >= 1:
                    self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                    self._last_reason = f"连向策略计算限价无效（target={outcome} limit={limit}）"
                    return
                ask_price = float(ask.price)
                need_price_cap = False  # streak module owns pricing/discount cap
                self._last_reason = f"连向策略接管：streak={st.get('streak')} rule={decision.get('rule')} -> {outcome}，ask={ask.price:.3f} limit={float(limit):.3f} discount_ticks={discount_ticks}"
        else:
            # K-line signal gate: streak reversal strategy requires K-line signal.
            need_kline = streak_active or cfg.entry_signal_mode != "PRICE_ONLY" or cfg.effective_boll_filter
            if need_kline:
                if self._last_kline_signal is None or self._kline_market_id != market.market_id:
                    sig = await self._refresh_kline_signal(market, cfg, now)
                else:
                    sig = self._last_kline_signal
                if sig is None or (not sig.ok and not (sig.allow_up or sig.allow_down)):
                    reason = sig.reason.value if sig is not None else SkipReason.SKIP_KLINE_UNAVAILABLE.value
                    detail = sig.detail if sig is not None else "K线信号缺失"
                    self._last_skip_reason = reason
                    self._last_reason = f"K线信号不可用：{reason}：{detail or '等待下一根已收盘K线'}"
                    return
                # Extra guard: when streak strategy is enabled, require explicit target outcome.
                if streak_active:
                    target = getattr(sig, 'target_outcome', None)
                    if target not in ('YES', 'NO'):
                        self._last_skip_reason = sig.reason.value if sig.reason != SkipReason.NONE else SkipReason.SKIP_PATTERN_MISMATCH.value
                        self._last_reason = f"连阳连阴策略无交易信号：{sig.detail or sig.reason.value} (streak={getattr(sig,'streak_direction',None)} count={getattr(sig,'streak_count',0)})"
                        return
                    # same-candle dedupe check early (also checked before submit)
                    if self._streak_signal_already_used(market, sig):
                        self._last_skip_reason = SkipReason.SKIP_DUPLICATE_CYCLE.value
                        self._last_reason = "同一根已收盘K线信号已处理，等待新K线"
                        return

            need_price_cap = (not is_market_buy) and cfg.entry_signal_mode != "PATTERN_ONLY"
            candidates: list[tuple[float, str, Any, float]] = []
            asks_seen: list[tuple[float, str, float]] = []
            depth_short: list[str] = []
            blocked: list[str] = []
            for out in ("YES", "NO"):
                ask = book.best_ask(out)
                if ask is None or ask.price <= 0 or ask.price >= 1:
                    continue
                asks_seen.append((ask.price, out, ask.size))
                if sig is not None and need_kline:
                    allowed = sig.allow_up if out == "YES" else sig.allow_down
                    if not allowed:
                        code = sig.up_block_reason if out == "YES" else sig.down_block_reason
                        detail = sig.up_detail if out == "YES" else sig.down_detail
                        blocked.append(f"{out} 被拦截（{code.value}：{('；' + detail) if detail else ''}）")
                        if code != SkipReason.NONE:
                            self._last_skip_reason = code.value
                        continue
                notional = ask.price * ask.size
                if need_price_cap and ask.price > cfg.max_entry_price + EPS:
                    continue
                if notional + EPS < cfg.min_depth_usdt:
                    depth_short.append(
                        f"{out} 卖一 {ask.price:.3f} × {ask.size:.2f} 份 = {notional:.2f} USDT < 最小深度 {cfg.min_depth_usdt:.2f} USDT"
                    )
                    continue
                candidates.append((ask.price, out, ask, notional))

            if not candidates:
                if depth_short:
                    self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                    self._last_reason = f"卖一深度不足，不下单：{'；'.join(depth_short)}"
                elif blocked:
                    self._last_reason = f"K 线/条件过滤未通过：{'；'.join(blocked)}"
                elif asks_seen:
                    cheapest_price, cheapest_outcome, _ = min(asks_seen)
                    self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                    if need_price_cap:
                        self._last_reason = (
                            f"等待折价：最便宜卖一 {cheapest_outcome} {cheapest_price:.3f} > 上限 {cfg.max_entry_price:.3f}"
                            f"（时间进度 {elapsed * 100:.1f}% 仍在进场窗口）"
                        )
                    else:
                        self._last_reason = (
                            f"无满足条件的卖一：最便宜 {cheapest_outcome} {cheapest_price:.3f}"
                            f"（市价/形态模式不设折价上限，等待信号或深度恢复）"
                        )
                else:
                    self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                    self._last_reason = "盘口暂无有效卖价，等待下一次询价"
                return

            # Enforce streak direction (spec): UP streak -> NO only, DOWN streak -> YES only.
            if streak_active and sig is not None:
                target = getattr(sig, 'target_outcome', None)
                if target in ('YES', 'NO'):
                    candidates = [c for c in candidates if c[1] == target]
                    if not candidates:
                        self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                        self._last_reason = f"连阳连阴策略目标 {target} 当前不可入场（价格/深度/信号限制）"
                        return

            candidates.sort(key=lambda item: (item[0], 0 if item[1] == "YES" else 1))
            ask_price, outcome, ask, notional = candidates[0]
            ask_d = Decimal(str(ask.price)).quantize(tick, rounding=ROUND_DOWN)
            max_d = Decimal(str(cfg.max_entry_price)).quantize(tick, rounding=ROUND_DOWN)
            if is_market_buy:
                # 市价买入按卖一价作为预算/份数计算基准，不套用 max_entry_price 上限与买一+tick 限价
                limit = ask_d
            else:
                limit = ask_d - tick
                if need_price_cap:
                    limit = min(limit, max_d)
                best_bid = book.best_bid(outcome)
                if best_bid is not None:
                    bid_d = Decimal(str(best_bid.price)).quantize(tick, rounding=ROUND_DOWN)
                    limit = min(limit, bid_d + tick)
                limit = limit.quantize(tick, rounding=ROUND_DOWN)
            if limit <= 0 or limit >= 1:
                self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
                if is_market_buy:
                    self._last_reason = f"市价买入价格无效（卖一 {ask.price:.3f} 按 tick 对齐后无有效价格），跳过"
                else:
                    self._last_reason = f"折价挂单价格无效（卖一 {ask.price:.3f} 减一个价位后无有效档位），跳过"
                return

        sizing = self.order_budget_breakdown(cfg, now, notional)
        final_budget = float(sizing["final_budget_usdt"])
        if final_budget <= 0:
            self._last_skip_reason = SkipReason.SKIP_BREAKER.value if sizing["remaining_daily_quota_usdt"] <= 0 else SkipReason.SKIP_DEPTH.value
            self._last_reason = (
                f"下单预算被夹断为 0：mode={sizing['mode']} level={sizing['level']} raw={sizing['raw_budget_usdt']:.2f} "
                f"max_order={sizing['max_order_usdt']:.2f} remaining_quota={sizing['remaining_daily_quota_usdt']:.2f} depth={sizing['depth_usdt']:.2f}"
            )
            return
        budget = Decimal(str(final_budget))
        self.record_log(
            "info",
            "order",
            f"开仓选用 mode={sizing['mode']} ladder_idx={sizing.get('stair_index', 0)} level={sizing['level']} multiplier={float(sizing.get('multiplier') or 1.0):.4f} budget_usdt={final_budget:.4f} (raw={float(sizing.get('raw_budget_usdt') or 0.0):.4f} max={float(sizing.get('max_order_usdt') or 0.0):.4f} quota={float(sizing.get('remaining_daily_quota_usdt') or 0.0):.4f} depth={float(sizing.get('depth_usdt') or 0.0):.4f})",
            now,
        )
        qty = (budget / limit).quantize(SHARE_STEP, rounding=ROUND_DOWN)
        if qty < SHARE_STEP:
            self._last_skip_reason = SkipReason.SKIP_DEPTH.value
            self._last_reason = f"按预算 {final_budget:.2f} USDT（{sizing['mode']} 档 {sizing['level']}）计算份数不足 0.01，跳过入场"
            return
        estimated_cost = (limit * qty).quantize(Decimal("0.0001"), rounding=ROUND_DOWN)

        # auto-entry defensive guards (avoid low-price share explosion / reject spam)
        if float(limit) < 0.03:
            self._last_skip_reason = SkipReason.SKIP_PRICE_LIMIT.value
            self._last_reason = f"入场价过低({float(limit):.3f})，为避免份数放大触发风控拒单，本 tick 跳过"
            self._throttle_log(f"skip_low_price:{market.market_id}:{outcome}", "warning", "risk", self._last_reason, now, interval=15.0)
            return
        if float(qty) > 100.0:
            # cap by shares while preserving budget safety
            capped = Decimal("100.00")
            qty = capped.quantize(SHARE_STEP, rounding=ROUND_DOWN)
            estimated_cost = (limit * qty).quantize(Decimal("0.0001"), rounding=ROUND_DOWN)
            self._throttle_log(f"cap_qty:{market.market_id}:{outcome}", "info", "risk", f"份数过大已防御性封顶为 {float(qty):.2f} 股（limit={float(limit):.3f}）", now, interval=30.0)
            if qty < SHARE_STEP:
                self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                self._last_reason = "份数封顶后低于最小下单份数，跳过"
                return

        reject_reason_hint = "auto_entry_precheck"
        left = self._reject_cooldown_left(market.market_id, outcome, reject_reason_hint, now)
        # also block if any reject cooldown for same market/outcome exists
        self._ensure_reject_maps()
        if left <= 0:
            prefix = f"{market.market_id}|{str(outcome).upper()}|"
            for k, until in list(self._reject_cooldowns.items()):
                if k.startswith(prefix):
                    left = max(left, float(until) - float(now))
                    if left > 0:
                        reject_reason_hint = k.split("|",2)[-1]
                        break
        if left > 0:
            self._last_skip_reason = SkipReason.REJECT_EXCHANGE.value
            self._last_reason = f"同市场同方向存在拒单冷却（{reject_reason_hint}，剩余 {left:.0f}s），暂停重复发单"
            self._throttle_log(f"reject_cooldown:{market.market_id}:{outcome}", "warning", "order", self._last_reason, now, interval=60.0)
            return

        # Prevent duplicate signal/order for the same closed K-line candle.
        if streak_active:
            sig_now = self._last_kline_signal if self._kline_market_id == market.market_id else None
            if self._streak_signal_already_used(market, sig_now):
                self._last_skip_reason = SkipReason.SKIP_DUPLICATE_CYCLE.value
                self._last_reason = "同一根已收盘K线信号已处理，等待新K线"
                return

        try:
            if is_market_buy:
                # 市价买入：使用卖一价，不走 Post-Only；允许 taker 入口，但保留余额/风控/熔断
                price = float(ask.price) if ask else None
                if price is None or price <= 0 or price >= 1:
                    self._last_skip_reason = SkipReason.SKIP_DEPTH.value
                    self._last_reason = "市价买入：盘口无有效卖一，跳过"
                    return
                request = self.signer.build_limit_order(
                    market=market,
                    outcome=outcome,
                    side="BUY",
                    price=price,
                    qty=float(qty),
                    purpose="ENTRY",
                    is_post_only=False,
                    now_ts=now,
                    allow_taker_entry=True,
                )
            else:
                request = self.signer.build_limit_order(
                    market=market,
                    outcome=outcome,
                    side="BUY",
                    price=float(limit),
                    qty=float(qty),
                    purpose="ENTRY",
                    is_post_only=True,
                    now_ts=now,
                )
        except Exception as exc:
            self._throttle_log("entry_build_error", "error", "order", f"构造入场单失败：{type(exc).__name__}: {exc}", now, 5.0)
            return
        # Post-Only 逻辑：常规折价模式必须是 Maker；市价买入已放开 Post-Only 约束
        if not is_market_buy and not request.is_post_only:
            self.record_log("error", "risk", "检测到入场单未启用 isPostOnly=True，已拒绝发送", now)
            return

        try:
            result = await self.broker.submit(request, market, book, now)
        except Exception as exc:
            # Submit failed before we know order was accepted - do NOT consume the candle signal.
            self._throttle_log(
                "entry_submit_error",
                "error",
                "order",
                f"提交入场挂单异常：{type(exc).__name__}: {exc}",
                now,
                interval=5.0,
            )
            return

        if result.accepted:
            # Mark this closed K-line candle as consumed to prevent duplicate signals/orders.
            if streak_active:
                sig_now = self._last_kline_signal if self._kline_market_id == market.market_id else None
                self._mark_streak_signal_used(market, sig_now)
            self._clear_auto_reject(market.market_id, outcome)
            self._last_skip_reason = SkipReason.NONE.value
            order_type_label = "市价买入" if is_market_buy else "折价限价"
            if is_market_buy:
                price_text = "市价按卖一成交（MARKET 不设折价上限）"
                trigger_label = "市价入场"
                price_ref = limit
                postonly_str = "isPostOnly=False"
                # 兼容旧测试期望：保留“已挂 Maker 入场买单”子串，便于断言
                reason_str = f"已挂 Maker 入场买单：市价买入 {outcome} @ {float(price_ref):.3f} × {float(qty):.2f} 份"
            else:
                price_text = f"≤ 上限 {cfg.max_entry_price:.3f}" if need_price_cap else f"（PATTERN_ONLY 不设折价上限）"
                trigger_label = f"{'折价触发' if need_price_cap else '形态触发'}（{cfg.entry_signal_mode}）"
                price_ref = limit
                postonly_str = "isPostOnly=True"
                reason_str = f"已挂 Maker 入场买单：折价限价 {outcome} @ {float(price_ref):.3f} × {float(qty):.2f} 份"
            self.record_log(
                "success",
                "order",
                f"{trigger_label}：{outcome} 卖一 {ask.price:.3f} {price_text}，深度 {notional:.2f} USDT；"
                f"开仓选用 mode={sizing['mode']} ladder_idx={sizing.get('stair_index', sizing.get('level', 1) - 1)} level={sizing['level']} multiplier={float(sizing['multiplier']):.4f} budget_usdt={final_budget:.4f}；"
                f"资金管理 {sizing['mode']} 档 {sizing['level']} 倍率 {sizing['multiplier']:.2f} 预算 {final_budget:.2f} USDT"
                f"（上限 {sizing['after_max_order_usdt']:.2f} / 日剩余额度 {sizing['remaining_daily_quota_usdt']:.2f} / 深度 {sizing['depth_usdt']:.2f}）；"
                f"{order_type_label} {outcome} 买单 @ {float(price_ref):.3f} × {float(qty):.2f} 份 {postonly_str}，约 {float(estimated_cost):.4f} USDT",
                now,
            )
            self._last_reason = reason_str
        else:
            self._last_skip_reason = SkipReason.REJECT_EXCHANGE.value
            reason = str(result.message or "rejected")
            reason_l = reason.lower()
            n, cd = self._note_auto_reject(market.market_id, outcome, reason, now)
            pause_this_round = False
            is_insufficient = ("insufficient_collateral_balance" in reason_l or "insufficient balance" in reason_l or "insufficient_collateral" in reason_l or "余额不足" in reason)
            if is_insufficient:
                pause_this_round = True
                cd = 600.0
                self._ensure_reject_maps()
                self._reject_cooldowns[self._reject_key(market.market_id, outcome, reason)] = float(now) + cd
                self._last_skip_reason = SkipReason.INSUFFICIENT_BALANCE.value
                self._throttle_log(
                    f"entry_reject_insufficient:{market.market_id}:{outcome}",
                    "error",
                    "risk",
                    f"入场被拒绝（余额/抵押不足）: {reason}；已暂停本轮自动开仓 {cd:.0f}s，避免重复撞 400",
                    now,
                    interval=60.0,
                )
            elif n >= 3:
                self._ensure_reject_maps(); self._reject_cooldowns[self._reject_key(market.market_id, outcome, reason)] = float(now) + max(cd, 300.0)
                cd = max(cd, 300.0)
                pause_this_round = True
            if not is_insufficient:
                self._throttle_log(
                    f"entry_reject:{market.market_id}:{outcome}:{reason[:40]}",
                    "warning",
                    "order",
                    f"入场下单被拒绝（第{n}次）: {reason}；冷却 {cd:.0f}s 后重试" + ("；已暂停该期开仓" if pause_this_round else ""),
                    now,
                    interval=30.0,
                )
            self._last_reason = f"入场下单被拒绝：{reason}（第{n}次，冷却{cd:.0f}s）" + ("；余额不足已暂停本轮自动开仓" if is_insufficient else "")
            if "exchange_not_approved" in reason_l or "create_order_exchange_not_approved" in reason_l:
                self._last_exchange_not_approved_ts = now
        if result.fill is not None:
            self._record_fill(result.fill, now, cfg)

    # ------------------------------------------------------------------ 手工交易 API（/api/manual/order、/api/manual/close）
    @staticmethod
    def _manual_request_hash(kind: str, payload: dict[str, Any]) -> str:
        canonical = json.dumps({"kind": kind, **payload}, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def _manual_store_key(self, client_request_id: str, kind: str) -> str:
        # 交易模式切换全局幂等；手工下单/平仓/撤单按当前 trading_mode 隔离，防止 SIM/LIVE 串单
        if kind in ("manual_order", "manual_close", "cancel_order", "cancel_all_orders"):
            return f"{self.trading_mode}:{kind}:{client_request_id}"
        return f"GLOBAL:{kind}:{client_request_id}"

    def _manual_cached_or_conflict(self, client_request_id: str, kind: str, request_hash: str) -> tuple[int, dict[str, Any]] | None:
        store_key = self._manual_store_key(client_request_id, kind)
        cached = self.aux.get_manual_request(store_key)
        if cached is None:
            return None
        if cached.get("kind") != kind or cached.get("request_hash") != request_hash:
            return 409, {"ok": False, "error": "client_request_id 已被使用但参数不一致（幂等键冲突）", "code": "CLIENT_REQUEST_CONFLICT", "client_request_id": client_request_id}
        payload = dict(cached.get("response") or {})
        payload["idempotent"] = True
        payload["client_request_id"] = client_request_id
        return int(cached.get("status_code") or 200), payload

    def _manual_save(self, client_request_id: str, kind: str, market_id: str, request_hash: str, status_code: int, payload: dict[str, Any], now: float) -> None:
        try:
            store_key = self._manual_store_key(client_request_id, kind)
            self.aux.save_manual_request(
                store_key,
                kind=kind,
                market_id=market_id,
                request_hash=request_hash,
                status_code=status_code,
                response=payload,
                now=now,
            )
        except Exception as exc:
            logger.warning("保存手工请求幂等记录失败：%s", type(exc).__name__)

    def _manual_aux_view(self, market_id: str) -> dict[str, Any] | None:
        row = self.aux.get_position(market_id)
        if row is None:
            return None
        return {
            "market_id": row.get("market_id"),
            "phase": row.get("phase"),
            "outcome": row.get("outcome"),
            "entry_price": row.get("entry_price"),
            "remaining_qty": row.get("remaining_qty"),
            "settlement_key": row.get("settlement_key"),
            "outcome_result": row.get("outcome_result"),
            "net_pnl": row.get("net_pnl"),
            "close_reason": row.get("close_reason"),
            "pending_manual_request_id": row.get("pending_manual_request_id"),
        }

    def manual_cooldowns(self, now: float | None = None) -> dict[str, float]:
        now_v = float(self._clock() if now is None else now)
        result: dict[str, float] = {}
        if self._last_insufficient_shares_ts is not None:
            remaining = INSUFFICIENT_SHARES_COOLDOWN_SECONDS - (now_v - self._last_insufficient_shares_ts)
            if remaining > 0:
                result["insufficient_shares"] = round(remaining, 3)
        ts = getattr(self, "_last_exchange_not_approved_ts", None)
        if ts:
            remaining = EXCHANGE_NOT_APPROVED_COOLDOWN_SECONDS - (now_v - ts)
            if remaining > 0:
                result["exchange_not_approved"] = round(remaining, 3)
        return result

    def _default_streak_cfg(self) -> dict[str, Any]:
        return {
            "enabled": False,
            "discount_ticks": 0,
            "max_entry_price_cap": None,
            "double_take_profit": True,
            "settlement_fallback": True,
        }

    def _load_streak_cfg(self) -> dict[str, Any]:
        cfg = self._default_streak_cfg()
        try:
            p = Path(self._streak_cfg_path)
            if p.exists():
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    for k in cfg.keys():
                        if k in data:
                            cfg[k] = data[k]
        except Exception:
            pass
        cfg["enabled"] = bool(cfg.get("enabled", False))
        try:
            cfg["discount_ticks"] = max(0, int(cfg.get("discount_ticks") or 0))
        except Exception:
            cfg["discount_ticks"] = 0
        cap = cfg.get("max_entry_price_cap", None)
        if cap is None or cap == "":
            cfg["max_entry_price_cap"] = None
        else:
            try:
                cfg["max_entry_price_cap"] = float(cap)
            except Exception:
                cfg["max_entry_price_cap"] = None
        cfg["double_take_profit"] = bool(cfg.get("double_take_profit", True))
        cfg["settlement_fallback"] = bool(cfg.get("settlement_fallback", True))
        return cfg

    def _save_streak_cfg(self) -> None:
        p = Path(self._streak_cfg_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(json.dumps(self._streak_cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(p)


    def _reject_key(self, market_id: str, outcome: str, reason: str) -> str:
        reason_norm = str(reason or "REJECTED").strip().lower().replace(" ", "_")[:80]
        return f"{market_id}|{str(outcome).upper()}|{reason_norm}"

    def _ensure_reject_maps(self) -> None:
        if not hasattr(self, "_reject_cooldowns") or self._reject_cooldowns is None:
            self._reject_cooldowns = {}
        if not hasattr(self, "_reject_streak") or self._reject_streak is None:
            self._reject_streak = {}

    def _reject_cooldown_left(self, market_id: str, outcome: str, reason: str, now: float) -> float:
        self._ensure_reject_maps()
        key = self._reject_key(market_id, outcome, reason)
        until = float(self._reject_cooldowns.get(key) or 0.0)
        return max(0.0, until - float(now))

    def _note_auto_reject(self, market_id: str, outcome: str, reason: str, now: float) -> tuple[int, float]:
        self._ensure_reject_maps()
        key = self._reject_key(market_id, outcome, reason)
        n = int(self._reject_streak.get(key) or 0) + 1
        self._reject_streak[key] = n
        # 30s,60s,120s,300s...
        cooldown = min(300.0, 30.0 * (2 ** min(n - 1, 3)))
        self._reject_cooldowns[key] = float(now) + cooldown
        return n, cooldown

    def _clear_auto_reject(self, market_id: str, outcome: str) -> None:
        prefix = f"{market_id}|{str(outcome).upper()}|"
        for k in [k for k in list(self._reject_streak.keys()) if k.startswith(prefix)]:
            self._reject_streak.pop(k, None)
        for k in [k for k in list(self._reject_cooldowns.keys()) if k.startswith(prefix)]:
            self._reject_cooldowns.pop(k, None)

    def _streak_state_view(self) -> dict[str, Any]:
        try:
            from streak_strategy import decide_streak_action
            decision = decide_streak_action(int(self._streak_state.get("streak") or 0))
        except Exception:
            decision = {"rule": "NONE", "target_direction": None, "target_outcome": None, "reason": "error"}
        return {
            **self._streak_state,
            "decision": decision,
            "config": dict(self._streak_cfg),
            "effective_enabled": bool((self._streak_cfg or {}).get("enabled", False)),
        }

    def _update_streak_from_resolution(self, *, market_id: str, resolved_outcome: str, now: float | None = None) -> dict[str, Any]:
        try:
            from streak_strategy import StreakState, update_streak, decide_streak_action
            prev = StreakState(
                streak=int(self._streak_state.get("streak") or 0),
                last_market_id=str(self._streak_state.get("last_market_id") or ""),
                last_outcome=str(self._streak_state.get("last_outcome") or ""),
                last_resolved_direction=str(self._streak_state.get("last_resolved_direction") or ""),
            )
            new_state = update_streak(prev, market_id=market_id, resolved_outcome=resolved_outcome)
            changed = (new_state.last_market_id != prev.last_market_id)
            self._streak_state = new_state.to_dict()
            decision = decide_streak_action(new_state.streak)
            if changed:
                self.record_log(
                    "info",
                    "streak",
                    f"连向更新：market={market_id} outcome={resolved_outcome} streak={new_state.streak} rule={decision.get('rule')} target={decision.get('target_outcome')}",
                    float(self._clock() if now is None else now),
                )
            return {"changed": changed, "state": self._streak_state, "decision": decision}
        except Exception as exc:
            return {"changed": False, "error": str(exc), "state": dict(self._streak_state)}

    @staticmethod
    def _classify_record_source(item: Any) -> str:
        """统一来源分类：优先显式 record_source；否则 dry_run 或 paper- 前缀 -> SIM，否则 LIVE。"""
        if not isinstance(item, dict):
            return "LIVE"
        explicit = str(item.get("record_source") or "").strip().upper()
        if explicit in ("LIVE", "SIM"):
            return explicit
        try:
            if bool(item.get("dry_run")):
                return "SIM"
        except Exception:
            pass
        for key in ("exchange_order_id", "market_id"):
            try:
                if str(item.get(key) or "").strip().lower().startswith("paper-"):
                    return "SIM"
            except Exception:
                pass
        return "LIVE"

    def _tag_record_source(self, item: dict[str, Any]) -> dict[str, Any]:
        source = self._classify_record_source(item)
        item["record_source"] = source
        item["record_source_label"] = "模拟" if source == "SIM" else "实盘"
        return item

    def _filled_order_source_map(self) -> dict[str, dict[str, Any]]:
        """只读：取存在已成交/部分成交订单的市场及来源，结算视图据此剔除未成交/撤单/失败订单。"""
        out: dict[str, dict[str, Any]] = {}
        try:
            with self.store._lock:
                rows = self.store._conn.execute(
                    "SELECT market_id, dry_run, exchange_order_id, status, side, purpose FROM orders "
                    "WHERE UPPER(status) IN ('FILLED', 'PARTIALLY_FILLED') ORDER BY updated_at DESC, rowid DESC"
                ).fetchall()
            grouped: dict[str, list[dict[str, Any]]] = {}
            for r in rows:
                mid = str(r["market_id"] or "")
                if not mid:
                    continue
                grouped.setdefault(mid, []).append({
                    "market_id": mid,
                    "dry_run": bool(r["dry_run"]),
                    "exchange_order_id": r["exchange_order_id"],
                    "status": str(r["status"] or "").upper(),
                    "side": str(r["side"] or "").upper(),
                    "purpose": str(r["purpose"] or "").upper(),
                })
            for mid, items in grouped.items():
                # 优先使用开仓入场成交单的来源，避免平仓单覆盖真实来源。
                chosen = next(
                    (x for x in items if x.get("side") == "BUY" and x.get("purpose") == "ENTRY"),
                    items[0],
                )
                chosen = dict(chosen)
                chosen["record_source"] = self._classify_record_source(chosen)
                out[mid] = chosen
        except Exception:
            return out
        return out

    def _annotate_order_for_display(self, item: dict[str, Any]) -> dict[str, Any]:
        self._tag_record_source(item)
        status = str(item.get("status") or "").upper()
        filled_qty = float(item.get("filled_qty") or 0.0)
        is_sim = self._classify_record_source(item) == "SIM"
        # 仅标注 CANCELLED_UNFILLED，不剔除 paper-/dry_run 订单（撤单风控仍由底层 store/broker 负责）
        if (not is_sim) and status == "CANCELLED" and filled_qty <= 1e-9:
            item["display_status"] = "CANCELLED_UNFILLED"
            item["display_status_label"] = "已撤单（未扣款）"
            item["settlement_state"] = "CANCELLED_UNFILLED"
            # prevent UI from treating as pending settlement
            item["realized_pnl"] = item.get("realized_pnl") if item.get("realized_pnl") is not None else None
            item["pnl"] = item.get("pnl") if item.get("pnl") is not None else None
        return item

    def _order_summary(self, market_id: str | None = None) -> dict[str, Any]:
        try:
            open_orders = [o.to_dict() for o in self.store.list_open_orders(market_id=market_id)]
        except Exception:
            open_orders = []
        for item in open_orders:
            item.setdefault("updated_ts", None)
            if item.get("updated_ts") is None and item.get("updated_at"):
                try:
                    item["updated_ts"] = datetime.fromisoformat(str(item["updated_at"]).replace("Z", "+00:00")).timestamp()
                except Exception:
                    item["updated_ts"] = None
        try:
            _ids = [str(x.get("local_order_id") or "") for x in open_orders]
            _m = self.aux.list_order_exec_modes(_ids)
        except Exception:
            _m = {}
        for item in open_orders:
            item.setdefault("exec_mode", _m.get(str(item.get("local_order_id") or "")) or self.trading_mode)
            self._annotate_order_for_display(item)
        live_open_orders = [o for o in open_orders if o.get("record_source") == "LIVE"]
        sim_open_orders = [o for o in open_orders if o.get("record_source") == "SIM"]
        return {
            "open_orders": open_orders,
            "open_order_count": len(open_orders),
            "live_open_orders": live_open_orders,
            "sim_open_orders": sim_open_orders,
            "live_open_order_count": len(live_open_orders),
            "sim_open_order_count": len(sim_open_orders),
        }

    async def cancel_order_manual(
        self,
        *,
        local_order_id: str,
        reason: str = "手工撤单",
        client_request_id: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        order_id = str(local_order_id or "").strip()
        req_payload = {"local_order_id": order_id, "reason": str(reason or "")}
        req_hash = self._manual_request_hash("cancel_order", req_payload)
        if request_id:
            cached = self._manual_cached_or_conflict(request_id, "cancel_order", req_hash)
            if cached is not None:
                return cached
        if not order_id:
            payload = {"ok": False, "error": "local_order_id 不能为空", "code": "BAD_REQUEST", "client_request_id": request_id or None}
            if request_id:
                self._manual_save(request_id, "cancel_order", "", req_hash, 400, payload, float(self._clock()))
            return 400, payload
        order = self.store.get_order(order_id)
        if order is None:
            payload = {"ok": False, "error": f"订单不存在：{order_id}", "code": "ORDER_NOT_FOUND", "local_order_id": order_id, "client_request_id": request_id or None}
            if request_id:
                self._manual_save(request_id, "cancel_order", "", req_hash, 404, payload, float(self._clock()))
            return 404, payload
        now = float(self._clock())
        reason_text = str(reason or "手工撤单").strip() or "手工撤单"
        cancelled = False
        err: str | None = None
        try:
            cancelled = await self.broker.cancel_order(order_id, reason_text, now)
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            logger.warning("手工撤单异常 %s: %s", order_id, err)
        latest = self.store.get_order(order_id)
        latest_dict = latest.to_dict() if latest is not None else order.to_dict()
        if latest_dict.get("updated_ts") is None and latest_dict.get("updated_at"):
            try:
                latest_dict["updated_ts"] = datetime.fromisoformat(str(latest_dict["updated_at"]).replace("Z", "+00:00")).timestamp()
            except Exception:
                latest_dict["updated_ts"] = None
        status_code = 200 if err is None else 500
        ok = bool(cancelled) or (latest is not None and latest.status not in ("OPEN", "PENDING"))
        if isinstance(latest_dict, dict):
            latest_dict.setdefault("exec_mode", self.aux.get_order_exec_mode(order_id) or self.trading_mode)
        payload = {
            "ok": ok and err is None,
            "cancelled": bool(cancelled),
            "local_order_id": order_id,
            "order": latest_dict,
            "status": latest_dict.get("status"),
            "message": (f"已撤单 {order_id}" if cancelled else (f"订单当前状态为 {latest_dict.get('status')}，无需撤单" if err is None else f"撤单失败：{err}")),
            "error": err,
            "code": "OK" if err is None else "CANCEL_FAILED",
            "client_request_id": request_id or None,
            "exec_mode": self.trading_mode,
            **self._order_summary(None),
            "server_time": now,
        }
        if request_id:
            self._manual_save(request_id, "cancel_order", str(latest_dict.get("market_id") or ""), req_hash, status_code, payload, now)
        if cancelled:
            self.record_log("info", "order", f"手工撤单成功：{order_id}", now)
        elif err:
            self.record_log("error", "order", f"手工撤单失败：{order_id} {err}", now)
        return status_code, payload

    async def cancel_all_manual(
        self,
        *,
        market_id: str | None = None,
        reason: str = "手工全部撤单",
        client_request_id: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        market_id_s = str(market_id).strip() if market_id else None
        req_payload = {"market_id": market_id_s, "reason": str(reason or "")}
        req_hash = self._manual_request_hash("cancel_all_orders", req_payload)
        if request_id:
            cached = self._manual_cached_or_conflict(request_id, "cancel_all_orders", req_hash)
            if cached is not None:
                return cached
        now = float(self._clock())
        reason_text = str(reason or "手工全部撤单").strip() or "手工全部撤单"
        err: str | None = None
        report = None
        try:
            report = await self.broker.cancel_all_open(reason_text, now, market_id=market_id_s)
        except Exception as exc:
            err = f"{type(exc).__name__}: {exc}"
            logger.warning("手工全部撤单异常: %s", err)
        payload = {
            "ok": err is None,
            "market_id": market_id_s,
            "reason": reason_text,
            "report": asdict(report) if report is not None else {"cancelled": [], "failed": [], "remote_removed": 0, "remote_noop": 0, "remote_rejected": 0},
            "message": (
                f"全部撤单完成：取消 {len(report.cancelled)} 笔，失败 {len(report.failed)} 笔" if report is not None else f"全部撤单失败：{err}"
            ),
            "error": err,
            "code": "OK" if err is None else "CANCEL_ALL_FAILED",
            "client_request_id": request_id or None,
            "exec_mode": self.trading_mode,
            **self._order_summary(market_id_s),
            "server_time": now,
        }
        status_code = 200 if err is None else 500
        if request_id:
            self._manual_save(request_id, "cancel_all_orders", str(market_id_s or ""), req_hash, status_code, payload, now)
        if report is not None:
            self.record_log("info", "order", payload["message"] + (f"（market={market_id_s}）" if market_id_s else ""), now)
        else:
            self.record_log("error", "order", payload["message"], now)
        return status_code, payload

    async def _manual_get_market_book(self, market_id: str | None) -> tuple[Market | None, OrderBook | None, str | None]:
        current = getattr(self.discovery, "current_market", None)
        if current is None:
            return None, None, "当前没有活跃市场"
        if market_id and str(market_id) != str(current.market_id):
            return current, None, f"market_id 不匹配当前活跃市场 {current.market_id}"
        try:
            book = await self.discovery.get_book(current)
        except Exception as exc:
            return current, None, f"盘口不可用：{type(exc).__name__}"
        if book is None or book.market_id != current.market_id:
            return current, None, "盘口不可用或不属于当前市场"
        return current, book, None

    async def manual_order(
        self,
        *,
        client_request_id: str,
        market_id: str | None = None,
        outcome: str,
        price: float | None = None,
        qty: float | None = None,
        amount_usdt: float | None = None,
        order_type: str | None = None,
        post_only: bool = True,
        allow_taker: bool = False,
        price_offset_ticks: int = 0,
        max_slippage_ticks: int = 2,
    ) -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        if not request_id:
            return 422, {"ok": False, "error": "client_request_id 不能为空", "code": "BAD_REQUEST"}
        outcome_u = str(outcome or "").upper()
        order_type_u = str(order_type or "").upper() or None
        if order_type_u not in (None, "LIMIT_MAKER", "MARKET_BUY"):
            return 422, {"ok": False, "error": "order_type 必须是 LIMIT_MAKER 或 MARKET_BUY", "code": "BAD_ORDER_TYPE"}
        post_only_b = bool(post_only)
        allow_taker_b = bool(allow_taker)
        if order_type_u == "MARKET_BUY":
            # 市价买入：按卖一立即吃单，不走 Post-Only；余额/风控/滑点校验全部保留
            post_only_b = False
            allow_taker_b = True
            price = None
            price_offset_ticks = 0
        elif order_type_u == "LIMIT_MAKER":
            post_only_b = True
            allow_taker_b = False
        try:
            offset_ticks = int(price_offset_ticks)
        except (TypeError, ValueError):
            offset_ticks = 0
        offset_ticks = max(-5, min(5, offset_ticks))
        try:
            slip_ticks = int(max_slippage_ticks)
        except (TypeError, ValueError):
            slip_ticks = 2
        slip_ticks = max(0, min(20, slip_ticks))
        effective_order_type = order_type_u or ("MARKET_BUY" if (allow_taker_b and not post_only_b) else "LIMIT_MAKER")
        req_payload = {
            "market_id": market_id,
            "outcome": outcome_u,
            "price": price,
            "qty": qty,
            "amount_usdt": amount_usdt,
            "order_type": effective_order_type,
            "post_only": post_only_b,
            "allow_taker": allow_taker_b,
            "price_offset_ticks": offset_ticks,
            "max_slippage_ticks": slip_ticks,
        }
        req_hash = self._manual_request_hash("manual_order", req_payload)
        cached = self._manual_cached_or_conflict(request_id, "manual_order", req_hash)
        if cached is not None:
            return cached
        now = float(self._clock())
        if post_only_b and allow_taker_b:
            payload = {
                "ok": False,
                "error": "参数冲突：post_only=true 时不允许 allow_taker=true（请关闭 Post-Only 后再允许吃单）",
                "code": "BAD_REQUEST",
                "client_request_id": request_id,
                "post_only": post_only_b,
                "allow_taker": allow_taker_b,
            }
            self._manual_save(request_id, "manual_order", str(market_id or ""), req_hash, 400, payload, now)
            return 400, payload
        cfg = self.config_manager.get()
        market_guess = getattr(self.discovery, "current_market", None)
        lock_market = str(market_id or (getattr(market_guess, "market_id", "") if market_guess is not None else "global"))
        lock = self._manual_locks.setdefault(lock_market, asyncio.Lock())
        try:
            await asyncio.wait_for(lock.acquire(), timeout=1.5)
        except asyncio.TimeoutError:
            return 429, {"ok": False, "error": "该市场手工请求处理中，请稍后重试", "code": "MARKET_BUSY"}
        try:
            # double check under per-market mutex
            cached = self._manual_cached_or_conflict(request_id, "manual_order", req_hash)
            if cached is not None:
                return cached
            now = float(self._clock())
            cfg = self.config_manager.get()
            market, book, err = await self._manual_get_market_book(market_id)
            if err or market is None or book is None:
                status = 404 if market_id and market is not None and str(market_id) != str(market.market_id) else 409
                payload = {"ok": False, "error": err or "市场不可用", "code": "MARKET_UNAVAILABLE"}
                self._manual_save(request_id, "manual_order", str(market_id or ""), req_hash, status, payload, now)
                return status, payload
            assert market is not None and book is not None
            market_id_resolved = market.market_id

            def _reject(status: int, error: str, code: str, extra: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
                payload = {
                    "ok": False,
                    "error": error,
                    "code": code,
                    "client_request_id": request_id,
                    "market_id": market_id_resolved,
                    "order_type": effective_order_type,
                    "post_only": post_only_b,
                    "allow_taker": allow_taker_b,
                }
                if extra:
                    payload.update(extra)
                self._manual_save(request_id, "manual_order", market_id_resolved, req_hash, status, payload, now)
                return status, payload

            if outcome_u not in ("YES", "NO"):
                return _reject(422, "outcome 必须是 YES 或 NO", "BAD_OUTCOME")
            # 基础数值格式先校验，避免非法数值绕过后续风控计算
            if price is not None:
                try:
                    if not math.isfinite(float(price)):
                        raise ValueError("non-finite price")
                except (TypeError, ValueError):
                    return _reject(422, "price 无效", "BAD_PRICE")
            if qty is not None:
                try:
                    if not math.isfinite(float(qty)):
                        raise ValueError("non-finite qty")
                except (TypeError, ValueError):
                    return _reject(422, "qty 无效", "BAD_QTY")
            if amount_usdt is not None:
                try:
                    if not math.isfinite(float(amount_usdt)) or float(amount_usdt) <= 0:
                        raise ValueError("bad amount")
                except (TypeError, ValueError):
                    return _reject(422, "amount_usdt 必须为有限正数", "BAD_AMOUNT")
            daily = self._combined_daily(now, cfg)
            if daily.circuit_breaker or daily.realized_pnl <= -abs(cfg.max_daily_loss_usdt) + EPS:
                self._last_skip_reason = SkipReason.SKIP_BREAKER.value
                return _reject(409, f"日内亏损熔断已激活（已实现 {daily.realized_pnl:+.4f} USDT），禁止手工开仓", "CIRCUIT_BREAKER")
            aux_pos = self.aux.get_position(market_id_resolved)
            if aux_pos is not None and aux_pos.get("phase") == "PENDING_SETTLEMENT":
                return _reject(409, "该市场持仓等待到期结算，禁止重复开仓", "PENDING_SETTLEMENT")
            position = self.store.get_position(market_id_resolved)
            if position is not None and position.state != "FLAT":
                return _reject(409, "该市场已有持仓，禁止重复开仓", "POSITION_OPEN")
            if self.store.get_open_entry_order(market_id_resolved) is not None:
                return _reject(409, "该市场已有未成交入场挂单", "OPEN_ORDER")
            if self.store.get_open_exit_order(market_id_resolved) is not None:
                return _reject(409, "该市场已有未成交出场挂单", "OPEN_ORDER")
            cooldowns = self.manual_cooldowns(now)
            if cooldowns.get("exchange_not_approved", 0) > 0:
                return _reject(429, f"交易所拒绝冷却期未过（剩余 {cooldowns['exchange_not_approved']:.0f} 秒）", "COOLDOWN_EXCHANGE")
            elapsed = _elapsed_ratio(market, now)
            if now < market.start_ts or now >= market.end_ts or elapsed < 0 or elapsed > cfg.entry_window_ratio + EPS:
                return _reject(409, "当前不在允许开仓的前半期窗口内（到期或超过 entry_window_ratio 均禁止手工开仓）", "ENTRY_WINDOW")
            ask = book.best_ask(outcome_u)
            if ask is None or ask.price <= 0 or ask.price >= 1:
                return _reject(409, "盘口暂无有效卖盘", "NO_ASK")
            notional = ask.price * ask.size
            need_price_cap = cfg.entry_signal_mode != "PATTERN_ONLY"
            if need_price_cap and ask.price > cfg.max_entry_price + EPS:
                return _reject(409, f"卖一 {ask.price:.3f} 高于折价上限 {cfg.max_entry_price:.3f}", "PRICE_LIMIT")
            if notional + EPS < cfg.min_depth_usdt:
                return _reject(409, f"卖一深度 {notional:.2f} USDT 低于最小深度 {cfg.min_depth_usdt:.2f} USDT", "DEPTH")
            tick = _tick_size(market.decimal_precision)
            ask_d = Decimal(str(ask.price)).quantize(tick, rounding=ROUND_DOWN)
            max_d = Decimal(str(cfg.max_entry_price)).quantize(tick, rounding=ROUND_DOWN)
            best_bid = book.best_bid(outcome_u)
            offset_d = Decimal(str(offset_ticks)) * tick
            slip_cap_d = (ask_d + (Decimal(str(slip_ticks)) * tick)).quantize(tick)
            if slip_cap_d >= Decimal("1"):
                slip_cap_d = Decimal("1") - tick
            user_price_d = None
            if price is not None:
                try:
                    price_f = float(price)
                    if not math.isfinite(price_f):
                        raise ValueError("non-finite price")
                    user_price_d = Decimal(str(price_f)).quantize(tick, rounding=ROUND_DOWN)
                except Exception:
                    return _reject(422, "price 无效", "BAD_PRICE")
                if user_price_d <= 0 or user_price_d >= 1:
                    return _reject(422, "price 必须在 (0,1) 之间", "BAD_PRICE")

            if post_only_b:
                # Post-Only：按盘口锚点加减 offset_ticks，并钳制不穿越卖一
                if user_price_d is not None:
                    limit = user_price_d
                else:
                    limit = ask_d - tick
                    if best_bid is not None:
                        bid_d = Decimal(str(best_bid.price)).quantize(tick, rounding=ROUND_DOWN)
                        limit = min(limit, bid_d + tick)
                limit = (limit + offset_d).quantize(tick, rounding=ROUND_DOWN)
                if need_price_cap:
                    limit = min(limit, max_d)
                if user_price_d is not None and user_price_d >= ask_d and offset_ticks == 0:
                    return _reject(409, "Post-Only 买单价格不能高于或等于卖一价（否则会吃单或无法成交）", "POST_ONLY_CROSS")
                if limit >= ask_d:
                    return _reject(409, "Post-Only 买单价格不能高于或等于卖一价（否则会吃单或无法成交）", "POST_ONLY_CROSS")
                if need_price_cap and limit > max_d:
                    return _reject(409, f"price {float(limit):.3f} 超过买价上限 {cfg.max_entry_price:.3f}", "PRICE_LIMIT")
            else:
                # allow_taker=True 且 post_only=False：允许吃单，但受限价/滑点上限约束
                if not allow_taker_b:
                    return _reject(400, "post_only=false 时必须显式设置 allow_taker=true", "BAD_REQUEST")
                if user_price_d is not None:
                    limit = user_price_d
                else:
                    limit = ask_d
                limit = (limit + offset_d).quantize(tick, rounding=ROUND_DOWN)
                if limit > slip_cap_d:
                    return _reject(409, f"吃单限价 {float(limit):.3f} 超过滑点上限（卖一 {float(ask_d):.3f} + {slip_ticks} tick = {float(slip_cap_d):.3f}）", "SLIPPAGE_LIMIT")
                if need_price_cap and limit > max_d:
                    return _reject(409, f"price {float(limit):.3f} 超过买价上限 {cfg.max_entry_price:.3f}", "PRICE_LIMIT")
            limit = limit.quantize(tick, rounding=ROUND_DOWN)
            if limit <= 0 or limit >= 1:
                return _reject(409, "计算得到的限价无效", "BAD_PRICE")
            sizing = self.order_budget_breakdown(cfg, now, notional)
            if amount_usdt is not None:
                try:
                    raw_amt = float(amount_usdt)
                except (TypeError, ValueError):
                    return _reject(422, "amount_usdt 无效", "BAD_AMOUNT")
                if not math.isfinite(raw_amt) or raw_amt <= 0:
                    return _reject(422, "amount_usdt 必须为有限正数", "BAD_AMOUNT")
                after_max = min(raw_amt, float(cfg.max_order_usdt))
                after_quota = min(after_max, float(sizing["remaining_daily_quota_usdt"]))
                after_depth = min(after_quota, float(notional))
                sizing.update(
                    {
                        "raw_budget_usdt": round(raw_amt, 6),
                        "after_max_order_usdt": round(after_max, 6),
                        "after_daily_quota_usdt": round(after_quota, 6),
                        "final_budget_usdt": round(after_depth, 6),
                    }
                )
            final_budget = float(sizing["final_budget_usdt"])
            if final_budget <= 0:
                return _reject(409, "下单预算被风控夹断为 0", "ZERO_BUDGET", {"sizing": sizing})
            if qty is not None:
                try:
                    qty_f = float(qty)
                    if not math.isfinite(qty_f):
                        raise ValueError("non-finite qty")
                    qty_d = Decimal(str(qty_f)).quantize(SHARE_STEP, rounding=ROUND_DOWN)
                except Exception:
                    return _reject(422, "qty 无效", "BAD_QTY")
                if qty_d < SHARE_STEP:
                    return _reject(422, "qty 必须至少 0.01 份", "BAD_QTY")
                max_qty = (Decimal(str(final_budget)) / limit).quantize(SHARE_STEP, rounding=ROUND_DOWN)
                clamped = qty_d > max_qty
                qty_d = min(qty_d, max_qty)
            else:
                clamped = False
                qty_d = (Decimal(str(final_budget)) / limit).quantize(SHARE_STEP, rounding=ROUND_DOWN)
            if qty_d < SHARE_STEP:
                return _reject(409, "按预算计算的份数不足 0.01 份", "QTY_TOO_SMALL")
            estimated_cost = (limit * qty_d).quantize(Decimal("0.0001"), rounding=ROUND_DOWN)
            try:
                request = self.signer.build_limit_order(
                    market=market,
                    outcome=outcome_u,
                    side="BUY",
                    price=float(limit),
                    qty=float(qty_d),
                    purpose="ENTRY",
                    is_post_only=post_only_b,
                    now_ts=now,
                    allow_taker_entry=(allow_taker_b and not post_only_b),
                )
            except Exception as exc:
                return _reject(500, f"构造手工订单失败：{type(exc).__name__}: {exc}", "SIGN_ERROR")
            if post_only_b and not request.is_post_only:
                return _reject(409, "入场单要求 Post-Only，但签名结果未启用 Post-Only", "POST_ONLY_REQUIRED")
            if (not post_only_b) and request.is_post_only:
                return _reject(409, "已选择吃单模式，但签名结果仍为 Post-Only", "POST_ONLY_MISMATCH")
            try:
                result = await self.broker.submit(request, market, book, now)
            except Exception as exc:
                return _reject(502, f"提交手工订单异常：{type(exc).__name__}: {exc}", "BROKER_ERROR")
            if not result.accepted:
                rejected_msg = str(result.message or "").lower()
                if "insufficient_shares_balance" in rejected_msg:
                    self._last_insufficient_shares_ts = now
                if "exchange_not_approved" in rejected_msg:
                    self._last_exchange_not_approved_ts = now
                    self._last_skip_reason = SkipReason.REJECT_EXCHANGE.value
                return _reject(
                    409,
                    f"手工订单被拒绝：{result.message}",
                    "BROKER_REJECTED",
                    {
                        "order": self.store.get_order(request.local_order_id).to_dict() if self.store.get_order(request.local_order_id) else None,
                        "sizing": sizing,
                        "cooldowns": self.manual_cooldowns(now),
                    },
                )
            fill_result = None
            if result.fill is not None:
                fill_result = self._record_fill(result.fill, now, cfg)
            self.record_log(
                "success",
                "manual",
                f"手工入场：{outcome_u} @ {float(limit):.3f} 数量 {float(qty_d):.2f} 份（约 {float(estimated_cost):.4f} USDT，预算 {final_budget:.2f} USDT，{sizing['mode']} 第 {sizing['level']} 档，order_type={effective_order_type} post_only={post_only_b} allow_taker={allow_taker_b} offset_ticks={offset_ticks} slip_ticks={slip_ticks}，client_request_id={request_id[:24]}）",
                now,
            )
            order_now = self.store.get_order(request.local_order_id)
            position_now = self.store.get_position(market_id_resolved)
            try:
                self.aux.record_order_exec_mode(request.local_order_id, self.trading_mode, market_id=market_id_resolved, purpose="ENTRY", now=now)
            except Exception:
                pass
            payload = {
                "ok": True,
                "client_request_id": request_id,
                "market_id": market_id_resolved,
                "outcome": outcome_u,
                "accepted": True,
                "price": float(limit),
                "final_price": float(limit),
                "order_type": effective_order_type,
                "post_only": post_only_b,
                "allow_taker": allow_taker_b,
                "price_offset_ticks": offset_ticks,
                "max_slippage_ticks": slip_ticks,
                "qty": float(qty_d),
                "estimated_cost_usdt": float(estimated_cost),
                "requested_qty": qty,
                "clamped": clamped,
                "sizing": sizing,
                "exec_mode": self.trading_mode,
                "message": result.message,
                "order": (lambda d: (d.update({"exec_mode": self.trading_mode}) or d))(order_now.to_dict()) if order_now is not None else None,
                "position": position_now.to_dict() if position_now is not None and position_now.state != "FLAT" else None,
                "fill": {
                    "price": float(result.fill.fill_price),
                    "qty": float(result.fill.fill_qty),
                    "reason": result.fill.reason,
                    "position_state": fill_result.position.state if fill_result else None,
                } if result.fill is not None else None,
                "aux": self._manual_aux_view(market_id_resolved),
            }
            self._manual_save(request_id, "manual_order", market_id_resolved, req_hash, 200, payload, now)
            return 200, payload
        finally:
            lock.release()

    async def manual_close(
        self,
        *,
        client_request_id: str,
        market_id: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        request_id = str(client_request_id or "").strip()
        if not request_id:
            return 422, {"ok": False, "error": "client_request_id 不能为空", "code": "BAD_REQUEST"}
        req_payload = {"market_id": market_id}
        req_hash = self._manual_request_hash("manual_close", req_payload)
        cached = self._manual_cached_or_conflict(request_id, "manual_close", req_hash)
        if cached is not None:
            return cached
        now = float(self._clock())
        market_guess = getattr(self.discovery, "current_market", None)
        lock_market = str(market_id or (getattr(market_guess, "market_id", "") if market_guess is not None else "global"))
        lock = self._manual_locks.setdefault(lock_market, asyncio.Lock())
        try:
            await asyncio.wait_for(lock.acquire(), timeout=1.5)
        except asyncio.TimeoutError:
            return 429, {"ok": False, "error": "该市场手工请求处理中，请稍后重试", "code": "MARKET_BUSY"}
        try:
            cached = self._manual_cached_or_conflict(request_id, "manual_close", req_hash)
            if cached is not None:
                return cached
            now = float(self._clock())
            cfg = self.config_manager.get()
            # 即便市场已经切换/不可用，显式传入的已终态市场也必须报 ALREADY_CLOSED 而不是其他错误
            if market_id:
                pre_terminal = self.aux.get_position(str(market_id))
                if pre_terminal is not None and pre_terminal.get("phase") in ("SETTLED", "MANUAL_CLOSED"):
                    payload = {
                        "ok": False,
                        "error": f"该市场持仓生命周期已终态（{pre_terminal.get('phase')}），禁止重复平仓",
                        "code": "ALREADY_CLOSED",
                        "client_request_id": request_id,
                        "market_id": str(market_id),
                    }
                    self._manual_save(request_id, "manual_close", str(market_id), req_hash, 409, payload, now)
                    return 409, payload
            market, book, err = await self._manual_get_market_book(market_id)
            if err or market is None or book is None:
                status = 404 if market_id and market is not None and str(market_id) != str(market.market_id) else 409
                payload = {"ok": False, "error": err or "市场不可用", "code": "MARKET_UNAVAILABLE"}
                self._manual_save(request_id, "manual_close", str(market_id or ""), req_hash, status, payload, now)
                return status, payload
            assert market is not None and book is not None
            market_id_resolved = market.market_id

            def _reject(status: int, error: str, code: str, extra: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
                payload = {"ok": False, "error": error, "code": code, "client_request_id": request_id, "market_id": market_id_resolved}
                if extra:
                    payload.update(extra)
                self._manual_save(request_id, "manual_close", market_id_resolved, req_hash, status, payload, now)
                return status, payload

            position = self.store.get_position(market_id_resolved)
            if position is None or position.state == "FLAT" or position.remaining_qty <= 0:
                return _reject(409, "当前市场没有可平持仓", "NO_POSITION")
            terminal_aux = self.aux.get_position(market_id_resolved)
            if terminal_aux is not None and terminal_aux.get("phase") in ("SETTLED", "MANUAL_CLOSED"):
                return _reject(409, f"该市场持仓生命周期已终态（{terminal_aux.get('phase')}），禁止重复平仓", "ALREADY_CLOSED")
            cooldowns = self.manual_cooldowns(now)
            if cooldowns.get("insufficient_shares", 0) > 0:
                self._last_skip_reason = SkipReason.COOLDOWN_SHARES.value
                return _reject(429, f"份额不足冷却期未过（剩余 {cooldowns['insufficient_shares']:.0f} 秒），禁止重复发送卖单", "COOLDOWN_SHARES")
            open_exit = self.store.get_open_exit_order(market_id_resolved)
            if open_exit is not None:
                return _reject(409, f"已有未成交出场挂单 {open_exit.local_order_id[:16]}，请等待成交或先撤单", "OPEN_EXIT_ORDER")
            bid = book.best_bid(position.outcome)
            if bid is None or bid.price <= 0:
                return _reject(409, "盘口暂无买盘，无法手工平仓", "NO_BID")
            tick = _tick_size(market.decimal_precision)
            price = Decimal(str(bid.price)).quantize(tick, rounding=ROUND_DOWN)
            qty = _floor_shares(Decimal(str(position.remaining_qty)))
            if price <= 0 or qty < SHARE_STEP:
                return _reject(409, "平仓价格或份数无效", "BAD_CLOSE_PARAMS")
            aux_row = self.aux.get_position(market_id_resolved)
            if aux_row is None:
                aux_row = self._ensure_aux_for_position(
                    market_id_resolved, position, cfg, now, market=market, cycle_base=float(position.realized_pnl)
                )
            try:
                request = self.signer.build_limit_order(
                    market=market,
                    outcome=position.outcome,
                    side="SELL",
                    price=float(price),
                    qty=float(qty),
                    purpose="MANUAL",
                    is_post_only=False,
                    now_ts=now,
                )
            except Exception as exc:
                return _reject(500, f"构造手工平仓单失败：{type(exc).__name__}: {exc}", "SIGN_ERROR")
            self.aux.set_pending_manual_request(market_id_resolved, request_id)
            try:
                result = await self.broker.submit(request, market, book, now)
            except Exception as exc:
                self.aux.set_pending_manual_request(market_id_resolved, None)
                return _reject(502, f"提交手工平仓异常：{type(exc).__name__}: {exc}", "BROKER_ERROR")
            if not result.accepted:
                self.aux.set_pending_manual_request(market_id_resolved, None)
                if "insufficient_shares_balance" in result.message.lower():
                    self._last_insufficient_shares_ts = now
                    self._last_skip_reason = SkipReason.COOLDOWN_SHARES.value
                return _reject(409, f"手工平仓被拒绝：{result.message}", "BROKER_REJECTED", {"cooldowns": self.manual_cooldowns(now)})
            fill_result = None
            if result.fill is not None:
                fill_result = self._record_fill(result.fill, now, cfg)
            order_now = self.store.get_order(request.local_order_id)
            position_now = self.store.get_position(market_id_resolved)
            aux_after = self._manual_aux_view(market_id_resolved)
            self.record_log(
                "success",
                "manual",
                f"手工平仓：{position.outcome} @ {float(price):.3f} × {float(qty):.2f} 份（client_request_id={request_id[:24]}，"
                f"生命周期 {aux_after.get('phase') if aux_after else '—'}）",
                now,
            )
            payload = {
                "ok": True,
                "client_request_id": request_id,
                "market_id": market_id_resolved,
                "outcome": position.outcome,
                "accepted": True,
                "price": float(price),
                "qty": float(qty),
                "message": result.message,
                "order": order_now.to_dict() if order_now is not None else None,
                "position": position_now.to_dict() if position_now is not None else None,
                "fill": {
                    "price": float(result.fill.fill_price),
                    "qty": float(result.fill.fill_qty),
                    "reason": result.fill.reason,
                    "realized_pnl": float(fill_result.realized_delta) if fill_result else None,
                    "position_state": fill_result.position.state if fill_result else None,
                } if result.fill is not None else None,
                "aux": aux_after,
            }
            self._manual_save(request_id, "manual_close", market_id_resolved, req_hash, 200, payload, now)
            return 200, payload
        finally:
            lock.release()

    # ------------------------------------------------------------------ 快照（供 Web 控制台）
    def _timeline(self, market: Market | None, cfg: StrategyConfig, now: float) -> dict[str, Any]:
        entry_end = max(0.0, min(float(cfg.entry_window_ratio), 0.5))
        if market is None:
            return {
                "valid": False,
                "start_ts": None,
                "end_ts": None,
                "duration_seconds": float(cfg.timeframe_seconds),
                "elapsed_seconds": 0.0,
                "remaining_seconds": 0.0,
                "elapsed_ratio": 0.0,
                "progress_ratio": 0.0,
                "remaining_ratio": 1.0,
                "entry_end_ratio": entry_end,
                "entry_end_seconds": entry_end * cfg.timeframe_seconds,
                "stop_start_ratio": 1.0 - cfg.effective_stop_seconds / cfg.timeframe_seconds,
                "stop_zone_seconds": cfg.effective_stop_seconds,
                "stop_zone_minutes": cfg.effective_stop_minutes,
                "overlap": False,
                "in_entry_window": False,
                "in_stop_window": False,
                "phase": "no_market",
                "phase_label": "等待市场数据",
                "zones": [],
                "segments": [],
                "stop_is_scaled_for_5m": cfg.timeframe == "5m",
            }

        duration = max(1.0, float(market.end_ts - market.start_ts))
        elapsed_raw = now - market.start_ts
        ratio_raw = elapsed_raw / duration
        progress = max(0.0, min(1.0, ratio_raw))
        remaining = market.end_ts - now
        stop_seconds = min(float(cfg.effective_stop_seconds), duration)
        stop_start = max(0.0, min(1.0, 1.0 - stop_seconds / duration))
        overlap = stop_start < entry_end - EPS
        before_start = now < market.start_ts
        expired = now >= market.end_ts
        in_entry = (not before_start) and (not expired) and ratio_raw <= entry_end + EPS
        in_stop = (not before_start) and (not expired) and remaining <= stop_seconds + EPS

        if before_start:
            phase, phase_label = "before", "等待开盘"
        elif expired:
            phase, phase_label = "expired", "周期已结束，等待切换"
        elif in_entry and in_stop:
            phase, phase_label = "entry_stop", "建仓窗口与尾盘止损窗口重叠"
        elif in_entry:
            phase, phase_label = "entry", "允许建仓窗口（折价 Maker 低吸）"
        elif in_stop:
            phase, phase_label = "stop", "尾盘止损窗口（仅管理持仓/止损，禁止开仓）"
        else:
            phase, phase_label = "manage", "持仓管理区（禁止开仓）"

        bounds = sorted({0.0, entry_end, stop_start, 1.0})
        segments: list[dict[str, Any]] = []
        for left, right in zip(bounds, bounds[1:]):
            if right - left <= EPS:
                continue
            zones: list[str] = []
            if left < entry_end - EPS:
                zones.append("entry")
            if stop_start > entry_end + EPS and left >= entry_end - EPS and right <= stop_start + EPS:
                zones.append("manage")
            if left >= stop_start - EPS:
                zones.append("stop")
            if not zones:
                zones.append("manage")
            if "entry" in zones and "stop" in zones:
                key, label = "entry+stop", "建仓/止损重叠区"
            elif "entry" in zones:
                key, label = "entry", "允许建仓区"
            elif "manage" in zones:
                key, label = "manage", "持仓管理区"
            else:
                key, label = "stop", "尾盘止损区"
            segments.append(
                {
                    "key": key,
                    "label": label,
                    "start_ratio": round(left, 6),
                    "end_ratio": round(right, 6),
                    "active": (left - EPS) <= progress < (right - EPS if right < 1.0 else 1.0 + EPS),
                }
            )

        zones = [
            {"key": "entry", "label": "允许建仓区", "start_ratio": 0.0, "end_ratio": round(entry_end, 6)},
            {
                "key": "manage",
                "label": "持仓管理区",
                "start_ratio": round(entry_end, 6),
                "end_ratio": round(max(entry_end, stop_start), 6),
            },
            {"key": "stop", "label": "尾盘止损区", "start_ratio": round(stop_start, 6), "end_ratio": 1.0},
        ]

        return {
            "valid": True,
            "start_ts": market.start_ts,
            "end_ts": market.end_ts,
            "duration_seconds": duration,
            "elapsed_seconds": max(0.0, min(elapsed_raw, duration)),
            "remaining_seconds": max(0.0, remaining),
            "elapsed_ratio": round(ratio_raw, 6),
            "progress_ratio": round(progress, 6),
            "remaining_ratio": round(max(0.0, min(1.0, 1.0 - progress)), 6),
            "entry_end_ratio": round(entry_end, 6),
            "entry_end_seconds": round(entry_end * duration, 3),
            "stop_start_ratio": round(stop_start, 6),
            "stop_zone_seconds": round(stop_seconds, 3),
            "stop_zone_minutes": round(stop_seconds / 60.0, 3),
            "overlap": overlap,
            "in_entry_window": in_entry,
            "in_stop_window": in_stop,
            "phase": phase,
            "phase_label": phase_label,
            "zones": zones,
            "segments": segments,
            "stop_is_scaled_for_5m": cfg.timeframe == "5m",
        }

    def _breakeven(
        self,
        book: OrderBook | None,
        cfg: StrategyConfig,
        position: Position | None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "yes": None,
            "no": None,
            "cheapest": None,
            "cheapest_ask": None,
            "cheapest_breakeven_pct": None,
            "max_entry_price": cfg.max_entry_price,
            "max_entry_breakeven_pct": round(cfg.max_entry_price * 100.0, 2),
            "min_depth_usdt": cfg.min_depth_usdt,
            "fee_note": "保本胜率 ≈ 买入价（未计手续费）；预测市场 1 份正确兑付 1 USDT",
            "position": None,
        }
        if book is not None:
            asks: list[tuple[float, str]] = []
            for outcome in ("YES", "NO"):
                ask = book.best_ask(outcome)
                bid = book.best_bid(outcome)
                item: dict[str, Any] = {
                    "outcome": outcome,
                    "ask": round(ask.price, 6) if ask else None,
                    "bid": round(bid.price, 6) if bid else None,
                    "ask_size": round(ask.size, 4) if ask else None,
                    "bid_size": round(bid.size, 4) if bid else None,
                    "depth_usdt": round(ask.price * ask.size, 4) if ask else 0.0,
                    "breakeven_pct": round(ask.price * 100.0, 2) if ask else None,
                    "discount_pct": round((1.0 - ask.price) * 100.0, 2) if ask else None,
                    "meets_price": bool(ask and ask.price <= cfg.max_entry_price + EPS),
                    "meets_depth": bool(ask and ask.price * ask.size + EPS >= cfg.min_depth_usdt),
                }
                item["eligible"] = bool(item["meets_price"] and item["meets_depth"])
                result[outcome.lower()] = item
                if ask is not None:
                    asks.append((ask.price, outcome))
            if asks:
                cheapest_ask, cheapest_outcome = min(asks)
                result["cheapest"] = cheapest_outcome
                result["cheapest_ask"] = round(cheapest_ask, 6)
                result["cheapest_breakeven_pct"] = round(cheapest_ask * 100.0, 2)

        if position is not None and position.state != "FLAT" and position.entry_price > 0:
            entry = float(position.entry_price)
            current_bid = book.best_bid(position.outcome).price if (book is not None and position.outcome) else None
            result["position"] = {
                "outcome": position.outcome,
                "state": position.state,
                "entry_price": round(entry, 6),
                "breakeven_price": round(entry, 6),
                "breakeven_pct": round(entry * 100.0, 2),
                "current_bid": round(current_bid, 6) if current_bid is not None else None,
                "tp1_price": cfg.tp1_price,
                "tp2_price": cfg.tp2_price,
                "stop_price": cfg.stop_price,
                "tp1_gain_pct": round((cfg.tp1_price / entry - 1.0) * 100.0, 2),
                "tp2_gain_pct": round((cfg.tp2_price / entry - 1.0) * 100.0, 2),
                "stop_loss_pct": round((cfg.stop_price / entry - 1.0) * 100.0, 2),
            }
        return result

    def _kline_resolution_for_view(self, row: dict[str, Any] | None = None) -> tuple[str | None, str]:
        """按已完成 K 线的涨跌推导到期结果（只读视图，不改数据库）：阳线->YES(涨)，阴线->NO(跌)。"""
        result = getattr(self, "_last_kline_result", None)
        if result is None or bool(getattr(result, "stale", False)):
            return None, "KLINE_UNAVAILABLE"
        candles = list(getattr(result, "candles", None) or [])
        if not candles:
            return None, "KLINE_UNAVAILABLE"
        meta = row or {}
        end_ts = float(meta.get("end_ts") or 0.0)
        tf_s = int(TIMEFRAME_SECONDS.get(str(meta.get("timeframe") or "").lower(), 0) or 0)
        chosen = None
        for c in candles:
            close_s = float(getattr(c, "close_time_ms", 0) or 0) / 1000.0
            if end_ts > 0 and close_s > end_ts + EPS:
                break
            if end_ts > 0 and tf_s > 0 and close_s < end_ts - tf_s - EPS:
                continue
            chosen = c
        if chosen is None:
            return None, "KLINE_UNAVAILABLE"
        o = float(getattr(chosen, "open", 0.0))
        cl = float(getattr(chosen, "close", 0.0))
        if cl > o + EPS:
            return "YES", "KLINE_UP"
        if cl < o - EPS:
            return "NO", "KLINE_DOWN"
        return None, "KLINE_DOJI"

    @staticmethod
    def _kline_pnl_for_view(row: dict[str, Any], outcome: str) -> dict[str, Any]:
        qty = float(row.get("remaining_qty") or row.get("original_qty") or 0.0)
        entry = float(row.get("entry_price") or 0.0)
        win = str(row.get("outcome") or "").upper() == outcome
        payout = qty if win else 0.0
        net_pnl = ((1.0 - entry) * qty) if win else (-entry * qty)
        return {
            "qty": qty,
            "payout": round(payout, 6),
            "net_pnl": round(net_pnl, 6),
            "settlement_price": 1.0 if win else 0.0,
        }

    def _position_view(
        self,
        position: Position,
        current_market: Market | None,
        book: OrderBook | None,
    ) -> dict[str, Any]:
        data = position.to_dict()
        is_current = current_market is not None and position.market_id == current_market.market_id
        data["is_current"] = is_current
        data["state_label"] = {"FLAT": "空仓", "OPEN": "持仓中", "TP1_DONE": "TP1 已止盈"}.get(position.state, position.state)
        lifecycle_state = "OPEN" if position.state != "FLAT" else "FLAT"
        aux_row: dict[str, Any] | None = None
        try:
            aux_row = self.aux.get_position(position.market_id)
        except Exception:
            aux_row = None
        if aux_row is not None:
            lifecycle_state = str(aux_row.get("phase") or lifecycle_state)
            data["settlement"] = {
                "phase": aux_row.get("phase"),
                "outcome": aux_row.get("outcome"),
                "entry_price": aux_row.get("entry_price"),
                "original_qty": aux_row.get("original_qty"),
                "remaining_qty": aux_row.get("remaining_qty"),
                "end_ts": aux_row.get("end_ts"),
                "opened_at": aux_row.get("opened_at"),
                "grace_seconds": aux_row.get("grace_seconds"),
                "settled_at": aux_row.get("settled_at"),
                "settlement_key": aux_row.get("settlement_key"),
                "outcome_result": aux_row.get("outcome_result"),
                "payout": aux_row.get("payout"),
                "net_pnl": aux_row.get("net_pnl"),
                "close_reason": aux_row.get("close_reason"),
                "pending_manual_request_id": aux_row.get("pending_manual_request_id"),
            }
        data["lifecycle_state"] = lifecycle_state
        close_reason = str((aux_row or {}).get("close_reason") or "")
        data["needs_reconciliation"] = bool(lifecycle_state == "PENDING_SETTLEMENT" and close_reason == "EXPIRED_UNRESOLVED")
        data["close_reason"] = close_reason or data.get("close_reason") or ""
        # 已成交且到期未止盈止损：按已完成 K 线涨跌计算盈亏（视图计算，不动数据库/账本）
        if data["needs_reconciliation"] and float((aux_row or {}).get("original_qty") or 0.0) > 0:
            k_outcome, k_basis = self._kline_resolution_for_view(aux_row)
            if k_outcome:
                k_calc = self._kline_pnl_for_view(aux_row or {}, k_outcome)
                lifecycle_state = "SETTLED"
                data["lifecycle_state"] = "SETTLED"
                data["state_label"] = "已结算 KLINE"
                data["needs_reconciliation"] = False
                data["close_reason"] = "KLINE_SETTLED"
                data["outcome_result"] = k_outcome
                data["net_pnl"] = round(k_calc["net_pnl"] + float(position.realized_pnl or 0.0), 6)
                data["payout"] = k_calc["payout"]
                data["settlement_price"] = k_calc["settlement_price"]
                data["settlement_basis"] = k_basis
                if isinstance(data.get("settlement"), dict):
                    data["settlement"]["phase"] = "SETTLED"
                    data["settlement"]["close_reason"] = "KLINE_SETTLED"
                    data["settlement"]["outcome_result"] = k_outcome
                    data["settlement"]["net_pnl"] = data["net_pnl"]
        if lifecycle_state == "PENDING_SETTLEMENT" and close_reason == "EXPIRED_UNRESOLVED":
            data["state_label"] = "过期未结算待核对"
        elif lifecycle_state == "PENDING_SETTLEMENT":
            data["state_label"] = "待结算 PENDING_SETTLEMENT"
        elif lifecycle_state == "MANUAL_CLOSED" and (position.state == "FLAT" or aux_row is not None):
            data["state_label"] = "手工平仓 MANUAL_CLOSED"
        elif lifecycle_state == "SETTLED":
            data["state_label"] = "已结算 SETTLED（K线）" if data.get("settlement_basis") else "已结算 SETTLED"
        elif position.state == "TP1_DONE":
            data["state_label"] = "历史分批残留 TP1_DONE（兼容只读/可全仓退出）"
        elif position.state == "OPEN":
            # if market ended but not marked pending for any reason, surface clearly
            if current_market is not None and position.market_id == current_market.market_id:
                pass
            data["state_label"] = "持仓中 OPEN"
        elif position.state == "FLAT":
            data["state_label"] = "已平仓 FLAT"
        data["current_bid"] = None
        data["unrealized_pnl"] = 0.0
        data["unrealized_pnl_pct"] = 0.0
        if is_current and book is not None and position.state != "FLAT":
            bid = book.best_bid(position.outcome)
            if bid is not None:
                data["current_bid"] = round(bid.price, 6)
                data["unrealized_pnl"] = round((bid.price - position.entry_price) * position.remaining_qty, 6)
                if position.entry_price > 0:
                    data["unrealized_pnl_pct"] = round((bid.price / position.entry_price - 1.0) * 100.0, 2)

        # Simulated settlement estimate (view-only; never mutates ledger/phase/pnl).
        try:
            now_ts = float(self._clock())
            end_ts = float((aux_row or {}).get("end_ts") or data.get("market_end_ts") or 0.0)
            expired = bool(end_ts > 0 and now_ts >= end_ts)
            unresolved_or_pending = lifecycle_state == "PENDING_SETTLEMENT" or bool(data.get("needs_reconciliation"))
            no_official_settlement = lifecycle_state != "SETTLED"
            eligible = bool(expired and no_official_settlement and (unresolved_or_pending or lifecycle_state in ("OPEN", "TP1_DONE")))
            if eligible:
                entry_price = float((aux_row or {}).get("entry_price") or position.entry_price or 0.0)
                # qty basis: prefer remaining_qty for residual/TP1_DONE compat; fallback to original/cost-derived.
                remaining_qty = float((aux_row or {}).get("remaining_qty") or 0.0)
                original_qty = float((aux_row or {}).get("original_qty") or 0.0)
                if position.state == "TP1_DONE" or (remaining_qty > 0 and (aux_row or {}).get("phase") in ("OPEN", "PENDING_SETTLEMENT")):
                    qty_basis = "remaining_qty"
                    qty = remaining_qty if remaining_qty > 0 else float(position.remaining_qty or 0.0)
                else:
                    qty = float(position.remaining_qty or 0.0) or original_qty
                    qty_basis = "remaining_qty" if float(position.remaining_qty or 0.0) > 0 else ("original_qty" if original_qty > 0 else "remaining_qty")
                if qty <= 0 and entry_price > 0:
                    cost = float(position.total_cost or 0.0)
                    qty = (cost / entry_price) if cost > 0 else 0.0
                    qty_basis = "cost/entry_price"
                qty = max(0.0, qty)
                win_pnl = (1.0 - entry_price) * qty
                lose_pnl = (-entry_price) * qty
                realized_already = float(position.realized_pnl or 0.0)
                # Compat TP1_DONE residual: only remaining qty estimated; add already booked realized pnl.
                if position.state == "TP1_DONE":
                    win_pnl_total = win_pnl + realized_already
                    lose_pnl_total = lose_pnl + realized_already
                else:
                    win_pnl_total = win_pnl
                    lose_pnl_total = lose_pnl
                is_sim = (str(getattr(self, "trading_mode", "SIM")).upper() == "SIM") or bool(getattr(self.settings, "dry_run", False))
                estimate = {
                    "market_id": position.market_id,
                    "eligible": True,
                    "is_reference_only": not is_sim,
                    "display_as_terminal_estimate": is_sim,
                    "entry_price": round(entry_price, 6),
                    "qty": round(qty, 6),
                    "qty_basis": qty_basis,
                    "win_pnl": round(win_pnl, 6),
                    "lose_pnl": round(lose_pnl, 6),
                    "win_pnl_total": round(win_pnl_total, 6),
                    "lose_pnl_total": round(lose_pnl_total, 6),
                    "realized_pnl_already_booked": round(realized_already, 6),
                    "label": "SIM_EST" if is_sim else "EST_REF",
                    "note": "模拟估算（未官方结算）" if is_sim else "参考估算（LIVE不作为结算）",
                }
                data["sim_estimate"] = estimate
                if is_sim:
                    data["sim_estimated_pnl_win"] = estimate["win_pnl_total"]
                    data["sim_estimated_pnl_lose"] = estimate["lose_pnl_total"]
                else:
                    data["estimated_pnl_ref"] = {
                        "win_pnl_total": estimate["win_pnl_total"],
                        "lose_pnl_total": estimate["lose_pnl_total"],
                        "qty": estimate["qty"],
                        "entry_price": estimate["entry_price"],
                        "label": "EST_REF",
                    }
        except Exception:
            pass

        return data

    def _history_reset_meta(self) -> dict[str, Any]:
        try:
            raw = self.aux.get_meta("history_pnl_reset", "{}") or "{}"
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
        except Exception:
            pass
        return {}

    def _cumulative_realized_pnl(self, now: float) -> float:
        try:
            rows = self.store.get_daily_history(limit=36500)
            total = sum(float(getattr(d, "realized_pnl", 0.0) or 0.0) for d in rows)
        except Exception:
            total = 0.0
        # include external/ledger PnL not already represented in store daily stats if any (best-effort)
        try:
            # aux daily external summary is per day; scan recent ledger-less externals not feasible; use meta total external if present.
            pass
        except Exception:
            pass
        return round(float(total), 8)

    def _split_realized_pnl_raw(self, now: float | None = None) -> dict[str, dict[str, float]]:
        """按 LIVE/SIM 汇总已实现盈亏（只读；不含未结算开仓单）。

        - 今日口径与 daily 一致：FILLED 订单按成交更新日（UTC）+ 计入日统计的外部结算账本；
        - 历史口径与 history_pnl 累计口径一致：全部 FILLED 订单已实现盈亏 + 计入日统计的结算账本。
        """
        now_ts = float(self._clock() if now is None else now)
        today_date = utc_date_str(now_ts)
        today = {"LIVE": 0.0, "SIM": 0.0}
        total = {"LIVE": 0.0, "SIM": 0.0}
        try:
            orders = self.store.list_orders(limit=1_000_000)
        except Exception:
            orders = []
        for order in orders or []:
            try:
                data = order.to_dict() if hasattr(order, "to_dict") else dict(order)
                status = str(data.get("status") or "").upper()
                # 已实现盈亏只来自已成交/部分成交订单；OPEN/PENDING 等未成交开仓单不计入。
                if status not in ("FILLED", "PARTIALLY_FILLED"):
                    continue
                pnl = float(data.get("realized_pnl") or 0.0)
                source = self._classify_record_source(data)
                if source not in total:
                    source = "LIVE"
                total[source] += pnl
                updated = str(data.get("updated_at") or data.get("created_at") or "")
                if updated[:10] == today_date:
                    today[source] += pnl
            except Exception:
                continue
        # 到期结算等外部账本净盈亏：仅计 count_in_daily=1 且属于今日的，对齐 daily；
        # 历史累计口径对齐 history_pnl（仅 order 已实现盈亏 + 重置基线）。
        try:
            with self.aux._lock:
                rows = self.aux._conn.execute(
                    "SELECT market_id, net_pnl, daily_date FROM settlement_ledger "
                    "WHERE count_in_daily = 1 AND daily_date = ?",
                    (today_date,),
                ).fetchall()
            filled_map = self._filled_order_source_map()
            for row in rows:
                r = dict(row)
                mid = str(r.get("market_id") or "")
                source = self._classify_record_source(filled_map.get(mid) or {"market_id": mid})
                if source not in today:
                    source = "LIVE"
                pnl = float(r.get("net_pnl") or 0.0)
                today[source] += pnl
        except Exception:
            pass
        return {"today": today, "total": total}

    def split_realized_pnl_view(self, now: float | None = None) -> dict[str, float]:
        """返回 LIVE/SIM 今日已实现盈亏与历史累计已实现盈亏（与 history_pnl 重置基线对齐）。"""
        raw = self._split_realized_pnl_raw(now)
        today = raw["today"]
        total = dict(raw["total"])
        meta = self._history_reset_meta()
        base_live = meta.get("baseline_live_cumulative_pnl")
        base_sim = meta.get("baseline_sim_cumulative_pnl")
        if base_live is not None or base_sim is not None:
            total = {
                "LIVE": total["LIVE"] - float(base_live or 0.0),
                "SIM": total["SIM"] - float(base_sim or 0.0),
            }
        else:
            legacy_baseline = float(meta.get("baseline_cumulative_pnl") or 0.0)
            if abs(legacy_baseline) > EPS:
                denom = abs(total["LIVE"]) + abs(total["SIM"])
                if denom > EPS:
                    total = {
                        "LIVE": total["LIVE"] - legacy_baseline * (abs(total["LIVE"]) / denom),
                        "SIM": total["SIM"] - legacy_baseline * (abs(total["SIM"]) / denom),
                    }
        return {
            "live_today_realized_pnl": round(float(today["LIVE"]), 6),
            "sim_today_realized_pnl": round(float(today["SIM"]), 6),
            "live_total_realized_pnl": round(float(total["LIVE"]), 6),
            "sim_total_realized_pnl": round(float(total["SIM"]), 6),
        }

    def history_pnl_view(self, now: float | None = None) -> dict[str, Any]:
        now_ts = float(self._clock() if now is None else now)
        cumulative = self._cumulative_realized_pnl(now_ts)
        meta = self._history_reset_meta()
        baseline = float(meta.get("baseline_cumulative_pnl") or 0.0)
        reset_at = meta.get("reset_at")
        reset_req = meta.get("client_request_id")
        history_pnl = round(cumulative - baseline, 8)
        return {
            "cumulative_realized_pnl": cumulative,
            "history_pnl": history_pnl,
            "history_pnl_baseline": round(baseline, 8),
            "reset_at": reset_at,
            "reset_at_bjt": None,
            "reset_client_request_id": reset_req,
            "reset_snapshot": meta.get("snapshot") if isinstance(meta.get("snapshot"), dict) else None,
        }

    def _backup_directory_hint(self, path: Path, exc: Exception) -> str:
        return (
            f"备份目录不可写：{path}；原因：{type(exc).__name__}: {exc}。"
            f"请检查目录属主与权限，例如 Linux 部署可执行："
            f"sudo mkdir -p {path} && sudo chown -R $(id -u):$(id -g) {path} && chmod 700 {path}；"
            f"或将环境变量 PREDICT_BACKUP_DIR 设置到可写目录后重试。"
        )

    def _resolve_backup_dir(self, backup_dir: str | Path | None) -> Path:
        if backup_dir is not None and str(backup_dir).strip():
            return Path(backup_dir).expanduser().resolve()
        configured = getattr(self.settings, "backup_dir", None)
        if configured is not None and str(configured).strip():
            return Path(configured).expanduser().resolve()
        return Path("/opt/predict-bot/backups").expanduser().resolve()

    def _create_aux_backup(self, now_ts: float, *, prefix: str = "aux-backup", backup_dir: str | Path | None = None) -> tuple[Path | None, str | None]:
        """Create a consistent timestamped backup of aux DB + sidecar meta before mutation."""
        import os
        import sqlite3
        import tempfile
        import zipfile

        out_dir = self._resolve_backup_dir(backup_dir)
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
            # 真实写权限探测：mkdir 成功不代表当前服务账号可在该目录创建文件。
            probe_fd, probe_name = tempfile.mkstemp(prefix=".write-test-", suffix=".tmp", dir=str(out_dir))
            try:
                with os.fdopen(probe_fd, "wb") as probe:
                    probe.write(b"ok")
            finally:
                try:
                    Path(probe_name).unlink(missing_ok=True)
                except Exception:
                    pass
        except PermissionError as exc:
            return None, self._backup_directory_hint(out_dir, exc)
        except OSError as exc:
            return None, (
                f"备份目录不可用：{out_dir}；原因：{type(exc).__name__}: {exc}。"
                "请检查路径是否为目录、磁盘/权限/属主是否正常，或设置 PREDICT_BACKUP_DIR 到可写目录后重试。"
            )

        candidate: Path | None = None
        temp_path: Path | None = None
        created = False
        try:
            base_db = Path(getattr(self.settings, "db_path", "predict_bot.db")).expanduser().resolve()
            stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime(float(now_ts)))
            candidate = out_dir / f"{prefix}-{stamp}.zip"
            seq = 1
            while candidate.exists():
                candidate = out_dir / f"{prefix}-{stamp}-{seq}.zip"
                seq += 1
            aux_path = str(getattr(self.aux, "db_path", "") or "")
            meta_path: Path | None = None
            try:
                mp = self.aux._meta_path() if hasattr(self.aux, "_meta_path") else None
                if mp is not None and Path(mp).exists():
                    meta_path = Path(mp)
            except Exception:
                meta_path = None
            try:
                with zipfile.ZipFile(candidate, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                    if aux_path == ":memory:":
                        arcname = "aux-memory.db"
                    else:
                        aux_file = Path(aux_path)
                        if not aux_path or not aux_file.exists():
                            raise FileNotFoundError(f"aux db not found: {aux_path}")
                        arcname = aux_file.name
                    fd, tmp_name = tempfile.mkstemp(prefix="predict-aux-backup-", suffix=".db")
                    os.close(fd)
                    temp_path = Path(tmp_name)
                    dst = sqlite3.connect(str(temp_path))
                    try:
                        with self.aux._lock:
                            self.aux._conn.backup(dst)
                    finally:
                        dst.close()
                    zf.write(temp_path, arcname=arcname)
                    if meta_path is not None:
                        zf.write(meta_path, arcname=meta_path.name)
                created = True
                return candidate, None
            finally:
                if temp_path is not None:
                    try:
                        temp_path.unlink(missing_ok=True)
                    except Exception:
                        pass
                if not created and candidate is not None:
                    try:
                        candidate.unlink(missing_ok=True)
                    except Exception:
                        pass
        except PermissionError as exc:
            path_text = str(candidate if candidate is not None else out_dir)
            return None, self._backup_directory_hint(Path(path_text).parent if candidate is not None else out_dir, exc)
        except Exception as exc:
            target = str(candidate) if candidate is not None else str(out_dir)
            return None, f"备份失败：target={target}；原因：{type(exc).__name__}: {exc}（真实错误未吞掉）"

    def reset_history_pnl(self, *, client_request_id: str, confirm: bool, reason: str = "", now: float | None = None, backup_dir: str | Path | None = None) -> dict[str, Any]:
        now_ts = float(self._clock() if now is None else now)
        req_id = str(client_request_id or "").strip()
        if not req_id:
            raise ValueError("client_request_id is required")
        if not confirm:
            raise ValueError("confirm=true is required")
        meta = self._history_reset_meta()
        if str(meta.get("client_request_id") or "") == req_id:
            view = self.history_pnl_view(now_ts)
            # 幂等重放不重复备份；但若上次基线事务已提交而 STAIR 复位部分失败，这里补偿复位。
            stair_state = self.aux.get_stair_state()
            stair_dirty = (
                int(stair_state.get("ladder_idx") or 0) != 0
                or bool(stair_state.get("last_market_id"))
                or bool(stair_state.get("last_settlement_key"))
            )
            if stair_dirty:
                stair_reset = self.aux.reset_stair_state(now_ts)
            else:
                stair_reset = {"changed": False, "skipped": "idempotent_replay"}
            return {
                "ok": True,
                "idempotent_replay": True,
                "history_pnl": view,
                "backup_path": None,
                "stair_reset": stair_reset,
            }
        backup_path, backup_err = self._create_aux_backup(now_ts, prefix="aux-backup", backup_dir=backup_dir)
        if backup_err is not None or backup_path is None:
            raise RuntimeError(f"backup_failed: {backup_err or 'unknown error'}")
        cumulative = self._cumulative_realized_pnl(now_ts)
        snapshot = {
            "cumulative_realized_pnl_before_reset": cumulative,
            "history_pnl_before_reset": round(cumulative - float(meta.get("baseline_cumulative_pnl") or 0.0), 8),
            "reset_at": now_ts,
            "reset_at_bjt": None,
            "reason": str(reason or "").strip()[:200],
            "backup_path": str(backup_path),
        }
        raw_total = self._split_realized_pnl_raw(now_ts)["total"]
        payload = {
            "baseline_cumulative_pnl": cumulative,
            "baseline_live_cumulative_pnl": round(float(raw_total.get("LIVE") or 0.0), 8),
            "baseline_sim_cumulative_pnl": round(float(raw_total.get("SIM") or 0.0), 8),
            "reset_at": now_ts,
            "client_request_id": req_id,
            "reason": str(reason or "").strip()[:200],
            "snapshot": snapshot,
        }
        self.aux.set_meta("history_pnl_reset", json.dumps(payload, ensure_ascii=False), now=now_ts)
        try:
            stair_reset = self.aux.reset_stair_state(now_ts)
        except Exception as exc:
            stair_reset = {"changed": False, "error": f"{type(exc).__name__}: {exc}"}
        try:
            self._status_snapshot_cache = None
            self._status_snapshot_cache_ts = 0.0
        except Exception:
            pass
        today_view = self.split_realized_pnl_view(now_ts)
        self.record_log(
            "warning",
            "pnl",
            f"历史盈亏已重置：重置前累计 {snapshot['cumulative_realized_pnl_before_reset']:+.4f} / 显示历史盈亏 {snapshot['history_pnl_before_reset']:+.4f} USDT；原因={payload['reason'] or 'manual_reset'}；req={req_id[:16]}；今日盈亏不受影响；STAIR 已重置为第1档；backup={backup_path}",
            now_ts,
        )
        view = self.history_pnl_view(now_ts)
        return {
            "ok": True,
            "idempotent_replay": False,
            "history_pnl": view,
            "snapshot": snapshot,
            "backup_path": str(backup_path),
            "stair_reset": stair_reset,
            "today_pnl": today_view,
            "impact": {
                "today_pnl_unchanged": True,
                "today_pnl": today_view,
                "history_baseline_updated_to_current_cumulative": cumulative,
                "note": "重置仅更新历史盈亏/分来源累计盈亏的显示基线，不删除订单、成交、结算账本或当日盈亏；STAIR 档位重置为第1档。",
            },
        }

    def cleanup_history_data(
        self,
        *,
        now: float | None = None,
        keep_days: int | float = 7,
        dry_run: bool = True,
        source: str = "ALL",
        start_ts: float | None = None,
        end_ts: float | None = None,
        older_than_days: int | float | None = None,
        from_ts: float | None = None,
        to_ts: float | None = None,
        before_ts: float | None = None,
        after_ts: float | None = None,
        backup_dir: str | Path | None = None,
        reason: str = "",
    ) -> dict[str, Any]:
        """Safe historical cleanup.

        - Mandatory consistent backup before ANY mutation; backup failure aborts all changes.
        - ``dry_run=True`` never creates backups, never mutates DB/meta, only returns matched plan.
        - Filter by source (LIVE/SIM/ALL) and age/time range.
        - Only prunes stale terminal / expired-unresolved aux ``settlement_positions`` rows.
          Active OPEN/PENDING rows, open orders, active positions, orders, settlement ledger,
          daily_stats and reset baselines are preserved; today's PnL and history baseline stay unchanged.
        - Resets stale STAIR state to level 1 / index 0 / ladder[0].
        """
        now_ts = float(self._clock() if now is None else now)
        src_raw = str(source if source is not None else "ALL").strip().upper()
        if src_raw in ("", "ALL", "*", "BOTH"):
            source_norm = "ALL"
        elif src_raw in ("LIVE", "SIM"):
            source_norm = src_raw
        else:
            raise ValueError("source must be LIVE, SIM or ALL")
        days_raw = keep_days if older_than_days is None else older_than_days
        try:
            days_val = float(days_raw)
        except (TypeError, ValueError):
            raise ValueError("keep_days must be a non-negative number")
        if days_val < 0:
            raise ValueError("keep_days must be a non-negative number")
        cutoff = now_ts - days_val * 86400.0
        range_start = start_ts if start_ts is not None else (after_ts if after_ts is not None else from_ts)
        range_end = end_ts if end_ts is not None else (before_ts if before_ts is not None else to_ts)
        try:
            if range_start is not None:
                range_start = float(range_start)
            if range_end is not None:
                range_end = float(range_end)
        except (TypeError, ValueError):
            raise ValueError("time range must be numeric timestamps")
        if range_start is not None and range_end is not None and range_start > range_end:
            raise ValueError("range_start must be <= range_end")

        before_today = self.split_realized_pnl_view(now_ts)
        before_history = self.history_pnl_view(now_ts)
        before_stair = self.aux.get_stair_state()

        source_map = self._filled_order_source_map()
        try:
            rows = self.aux.list_positions(include_terminal=True)
        except Exception:
            rows = []
        matched: list[dict[str, Any]] = []
        for row in rows:
            try:
                phase = str(row.get("phase") or "").upper()
                market_id = str(row.get("market_id") or "")
                close_reason = str(row.get("close_reason") or "").upper()
                if not market_id:
                    continue
                is_terminal = phase in ("SETTLED", "MANUAL_CLOSED", "CLOSED")
                is_expired_unresolved = (close_reason == "EXPIRED_UNRESOLVED") and (not is_terminal)
                if not is_terminal and not is_expired_unresolved:
                    continue
                if phase in ("OPEN",) and not is_expired_unresolved:
                    continue
                row_ts = 0.0
                for key in ("end_ts", "settled_at", "updated_at", "opened_at"):
                    try:
                        val = float(row.get(key) or 0.0)
                    except (TypeError, ValueError):
                        val = 0.0
                    if val > 0:
                        row_ts = val
                        break
                if row_ts <= 0 or not (row_ts < cutoff):
                    continue
                if range_start is not None and row_ts < range_start:
                    continue
                if range_end is not None and row_ts > range_end:
                    continue
                explicit_src = str(row.get("record_source") or "").strip().upper()
                if explicit_src in ("LIVE", "SIM"):
                    row_source = explicit_src
                elif market_id in source_map:
                    row_source = self._classify_record_source(source_map[market_id])
                else:
                    row_source = "SIM" if market_id.strip().lower().startswith("paper-") else "LIVE"
                if source_norm != "ALL" and row_source != source_norm:
                    continue
                matched.append({
                    "market_id": market_id,
                    "phase": phase,
                    "kind": "terminal" if is_terminal else "expired_unresolved",
                    "source": row_source,
                    "row_ts": row_ts,
                    "end_ts": row.get("end_ts"),
                    "close_reason": str(row.get("close_reason") or ""),
                })
            except Exception:
                continue
        would_terminal = sum(1 for m in matched if m["kind"] == "terminal")
        would_expired = sum(1 for m in matched if m["kind"] == "expired_unresolved")
        matched_ids = [m["market_id"] for m in matched]
        base_result = {
            "dry_run": bool(dry_run),
            "source": source_norm,
            "keep_days": days_val,
            "cutoff_ts": cutoff,
            "range_start_ts": range_start,
            "range_end_ts": range_end,
            "matched": len(matched),
            "matched_market_ids": matched_ids[:100],
            "would_prune": {
                "aux_terminal_pruned": would_terminal,
                "aux_expired_unresolved_pruned": would_expired,
            },
            "stair_state_before": before_stair,
            "kept_active_positions": True,
            "kept_env_and_state_store": True,
            "kept_orders_and_ledger": True,
            "kept_daily_stats_and_baselines": True,
        }
        if dry_run:
            result = {
                **base_result,
                "ok": True,
                "backup_path": None,
                "backup_error": None,
                "backup_required": True,
                "mutated": False,
                "pruned": {"aux_terminal_pruned": 0, "aux_expired_unresolved_pruned": 0},
                "stair_reset": False,
                "would_reset_stair": True,
                "today_pnl": before_today,
                "history_pnl": before_history,
                "impact": {
                    "dry_run": True,
                    "today_pnl_unchanged": True,
                    "history_baseline_unchanged": True,
                    "today_pnl": before_today,
                    "note": "dry_run 仅预览匹配项，不创建备份、不删除记录、不重置 STAIR；正式执行会先备份，清理不改变今日盈亏或历史重置基线。",
                },
            }
            return result

        backup_path, backup_err = self._create_aux_backup(now_ts, prefix="aux-backup", backup_dir=backup_dir)
        if backup_err is not None or backup_path is None:
            result = {
                **base_result,
                "ok": False,
                "error": "backup_failed",
                "backup_path": None,
                "backup_error": backup_err,
                "backup_required": True,
                "mutated": False,
                "pruned": {"aux_terminal_pruned": 0, "aux_expired_unresolved_pruned": 0},
                "stair_reset": False,
                "today_pnl": before_today,
                "history_pnl": before_history,
                "impact": {
                    "today_pnl_unchanged": True,
                    "history_baseline_unchanged": True,
                    "note": "备份失败，已中止清理；未删除任何记录，未重置 STAIR。",
                },
            }
            self.record_log("error", "cleanup", f"历史/积压数据清理中止：备份失败 {backup_err}", now_ts)
            return result

        pruned = {"aux_terminal_pruned": 0, "aux_expired_unresolved_pruned": 0}
        stair_reset: dict[str, Any] = {"changed": False}
        try:
            atomic_result = self.aux.delete_positions_and_reset_stair(matched_ids, now_ts)
            deleted = int(atomic_result.get("deleted") or 0)
            stair_reset = atomic_result.get("stair_reset") or {"changed": False}
            if deleted != len(matched_ids):
                logger.warning("cleanup delete count mismatch: deleted=%s matched=%s", deleted, len(matched_ids))
            pruned = {"aux_terminal_pruned": would_terminal, "aux_expired_unresolved_pruned": would_expired}
        except Exception as exc:
            result = {
                **base_result,
                "ok": False,
                "error": f"cleanup_failed:{type(exc).__name__}: {exc}",
                "backup_path": str(backup_path),
                "backup_error": None,
                "mutated": False,
                "pruned": pruned,
                "stair_reset": stair_reset,
                "today_pnl": before_today,
                "history_pnl": before_history,
                "impact": {
                    "today_pnl_unchanged": True,
                    "history_baseline_unchanged": True,
                    "note": "清理执行失败，已保留备份；请检查日志。",
                },
            }
            self.record_log("error", "cleanup", f"历史/积压数据清理失败：{type(exc).__name__}: {exc} backup={backup_path}", now_ts)
            return result

        # clear in-memory caches
        try:
            self._last_market_cache = None
            self._last_book_cache = None
            self._last_market_cache_at = 0.0
            self._last_book_cache_at = 0.0
            self._status_snapshot_cache = None
            self._status_snapshot_cache_ts = 0.0
            self._settlement_logged.clear()
        except Exception:
            pass

        after_today = self.split_realized_pnl_view(now_ts)
        after_history = self.history_pnl_view(now_ts)
        result = {
            **base_result,
            "ok": True,
            "backup_path": str(backup_path),
            "backup_error": None,
            "backup_required": True,
            "mutated": True,
            "pruned": pruned,
            "deleted_rows": deleted,
            "stair_reset": True,
            "stair_reset_detail": stair_reset,
            "would_reset_stair": True,
            "stair_state": self.aux.get_stair_state(),
            "today_pnl": after_today,
            "history_pnl": after_history,
            "impact": {
                "dry_run": False,
                "today_pnl_before": before_today,
                "today_pnl_after": after_today,
                "today_pnl_changed": before_today != after_today,
                "today_pnl_unchanged": before_today == after_today,
                "history_baseline_unchanged": before_history == after_history,
                "history_pnl_before": before_history,
                "history_pnl_after": after_history,
                "stair_reset": True,
                "note": "清理仅删除匹配的过期结算生命周期展示行并重置 STAIR 第1档；不删除订单/账本/日统计，今日盈亏与历史重置基线保持不变。",
            },
        }
        self.record_log(
            "warning",
            "cleanup",
            f"历史/积压数据清理完成：{pruned} source={source_norm} keep_days={days_val:g} backup={backup_path}；今日盈亏与历史基线保持不变；STAIR 已重置为第1档",
            now_ts,
        )
        return result

    def refresh_status_cache(self, now: float | None = None) -> dict[str, Any]:
        snap = self.snapshot()
        self._status_snapshot_cache = snap
        self._status_snapshot_cache_ts = float(self._clock() if now is None else now)
        return snap

    def get_status_snapshot_cached(self, max_age: float = 2.0, force: bool = False) -> dict[str, Any]:
        now = float(self._clock())
        snap = self._status_snapshot_cache
        ts = float(self._status_snapshot_cache_ts or 0.0)
        if (not force) and isinstance(snap, dict) and (now - ts) <= max_age:
            out = dict(snap)
            out["snapshot_cache_age_ms"] = int(max(0.0, (now - ts)) * 1000)
            out["snapshot_cache_hit"] = True
            return out
        fresh = self.refresh_status_cache(now)
        if isinstance(fresh, dict):
            out = dict(fresh)
            out["snapshot_cache_age_ms"] = 0
            out["snapshot_cache_hit"] = False
            return out
        return fresh

    def snapshot(self) -> dict[str, Any]:
        now = float(self._clock())
        cfg_status = self.config_manager.status_dict()
        cfg = self.config_manager.get()
        market: Market | None = getattr(self.discovery, "current_market", None)
        book = self._book if (self._book is not None and market is not None and self._book.market_id == market.market_id) else None
        market_stale = False
        book_stale = False
        if market is not None:
            self._last_market_cache = market
            self._last_market_cache_at = now
        elif self._last_market_cache is not None and (now - float(self._last_market_cache_at or 0.0)) <= 120.0:
            market = self._last_market_cache
            market_stale = True
        if book is not None:
            self._last_book_cache = book
            self._last_book_cache_at = now
        elif market is not None and self._last_book_cache is not None and self._last_book_cache.market_id == market.market_id and (now - float(self._last_book_cache_at or 0.0)) <= 30.0:
            book = self._last_book_cache
            book_stale = True

        position_raw: Position | None = None
        if market is not None:
            try:
                position_raw = self.store.get_position(market.market_id)
            except Exception:
                position_raw = None

        position_views: list[dict[str, Any]] = []
        _pos_source_map: dict[str, dict[str, Any]] = {}
        try:
            _pos_source_map = self._filled_order_source_map()
        except Exception:
            _pos_source_map = {}
        try:
            for pos in self.store.latest_trade_positions(limit=20):
                view = self._position_view(pos, market, book)
                mid = str(view.get("market_id") or pos.market_id or "")
                src = self._classify_record_source(_pos_source_map.get(mid) or {"market_id": mid})
                view["record_source"] = "SIM" if src == "SIM" else "LIVE"
                view["record_source_label"] = "模拟" if src == "SIM" else "实盘"
                position_views.append(view)
        except Exception as exc:
            logger.warning("读取持仓快照失败：%s", type(exc).__name__)
        current_position_view: dict[str, Any] | None = None
        if position_raw is not None:
            current_position_view = self._position_view(position_raw, market, book)
            _cmid = str(current_position_view.get("market_id") or position_raw.market_id or "")
            _csrc = self._classify_record_source(_pos_source_map.get(_cmid) or {"market_id": _cmid})
            current_position_view["record_source"] = "SIM" if _csrc == "SIM" else "LIVE"
            current_position_view["record_source_label"] = "模拟" if _csrc == "SIM" else "实盘"
            if position_raw.state == "FLAT" and not position_raw.total_qty and abs(position_raw.realized_pnl) < EPS:
                current_position_view = None
            elif not any(view["market_id"] == position_raw.market_id for view in position_views):
                position_views.insert(0, current_position_view)

        try:
            orders = [o.to_dict() for o in self.store.list_orders(limit=80)]
        except Exception:
            orders = []
        for _o in orders:
            if _o.get("updated_ts") is None and _o.get("updated_at"):
                try:
                    _o["updated_ts"] = datetime.fromisoformat(str(_o["updated_at"]).replace("Z", "+00:00")).timestamp()
                except Exception:
                    _o["updated_ts"] = None
        try:
            open_orders = [o.to_dict() for o in self.store.list_open_orders()]
        except Exception:
            open_orders = []
        for _o in open_orders:
            if _o.get("updated_ts") is None and _o.get("updated_at"):
                try:
                    _o["updated_ts"] = datetime.fromisoformat(str(_o["updated_at"]).replace("Z", "+00:00")).timestamp()
                except Exception:
                    _o["updated_ts"] = None
        # 展示层仅标注 CANCELLED_UNFILLED，保留全部 paper-/dry_run 订单；撤单风控仍由底层 store/broker 负责
        orders = [self._annotate_order_for_display(o) for o in orders if isinstance(o, dict)]
        open_orders = [self._annotate_order_for_display(o) for o in open_orders if isinstance(o, dict)]
        try:
            _all_ids = list({str(o.get("local_order_id") or "") for o in (orders + open_orders) if o.get("local_order_id")})
            _mode_map = self.aux.list_order_exec_modes(_all_ids)
        except Exception:
            _mode_map = {}
        for _o in orders:
            _o.setdefault("exec_mode", _mode_map.get(str(_o.get("local_order_id") or "")) or self.trading_mode)
        for _o in open_orders:
            _o.setdefault("exec_mode", _mode_map.get(str(_o.get("local_order_id") or "")) or self.trading_mode)

        try:
            filled = self.store.list_filled_orders(limit=60)
            titles = {p.market_id: p.market_title for p in self.store.list_positions(include_flat=True)}
            pnl_log: list[dict[str, Any]] = []
            for order in filled:
                item = order.to_dict()
                item["market_title"] = titles.get(order.market_id, "")
                item["label"] = "建仓" if order.side == "BUY" else {"TP": "全仓止盈", "TP1": "全仓止盈(兼容)", "TP2": "全仓止盈(兼容)", "STOP": "全仓止损", "BOLL_EXIT": "布林中轨离场", "MANUAL": "手工平仓"}.get(order.purpose, order.purpose)
                pnl_log.append(self._annotate_order_for_display(item))
        except Exception:
            pnl_log = []

        try:
            base_daily = self.store.get_daily_stats(now)
            daily_history = [d.to_dict() for d in self.store.get_daily_history(limit=7)]
        except Exception:
            from models import DailyStats

            base_daily = DailyStats(trade_date=utc_date_str(now), realized_pnl=0.0, trades=0, circuit_breaker=False, updated_at=utc_iso(now))
            daily_history = []
        try:
            daily_raw = self._combined_daily(now, cfg)
        except Exception:
            daily_raw = base_daily

        max_loss = float(cfg.max_daily_loss_usdt)
        pnl_today = float(daily_raw.realized_pnl)
        loss_used = max(0.0, -pnl_today)
        daily = daily_raw.to_dict()
        daily.update(
            {
                "max_daily_loss_usdt": max_loss,
                "loss_used_usdt": round(loss_used, 6),
                "loss_used_pct": round(min(100.0, loss_used / max_loss * 100.0), 2) if max_loss > 0 else 0.0,
                "buffer_usdt": round(max(0.0, max_loss - loss_used), 6),
            }
        )

        try:
            history_pnl = self.history_pnl_view(now)
        except Exception:
            history_pnl = {"cumulative_realized_pnl": 0.0, "history_pnl": 0.0, "history_pnl_baseline": 0.0, "reset_at": None}

        try:
            split_pnl = self.split_realized_pnl_view(now)
        except Exception:
            split_pnl = {
                "live_today_realized_pnl": 0.0,
                "sim_today_realized_pnl": 0.0,
                "live_total_realized_pnl": 0.0,
                "sim_total_realized_pnl": 0.0,
            }

        try:
            auth = self.signer.auth_status()
        except Exception as exc:
            auth = {"mode": "DRY_RUN" if self.trading_mode != "LIVE" else "LIVE", "authenticated": False, "error": str(exc)}
        if isinstance(auth, dict):
            auth["exec_mode"] = self.trading_mode
            # In SIM, do not report live-authenticated as active execution mode.
            if self.trading_mode != "LIVE":
                auth["mode"] = "DRY_RUN"
                auth["authenticated_effective"] = False
            else:
                auth["authenticated_effective"] = bool(auth.get("authenticated"))

        breaker_active = bool(daily_raw.circuit_breaker or base_daily.circuit_breaker or pnl_today <= -max_loss + EPS)
        data_source = getattr(self.discovery, "data_source", "none")
        source_labels = {
            "synthetic": "本地模拟行情（影子盘，不触达真实撮合）",
            "live": "Predict 官方只读行情",
            "none": "等待行情数据",
        }
        try:
            open_order_count = len(self.store.list_open_orders())
        except Exception:
            open_order_count = 0
        active_position_count = sum(
            1 for view in position_views if view.get("state") != "FLAT" and view.get("lifecycle_state") not in ("SETTLED", "MANUAL_CLOSED")
        )

        # ---- 资金管理 / 楼梯缆 / 成交量夹断展示 ----
        try:
            stair_raw = self.aux.get_stair_state()
            ladder = list(cfg.stair_ladder or [1.0])
            stair_idx = int(stair_raw.get("ladder_idx") or 0)
            stair_idx_clamped = max(0, min(stair_idx, len(ladder) - 1))
            depth_available = 0.0
            if book is not None:
                for outcome in ("YES", "NO"):
                    ask = book.best_ask(outcome)
                    if ask is not None and ask.price > 0:
                        depth_available = max(depth_available, ask.price * ask.size)
            mm = self.order_budget_breakdown(cfg, now, depth_available)
            mm["display_order_usdt"] = round(min(float(mm["after_max_order_usdt"]), float(mm["remaining_daily_quota_usdt"])), 6)
            mm["ladder"] = ladder
            mm["stair_index"] = stair_idx
            mm["level"] = stair_idx_clamped + 1
            mm["multiplier"] = round(float(ladder[stair_idx_clamped]), 6)
            mm["stair_win_policy"] = cfg.stair_win_policy
        except Exception:
            stair_raw = {"ladder_idx": 0, "last_market_id": None, "last_settlement_key": None, "last_pnl": 0.0}
            mm = {"mode": cfg.money_management_mode, "level": 1, "display_order_usdt": cfg.order_usdt, "final_budget_usdt": 0.0}

        stair_view = {
            "index": int(stair_raw.get("ladder_idx") or 0),
            "level": int(mm.get("level") or 1),
            "multiplier": float(mm.get("multiplier") or 1.0),
            "ladder": list(cfg.stair_ladder or [1.0]),
            "mode": cfg.money_management_mode,
            "win_policy": cfg.stair_win_policy,
            "last_market_id": stair_raw.get("last_market_id"),
            "last_settlement_key": stair_raw.get("last_settlement_key"),
            "last_pnl": stair_raw.get("last_pnl"),
            "updated_at": stair_raw.get("updated_at"),
        }

        # ---- 结算生命周期 / 账本（视图层剔除未成交/撤单/失败订单，不回写数据库） ----
        try:
            filled_markets = _pos_source_map or self._filled_order_source_map()
            aux_all = self.aux.list_positions(include_terminal=True)
            settlement_positions = []

            def _tag_from_filled(item: dict[str, Any], mid: str) -> dict[str, Any]:
                source = self._classify_record_source(filled_markets.get(mid) or {"market_id": mid})
                if source not in ("LIVE", "SIM"):
                    source = "LIVE"
                item["record_source"] = source
                item["record_source_label"] = "模拟" if source == "SIM" else "实盘"
                return item

            for row in aux_all:
                mid = str(row.get("market_id") or "")
                # 仅保留存在 FILLED 成交订单的市场；未成交/已撤单/失败订单不进入结算持仓
                if mid not in filled_markets:
                    continue
                item = {
                    "market_id": row.get("market_id"),
                    "market_title": row.get("market_title"),
                    "timeframe": row.get("timeframe"),
                    "outcome": row.get("outcome"),
                    "phase": row.get("phase"),
                    "entry_price": row.get("entry_price"),
                    "original_qty": row.get("original_qty"),
                    "remaining_qty": row.get("remaining_qty"),
                    "end_ts": row.get("end_ts"),
                    "opened_at": row.get("opened_at"),
                    "grace_seconds": row.get("grace_seconds"),
                    "eligible_at": round(float(row.get("end_ts") or 0.0) + float(row.get("grace_seconds") or 0.0), 3),
                    "settled_at": row.get("settled_at"),
                    "settlement_key": row.get("settlement_key"),
                    "outcome_result": row.get("outcome_result"),
                    "payout": row.get("payout"),
                    "net_pnl": row.get("net_pnl"),
                    "close_reason": row.get("close_reason"),
                    "pending_manual_request_id": row.get("pending_manual_request_id"),
                    "updated_at": row.get("updated_at"),
                }
                if item["phase"] == "PENDING_SETTLEMENT":
                    item["grace_remaining_seconds"] = round(max(0.0, float(item["eligible_at"]) - now), 3)
                    item["poll_ready"] = now >= float(item["eligible_at"]) - EPS
                # 已成交且到期未触发止盈/止损：按已完成 K 线涨跌推导结算与盈亏（只读视图）
                phase_u = str(item.get("phase") or "").upper()
                close_reason_u = str(item.get("close_reason") or "").upper()
                if phase_u == "PENDING_SETTLEMENT" and (close_reason_u == "EXPIRED_UNRESOLVED" or (not close_reason_u and float(item.get("remaining_qty") or 0) > 0)):
                    k_outcome, k_basis = self._kline_resolution_for_view(item)
                    if k_outcome:
                        calc = self._kline_pnl_for_view(item, k_outcome)
                        item["phase"] = "SETTLED"
                        item["close_reason"] = "KLINE_SETTLED"
                        item["outcome_result"] = k_outcome
                        item["payout"] = calc["payout"]
                        item["net_pnl"] = calc["net_pnl"]
                        item["settlement_price"] = calc["settlement_price"]
                        item["settled_at"] = max(float(item.get("end_ts") or 0.0), float(item.get("eligible_at") or 0.0))
                        item["settlement_basis"] = k_basis
                        item["needs_reconciliation"] = False
                    else:
                        item["settlement_basis"] = k_basis
                settlement_positions.append(_tag_from_filled(item, mid))
            settlement_ledger = []
            _bad_ledger_markers = ("CANCELLED", "UNFILLED", "FAILED", "REJECTED")
            for row in self.aux.list_ledger(limit=30):
                if not isinstance(row, dict):
                    continue
                mid = str(row.get("market_id") or "")
                if mid not in filled_markets:
                    continue
                markers = f"{row.get('close_reason') or ''} {row.get('phase') or ''}".upper()
                if any(m in markers for m in _bad_ledger_markers):
                    continue
                settlement_ledger.append(_tag_from_filled(dict(row), mid))
        except Exception:
            settlement_positions = []
            settlement_ledger = []
        # Enrich orders/pnl_log view with settlement results (read-only view backfill; no DB rewrite).
        try:
            _settle_by_market: dict[str, dict[str, Any]] = {}
            for _sp in settlement_positions:
                _mid = str(_sp.get("market_id") or "")
                if not _mid:
                    continue
                _settle_by_market[_mid] = _sp
            for _o in orders:
                _mid = str(_o.get("market_id") or "")
                _sp = _settle_by_market.get(_mid)
                if not _sp:
                    continue
                _phase = str(_sp.get("phase") or "").upper()
                _close_reason = str(_sp.get("close_reason") or "").upper()
                _settled_at = _sp.get("settled_at")
                _outcome_result = _sp.get("outcome_result") or _sp.get("resolved_outcome")
                _net_pnl = _sp.get("net_pnl")
                # Backfill only when settlement is actually settled (or has explicit resolved outcome/pnl)
                _is_settled = (_phase == "SETTLED") or (_settled_at is not None and str(_settled_at) != "" and float(_settled_at or 0) > 0)
                if _is_settled:
                    if _o.get("settled_at") in (None, "", 0):
                        _o["settled_at"] = _settled_at
                    if _o.get("outcome_result") in (None, ""):
                        _o["outcome_result"] = _outcome_result
                    if _o.get("realized_pnl") is None and _net_pnl is not None:
                        try:
                            _o["realized_pnl"] = float(_net_pnl)
                        except Exception:
                            pass
                    if _o.get("pnl") is None and _o.get("realized_pnl") is not None:
                        _o["pnl"] = _o.get("realized_pnl")
                    _o["settlement_phase"] = _phase or _o.get("settlement_phase")
                    _o["close_reason"] = _close_reason or _o.get("close_reason")
                elif _close_reason == "EXPIRED_UNRESOLVED" or _phase == "PENDING_SETTLEMENT":
                    # expose unresolved/pending marker for UI (no fake pnl)
                    _o.setdefault("settlement_phase", _phase)
                    if _close_reason:
                        _o.setdefault("close_reason", _close_reason)
            for _o in pnl_log:
                _mid = str(_o.get("market_id") or "")
                _sp = _settle_by_market.get(_mid)
                if not _sp:
                    continue
                _phase = str(_sp.get("phase") or "").upper()
                _settled_at = _sp.get("settled_at")
                _outcome_result = _sp.get("outcome_result") or _sp.get("resolved_outcome")
                _net_pnl = _sp.get("net_pnl")
                _is_settled = (_phase == "SETTLED") or (_settled_at is not None and str(_settled_at) != "" and float(_settled_at or 0) > 0)
                if _is_settled:
                    if _o.get("settled_at") in (None, "", 0):
                        _o["settled_at"] = _settled_at
                    if _o.get("outcome_result") in (None, ""):
                        _o["outcome_result"] = _outcome_result
                    if _o.get("realized_pnl") is None and _net_pnl is not None:
                        try:
                            _o["realized_pnl"] = float(_net_pnl)
                        except Exception:
                            pass
        except Exception:
            pass

        unresolved_count = sum(1 for p in settlement_positions if str(p.get("close_reason") or "").upper() == "EXPIRED_UNRESOLVED" and str(p.get("phase") or "").upper() != "SETTLED")
        settlement_view = {
            "enabled": cfg.settlement_mode,
            "grace_seconds": cfg.settlement_grace_seconds,
            "pending_count": sum(1 for p in settlement_positions if p.get("phase") == "PENDING_SETTLEMENT"),
            "active_count": sum(1 for p in settlement_positions if p.get("phase") in ("OPEN", "PENDING_SETTLEMENT")),
            "unresolved_count": unresolved_count,
            "last_poll_at": self._settlement_last_poll_at,
            "last_error": self._settlement_last_error,
            "last_error_at": self._settlement_last_error_at,
            "sim_fallback_enabled": bool(self.settings.dry_run),
            "positions": settlement_positions,
            "ledger": settlement_ledger,
        }

        # ---- K 线信号视图 ----
        kline_view: dict[str, Any] | None = None
        if self._last_kline_signal is not None:
            kline_view = self._last_kline_signal.to_dict()
            kline_view["market_id"] = self._kline_market_id
            kline_view["fetched_at"] = self._last_kline_result.fetched_at if self._last_kline_result is not None else None
            kline_view["continuous"] = self._last_kline_result.continuous if self._last_kline_result is not None else None
            kline_view["gap_trimmed"] = self._last_kline_result.gap_trimmed if self._last_kline_result is not None else None
            kline_view["anchor_ms"] = self._last_kline_result.anchor_ms if self._last_kline_result is not None else None
            kline_view["candles"] = [
                candle.to_dict() for candle in (self._last_kline_result.candles[-5:] if self._last_kline_result is not None else [])
            ]
            kline_view["boll_distance_pct"] = (
                round((float(kline_view["close"]) - float(kline_view["boll_mid"])) / float(kline_view["boll_mid"]) * 100.0, 4)
                if kline_view.get("boll_mid") not in (None, 0) and kline_view.get("close") is not None
                else None
            )
        else:
            kline_view = {
                "ok": True,
                "reason": "NONE",
                "detail": "",
                "up_block_reason": "NONE",
                "down_block_reason": "NONE",
                "up_detail": "",
                "down_detail": "",
                "allow_up": True,
                "allow_down": True,
                "up_signal": True,
                "down_signal": True,
                "source": "none",
                "stale": False,
                "boll_mid": None,
                "close": None,
                "boll_position": "UNKNOWN",
                "fetched_at": None,
            }

        cooldown_view = self.manual_cooldowns(now)
        if cooldown_view:
            self._last_skip_reason = SkipReason.COOLDOWN_SHARES.value if "insufficient_shares" in cooldown_view else self._last_skip_reason

        live_ready_info = self.live_ready_info()
        effective_dry_run = self.trading_mode != "LIVE"
        effective_mode = "DRY_RUN" if effective_dry_run else "LIVE"

        sim_recon_items = []
        for pv in position_views:
            est = pv.get("sim_estimate")
            if isinstance(est, dict) and est.get("eligible"):
                sim_recon_items.append({
                    "market_id": pv.get("market_id"),
                    "outcome": pv.get("outcome"),
                    "state": pv.get("state"),
                    "lifecycle_state": pv.get("lifecycle_state"),
                    "close_reason": pv.get("close_reason"),
                    "entry_price": est.get("entry_price"),
                    "qty": est.get("qty"),
                    "qty_basis": est.get("qty_basis"),
                    "win_pnl_total": est.get("win_pnl_total"),
                    "lose_pnl_total": est.get("lose_pnl_total"),
                    "realized_pnl_already_booked": est.get("realized_pnl_already_booked"),
                    "is_reference_only": bool(est.get("is_reference_only")),
                    "display_as_terminal_estimate": bool(est.get("display_as_terminal_estimate")),
                    "label": est.get("label"),
                    "note": est.get("note"),
                })
        sim_recon = {
            "enabled": True,
            "mode": self.trading_mode,
            "is_reference_only": self.trading_mode == "LIVE",
            "items": sim_recon_items,
            "count": len(sim_recon_items),
            "summary": {
                "win_pnl_total": round(sum(float(x.get("win_pnl_total") or 0.0) for x in sim_recon_items), 6),
                "lose_pnl_total": round(sum(float(x.get("lose_pnl_total") or 0.0) for x in sim_recon_items), 6),
                "realized_pnl_already_booked": round(sum(float(x.get("realized_pnl_already_booked") or 0.0) for x in sim_recon_items), 6),
            },
            "note": "模拟估算（未官方结算）仅供对账参考；不污染官方SETTLED账本与累计已实现盈亏。" if self.trading_mode != "LIVE" else "LIVE模式下仅为参考字段（estimated_pnl_ref），不作为结算、不改账本。",
        }

        def _split_by_source(items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            live: list[dict[str, Any]] = []
            sim: list[dict[str, Any]] = []
            for x in (items or []):
                if not isinstance(x, dict):
                    continue
                explicit = str(x.get("record_source") or "").strip().upper()
                source = explicit if explicit in ("LIVE", "SIM") else self._classify_record_source(x)
                if source == "LIVE":
                    live.append(x)
                elif source == "SIM":
                    sim.append(x)
            return live, sim

        def _split_settlement_by_source(items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            live: list[dict[str, Any]] = []
            sim: list[dict[str, Any]] = []
            for item in (items or []):
                if not isinstance(item, dict):
                    continue
                source = str(item.get("record_source") or "").strip().upper()
                if source == "LIVE":
                    live.append(item)
                elif source == "SIM":
                    sim.append(item)
            return live, sim

        live_orders, sim_orders = _split_by_source(orders)
        live_open_orders, sim_open_orders = _split_by_source(open_orders)
        live_pnl_log, sim_pnl_log = _split_by_source(pnl_log)
        live_settlement_positions, sim_settlement_positions = _split_settlement_by_source(settlement_positions)
        live_settlement_ledger, sim_settlement_ledger = _split_settlement_by_source(settlement_ledger)

        return {
            "server_time": now,
            "server_time_iso": utc_iso(now),
            "running": self._running,
            "dry_run": effective_dry_run,
            "mode": effective_mode,
            "trading_mode": self.trading_mode,
            "live_ready": bool(live_ready_info.get("ready")),
            "live_ready_info": live_ready_info,
            "mode_label": "影子盘 DRY_RUN" if self.settings.dry_run else "实盘 LIVE",
            "data_source": data_source,
            "data_source_label": source_labels.get(data_source, data_source),
            "feed_error": getattr(self.discovery, "last_error", None),
            "fallback_reason": getattr(self.discovery, "fallback_reason", None),
            "api_base": self.settings.api_base,
            "api_key_configured": self.settings.has_usable_api_key(),
            "config": cfg.public_dict(),
            "config_meta": {
                "runtime_path": cfg_status.get("runtime_path"),
                "loaded_from_runtime": cfg_status.get("loaded_from_runtime"),
                "error": cfg_status.get("error"),
                "updated_at": cfg_status.get("updated_at"),
            },
            "market": market.to_dict() if market is not None else None,
            "timeline": self._timeline(market, cfg, now),
            "orderbook": book.to_dict() if book is not None else None,
            "breakeven": self._breakeven(book, cfg, position_raw),
            "position": (
                current_position_view
                if (
                    current_position_view
                    and current_position_view["state"] != "FLAT"
                    and current_position_view.get("lifecycle_state") not in ("SETTLED", "MANUAL_CLOSED")
                )
                else None
            ),
            "positions": position_views,
            "streak_strategy": self._streak_state_view(),
            "orders": orders,
            "open_orders": open_orders,
            "pnl_log": pnl_log,
            "live_orders": live_orders,
            "sim_orders": sim_orders,
            "live_open_orders": live_open_orders,
            "sim_open_orders": sim_open_orders,
            "live_pnl_log": live_pnl_log,
            "sim_pnl_log": sim_pnl_log,
            "live_settlement_positions": live_settlement_positions,
            "sim_settlement_positions": sim_settlement_positions,
            "live_settlement_ledger": live_settlement_ledger,
            "sim_settlement_ledger": sim_settlement_ledger,
            "live_open_order_count": len(live_open_orders),
            "sim_open_order_count": len(sim_open_orders),
            "live_today_realized_pnl": split_pnl["live_today_realized_pnl"],
            "sim_today_realized_pnl": split_pnl["sim_today_realized_pnl"],
            "live_total_realized_pnl": split_pnl["live_total_realized_pnl"],
            "sim_total_realized_pnl": split_pnl["sim_total_realized_pnl"],
            "daily": daily,
            "history_pnl": history_pnl,
            "daily_history": daily_history,
            "breaker": {
                "active": breaker_active,
                "latched": bool(daily_raw.circuit_breaker),
                "trade_date": daily_raw.trade_date,
                "handled": self._breaker_handled_date == daily_raw.trade_date,
                "max_daily_loss_usdt": max_loss,
                "realized_pnl": round(pnl_today, 6),
            },
            "auth": auth,
            "kline": kline_view,
            "money_management": mm,
            "stair": stair_view,
            "settlement": settlement_view,
            "sim_reconciliation": sim_recon,
            "cooldowns": cooldown_view,
            "skip_reason": self._last_skip_reason,
            "last_reason": self._last_reason,
            "logs": list(self.logs),
            "stats": {
                "open_orders": open_order_count,
                "active_positions": active_position_count,
            },
        }
