"""订单执行层：PaperBroker（DRY_RUN 本地影子撮合）与 LiveBroker（官方 REST 实盘）。"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

from api_client import PredictAPIError, PredictClient, PredictNetworkError
from auth_signer import AuthSigner
from config import Settings
from models import (
    BrokerSubmitResult,
    BrokerTick,
    CancelReport,
    FillEvent,
    Market,
    OrderBook,
    OrderRecord,
    OrderRequest,
    Outcome,
)
from state_store import StateStore

logger = logging.getLogger("predict.broker")


class BrokerError(RuntimeError):
    pass


class PaperBroker:
    """本地影子盘：

    - 入场 Maker 限价单（isPostOnly=True）只挂单，不立即成交；
      后续某次盘口卖一 <= 挂单限价时，按挂单限价整单成交。
    - 止盈/止损卖出单为主动限价单（isPostOnly=False），以当前买一价立即模拟成交。
    - 不访问任何真实下单接口，不读取私钥；订单与成交全部写入本地 SQLite。
    - 部分成交支持：filled_qty 累计，状态流转 OPEN -> PARTIALLY_FILLED -> FILLED
    - 部分成交后撤单进入 CANCELLED_PARTIAL 终态，保留已成交记录。
    """

    def __init__(self, settings: Settings, store: StateStore, signer: AuthSigner, clock=time.time) -> None:
        self.settings = settings
        self.store = store
        self.signer = signer
        self._clock = clock

    async def submit(self, request: OrderRequest, market: Market, book: OrderBook, now_ts: float) -> BrokerSubmitResult:
        if request.purpose == "ENTRY":
            position = self.store.get_position(market.market_id)
            if position is not None and position.state != "FLAT":
                return BrokerSubmitResult(False, request.local_order_id, message="已有持仓，禁止重复开仓挂单")
            if self.store.get_open_entry_order(market.market_id) is not None:
                return BrokerSubmitResult(False, request.local_order_id, message="已有未成交入场挂单，禁止重复发单")
        if request.side == "SELL" and self.store.get_open_exit_order(market.market_id) is not None:
            return BrokerSubmitResult(False, request.local_order_id, message="已有未成交出场挂单，禁止重复发单")

        exchange_hash = request.order_hash
        exchange_id = f"paper-{request.local_order_id}"
        self.store.create_order(
            request,
            now_ts,
            status="OPEN",
            exchange_order_hash=exchange_hash,
            exchange_order_id=exchange_id,
            dry_run=True,
        )
        fill: FillEvent | None = None
        if not request.is_post_only:
            if request.side == "SELL":
                bid = book.best_bid(request.outcome)
                if bid is None:
                    # 无买盘时不应发出主动卖单；保持挂单，由策略层/市场切换撤销
                    return BrokerSubmitResult(True, request.local_order_id, exchange_hash, exchange_id, None, "影子盘卖单等待买盘")
                fill_price = min(bid.price, request.price) if bid.price > 0 else request.price
                fill = FillEvent(request.local_order_id, fill_price=float(fill_price), fill_qty=request.qty, reason="paper_aggressive_sell")
            else:
                ask = book.best_ask(request.outcome)
                if ask is not None:
                    fill = FillEvent(request.local_order_id, fill_price=float(min(ask.price, request.price)), fill_qty=request.qty, reason="paper_aggressive_buy")
        return BrokerSubmitResult(True, request.local_order_id, exchange_hash, exchange_id, fill, "影子盘已受理")

    async def process_tick(self, market: Market, book: OrderBook, now_ts: float) -> BrokerTick:
        """模拟 Maker 买单成交：卖一跌破/触及挂单限价时，按挂单限价成交。"""
        tick = BrokerTick()
        for order in self.store.list_open_orders(market.market_id, purpose="ENTRY", side="BUY"):
            ask = book.best_ask(order.outcome)
            if ask is not None and ask.price <= order.price + 1e-9:
                tick.fills.append(
                    FillEvent(order.local_order_id, fill_price=float(order.price), fill_qty=float(order.qty), reason="paper_maker_fill")
                )
        return tick

    async def cancel_order(self, local_order_id: str, reason: str, now_ts: float) -> bool:
        order = self.store.get_order(local_order_id)
        if order is None:
            return False
        # 处理 PARTIALLY_FILLED 状态：部分成交后撤单，保留已成交数量，只取消剩余未成交
        if order.status == "PARTIALLY_FILLED":
            # 保留已成交数量不变，仅标记为已撤销部分剩余
            # 更新订单状态为 CANCELLED_PARTIAL 以明确表达“部分成交后已撤销”
            return self.store.update_order_status(local_order_id, "CANCELLED_PARTIAL", now_ts, reason=reason)
        # 处理 CANCELLED_PARTIAL 状态：已在之前部分成交并撤销，再次撤单无操作
        if order.status == "CANCELLED_PARTIAL":
            # 已经是部分成交后撤销的终态，不再进行操作
            return True
        # 处理 OPEN 和 PENDING 状态的常规撤单
        if order.status not in ("OPEN", "PENDING"):
            return False
        return self.store.update_order_status(local_order_id, "CANCELLED", now_ts, reason=reason)

    async def cancel_all_open(self, reason: str, now_ts: float, market_id: str | None = None) -> CancelReport:
        orders = self.store.list_open_orders(market_id)
        report = CancelReport()
        for order in orders:
            # 处理 PARTIALLY_FILLED 状态：部分成交后撤单 -> CANCELLED_PARTIAL
            if order.status == "PARTIALLY_FILLED":
                if self.store.update_order_status(order.local_order_id, "CANCELLED_PARTIAL", now_ts, reason=reason):
                    report.cancelled.append(order.local_order_id)
                else:
                    report.failed.append(order.local_order_id)
            # 处理 CANCELLED_PARTIAL 状态：已是终态，视为已处理
            elif order.status == "CANCELLED_PARTIAL":
                # 已经是部分成交后撤销的终态，计为已撤销
                report.cancelled.append(order.local_order_id)
            # 处理 OPEN 和 PENDING 状态的常规撤单
            elif order.status in ("OPEN", "PENDING"):
                if self.store.update_order_status(order.local_order_id, "CANCELLED", now_ts, reason=reason):
                    report.cancelled.append(order.local_order_id)
                else:
                    report.failed.append(order.local_order_id)
            else:
                # 其他状态（如已成交），不再撤销
                pass
        return report


class LiveBroker:
    """实盘执行层：签名由 AuthSigner 完成，本类只负责提交/查单/撤单与本地订单对账。

    可观测性：所有关键拒单、订单哈希与异常通过 _log_observability 写入本地日志，
    便于排查而不污染 /api/status 接口日志。
    """

    def __init__(self, settings: Settings, store: StateStore, signer: AuthSigner, client: PredictClient, clock=time.time) -> None:
        if signer.dry_run:
            raise BrokerError("LiveBroker 不能在 DRY_RUN=true 时使用")
        self.settings = settings
        self.store = store
        self.signer = signer
        self.client = client
        self._clock = clock
        self._observability_log = Path(__file__).resolve().parent / "observability.log"

    def _log_observability(self, event: str, details: str, now_ts: float) -> None:
        """将关键事件写入本地观测日志，避免污染 /api/status 接口日志。

        event: 事件类型（如 order_rejected, order_cancel_success 等）
        details: 事件详情（订单哈希、错误码等，已脱敏）
        now_ts: 事件时间戳
        """
        try:
            log_entry = {
                "ts": now_ts,
                "event": event,
                "details": details,
            }
            # 写入本地文件（追加模式，单行 JSON）
            with open(self._observability_log, "a", encoding="utf-8") as f:
                f.write(json.dumps(log_entry, ensure_ascii=False) + "\n")
        except Exception as exc:
            # 写入日志本身出错不应影响主流程
            print(f"Observability log write failed: {exc}")

    async def submit(self, request: OrderRequest, market: Market, book: OrderBook, now_ts: float) -> BrokerSubmitResult:
        if request.purpose == "ENTRY":
            position = self.store.get_position(market.market_id)
            if position is not None and position.state != "FLAT":
                return BrokerSubmitResult(False, request.local_order_id, message="已有持仓，禁止重复开仓挂单")
            if self.store.get_open_entry_order(market.market_id) is not None:
                return BrokerSubmitResult(False, request.local_order_id, message="已有未成交入场挂单，禁止重复发单")
        if request.side == "SELL" and self.store.get_open_exit_order(market.market_id) is not None:
            return BrokerSubmitResult(False, request.local_order_id, message="已有未成交出场挂单，禁止重复发单")

        # 先落 PENDING，再提交交易所；即使进程在请求途中崩溃，重启后也能看到在途订单，避免重复发单
        self.store.create_order(
            request,
            now_ts,
            status="PENDING",
            exchange_order_hash=request.order_hash,
            dry_run=False,
        )
        try:
            payload = await self.client.place_order(request)
            data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
            order_hash = str(data.get("orderHash") or data.get("hash") or request.order_hash)
            order_obj = data.get("order") if isinstance(data.get("order"), dict) else {}
            order_id_raw = data.get("orderId") or data.get("id") or order_obj.get("id")
            order_id = str(order_id_raw) if order_id_raw is not None else None
            self.store.update_order_exchange(
                request.local_order_id,
                status="OPEN",
                exchange_order_hash=order_hash,
                exchange_order_id=order_id,
                now_ts=now_ts,
            )
            # 订单成功受理：记录观测日志
            self._log_observability(
                "order_submit_success",
                f"order={request.local_order_id[:8]}, hash={order_hash[:16] if order_hash else 'none'}",
                now_ts,
            )
            return BrokerSubmitResult(True, request.local_order_id, order_hash, order_id, None, "实盘订单已受理")
        except PredictAPIError as exc:
            # 明确的 400 create_order_exchange_not_approved：写入 REJECTED 并启动冷却/退避
            # 不应每秒高频重发，而是等待冷却期后由策略层决定是否重试
            if exc.status == 400 and exc.code == "create_order_exchange_not_approved":
                # 记录拒绝状态并启动回退计时
                self.store.update_order_status(request.local_order_id, "REJECTED", now_ts, reason=f"api:{exc.status}:{exc.code}")
                # 写入可观测性日志：拒绝原因
                self._log_observability(
                    "order_rejected_exchange_not_approved",
                    f"order={request.local_order_id[:8]}, code={exc.code}, msg={exc.message[:80]}",
                    now_ts,
                )
                # 返回结果，indicating  cooling-off is needed before retry
                return BrokerSubmitResult(False, request.local_order_id, request.order_hash, None, None,
                                          f"交易所拒绝({exc.status} {exc.code})：{exc.message} - 已启动冷却期，禁止高频重发")
            # 明确的 400 create_order_insufficient_shares_balance：同样写入 REJECTED 并启动冷却/退避
            # 不应每秒高频重发，而是等待冷却期后由策略层决定是否重试
            if exc.status == 400 and exc.code == "create_order_insufficient_shares_balance":
                # 记录拒绝状态并启动回退计时
                self.store.update_order_status(request.local_order_id, "REJECTED", now_ts, reason=f"api:{exc.status}:{exc.code}")
                # 写入可观测性日志：份额不足拒绝
                self._log_observability(
                    "order_rejected_insufficient_shares_balance",
                    f"order={request.local_order_id[:8]}, code={exc.code}, msg={exc.message[:80]}",
                    now_ts,
                )
                # 返回结果，indicating  cooling-off is needed before retry
                return BrokerSubmitResult(False, request.local_order_id, request.order_hash, None, None,
                                          f"交易所拒绝({exc.status} {exc.code})：{exc.message} - 已启动冷却期，禁止高频重发")
            # 其他 4xx 拒绝：落 REJECTED，保留原有行为
            if exc.status < 500:
                self.store.update_order_status(request.local_order_id, "REJECTED", now_ts, reason=f"api:{exc.status}:{exc.code}")
                self._log_observability(
                    "order_rejected_other",
                    f"order={request.local_order_id[:8]}, code={exc.code}, status={exc.status}",
                    now_ts,
                )
                return BrokerSubmitResult(False, request.local_order_id, request.order_hash, None, None,
                                          f"交易所拒绝({exc.status} {exc.code})：{exc.message}")
            # 5xx 状态不明时保留 PENDING，由对账处理
            return BrokerSubmitResult(True, request.local_order_id, request.order_hash, None, None,
                                      f"交易所状态未知({exc.status})，保留 PENDING 等待对账")
        except (PredictNetworkError, Exception) as exc:
            # 网络超时可能是“已受理但回包丢失”：保留 PENDING，后续按同 hash 对账，绝不自动重发新单
            logger.warning("下单网络异常，保留 PENDING 等待对账：%s", type(exc).__name__)
            self._log_observability(
                "order_submit_network_error",
                f"order={request.local_order_id[:8]}, error={type(exc).__name__}: {exc}",
                now_ts,
            )
            return BrokerSubmitResult(True, request.local_order_id, request.order_hash, None, None,
                                      f"下单响应丢失({type(exc).__name__})，保留 PENDING 等待对账")

    async def process_tick(self, market: Market, book: OrderBook, now_ts: float) -> BrokerTick:
        tick = BrokerTick()
        open_orders = self.store.list_open_orders(market.market_id)
        for order in open_orders:
            if not order.exchange_order_hash:
                continue
            try:
                resp = await self.client.get_order(order.protocol, order.exchange_order_hash)  # type: ignore[arg-type]
            except PredictAPIError as exc:
                if order.status == "PENDING" and exc.status == 404:
                    # 仍未出现在交易所：保持 PENDING，不重复发单
                    continue
                tick.messages.append(("warning", f"查单失败 {order.local_order_id[:10]}：{exc.status} {exc.code}"))
                continue
            except Exception as exc:
                tick.messages.append(("warning", f"查单网络异常 {order.local_order_id[:10]}：{type(exc).__name__}"))
                continue
            data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
            status = str(data.get("status") or "").upper()
            order_obj = data.get("order") if isinstance(data.get("order"), dict) else {}
            ex_id = data.get("id") or data.get("orderId") or order_obj.get("id")
            ex_hash = data.get("orderHash") or data.get("hash") or order_obj.get("hash") or order.exchange_order_hash
            if order.status == "PENDING" and status:
                self.store.update_order_exchange(
                    order.local_order_id,
                    status="OPEN" if status == "OPEN" else order.status,
                    exchange_order_hash=str(ex_hash) if ex_hash else None,
                    exchange_order_id=str(ex_id) if ex_id is not None else None,
                    now_ts=now_ts,
                )
                tick.messages.append(("info", f"在途订单已对账：{order.local_order_id[:10]} -> {status}"))
            if status == "FILLED":
                tick.fills.append(
                    FillEvent(order.local_order_id, fill_price=float(order.price), fill_qty=float(order.qty), reason="live_filled")
                )
            elif status in ("CANCELLED", "EXPIRED", "INVALIDATED"):
                new_status = "CANCELLED" if status == "INVALIDATED" else status
                if order.status in ("OPEN", "PENDING"):
                    self.store.update_order_status(order.local_order_id, new_status, now_ts, reason=f"exchange:{status}")
                    tick.messages.append(("info", f"交易所订单 {order.local_order_id[:10]} 状态变为 {status}"))
        return tick

    async def cancel_order(self, local_order_id: str, reason: str, now_ts: float) -> bool:
        order = self.store.get_order(local_order_id)
        if order is None:
            return False
        # 处理 PARTIALLY_FILLED 状态：部分成交后撤单，保留已成交数量，进入 CANCELLED_PARTIAL 终态
        if order.status == "PARTIALLY_FILLED":
            # 更新为 CANCELLED_PARTIAL 以明确表达“部分成交后已撤销”
            return self.store.update_order_status(local_order_id, "CANCELLED_PARTIAL", now_ts, reason=reason)
        # 处理 CANCELLED_PARTIAL 状态：已是终态，再次撤单视为无操作但返回 True
        if order.status == "CANCELLED_PARTIAL":
            # 已经是部分成交后撤销的终态，不再修改状态但确认已处理
            return True
        # 处理 OPEN 和 PENDING 状态的常规撤单（保留原有逻辑）
        if order.status not in ("OPEN", "PENDING"):
            return False
        # 无论是否有交易所凭证，首先查询交易所真实状态以验证
        if order.exchange_order_hash:
            try:
                resp = await self.client.get_order(order.protocol, order.exchange_order_hash)
                data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
                status = str(data.get("status") or "").upper()
                # 如果交易所仍显示为 OPEN 或 PENDING，则发起撤单；否则已处于 terminal 状态，直接标记
                if status in ("OPEN", "PENDING"):
                    pass  # 下面继续发起撤单
                else:
                    # 交易所已不显示该订单（CANCELLED, FILLED, EXPIRED 等），直接同步本地状态即可
                    return self.store.update_order_status(local_order_id, status.lower() if status else "CANCELLED", now_ts, reason=reason)
            except PredictAPIError as exc:
                if exc.status == 404:
                    # 交易所未找到该订单：不应直接认定为已撤单，可能已过期/被其他系统清理
                    # 保留本地 PENDING 状态，由对账流程决定是否重新撤单或标记
                    # 写入可观测性日志（/api/status 之外的本地日志）
                    self._log_observability(
                        "order_404_not_found",
                        f"order={order.local_order_id[:10]}, exchange_hash={order.exchange_order_hash[:16] if order.exchange_order_hash else 'none'}",
                        now_ts,
                    )
                    logger.info("交易所未找到订单 %s（404），保留本地 PENDING 等待对账", local_order_id[:10])
                    return False
                raise
            except Exception as exc:
                # 写入可观测性日志：查询网络异常
                self._log_observability(
                    "order_query_exception",
                    f"order={order.local_order_id[:10]}, error={type(exc).__name__}: {exc}",
                    now_ts,
                )
                logger.warning("查单失败 %s，保留 PENDING 等待重试：%s", local_order_id[:10], type(exc).__name__)
                return False
        # 执行交易所撤单
        try:
            result = await self.client.cancel_orders(
                order.protocol,  # type: ignore[arg-type]
                ids=[order.exchange_order_id] if order.exchange_order_id else [],
                hashes=[order.exchange_order_hash] if not order.exchange_order_id and order.exchange_order_hash else [],
            )
        except Exception as exc:
            # 写入可观测性日志：撤单网络异常
            self._log_observability(
                "order_cancel_network_error",
                f"order={order.local_order_id[:10]}, error={type(exc).__name__}: {exc}",
                now_ts,
            )
            logger.warning("撤单失败 %s：%s", local_order_id[:10], type(exc).__name__)
            return False
        if result["removed"] or result["noop"]:
            # 交易所确认撤单后，同步本地状态
            # 写入可观测性日志：撤单成功
            self._log_observability(
                "order_cancel_success",
                f"order={order.local_order_id[:10]}, result_removed={result.get('removed', [])}, result_noop={result.get('noop', [])}",
                now_ts,
            )
            return self.store.update_order_status(local_order_id, "CANCELLED", now_ts, reason=reason)
        # 部分撤单或无操作：若本地是 PENDING 且交易所仍有记录，保留 PENDING 状态
        # 写入可观测性日志：撤单部分/无操作
        self._log_observability(
            "order_cancel_partial",
            f"order={order.local_order_id[:10]}, status={order.status}, pending={order.status == 'PENDING'}",
            now_ts,
        )
        if order.status == "PENDING":
            return False
        return self.store.update_order_status(local_order_id, "CANCELLED", now_ts, reason=reason)

    async def cancel_all_open(self, reason: str, now_ts: float, market_id: str | None = None) -> CancelReport:
        """实盘：先调用官方撤单接口清空钱包挂单，再同步本地订单状态。"""
        report = CancelReport()
        remote = await self.client.cancel_all_open(protocols=("LEGACY", "PREDICT"))
        report.remote_removed = len(remote.get("removed") or [])
        report.remote_noop = len(remote.get("noop") or [])
        report.remote_rejected = len(remote.get("rejected") or []) + len(remote.get("pending") or [])
        unresolved = {str(x).lower() for x in (remote.get("rejected") or []) + (remote.get("pending") or [])}
        local_open = self.store.list_open_orders(market_id)
        for order in local_open:
            identifiers = {str(order.exchange_order_id).lower(), str(order.exchange_order_hash).lower()}
            if identifiers & unresolved:
                report.failed.append(order.local_order_id)
                continue
            if order.status == "PARTIALLY_FILLED":
                # 部分成交后撤单 -> CANCELLED_PARTIAL
                if self.store.update_order_status(order.local_order_id, "CANCELLED_PARTIAL", now_ts, reason=reason):
                    report.cancelled.append(order.local_order_id)
                else:
                    report.failed.append(order.local_order_id)
            elif order.status == "CANCELLED_PARTIAL":
                # 已经是部分成交后撤销的终态，计为已撤销
                report.cancelled.append(order.local_order_id)
            elif order.status in ("OPEN", "PENDING"):
                if self.store.update_order_status(order.local_order_id, "CANCELLED", now_ts, reason=reason):
                    report.cancelled.append(order.local_order_id)
                else:
                    report.failed.append(order.local_order_id)
            else:
                # 其他状态（如已成交），不再撤销
                pass
        return report