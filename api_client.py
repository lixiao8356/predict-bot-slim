"""Predict.fun REST 客户端（aiohttp）。

- 对 HTTP 429 / 5xx 暂时性错误、网络异常与超时执行指数退避重试，优先遵守 Retry-After。
- 需要钱包身份的请求（下单、撤单、查单）自动附带 Authorization: Bearer <JWT>，
  遇到 401 时强制刷新一次 JWT 后重放。
- 下单/撤单路径同时兼容 LEGACY(/v1) 与 PREDICT(/v2) 两套协议。
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Iterable
from urllib.parse import quote

import aiohttp

from config import Settings
from models import OrderRequest, Protocol

logger = logging.getLogger("predict.client")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
USER_AGENT = "predict-dip-scalper/1.0"


class PredictAPIError(RuntimeError):
    def __init__(self, status: int, message: str, *, code: str | None = None, path: str = "", payload: Any = None) -> None:
        self.status = status
        self.code = code or ""
        self.message = message
        self.path = path
        self.payload = payload
        super().__init__(f"Predict API {status} {self.code} {path}: {message}".strip())


class PredictNetworkError(RuntimeError):
    def __init__(self, message: str, *, path: str = "") -> None:
        self.path = path
        super().__init__(f"Predict 网络错误 {path}: {message}")


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None


def _extract_error(payload: Any, text: str) -> tuple[str, str]:
    if isinstance(payload, dict):
        code = str(payload.get("error") or payload.get("code") or "")
        message = str(payload.get("message") or payload.get("detail") or "")
        if not message:
            message = text[:300]
        return code, message
    return "", (text or "")[:300]


class PredictClient:
    def __init__(self, settings: Settings, clock=time.time) -> None:
        self.settings = settings
        self._clock = clock
        self._session: aiohttp.ClientSession | None = None
        self.auth: Any | None = None
        self.last_request_attempts: int = 0  # 自检/测试观测用

    def attach_auth(self, auth: Any) -> None:
        self.auth = auth
        if hasattr(auth, "attach_client"):
            auth.attach_client(self)

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.settings.request_timeout, connect=min(5.0, self.settings.request_timeout))
            connector = aiohttp.TCPConnector(limit=20, ttl_dns_cache=60)
            self._session = aiohttp.ClientSession(timeout=timeout, connector=connector, headers={"User-Agent": USER_AGENT})
        return self._session

    async def close(self) -> None:
        session, self._session = self._session, None
        if session is not None and not session.closed:
            await session.close()

    async def __aenter__(self) -> "PredictClient":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    def _backoff(self, retry_index: int, retry_after: float | None = None) -> float:
        base = self.settings.retry_base_delay * (2 ** retry_index)
        jittered = base * random.uniform(0.8, 1.2)
        delay = retry_after if retry_after is not None else jittered
        return max(0.0, min(self.settings.retry_max_delay, delay))

    def _build_headers(self, *, auth: bool, token: str | None) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.settings.has_usable_api_key():
            headers["x-api-key"] = self.settings.api_key
        if auth:
            if not token:
                raise PredictAPIError(401, "实盘请求需要 JWT，但当前未登录", code="not_authenticated")
            headers["Authorization"] = f"Bearer {token}"
        return headers

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: Any | None = None,
        auth: bool = False,
    ) -> dict[str, Any]:
        """发送请求并解析 JSON。仅在最终失败时抛错，错误对象不包含任何请求头/密钥。"""
        method = method.upper()
        url = f"{self.settings.api_base.rstrip('/')}{path}"
        session = self._ensure_session()
        retries = 0
        auth_replayed = False
        self.last_request_attempts = 0

        while True:
            self.last_request_attempts += 1
            token: str | None = None
            if auth:
                if self.auth is None:
                    raise PredictAPIError(401, "未配置签名器，无法发送需要钱包身份的请求", code="not_authenticated", path=path)
                token = await self.auth.get_jwt()
            headers = self._build_headers(auth=auth, token=token)
            retry_after: float | None = None
            try:
                async with session.request(method, url, params=params, json=json_body, headers=headers) as resp:
                    status = resp.status
                    text = await resp.text()
                    payload: Any = None
                    if text:
                        try:
                            payload = json.loads(text)
                        except json.JSONDecodeError:
                            payload = None

                    if status == 401 and auth and not auth_replayed and self.auth is not None:
                        # JWT 可能过期/被撤销：强制刷新一次后重放；只重放一次，避免死循环
                        auth_replayed = True
                        self.auth.invalidate_jwt()
                        continue

                    if status in RETRYABLE_STATUS and retries < self.settings.max_retries:
                        retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
                        delay = self._backoff(retries, retry_after)
                        retries += 1
                        logger.warning("Predict API %s %s -> HTTP %s，%.2fs 后第 %s 次重试", method, path, status, delay, retries)
                        await asyncio.sleep(delay)
                        continue

                    if status >= 400:
                        code, message = _extract_error(payload, text)
                        raise PredictAPIError(status, message, code=code, path=path, payload=payload)
                    if payload is None:
                        raise PredictAPIError(502, "Predict 返回了非 JSON 响应", code="invalid_response", path=path)
                    if not isinstance(payload, dict):
                        raise PredictAPIError(502, "Predict 返回了非对象 JSON", code="invalid_response", path=path, payload=payload)
                    return payload
            except PredictAPIError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, TimeoutError, OSError) as exc:
                if retries < self.settings.max_retries:
                    delay = self._backoff(retries)
                    retries += 1
                    logger.warning("Predict API %s %s 网络异常(%s)，%.2fs 后第 %s 次重试", method, path, type(exc).__name__, delay, retries)
                    await asyncio.sleep(delay)
                    continue
                raise PredictNetworkError(f"{type(exc).__name__}: {exc}", path=path) from exc

    # ------------------------------------------------------------------ 公共行情 / 认证接口
    async def get_auth_message(self) -> dict[str, Any]:
        return await self.request("GET", "/v1/auth/message", auth=False)

    async def post_auth(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self.request("POST", "/v1/auth", json_body=payload, auth=False)

    async def get_markets(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return await self.request("GET", "/v1/markets", params=params, auth=False)

    async def get_category(self, slug: str) -> dict[str, Any]:
        return await self.request("GET", f"/v1/categories/{quote(slug, safe='')}", auth=False)

    async def get_series_rounds(self, slug: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        return await self.request("GET", f"/v1/series/{quote(slug, safe='')}/rounds", params=params or {"status": "ACTIVE", "first": 10}, auth=False)

    async def get_orderbook(self, market_id: str) -> dict[str, Any]:
        return await self.request("GET", f"/v1/markets/{quote(str(market_id), safe='')}/orderbook", auth=False)

    # ------------------------------------------------------------------ 交易接口
    async def place_order(self, request: OrderRequest) -> dict[str, Any]:
        return await self.request("POST", request.exchange_path, json_body=request.request_body, auth=True)

    def _orders_base(self, protocol: Protocol) -> str:
        if protocol == "PREDICT":
            return "/v2/orders"
        if protocol == "LEGACY":
            return "/v1/orders"
        raise ValueError(f"未知协议：{protocol}")

    async def get_order(self, protocol: Protocol, order_hash: str) -> dict[str, Any]:
        return await self.request("GET", f"{self._orders_base(protocol)}/{quote(order_hash, safe='')}", auth=True)

    async def list_open_orders(self, protocol: Protocol, *, max_pages: int = 10) -> list[dict[str, Any]]:
        base = self._orders_base(protocol)
        results: list[dict[str, Any]] = []
        after: str | None = None
        for _ in range(max(1, max_pages)):
            params: dict[str, Any] = {"status": "OPEN", "first": 100}
            if after:
                params["after"] = after
            payload = await self.request("GET", base, params=params, auth=True)
            data = payload.get("data") or []
            if isinstance(data, list):
                results.extend(item for item in data if isinstance(item, dict))
            cursor = payload.get("cursor")
            if not cursor or cursor == after:
                break
            after = str(cursor)
        return results

    async def cancel_orders(
        self,
        protocol: Protocol,
        *,
        ids: Iterable[str] | None = None,
        hashes: Iterable[str] | None = None,
    ) -> dict[str, list[str]]:
        """撤单（最多 100 个/批），返回归一化的 removed / noop / rejected / pending 列表。"""
        id_list = [str(x) for x in (ids or []) if x]
        hash_list = [str(x) for x in (hashes or []) if x]
        if not id_list and not hash_list:
            return {"removed": [], "noop": [], "rejected": [], "pending": []}
        base = self._orders_base(protocol)
        merged: dict[str, list[str]] = {"removed": [], "noop": [], "rejected": [], "pending": []}

        async def send(by_hash: bool, values: list[str]) -> None:
            for start in range(0, len(values), 100):
                chunk = values[start : start + 100]
                if by_hash:
                    path = f"{base}/remove-by-hash"
                    key = "hashes"
                else:
                    path = f"{base}/remove"
                    key = "ids"
                if protocol == "LEGACY":
                    body: dict[str, Any] = {"data": {key: chunk}}
                else:
                    body = {key: chunk}
                payload = await self.request("POST", path, json_body=body, auth=True)
                for field in merged:
                    raw = payload.get(field) or []
                    if isinstance(raw, list):
                        merged[field].extend(str(x) for x in raw)

        await send(False, id_list)
        await send(True, hash_list)
        return merged

    async def cancel_all_open(self, *, protocols: tuple[Protocol, ...] = ("LEGACY", "PREDICT")) -> dict[str, Any]:
        """扫描两个协议的在挂订单并撤单。

        单个协议失败时仍继续尝试另一个协议（尽量降低风险），但任何扫描/撤单失败都会在
        最后抛出，避免上层把“未确认撤销”的本地订单误标为 CANCELLED。
        """
        total: dict[str, Any] = {"removed": [], "noop": [], "rejected": [], "pending": [], "scanned": 0}
        errors: list[str] = []
        for protocol in protocols:
            try:
                open_orders = await self.list_open_orders(protocol)
            except Exception as exc:
                logger.warning("列出 %s 挂单失败：%s", protocol, exc)
                errors.append(f"{protocol} 查询挂单失败：{exc}")
                continue
            if not open_orders:
                continue
            total["scanned"] += len(open_orders)
            ids: list[str] = []
            hashes: list[str] = []
            for item in open_orders:
                order_id = item.get("id") or item.get("orderId")
                if order_id is not None and str(order_id) != "":
                    ids.append(str(order_id))
                else:
                    order_obj = item.get("order") if isinstance(item.get("order"), dict) else {}
                    h = item.get("orderHash") or item.get("hash") or order_obj.get("hash")
                    if h:
                        hashes.append(str(h))
            try:
                result = await self.cancel_orders(protocol, ids=ids, hashes=hashes)
            except Exception as exc:
                logger.warning("撤销 %s 挂单失败：%s", protocol, exc)
                errors.append(f"{protocol} 撤单失败：{exc}")
                continue
            for field in ("removed", "noop", "rejected", "pending"):
                total[field].extend(result[field])
        if errors:
            raise PredictAPIError(502, "；".join(errors), code="cancel_all_incomplete", path="/orders/remove")
        return total
