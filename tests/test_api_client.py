from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp import web

from api_client import PredictAPIError, PredictClient, PredictNetworkError, _parse_retry_after
from auth_signer import AuthSigner
from tests.helpers import make_market, make_settings


@asynccontextmanager
async def local_api(handler):
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


def _client(tmp_path: Path, base_url: str, **overrides: Any) -> PredictClient:
    options: dict[str, Any] = {
        "api_base": base_url,
        "api_key": "test-key-123",
        "max_retries": 2,
        "retry_base_delay": 0.0,
        "retry_max_delay": 0.0,
        "request_timeout": 1.0,
    }
    options.update(overrides)
    settings = make_settings(tmp_path, **options)
    return PredictClient(settings)


class FakeAuth:
    def __init__(self, tokens: list[str] | None = None) -> None:
        self.tokens = list(tokens or ["jwt-1", "jwt-2"])
        self.issued = 0
        self.invalidations = 0
        self._current: str | None = None

    async def get_jwt(self, *, force_refresh: bool = False) -> str:
        if self._current is None or force_refresh:
            idx = min(self.issued, len(self.tokens) - 1)
            self._current = self.tokens[idx]
            self.issued += 1
        return self._current

    def invalidate_jwt(self) -> None:
        self.invalidations += 1
        self._current = None


def test_retry_after_parser():
    assert _parse_retry_after("2.5") == 2.5
    assert _parse_retry_after("0") == 0.0
    assert _parse_retry_after("-3") == 0.0
    assert _parse_retry_after(None) is None
    assert _parse_retry_after("not-a-date") is None
    future = "Wed, 21 Oct 2099 07:28:00 GMT"
    parsed = _parse_retry_after(future)
    assert parsed is not None and parsed > 0


async def test_429_and_503_retry_with_backoff_then_success(tmp_path):
    seen_headers: list[dict[str, str]] = []
    attempts = 0

    async def handler(request: web.Request) -> web.Response:
        nonlocal attempts
        attempts += 1
        seen_headers.append(dict(request.headers))
        assert request.path == "/v1/markets"
        assert request.query.get("status") == "OPEN"
        if attempts == 1:
            return web.json_response({"error": "rate_limited", "message": "slow down"}, status=429, headers={"Retry-After": "0"})
        if attempts == 2:
            return web.json_response({"error": "unavailable"}, status=503)
        return web.json_response({"success": True, "data": [{"id": "m1"}]})

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        try:
            payload = await client.get_markets({"status": "OPEN"})
            assert payload["data"] == [{"id": "m1"}]
            assert attempts == 3
            assert client.last_request_attempts == 3
            for headers in seen_headers:
                assert headers.get("x-api-key") == "test-key-123"
                assert "Authorization" not in headers
        finally:
            await client.close()


async def test_retry_budget_exhausted_returns_api_error(tmp_path):
    attempts = 0

    async def handler(request: web.Request) -> web.Response:
        nonlocal attempts
        attempts += 1
        return web.json_response({"error": "rate_limited", "message": "still limited"}, status=429)

    async with local_api(handler) as base:
        client = _client(tmp_path, base, max_retries=2)
        try:
            with pytest.raises(PredictAPIError) as excinfo:
                await client.get_markets()
            err = excinfo.value
            assert err.status == 429 and err.code == "rate_limited" and err.path == "/v1/markets"
            assert attempts == 3  # 1 次原始请求 + 2 次重试
            assert "test-key-123" not in str(err)
        finally:
            await client.close()


async def test_timeout_retries_and_eventually_succeeds(tmp_path):
    attempts = 0

    async def handler(request: web.Request) -> web.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            await asyncio.sleep(0.25)
        return web.json_response({"success": True, "data": [{"id": "after-timeout"}]})

    async with local_api(handler) as base:
        client = _client(tmp_path, base, request_timeout=0.08, max_retries=1)
        try:
            payload = await client.get_markets()
            assert payload["data"][0]["id"] == "after-timeout"
            assert attempts == 2
            assert client.last_request_attempts == 2
        finally:
            await client.close()
        await asyncio.sleep(0.3)  # 让服务端第一请求的 sleep 自然结束，避免关闭时告警


async def test_timeout_exhausted_raises_network_error(tmp_path):
    attempts = 0

    async def handler(request: web.Request) -> web.Response:
        nonlocal attempts
        attempts += 1
        await asyncio.sleep(0.2)
        return web.json_response({"success": True})

    async with local_api(handler) as base:
        client = _client(tmp_path, base, request_timeout=0.06, max_retries=1)
        try:
            with pytest.raises(PredictNetworkError) as excinfo:
                await client.get_markets()
            assert excinfo.value.path == "/v1/markets"
            assert attempts == 2
            assert client.last_request_attempts == 2
        finally:
            await client.close()
        await asyncio.sleep(0.25)


async def test_non_retryable_4xx_and_invalid_json(tmp_path):
    calls: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        calls.append(request.path)
        if request.path == "/v1/markets":
            return web.json_response({"error": "bad_request", "message": "first is too large"}, status=400)
        if request.path == "/v1/categories/bad":
            return web.Response(text="<html>not json</html>", status=200, content_type="text/html")
        if request.path == "/v1/categories/list":
            return web.json_response([1, 2, 3], status=200)
        return web.json_response({"error": "not_found"}, status=404)

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        try:
            with pytest.raises(PredictAPIError) as e1:
                await client.get_markets()
            assert e1.value.status == 400 and e1.value.code == "bad_request"
            assert "first is too large" in e1.value.message
            assert client.last_request_attempts == 1  # 4xx 不重试

            with pytest.raises(PredictAPIError) as e2:
                await client.get_category("bad")
            assert e2.value.status == 502 and e2.value.code == "invalid_response"

            with pytest.raises(PredictAPIError) as e3:
                await client.get_category("list")
            assert e3.value.status == 502 and e3.value.code == "invalid_response"

            with pytest.raises(PredictAPIError) as e4:
                await client.get_orderbook("missing")
            assert e4.value.status == 404 and e4.value.code == "not_found"
        finally:
            await client.close()
        assert calls.count("/v1/markets") == 1


async def test_401_invalidates_jwt_and_replays_once(tmp_path):
    seen_auth: list[str | None] = []

    async def handler(request: web.Request) -> web.Response:
        auth = request.headers.get("Authorization")
        seen_auth.append(auth)
        if auth == "Bearer jwt-1":
            return web.json_response({"error": "unauthorized", "message": "token expired"}, status=401)
        return web.json_response({"success": True, "data": {"ok": True}})

    async with local_api(handler) as base:
        # 必须用真实 PredictClient 且路径需要 auth；get_order 使用 Bearer JWT
        client = _client(tmp_path, base)
        auth = FakeAuth(["jwt-1", "jwt-2"])
        client.attach_auth(auth)
        try:
            payload = await client.get_order("PREDICT", "0xabc")
            assert payload["data"]["ok"] is True
            assert seen_auth == ["Bearer jwt-1", "Bearer jwt-2"]
            assert auth.invalidations == 1 and auth.issued == 2
            assert client.last_request_attempts == 2
        finally:
            await client.close()


async def test_401_does_not_loop_forever(tmp_path):
    seen_auth: list[str | None] = []

    async def handler(request: web.Request) -> web.Response:
        seen_auth.append(request.headers.get("Authorization"))
        return web.json_response({"error": "unauthorized", "message": "always"}, status=401)

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        auth = FakeAuth(["jwt-1", "jwt-2", "jwt-3"])
        client.attach_auth(auth)
        try:
            with pytest.raises(PredictAPIError) as excinfo:
                await client.get_order("LEGACY", "0xdef")
            assert excinfo.value.status == 401
            assert len(seen_auth) == 2
            assert auth.invalidations == 1
            assert client.last_request_attempts == 2
        finally:
            await client.close()


async def test_auth_required_without_signer(tmp_path):
    called = False

    async def handler(request: web.Request) -> web.Response:
        nonlocal called
        called = True
        return web.json_response({"success": True})

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        try:
            with pytest.raises(PredictAPIError) as excinfo:
                await client.place_order(
                    _req_for_body("PREDICT")
                )
            assert excinfo.value.status == 401 and excinfo.value.code == "not_authenticated"
            assert called is False
        finally:
            await client.close()


def _req_for_body(protocol: str):
    from tests.helpers import make_order_request

    return make_order_request(protocol=protocol)


async def test_place_order_and_cancel_bodies_for_both_protocols(tmp_path):
    recorded: list[dict[str, Any]] = []

    async def handler(request: web.Request) -> web.Response:
        body = None
        if request.can_read_body:
            raw = await request.read()
            if raw:
                import json

                body = json.loads(raw.decode("utf-8"))
        recorded.append(
            {
                "method": request.method,
                "path": request.path,
                "auth": request.headers.get("Authorization"),
                "api_key": request.headers.get("x-api-key"),
                "body": body,
            }
        )
        if request.path.endswith("/remove") or request.path.endswith("/remove-by-hash"):
            return web.json_response({"removed": [f"from:{request.path}"], "noop": [], "rejected": [], "pending": []})
        if request.path == "/v2/orders" and request.method == "POST":
            order = body["order"]
            return web.json_response({"data": {"orderHash": order["hash"], "orderId": "ex-p1"}})
        if request.path == "/v1/orders" and request.method == "POST":
            order = body["data"]["order"]
            return web.json_response({"data": {"orderHash": order["hash"], "id": "ex-l1"}})
        if request.path in ("/v1/orders", "/v2/orders") and request.method == "GET":
            return web.json_response({"data": [{"id": "ex-1"}]})
        if request.method == "GET" and (request.path.startswith("/v1/orders/") or request.path.startswith("/v2/orders/")):
            return web.json_response({"data": {"id": "single", "status": "OPEN"}})
        return web.json_response({"error": "not_found"}, status=404)

    async with local_api(handler) as base:
        settings = make_settings(
            tmp_path, api_base=base, api_key="test-key-123", dry_run=True, max_retries=0
        )
        client = PredictClient(settings)
        signer = AuthSigner(settings, client, clock=lambda: 5000.0)
        auth = FakeAuth(["jwt-1", "jwt-2"])
        client.attach_auth(auth)
        try:
            market_p = make_market("MP", protocol="PREDICT")
            market_l = make_market("ML", protocol="LEGACY")
            req_p = signer.build_limit_order(
                market=market_p, outcome="YES", side="BUY", price=0.27, qty=18.51, purpose="ENTRY", is_post_only=True, now_ts=5000.0, salt=1
            )
            req_l = signer.build_limit_order(
                market=market_l, outcome="NO", side="BUY", price=0.30, qty=10.0, purpose="ENTRY", is_post_only=True, now_ts=5000.0, salt=2
            )
            res_p = await client.place_order(req_p)
            res_l = await client.place_order(req_l)
            assert res_p["data"]["orderId"] == "ex-p1"
            assert res_l["data"]["id"] == "ex-l1"

            assert recorded[0]["method"] == "POST" and recorded[0]["path"] == "/v2/orders"
            assert recorded[0]["auth"] == "Bearer jwt-1"
            assert recorded[0]["api_key"] == "test-key-123"
            assert recorded[0]["body"] == req_p.request_body
            assert recorded[0]["body"]["isPostOnly"] is True
            assert set(recorded[0]["body"]) == {"order", "price", "timeInForce", "isPostOnly", "selfTradePrevention"}
            assert recorded[1]["path"] == "/v1/orders"
            assert recorded[1]["body"] == req_l.request_body
            assert recorded[1]["body"]["data"]["isPostOnly"] is True

            # 撤单：LEGACY 使用 data 包装
            res = await client.cancel_orders("LEGACY", ids=["o1"], hashes=["h1", "h2"])
            assert res["removed"] == ["from:/v1/orders/remove", "from:/v1/orders/remove-by-hash"]
            assert recorded[2]["path"] == "/v1/orders/remove" and recorded[2]["body"] == {"data": {"ids": ["o1"]}}
            assert recorded[3]["path"] == "/v1/orders/remove-by-hash" and recorded[3]["body"] == {"data": {"hashes": ["h1", "h2"]}}

            # 撤单：PREDICT 顶层字段
            res = await client.cancel_orders("PREDICT", ids=["p1", "p2"], hashes=["ph1"])
            assert recorded[4]["path"] == "/v2/orders/remove" and recorded[4]["body"] == {"ids": ["p1", "p2"]}
            assert recorded[5]["path"] == "/v2/orders/remove-by-hash" and recorded[5]["body"] == {"hashes": ["ph1"]}
            assert len(res["removed"]) == 2

            # 空列表不发请求
            before = len(recorded)
            assert await client.cancel_orders("PREDICT", ids=[], hashes=[]) == {"removed": [], "noop": [], "rejected": [], "pending": []}
            assert len(recorded) == before

            # get_order 路径同时兼容两套协议
            await client.get_order("PREDICT", "0xhash1")
            await client.get_order("LEGACY", "0xhash2")
            assert recorded[-2]["path"] == "/v2/orders/0xhash1"
            assert recorded[-1]["path"] == "/v1/orders/0xhash2"
            assert all(r["auth"].startswith("Bearer jwt-") for r in recorded)
        finally:
            await client.close()


async def test_cancel_orders_chunks_over_100(tmp_path):
    bodies: list[dict[str, Any]] = []

    async def handler(request: web.Request) -> web.Response:
        import json

        body = json.loads((await request.read()).decode("utf-8"))
        bodies.append({"path": request.path, "body": body})
        return web.json_response({"removed": body.get("ids") or body.get("data", {}).get("ids") or [], "noop": [], "rejected": [], "pending": []})

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        client.attach_auth(FakeAuth())
        try:
            ids = [f"id{i}" for i in range(205)]
            res = await client.cancel_orders("PREDICT", ids=ids)
            assert len(bodies) == 3
            assert [len(b["body"]["ids"]) for b in bodies] == [100, 100, 5]
            assert len(res["removed"]) == 205
            assert bodies[0]["path"] == "/v2/orders/remove"
        finally:
            await client.close()


async def test_list_open_orders_pagination(tmp_path):
    queries: list[dict[str, str]] = []

    async def handler(request: web.Request) -> web.Response:
        queries.append(dict(request.query))
        if request.query.get("after") is None:
            return web.json_response({"data": [{"id": "a"}, {"hash": "h2"}], "cursor": "page-2"})
        assert request.query.get("after") == "page-2"
        return web.json_response({"data": [{"orderId": "c"}], "cursor": None})

    async with local_api(handler) as base:
        client = _client(tmp_path, base)
        client.attach_auth(FakeAuth())
        try:
            orders = await client.list_open_orders("PREDICT", max_pages=5)
            assert [o.get("id") or o.get("orderId") for o in orders] == ["a", None, "c"]
            assert len(queries) == 2
            assert queries[0]["status"] == "OPEN" and queries[0]["first"] == "100"
            assert "after" not in queries[0]
            assert queries[1]["after"] == "page-2"
        finally:
            await client.close()


async def test_cancel_all_open_continues_other_protocol_but_reports_incomplete(tmp_path):
    requests_seen: list[tuple[str, str]] = []

    async def handler(request: web.Request) -> web.Response:
        requests_seen.append((request.method, request.path))
        if request.path == "/v1/orders" and request.method == "GET":
            return web.json_response({"error": "internal", "message": "boom"}, status=500)
        if request.path == "/v2/orders" and request.method == "GET":
            return web.json_response({"data": [{"id": "p1"}], "cursor": None})
        if request.path == "/v2/orders/remove" and request.method == "POST":
            return web.json_response({"removed": ["p1"], "noop": [], "rejected": [], "pending": []})
        return web.json_response({"error": "not_found"}, status=404)

    async with local_api(handler) as base:
        client = _client(tmp_path, base, max_retries=0)
        client.attach_auth(FakeAuth())
        try:
            with pytest.raises(PredictAPIError) as excinfo:
                await client.cancel_all_open()
            err = excinfo.value
            assert err.status == 502 and err.code == "cancel_all_incomplete" and err.path == "/orders/remove"
            assert "LEGACY" in err.message
            # 关键：PREDICT 协议仍然被继续处理并成功撤单
            assert ("POST", "/v2/orders/remove") in requests_seen
        finally:
            await client.close()


async def test_cancel_all_open_success_aggregates(tmp_path):
    async def handler(request: web.Request) -> web.Response:
        if request.method == "GET" and request.path == "/v1/orders":
            return web.json_response({"data": [{"id": "l1"}, {"orderHash": "0xlh2"}], "cursor": None})
        if request.method == "GET" and request.path == "/v2/orders":
            return web.json_response({"data": [{"order": {"hash": "0xph1"}}], "cursor": None})
        if request.method == "POST":
            body = await request.json()
            payload = body.get("data", body)
            values = payload.get("ids") or payload.get("hashes") or []
            return web.json_response({"removed": values, "noop": [], "rejected": [], "pending": []})
        return web.json_response({})

    async with local_api(handler) as base:
        client = _client(tmp_path, base, max_retries=0)
        client.attach_auth(FakeAuth())
        try:
            result = await client.cancel_all_open()
            assert result["scanned"] == 3
            assert len(result["removed"]) == 3 and result["rejected"] == []
        finally:
            await client.close()
