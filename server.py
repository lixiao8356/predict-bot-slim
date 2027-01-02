"""FastAPI 本地控制台服务。

路由：
- GET  /             暗黑量化控制台（static/index.html）
- GET  /api/status   活跃市场、时间进度、实时盘口、持仓、订单、盈亏日志、熔断状态
- POST /api/config   热更新策略参数（校验后原子写入 runtime_config.json 并立即生效）
- POST /api/toggle   单一启停按钮（{"running": true/false/null}；null 或缺省表示反转）
- POST /api/manual/order  手工 Maker 入场（client_request_id 幂等 + 每市场短互斥 + 风控复用）
- POST /api/manual/close  手工平仓（client_request_id 幂等 + 每市场短互斥 + 120s 冷却复用）
"""
from __future__ import annotations

import logging
import time
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import Body, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.middleware.base import BaseHTTPMiddleware

from api_client import PredictClient
from auth_signer import AuthSigner, SignerError
from broker import LiveBroker, PaperBroker
from config import ConfigManager, Settings
from engine import TradingEngine
from market_discovery import MarketDiscovery
from state_store import StateStore

logger = logging.getLogger("predict.server")

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
INDEX_PATH = STATIC_DIR / "index.html"


class ConfigUpdate(BaseModel):
    """所有字段可选；未提交的字段保持当前值。未知字段直接 422。"""

    model_config = ConfigDict(extra="forbid")

    timeframe: str | None = None
    entry_window_ratio: float | None = None
    max_entry_price: float | None = None
    min_depth_usdt: float | None = None
    order_usdt: float | None = None
    tp1_price: float | None = None
    tp1_ratio: float | None = None
    tp2_price: float | None = None
    stop_price: float | None = None
    stop_minutes_left: float | None = None
    max_daily_loss_usdt: float | None = None
    exit_mode: Literal["SPLIT", "FULL"] | None = None
    exit_policy: Literal["AUTO_TP_SL", "SETTLEMENT"] | None = None
    auto_order_type: Literal["DISCOUNT_LIMIT", "MARKET"] | None = None
    entry_signal_mode: Literal["PRICE_ONLY", "HYBRID_AND", "PATTERN_ONLY"] | None = None
    pattern_up_enabled: bool | None = None
    pattern_down_enabled: bool | None = None
    streak_enabled: bool | None = None
    streak_len: int | None = None
    boll_enabled: bool | None = None
    boll_mode: Literal["OFF", "MID_FILTER"] | None = None
    boll_period: int | None = None
    boll_std: float | None = None
    exit_on_boll_mid: bool | None = None
    doji_policy: Literal["SKIP", "CARRY"] | None = None
    money_management_mode: Literal["FLAT", "STAIR"] | None = None
    base_order_usdt: float | None = None
    stair_ladder: list[float] | None = None
    stair_win_policy: Literal["RESET_ON_WIN", "STEP_DOWN_ON_WIN"] | None = None
    max_order_usdt: float | None = None
    settlement_grace_seconds: float | None = None


class ToggleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    running: bool | None = None


class ManualOrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_request_id: str = Field(min_length=1, max_length=128)
    market_id: str | None = None
    outcome: str
    price: float | None = None
    qty: float | None = None
    amount_usdt: float | None = None
    order_type: Literal["LIMIT_MAKER", "MARKET_BUY"] | None = None
    post_only: bool = True
    allow_taker: bool = False
    price_offset_ticks: int = 0
    max_slippage_ticks: int = Field(default=2, ge=0, le=20)


class ManualCloseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_request_id: str = Field(min_length=1, max_length=128)
    market_id: str | None = None


class CancelOrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    local_order_id: str = Field(min_length=1, max_length=128)
    reason: str | None = Field(default=None, max_length=200)
    client_request_id: str | None = Field(default=None, min_length=1, max_length=128)


class CancelAllOrdersRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    market_id: str | None = None
    reason: str | None = Field(default=None, max_length=200)
    client_request_id: str | None = Field(default=None, min_length=1, max_length=128)


class TradingModeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["SIM", "LIVE"]
    client_request_id: str = Field(min_length=1, max_length=128)
    reason: str | None = Field(default=None, max_length=200)


class StreakStrategyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    client_request_id: str = Field(min_length=1, max_length=128)
    enabled: bool | None = None
    discount_ticks: int | None = Field(default=None, ge=0, le=100)
    max_entry_price_cap: float | None = None
    double_take_profit: bool | None = None
    settlement_fallback: bool | None = None


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; "
            "connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'",
        )
        return response


def _validation_detail(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        first = exc.errors()[0] if exc.errors() else {}
        location = ".".join(str(x) for x in first.get("loc", ()) if x not in ("__root__",))
        message = first.get("msg", str(exc))
        return f"{location}: {message}" if location else message
    return str(exc)




def _json_sanitize(obj):
    """Make snapshot JSON-safe (NaN/Inf/bytes/sets/exceptions)."""
    import math as _math
    if obj is None or isinstance(obj, (str, bool, int)):
        return obj
    if isinstance(obj, float):
        return obj if _math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {str(k): _json_sanitize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [_json_sanitize(v) for v in obj]
    if isinstance(obj, (bytes, bytearray)):
        return obj.decode("utf-8", errors="replace")
    if isinstance(obj, BaseException):
        return f"{type(obj).__name__}: {obj}"
    try:
        if hasattr(obj, "item"):
            return _json_sanitize(obj.item())
    except Exception:
        pass
    return str(obj)


def app_state_config_dict(request: Request) -> dict[str, Any]:
    try:
        return request.app.state.config_manager.status_dict()
    except Exception:
        return {}


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    return default


def _cleanup_options_from_body(body: dict[str, Any]) -> dict[str, Any]:
    opts: dict[str, Any] = {}
    source = body.get("source")
    if source is not None and str(source).strip() != "":
        src = str(source).strip().upper()
        if src in ("ALL", "*", "BOTH"):
            opts["source"] = "ALL"
        elif src in ("LIVE", "SIM"):
            opts["source"] = src
        else:
            raise ValueError("source must be LIVE, SIM or ALL")
    for key in (
        "keep_days", "older_than_days", "start_ts", "end_ts",
        "from_ts", "to_ts", "before_ts", "after_ts", "backup_dir", "reason",
    ):
        if key in body and body[key] is not None and body[key] != "":
            opts[key] = body[key]
    return opts


def create_app(settings: Settings | None = None) -> FastAPI:
    app_settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        logging.getLogger("predict").setLevel(getattr(logging, app_settings.log_level, logging.INFO))
        logging.getLogger("predict").info(
            "启动 Predict 机器人服务：mode=%s api_base=%s db=%s",
            "DRY_RUN" if app_settings.dry_run else "LIVE",
            app_settings.api_base,
            app_settings.db_path,
        )
        if not app_settings.dry_run and not app_settings.has_usable_api_key():
            raise RuntimeError("实盘模式 DRY_RUN=false 需要配置可用的 PREDICT_API_KEY（仅从 .env 读取）")

        config_manager = ConfigManager(app_settings)
        config_manager.ensure_runtime_file()
        store = StateStore(app_settings.db_path)
        client = PredictClient(app_settings)
        try:
            signer = AuthSigner(app_settings, client)
        except SignerError:
            store.close()
            await client.close()
            raise
        # Safe startup: do NOT start trading or auth refresh loop automatically.
        # Trading mode is restored by engine from persisted confirmation (confirmed LIVE -> LIVE, else SIM).
        paper_broker: Any = PaperBroker(app_settings, store, signer)
        broker = paper_broker
        discovery = MarketDiscovery(app_settings, client, broker, config_manager)
        engine = TradingEngine(
            app_settings,
            config_manager,
            store,
            signer,
            client,
            broker,
            discovery,
            paper_broker=paper_broker,
            live_broker=None,
            trading_mode=None,
        )

        app.state.settings = app_settings
        app.state.config_manager = config_manager
        app.state.store = store
        app.state.client = client
        app.state.signer = signer
        app.state.broker = broker
        app.state.discovery = discovery
        app.state.engine = engine

        # signer refresh loop is started only when explicitly switching to LIVE.
        await engine.start()
        try:
            yield
        finally:
            await engine.shutdown()
            await signer.stop_refresh_loop()
            await client.close()
            store.close()
            logger.info("Predict 机器人服务已关闭")

    app = FastAPI(
        title="Predict.fun 多周期折价低吸机器人",
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/api/docs",
        redoc_url=None,
        openapi_url="/api/openapi.json",
    )
    app.state.settings = app_settings
    app.add_middleware(SecurityHeadersMiddleware)

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        if not INDEX_PATH.exists():
            raise HTTPException(status_code=404, detail="static/index.html 不存在")
        return FileResponse(INDEX_PATH, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})

    @app.get("/api/status")
    async def get_status(request: Request) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        t0 = time.perf_counter()
        cache_hit = None
        try:
            if hasattr(engine, "get_status_snapshot_cached"):
                snap = await asyncio.to_thread(engine.get_status_snapshot_cached, 2.0, False)
            else:
                snap = await asyncio.to_thread(engine.snapshot)
            cache_hit = bool(snap.get("snapshot_cache_hit")) if isinstance(snap, dict) else None
        except Exception as exc:
            now = time.time()
            try:
                engine.record_log("error", "api", f"/api/status snapshot failed: {type(exc).__name__}: {exc}", now)
            except Exception:
                pass
            snap = {
                "ok": False,
                "error": f"status_snapshot_failed:{type(exc).__name__}",
                "server_time": now,
                "server_time_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
                "trading_mode": getattr(engine, "trading_mode", "SIM"),
                "running": bool(getattr(engine, "_running", False)),
                "market": None,
                "position": {"state": "FLAT"},
                "daily": {},
                "config": app_state_config_dict(request),
            }
        try:
            resp = JSONResponse(_json_sanitize(snap), headers={"Cache-Control": "no-store"})
        except Exception as exc:
            resp = JSONResponse({
                "ok": False,
                "error": f"status_serialize_failed:{type(exc).__name__}",
                "server_time": time.time(),
                "trading_mode": getattr(engine, "trading_mode", "SIM"),
            }, headers={"Cache-Control": "no-store"})
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if dt_ms >= 300 or cache_hit is False:
            try:
                engine.record_log("warning" if dt_ms >= 1000 else "info", "api", f"/api/status {dt_ms:.1f}ms cache_hit={cache_hit}", time.time())
            except Exception:
                pass
        return resp

    @app.post("/api/history_pnl/reset")
    async def reset_history_pnl(request: Request) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        confirm = _as_bool(body.get("confirm"), False)
        client_request_id = str(body.get("client_request_id") or "").strip()
        reason = str(body.get("reason") or "").strip()
        cleanup = _as_bool(body.get("cleanup"), False)
        cleanup_dry_run = _as_bool(body.get("dry_run"), False)
        try:
            cleanup_opts = _cleanup_options_from_body(body)
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        if not client_request_id:
            return JSONResponse({"ok": False, "error": "client_request_id is required"}, status_code=400)
        if not confirm:
            return JSONResponse({"ok": False, "error": "confirm=true is required"}, status_code=400)
        try:
            reset_kwargs = {"client_request_id": client_request_id, "confirm": confirm, "reason": reason}
            reset_backup_dir = cleanup_opts.get("backup_dir")
            if reset_backup_dir:
                reset_kwargs["backup_dir"] = reset_backup_dir
            result = await asyncio.to_thread(engine.reset_history_pnl, **reset_kwargs)
            if cleanup and hasattr(engine, "cleanup_history_data"):
                try:
                    cleanup_opts.setdefault("reason", reason or "reset_with_cleanup")
                    result["cleanup"] = await asyncio.to_thread(
                        engine.cleanup_history_data,
                        dry_run=cleanup_dry_run,
                        **cleanup_opts,
                    )
                except Exception as cleanup_exc:
                    result["cleanup"] = {"ok": False, "error": f"{type(cleanup_exc).__name__}: {cleanup_exc}"}
            try:
                await asyncio.to_thread(engine.refresh_status_cache)
            except Exception:
                pass
            return JSONResponse(result, headers={"Cache-Control": "no-store"})
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        except Exception as exc:
            now = time.time()
            try:
                engine.record_log("error", "api", f"/api/history_pnl/reset failed: {type(exc).__name__}: {exc}", now)
            except Exception:
                pass
            return JSONResponse({"ok": False, "error": f"reset_failed:{type(exc).__name__}: {exc}"}, status_code=500)

    @app.post("/api/history_cleanup")
    async def history_cleanup(request: Request) -> JSONResponse:
        """Safe historical cleanup: dry-run by default; confirm+backup required for mutation."""
        engine: TradingEngine = request.app.state.engine
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        dry_run = _as_bool(body.get("dry_run"), True)
        confirm = _as_bool(body.get("confirm"), False)
        try:
            opts = _cleanup_options_from_body(body)
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        if (not dry_run) and (not confirm):
            return JSONResponse({"ok": False, "error": "confirm=true is required when dry_run=false"}, status_code=400)
        opts.setdefault("reason", str(body.get("reason") or "manual_cleanup"))
        try:
            result = await asyncio.to_thread(
                engine.cleanup_history_data,
                dry_run=dry_run,
                **opts,
            )
            if not dry_run:
                try:
                    await asyncio.to_thread(engine.refresh_status_cache)
                except Exception:
                    pass
            status_code = 200 if result.get("ok") else (500 if result.get("error") == "backup_failed" else 400)
            return JSONResponse(result, status_code=status_code, headers={"Cache-Control": "no-store"})
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        except Exception as exc:
            now = time.time()
            try:
                engine.record_log("error", "api", f"/api/history_cleanup failed: {type(exc).__name__}: {exc}", now)
            except Exception:
                pass
            return JSONResponse({"ok": False, "error": f"cleanup_failed:{type(exc).__name__}: {exc}"}, status_code=500)

    @app.get("/api/health", include_in_schema=False)
    async def health(request: Request) -> dict[str, Any]:
        engine: TradingEngine = request.app.state.engine
        return {"ok": True, "running": engine.running, "dry_run": app_settings.dry_run}

    @app.post("/api/config")
    async def update_config(request: Request, payload: ConfigUpdate) -> JSONResponse:
        config_manager: ConfigManager = request.app.state.config_manager
        engine: TradingEngine = request.app.state.engine
        patch = payload.model_dump(exclude_none=True)
        if not patch:
            raise HTTPException(status_code=422, detail="没有需要更新的策略参数")
        # bool 在 Python 中是 int 子类；Pydantic 已按 float/str 字段转换，这里无需额外处理
        before = config_manager.get().model_dump()
        try:
            updated = await config_manager.update(patch)
        except (ValueError, ValidationError) as exc:
            raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"写入 runtime_config.json 失败：{type(exc).__name__}") from exc
        changed = [key for key in patch if before.get(key) != getattr(updated, key)]
        engine.record_log(
            "success",
            "config",
            f"参数热更新成功并已落盘 runtime_config.json：{', '.join(changed) if changed else '值未变化'}",
        )
        cfg_status = config_manager.status_dict()
        try:
            await asyncio.to_thread(engine.refresh_status_cache)
        except Exception:
            pass
        return JSONResponse(
            {
                "ok": True,
                "config": cfg_status["config"],
                "config_meta": {
                    "runtime_path": cfg_status["runtime_path"],
                    "loaded_from_runtime": cfg_status["loaded_from_runtime"],
                    "error": cfg_status["error"],
                    "updated_at": cfg_status["updated_at"],
                },
                "changed": changed,
            }
        )

    @app.post("/api/toggle")
    async def toggle(request: Request, payload: ToggleRequest | None = Body(default=None)) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        if payload is None or payload.running is None:
            target = not engine.running
        else:
            target = bool(payload.running)
        await engine.set_running(target)
        try:
            await asyncio.to_thread(engine.refresh_status_cache)
        except Exception:
            pass
        return JSONResponse({"ok": True, "running": engine.running, "requested": target})

    @app.get("/api/trading_mode")
    async def get_trading_mode(request: Request) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        body = await engine.trading_mode_status()
        body["ok"] = True
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    @app.post("/api/trading_mode")
    async def set_trading_mode(request: Request, payload: TradingModeRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        status_code, body = await engine.switch_trading_mode(
            mode=payload.mode,
            client_request_id=payload.client_request_id,
            reason=payload.reason or "",
        )
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.get("/api/streak_strategy")
    async def get_streak_strategy(request: Request) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        body = await engine.get_streak_strategy()
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    @app.post("/api/streak_strategy")
    async def update_streak_strategy(request: Request, payload: StreakStrategyRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        patch = payload.model_dump(exclude_none=True)
        client_request_id = patch.pop("client_request_id")
        status_code, body = await engine.update_streak_strategy(client_request_id=client_request_id, patch=patch)
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.post("/api/manual/order")
    async def manual_order(request: Request, payload: ManualOrderRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        status_code, body = await engine.manual_order(
            client_request_id=payload.client_request_id,
            market_id=payload.market_id,
            outcome=payload.outcome,
            price=payload.price,
            qty=payload.qty,
            amount_usdt=payload.amount_usdt,
            order_type=payload.order_type,
            post_only=payload.post_only,
            allow_taker=payload.allow_taker,
            price_offset_ticks=payload.price_offset_ticks,
            max_slippage_ticks=payload.max_slippage_ticks,
        )
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.post("/api/manual/close")
    async def manual_close(request: Request, payload: ManualCloseRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        status_code, body = await engine.manual_close(
            client_request_id=payload.client_request_id,
            market_id=payload.market_id,
        )
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.post("/api/orders/cancel")
    async def cancel_order(request: Request, payload: CancelOrderRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        local_order_id = str(payload.local_order_id or "").strip()
        if not local_order_id:
            return JSONResponse(
                {"ok": False, "error": "local_order_id 不能为空", "code": "BAD_REQUEST"},
                status_code=400,
                headers={"Cache-Control": "no-store"},
            )
        status_code, body = await engine.cancel_order_manual(
            local_order_id=local_order_id,
            reason=payload.reason or "手工撤单",
            client_request_id=payload.client_request_id,
        )
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    @app.post("/api/orders/cancel_all")
    async def cancel_all_orders(request: Request, payload: CancelAllOrdersRequest) -> JSONResponse:
        engine: TradingEngine = request.app.state.engine
        status_code, body = await engine.cancel_all_manual(
            market_id=payload.market_id,
            reason=payload.reason or "手工全部撤单",
            client_request_id=payload.client_request_id,
        )
        return JSONResponse(body, status_code=status_code, headers={"Cache-Control": "no-store"})

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    return app


# uvicorn / 测试导入入口。使用 `python server.py` 启动时同样复用该实例。
app = create_app()


def main() -> None:
    import uvicorn

    settings = app.state.settings
    uvicorn.run(app, host=settings.host, port=settings.port, log_level=settings.log_level.lower())


if __name__ == "__main__":
    main()
