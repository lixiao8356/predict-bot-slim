#!/usr/bin/env python3
"""Predict.fun 多周期折价低吸机器人 - 自检脚本。

特点：
- 所有本地检查使用临时目录（SQLite / runtime_config.json），不触碰真实数据库与配置；
- 强制 DRY_RUN=true、不读取 .env、不读取私钥、不发送任何真实订单；
- 覆盖：静态文件、配置与三表、EIP-712 向量、DRY_RUN 签名保护、固定时钟 6 周期策略仿真、
  真实 uvicorn 随机端口 REST 冒烟；
- 网络探测（仅公开、无密钥）：主网无 Key 鉴权门禁、Testnet 公共只读接口、WS 握手可达性。
  网络探测异常只记为 WARN，不影响本地功能判定。

退出码：0 = 无 FAIL（允许 WARN）；1 = 存在 FAIL。
"""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import re
import shutil
import socket
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
if hasattr(sys.stderr, "reconfigure"):
    try:
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

import aiohttp
from eth_abi import encode as abi_encode
from eth_utils import keccak

import auth_signer as auth_mod
from api_client import PredictClient
from auth_signer import AuthSigner, SignerError, build_order_typed_data, contract_for, hash_typed_data
from broker import PaperBroker
from config import ConfigManager, Settings, StrategyConfig, _ENV_STRATEGY_MAP
from engine import TradingEngine
from market_discovery import MarketDiscovery
from models import Market
from settlement_store import AuxStore, aux_db_path_for
from state_store import StateStore

ROOT = Path(__file__).resolve().parent
MAINNET_BASE = "https://api.predict.fun"
TESTNET_BASE = "https://api-testnet.predict.fun"
MAINNET_WS = "wss://ws.predict.fun/ws"


# ====================================================================== 报告
class Report:
    def __init__(self) -> None:
        self.items: list[tuple[str, str, str]] = []

    def add(self, status: str, name: str, detail: str = "") -> None:
        assert status in ("PASS", "WARN", "FAIL")
        self.items.append((status, name, detail))
        line = f"[{status}] {name}"
        if detail:
            line += f" — {detail}"
        print(line, flush=True)

    def counts(self) -> dict[str, int]:
        return {key: sum(1 for s, _, _ in self.items if s == key) for key in ("PASS", "WARN", "FAIL")}


async def _run_check(report: Report, name: str, fn: Callable[[], Awaitable[str]]) -> None:
    try:
        detail = await fn()
        report.add("PASS", name, detail or "")
    except Exception as exc:  # 本地检查异常即 FAIL
        report.add("FAIL", name, f"{type(exc).__name__}: {exc}")


# ====================================================================== 公共辅助
class Clock:
    def __init__(self, value: float) -> None:
        self.now = float(value)

    def __call__(self) -> float:
        return self.now

    def set(self, value: float) -> None:
        self.now = float(value)


def _settings(tmp: Path, **overrides: Any) -> Settings:
    base = Settings(
        api_key="",
        private_key="",
        wallet_address="",
        chain_id=56,
        api_base=MAINNET_BASE,
        ws_base=MAINNET_WS,
        dry_run=True,
        auto_start=False,
        allow_synthetic_fallback=True,
        host="127.0.0.1",
        port=0,
        log_level="WARNING",
        db_path=str(tmp / "predict_bot.db"),
        runtime_config_path=str(tmp / "runtime_config.json"),
        env_file=str(tmp / ".env"),
        request_timeout=1.0,
        max_retries=1,
        retry_base_delay=0.0,
        retry_max_delay=0.0,
        poll_interval=0.05,
        discovery_interval=1.0,
        http_max_pages=2,
    )
    return dataclasses.replace(base, **overrides)


def _market(market_id: str = "SELFTEST-5M", *, protocol: str = "PREDICT", timeframe: str = "5m", start: float = 1000.0, end: float = 1300.0) -> Market:
    title = f"Bitcoin Up or Down - {timeframe}"
    return Market(
        market_id=market_id,
        title=title,
        condition_id="0x" + "ab" * 32,
        timeframe=timeframe,
        start_ts=float(start),
        end_ts=float(end),
        yes_token_id="1111111111111111111",
        no_token_id="2222222222222222222",
        protocol=protocol,  # type: ignore[arg-type]
        category_slug=f"bitcoin-up-or-down-{timeframe}",
        series_slug=f"btc-updown-{timeframe}",
        decimal_precision=2,
        fee_rate_bps=0,
        maker_fee_bps=0,
        source="synthetic",
        question=title,
        raw={},
    )


def _eip712_parts(td: dict[str, Any]) -> tuple[str, str, str]:
    primary = td["primaryType"]
    domain_fields = [(f["name"], f["type"]) for f in td["types"]["EIP712Domain"]]
    fields = [(f["name"], f["type"]) for f in td["types"][primary]]

    def enc(type_name: str, fields_: list[tuple[str, str]], source: dict[str, Any]) -> bytes:
        types = ["bytes32"]
        values: list[Any] = [keccak(text=auth_mod._type_string(type_name, fields_))]
        for name, typ in fields_:
            types.append("bytes32" if typ == "string" else typ)
            values.append(auth_mod._eip712_value(typ, source[name]))
        return keccak(abi_encode(types, values))

    dsep = enc("EIP712Domain", domain_fields, td["domain"])
    shash = enc(primary, fields, td["message"])
    digest = keccak(b"\x19\x01" + dsep + shash)
    return "0x" + dsep.hex(), "0x" + shash.hex(), "0x" + digest.hex()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# ====================================================================== 本地检查
async def check_files() -> str:
    required = [
        "requirements.txt",
        ".env.example",
        "config.py",
        "state_store.py",
        "kline_provider.py",
        "settlement_store.py",
        "auth_signer.py",
        "market_discovery.py",
        "broker.py",
        "engine.py",
        "server.py",
        "static/index.html",
        "selftest.py",
    ]
    missing = [name for name in required if not (ROOT / name).is_file()]
    assert not missing, f"缺少文件：{missing}"
    env_lines = {line.strip() for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines() if line.strip() and not line.strip().startswith("#")}
    for needle in (
        "PREDICT_API_KEY=",
        "PREDICT_PRIVATE_KEY=",
        "PREDICT_API_BASE=https://api.predict.fun",
        "PREDICT_WS_BASE=wss://ws.predict.fun/ws",
        "DRY_RUN=true",
    ):
        assert needle in env_lines, f".env.example 缺少 {needle}"
    env_names = {line.split("=", 1)[0].strip(): line for line in env_lines if "=" in line}
    missing_env = [env_name for env_name, _ in _ENV_STRATEGY_MAP.values() if env_name not in env_names]
    assert not missing_env, f".env.example 缺少策略环境变量：{missing_env}"
    html = (ROOT / "static/index.html").read_text(encoding="utf-8")
    for marker in (
        'id="toggleBtn"',
        'id="configForm"',
        'id="timelineSegments"',
        "/api/status",
        "/api/config",
        "/api/toggle",
        "/api/manual/order",
        "/api/manual/close",
        'id="topStatusBar"',
        'id="statusBoll"',
        'id="statusMoney"',
        'id="statusCooldown"',
        'id="statusBreaker"',
        'id="manualBuyError"',
        'id="manualCloseError"',
        "readForm",
        "fillForm",
        "SETTLEMENT",
        "PENDING_SETTLEMENT",
        "布林中轨",
        "相对位置",
        "资金管理",
        "档位",
        "冷却",
        "熔断",
        "防抖",
        "手工交易",
        "手工平仓",
    ):
        assert marker in html, f"static/index.html 缺少 {marker}"
    assert "http://cdn" not in html and "https://cdn" not in html, "static/index.html 不得引用外部 CDN"
    return f"必需文件 {len(required)} 个齐全；.env.example 必填项/DRY_RUN/全部 {len(_ENV_STRATEGY_MAP)} 个策略环境变量齐全；控制台包含状态栏、规则区、手工交易区与防抖/幂等关键字"


async def check_config_and_schema(tmp: Path) -> str:
    work = tmp / "schema"
    work.mkdir(parents=True, exist_ok=True)
    settings = _settings(work)
    assert settings.dry_run is True and settings.has_usable_api_key() is False and settings.has_usable_private_key() is False
    manager = ConfigManager(settings)
    assert manager.ensure_runtime_file() is True
    runtime = json.loads((work / "runtime_config.json").read_text(encoding="utf-8"))
    assert set(runtime) == set(StrategyConfig.model_fields)
    assert runtime["max_entry_price"] == 0.32 and runtime["timeframe"] == "5m"
    cfg = manager.get()
    assert cfg.effective_stop_minutes == 1.0 and cfg.effective_stop_seconds == 60.0
    assert len(StrategyConfig.model_fields) == 30
    # 配置契约：StrategyConfig / ConfigUpdate / public_dict 字段一致
    from server import ConfigUpdate

    assert ConfigUpdate.model_config.get("extra") == "forbid"
    assert set(StrategyConfig.model_fields) == set(ConfigUpdate.model_fields), "ConfigUpdate 与 StrategyConfig 字段集不一致"
    pub = cfg.public_dict()
    assert set(StrategyConfig.model_fields).issubset(pub), "public_dict 缺少策略字段"
    for derived in ("effective_stop_minutes", "effective_stop_seconds", "effective_boll_filter", "settlement_mode", "timeframe_seconds"):
        assert derived in pub, f"public_dict 缺少派生字段 {derived}"
    # 前端 data-key 集合与后端字段集严格一致
    html = (ROOT / "static/index.html").read_text(encoding="utf-8")
    html_keys = set(re.findall(r'data-key="([a-z0-9_]+)"', html))
    assert html_keys == set(StrategyConfig.model_fields), f"前端字段集不一致：缺少 {set(StrategyConfig.model_fields) - html_keys}，多余 {html_keys - set(StrategyConfig.model_fields)}"
    assert "querySelectorAll" in html and "[data-key]" in html, "前端 readForm/fillForm 未基于 [data-key] 动态读取"
    # 非法热更新必须被拒绝且不影响已有配置
    for bad in (
        {"entry_window_ratio": 0.51},
        {"max_entry_price": 0.46},
        {"tp1_price": 0.61},
        {"exit_policy": "INVALID"},
        {"entry_signal_mode": "BAD"},
        {"money_management_mode": "MARTINGALE"},
        {"stair_win_policy": "BAD"},
        {"doji_policy": "BAD"},
        {"boll_mode": "BAD"},
        {"stair_ladder": []},
        {"stair_ladder": [2, 1]},
        {"stair_ladder": [1, -2]},
        {"streak_len": 1},
        {"boll_period": 4},
        {"settlement_grace_seconds": -1},
        {},
        {"nope": 1},
    ):
        try:
            await manager.update(bad)
        except Exception:
            pass
        else:
            raise AssertionError(f"非法配置未被拒绝：{bad}")
        try:
            ConfigUpdate.model_validate(bad or {"nope": 1})
        except Exception:
            pass
        else:
            # 业务校验由 ConfigManager/StrategyConfig 负责；ConfigUpdate 本身只负责类型与 extra=forbid
            if "nope" in bad:
                raise AssertionError("ConfigUpdate 未拒绝未知字段 nope")
    assert manager.get().max_entry_price == 0.32
    assert json.loads((work / "runtime_config.json").read_text(encoding="utf-8"))["max_entry_price"] == 0.32
    # 合法热更新 + 5m 强制止损窗
    updated = await manager.update({"max_entry_price": 0.30, "tp1_price": 0.46, "timeframe": "5m"})
    assert updated.max_entry_price == 0.30 and updated.tp1_price == 0.46 and updated.effective_stop_minutes == 1.0
    updated15 = await manager.update({"timeframe": "15m"})
    assert updated15.effective_stop_minutes == 10.0
    # 新策略字段真实热更新与 public_dict 回显
    new_cfg = await manager.update(
        {
            "exit_policy": "SETTLEMENT",
            "settlement_grace_seconds": 12.0,
            "entry_signal_mode": "PATTERN_ONLY",
            "pattern_up_enabled": True,
            "pattern_down_enabled": False,
            "streak_enabled": True,
            "streak_len": 4,
            "boll_enabled": True,
            "boll_mode": "MID_FILTER",
            "boll_period": 20,
            "boll_std": 2.5,
            "exit_on_boll_mid": True,
            "doji_policy": "CARRY",
            "money_management_mode": "STAIR",
            "base_order_usdt": 7.0,
            "stair_ladder": [1.0, 2.0, 4.0],
            "stair_win_policy": "STEP_DOWN_ON_WIN",
            "max_order_usdt": 15.0,
        }
    )
    new_pub = new_cfg.public_dict()
    assert new_pub["settlement_mode"] is True and new_pub["effective_boll_filter"] is True
    assert new_pub["stair_ladder"] == [1.0, 2.0, 4.0] and new_pub["stair_win_policy"] == "STEP_DOWN_ON_WIN"
    assert new_pub["doji_policy"] == "CARRY" and new_pub["settlement_grace_seconds"] == 12.0
    assert new_pub["pattern_down_enabled"] is False and new_pub["exit_on_boll_mid"] is True
    assert json.loads((work / "runtime_config.json").read_text(encoding="utf-8"))["stair_ladder"] == [1.0, 2.0, 4.0]

    store = StateStore(settings.db_path)
    try:
        tables = store.schema_tables()
        assert set(tables) == {"positions", "orders", "daily_stats"}, f"表集合异常：{set(tables)}"
        assert {"market_id", "state", "entry_price", "total_qty", "remaining_qty", "realized_pnl"}.issubset(tables["positions"])
        assert {"local_order_id", "exchange_order_hash", "exchange_order_id", "side", "purpose", "price", "qty", "status", "protocol", "dry_run"}.issubset(tables["orders"])
        assert {"trade_date", "realized_pnl", "trades", "circuit_breaker"}.issubset(tables["daily_stats"])
    finally:
        store.close()
    aux = AuxStore(aux_db_path_for(settings.db_path))
    try:
        aux_tables = set(aux.schema_tables())
        assert aux_tables == {"settlement_positions", "settlement_ledger", "stair_state", "manual_requests"}
        assert "positions" not in aux_tables and "orders" not in aux_tables and "daily_stats" not in aux_tables
    finally:
        aux.close()
    return "runtime_config.json 生成 30 项默认值；非法热更新/ConfigUpdate 未知字段全部拒绝；ConfigUpdate/StrategyConfig/public_dict 字段一致且前端 30 个 data-key 完全匹配；SQLite 主库三表与独立 aux 四表隔离"


async def check_eip712() -> str:
    maker = "0x1111111111111111111111111111111111111111"
    legacy = build_order_typed_data(
        "LEGACY",
        chain_id=56,
        maker=maker,
        token_or_position_id="1000000000000000000",
        maker_amount=4_000_000_000_000_000_000,
        taker_amount=10_000_000_000_000_000_000,
        side=0,
        salt=123456789,
        expiration=4102444800,
        fee_rate_bps=200,
    )
    legacy_type = "0x" + keccak(text=auth_mod._type_string("Order", auth_mod.LEGACY_ORDER_TYPES)).hex()
    assert legacy_type == "0xa852566c4e14d00869b6db0220888a9090a13eccdaea03713ff0a3d27bf9767c"
    dsep_l, _, legacy_hash = _eip712_parts(legacy)
    assert dsep_l == "0x61e5a410200861954c73b7ec87a9054507b7b09d95035434808a719bf33bac8b"
    assert legacy_hash == "0xe6a0edf257e9904e5fd4a1b8fdc3dd092e8789c4fa596ff6275097515ee4fd34"
    assert hash_typed_data(legacy) == legacy_hash

    predict = build_order_typed_data(
        "PREDICT",
        chain_id=56,
        maker=maker,
        token_or_position_id="1000000000000000000",
        maker_amount=4_000_000_000_000_000_000,
        taker_amount=10_000_000_000_000_000_000,
        side=0,
        salt=123456789,
        expiration=1800000000,
    )
    predict_type = "0x" + keccak(text=auth_mod._type_string("Order", auth_mod.PREDICT_ORDER_TYPES)).hex()
    assert predict_type == "0x9ab1ba8d65955fd76cf6c006a1e569783857baf3681420f06fe2b89358a7a531"
    _, predict_struct, predict_hash = _eip712_parts(predict)
    assert predict_struct == "0x77e55d846aa0d0b7969e0e4cefa01c12ed49e77b421b5289c3c4326a15330473"
    assert hash_typed_data(predict) == predict_hash
    assert contract_for("LEGACY", 56) == "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689"
    assert contract_for("PREDICT", 56) == "0x00000000009b45227835cf7dFfe6385d4EE937CC"
    return f"LEGACY 完整 hash {legacy_hash[:10]}…{legacy_hash[-4:]}；PREDICT struct {predict_struct[:10]}…{predict_struct[-4:]}；type hash 与合约地址匹配官方文档"


async def check_dry_run_signer(tmp: Path) -> str:
    settings = _settings(tmp, dry_run=True)
    # 故意放一个无效私钥：DRY_RUN 不得读取 / 使用它
    settings_bad_key = dataclasses.replace(settings, private_key="0xnot-a-real-key")
    signer = AuthSigner(settings_bad_key, clock=lambda: 5000.0)
    assert signer.dry_run is True
    assert signer._account is None, "DRY_RUN 不应加载钱包私钥"
    assert signer.maker_address == "0x000000000000000000000000000000000000dEaD"
    assert await signer.authenticate() is None
    zero_sig = "0x" + "00" * 65
    for protocol in ("LEGACY", "PREDICT"):
        market = _market(f"DRY-{protocol}", protocol=protocol)
        req = signer.build_limit_order(
            market=market,
            outcome="YES",
            side="BUY",
            price=0.27,
            qty=18.51,
            purpose="ENTRY",
            is_post_only=True,
            now_ts=5000.0,
            salt=7,
        )
        assert req.simulated is True and req.is_post_only is True and req.signature == zero_sig
        body = req.request_body["data"] if protocol == "LEGACY" else req.request_body
        assert body["isPostOnly"] is True
        assert req.order_hash == hash_typed_data(req.typed_data)
        assert req.exchange_path == ("/v1/orders" if protocol == "LEGACY" else "/v2/orders")
        try:
            signer.build_limit_order(
                market=market,
                outcome="YES",
                side="BUY",
                price=0.27,
                qty=18.51,
                purpose="ENTRY",
                is_post_only=False,
                now_ts=5000.0,
            )
        except SignerError:
            pass
        else:
            raise AssertionError(f"{protocol} 入场挂单未强制 isPostOnly=True")
    # 实盘安全边界：缺少私钥直接拒绝
    try:
        AuthSigner(_settings(tmp, dry_run=False, private_key=""))
    except SignerError:
        pass
    else:
        raise AssertionError("实盘模式缺少私钥时未拒绝启动")
    return "DRY_RUN 不加载私钥、不请求认证、占位签名；LEGACY/PREDICT 入场均强制 isPostOnly=True；非 PostOnly 入场被拒"


async def check_policy_simulation(tmp: Path) -> str:
    work = tmp / "simulation"
    work.mkdir(parents=True, exist_ok=True)
    origin = 2_000_000.0
    clock = Clock(origin)
    settings = _settings(work, poll_interval=0.05)
    config_manager = ConfigManager(settings)
    config_manager.ensure_runtime_file()
    store = StateStore(settings.db_path)
    client = PredictClient(settings)
    signer = AuthSigner(settings, client, clock=clock)
    client.attach_auth(signer)
    broker = PaperBroker(settings, store, signer, clock=clock)
    discovery = MarketDiscovery(settings, client, broker, config_manager, clock=clock)
    engine = TradingEngine(settings, config_manager, store, signer, client, broker, discovery, clock=clock)
    try:
        assert await engine.set_running(True, origin) is True
        for i in range(900):  # 1800 秒 = 6 个 5m 周期，每 2 秒一 tick
            now = origin + i * 2.0
            clock.set(now)
            await engine.step(now)

        prefix = f"SYN-5m-{int(origin)}-"
        positions = {p.market_id: p for p in store.list_positions(include_flat=True)}
        for cycle in range(6):
            assert prefix + str(cycle) in positions, f"缺少模拟周期 {cycle}"
        for cycle, outcome in ((0, "YES"), (4, "NO")):
            p = positions[prefix + str(cycle)]
            assert p.state == "FLAT" and p.outcome == outcome and abs(p.remaining_qty) < 1e-9
            assert abs(p.realized_pnl - 3.3318) < 1e-6, f"盈利周期 {cycle} 盈亏异常：{p.realized_pnl}"
            assert abs(p.total_qty - 18.51) < 1e-9
        for cycle, outcome in ((1, "NO"), (3, "YES")):
            p = positions[prefix + str(cycle)]
            assert p.state == "FLAT" and p.outcome == outcome and abs(p.remaining_qty) < 1e-9
            assert abs(p.realized_pnl + 2.2212) < 1e-6, f"亏损周期 {cycle} 盈亏异常：{p.realized_pnl}"
        for cycle in (2, 5):
            p = positions[prefix + str(cycle)]
            assert p.total_qty == 0.0 and p.remaining_qty == 0.0 and abs(p.realized_pnl) < 1e-9

        orders = store.list_orders()
        assert len(orders) == 8, f"应有 8 笔成交，实际 {len(orders)}"
        assert all(o.status == "FILLED" and o.protocol == "PREDICT" and o.dry_run is True for o in orders)
        buys = [o for o in orders if o.side == "BUY"]
        sells = [o for o in orders if o.side == "SELL"]
        assert len(buys) == 4 and all(o.is_post_only is True and o.purpose == "ENTRY" and o.price == 0.27 and o.qty == 18.51 for o in buys)
        assert len(sells) == 4 and all(o.is_post_only is False for o in sells)
        by_market: dict[str, list] = {}
        for o in orders:
            by_market.setdefault(o.market_id, []).append(o)
        for cycle in (0, 4):
            purposes = [o.purpose for o in by_market[prefix + str(cycle)]]
            assert purposes == ["TP", "ENTRY"], f"盈利周期订单序列异常：{purposes}"
        for cycle in (1, 3):
            purposes = [o.purpose for o in by_market[prefix + str(cycle)]]
            assert purposes == ["STOP", "ENTRY"], f"亏损周期订单序列异常：{purposes}"
            stop = next(o for o in by_market[prefix + str(cycle)] if o.purpose == "STOP")
            assert stop.price == 0.15 and stop.qty == 18.51
        tp1 = next(o for o in by_market[prefix + "0"] if o.purpose == "TP")
        assert (tp1.price, tp1.qty) == (0.45, 18.51)
        assert abs(tp1.realized_pnl - (0.45 - 0.27) * 18.51) < 1e-6
        assert store.list_open_orders() == []

        daily = store.get_daily_stats(origin + 1798.0)
        assert daily.trades == 8 and abs(daily.realized_pnl - 2.2212) < 1e-6 and daily.circuit_breaker is False
        clock.set(origin + 1798.0)
        snap = engine.snapshot()
        assert snap["data_source"] == "synthetic" and snap["mode"] == "DRY_RUN" and snap["running"] is True
        assert snap["daily"]["trades"] == 8 and snap["breaker"]["active"] is False
        assert snap["stats"]["active_positions"] == 0 and len(snap["pnl_log"]) == 8
        assert snap["api_key_configured"] is False
        assert "sk-" not in json.dumps(snap) and "private" not in json.dumps(snap["auth"]).lower()
        # 新生命周期/资金管理：4 个已平仓周期均写入独立 aux 账本，但自动平仓盈亏不重复计入外部日统计
        assert snap["settlement"]["enabled"] is False and snap["settlement"]["pending_count"] == 0
        assert snap["settlement"]["active_count"] == 0
        assert len(snap["settlement"]["ledger"]) == 4
        assert all(row["source"] == "AUTO" and row["count_in_daily"] == 0 for row in snap["settlement"]["ledger"])
        # 楼梯缆：盈->平，亏1->档2，空仓保持，亏2->档3，盈->重置档1
        assert snap["stair"]["index"] == 0 and snap["stair"]["level"] == 1
        assert snap["money_management"]["mode"] == "FLAT"
        assert snap["kline"]["reason"] == "NONE" and snap["cooldowns"] == {}
        return "6 周期 × 300 tick 固定时钟仿真：4 笔交易 / 8 笔成交，全仓止盈/止损/到期结算路径正确，aux 账本 4 笔幂等记录且楼梯缆亏进/盈重置，日盈亏 +2.2212 USDT，熔断未触发"
    finally:
        try:
            await engine.shutdown()
        except Exception:
            pass
        await client.close()
        store.close()


async def check_uvicorn_smoke(tmp: Path) -> str:
    import uvicorn

    from server import create_app

    work = tmp / "web"
    work.mkdir(parents=True, exist_ok=True)
    port = _free_port()
    settings = _settings(work, port=port, poll_interval=0.05)
    app = create_app(settings)
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", access_log=False, lifespan="on")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 10.0
        while not server.started:
            if server_task.done():
                exc = server_task.exception()
                raise AssertionError(f"uvicorn 启动失败：{type(exc).__name__ if exc else 'done'}: {exc}")
            if time.monotonic() > deadline:
                raise AssertionError("uvicorn 启动超时")
            await asyncio.sleep(0.03)

        timeout = aiohttp.ClientTimeout(total=5.0)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            # 1) 首页
            async with session.get(base + "/") as r:
                html = await r.text()
                assert r.status == 200, f"GET / -> {r.status}"
                assert "PREDICT.DIP" in html and 'id="toggleBtn"' in html
                for marker in ("/api/manual/order", "/api/manual/close", 'id="topStatusBar"', 'id="manualCloseError"', "readForm", "fillForm"):
                    assert marker in html, f"GET / 缺少 {marker}"
                assert r.headers.get("X-Content-Type-Options") == "nosniff"
            # 2) /api/health
            async with session.get(base + "/api/health") as r:
                assert r.status == 200
                health = await r.json()
                assert health == {"ok": True, "running": False, "dry_run": True}

            # 3) /api/status：等待模拟行情与盘口就绪
            status: dict[str, Any] | None = None
            wait_until = time.monotonic() + 5.0
            while time.monotonic() < wait_until:
                async with session.get(base + "/api/status") as r:
                    assert r.status == 200
                    payload = await r.json()
                if payload.get("market") and payload.get("orderbook"):
                    status = payload
                    break
                await asyncio.sleep(0.05)
            assert status is not None, "/api/status 未在 5 秒内返回市场与盘口"
            assert status["running"] is False and status["dry_run"] is True and status["mode"] == "DRY_RUN"
            assert status["data_source"] == "synthetic" and status["fallback_reason"]
            assert status["market"]["market_id"].startswith("SYN-5m-")
            assert status["config"]["max_entry_price"] == 0.32 and status["config"]["effective_stop_minutes"] == 1.0
            assert status["timeline"]["valid"] is True and status["timeline"]["stop_zone_seconds"] == 60.0
            assert status["orderbook"]["yes"]["best_ask"]["price"] > 0
            assert status["breakeven"]["max_entry_price"] == 0.32
            assert status["position"] is None and status["orders"] == []
            assert status["breaker"]["active"] is False and status["auth"]["mode"] == "DRY_RUN"
            assert status["stats"]["open_orders"] == 0
            assert status["config"]["exit_policy"] == "AUTO_TP_SL"
            assert status["config"]["entry_signal_mode"] == "PRICE_ONLY" and status["config"]["doji_policy"] == "SKIP"
            assert status["config"]["money_management_mode"] == "FLAT" and status["config"]["stair_ladder"] == [1.0, 2.0, 3.0, 5.0]
            assert status["config"]["settlement_grace_seconds"] == 30.0 and len(status["config"]) >= 30
            assert status["settlement"]["enabled"] is False and status["settlement"]["pending_count"] == 0
            assert status["kline"]["reason"] == "NONE" and status["kline"]["boll_position"] == "UNKNOWN"
            assert status["cooldowns"] == {} and status["stair"]["index"] == 0
            assert status["money_management"]["mode"] == "FLAT"
            assert (work / "predict_bot.db").exists() and (work / "runtime_config.json").exists()

            # 3.5) /api/manual/*：幂等、冲突与无持仓拒绝（不执行任何真实/影子下单副作用）
            mid = status["market"]["market_id"]
            close_payload = {"client_request_id": "selftest-close-1", "market_id": mid}
            async with session.post(base + "/api/manual/close", json=close_payload) as r:
                assert r.status == 409, f"无持仓手工平仓 -> {r.status}"
                first_close = await r.json()
            assert first_close["ok"] is False and first_close["code"] == "NO_POSITION"
            async with session.post(base + "/api/manual/close", json=close_payload) as r:
                assert r.status == 409
                replay_close = await r.json()
            assert replay_close["idempotent"] is True and replay_close["code"] == "NO_POSITION"
            async with session.post(base + "/api/manual/close", json={"client_request_id": "selftest-close-1", "market_id": "OTHER"}) as r:
                assert r.status == 409
                conflict_close = await r.json()
            assert conflict_close["code"] == "CLIENT_REQUEST_CONFLICT"
            bad_order = {"client_request_id": "selftest-buy-bad", "outcome": "MAYBE", "qty": 1}
            async with session.post(base + "/api/manual/order", json=bad_order) as r:
                assert r.status == 422, f"非法 outcome 手工下单 -> {r.status}"
                first_bad = await r.json()
            assert first_bad["ok"] is False and first_bad["code"] == "BAD_OUTCOME"
            async with session.post(base + "/api/manual/order", json=bad_order) as r:
                assert r.status == 422
                replay_bad = await r.json()
            assert replay_bad["idempotent"] is True and replay_bad["code"] == "BAD_OUTCOME"
            async with session.post(base + "/api/manual/order", json={"client_request_id": "selftest-buy-bad", "outcome": "YES", "qty": 1}) as r:
                assert r.status == 409
                conflict_bad = await r.json()
            assert conflict_bad["code"] == "CLIENT_REQUEST_CONFLICT"
            aux_path = Path(str(work / "predict_bot.db") + ".aux.db")
            assert aux_path.exists(), "手工请求幂等表未写入独立 aux 数据库"
            async with session.get(base + "/api/status") as r:
                st_after_manual = await r.json()
            assert st_after_manual["orders"] == [] and st_after_manual["stats"]["open_orders"] == 0

            # 4) /api/config 合法热更新
            async with session.post(base + "/api/config", json={"max_entry_price": 0.30, "tp1_price": 0.46}) as r:
                assert r.status == 200, f"合法热更新 -> {r.status}"
                updated = await r.json()
            assert updated["ok"] is True and updated["config"]["max_entry_price"] == 0.30
            assert updated["config"]["tp1_price"] == 0.46 and set(updated["changed"]) == {"max_entry_price", "tp1_price"}
            disk = json.loads((work / "runtime_config.json").read_text(encoding="utf-8"))
            assert disk["max_entry_price"] == 0.30 and disk["tp1_price"] == 0.46
            good_disk = (work / "runtime_config.json").read_text(encoding="utf-8")

            # 5) /api/config 非法热更新 -> 422 并保留原值
            for bad_payload in (
                {"max_entry_price": 0.50},
                {"tp1_price": 0.90},
                {"timeframe": "2m"},
                {"exit_policy": "INVALID"},
                {"stair_ladder": [2, 1]},
                {"money_management_mode": "BAD"},
                {"streak_len": 1},
                {"boll_period": 3},
                {"doji_policy": "BAD"},
                {},
                {"unknown": 1},
            ):
                async with session.post(base + "/api/config", json=bad_payload) as r:
                    assert r.status == 422, f"非法热更新 {bad_payload} 应返回 422，实际 {r.status}"
                    bad_body = await r.json()
                    assert bad_body.get("detail")
            assert (work / "runtime_config.json").read_text(encoding="utf-8") == good_disk
            async with session.get(base + "/api/status") as r:
                st_after_bad = await r.json()
            assert st_after_bad["config"]["max_entry_price"] == 0.30 and st_after_bad["config"]["tp1_price"] == 0.46

            # 6) /api/toggle 单一启停
            async with session.post(base + "/api/toggle", json={}) as r:
                assert r.status == 200
                t1 = await r.json()
            assert t1["ok"] is True and t1["running"] is True and t1["requested"] is True
            async with session.get(base + "/api/status") as r:
                assert (await r.json())["running"] is True
            async with session.post(base + "/api/toggle", json={"running": False}) as r:
                assert r.status == 200
                t2 = await r.json()
            assert t2["ok"] is True and t2["running"] is False and t2["requested"] is False
            async with session.get(base + "/api/status") as r:
                st_final = await r.json()
            assert st_final["running"] is False and st_final["config"]["max_entry_price"] == 0.30
            assert st_final["stats"]["open_orders"] == 0
            assert any("参数热更新成功并已落盘" in log["message"] for log in st_final["logs"])
            assert any("启动自动交易" in log["message"] for log in st_final["logs"])
            assert any("自动交易已停止" in log["message"] for log in st_final["logs"])

        return f"uvicorn 127.0.0.1:{port}：GET / 200；/api/status 模拟行情/盘口/30 字段与新视图就绪；/api/manual/order|close 幂等回放与冲突/无持仓 409 正常；/api/config 热更新 0.32→0.30 & 非法 422 保留；/api/toggle 启停正常"
    finally:
        server.should_exit = True
        try:
            await asyncio.wait_for(server_task, timeout=10.0)
        except Exception:
            server_task.cancel()
            try:
                await server_task
            except Exception:
                pass


# ====================================================================== 网络探测（只读、无 Key、只记 WARN）
async def probe_mainnet_gate(session: aiohttp.ClientSession) -> tuple[str, str, str]:
    name = "主网无 Key REST 鉴权门禁"
    try:
        async with session.get(MAINNET_BASE + "/v1/markets", params={"status": "OPEN", "first": 1}) as r:
            status = r.status
            if status in (401, 403):
                return "PASS", name, f"GET /v1/markets 无 Key 返回 HTTP {status}（鉴权门禁符合预期，未发送任何凭据）"
            if status == 200:
                return "WARN", name, "无 Key 返回 HTTP 200（公共读策略可能变化，请核实官方文档；未发送任何凭据）"
            return "WARN", name, f"GET /v1/markets 返回意外 HTTP {status}（仅提示）"
    except Exception as exc:
        return "WARN", name, f"网络探测失败（仅提示，不影响本地 DRY_RUN）：{type(exc).__name__}: {str(exc)[:160]}"


async def probe_testnet_public(session: aiohttp.ClientSession) -> tuple[str, str, str]:
    name = "Testnet 公共只读接口"
    url = TESTNET_BASE + "/v1/markets"
    try:
        async with session.get(url, params={"status": "OPEN", "first": 100}) as r:
            status = r.status
            if status != 200:
                return "WARN", name, f"GET /v1/markets 返回 HTTP {status}（仅提示）"
            try:
                payload = await r.json(content_type=None)
            except Exception as exc:
                return "WARN", name, f"HTTP 200 但 JSON 解析失败（仅提示）：{type(exc).__name__}"
            data = payload.get("data") if isinstance(payload, dict) else None
            count = len(data) if isinstance(data, list) else None
            if count is None:
                return "WARN", name, f"HTTP 200，但响应不是预期的 data 列表（顶层键：{list(payload)[:6] if isinstance(payload, dict) else type(payload).__name__}）"
            return "PASS", name, f"GET {url}?status=OPEN&first=100 返回 HTTP 200，data 市场数={count}"
    except Exception as exc:
        return "WARN", name, f"网络探测失败（仅提示，不影响本地 DRY_RUN）：{type(exc).__name__}: {str(exc)[:160]}"


async def probe_ws(session: aiohttp.ClientSession) -> tuple[str, str, str]:
    name = "WS 握手可达性"
    try:
        async with session.ws_connect(MAINNET_WS, timeout=6.0, autoping=False) as ws:
            await ws.close()
        return "PASS", name, f"{MAINNET_WS} 握手成功（当前版本行情使用 REST 轮询，WS 仅作连通性探测）"
    except aiohttp.WSServerHandshakeError as exc:
        return "WARN", name, f"{MAINNET_WS} 可达但握手被拒 HTTP {exc.status}（需鉴权或路径变化；仅提示）"
    except asyncio.TimeoutError:
        return "WARN", name, f"{MAINNET_WS} 握手超时（仅提示，不影响本地功能）"
    except Exception as exc:
        return "WARN", name, f"{MAINNET_WS} 不可达/握手失败（仅提示）：{type(exc).__name__}: {str(exc)[:120]}"


async def run_network_probes(report: Report) -> None:
    timeout = aiohttp.ClientTimeout(total=8.0, connect=5.0)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            results = await asyncio.gather(
                probe_mainnet_gate(session),
                probe_testnet_public(session),
                probe_ws(session),
            )
    except Exception as exc:
        report.add("WARN", "网络探测会话异常", f"{type(exc).__name__}: {str(exc)[:160]}")
        return
    for status, name, detail in results:
        report.add(status, name, detail)


# ====================================================================== 入口
async def main_async(skip_network: bool) -> int:
    report = Report()
    tmp = Path(tempfile.mkdtemp(prefix="predict-selftest-"))
    print(f"Predict.fun 机器人自检（强制 DRY_RUN=true，临时目录：{tmp}）", flush=True)
    print("-" * 88, flush=True)
    try:
        await _run_check(report, "静态文件与 .env.example", check_files)
        await _run_check(report, "临时配置热更新与 SQLite 三表", lambda: check_config_and_schema(tmp))
        await _run_check(report, "EIP-712 官方测试向量", check_eip712)
        await _run_check(report, "DRY_RUN 签名器与 Maker PostOnly 保护", lambda: check_dry_run_signer(tmp))
        await _run_check(report, "固定时钟 6 周期策略仿真", lambda: check_policy_simulation(tmp))
        await _run_check(report, "真实 uvicorn 随机端口 REST 冒烟", lambda: check_uvicorn_smoke(tmp))
        if skip_network:
            report.add("WARN", "网络探测", "已按 --skip-network 跳过（主网门禁 / Testnet 公共接口 / WS 握手）")
        else:
            await run_network_probes(report)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    counts = report.counts()
    print("-" * 88, flush=True)
    print(f"汇总：PASS={counts['PASS']}  WARN={counts['WARN']}  FAIL={counts['FAIL']}", flush=True)
    if counts["FAIL"]:
        print("失败项：", flush=True)
        for status, name, detail in report.items:
            if status == "FAIL":
                print(f"  - {name}：{detail}", flush=True)
        print("结果：FAIL（请先修复本地失败项）", flush=True)
        return 1
    if counts["WARN"]:
        print("结果：PASS（含 WARN；警告项多为外部网络/只读探测或已跳过的检查）", flush=True)
    else:
        print("结果：PASS（全部通过）", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Predict.fun 机器人自检（不会发送真实订单或读取私钥）")
    parser.add_argument("--skip-network", action="store_true", help="跳过主网/Testnet/WS 网络探测，仅执行本地检查")
    args = parser.parse_args()
    return asyncio.run(main_async(args.skip_network))


if __name__ == "__main__":
    raise SystemExit(main())
