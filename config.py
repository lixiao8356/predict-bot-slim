"""配置管理：环境变量（.env）提供密钥与默认值，runtime_config.json 覆盖策略参数并支持热加载。"""
from __future__ import annotations

import asyncio
import json
import math
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from dotenv import load_dotenv
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from models import TIMEFRAME_SECONDS, TIMEFRAMES, timeframe_minutes


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    try:
        return int(raw) if raw is not None and raw.strip() != "" else default
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    try:
        return float(raw) if raw is not None and raw.strip() != "" else default
    except ValueError:
        return default


# ---------------------------------------------------------------------------
# STRATEGY_* 环境变量解析器（宽容：非法值回退默认值）
# ---------------------------------------------------------------------------

def _cast_bool(raw: str) -> bool:
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "y", "on"}:
        return True
    if value in {"0", "false", "no", "n", "off"}:
        return False
    raise ValueError(f"无效布尔值：{raw}")


def _cast_upper(raw: str) -> str:
    return raw.strip().upper()


def _cast_ladder(raw: str) -> list[float]:
    """支持 JSON 数组 ``[1,2,3,5]`` 或逗号 / 空白分隔 ``1,2,3,5``。"""
    text = raw.strip()
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        parsed = None
    if isinstance(parsed, list):
        return [float(x) for x in parsed]
    parts = [p for p in text.replace("，", ",").replace(";", ",").replace(" ", ",").split(",") if p.strip()]
    if not parts:
        raise ValueError("stair_ladder 不能为空")
    return [float(p) for p in parts]


@dataclass(frozen=True, slots=True)
class Settings:
    # 敏感信息：只从环境变量 / .env 读取，不写入日志、不落库
    api_key: str
    private_key: str
    wallet_address: str
    chain_id: int
    api_base: str
    ws_base: str
    dry_run: bool

    # 运行路径与服务
    auto_start: bool
    allow_synthetic_fallback: bool
    host: str
    port: int
    log_level: str
    db_path: str
    runtime_config_path: str
    env_file: str

    # 网络与轮询
    request_timeout: float
    max_retries: int
    retry_base_delay: float
    retry_max_delay: float
    poll_interval: float
    discovery_interval: float
    http_max_pages: int
    auto_order_type: str = "DISCOUNT_LIMIT"
    backup_dir: str = "/opt/predict-bot/backups"

    @classmethod
    def from_env(cls, env_file: str | os.PathLike[str] = ".env") -> "Settings":
        env_path = Path(env_file)
        if env_path.exists():
            load_dotenv(env_path, override=False)
        chain_id = _env_int("PREDICT_CHAIN_ID", 56)
        if chain_id not in (56, 97):
            raise ValueError("PREDICT_CHAIN_ID 仅支持 56（BNB Mainnet）或 97（BNB Testnet）")
        return cls(
            api_key=(os.getenv("PREDICT_API_KEY") or "").strip(),
            private_key=(os.getenv("PREDICT_PRIVATE_KEY") or "").strip(),
            wallet_address=(os.getenv("PREDICT_WALLET_ADDRESS") or "").strip(),
            chain_id=chain_id,
            api_base=(os.getenv("PREDICT_API_BASE") or "https://api.predict.fun").strip().rstrip("/"),
            ws_base=(os.getenv("PREDICT_WS_BASE") or "wss://ws.predict.fun/ws").strip(),
            dry_run=_env_bool("DRY_RUN", True),
            auto_start=_env_bool("AUTO_START", False),
            allow_synthetic_fallback=_env_bool("ALLOW_SYNTHETIC_FALLBACK", True),
            host=(os.getenv("HOST") or "127.0.0.1").strip(),
            port=_env_int("PORT", 8000),
            log_level=(os.getenv("LOG_LEVEL") or "INFO").upper(),
            db_path=(os.getenv("PREDICT_DB_PATH") or "predict_bot.db").strip(),
            runtime_config_path=(os.getenv("RUNTIME_CONFIG_PATH") or "runtime_config.json").strip(),
            env_file=str(env_path),
            request_timeout=max(1.0, _env_float("REQUEST_TIMEOUT", 10.0)),
            max_retries=max(0, _env_int("MAX_RETRIES", 4)),
            retry_base_delay=max(0.0, _env_float("RETRY_BASE_DELAY", 0.5)),
            retry_max_delay=max(0.0, _env_float("RETRY_MAX_DELAY", 8.0)),
            poll_interval=max(0.2, _env_float("POLL_INTERVAL", 1.0)),
            discovery_interval=max(1.0, _env_float("DISCOVERY_INTERVAL", 5.0)),
            http_max_pages=max(1, _env_int("HTTP_MAX_PAGES", 8)),
            auto_order_type=(os.getenv("AUTO_ORDER_TYPE") or "DISCOUNT_LIMIT").strip().upper(),
            backup_dir=(os.getenv("PREDICT_BACKUP_DIR") or "/opt/predict-bot/backups").strip(),
        )

    def has_usable_api_key(self) -> bool:
        """占位符视为未配置，避免把示例 Key 发到主网。"""
        key = self.api_key.strip().lower()
        if not key:
            return False
        placeholders = {"your_api_key_here", "your-api-key", "changeme", "replace_me", "none", "null"}
        return key not in placeholders and not key.startswith("your_")

    def has_usable_private_key(self) -> bool:
        key = self.private_key.strip().lower()
        if not key:
            return False
        placeholders = {"your_private_key_here", "0xyour_private_key", "changeme", "none", "null"}
        return key not in placeholders and not key.startswith("your_") and not key.startswith("0xyour")

    def public_dict(self) -> dict[str, Any]:
        """可安全返回给前端的设置（绝不含 API Key / 私钥）。"""
        return {
            "dry_run": self.dry_run,
            "chain_id": self.chain_id,
            "api_base": self.api_base,
            "ws_base": self.ws_base,
            "has_api_key": self.has_usable_api_key(),
            "allow_synthetic_fallback": self.allow_synthetic_fallback,
            "auto_start": self.auto_start,
            "poll_interval": self.poll_interval,
            "discovery_interval": self.discovery_interval,
            "auto_order_type": self.auto_order_type,
        }


ExitMode = Literal["SPLIT", "FULL"]
ExitPolicy = Literal["AUTO_TP_SL", "SETTLEMENT"]
EntrySignalMode = Literal["PRICE_ONLY", "HYBRID_AND", "PATTERN_ONLY"]
BollMode = Literal["OFF", "MID_FILTER"]
MoneyManagementMode = Literal["FLAT", "STAIR"]
StairWinPolicy = Literal["RESET_ON_WIN", "STEP_DOWN_ON_WIN"]
SimFallbackMode = Literal["disabled", "mid_price", "loss"]
DojiPolicy = Literal["SKIP", "CARRY"]


class StrategyConfig(BaseModel):
    """热更新策略参数。所有字段都可以由控制台 / runtime_config.json 修改。"""

    model_config = ConfigDict(extra="forbid")

    # 基础 / 入场 / 止盈止损
    timeframe: str = Field(default="5m", description="市场周期")
    entry_window_ratio: float = Field(default=0.50, ge=0.10, le=0.50, description="允许建仓的前半期窗口比例")
    max_entry_price: float = Field(default=0.32, ge=0.10, le=0.45, description="折价低吸价格上限")
    min_depth_usdt: float = Field(default=10.0, ge=0.0, le=1_000_000.0, description="卖一最小深度（USDT）")
    order_usdt: float = Field(default=5.0, ge=1.0, le=100_000.0, description="FLAT 模式单次入场预算（USDT）")
    tp1_price: float = Field(default=0.45, gt=0.0, lt=1.0, description="TP1 触发买一价")
    tp1_ratio: float = Field(default=0.50, ge=0.10, le=0.90, description="TP1 平仓比例")
    tp2_price: float = Field(default=0.60, gt=0.0, lt=1.0, description="TP2 全平触发买一价")
    stop_price: float = Field(default=0.20, gt=0.0, lt=1.0, description="尾盘止损买一价上限")
    stop_minutes_left: float = Field(default=10.0, ge=0.5, le=1440.0, description="尾盘止损窗口（分钟）")
    max_daily_loss_usdt: float = Field(default=20.0, ge=0.1, le=10_000_000.0, description="日内最大亏损熔断（USDT）")

    # 离场策略：保留分批/全平模式；SETTLEMENT 模式到期结算、不预挂止盈止损卖单
    exit_mode: ExitMode = Field(default="FULL", description="止盈模式：FULL 全仓止盈")
    exit_policy: ExitPolicy = Field(default="AUTO_TP_SL", description="离场策略：AUTO_TP_SL 自动止盈止损 / SETTLEMENT 到期结算")

    # K 线信号条件
    entry_signal_mode: EntrySignalMode = Field(default="PRICE_ONLY", description="入场信号模式（连阳连阴策略由 streak_enabled 控制）")
    pattern_up_enabled: bool = Field(default=True, description="启用五连形态做多/买涨（阳阳阴阳阴）")
    pattern_down_enabled: bool = Field(default=True, description="启用五连形态做空/买跌（阴阴阳阴阳）")
    streak_enabled: bool = Field(default=True, description="启用连阳/连阴反向交易信号（K线）")
    streak_len: int = Field(default=1, ge=1, le=50, description="连阳/连阴最小根数（1表示1根即触发）")
    boll_enabled: bool = Field(default=False, description="启用布林带过滤")
    boll_mode: BollMode = Field(default="OFF", description="布林模式：OFF / MID_FILTER（中轨方向过滤）")
    boll_period: int = Field(default=20, ge=5, le=300, description="布林带周期（当前 timeframe K 线根数）")
    boll_std: float = Field(default=2.0, ge=0.5, le=5.0, description="布林带标准差倍数")
    exit_on_boll_mid: bool = Field(default=False, description="持仓反向穿越布林中轨时提前平仓")
    doji_policy: DojiPolicy = Field(default="SKIP", description="十字星处理：SKIP 跳过 / CARRY 沿用前一根方向")

    # 资金管理 / 楼梯缆
    money_management_mode: MoneyManagementMode = Field(default="FLAT", description="资金管理：FLAT 固定金额 / STAIR 楼梯缆")
    base_order_usdt: float = Field(default=5.0, ge=1.0, le=100_000.0, description="楼梯缆基础下单金额（USDT）")
    stair_ladder: list[float] = Field(default_factory=lambda: [1.0, 2.0, 3.0, 5.0], description="楼梯缆档位倍率，如 [1,2,3,5]")
    stair_win_policy: StairWinPolicy = Field(default="RESET_ON_WIN", description="楼梯缆盈利后处理：RESET_ON_WIN / STEP_DOWN_ON_WIN")
    max_order_usdt: float = Field(default=20.0, ge=1.0, le=100_000.0, description="单笔最大下单金额（USDT）")

    # 结算模式宽限
    settlement_grace_seconds: float = Field(default=30.0, ge=0.0, le=3600.0, description="到期后等待结算结果的宽限秒数")
    sim_fallback_mode: SimFallbackMode = Field(default="disabled", description="SIM/DRY_RUN 无官方结果超期兜底模式：disabled(默认，不兜底入账) / mid_price(按中价推导) / loss(显式按全损兜底)")
    sim_fallback_after_grace_sec: float = Field(default=180.0, ge=0.0, le=86400.0, description="SIM/DRY_RUN 无官方结果兜底：到期宽限后多少秒触发（0 表示不启用短兜底阈值）")
    sim_fallback_unseen_sec: float = Field(default=30.0, ge=0.0, le=86400.0, description="SIM/DRY_RUN 无官方结果兜底：连续未见官方结果多少秒后触发")

    # 自动交易执行方式
    auto_order_type: Literal["DISCOUNT_LIMIT", "MARKET"] = Field(
        default="DISCOUNT_LIMIT",
        description="DISCOUNT_LIMIT：折价限价入场（保留 tick 与价格上限）；MARKET：市价买入（按卖一吃单，跳过 Post-Only，保留单笔上限/余额/冷却/熔断）",
    )

    @field_validator("timeframe", mode="before")
    @classmethod
    def _strip_timeframe(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value

    @field_validator("sim_fallback_mode", mode="before")
    @classmethod
    def _norm_sim_fallback_mode(cls, value: Any) -> Any:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("stair_ladder")
    @classmethod
    def _validate_stair_ladder(cls, value: list[float]) -> list[float]:
        if not value:
            raise ValueError("stair_ladder 不能为空")
        if len(value) > 20:
            raise ValueError("stair_ladder 最多 20 档")
        cleaned = [round(float(x), 6) for x in value]
        if any(not math.isfinite(x) for x in cleaned):
            raise ValueError("stair_ladder 每档倍率必须为有限数值")
        if any(x <= 0 for x in cleaned):
            raise ValueError("stair_ladder 每档倍率必须大于 0")
        if any(x > 100 for x in cleaned):
            raise ValueError("stair_ladder 单档倍率不得超过 100")
        if any(b <= a for a, b in zip(cleaned, cleaned[1:])):
            raise ValueError("stair_ladder 倍率必须严格递增，例如 [1,2,3,5]")
        return cleaned

    @model_validator(mode="after")
    def _validate_relationships(self) -> "StrategyConfig":
        if self.timeframe not in TIMEFRAME_SECONDS:
            raise ValueError(f"timeframe 必须是 {', '.join(TIMEFRAMES)} 之一")
        if self.tp1_price >= self.tp2_price:
            raise ValueError("tp1_price 必须小于 tp2_price")
        if self.stop_price >= self.tp1_price:
            raise ValueError("stop_price 必须小于 tp1_price")
        if self.entry_window_ratio > 0.50 + 1e-12:
            raise ValueError("entry_window_ratio 不得超过 0.50（后半期严格禁止开仓）")
        return self

    @property
    def effective_stop_minutes(self) -> float:
        """尾盘止损窗口：5m 盘口按规则固定为 1.0 分钟；其他周期取配置值，且不超过周期长度。"""
        if self.timeframe == "5m":
            return 1.0
        return min(float(self.stop_minutes_left), timeframe_minutes(self.timeframe))

    @property
    def effective_stop_seconds(self) -> float:
        return self.effective_stop_minutes * 60.0

    @property
    def timeframe_seconds(self) -> int:
        return TIMEFRAME_SECONDS[self.timeframe]

    @property
    def effective_boll_filter(self) -> bool:
        return bool(self.boll_enabled and self.boll_mode == "MID_FILTER")

    @property
    def settlement_mode(self) -> bool:
        return self.exit_policy == "SETTLEMENT"

    def public_dict(self) -> dict[str, Any]:
        data = self.model_dump()
        data["effective_stop_minutes"] = self.effective_stop_minutes
        data["effective_stop_seconds"] = self.effective_stop_seconds
        data["timeframe_seconds"] = self.timeframe_seconds
        data["timeframe_minutes"] = timeframe_minutes(self.timeframe)
        data["stop_is_scaled_for_5m"] = self.timeframe == "5m"
        data["effective_boll_filter"] = self.effective_boll_filter
        data["settlement_mode"] = self.settlement_mode
        return data


_ENV_STRATEGY_MAP: dict[str, tuple[str, Any]] = {
    "timeframe": ("STRATEGY_TIMEFRAME", str),
    "entry_window_ratio": ("STRATEGY_ENTRY_WINDOW_RATIO", float),
    "max_entry_price": ("STRATEGY_MAX_ENTRY_PRICE", float),
    "min_depth_usdt": ("STRATEGY_MIN_DEPTH_USDT", float),
    "order_usdt": ("STRATEGY_ORDER_USDT", float),
    "tp1_price": ("STRATEGY_TP1_PRICE", float),
    "tp1_ratio": ("STRATEGY_TP1_RATIO", float),
    "tp2_price": ("STRATEGY_TP2_PRICE", float),
    "stop_price": ("STRATEGY_STOP_PRICE", float),
    "stop_minutes_left": ("STRATEGY_STOP_MINUTES_LEFT", float),
    "max_daily_loss_usdt": ("STRATEGY_MAX_DAILY_LOSS_USDT", float),
    "exit_mode": ("STRATEGY_EXIT_MODE", _cast_upper),
    "exit_policy": ("STRATEGY_EXIT_POLICY", _cast_upper),
    "entry_signal_mode": ("STRATEGY_ENTRY_SIGNAL_MODE", _cast_upper),
    "pattern_up_enabled": ("STRATEGY_PATTERN_UP_ENABLED", _cast_bool),
    "pattern_down_enabled": ("STRATEGY_PATTERN_DOWN_ENABLED", _cast_bool),
    "streak_enabled": ("STRATEGY_STREAK_ENABLED", _cast_bool),
    "streak_len": ("STRATEGY_STREAK_LEN", int),
    "boll_enabled": ("STRATEGY_BOLL_ENABLED", _cast_bool),
    "boll_mode": ("STRATEGY_BOLL_MODE", _cast_upper),
    "boll_period": ("STRATEGY_BOLL_PERIOD", int),
    "boll_std": ("STRATEGY_BOLL_STD", float),
    "exit_on_boll_mid": ("STRATEGY_EXIT_ON_BOLL_MID", _cast_bool),
    "doji_policy": ("STRATEGY_DOJI_POLICY", _cast_upper),
    "money_management_mode": ("STRATEGY_MONEY_MANAGEMENT_MODE", _cast_upper),
    "base_order_usdt": ("STRATEGY_BASE_ORDER_USDT", float),
    "stair_ladder": ("STRATEGY_STAIR_LADDER", _cast_ladder),
    "stair_win_policy": ("STRATEGY_STAIR_WIN_POLICY", _cast_upper),
    "max_order_usdt": ("STRATEGY_MAX_ORDER_USDT", float),
    "settlement_grace_seconds": ("STRATEGY_SETTLEMENT_GRACE_SECONDS", float),
    "sim_fallback_mode": ("STRATEGY_SIM_FALLBACK_MODE", lambda v: str(v).strip().lower()),
    "sim_fallback_after_grace_sec": ("STRATEGY_SIM_FALLBACK_AFTER_GRACE_SEC", float),
    "sim_fallback_unseen_sec": ("STRATEGY_SIM_FALLBACK_UNSEEN_SEC", float),
}


def env_strategy_defaults() -> dict[str, Any]:
    """读取 STRATEGY_* 环境变量（.env 已由 Settings.from_env 载入）。"""
    values: dict[str, Any] = {}
    defaults = StrategyConfig()
    default_dump = defaults.model_dump()
    for field_name, (env_name, caster) in _ENV_STRATEGY_MAP.items():
        raw = os.getenv(env_name)
        fallback = getattr(defaults, field_name)
        if raw is None or raw.strip() == "":
            values[field_name] = fallback
            continue
        try:
            parsed = caster(raw.strip())
            probe = dict(default_dump)
            probe[field_name] = parsed
            StrategyConfig.model_validate(probe)
            values[field_name] = parsed
        except (TypeError, ValueError, ValidationError):
            values[field_name] = fallback
    return values


class ConfigManager:
    """策略配置管理器。

    优先级：runtime_config.json > .env 中 STRATEGY_* > 代码默认值。
    - 每次 get() 都检查磁盘内容，外部编辑 runtime_config.json 后无需重启即可热生效；
    - update() 原子写盘并立即生效；
    - 非法配置会被拒绝并保留上一份有效配置。
    """

    def __init__(self, settings: Settings, runtime_path: str | os.PathLike[str] | None = None) -> None:
        self.settings = settings
        self.runtime_path = Path(runtime_path or settings.runtime_config_path)
        self._lock = asyncio.Lock()
        self._last_raw: str | None = None
        self._config: StrategyConfig = StrategyConfig.model_validate(env_strategy_defaults())
        self.last_error: str | None = None
        self.loaded_from_runtime = False
        self._refresh_from_disk()

    def _refresh_from_disk(self) -> None:
        try:
            raw = self.runtime_path.read_text(encoding="utf-8") if self.runtime_path.exists() else None
        except OSError as exc:
            self.last_error = f"读取 {self.runtime_path.name} 失败：{exc}"
            return
        if raw == self._last_raw:
            return
        if raw is None:
            self._last_raw = None
            self.loaded_from_runtime = False
            self._config = StrategyConfig.model_validate(env_strategy_defaults())
            self.last_error = None
            return
        try:
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError("runtime_config.json 顶层必须是 JSON 对象")
            # 允许用户额外写入注释性字段 _comment / updated_at；只校验策略字段。
            # 优先级：runtime_config.json > .env 的 STRATEGY_* > 代码默认值（部分字段也可覆盖）。
            allowed = set(StrategyConfig.model_fields.keys())
            patch = {k: v for k, v in data.items() if k in allowed}
            merged = env_strategy_defaults()
            merged.update(patch)
            candidate = StrategyConfig.model_validate(merged)
        except (json.JSONDecodeError, ValidationError, ValueError) as exc:
            self.last_error = f"runtime_config.json 无效，继续使用上一份有效配置：{exc}"
            # 记录原文，避免每个 tick 重复报错刷屏；文件再次变化时会重新尝试
            self._last_raw = raw
            return
        self._config = candidate
        self._last_raw = raw
        self.loaded_from_runtime = True
        self.last_error = None

    def get(self) -> StrategyConfig:
        """返回热加载后的配置副本；任何调用方都无法意外修改内部状态。"""
        self._refresh_from_disk()
        return self._config.model_copy(deep=True)

    def current(self) -> StrategyConfig:
        return self.get()

    def status_dict(self) -> dict[str, Any]:
        cfg = self.get()
        try:
            updated_at = self.runtime_path.stat().st_mtime if self.runtime_path.exists() else None
        except OSError:
            updated_at = None
        return {
            "config": cfg.public_dict(),
            "runtime_path": str(self.runtime_path),
            "loaded_from_runtime": self.loaded_from_runtime,
            "error": self.last_error,
            "updated_at": updated_at,
        }

    def ensure_runtime_file(self) -> bool:
        """若 runtime_config.json 不存在则用当前 .env/默认值创建；已存在则不动。"""
        if self.runtime_path.exists():
            self._refresh_from_disk()
            return False
        self._write_atomic(self._config.model_dump())
        return True

    def _write_atomic(self, payload: dict[str, Any]) -> None:
        self.runtime_path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.runtime_path.name}.", suffix=".tmp", dir=str(self.runtime_path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self.runtime_path)
        finally:
            if os.path.exists(tmp_name):
                try:
                    os.remove(tmp_name)
                except OSError:
                    pass
        self._last_raw = text
        self.loaded_from_runtime = True
        self.last_error = None

    async def update(self, patch: dict[str, Any]) -> StrategyConfig:
        """校验合并后的完整策略配置，原子写入 runtime_config.json 并立即生效。"""
        if not isinstance(patch, dict):
            raise ValueError("配置更新必须是 JSON 对象")
        if not patch:
            raise ValueError("没有需要更新的策略参数")
        async with self._lock:
            self._refresh_from_disk()
            merged = self._config.model_dump()
            for key, value in patch.items():
                if key not in StrategyConfig.model_fields:
                    raise ValueError(f"未知策略参数：{key}")
                merged[key] = value
            candidate = StrategyConfig.model_validate(merged)
            self._write_atomic(candidate.model_dump())
            self._config = candidate
        return candidate.model_copy(deep=True)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self.settings)
