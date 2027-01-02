from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from config import ConfigManager, Settings, StrategyConfig, env_strategy_defaults
from tests.helpers import make_settings

ROOT = Path(__file__).resolve().parents[1]


def test_env_example_contains_required_defaults():
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    lines = {line.strip() for line in text.splitlines() if line.strip() and not line.strip().startswith("#")}
    for required in [
        "PREDICT_API_KEY=",
        "PREDICT_PRIVATE_KEY=",
        "PREDICT_API_BASE=https://api.predict.fun",
        "PREDICT_WS_BASE=wss://ws.predict.fun/ws",
        "DRY_RUN=true",
    ]:
        assert required in lines, f".env.example 缺少 {required}"
    assert "STRATEGY_TIMEFRAME=5m" in lines
    assert "STRATEGY_ENTRY_WINDOW_RATIO=0.50" in lines
    assert "STRATEGY_MAX_ENTRY_PRICE=0.32" in lines
    assert "STRATEGY_TP1_PRICE=0.45" in lines
    assert "STRATEGY_TP1_RATIO=0.50" in lines
    assert "STRATEGY_TP2_PRICE=0.60" in lines
    assert "STRATEGY_STOP_PRICE=0.20" in lines
    assert "STRATEGY_STOP_MINUTES_LEFT=10" in lines
    assert "STRATEGY_MAX_DAILY_LOSS_USDT=20" in lines


def test_settings_defaults_safe_without_env(tmp_path):
    s = Settings.from_env(tmp_path / "missing.env")
    assert s.dry_run is True
    assert s.api_base == "https://api.predict.fun"
    assert s.ws_base == "wss://ws.predict.fun/ws"
    assert s.has_usable_api_key() is False
    assert s.has_usable_private_key() is False
    public = s.public_dict()
    assert "api_key" not in public and "private_key" not in public
    assert "PREDICT_API_KEY" not in json.dumps(public)


def test_settings_placeholders_are_not_usable(tmp_path):
    s = make_settings(tmp_path, api_key="your_api_key_here", private_key="your_private_key_here")
    assert s.has_usable_api_key() is False
    assert s.has_usable_private_key() is False
    assert make_settings(tmp_path, api_key="pk_real_123").has_usable_api_key() is True


def test_strategy_defaults():
    cfg = StrategyConfig()
    assert cfg.model_dump() == {
        "timeframe": "5m",
        "entry_window_ratio": 0.5,
        "max_entry_price": 0.32,
        "min_depth_usdt": 10.0,
        "order_usdt": 5.0,
        "tp1_price": 0.45,
        "tp1_ratio": 0.5,
        "tp2_price": 0.6,
        "stop_price": 0.2,
        "stop_minutes_left": 10.0,
        "max_daily_loss_usdt": 20.0,
        "exit_mode": "FULL",
        "exit_policy": "AUTO_TP_SL",
        "entry_signal_mode": "PRICE_ONLY",
        "pattern_up_enabled": True,
        "pattern_down_enabled": True,
        "streak_enabled": True,
        "streak_len": 1,
        "boll_enabled": False,
        "boll_mode": "OFF",
        "boll_period": 20,
        "boll_std": 2.0,
        "exit_on_boll_mid": False,
        "doji_policy": "SKIP",
        "money_management_mode": "FLAT",
        "base_order_usdt": 5.0,
        "stair_ladder": [1.0, 2.0, 3.0, 5.0],
        "stair_win_policy": "RESET_ON_WIN",
        "max_order_usdt": 20.0,
        "settlement_grace_seconds": 30.0,
        "sim_fallback_mode": "disabled",
        "sim_fallback_after_grace_sec": 180.0,
        "sim_fallback_unseen_sec": 30.0,
        "auto_order_type": "DISCOUNT_LIMIT",
    }
    pub = cfg.public_dict()
    assert pub["effective_stop_minutes"] == 1.0
    assert pub["effective_stop_seconds"] == 60.0
    assert pub["timeframe_seconds"] == 300
    assert pub["stop_is_scaled_for_5m"] is True
    assert pub["auto_order_type"] == "DISCOUNT_LIMIT"


@pytest.mark.parametrize(
    "overrides",
    [
        {"entry_window_ratio": 0.09},
        {"entry_window_ratio": 0.5001},
        {"entry_window_ratio": 1.0},
        {"max_entry_price": 0.09},
        {"max_entry_price": 0.46},
        {"order_usdt": 0.99},
        {"tp1_ratio": 0.09},
        {"tp1_ratio": 0.91},
        {"tp1_price": 0.60, "tp2_price": 0.60},
        {"tp1_price": 0.70, "tp2_price": 0.60},
        {"stop_price": 0.45},
        {"stop_price": 0.50, "tp1_price": 0.45},
        {"stop_minutes_left": 0.1},
        {"stop_minutes_left": 1441},
        {"max_daily_loss_usdt": 0.0},
        {"min_depth_usdt": -1},
        {"timeframe": "2m"},
        {"unknown": 1},
    ],
)
def test_strategy_rejects_invalid_values(overrides):
    with pytest.raises(ValidationError):
        StrategyConfig.model_validate({**StrategyConfig().model_dump(), **overrides})


def test_effective_stop_window_per_timeframe():
    assert StrategyConfig(timeframe="5m", stop_minutes_left=10).effective_stop_minutes == 1.0
    assert StrategyConfig(timeframe="15m", stop_minutes_left=10).effective_stop_minutes == 10.0
    assert StrategyConfig(timeframe="1h", stop_minutes_left=10).effective_stop_minutes == 10.0
    assert StrategyConfig(timeframe="1h", stop_minutes_left=90).effective_stop_minutes == 60.0
    assert StrategyConfig(timeframe="4h", stop_minutes_left=300).effective_stop_minutes == 240.0
    assert StrategyConfig(timeframe="24h", stop_minutes_left=1440).effective_stop_minutes == 1440.0


def test_runtime_priority_over_env_over_defaults(tmp_path, monkeypatch):
    runtime = tmp_path / "runtime_config.json"
    monkeypatch.setenv("STRATEGY_MAX_ENTRY_PRICE", "0.30")
    monkeypatch.setenv("STRATEGY_TIMEFRAME", "1h")
    monkeypatch.setenv("STRATEGY_TP1_PRICE", "0.40")
    runtime.write_text(json.dumps({"max_entry_price": 0.33, "updated_at": "ignored"}), encoding="utf-8")
    manager = ConfigManager(make_settings(tmp_path))
    cfg = manager.get()
    assert cfg.max_entry_price == 0.33  # runtime 覆盖 env
    assert cfg.timeframe == "1h"  # 未写的字段沿用 env
    assert cfg.tp1_price == 0.40
    assert manager.loaded_from_runtime is True
    assert manager.last_error is None

    runtime.unlink()
    cfg = manager.get()
    assert cfg.max_entry_price == 0.30  # 删除 runtime 后回到 env
    assert manager.loaded_from_runtime is False

    runtime.write_text(json.dumps({"tp1_price": 0.44}), encoding="utf-8")
    cfg = manager.get()
    assert cfg.tp1_price == 0.44
    assert cfg.max_entry_price == 0.30
    assert cfg.timeframe == "1h"


def test_external_edit_hot_reload_and_invalid_file_keeps_last_valid(tmp_path):
    runtime = tmp_path / "runtime_config.json"
    manager = ConfigManager(make_settings(tmp_path))
    assert manager.get().max_entry_price == 0.32
    assert manager.loaded_from_runtime is False

    runtime.write_text(json.dumps({"max_entry_price": 0.29}), encoding="utf-8")
    assert manager.get().max_entry_price == 0.29
    assert manager.last_error is None
    assert manager.loaded_from_runtime is True

    # 非法 JSON：保留上一份有效配置
    runtime.write_text("{not valid json", encoding="utf-8")
    assert manager.get().max_entry_price == 0.29
    assert manager.last_error is not None
    # 内容未变化时不重复变化状态
    err = manager.last_error
    assert manager.get().max_entry_price == 0.29
    assert manager.last_error == err

    # 非法关系（TP1 >= TP2）：仍然保留上一份有效配置
    runtime.write_text(json.dumps({"tp1_price": 0.70, "tp2_price": 0.60}), encoding="utf-8")
    assert manager.get().max_entry_price == 0.29
    assert manager.get().tp1_price == 0.45
    assert manager.last_error is not None

    # 文件修复后自动恢复热加载
    runtime.write_text(json.dumps({"max_entry_price": 0.31}), encoding="utf-8")
    cfg = manager.get()
    assert cfg.max_entry_price == 0.31
    assert manager.last_error is None

    # 顶层不是对象
    runtime.write_text("[1,2,3]", encoding="utf-8")
    assert manager.get().max_entry_price == 0.31
    assert manager.last_error is not None


def test_ensure_runtime_file_creates_full_default_config(tmp_path):
    runtime = tmp_path / "runtime_config.json"
    manager = ConfigManager(make_settings(tmp_path))
    assert runtime.exists() is False
    assert manager.ensure_runtime_file() is True
    data = json.loads(runtime.read_text(encoding="utf-8"))
    assert set(data) == set(StrategyConfig.model_fields)
    assert data["max_entry_price"] == 0.32
    assert manager.loaded_from_runtime is True
    # 已存在时不覆盖外部修改
    data["max_entry_price"] = 0.28
    runtime.write_text(json.dumps(data), encoding="utf-8")
    assert manager.ensure_runtime_file() is False
    assert manager.get().max_entry_price == 0.28


async def test_update_is_validated_atomic_and_persisted(tmp_path):
    runtime = tmp_path / "runtime_config.json"
    manager = ConfigManager(make_settings(tmp_path))
    manager.ensure_runtime_file()
    updated = await manager.update({"max_entry_price": 0.30, "tp1_price": 0.46})
    assert updated.max_entry_price == 0.30
    assert updated.tp1_price == 0.46
    data = json.loads(runtime.read_text(encoding="utf-8"))
    assert data["max_entry_price"] == 0.30 and data["tp1_price"] == 0.46
    # 返回副本，修改不影响管理器
    updated.max_entry_price = 0.11
    assert manager.get().max_entry_price == 0.30

    # 原子写盘不残留临时文件
    leftovers = [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []

    # 新实例重启后读取到落盘配置
    reloaded = ConfigManager(make_settings(tmp_path))
    assert reloaded.get().max_entry_price == 0.30
    assert reloaded.get().tp1_price == 0.46
    assert reloaded.loaded_from_runtime is True

    for bad_patch in [
        {},
        {"nope": 1},
        {"entry_window_ratio": 0.51},
        {"entry_window_ratio": 0.05},
        {"max_entry_price": 0.5},
        {"tp1_price": 0.70},
        {"stop_price": 0.50},
        {"timeframe": "3m"},
        {"order_usdt": "abc"},
        {"tp1_price": None},
    ]:
        with pytest.raises((ValueError, ValidationError)):
            await manager.update(bad_patch)
        # 失败后旧配置与文件内容保持不变
        assert manager.get().max_entry_price == 0.30
        assert manager.get().tp1_price == 0.46
        assert json.loads(runtime.read_text(encoding="utf-8"))["max_entry_price"] == 0.30

    # 切换周期：生效止损窗随之改变
    cfg = await manager.update({"timeframe": "15m", "stop_minutes_left": 5})
    assert cfg.effective_stop_minutes == 5.0
    cfg = await manager.update({"timeframe": "5m"})
    assert cfg.stop_minutes_left == 5.0  # 原始输入仍保留
    assert cfg.effective_stop_minutes == 1.0  # 5m 强制 1 分钟


def test_env_strategy_defaults_tolerates_bad_values(monkeypatch):
    monkeypatch.setenv("STRATEGY_MAX_ENTRY_PRICE", "not-a-number")
    monkeypatch.setenv("STRATEGY_TIMEFRAME", "1h")
    values = env_strategy_defaults()
    assert values["max_entry_price"] == 0.32
    assert values["timeframe"] == "1h"


def test_gitignore_does_not_ignore_runtime_config():
    lines = [line.strip() for line in (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()]
    assert "runtime_config.json" not in lines
    assert ".env" in lines
    assert "*.db" in lines and "*.db-wal" in lines and "*.db-shm" in lines
