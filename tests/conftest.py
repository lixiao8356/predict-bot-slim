from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests.helpers import Clock, make_book, make_market, make_order_request, make_settings  # noqa: E402

_ENV_PREFIXES = ("PREDICT_", "STRATEGY_")
_ENV_EXACT = {
    "DRY_RUN",
    "AUTO_START",
    "ALLOW_SYNTHETIC_FALLBACK",
    "HOST",
    "PORT",
    "LOG_LEVEL",
    "RUNTIME_CONFIG_PATH",
    "REQUEST_TIMEOUT",
    "MAX_RETRIES",
    "RETRY_BASE_DELAY",
    "RETRY_MAX_DELAY",
    "POLL_INTERVAL",
    "DISCOVERY_INTERVAL",
    "HTTP_MAX_PAGES",
}


@pytest.fixture(autouse=True)
def clean_predict_env(monkeypatch):
    """测试不读取开发机 .env / 系统环境里的真实密钥或策略值。"""
    for key in list(os.environ):
        if key.startswith(_ENV_PREFIXES) or key in _ENV_EXACT:
            monkeypatch.delenv(key, raising=False)


@pytest.fixture
def settings(tmp_path):
    return make_settings(tmp_path)


@pytest.fixture
def clock():
    return Clock(1_000_000.0)


__all__ = ["settings", "clock", "Clock", "make_settings", "make_market", "make_book", "make_order_request"]
