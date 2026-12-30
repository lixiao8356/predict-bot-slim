from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from auth_signer import SignerError
from config import StrategyConfig
from server import create_app
from tests.helpers import make_order_request, make_settings


def _wait_for(fn, timeout: float = 3.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
        except Exception as exc:  # 启动瞬间状态可能尚未就绪
            last = exc
        else:
            if last:
                return last
        time.sleep(0.03)
    raise AssertionError(f"等待条件超时，最后一次结果：{last!r}")


def test_root_status_headers_hot_config_and_restart_persistence(tmp_path):
    settings = make_settings(tmp_path, poll_interval=0.05, auto_start=False)
    runtime = tmp_path / "runtime_config.json"
    app = create_app(settings)

    with TestClient(app) as client:
        # 首页：暗黑控制台单文件 + 安全头 + 无缓存
        r = client.get("/")
        assert r.status_code == 200
        assert "text/html" in r.headers["content-type"]
        html = r.text
        assert "<title>PREDICT.DIP" in html
        for marker in ['id="toggleBtn"', 'id="configForm"', 'id="timelineSegments"', "/api/status", "/api/config", "/api/toggle"]:
            assert marker in html
        assert "https://cdn" not in html and "http://cdn" not in html  # 不依赖外部 CDN
        assert r.headers["cache-control"] == "no-store"
        assert r.headers["x-content-type-options"] == "nosniff"
        assert r.headers["x-frame-options"] == "DENY"
        assert r.headers["referrer-policy"] == "no-referrer"
        assert "default-src 'self'" in r.headers["content-security-policy"]

        # 启动 lifespan 已建表、生成 runtime_config.json（全字段）
        assert runtime.exists()
        data = json.loads(runtime.read_text(encoding="utf-8"))
        assert set(data) == set(StrategyConfig.model_fields)
        assert data["max_entry_price"] == 0.32
        assert set(app.state.store.schema_tables()) == {"positions", "orders", "daily_stats"}
        assert app.state.settings.dry_run is True
        assert app.state.engine.running is False

        # /api/health
        h = client.get("/api/health")
        assert h.status_code == 200 and h.json() == {"ok": True, "running": False, "dry_run": True}

        # /api/status：等待无 Key DRY_RUN 的模拟行情与盘口出现
        def _ready_status():
            resp = client.get("/api/status")
            assert resp.status_code == 200
            payload = resp.json()
            return payload if payload.get("market") and payload.get("orderbook") else None

        status = _wait_for(_ready_status)
        assert status["running"] is False and status["dry_run"] is True and status["mode"] == "DRY_RUN"
        assert status["data_source"] == "synthetic" and "本地模拟" in status["data_source_label"]
        assert status["fallback_reason"] and "API_KEY" in status["fallback_reason"]
        assert status["api_base"] == "https://api.predict.fun" and status["api_key_configured"] is False
        assert status["config"]["timeframe"] == "5m" and status["config"]["max_entry_price"] == 0.32
        assert status["config"]["effective_stop_minutes"] == 1.0
        assert status["config_meta"]["loaded_from_runtime"] is True
        assert status["config_meta"]["runtime_path"] == str(runtime)
        assert status["market"]["market_id"].startswith("SYN-5m-")
        tl = status["timeline"]
        assert tl["valid"] is True and tl["duration_seconds"] == 300.0
        assert tl["entry_end_ratio"] == 0.5 and tl["stop_zone_seconds"] == 60.0
        assert status["orderbook"]["source"] == "synthetic"
        assert status["orderbook"]["yes"]["best_ask"]["price"] > 0
        assert status["orderbook"]["no"]["best_ask"]["price"] > 0
        assert status["breakeven"]["max_entry_price"] == 0.32
        assert status["position"] is None and status["positions"] == []
        assert status["orders"] == [] and status["pnl_log"] == []
        assert status["daily"]["trades"] == 0 and status["daily"]["realized_pnl"] == 0.0
        assert status["daily"]["max_daily_loss_usdt"] == 20.0
        assert status["breaker"]["active"] is False and status["breaker"]["latched"] is False
        assert status["auth"]["mode"] == "DRY_RUN" and status["auth"]["skipped"] is True
        assert status["last_reason"] == "自动交易已停止：仅监控行情与时间轴，不发送新订单"
        assert any(("等待控制台" in log.get("message","") or "引擎已启动" in log.get("message","")) for log in status["logs"])
        assert "server" not in json.dumps(status["auth"])

        # /api/docs 与 /api/openapi.json 可访问
        assert client.get("/api/docs").status_code == 200
        spec = client.get("/api/openapi.json")
        assert spec.status_code == 200 and "/api/status" in spec.json()["paths"]

        # POST /api/config：合法热更新，返回并落盘
        r = client.post("/api/config", json={"max_entry_price": 0.29, "tp1_price": 0.46})
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["ok"] is True
        assert body["changed"] == ["max_entry_price", "tp1_price"]
        assert body["config"]["max_entry_price"] == 0.29 and body["config"]["tp1_price"] == 0.46
        assert body["config_meta"]["loaded_from_runtime"] is True and body["config_meta"]["updated_at"]
        disk = json.loads(runtime.read_text(encoding="utf-8"))
        assert disk["max_entry_price"] == 0.29 and disk["tp1_price"] == 0.46
        assert disk["tp2_price"] == 0.60  # 未提交字段保持原值
        assert app.state.config_manager.get().max_entry_price == 0.29
        # 立即通过 /api/status 看到新配置与成功日志
        st = client.get("/api/status").json()
        assert st["config"]["max_entry_price"] == 0.29 and st["config"]["tp1_price"] == 0.46
        assert any("参数热更新成功并已落盘" in log["message"] and "max_entry_price" in log["message"] for log in st["logs"])
        # 重复提交相同值：不算变更
        r_same = client.post("/api/config", json={"max_entry_price": 0.29})
        assert r_same.status_code == 200 and r_same.json()["changed"] == []
        assert any("值未变化" in log["message"] for log in client.get("/api/status").json()["logs"])
        # 切换周期热更新：15m 时止损窗随周期变化；切回 5m 强制 1 分钟
        r_tf = client.post("/api/config", json={"timeframe": "15m"})
        assert r_tf.status_code == 200 and r_tf.json()["changed"] == ["timeframe"]
        assert r_tf.json()["config"]["timeframe"] == "15m"
        assert r_tf.json()["config"]["effective_stop_minutes"] == 10.0
        r_tf2 = client.post("/api/config", json={"timeframe": "5m"})
        assert r_tf2.status_code == 200 and r_tf2.json()["config"]["effective_stop_minutes"] == 1.0
        good_disk = runtime.read_text(encoding="utf-8")

        # 非法热更新：422，且原配置 / 磁盘文件 / 有效内存配置都保持不变
        invalid_payloads = [
            {},
            {"unknown_field": 1},
            {"entry_window_ratio": 0.9},
            {"entry_window_ratio": 0.05},
            {"max_entry_price": 0.5},
            {"max_entry_price": 0.30, "tp1_price": 0.80},  # tp1 必须 < tp2
            {"stop_price": 0.50},
            {"tp1_ratio": 0.95},
            {"order_usdt": -5},
            {"timeframe": "2m"},
            {"max_entry_price": "abc"},
            {"max_entry_price": None},
        ]
        for payload in invalid_payloads:
            bad = client.post("/api/config", json=payload)
            assert bad.status_code == 422, f"{payload} -> {bad.status_code} {bad.text}"
            assert bad.json()["detail"]
            assert app.state.config_manager.get().max_entry_price == 0.29
            assert app.state.config_manager.get().tp1_price == 0.46
            assert runtime.read_text(encoding="utf-8") == good_disk
        # 无效 JSON 语法也返回 422，不破坏现有配置
        bad_json = client.post("/api/config", content="{not json", headers={"Content-Type": "application/json"})
        assert bad_json.status_code == 422
        assert app.state.config_manager.get().max_entry_price == 0.29
        assert runtime.read_text(encoding="utf-8") == good_disk
        # API 响应同样带安全头
        st_resp = client.get("/api/status")
        assert st_resp.headers["x-content-type-options"] == "nosniff"
        assert st_resp.headers["cache-control"] == "no-store"

    # 重启（新 app / 新数据库连接）：runtime_config.json 持久化仍生效
    app2 = create_app(make_settings(tmp_path, poll_interval=0.05))
    with TestClient(app2) as client2:
        st2 = client2.get("/api/status").json()
        assert st2["config"]["max_entry_price"] == 0.29 and st2["config"]["tp1_price"] == 0.46
        assert st2["config"]["timeframe"] == "5m"
        assert st2["config_meta"]["loaded_from_runtime"] is True and st2["config_meta"]["error"] is None


def test_toggle_endpoint_start_stop_cancel_and_payload_validation(tmp_path):
    settings = make_settings(tmp_path, poll_interval=0.05, auto_start=False)
    app = create_app(settings)
    with TestClient(app) as client:
        # 等后台循环至少执行一步
        _wait_for(lambda: client.get("/api/status").json()["market"] is not None)
        assert app.state.engine.running is False

        # 空 JSON 对象表示反转（false -> true）
        r = client.post("/api/toggle", json={})
        assert r.status_code == 200 and r.json() == {"ok": True, "running": True, "requested": True}
        assert app.state.engine.running is True
        assert any("启动自动交易" in log["message"] for log in client.get("/api/status").json()["logs"])

        # 手工放入一笔其他市场的未成交挂单，验证停止时统一撤销
        req = make_order_request(
            "MANUAL-TOGGLE-MARKET", side="BUY", outcome="YES", purpose="ENTRY", price=0.27, qty=18.51
        )
        app.state.store.create_order(
            req,
            time.time(),
            status="OPEN",
            exchange_order_hash=req.order_hash,
            exchange_order_id="manual-1",
            dry_run=True,
        )
        assert len(app.state.store.list_open_orders()) == 1

        # 无 Body（缺省/null）表示反转：true -> false，并撤销全部挂单
        r2 = client.post("/api/toggle")
        assert r2.status_code == 200, r2.text
        assert r2.json() == {"ok": True, "running": False, "requested": False}
        assert app.state.engine.running is False
        assert app.state.store.get_order(req.local_order_id).status == "CANCELLED"
        assert app.state.store.list_open_orders() == []
        logs = client.get("/api/status").json()["logs"]
        assert any("自动交易已停止：已撤销 1 笔本地挂单" in log["message"] for log in logs)

        # {"running": null} 同样反转（false -> true）
        r3 = client.post("/api/toggle", json={"running": None})
        assert r3.status_code == 200 and r3.json()["running"] is True and r3.json()["requested"] is True
        # 显式 true 幂等
        r4 = client.post("/api/toggle", json={"running": True})
        assert r4.status_code == 200 and r4.json() == {"ok": True, "running": True, "requested": True}
        # 显式 false
        r5 = client.post("/api/toggle", json={"running": False})
        assert r5.status_code == 200 and r5.json() == {"ok": True, "running": False, "requested": False}
        assert app.state.engine.running is False

        # 非法 payload 返回 422 且不改变运行状态
        before = app.state.engine.running
        for payload in ({"foo": 1}, {"running": "not-a-bool"}, {"running": 123}):
            bad = client.post("/api/toggle", json=payload)
            assert bad.status_code == 422, f"{payload} -> {bad.status_code} {bad.text}"
            assert app.state.engine.running is before
        # 最终状态通过 /api/status 可见
        st = client.get("/api/status").json()
        assert st["running"] is False and st["stats"]["open_orders"] == 0


def test_live_mode_startup_requires_api_key_and_private_key(tmp_path):
    app = create_app(make_settings(tmp_path, dry_run=False, api_key="", private_key=""))
    with pytest.raises(RuntimeError, match="PREDICT_API_KEY"):
        with TestClient(app):
            pass

    p2 = tmp_path / "missing-key"
    p2.mkdir()
    app2 = create_app(make_settings(p2, dry_run=False, api_key="test-api-key", private_key=""))
    with pytest.raises(SignerError):
        with TestClient(app2):
            pass

    p3 = tmp_path / "invalid-key"
    p3.mkdir()
    app3 = create_app(make_settings(p3, dry_run=False, api_key="test-api-key", private_key="0xdeadbeef"))
    with pytest.raises(SignerError) as excinfo:
        with TestClient(app3):
            pass
    assert "deadbeef" not in str(excinfo.value)  # 不在错误信息中回显私钥


def test_live_mode_startup_rejects_invalid_wallet_address_without_exposing_key(tmp_path):
    # 合法私钥 + 不匹配的展示地址：启动必须失败（防止误用错误钱包）
    from tests.test_signer import TEST_ADDRESS, TEST_PRIVATE_KEY

    app = create_app(
        make_settings(
            tmp_path,
            dry_run=False,
            api_key="test-api-key",
            private_key=TEST_PRIVATE_KEY,
            wallet_address="0x0000000000000000000000000000000000000001",
        )
    )
    with pytest.raises(SignerError) as excinfo:
        with TestClient(app):
            pass
    msg = str(excinfo.value)
    assert "钱包地址" in msg or "wallet" in msg.lower()
    assert TEST_PRIVATE_KEY not in msg and TEST_ADDRESS not in msg
