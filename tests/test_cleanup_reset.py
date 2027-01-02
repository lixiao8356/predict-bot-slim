from __future__ import annotations

import json
import time
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from server import create_app
from tests.helpers import (
    Clock,
    StubDiscovery,
    build_core,
    build_engine,
    make_order_request,
    make_settings,
)

BASE = 1_800_000_000.0


def _engine(tmp_path: Path, now: float = BASE):
    settings = make_settings(tmp_path, auto_start=False)
    clock = Clock(now)
    core = build_core(settings, clock, with_engine=False)
    engine = build_engine(core, StubDiscovery(None, None), clock=clock)
    return engine, core


def _add_aux_position(
    engine,
    market_id: str,
    phase: str,
    *,
    end_ts: float,
    net_pnl: float = 0.0,
    close_reason: str = "",
    settled_at: float | None = None,
    outcome: str = "YES",
    entry_price: float = 0.4,
    qty: float = 10.0,
) -> None:
    with engine.aux._lock:
        engine.aux._conn.execute(
            "INSERT OR REPLACE INTO settlement_positions "
            "(market_id, market_title, timeframe, outcome, phase, entry_price, original_qty, remaining_qty, "
            "end_ts, opened_at, grace_seconds, settled_at, settlement_key, outcome_result, payout, net_pnl, "
            "close_reason, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 30, ?, ?, ?, 0, ?, ?, ?, ?)",
            (
                market_id,
                market_id,
                "5m",
                outcome,
                phase,
                entry_price,
                qty,
                qty,
                end_ts,
                end_ts - 300,
                settled_at,
                f"key-{market_id}" if settled_at else None,
                outcome if settled_at else None,
                net_pnl,
                close_reason,
                end_ts,
                end_ts,
            ),
        )
        engine.aux._conn.commit()


def _add_aux_ledger(engine, market_id: str, *, net_pnl: float, now: float) -> None:
    with engine.aux._lock:
        engine.aux._conn.execute(
            "INSERT OR REPLACE INTO settlement_ledger "
            "(settlement_key, source, market_id, outcome, entry_price, qty, payout, net_pnl, phase, close_reason, "
            "resolved_at, daily_date, count_in_daily, stair_idx_before, stair_idx_after, stair_policy, created_at) "
            "VALUES (?, 'SETTLEMENT', ?, 'YES', 0.4, 10, 0, ?, 'SETTLED', 'TEST', ?, ?, 0, 0, 0, '', ?)",
            (f"ledger-{market_id}", market_id, net_pnl, now, time.strftime("%Y-%m-%d", time.gmtime(now)), now),
        )
        engine.aux._conn.commit()


def _set_stair(engine, idx: int, *, now: float) -> None:
    with engine.aux._lock:
        engine.aux._conn.execute(
            "UPDATE stair_state SET ladder_idx = ?, last_market_id = ?, last_settlement_key = ?, last_pnl = ?, updated_at = ? WHERE id = 1",
            (idx, "M-PREV", "key-prev", -3.5, now),
        )
        engine.aux._conn.commit()


def _add_filled_order(store, market_id: str, *, dry_run: bool, now: float, exchange_order_id: str | None = None):
    req = make_order_request(market_id=market_id, side="BUY", purpose="ENTRY", price=0.3, qty=10.0, now_ts=now)
    return store.create_order(
        req,
        now_ts=now,
        status="FILLED",
        exchange_order_id=exchange_order_id or f"ex-{market_id}",
        dry_run=dry_run,
    )


def test_cleanup_dry_run_actual_source_filter_backup_and_stair_reset(tmp_path):
    engine, core = _engine(tmp_path)
    _set_stair(engine, 2, now=BASE)
    # 来源由 FILLED 订单 dry_run 决定（SIM 的 market_id 故意不带 paper- 前缀）
    _add_filled_order(core.store, "M-OLD-LIVE", dry_run=False, now=BASE - 10 * 86400)
    _add_filled_order(core.store, "M-OLD-SIM", dry_run=True, now=BASE - 10 * 86400)
    _add_aux_position(engine, "M-OLD-LIVE", "SETTLED", end_ts=BASE - 10 * 86400, settled_at=BASE - 9 * 86400, net_pnl=1.0)
    _add_aux_position(engine, "M-OLD-SIM", "SETTLED", end_ts=BASE - 10 * 86400, settled_at=BASE - 9 * 86400, net_pnl=-1.0)
    _add_aux_position(engine, "M-OLD-EXPIRED", "PENDING_SETTLEMENT", end_ts=BASE - 10 * 86400, close_reason="EXPIRED_UNRESOLVED")
    _add_aux_position(engine, "M-ACTIVE-OPEN", "OPEN", end_ts=BASE - 20 * 86400)
    _add_aux_position(engine, "M-RECENT-LIVE", "SETTLED", end_ts=BASE - 86400, settled_at=BASE - 3600, net_pnl=0.5)

    before_keys = {r["market_id"] for r in engine.aux.list_positions(include_terminal=True)}
    before_today = engine.split_realized_pnl_view(BASE)
    before_history = engine.history_pnl_view(BASE)
    backups_dir = tmp_path / "backups"

    dry = engine.cleanup_history_data(now=BASE, keep_days=7, dry_run=True, source="ALL")
    assert dry["ok"] is True and dry["dry_run"] is True and dry["mutated"] is False
    assert dry["matched"] == 3
    assert dry["would_prune"] == {"aux_terminal_pruned": 2, "aux_expired_unresolved_pruned": 1}
    assert dry["backup_path"] is None
    assert not backups_dir.exists() or not any(backups_dir.iterdir())
    assert {r["market_id"] for r in engine.aux.list_positions(include_terminal=True)} == before_keys
    assert engine.aux.get_stair_state()["ladder_idx"] == 2
    assert dry["impact"]["today_pnl_unchanged"] is True
    assert dry["impact"]["history_baseline_unchanged"] is True

    res = engine.cleanup_history_data(now=BASE, keep_days=7, dry_run=False, source="LIVE")
    assert res["ok"] is True and res["mutated"] is True
    assert res["source"] == "LIVE"
    assert res["pruned"] == {"aux_terminal_pruned": 1, "aux_expired_unresolved_pruned": 1}
    assert res["deleted_rows"] == 2
    assert res["stair_reset"] is True
    state = engine.aux.get_stair_state()
    assert state["ladder_idx"] == 0 and state["last_market_id"] is None and state["last_settlement_key"] is None
    assert float(state["last_pnl"] or 0.0) == 0.0
    remaining = {r["market_id"] for r in engine.aux.list_positions(include_terminal=True)}
    assert remaining == {"M-OLD-SIM", "M-ACTIVE-OPEN", "M-RECENT-LIVE"}
    # 今日盈亏/历史基线不因清理改变
    assert engine.split_realized_pnl_view(BASE) == before_today
    assert engine.history_pnl_view(BASE) == before_history
    assert res["impact"]["today_pnl_unchanged"] is True
    assert res["impact"]["history_baseline_unchanged"] is True
    # 备份必须存在且包含 aux SQLite 文件
    backup_path = Path(res["backup_path"])
    assert backup_path.exists() and backup_path.suffix == ".zip"
    with zipfile.ZipFile(backup_path) as zf:
        names = zf.namelist()
        assert any(name.endswith(".aux.db") for name in names)

    # SIM 过滤只删除 SIM 旧记录
    sim_res = engine.cleanup_history_data(now=BASE, keep_days=7, dry_run=False, source="SIM")
    assert sim_res["ok"] is True
    assert sim_res["pruned"] == {"aux_terminal_pruned": 1, "aux_expired_unresolved_pruned": 0}
    remaining = {r["market_id"] for r in engine.aux.list_positions(include_terminal=True)}
    assert remaining == {"M-ACTIVE-OPEN", "M-RECENT-LIVE"}

    # 时间范围过滤：仅命中范围内的 M-RECENT-LIVE
    rng = engine.cleanup_history_data(
        now=BASE,
        keep_days=0,
        dry_run=True,
        source="ALL",
        start_ts=BASE - 2 * 86400,
        end_ts=BASE - 3600,
    )
    assert rng["ok"] is True and rng["matched"] == 1
    assert rng["matched_market_ids"] == ["M-RECENT-LIVE"]
    rng_none = engine.cleanup_history_data(
        now=BASE,
        keep_days=0,
        dry_run=True,
        source="ALL",
        start_ts=BASE - 3 * 86400,
        end_ts=BASE - 1.5 * 86400,
    )
    assert rng_none["ok"] is True and rng_none["matched"] == 0

    # 非法来源
    with pytest.raises(ValueError):
        engine.cleanup_history_data(now=BASE, dry_run=True, source="BAD")


def test_cleanup_backup_failure_aborts_all_mutations(tmp_path):
    engine, core = _engine(tmp_path)
    _set_stair(engine, 2, now=BASE)
    _add_filled_order(core.store, "M-OLD-LIVE", dry_run=False, now=BASE - 10 * 86400)
    _add_aux_position(engine, "M-OLD-LIVE", "SETTLED", end_ts=BASE - 10 * 86400, settled_at=BASE - 9 * 86400, net_pnl=1.0)
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")

    res = engine.cleanup_history_data(
        now=BASE,
        keep_days=7,
        dry_run=False,
        source="ALL",
        backup_dir=blocker / "sub",
    )
    assert res["ok"] is False
    assert res["error"] == "backup_failed"
    assert res["mutated"] is False
    assert res["backup_path"] is None
    assert engine.aux.get_position("M-OLD-LIVE") is not None
    assert engine.aux.get_stair_state()["ladder_idx"] == 2


def test_reset_history_pnl_requires_backup_and_resets_stair_idempotently(tmp_path):
    engine, _core = _engine(tmp_path)
    _set_stair(engine, 2, now=BASE)
    original_backup = engine._create_aux_backup
    engine._create_aux_backup = lambda *a, **k: (None, "disk full")  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="backup_failed"):
        engine.reset_history_pnl(client_request_id="req-fail", confirm=True, now=BASE)
    assert engine.aux.get_stair_state()["ladder_idx"] == 2
    assert engine._history_reset_meta() == {}
    engine._create_aux_backup = original_backup  # type: ignore[method-assign]

    res = engine.reset_history_pnl(client_request_id="req-1", confirm=True, reason="test", now=BASE)
    assert res["ok"] is True and res["idempotent_replay"] is False
    assert Path(res["backup_path"]).exists()
    assert res["stair_reset"]["changed"] is True
    state = engine.aux.get_stair_state()
    assert state["ladder_idx"] == 0 and state["last_market_id"] is None and state["last_settlement_key"] is None
    snap = engine.snapshot()
    cfg = engine.config_manager.get()
    ladder = list(cfg.stair_ladder or [1.0])
    assert snap["stair"]["index"] == 0
    assert snap["stair"]["level"] == 1
    assert snap["stair"]["multiplier"] == pytest.approx(float(ladder[0]))
    assert snap["stair"]["last_market_id"] is None
    assert snap["stair"]["last_settlement_key"] is None
    assert snap["money_management"]["multiplier"] == pytest.approx(float(ladder[0]))
    assert snap["money_management"]["level"] == 1
    assert res["impact"]["today_pnl_unchanged"] is True

    replay = engine.reset_history_pnl(client_request_id="req-1", confirm=True, now=BASE + 1)
    assert replay["ok"] is True and replay["idempotent_replay"] is True
    assert replay["backup_path"] is None
    assert replay["stair_reset"]["changed"] is False


def test_snapshot_source_buckets_do_not_leak(tmp_path):
    engine, core = _engine(tmp_path)
    store = core.store
    # LIVE: 0.30 -> 0.50, 10 份 => +2.0；SIM: 0.30 -> 0.20, 10 份 => -1.0
    live_entry = make_order_request(market_id="M-LIVE-SRC", side="BUY", purpose="ENTRY", price=0.30, qty=10.0, now_ts=BASE - 200)
    store.create_order(live_entry, now_ts=BASE - 200, status="OPEN", dry_run=False)
    store.apply_fill(live_entry.local_order_id, 0.30, 10.0, BASE - 200)
    live_exit = make_order_request(market_id="M-LIVE-SRC", side="SELL", purpose="TP", price=0.50, qty=10.0, now_ts=BASE - 150)
    store.create_order(live_exit, now_ts=BASE - 150, status="OPEN", dry_run=False)
    store.apply_fill(live_exit.local_order_id, 0.50, 10.0, BASE - 150)

    sim_entry = make_order_request(market_id="paper-SIM-SRC", side="BUY", purpose="ENTRY", price=0.30, qty=10.0, now_ts=BASE - 120)
    store.create_order(sim_entry, now_ts=BASE - 120, status="OPEN", exchange_order_id="paper-ex-entry", dry_run=True)
    store.apply_fill(sim_entry.local_order_id, 0.30, 10.0, BASE - 120)
    sim_exit = make_order_request(market_id="paper-SIM-SRC", side="SELL", purpose="TP", price=0.20, qty=10.0, now_ts=BASE - 60)
    store.create_order(sim_exit, now_ts=BASE - 60, status="OPEN", exchange_order_id="paper-ex-exit", dry_run=True)
    store.apply_fill(sim_exit.local_order_id, 0.20, 10.0, BASE - 60)

    _add_aux_position(engine, "M-LIVE-SRC", "SETTLED", end_ts=BASE - 300, settled_at=BASE - 200, net_pnl=2.0)
    _add_aux_position(engine, "paper-SIM-SRC", "SETTLED", end_ts=BASE - 300, settled_at=BASE - 200, net_pnl=-1.0)
    _add_aux_ledger(engine, "M-LIVE-SRC", net_pnl=2.0, now=BASE)
    _add_aux_ledger(engine, "paper-SIM-SRC", net_pnl=-1.0, now=BASE)

    snap = engine.snapshot()
    assert snap["live_today_realized_pnl"] == pytest.approx(2.0)
    assert snap["sim_today_realized_pnl"] == pytest.approx(-1.0)

    assert {o["market_id"] for o in snap["live_orders"]} == {"M-LIVE-SRC"}
    assert {o["market_id"] for o in snap["sim_orders"]} == {"paper-SIM-SRC"}
    assert all(o["record_source"] == "LIVE" for o in snap["live_orders"])
    assert all(o["record_source"] == "SIM" for o in snap["sim_orders"])

    assert {o["market_id"] for o in snap["live_pnl_log"]} == {"M-LIVE-SRC"}
    assert {o["market_id"] for o in snap["sim_pnl_log"]} == {"paper-SIM-SRC"}

    assert {p["market_id"] for p in snap["live_settlement_positions"]} == {"M-LIVE-SRC"}
    assert {p["market_id"] for p in snap["sim_settlement_positions"]} == {"paper-SIM-SRC"}
    assert all(p["record_source"] == "LIVE" for p in snap["live_settlement_positions"])
    assert all(p["record_source"] == "SIM" for p in snap["sim_settlement_positions"])

    assert {p["market_id"] for p in snap["live_settlement_ledger"]} == {"M-LIVE-SRC"}
    assert {p["market_id"] for p in snap["sim_settlement_ledger"]} == {"paper-SIM-SRC"}

    pos_sources = {p["market_id"]: p["record_source"] for p in snap["positions"]}
    assert pos_sources["M-LIVE-SRC"] == "LIVE"
    assert pos_sources["paper-SIM-SRC"] == "SIM"

    # 显式 record_source 优先于 dry_run，避免二次分类串来源
    assert engine._classify_record_source({"record_source": "LIVE", "dry_run": True}) == "LIVE"
    assert engine._classify_record_source({"record_source": "SIM", "dry_run": False}) == "SIM"


def test_history_cleanup_and_reset_api_safe_defaults(tmp_path):
    app = create_app(make_settings(tmp_path, auto_start=False))
    with TestClient(app) as client:
        r = client.post("/api/history_cleanup", json={})
        assert r.status_code == 200
        body = r.json()
        assert body["ok"] is True and body["dry_run"] is True and body["mutated"] is False
        r2 = client.post("/api/history_cleanup", json={"dry_run": False, "source": "LIVE"})
        assert r2.status_code == 400 and "confirm" in r2.json()["error"]
        r3 = client.post("/api/history_cleanup", json={"dry_run": True, "source": "BAD"})
        assert r3.status_code == 400
        r4 = client.post("/api/history_pnl/reset", json={"confirm": False, "client_request_id": "x"})
        assert r4.status_code == 400
        r5 = client.post("/api/history_pnl/reset", json={"confirm": True, "client_request_id": ""})
        assert r5.status_code == 400


def test_frontend_five_core_fields_and_cleanup_controls():
    html = open("static/index.html", "r", encoding="utf-8").read()
    for marker in [
        "当前投入",
        "开仓价格",
        "方向（买涨/买跌）",
        "当期最终盈亏",
        "今日 LIVE / SIM 盈亏",
        "买涨 YES",
        "买跌 NO",
        "持仓中（待结算）",
        "function finalCyclePnl",
        "const activeInvested = activePos ? currentInvestedOf(activePos) : 0;",
        'id="cleanupSource"',
        'id="cleanupKeepDays"',
        'id="cleanupPreviewBtn"',
        'id="cleanupHistoryBtn"',
        'id="cleanupResult"',
        "/api/history_cleanup",
        "dry_run: true",
    ]:
        assert marker in html, marker
    # 结算/交易表格统一滚动与最小宽度
    assert "overflow-x:auto" in html
    assert ".trade-table.orders-table { min-width: 760px; }" in html
    assert ".trade-table.settlement-table { min-width: 780px; }" in html
    # 前端仍保持 30 个唯一 data-key 契约
    import re
    keys = re.findall(r'data-key="([a-zA-Z0-9_]+)"', html)
    assert len(keys) == 30 and len(set(keys)) == 30
