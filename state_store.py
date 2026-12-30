"""SQLite 持久化层（predict_bot.db）。

三张核心表：
- positions    : 按 market_id 追踪 FLAT / OPEN / TP1_DONE、入场均价、总份数、剩余份数、已实现盈亏
- orders       : 本地订单 ID、交易所 orderHash/orderId、方向、限价、状态，防止重启后重复发单
- daily_stats  : 按 UTC 日期累计已实现盈亏与成交笔数，并持久化日内熔断锁

所有成交记账都在单个 BEGIN IMMEDIATE 事务内完成，避免仓位、订单、日统计不一致。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from models import (
    DailyStats,
    FillResult,
    OrderRecord,
    OrderRequest,
    Position,
    PositionState,
)

QTY_EPS = 1e-8

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS positions (
    market_id      TEXT PRIMARY KEY,
    market_title   TEXT NOT NULL DEFAULT '',
    timeframe      TEXT NOT NULL DEFAULT '',
    outcome        TEXT NOT NULL DEFAULT '',
    state          TEXT NOT NULL DEFAULT 'FLAT' CHECK (state IN ('FLAT', 'OPEN', 'TP1_DONE')),
    entry_price    REAL NOT NULL DEFAULT 0,
    total_qty      REAL NOT NULL DEFAULT 0,
    remaining_qty  REAL NOT NULL DEFAULT 0,
    realized_pnl   REAL NOT NULL DEFAULT 0,
    end_ts         REAL,
    opened_at      TEXT,
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    local_order_id       TEXT PRIMARY KEY,
    exchange_order_hash  TEXT,
    exchange_order_id    TEXT,
    market_id            TEXT NOT NULL,
    side                 TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
    outcome              TEXT NOT NULL CHECK (outcome IN ('YES', 'NO')),
    purpose              TEXT NOT NULL,
    price                REAL NOT NULL,
    qty                  REAL NOT NULL,
    notional_usdt        REAL NOT NULL,
    filled_qty           REAL NOT NULL DEFAULT 0,
    avg_fill_price       REAL,
    realized_pnl         REAL NOT NULL DEFAULT 0,
    status               TEXT NOT NULL,
    is_post_only         INTEGER NOT NULL DEFAULT 1,
    protocol             TEXT NOT NULL DEFAULT 'LEGACY',
    dry_run              INTEGER NOT NULL DEFAULT 1,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    raw_json             TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_orders_market_status ON orders (market_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at DESC);

CREATE TABLE IF NOT EXISTS daily_stats (
    trade_date      TEXT PRIMARY KEY,
    realized_pnl    REAL NOT NULL DEFAULT 0,
    trades          INTEGER NOT NULL DEFAULT 0,
    circuit_breaker INTEGER NOT NULL DEFAULT 0,
    updated_at      TEXT NOT NULL
);
"""


def utc_date_str(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else datetime.now(timezone.utc).timestamp(), timezone.utc).strftime("%Y-%m-%d")


def utc_iso(ts: float | None = None) -> str:
    value = ts if ts is not None else datetime.now(timezone.utc).timestamp()
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class StateStoreError(RuntimeError):
    pass


class StateStore:
    def __init__(self, db_path: str | Path = "predict_bot.db") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        if self.db_path != ":memory:":
            parent = Path(self.db_path).expanduser().resolve().parent
            parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30.0, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA busy_timeout = 10000")
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
            self._conn.executescript(SCHEMA_SQL)

    # ------------------------------------------------------------------ 基础工具
    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass

    def schema_tables(self) -> dict[str, list[str]]:
        with self._lock:
            names = [r["name"] for r in self._conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            result: dict[str, list[str]] = {}
            for name in names:
                cols = [r["name"] for r in self._conn.execute(f"PRAGMA table_info({name})")]
                result[name] = cols
            return result

    @staticmethod
    def _decode_raw(raw_json: str | None) -> dict[str, Any]:
        try:
            data = json.loads(raw_json or "{}")
            return data if isinstance(data, dict) else {}
        except (TypeError, json.JSONDecodeError):
            return {}

    # ------------------------------------------------------------------ positions
    @staticmethod
    def _row_to_position(row: sqlite3.Row) -> Position:
        return Position(
            market_id=row["market_id"],
            market_title=row["market_title"],
            timeframe=row["timeframe"],
            outcome=row["outcome"],
            state=row["state"],
            entry_price=float(row["entry_price"]),
            total_qty=float(row["total_qty"]),
            remaining_qty=float(row["remaining_qty"]),
            realized_pnl=float(row["realized_pnl"]),
            end_ts=float(row["end_ts"]) if row["end_ts"] is not None else None,
            opened_at=row["opened_at"],
            updated_at=row["updated_at"],
        )

    def upsert_market_position_meta(self, market_id: str, title: str, timeframe: str, end_ts: float | None, now_ts: float) -> None:
        """为即将交易的 market 建立/刷新 FLAT 元数据行，不触碰已有仓位与盈亏。"""
        now_iso = utc_iso(now_ts)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute("SELECT * FROM positions WHERE market_id = ?", (market_id,)).fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO positions (market_id, market_title, timeframe, outcome, state, entry_price, total_qty, remaining_qty, realized_pnl, end_ts, opened_at, updated_at) "
                        "VALUES (?, ?, ?, '', 'FLAT', 0, 0, 0, 0, ?, NULL, ?)",
                        (market_id, title, timeframe, end_ts, now_iso),
                    )
                else:
                    self._conn.execute(
                        "UPDATE positions SET market_title = ?, timeframe = ?, end_ts = ? WHERE market_id = ?",
                        (title or row["market_title"], timeframe or row["timeframe"], end_ts if end_ts is not None else row["end_ts"], market_id),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_position(self, market_id: str) -> Position | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM positions WHERE market_id = ?", (market_id,)).fetchone()
            return self._row_to_position(row) if row else None

    def list_positions(self, include_flat: bool = True) -> list[Position]:
        with self._lock:
            if include_flat:
                rows = self._conn.execute("SELECT * FROM positions ORDER BY updated_at DESC, market_id DESC").fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM positions WHERE state != 'FLAT' ORDER BY updated_at DESC").fetchall()
            return [self._row_to_position(r) for r in rows]

    def latest_trade_positions(self, limit: int = 20) -> list[Position]:
        """优先展示有交易活动的仓位（OPEN / TP1_DONE 或已实现盈亏/总份数非零）。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM positions WHERE state != 'FLAT' OR total_qty > 0 OR ABS(realized_pnl) > 0 "
                "ORDER BY CASE WHEN state != 'FLAT' THEN 0 ELSE 1 END, updated_at DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
            return [self._row_to_position(r) for r in rows]

    # ------------------------------------------------------------------ orders
    @staticmethod
    def _row_to_order(row: sqlite3.Row) -> OrderRecord:
        return OrderRecord(
            local_order_id=row["local_order_id"],
            exchange_order_hash=row["exchange_order_hash"],
            exchange_order_id=row["exchange_order_id"],
            market_id=row["market_id"],
            side=row["side"],
            outcome=row["outcome"],
            purpose=row["purpose"],
            price=float(row["price"]),
            qty=float(row["qty"]),
            notional_usdt=float(row["notional_usdt"]),
            filled_qty=float(row["filled_qty"]),
            avg_fill_price=float(row["avg_fill_price"]) if row["avg_fill_price"] is not None else None,
            realized_pnl=float(row["realized_pnl"]),
            status=row["status"],
            is_post_only=bool(row["is_post_only"]),
            protocol=row["protocol"],
            dry_run=bool(row["dry_run"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            raw=StateStore._decode_raw(row["raw_json"]),
        )

    def create_order(
        self,
        request: OrderRequest,
        now_ts: float,
        *,
        status: str = "OPEN",
        exchange_order_hash: str | None = None,
        exchange_order_id: str | None = None,
        dry_run: bool = True,
    ) -> OrderRecord:
        now_iso = utc_iso(now_ts)
        meta = request.to_meta()
        meta["price"] = request.price
        meta["qty"] = request.qty
        raw_json = json.dumps(meta, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT INTO orders (local_order_id, exchange_order_hash, exchange_order_id, market_id, side, outcome, purpose, price, qty, notional_usdt, filled_qty, avg_fill_price, realized_pnl, status, is_post_only, protocol, dry_run, created_at, updated_at, raw_json) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, 0, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        request.local_order_id,
                        exchange_order_hash,
                        exchange_order_id,
                        request.market_id,
                        request.side,
                        request.outcome,
                        request.purpose,
                        float(request.price),
                        float(request.qty),
                        float(request.notional_usdt),
                        status,
                        1 if request.is_post_only else 0,
                        request.protocol,
                        1 if dry_run else 0,
                        now_iso,
                        now_iso,
                        raw_json,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        record = self.get_order(request.local_order_id)
        assert record is not None
        return record

    def update_order_exchange(
        self,
        local_order_id: str,
        *,
        status: str | None = None,
        exchange_order_hash: str | None = None,
        exchange_order_id: str | None = None,
        now_ts: float,
    ) -> bool:
        with self._lock:
            existing = self.get_order(local_order_id)
            if existing is None:
                return False
            new_status = status or existing.status
            self._conn.execute(
                "UPDATE orders SET status = ?, exchange_order_hash = COALESCE(?, exchange_order_hash), exchange_order_id = COALESCE(?, exchange_order_id), updated_at = ? WHERE local_order_id = ?",
                (new_status, exchange_order_hash, exchange_order_id, utc_iso(now_ts), local_order_id),
            )
            return True

    def update_order_status(self, local_order_id: str, status: str, now_ts: float, *, reason: str | None = None) -> bool:
        with self._lock:
            existing = self.get_order(local_order_id)
            if existing is None:
                return False
            if existing.status in ("FILLED",) and status == "CANCELLED":
                return False
            raw = dict(existing.raw)
            if reason:
                raw["status_reason"] = reason
            self._conn.execute(
                "UPDATE orders SET status = ?, updated_at = ?, raw_json = ? WHERE local_order_id = ?",
                (status, utc_iso(now_ts), json.dumps(raw, ensure_ascii=False, separators=(",", ":")), local_order_id),
            )
            return True

    def get_order(self, local_order_id: str) -> OrderRecord | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM orders WHERE local_order_id = ?", (local_order_id,)).fetchone()
            return self._row_to_order(row) if row else None

    def list_orders(self, limit: int = 100, market_id: str | None = None) -> list[OrderRecord]:
        with self._lock:
            if market_id:
                rows = self._conn.execute(
                    "SELECT * FROM orders WHERE market_id = ? ORDER BY created_at DESC, rowid DESC LIMIT ?", (market_id, int(limit))
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM orders ORDER BY created_at DESC, rowid DESC LIMIT ?", (int(limit),)).fetchall()
            return [self._row_to_order(r) for r in rows]

    def list_open_orders(
        self,
        market_id: str | None = None,
        *,
        purpose: str | None = None,
        side: str | None = None,
        outcome: str | None = None,
    ) -> list[OrderRecord]:
        clauses = ["status IN ('OPEN', 'PENDING')"]
        params: list[Any] = []
        if market_id is not None:
            clauses.append("market_id = ?")
            params.append(market_id)
        if purpose is not None:
            clauses.append("purpose = ?")
            params.append(purpose)
        if side is not None:
            clauses.append("side = ?")
            params.append(side)
        if outcome is not None:
            clauses.append("outcome = ?")
            params.append(outcome)
        sql = f"SELECT * FROM orders WHERE {' AND '.join(clauses)} ORDER BY created_at ASC, rowid ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_order(r) for r in rows]

    def get_open_entry_order(self, market_id: str) -> OrderRecord | None:
        orders = self.list_open_orders(market_id, purpose="ENTRY", side="BUY")
        return orders[0] if orders else None

    def has_active_entry(self, market_id: str) -> bool:
        return self.get_open_entry_order(market_id) is not None

    def get_open_exit_order(self, market_id: str) -> OrderRecord | None:
        orders = self.list_open_orders(market_id, purpose=None, side="SELL")
        return orders[0] if orders else None

    def list_filled_orders(self, limit: int = 100, market_id: str | None = None) -> list[OrderRecord]:
        with self._lock:
            if market_id:
                rows = self._conn.execute(
                    "SELECT * FROM orders WHERE status = 'FILLED' AND market_id = ? ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                    (market_id, int(limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM orders WHERE status = 'FILLED' ORDER BY updated_at DESC, rowid DESC LIMIT ?", (int(limit),)
                ).fetchall()
            return [self._row_to_order(r) for r in rows]

    # ------------------------------------------------------------------ daily stats
    @staticmethod
    def _row_to_daily(row: sqlite3.Row) -> DailyStats:
        return DailyStats(
            trade_date=row["trade_date"],
            realized_pnl=float(row["realized_pnl"]),
            trades=int(row["trades"]),
            circuit_breaker=bool(row["circuit_breaker"]),
            updated_at=row["updated_at"],
        )

    def _get_or_create_daily_in_tx(self, trade_date: str, now_iso: str) -> sqlite3.Row:
        row = self._conn.execute("SELECT * FROM daily_stats WHERE trade_date = ?", (trade_date,)).fetchone()
        if row is None:
            self._conn.execute(
                "INSERT INTO daily_stats (trade_date, realized_pnl, trades, circuit_breaker, updated_at) VALUES (?, 0, 0, 0, ?)",
                (trade_date, now_iso),
            )
            row = self._conn.execute("SELECT * FROM daily_stats WHERE trade_date = ?", (trade_date,)).fetchone()
        assert row is not None
        return row

    def get_daily_stats(self, now_ts: float | None = None, trade_date: str | None = None) -> DailyStats:
        value = now_ts if now_ts is not None else datetime.now(timezone.utc).timestamp()
        date_key = trade_date or utc_date_str(value)
        with self._lock:
            row = self._conn.execute("SELECT * FROM daily_stats WHERE trade_date = ?", (date_key,)).fetchone()
            if row is None:
                return DailyStats(trade_date=date_key, realized_pnl=0.0, trades=0, circuit_breaker=False, updated_at=utc_iso(value))
            return self._row_to_daily(row)

    def get_daily_history(self, limit: int = 7) -> list[DailyStats]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM daily_stats ORDER BY trade_date DESC LIMIT ?", (int(limit),)).fetchall()
            return [self._row_to_daily(r) for r in rows]

    def set_circuit_breaker(self, now_ts: float, trade_date: str | None = None) -> DailyStats:
        """人工/引擎辅助：锁存某一 UTC 交易日的熔断标记。"""
        date_key = trade_date or utc_date_str(now_ts)
        now_iso = utc_iso(now_ts)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._get_or_create_daily_in_tx(date_key, now_iso)
                self._conn.execute("UPDATE daily_stats SET circuit_breaker = 1, updated_at = ? WHERE trade_date = ?", (now_iso, date_key))
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return self.get_daily_stats(trade_date=date_key)

    # ------------------------------------------------------------------ 成交记账
    def apply_fill(
        self,
        local_order_id: str,
        fill_price: float,
        fill_qty: float,
        now_ts: float,
        *,
        max_daily_loss_usdt: float | None = None,
    ) -> FillResult:
        """原子记录一笔整单成交：更新订单、仓位状态与当日统计，并在触及阈值时锁存熔断。

        目前只支持整单成交（fill_qty == order.qty）；部分成交在实盘对账中先保持挂单。
        """
        if fill_price <= 0 or fill_price >= 1:
            raise StateStoreError(f"成交价超出合法范围 (0,1)：{fill_price}")
        if fill_qty <= 0:
            raise StateStoreError(f"成交数量必须为正：{fill_qty}")
        now_iso = utc_iso(now_ts)
        date_key = utc_date_str(now_ts)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                order_row = self._conn.execute("SELECT * FROM orders WHERE local_order_id = ?", (local_order_id,)).fetchone()
                if order_row is None:
                    raise StateStoreError(f"本地订单不存在：{local_order_id}")
                order = self._row_to_order(order_row)
                if order.status == "FILLED":
                    raise StateStoreError(f"订单已成交，禁止重复记账：{local_order_id}")
                if order.status in ("CANCELLED", "REJECTED", "EXPIRED", "INVALIDATED"):
                    raise StateStoreError(f"订单状态 {order.status} 不允许成交记账：{local_order_id}")
                if abs(float(fill_qty) - order.qty) > 1e-6:
                    raise StateStoreError("仅支持整单成交：fill_qty 必须等于订单 qty")

                price_d = float(fill_price)
                qty_d = round(float(fill_qty), 8)
                notional = round(price_d * qty_d, 8)
                realized_delta = 0.0
                pos_row = self._conn.execute("SELECT * FROM positions WHERE market_id = ?", (order.market_id,)).fetchone()
                existing = self._row_to_position(pos_row) if pos_row else None

                if order.side == "BUY":
                    if existing is not None and existing.state != "FLAT":
                        raise StateStoreError(
                            f"市场 {order.market_id} 已有持仓（{existing.state}），禁止重复开仓；挂单需要先撤销"
                        )
                    prior_realized = existing.realized_pnl if existing is not None else 0.0
                    market_title = existing.market_title if existing is not None else ""
                    timeframe = existing.timeframe if existing is not None else ""
                    end_ts = existing.end_ts if existing is not None else None
                    self._conn.execute(
                        "INSERT INTO positions (market_id, market_title, timeframe, outcome, state, entry_price, total_qty, remaining_qty, realized_pnl, end_ts, opened_at, updated_at) "
                        "VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?) "
                        "ON CONFLICT(market_id) DO UPDATE SET outcome = excluded.outcome, state = 'OPEN', entry_price = excluded.entry_price, "
                        "total_qty = excluded.total_qty, remaining_qty = excluded.remaining_qty, opened_at = excluded.opened_at, updated_at = excluded.updated_at",
                        (order.market_id, market_title, timeframe, order.outcome, price_d, qty_d, qty_d, prior_realized, end_ts, now_iso, now_iso),
                    )
                    state_before = existing.state if existing is not None else "FLAT"
                    state_after = "OPEN"
                elif order.side == "SELL":
                    if existing is None or existing.state not in ("OPEN", "TP1_DONE"):
                        raise StateStoreError(f"市场 {order.market_id} 无持仓，无法卖出")
                    if existing.outcome != order.outcome:
                        raise StateStoreError(f"卖出方向 {order.outcome} 与持仓方向 {existing.outcome} 不一致")
                    if existing.remaining_qty + 1e-8 < qty_d:
                        raise StateStoreError(f"卖出份数 {qty_d} 超过剩余持仓 {existing.remaining_qty}")
                    realized_delta = round((price_d - existing.entry_price) * qty_d, 8)
                    remaining_after = round(existing.remaining_qty - qty_d, 8)
                    if remaining_after < 1e-8:
                        remaining_after = 0.0
                    if order.purpose == "TP1":
                        state_after = "FLAT" if remaining_after <= 0.0 else "TP1_DONE"
                    elif order.purpose in ("TP2", "STOP"):
                        if remaining_after > 0.0:
                            raise StateStoreError(f"{order.purpose} 必须是剩余仓位全平，仍剩余 {remaining_after} 份")
                        state_after = "FLAT"
                    else:
                        state_after = existing.state if remaining_after > 0.0 else "FLAT"
                    state_before = existing.state
                    new_realized = round(existing.realized_pnl + realized_delta, 8)
                    self._conn.execute(
                        "UPDATE positions SET state = ?, remaining_qty = ?, realized_pnl = ?, updated_at = ? WHERE market_id = ?",
                        (state_after, remaining_after, new_realized, now_iso, order.market_id),
                    )
                else:
                    raise StateStoreError(f"未知订单方向：{order.side}")

                order_realized = realized_delta if order.side == "SELL" else 0.0
                raw = dict(order.raw)
                raw["fill_price"] = price_d
                raw["fill_qty"] = qty_d
                raw["filled_at"] = now_iso
                raw["realized_pnl"] = order_realized
                self._conn.execute(
                    "UPDATE orders SET status = 'FILLED', filled_qty = ?, avg_fill_price = ?, realized_pnl = ?, updated_at = ?, raw_json = ? WHERE local_order_id = ?",
                    (qty_d, price_d, order_realized, now_iso, json.dumps(raw, ensure_ascii=False, separators=(",", ":")), local_order_id),
                )

                daily_row = self._get_or_create_daily_in_tx(date_key, now_iso)
                new_daily_pnl = round(float(daily_row["realized_pnl"]) + realized_delta, 8)
                new_trades = int(daily_row["trades"]) + 1
                breaker = bool(daily_row["circuit_breaker"])
                if max_daily_loss_usdt is not None and new_daily_pnl <= -abs(float(max_daily_loss_usdt)) + 1e-9:
                    breaker = True
                self._conn.execute(
                    "UPDATE daily_stats SET realized_pnl = ?, trades = ?, circuit_breaker = ?, updated_at = ? WHERE trade_date = ?",
                    (new_daily_pnl, new_trades, 1 if breaker else 0, now_iso, date_key),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

        order_after = self.get_order(local_order_id)
        position_after = self.get_position(order.market_id)
        daily_after = self.get_daily_stats(trade_date=date_key)
        assert order_after is not None and position_after is not None
        return FillResult(
            order=order_after,
            position=position_after,
            realized_delta=round(realized_delta, 8),
            daily=daily_after,
            state_before=state_before,
            state_after=state_after,
        )

    def execute_readonly(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        """仅用于自检/诊断。"""
        with self._lock:
            return self._conn.execute(sql, tuple(params)).fetchall()
