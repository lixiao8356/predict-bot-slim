"""独立持久化层：结算生命周期、幂等净盈亏账本、楼梯缆档位与手工请求幂等。

设计约束：
- 不修改 ``state_store.py``，不改动其 positions/orders/daily_stats 三张核心表结构；
- 使用与主库同目录的独立 SQLite 文件 ``<db_path>.aux.db`` 保存新表：
  ``settlement_positions`` / ``settlement_ledger`` / ``stair_state`` / ``manual_requests``；
- 所有“结算 / 平仓驱动楼梯缆”的更新都在单事务内完成，并以 ``settlement_key`` 主键去重；
- 重启后可直接从 aux 表恢复 OPEN / PENDING_SETTLEMENT / SETTLED / MANUAL_CLOSED 状态与楼梯档位。
"""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
from dataclasses import fields as dataclass_fields
from pathlib import Path
from typing import Any

from models import Market
from state_store import utc_date_str, utc_iso

logger = logging.getLogger("predict.settlement_store")

EPS = 1e-9
ACTIVE_PHASES = ("OPEN", "PENDING_SETTLEMENT")
TERMINAL_PHASES = ("SETTLED", "MANUAL_CLOSED")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS settlement_positions (
    market_id TEXT PRIMARY KEY,
    market_title TEXT NOT NULL DEFAULT '',
    timeframe TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL CHECK (outcome IN ('YES', 'NO')),
    phase TEXT NOT NULL CHECK (phase IN ('OPEN', 'PENDING_SETTLEMENT', 'SETTLED', 'MANUAL_CLOSED')),
    entry_price REAL NOT NULL,
    original_qty REAL NOT NULL,
    remaining_qty REAL NOT NULL,
    cycle_base_realized REAL NOT NULL DEFAULT 0,
    end_ts REAL NOT NULL,
    opened_at REAL NOT NULL,
    grace_seconds REAL NOT NULL DEFAULT 30,
    market_json TEXT NOT NULL DEFAULT '{}',
    cycle_key TEXT NOT NULL DEFAULT '',
    settled_at REAL,
    settlement_key TEXT,
    outcome_result TEXT,
    payout REAL NOT NULL DEFAULT 0,
    net_pnl REAL NOT NULL DEFAULT 0,
    close_reason TEXT NOT NULL DEFAULT '',
    pending_manual_request_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS settlement_ledger (
    settlement_key TEXT PRIMARY KEY,
    source TEXT NOT NULL CHECK (source IN ('SETTLEMENT', 'MANUAL', 'AUTO')),
    market_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    entry_price REAL NOT NULL,
    qty REAL NOT NULL,
    payout REAL NOT NULL DEFAULT 0,
    net_pnl REAL NOT NULL,
    phase TEXT NOT NULL,
    close_reason TEXT NOT NULL DEFAULT '',
    resolved_at REAL NOT NULL,
    daily_date TEXT NOT NULL,
    count_in_daily INTEGER NOT NULL DEFAULT 0,
    stair_idx_before INTEGER NOT NULL DEFAULT 0,
    stair_idx_after INTEGER NOT NULL DEFAULT 0,
    stair_policy TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_settlement_ledger_date ON settlement_ledger(daily_date);

CREATE TABLE IF NOT EXISTS stair_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    ladder_idx INTEGER NOT NULL DEFAULT 0,
    last_market_id TEXT,
    last_settlement_key TEXT,
    last_pnl REAL NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS manual_requests (
    client_request_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    market_id TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
"""


def aux_db_path_for(db_path: str | Path) -> str:
    raw = str(db_path)
    if raw == ":memory:":
        return ":memory:"
    return raw + ".aux.db"


def to_iso(ts: float) -> str:
    return utc_iso(float(ts))


class AuxStore:
    """结算 / 楼梯缆 / 手工幂等辅助存储（独立 SQLite 文件）。"""

    def __init__(self, db_path: str | Path) -> None:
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
            self._conn.execute(
                "INSERT OR IGNORE INTO stair_state (id, ladder_idx, updated_at) VALUES (1, 0, ?)",
                (time.time(),),
            )

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    # ------------------------------------------------------------------ 基础读写
    def _row_to_dict(self, row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        data = dict(row)
        if "market_json" in data:
            try:
                data["market"] = json.loads(data.get("market_json") or "{}")
            except (TypeError, ValueError):
                data["market"] = {}
        return data

    def get_position(self, market_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)).fetchone()
            return self._row_to_dict(row)

    def list_positions(self, include_terminal: bool = True) -> list[dict[str, Any]]:
        with self._lock:
            if include_terminal:
                rows = self._conn.execute(
                    "SELECT * FROM settlement_positions ORDER BY updated_at DESC, market_id DESC"
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM settlement_positions WHERE phase IN ('OPEN', 'PENDING_SETTLEMENT') ORDER BY updated_at DESC"
                ).fetchall()
            return [self._row_to_dict(r) for r in rows if r is not None]

    def list_pending_settlements(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM settlement_positions WHERE phase = 'PENDING_SETTLEMENT' ORDER BY end_ts ASC, market_id ASC"
            ).fetchall()
            return [self._row_to_dict(r) for r in rows if r is not None]

    def active_position(self, market_id: str) -> dict[str, Any] | None:
        row = self.get_position(market_id)
        if row is not None and row.get("phase") in ACTIVE_PHASES:
            return row
        return None

    # ------------------------------------------------------------------ 生命周期
    def start_cycle(
        self,
        market: Market | None,
        market_id: str,
        *,
        title: str = "",
        timeframe: str = "",
        outcome: str,
        entry_price: float,
        qty: float,
        end_ts: float | None = None,
        now: float,
        grace_seconds: float = 30.0,
        cycle_base_realized: float = 0.0,
        opened_at: float | None = None,
        force_new: bool = False,
    ) -> dict[str, Any]:
        """建立或同步 OPEN 记录；已有活动记录时更新数量/入场信息。"""
        outcome_u = str(outcome).upper()
        if outcome_u not in ("YES", "NO"):
            raise ValueError(f"无效 outcome：{outcome}")
        market_blob = "{}"
        if market is not None:
            try:
                raw = {f.name: getattr(market, f.name) for f in dataclass_fields(Market)}
                market_blob = json.dumps(raw, ensure_ascii=False, default=str)
            except Exception:
                market_blob = "{}"
        now = float(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)
                ).fetchone()
                if existing is not None and existing["phase"] in ACTIVE_PHASES and not force_new:
                    open_ts = float(existing["opened_at"])
                    self._conn.execute(
                        "UPDATE settlement_positions SET market_title = ?, timeframe = ?, outcome = ?, entry_price = ?, "
                        "original_qty = MAX(original_qty, ?), remaining_qty = ?, end_ts = ?, "
                        "grace_seconds = ?, market_json = CASE WHEN ? != '{}' THEN ? ELSE market_json END, updated_at = ? "
                        "WHERE market_id = ?",
                        (
                            title or existing["market_title"],
                            timeframe or existing["timeframe"],
                            outcome_u,
                            float(entry_price),
                            float(qty),
                            float(qty),
                            float(end_ts if end_ts is not None else existing["end_ts"]),
                            float(grace_seconds),
                            market_blob,
                            market_blob,
                            now,
                            market_id,
                        ),
                    )
                else:
                    open_ts = float(now if opened_at is None else opened_at)
                    cycle_key = f"{market_id}:{outcome_u}:{int(round(open_ts * 1000))}"
                    self._conn.execute(
                        "INSERT INTO settlement_positions (market_id, market_title, timeframe, outcome, phase, entry_price, "
                        "original_qty, remaining_qty, cycle_base_realized, end_ts, opened_at, grace_seconds, market_json, "
                        "cycle_key, settled_at, settlement_key, outcome_result, payout, net_pnl, close_reason, "
                        "pending_manual_request_id, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, 0, 0, '', NULL, ?, ?) "
                        "ON CONFLICT(market_id) DO UPDATE SET market_title = excluded.market_title, timeframe = excluded.timeframe, "
                        "outcome = excluded.outcome, phase = 'OPEN', entry_price = excluded.entry_price, original_qty = excluded.original_qty, "
                        "remaining_qty = excluded.remaining_qty, cycle_base_realized = excluded.cycle_base_realized, end_ts = excluded.end_ts, "
                        "opened_at = excluded.opened_at, grace_seconds = excluded.grace_seconds, market_json = excluded.market_json, "
                        "cycle_key = excluded.cycle_key, settled_at = NULL, settlement_key = NULL, outcome_result = NULL, payout = 0, "
                        "net_pnl = 0, close_reason = '', pending_manual_request_id = NULL, created_at = excluded.created_at, updated_at = excluded.updated_at",
                        (
                            market_id,
                            title,
                            timeframe,
                            outcome_u,
                            float(entry_price),
                            float(qty),
                            float(qty),
                            float(cycle_base_realized),
                            float(end_ts if end_ts is not None else 0.0),
                            open_ts,
                            float(grace_seconds),
                            market_blob,
                            cycle_key,
                            now,
                            now,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            row = self._conn.execute("SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)).fetchone()
            return self._row_to_dict(row) or {}

    def update_remaining(self, market_id: str, remaining_qty: float, now: float) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE settlement_positions SET remaining_qty = ?, updated_at = ? WHERE market_id = ? AND phase IN ('OPEN', 'PENDING_SETTLEMENT')",
                (max(0.0, float(remaining_qty)), float(now), market_id),
            )

    def set_pending_manual_request(self, market_id: str, request_id: str | None) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE settlement_positions SET pending_manual_request_id = ?, updated_at = ? WHERE market_id = ?",
                (request_id, time.time(), market_id),
            )

    def mark_expired_unresolved(self, market_id: str, now: float, reason: str = "EXPIRED_UNRESOLVED") -> dict[str, Any] | None:
        """Mark an expired pending settlement as unresolved-needs-review without finalizing PnL."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)
            ).fetchone()
            if row is None:
                return None
            if str(row["phase"]) != "PENDING_SETTLEMENT":
                return self._row_to_dict(row)
            self._conn.execute(
                "UPDATE settlement_positions SET close_reason = ?, updated_at = ? WHERE market_id = ? AND phase = 'PENDING_SETTLEMENT'",
                (str(reason), float(now), market_id),
            )
            row = self._conn.execute(
                "SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)
            ).fetchone()
            return self._row_to_dict(row)

    def clear_stale_pending_manual(self, market_id: str, now: float, max_age_seconds: float = 120.0) -> bool:
        """Clear a hung pending_manual_request_id if stale. Returns True if cleared."""
        with self._lock:
            row = self._conn.execute(
                "SELECT market_id, pending_manual_request_id, updated_at, phase FROM settlement_positions WHERE market_id = ?",
                (market_id,),
            ).fetchone()
            if row is None:
                return False
            req = row["pending_manual_request_id"]
            if not req:
                return False
            updated_at = float(row["updated_at"] or 0.0)
            if updated_at > 0 and (float(now) - updated_at) < float(max_age_seconds):
                return False
            self._conn.execute(
                "UPDATE settlement_positions SET pending_manual_request_id = NULL, close_reason = CASE WHEN close_reason = '' THEN 'STALE_MANUAL_CLEARED' ELSE close_reason END, updated_at = ? WHERE market_id = ?",
                (float(now), market_id),
            )
            return True

    def mark_pending_settlement(self, market_id: str, now: float, grace_seconds: float | None = None) -> dict[str, Any] | None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None
                if row["phase"] in ACTIVE_PHASES:
                    grace = float(row["grace_seconds"] if grace_seconds is None else grace_seconds)
                    self._conn.execute(
                        "UPDATE settlement_positions SET phase = 'PENDING_SETTLEMENT', grace_seconds = ?, updated_at = ? "
                        "WHERE market_id = ? AND phase IN ('OPEN', 'PENDING_SETTLEMENT')",
                        (grace, float(now), market_id),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            row = self._conn.execute("SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)).fetchone()
            return self._row_to_dict(row)

    def mark_open_again(self, market_id: str) -> None:
        return None

    # ------------------------------------------------------------------ 楼梯缆
    def get_stair_index(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT ladder_idx FROM stair_state WHERE id = 1").fetchone()
            return int(row["ladder_idx"]) if row is not None else 0

    def get_stair_state(self) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM stair_state WHERE id = 1").fetchone()
            if row is None:
                return {"ladder_idx": 0, "last_market_id": None, "last_settlement_key": None, "last_pnl": 0.0, "updated_at": None}
            return dict(row)

    def reset_stair_state(self, now: float | None = None) -> dict[str, Any]:
        """Reset stale STAIR ladder state to level 1 / index 0 (idempotent, transactional)."""
        ts = float(time.time() if now is None else now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                before_row = self._conn.execute("SELECT * FROM stair_state WHERE id = 1").fetchone()
                before = dict(before_row) if before_row is not None else {
                    "ladder_idx": 0,
                    "last_market_id": None,
                    "last_settlement_key": None,
                    "last_pnl": 0.0,
                    "updated_at": None,
                }
                self._conn.execute(
                    "INSERT INTO stair_state (id, ladder_idx, last_market_id, last_settlement_key, last_pnl, updated_at) "
                    "VALUES (1, 0, NULL, NULL, 0, ?) "
                    "ON CONFLICT(id) DO UPDATE SET ladder_idx = 0, last_market_id = NULL, "
                    "last_settlement_key = NULL, last_pnl = 0, updated_at = excluded.updated_at",
                    (ts,),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            now_row = self._conn.execute("SELECT * FROM stair_state WHERE id = 1").fetchone()
            after = dict(now_row) if now_row is not None else {
                "ladder_idx": 0,
                "last_market_id": None,
                "last_settlement_key": None,
                "last_pnl": 0.0,
                "updated_at": ts,
            }
            return {"before": before, "after": after, "changed": int(before.get("ladder_idx") or 0) != 0 or bool(before.get("last_market_id")) or bool(before.get("last_settlement_key"))}

    def delete_positions_by_market_ids(self, market_ids: list[str]) -> int:
        """Delete selected settlement_positions rows atomically. Caller must backup first."""
        ids = [str(m) for m in (market_ids or []) if str(m)]
        if not ids:
            return 0
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                deleted = 0
                for mid in ids:
                    cur = self._conn.execute("DELETE FROM settlement_positions WHERE market_id = ?", (mid,))
                    deleted += max(0, int(cur.rowcount or 0))
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return deleted

    def delete_positions_and_reset_stair(self, market_ids: list[str], now: float | None = None) -> dict[str, Any]:
        """Atomically delete stale display rows and reset STAIR state after a verified backup."""
        ids = [str(m) for m in (market_ids or []) if str(m)]
        ts = float(time.time() if now is None else now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                deleted = 0
                for mid in ids:
                    cur = self._conn.execute("DELETE FROM settlement_positions WHERE market_id = ?", (mid,))
                    deleted += max(0, int(cur.rowcount or 0))

                before_row = self._conn.execute("SELECT * FROM stair_state WHERE id = 1").fetchone()
                before = dict(before_row) if before_row is not None else {
                    "ladder_idx": 0, "last_market_id": None, "last_settlement_key": None, "last_pnl": 0.0,
                }
                self._conn.execute(
                    "INSERT INTO stair_state (id, ladder_idx, last_market_id, last_settlement_key, last_pnl, updated_at) "
                    "VALUES (1, 0, NULL, NULL, 0, ?) "
                    "ON CONFLICT(id) DO UPDATE SET ladder_idx = 0, last_market_id = NULL, "
                    "last_settlement_key = NULL, last_pnl = 0, updated_at = excluded.updated_at",
                    (ts,),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            after_row = self._conn.execute("SELECT * FROM stair_state WHERE id = 1").fetchone()
            after = dict(after_row) if after_row is not None else {"ladder_idx": 0}
            stair_reset = {
                "before": before,
                "after": after,
                "changed": int(before.get("ladder_idx") or 0) != 0 or bool(before.get("last_market_id")) or bool(before.get("last_settlement_key")),
            }
            return {"deleted": deleted, "stair_reset": stair_reset}

    @staticmethod
    def _next_stair_index(
        idx: int,
        net_pnl: float,
        cfg: Any,
        *,
        breaker_active: bool,
        daily_pnl_before: float,
        daily_includes_pnl: bool = False,
    ) -> tuple[int, str]:
        ladder = list(getattr(cfg, "stair_ladder", None) or [1.0])
        n = max(1, len(ladder))
        idx = max(0, min(int(idx), n - 1))
        policy = str(getattr(cfg, "stair_win_policy", "RESET_ON_WIN") or "RESET_ON_WIN").upper()
        max_loss = abs(float(getattr(cfg, "max_daily_loss_usdt", 20.0) or 20.0))
        daily_after = float(daily_pnl_before) if daily_includes_pnl else float(daily_pnl_before) + float(net_pnl)
        triggers_breaker = daily_after <= -max_loss + EPS
        if net_pnl < -EPS:
            if breaker_active or triggers_breaker:
                return idx, "BREAKER_HOLD"
            return min(idx + 1, n - 1), "STEP_UP_ON_LOSS"
        if net_pnl > EPS:
            if policy == "STEP_DOWN_ON_WIN":
                return max(0, idx - 1), "STEP_DOWN_ON_WIN"
            return 0, "RESET_ON_WIN"
        return idx, "FLAT_HOLD"

    # ------------------------------------------------------------------ 幂等平仓 / 结算入账
    def _apply_close_tx(
        self,
        *,
        key: str,
        source: str,
        phase: str,
        market_id: str,
        outcome: str,
        entry_price: float,
        qty: float,
        payout: float,
        net_pnl: float,
        now: float,
        cfg: Any,
        daily_pnl_before: float,
        breaker_active: bool,
        close_reason: str,
        settlement_outcome: str | None = None,
        count_in_daily: bool | None = None,
        request_id: str | None = None,
        daily_includes_pnl: bool = False,
    ) -> dict[str, Any]:
        now = float(now)
        key = str(key)
        date_key = utc_date_str(now)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM settlement_ledger WHERE settlement_key = ?", (key,)
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT")
                    return {
                        "applied": False,
                        "already_applied": True,
                        "settlement_key": key,
                        "net_pnl": float(existing["net_pnl"]),
                        "payout": float(existing["payout"]),
                        "stair_idx_before": int(existing["stair_idx_before"]),
                        "stair_idx_after": int(existing["stair_idx_after"]),
                        "stair_policy": str(existing["stair_policy"]),
                        "source": str(existing["source"]),
                        "phase": str(existing["phase"]),
                        "ledger_id": int(existing["rowid"]) if "rowid" in existing.keys() else None,
                    }
                idx_before = self.get_stair_index()
                idx_after, stair_policy = self._next_stair_index(
                    idx_before,
                    float(net_pnl),
                    cfg,
                    breaker_active=bool(breaker_active),
                    daily_pnl_before=float(daily_pnl_before),
                    daily_includes_pnl=bool(daily_includes_pnl),
                )
                count_flag = 1 if (source == "SETTLEMENT" if count_in_daily is None else count_in_daily) else 0
                self._conn.execute(
                    "INSERT INTO settlement_ledger (settlement_key, source, market_id, outcome, entry_price, qty, payout, net_pnl, "
                    "phase, close_reason, resolved_at, daily_date, count_in_daily, stair_idx_before, stair_idx_after, stair_policy, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        key,
                        source,
                        market_id,
                        outcome,
                        float(entry_price),
                        float(qty),
                        float(payout),
                        float(net_pnl),
                        phase,
                        close_reason,
                        now,
                        date_key,
                        count_flag,
                        idx_before,
                        idx_after,
                        stair_policy,
                        now,
                    ),
                )
                self._conn.execute(
                    "UPDATE stair_state SET ladder_idx = ?, last_market_id = ?, last_settlement_key = ?, last_pnl = ?, updated_at = ? WHERE id = 1",
                    (idx_after, market_id, key, float(net_pnl), now),
                )
                self._conn.execute(
                    "UPDATE settlement_positions SET phase = ?, remaining_qty = 0, settled_at = ?, settlement_key = ?, "
                    "outcome_result = COALESCE(?, outcome_result), payout = ?, net_pnl = ?, close_reason = ?, "
                    "pending_manual_request_id = COALESCE(?, pending_manual_request_id), updated_at = ? "
                    "WHERE market_id = ?",
                    (
                        phase,
                        now,
                        key,
                        settlement_outcome,
                        float(payout),
                        float(net_pnl),
                        close_reason,
                        request_id,
                        now,
                        market_id,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            return {
                "applied": True,
                "already_applied": False,
                "settlement_key": key,
                "net_pnl": float(net_pnl),
                "payout": float(payout),
                "stair_idx_before": idx_before,
                "stair_idx_after": idx_after,
                "stair_policy": stair_policy,
                "source": source,
                "phase": phase,
            }

    def finalize_settled(
        self,
        market_id: str,
        *,
        winning_outcome: str,
        now: float,
        cfg: Any,
        daily_pnl_before: float,
        breaker_active: bool,
        settlement_key: str | None = None,
        close_reason: str = "SETTLEMENT",
    ) -> dict[str, Any] | None:
        win = str(winning_outcome).upper()
        if win not in ("YES", "NO"):
            raise ValueError(f"无效结算结果：{winning_outcome}")
        close_reason_norm = str(close_reason or "SETTLEMENT").strip().upper() or "SETTLEMENT"
        with self._lock:
            row = self._conn.execute("SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)).fetchone()
            if row is None:
                return None
            if row["phase"] in TERMINAL_PHASES:
                key = str(row["settlement_key"] or f"SETTLE:{market_id}:{row['outcome']}:{int(round(float(row['opened_at']) * 1000))}")
                existing = self._conn.execute("SELECT * FROM settlement_ledger WHERE settlement_key = ?", (key,)).fetchone()
                if existing is not None:
                    return self._apply_close_tx(
                        key=key, source="SETTLEMENT", phase="SETTLED", market_id=market_id,
                        outcome=str(row["outcome"]), entry_price=float(row["entry_price"]), qty=float(row["remaining_qty"] or row["original_qty"]),
                        payout=float(row["payout"]), net_pnl=float(row["net_pnl"]), now=now, cfg=cfg,
                        daily_pnl_before=daily_pnl_before, breaker_active=breaker_active, close_reason=str(row["close_reason"] or close_reason_norm),
                        settlement_outcome=str(row["outcome_result"] or win),
                    )
            outcome = str(row["outcome"])
            qty = float(row["remaining_qty"])
            entry = float(row["entry_price"])
            payout = round(qty * (1.0 if outcome == win else 0.0), 8)
            net_pnl = round(payout - entry * qty, 8)
            key = settlement_key or f"SETTLE:{market_id}:{outcome}:{int(round(float(row['opened_at']) * 1000))}"
            return self._apply_close_tx(
                key=key,
                source="SETTLEMENT",
                phase="SETTLED",
                market_id=market_id,
                outcome=outcome,
                entry_price=entry,
                qty=qty,
                payout=payout,
                net_pnl=net_pnl,
                now=now,
                cfg=cfg,
                daily_pnl_before=daily_pnl_before,
                breaker_active=breaker_active,
                close_reason=close_reason_norm,
                settlement_outcome=win,
            )

    def finalize_closed(
        self,
        market_id: str,
        *,
        key: str,
        net_pnl: float,
        now: float,
        cfg: Any,
        daily_pnl_before: float,
        breaker_active: bool,
        manual: bool = False,
        close_reason: str = "AUTO_EXIT",
        request_id: str | None = None,
        outcome: str | None = None,
        entry_price: float | None = None,
        qty: float | None = None,
    ) -> dict[str, Any]:
        """AUTO_TP_SL 平仓或手工平仓的幂等楼梯缆/账本入账（PnL 已由 StateStore 记账，不重复计入日盈亏）。"""
        with self._lock:
            row = self._conn.execute("SELECT * FROM settlement_positions WHERE market_id = ?", (market_id,)).fetchone()
        outcome_u = str(outcome or (row["outcome"] if row is not None else "YES")).upper()
        source = "MANUAL" if manual else "AUTO"
        phase = "MANUAL_CLOSED" if manual else "SETTLED"
        entry = float(entry_price if entry_price is not None else (row["entry_price"] if row is not None else 0.0))
        qty_v = float(qty if qty is not None else (row["remaining_qty"] if row is not None else 0.0))
        # 平仓成交已由 StateStore 触发 realized_pnl，不额外计入日盈亏；仅保留幂等账本与楼梯缆更新
        return self._apply_close_tx(
            key=key,
            source=source,
            phase=phase,
            market_id=market_id,
            outcome=outcome_u,
            entry_price=entry,
            qty=qty_v,
            payout=0.0,
            net_pnl=float(net_pnl),
            now=now,
            cfg=cfg,
            daily_pnl_before=daily_pnl_before,
            breaker_active=breaker_active,
            close_reason="MANUAL_CLOSE" if manual else close_reason,
            count_in_daily=False,
            request_id=request_id,
            # Auto/manual close PnL 已由 StateStore 写入 daily_stats，避免二次叠加误判熔断。
            daily_includes_pnl=True,
        )

    def daily_external_summary(self, trade_date: str) -> tuple[float, int]:
        """返回（仅结算模式外部净盈亏，计入日统计的结算笔数）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(net_pnl), 0) AS pnl, COUNT(*) AS cnt FROM settlement_ledger "
                "WHERE daily_date = ? AND count_in_daily = 1",
                (trade_date,),
            ).fetchone()
            if row is None:
                return 0.0, 0
            return round(float(row["pnl"]), 8), int(row["cnt"] or 0)

    def daily_external_pnl(self, trade_date: str) -> float:
        """仅结算模式产生、尚未进入 StateStore.daily_stats 的已实现净盈亏。"""
        return self.daily_external_summary(trade_date)[0]

    def list_ledger(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM settlement_ledger ORDER BY resolved_at DESC, rowid DESC LIMIT ?", (int(limit),)
            ).fetchall()
            return [dict(r) for r in rows]

    def get_ledger(self, settlement_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM settlement_ledger WHERE settlement_key = ?", (str(settlement_key),)
            ).fetchone()
            return dict(row) if row is not None else None

    # ------------------------------------------------------------------ trading mode / exec mode (sidecar JSON, no aux schema change)
    def _meta_path(self) -> Path:
        base = self.db_path
        if base == ":memory:":
            p = getattr(self, "_memory_meta_path", None)
            if p is None:
                import tempfile
                p = str(Path(tempfile.gettempdir()) / f"predict_aux_meta_{id(self)}.json")
                setattr(self, "_memory_meta_path", p)
            return Path(p)
        return Path(base + ".meta.json")

    def _load_meta(self) -> dict[str, Any]:
        p = self._meta_path()
        if not p.exists():
            return {"meta": {}, "order_exec_modes": {}, "mode_audit": []}
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return {"meta": {}, "order_exec_modes": {}, "mode_audit": []}
            data.setdefault("meta", {})
            data.setdefault("order_exec_modes", {})
            data.setdefault("mode_audit", [])
            return data
        except Exception:
            return {"meta": {}, "order_exec_modes": {}, "mode_audit": []}

    def _save_meta(self, data: dict[str, Any]) -> None:
        p = self._meta_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str), encoding="utf-8")
        tmp.replace(p)

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            data = self._load_meta()
            v = (data.get("meta") or {}).get(str(key))
            return str(v) if v is not None else default

    def set_meta(self, key: str, value: str, now: float | None = None) -> None:
        ts = float(self._clock_now() if now is None else now)
        with self._lock:
            data = self._load_meta()
            meta = data.setdefault("meta", {})
            meta[str(key)] = str(value)
            meta[str(key) + "__updated_at"] = ts
            self._save_meta(data)

    def _clock_now(self) -> float:
        return time.time()

    def record_order_exec_mode(self, local_order_id: str, exec_mode: str, *, market_id: str = "", purpose: str = "", now: float | None = None) -> None:
        ts = float(self._clock_now() if now is None else now)
        with self._lock:
            data = self._load_meta()
            modes = data.setdefault("order_exec_modes", {})
            modes[str(local_order_id)] = {
                "exec_mode": str(exec_mode),
                "market_id": str(market_id or ""),
                "purpose": str(purpose or ""),
                "created_at": ts,
            }
            if len(modes) > 5000:
                items = sorted(modes.items(), key=lambda kv: float((kv[1] or {}).get("created_at") or 0))
                for k, _ in items[: len(modes) - 4000]:
                    modes.pop(k, None)
            self._save_meta(data)

    def get_order_exec_mode(self, local_order_id: str) -> str | None:
        with self._lock:
            data = self._load_meta()
            rec = (data.get("order_exec_modes") or {}).get(str(local_order_id))
            if isinstance(rec, dict):
                return str(rec.get("exec_mode")) if rec.get("exec_mode") else None
            if isinstance(rec, str):
                return rec
            return None

    def list_order_exec_modes(self, local_order_ids: list[str]) -> dict[str, str]:
        ids = [str(x) for x in (local_order_ids or []) if str(x)]
        if not ids:
            return {}
        with self._lock:
            data = self._load_meta()
            modes = data.get("order_exec_modes") or {}
            out: dict[str, str] = {}
            for oid in ids:
                rec = modes.get(oid)
                if isinstance(rec, dict) and rec.get("exec_mode"):
                    out[oid] = str(rec["exec_mode"])
                elif isinstance(rec, str):
                    out[oid] = rec
            return out

    def record_mode_audit(self, *, ts: float, from_mode: str, to_mode: str, reason: str = "", running_before: bool = False, stopped_auto: bool = False, client_request_id: str = "") -> None:
        with self._lock:
            data = self._load_meta()
            audits = data.setdefault("mode_audit", [])
            audits.append({
                "ts": float(ts),
                "from_mode": str(from_mode),
                "to_mode": str(to_mode),
                "reason": str(reason or ""),
                "running_before": bool(running_before),
                "stopped_auto": bool(stopped_auto),
                "client_request_id": str(client_request_id or ""),
            })
            if len(audits) > 500:
                del audits[:-200]
            self._save_meta(data)

    def list_mode_audits(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            data = self._load_meta()
            audits = list(data.get("mode_audit") or [])
            audits.reverse()
            return audits[: max(0, int(limit))]

    # ------------------------------------------------------------------ 手工请求幂等
    def get_manual_request(self, client_request_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM manual_requests WHERE client_request_id = ?", (client_request_id,)
            ).fetchone()
            if row is None:
                return None
            data = dict(row)
            try:
                data["response"] = json.loads(data.get("response_json") or "{}")
            except (TypeError, ValueError):
                data["response"] = {}
            return data

    def save_manual_request(
        self,
        client_request_id: str,
        *,
        kind: str,
        market_id: str,
        request_hash: str,
        status_code: int,
        response: dict[str, Any],
        now: float,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO manual_requests (client_request_id, kind, market_id, request_hash, status_code, response_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    client_request_id,
                    kind,
                    market_id,
                    request_hash,
                    int(status_code),
                    json.dumps(response, ensure_ascii=False, separators=(",", ":"), default=str),
                    float(now),
                ),
            )

    def schema_tables(self) -> dict[str, list[str]]:
        with self._lock:
            names = [
                r["name"]
                for r in self._conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                )
            ]
            result: dict[str, list[str]] = {}
            for name in names:
                cols = [r["name"] for r in self._conn.execute(f"PRAGMA table_info({name})")]
                result[name] = cols
            return result
