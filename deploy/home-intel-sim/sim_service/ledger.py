"""Exact-Decimal SQLite ledger for simulation orders, fills, and trade reviews."""
from __future__ import annotations

import sqlite3
import sys
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from sim_service.config import load_settings


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def fmt_dec(value: Decimal | str | float | int | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return format(value, "f")
    return format(Decimal(str(value)), "f")


def classify_attribution(
    *,
    gross_pnl_usdt: Decimal,
    net_pnl_usdt: Decimal,
    slippage_usdt: Decimal,
    commission_usdt: Decimal,
    funding_usdt: Decimal,
    close_reason: str,
    mae_pct: Decimal,
    mfe_pct: Decimal,
) -> str:
    """Deterministic single-bucket attribution for post-trade review."""
    total_costs = abs(commission_usdt) + max(Decimal("0"), funding_usdt)
    if net_pnl_usdt > 0:
        return "clean_win"
    if gross_pnl_usdt > 0 and net_pnl_usdt <= 0:
        if abs(slippage_usdt) > total_costs:
            return "entry_slippage"
        return "cost_drag"
    if abs(slippage_usdt) > Decimal("0") and abs(slippage_usdt) >= abs(net_pnl_usdt) * Decimal("0.5"):
        return "entry_slippage"
    if close_reason == "stop_loss" and mfe_pct >= Decimal("0.5"):
        return "stop_too_tight"
    if total_costs > Decimal("0") and abs(net_pnl_usdt) <= total_costs * Decimal("1.25"):
        return "cost_drag"
    return "direction_wrong"


class SimLedger:
    """Thread-safe SQLite WAL ledger storing all monetary fields as Decimal strings."""

    def __init__(self, db_path: Path, initial_usdt: Decimal = Decimal("10000")) -> None:
        self.db_path = db_path
        self.initial_usdt = initial_usdt
        self._lock = threading.RLock()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS account_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    balance_usdt TEXT NOT NULL,
                    realized_pnl_usdt TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS orders (
                    client_order_id TEXT PRIMARY KEY,
                    venue_order_id TEXT,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    order_type TEXT NOT NULL,
                    quantity TEXT NOT NULL,
                    limit_price TEXT,
                    stop_price TEXT,
                    take_profit_price TEXT,
                    leverage TEXT NOT NULL,
                    reduce_only INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    expected_price TEXT,
                    avg_fill_price TEXT,
                    commission_usdt TEXT,
                    slippage_bps TEXT,
                    thesis_ref TEXT,
                    thesis_fact_id TEXT,
                    caller_id TEXT,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS trades (
                    trade_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity TEXT NOT NULL,
                    leverage TEXT NOT NULL,
                    expected_price TEXT NOT NULL,
                    avg_fill_price TEXT NOT NULL,
                    exit_price TEXT NOT NULL,
                    stop_price TEXT,
                    take_profit_price TEXT,
                    slippage_bps TEXT NOT NULL,
                    commission_usdt TEXT NOT NULL,
                    funding_usdt TEXT NOT NULL,
                    gross_pnl_usdt TEXT NOT NULL,
                    net_pnl_usdt TEXT NOT NULL,
                    mae_pct TEXT NOT NULL,
                    mfe_pct TEXT NOT NULL,
                    close_reason TEXT NOT NULL,
                    attribution_bucket TEXT NOT NULL,
                    thesis_ref TEXT,
                    thesis_fact_id TEXT,
                    gbrain_sync_status TEXT NOT NULL,
                    gbrain_fact_id TEXT,
                    opened_at_utc TEXT NOT NULL,
                    closed_at_utc TEXT NOT NULL
                );
                """
            )
            cur = conn.execute("SELECT id FROM account_state WHERE id = 1").fetchone()
            if cur is None:
                conn.execute(
                    "INSERT INTO account_state (id, balance_usdt, realized_pnl_usdt, updated_at_utc) VALUES (1, ?, ?, ?)",
                    (fmt_dec(self.initial_usdt), "0", utc_now_iso()),
                )

    def get_account_state(self) -> tuple[Decimal, Decimal]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT balance_usdt, realized_pnl_usdt FROM account_state WHERE id = 1").fetchone()
            if row is None:
                return self.initial_usdt, Decimal("0")
            return Decimal(row["balance_usdt"]), Decimal(row["realized_pnl_usdt"])

    def set_account_state(self, balance_usdt: Decimal, realized_pnl_usdt: Decimal) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE account_state SET balance_usdt = ?, realized_pnl_usdt = ?, updated_at_utc = ? WHERE id = 1",
                (fmt_dec(balance_usdt), fmt_dec(realized_pnl_usdt), utc_now_iso()),
            )

    def get_order(self, client_order_id: str) -> dict[str, Any] | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM orders WHERE client_order_id = ?", (client_order_id,)).fetchone()
            return dict(row) if row else None

    def upsert_order(self, record: dict[str, Any]) -> None:
        now = utc_now_iso()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO orders (
                    client_order_id, venue_order_id, symbol, side, order_type, quantity,
                    limit_price, stop_price, take_profit_price, leverage, reduce_only,
                    status, expected_price, avg_fill_price, commission_usdt, slippage_bps,
                    thesis_ref, thesis_fact_id, caller_id, created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(client_order_id) DO UPDATE SET
                    venue_order_id = COALESCE(excluded.venue_order_id, orders.venue_order_id),
                    quantity = CASE WHEN orders.status = 'OPEN' AND excluded.status = 'OPEN' THEN excluded.quantity ELSE orders.quantity END,
                    stop_price = CASE WHEN orders.status = 'OPEN' AND excluded.status = 'OPEN' THEN COALESCE(excluded.stop_price, orders.stop_price) ELSE orders.stop_price END,
                    take_profit_price = CASE WHEN orders.status = 'OPEN' AND excluded.status = 'OPEN' THEN COALESCE(excluded.take_profit_price, orders.take_profit_price) ELSE orders.take_profit_price END,
                    status = excluded.status,
                    expected_price = COALESCE(excluded.expected_price, orders.expected_price),
                    avg_fill_price = COALESCE(excluded.avg_fill_price, orders.avg_fill_price),
                    commission_usdt = COALESCE(excluded.commission_usdt, orders.commission_usdt),
                    slippage_bps = COALESCE(excluded.slippage_bps, orders.slippage_bps),
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    record["client_order_id"],
                    record.get("venue_order_id"),
                    record["symbol"],
                    record["side"],
                    record["order_type"],
                    fmt_dec(record["quantity"]),
                    fmt_dec(record.get("limit_price")),
                    fmt_dec(record.get("stop_price")),
                    fmt_dec(record.get("take_profit_price")),
                    fmt_dec(record["leverage"]),
                    1 if record.get("reduce_only") else 0,
                    record["status"],
                    fmt_dec(record.get("expected_price")),
                    fmt_dec(record.get("avg_fill_price")),
                    fmt_dec(record.get("commission_usdt")),
                    fmt_dec(record.get("slippage_bps")),
                    record.get("thesis_ref"),
                    str(record["thesis_fact_id"]) if record.get("thesis_fact_id") is not None else None,
                    record.get("caller_id"),
                    record.get("created_at_utc") or now,
                    now,
                ),
            )

    def insert_trade(self, trade: dict[str, Any]) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO trades (
                    trade_id, symbol, side, quantity, leverage, expected_price,
                    avg_fill_price, exit_price, stop_price, take_profit_price,
                    slippage_bps, commission_usdt, funding_usdt, gross_pnl_usdt,
                    net_pnl_usdt, mae_pct, mfe_pct, close_reason, attribution_bucket,
                    thesis_ref, thesis_fact_id, gbrain_sync_status, gbrain_fact_id,
                    opened_at_utc, closed_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    trade["trade_id"],
                    trade["symbol"],
                    trade["side"],
                    fmt_dec(trade["quantity"]),
                    fmt_dec(trade["leverage"]),
                    fmt_dec(trade["expected_price"]),
                    fmt_dec(trade["avg_fill_price"]),
                    fmt_dec(trade["exit_price"]),
                    fmt_dec(trade.get("stop_price")),
                    fmt_dec(trade.get("take_profit_price")),
                    fmt_dec(trade["slippage_bps"]),
                    fmt_dec(trade["commission_usdt"]),
                    fmt_dec(trade["funding_usdt"]),
                    fmt_dec(trade["gross_pnl_usdt"]),
                    fmt_dec(trade["net_pnl_usdt"]),
                    fmt_dec(trade["mae_pct"]),
                    fmt_dec(trade["mfe_pct"]),
                    trade["close_reason"],
                    trade["attribution_bucket"],
                    trade.get("thesis_ref"),
                    str(trade["thesis_fact_id"]) if trade.get("thesis_fact_id") is not None else None,
                    trade.get("gbrain_sync_status", "pending"),
                    str(trade["gbrain_fact_id"]) if trade.get("gbrain_fact_id") is not None else None,
                    trade["opened_at_utc"],
                    trade["closed_at_utc"],
                ),
            )

    def update_trade_sync(self, trade_id: str, status: str, fact_id: str | None = None) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE trades SET gbrain_sync_status = ?, gbrain_fact_id = COALESCE(?, gbrain_fact_id) WHERE trade_id = ?",
                (status, fact_id, trade_id),
            )

    def list_orders(self, *, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            if status:
                rows = conn.execute(
                    "SELECT * FROM orders WHERE status = ? ORDER BY updated_at_utc DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM orders ORDER BY updated_at_utc DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(r) for r in rows]

    def list_trades(self, *, limit: int = 50, symbol: str | None = None) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            if symbol:
                rows = conn.execute(
                    "SELECT * FROM trades WHERE symbol = ? ORDER BY closed_at_utc DESC LIMIT ?",
                    (symbol.upper(), limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM trades ORDER BY closed_at_utc DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(r) for r in rows]

    def reset_ledger(self, initial_usdt: Decimal | None = None) -> None:
        target = self.initial_usdt if initial_usdt is None else initial_usdt
        with self._lock, self._connect() as conn:
            conn.execute("DELETE FROM orders;")
            conn.execute("DELETE FROM trades;")
            conn.execute("DELETE FROM account_state;")
            conn.execute(
                "INSERT INTO account_state (id, balance_usdt, realized_pnl_usdt, updated_at_utc) VALUES (1, ?, ?, ?)",
                (fmt_dec(target), "0", utc_now_iso()),
            )


def _cli() -> None:
    if len(sys.argv) >= 2 and sys.argv[1] == "reset":
        settings = load_settings()
        ledger = SimLedger(settings.ledger_path, settings.initial_usdt)
        ledger.reset_ledger(settings.initial_usdt)
        print(f"Reset ledger {settings.ledger_path} to {format(settings.initial_usdt, 'f')} USDT")
        return
    raise SystemExit("Usage: python -m sim_service.ledger reset")


if __name__ == "__main__":
    _cli()
