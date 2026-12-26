"""Tests for ClickHouse symbol mapping, ParquetDataCatalog sync, and Nautilus v2 backtest."""
from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from sim_service.backtest_runner import run_backtest
from sim_service.ch_catalog_sync import resolve_clickhouse_symbol, write_catalog_slice
from sim_service.config import SimSettings
from sim_service.security import SimApiError


def _make_settings(tmp_path: Path) -> SimSettings:
    return SimSettings(
        account_id="sim-nautilus-1",
        initial_usdt=Decimal("10000"),
        default_leverage=Decimal("5.0"),
        min_leverage=Decimal("5.0"),
        max_leverage=Decimal("10.0"),
        max_risk_pct=Decimal("0.02"),
        maker_fee=Decimal("0.0002"),
        taker_fee=Decimal("0.0005"),
        symbol="BTCUSDT-PERP.BINANCE",
        data_dir=tmp_path,
        port=30090,
        redis_url="redis://127.0.0.1:6379/0",
        gbrain_internal_url="http://127.0.0.1:30083",
        gbrain_sim_entity="sim-nautilus-account-1",
        gbrain_sim_account_id="sim-nautilus-account-1",
        gbrain_sim_subject_id="sim-nautilus-account-1",
        clickhouse_host="127.0.0.1",
        clickhouse_port=18123,
        clickhouse_user="default",
        clickhouse_password="",
        clickhouse_database="alpha_market",
        clickhouse_secure=False,
    )


def _synthetic_wave(n: int = 240):
    start = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
    klines = []
    obs = []
    feats = []
    for i in range(n):
        ts = start + timedelta(minutes=i)
        # Sinusoidal trend with clear EMA crossovers and pullbacks
        mid = 50000.0 + 700.0 * math.sin(i / 14.0) + 120.0 * math.sin(i / 4.0)
        o = mid - 15.0
        c = mid + 15.0
        h = max(o, c) + 60.0
        l = min(o, c) - 60.0
        v = 10.0 + (i % 7) * 2.5
        klines.append((ts, o, h, l, c, v))
        obs.append((ts, c - 0.5, c + 0.5, 2.0, 2.0, 1.0, 0.0))
        feats.append(
            {
                "ts_utc": ts.isoformat(),
                "taker_buy_ratio": 0.52,
                "cvd_delta": 1.2,
                "open_interest": 115000.0,
                "funding_rate": 0.0001,
                "mark_price": c,
                "spread_avg": 1.0,
                "imbalance_avg": 0.0,
            }
        )
    return start, start + timedelta(minutes=n - 1), klines, obs, feats


def test_symbol_mapping() -> None:
    assert resolve_clickhouse_symbol("BTCUSDT-PERP.BINANCE") == ("binance", "BTC")
    with pytest.raises(ValueError):
        resolve_clickhouse_symbol("UNKNOWN-PERP.BINANCE")


def test_catalog_write_and_nautilus_backtest(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    start_dt, end_dt, klines, obs, feats = _synthetic_wave(240)
    counts = write_catalog_slice(
        catalog_dir=cfg.catalog_dir,
        symbol="BTCUSDT-PERP.BINANCE",
        kline_rows=klines,
        ob_rows=obs,
        feature_rows=feats,
    )
    assert counts["bars_written"] == 240
    assert counts["quote_ticks_written"] == 240
    assert counts["feature_rows_written"] == 240

    # Leverage > 10x rejected
    with pytest.raises(SimApiError) as e_lev:
        run_backtest(
            cfg,
            start_utc=start_dt.isoformat(),
            end_utc=end_dt.isoformat(),
            leverage=Decimal("12.0"),
        )
    assert e_lev.value.error == "risk_limit_exceeded"

    report = run_backtest(
        cfg,
        start_utc=start_dt.isoformat(),
        end_utc=end_dt.isoformat(),
        initial_usdt=Decimal("10000"),
        leverage=Decimal("5.0"),
        strategy_name="ema_cross_atr_stop",
        params={"fast_period": 5, "slow_period": 15, "stop_pct": 0.006, "tp_pct": 0.012},
        research_window="synthetic-train",
    )
    assert report["leverage"] == 5.0
    assert report["trade_count"] >= 1
    for field in (
        "run_id",
        "gross_pnl_usdt",
        "commission_usdt",
        "funding_usdt",
        "estimated_slippage_usdt",
        "net_pnl_usdt",
        "net_return_pct",
        "sharpe_ratio",
        "omega_ratio",
        "ulcer_index",
        "var_95",
        "expected_shortfall_95",
        "tail_ratio",
        "max_drawdown_pct",
        "win_rate",
        "profit_factor",
        "avg_mae_pct",
        "avg_mfe_pct",
        "stop_out_rate",
        "attribution_summary",
    ):
        assert field in report
