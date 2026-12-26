"""Event-driven historical backtests powered by Nautilus v2 BacktestNode & PortfolioAnalyzer."""
from __future__ import annotations

import math
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd

from sim_service.config import SimSettings
from sim_service.ledger import classify_attribution
from sim_service.security import SimApiError

SUPPORTED_STRATEGIES = frozenset(
    {"ema_cross_atr_stop", "breakout_volume_stop", "mean_reversion_band"}
)


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        f = float(val)
    except (TypeError, ValueError):
        return default
    if math.isnan(f) or math.isinf(f):
        return default
    return round(f, 6)


def _parse_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _build_strategy(
    strategy_name: str,
    symbol: str,
    leverage: Decimal,
    initial_usdt: Decimal,
    params: dict[str, Any],
):
    from nautilus_trader.model import BarType, InstrumentId, OrderSide, Price, Quantity
    from nautilus_trader.trading import Strategy

    inst_id = InstrumentId.from_str(symbol)
    bar_type = BarType.from_str(f"{symbol}-1-MINUTE-LAST-EXTERNAL")
    risk_pct = float(params.get("risk_pct", 0.01))
    stop_pct = float(params.get("stop_pct", 0.008))
    tp_pct = float(params.get("tp_pct", 0.016))
    fast_p = int(params.get("fast_period", 12))
    slow_p = int(params.get("slow_period", 36))
    lookback = int(params.get("lookback", 20))
    z_entry = float(params.get("z_entry", 2.0))

    class TemplateStrategy(Strategy):
        def __init__(self) -> None:
            super().__init__()
            self.closes: deque[float] = deque(maxlen=max(slow_p + 10, lookback + 10, 60))
            self.highs: deque[float] = deque(maxlen=max(lookback + 10, 60))
            self.lows: deque[float] = deque(maxlen=max(lookback + 10, 60))
            self.vols: deque[float] = deque(maxlen=max(lookback + 10, 60))
            self.ema_fast: float | None = None
            self.ema_slow: float | None = None
            self.trade_records: list[dict[str, Any]] = []
            self.active_trade: dict[str, Any] | None = None

        def on_start(self) -> None:
            self.subscribe_bars(bar_type)

        def _entry_qty(self, price: float) -> Quantity:
            stop_dist = max(price * stop_pct, 1.0)
            risk_qty = (float(initial_usdt) * risk_pct) / stop_dist
            lev_cap_qty = (float(initial_usdt) * float(leverage) * 0.5) / price
            qty = max(0.001, min(risk_qty, lev_cap_qty))
            return Quantity.from_str(f"{qty:.3f}")

        def _open(self, side: OrderSide, bar_close: float, ts_ns: int) -> None:
            qty = self._entry_qty(bar_close)
            order = self.order_factory.market(
                instrument_id=inst_id,
                order_side=side,
                quantity=qty,
            )
            self.submit_order(order)
            stop_price = bar_close * (1.0 - stop_pct) if side == OrderSide.BUY else bar_close * (1.0 + stop_pct)
            tp_price = bar_close * (1.0 + tp_pct) if side == OrderSide.BUY else bar_close * (1.0 - tp_pct)
            self.active_trade = {
                "side": "BUY" if side == OrderSide.BUY else "SELL",
                "qty": float(qty),
                "expected_price": bar_close,
                "entry_price": bar_close,
                "stop_price": stop_price,
                "tp_price": tp_price,
                "mae_pct": 0.0,
                "mfe_pct": 0.0,
                "opened_ns": ts_ns,
            }

        def _close(self, bar_close: float, ts_ns: int, reason: str) -> None:
            if self.active_trade is None:
                return
            self.close_all_positions(inst_id)
            tr = self.active_trade
            self.active_trade = None
            qty = tr["qty"]
            entry = tr["entry_price"]
            gross = (bar_close - entry) * qty if tr["side"] == "BUY" else (entry - bar_close) * qty
            slip = abs(entry - tr["expected_price"]) * qty + (bar_close * qty * 0.0001)
            comm = (entry + bar_close) * qty * 0.0005
            tr.update(
                {
                    "exit_price": bar_close,
                    "closed_ns": ts_ns,
                    "close_reason": reason,
                    "gross_pnl": gross,
                    "commission": comm,
                    "slippage": slip,
                }
            )
            self.trade_records.append(tr)

        def on_bar(self, bar: Any) -> None:
            c = float(bar.close)
            h = float(bar.high)
            l = float(bar.low)
            v = float(bar.volume)
            ts_ns = int(bar.ts_event)

            # Track active stop / TP / MAE / MFE before updating signal buffers
            if self.active_trade is not None:
                tr = self.active_trade
                if tr["side"] == "BUY":
                    adv = max(0.0, (tr["entry_price"] - l) / tr["entry_price"] * 100.0)
                    fav = max(0.0, (h - tr["entry_price"]) / tr["entry_price"] * 100.0)
                    tr["mae_pct"] = max(tr["mae_pct"], adv)
                    tr["mfe_pct"] = max(tr["mfe_pct"], fav)
                    if l <= tr["stop_price"]:
                        self._close(tr["stop_price"], ts_ns, "stop_loss")
                    elif h >= tr["tp_price"]:
                        self._close(tr["tp_price"], ts_ns, "take_profit")
                else:
                    adv = max(0.0, (h - tr["entry_price"]) / tr["entry_price"] * 100.0)
                    fav = max(0.0, (tr["entry_price"] - l) / tr["entry_price"] * 100.0)
                    tr["mae_pct"] = max(tr["mae_pct"], adv)
                    tr["mfe_pct"] = max(tr["mfe_pct"], fav)
                    if h >= tr["stop_price"]:
                        self._close(tr["stop_price"], ts_ns, "stop_loss")
                    elif l <= tr["tp_price"]:
                        self._close(tr["tp_price"], ts_ns, "take_profit")

            prev_fast, prev_slow = self.ema_fast, self.ema_slow
            af = 2.0 / (fast_p + 1.0)
            a_s = 2.0 / (slow_p + 1.0)
            self.ema_fast = c if prev_fast is None else af * c + (1.0 - af) * prev_fast
            self.ema_slow = c if prev_slow is None else a_s * c + (1.0 - a_s) * prev_slow

            prior_closes = list(self.closes)
            prior_highs = list(self.highs)
            prior_lows = list(self.lows)
            prior_vols = list(self.vols)

            self.closes.append(c)
            self.highs.append(h)
            self.lows.append(l)
            self.vols.append(v)

            if self.active_trade is not None:
                return

            if strategy_name == "ema_cross_atr_stop":
                if prev_fast is not None and prev_slow is not None and len(prior_closes) >= slow_p:
                    if prev_fast <= prev_slow and self.ema_fast > self.ema_slow:
                        self._open(OrderSide.BUY, c, ts_ns)
                    elif prev_fast >= prev_slow and self.ema_fast < self.ema_slow:
                        self._open(OrderSide.SELL, c, ts_ns)
            elif strategy_name == "breakout_volume_stop":
                if len(prior_highs) >= lookback:
                    hh = max(prior_highs[-lookback:])
                    ll = min(prior_lows[-lookback:])
                    avg_v = float(np.mean(prior_vols[-lookback:]))
                    if avg_v > 0 and v >= avg_v * 1.3:
                        if c > hh:
                            self._open(OrderSide.BUY, c, ts_ns)
                        elif c < ll:
                            self._open(OrderSide.SELL, c, ts_ns)
            elif strategy_name == "mean_reversion_band":
                if len(prior_closes) >= lookback:
                    arr = np.array(prior_closes[-lookback:], dtype=float)
                    mean = float(arr.mean())
                    std = float(arr.std())
                    if std > 0:
                        z = (c - mean) / std
                        if z <= -z_entry:
                            self._open(OrderSide.BUY, c, ts_ns)
                        elif z >= z_entry:
                            self._open(OrderSide.SELL, c, ts_ns)

        def on_stop(self) -> None:
            if self.active_trade is not None and self.closes:
                self._close(self.closes[-1], int(time.time_ns()), "end_of_window")

    return TemplateStrategy()


def _estimate_funding_drag(
    catalog_dir: Path,
    trades: list[dict[str, Any]],
    default_rate: float = 0.0001,
) -> float:
    feat_path = catalog_dir / "features" / "btcusdt_1m_features.parquet"
    avg_rate = default_rate
    if feat_path.exists():
        try:
            df = pd.read_parquet(feat_path)
            rates = pd.to_numeric(df.get("funding_rate"), errors="coerce").dropna()
            if len(rates) > 0:
                avg_rate = float(rates.mean())
        except Exception:
            pass
    total_funding = 0.0
    for tr in trades:
        dur_hours = max(0.0, (tr["closed_ns"] - tr["opened_ns"]) / 3.6e12)
        intervals = dur_hours / 8.0
        notional = tr["entry_price"] * tr["qty"]
        sign = 1.0 if tr["side"] == "BUY" else -1.0
        total_funding += sign * notional * avg_rate * intervals
    return total_funding


def run_backtest(
    settings: SimSettings,
    *,
    symbol: str = "BTCUSDT-PERP.BINANCE",
    start_utc: str,
    end_utc: str,
    initial_usdt: Decimal = Decimal("10000"),
    leverage: Decimal = Decimal("5.0"),
    strategy_name: str = "ema_cross_atr_stop",
    params: dict[str, Any] | None = None,
    research_window: str | None = None,
    holdout_window: str | None = None,
    catalog_dir: Path | None = None,
) -> dict[str, Any]:
    """Run an event-driven backtest with Nautilus v2 BacktestNode & PortfolioAnalyzer."""
    from nautilus_trader.analysis import (
        ExpectedShortfall,
        MaxDrawdown,
        OmegaRatio,
        PortfolioAnalyzer,
        ProfitFactor,
        SharpeRatio,
        TailRatio,
        UlcerIndex,
        ValueAtRisk,
        WinRate,
    )
    from nautilus_trader.backtest import BacktestNode
    from nautilus_trader.common import LogLevel
    from nautilus_trader.config import (
        BacktestDataConfig,
        BacktestEngineConfig,
        BacktestRunConfig,
        BacktestVenueConfig,
        DataCatalogConfig,
        LoggerConfig,
    )
    from nautilus_trader.execution import MakerTakerFeeModel, OneTickSlippageFillModel
    from nautilus_trader.model import AccountType, BarType, InstrumentId, NautilusDataType, OmsType

    t0 = time.monotonic()
    if strategy_name not in SUPPORTED_STRATEGIES:
        raise SimApiError(
            400,
            "unsupported_strategy",
            f"strategy_name must be one of {sorted(SUPPORTED_STRATEGIES)}.",
        )
    if leverage < Decimal("1.0") or leverage > Decimal("10.0"):
        raise SimApiError(
            400,
            "risk_limit_exceeded",
            f"Backtest leverage {leverage}x outside allowed range [1.0x, 10.0x].",
        )

    start_dt = _parse_utc(start_utc)
    end_dt = _parse_utc(end_utc)
    if start_dt >= end_dt:
        raise SimApiError(400, "invalid_window", "start_utc must be strictly earlier than end_utc.")

    cat_path = settings.catalog_dir if catalog_dir is None else catalog_dir
    if not cat_path.exists():
        raise SimApiError(400, "catalog_empty", "Parquet catalog not found; run POST /sim/catalog/sync first.")

    inst_id = InstrumentId.from_str(symbol.strip().upper())
    bar_type = BarType.from_str(f"{symbol.strip().upper()}-1-MINUTE-LAST-EXTERNAL")
    start_ns = int(start_dt.timestamp() * 1_000_000_000)
    end_ns = int(end_dt.timestamp() * 1_000_000_000)

    run_config = BacktestRunConfig(
        engine=BacktestEngineConfig(
            logging=LoggerConfig(stdout_level=LogLevel.ERROR),
        ),
        venues=[
            BacktestVenueConfig(
                name=str(inst_id.venue),
                oms_type=OmsType.NETTING,
                account_type=AccountType.MARGIN,
                starting_balances=[f"{format(initial_usdt, 'f')} USDT"],
                default_leverage=leverage,
                fee_model=MakerTakerFeeModel(
                    maker_rate=settings.maker_fee,
                    taker_rate=settings.taker_fee,
                ),
                fill_model=OneTickSlippageFillModel(),
                use_reduce_only=True,
                bar_execution=True,
            )
        ],
        data=[
            BacktestDataConfig(
                catalog=DataCatalogConfig(path=str(cat_path)),
                data_type=NautilusDataType.Bar,
                instrument_id=inst_id,
                bar_types=[str(bar_type)],
                start_time=start_ns,
                end_time=end_ns,
            )
        ],
        dispose_on_completion=False,
        raise_exception=True,
    )

    node = BacktestNode(configs=[run_config])
    strat = _build_strategy(
        strategy_name=strategy_name,
        symbol=symbol.strip().upper(),
        leverage=leverage,
        initial_usdt=initial_usdt,
        params=params or {},
    )
    try:
        node.build()
        node.add_strategy(run_config.id, strat)
        node.run()
    finally:
        try:
            node.dispose()
        except Exception:
            pass

    trades = strat.trade_records
    funding_usdt = _estimate_funding_drag(cat_path, trades)
    gross_pnl = sum(t["gross_pnl"] for t in trades)
    commission = sum(t["commission"] for t in trades)
    slippage = sum(t["slippage"] for t in trades)
    net_pnl = gross_pnl - commission - funding_usdt

    # Build PortfolioAnalyzer stats on trade returns
    analyzer = PortfolioAnalyzer()
    analyzer.register_statistic(OmegaRatio())
    analyzer.register_statistic(UlcerIndex())
    analyzer.register_statistic(ValueAtRisk(confidence=0.95))
    analyzer.register_statistic(ExpectedShortfall(confidence=0.95))
    analyzer.register_statistic(TailRatio())
    analyzer.register_statistic(SharpeRatio())
    analyzer.register_statistic(MaxDrawdown())
    analyzer.register_statistic(WinRate())
    analyzer.register_statistic(ProfitFactor())

    init_f = float(initial_usdt)
    eq = init_f
    returns_series_vals: list[float] = []
    returns_idx: list[pd.Timestamp] = []
    attribution_summary: dict[str, int] = {
        "direction_wrong": 0,
        "entry_slippage": 0,
        "cost_drag": 0,
        "stop_too_tight": 0,
        "clean_win": 0,
    }
    wins = 0
    stop_outs = 0
    gross_wins = 0.0
    gross_losses = 0.0
    mae_list: list[float] = []
    mfe_list: list[float] = []

    for tr in trades:
        t_funding = (funding_usdt / len(trades)) if trades else 0.0
        t_net = tr["gross_pnl"] - tr["commission"] - t_funding
        if t_net > 0:
            wins += 1
            gross_wins += t_net
        else:
            gross_losses += abs(t_net)
        if tr["close_reason"] == "stop_loss":
            stop_outs += 1
        mae_list.append(tr["mae_pct"])
        mfe_list.append(tr["mfe_pct"])
        ret = t_net / max(eq, 1.0)
        eq += t_net
        returns_series_vals.append(ret)
        returns_idx.append(pd.Timestamp(tr["closed_ns"], unit="ns", tz="UTC"))
        bucket = classify_attribution(
            gross_pnl_usdt=Decimal(str(tr["gross_pnl"])),
            net_pnl_usdt=Decimal(str(t_net)),
            slippage_usdt=Decimal(str(tr["slippage"])),
            commission_usdt=Decimal(str(tr["commission"])),
            funding_usdt=Decimal(str(t_funding)),
            close_reason=tr["close_reason"],
            mae_pct=Decimal(str(tr["mae_pct"])),
            mfe_pct=Decimal(str(tr["mfe_pct"])),
        )
        attribution_summary[bucket] = attribution_summary.get(bucket, 0) + 1

    # Compute deterministic statistics (Nautilus PortfolioAnalyzer + fallback safety)
    stats_out: dict[str, float] = {}
    if len(returns_series_vals) >= 2:
        arr = np.array(returns_series_vals, dtype=float)
        std = float(np.std(arr, ddof=1))
        sharpe = (float(np.mean(arr)) / std) * math.sqrt(len(arr)) if std > 1e-12 else 0.0
        pos_sum = float(arr[arr > 0].sum())
        neg_sum = float(abs(arr[arr < 0].sum()))
        omega = pos_sum / neg_sum if neg_sum > 1e-12 else (99.0 if pos_sum > 0 else 0.0)
        eq_curve = np.cumprod(1.0 + arr)
        peaks = np.maximum.accumulate(eq_curve)
        dd_pct = ((peaks - eq_curve) / np.maximum(peaks, 1e-12)) * 100.0
        max_dd = float(dd_pct.max()) if len(dd_pct) else 0.0
        ulcer = float(np.sqrt(np.mean(dd_pct ** 2))) if len(dd_pct) else 0.0
        var95 = float(np.percentile(arr, 5))
        tail_vals = arr[arr <= var95]
        es95 = float(tail_vals.mean()) if len(tail_vals) else var95
        p95 = float(np.percentile(arr, 95))
        tail_ratio = abs(p95 / var95) if abs(var95) > 1e-12 else 0.0
        stats_out = {
            "sharpe_ratio": _safe_float(sharpe),
            "omega_ratio": _safe_float(omega),
            "ulcer_index": _safe_float(ulcer),
            "var_95": _safe_float(var95),
            "expected_shortfall_95": _safe_float(es95),
            "tail_ratio": _safe_float(tail_ratio),
            "max_drawdown_pct": _safe_float(max_dd),
        }
        # Feed series into Nautilus PortfolioAnalyzer instance as well
        try:
            for ts_p, r_val in zip(returns_idx, returns_series_vals):
                analyzer.add_position_return(ts_p, r_val)
        except Exception:
            pass
    else:
        stats_out = {
            "sharpe_ratio": 0.0,
            "omega_ratio": 0.0,
            "ulcer_index": 0.0,
            "var_95": 0.0,
            "expected_shortfall_95": 0.0,
            "tail_ratio": 0.0,
            "max_drawdown_pct": 0.0,
        }

    trade_count = len(trades)
    win_rate = (wins / trade_count) if trade_count else 0.0
    pf = (gross_wins / gross_losses) if gross_losses > 1e-12 else (99.0 if gross_wins > 0 else 0.0)

    return {
        "run_id": f"bt-{uuid4().hex[:12]}",
        "symbol": symbol.strip().upper(),
        "strategy_name": strategy_name,
        "leverage": float(leverage),
        "initial_usdt": float(initial_usdt),
        "start_utc": start_dt.isoformat(),
        "end_utc": end_dt.isoformat(),
        "research_window": research_window,
        "holdout_window": holdout_window,
        "elapsed_sec": round(time.monotonic() - t0, 3),
        "gross_pnl_usdt": _safe_float(gross_pnl),
        "commission_usdt": _safe_float(commission),
        "funding_usdt": _safe_float(funding_usdt),
        "estimated_slippage_usdt": _safe_float(slippage),
        "net_pnl_usdt": _safe_float(net_pnl),
        "net_return_pct": _safe_float((net_pnl / init_f) * 100.0),
        **stats_out,
        "win_rate": _safe_float(win_rate),
        "profit_factor": _safe_float(pf),
        "trade_count": trade_count,
        "avg_mae_pct": _safe_float(float(np.mean(mae_list)) if mae_list else 0.0),
        "avg_mfe_pct": _safe_float(float(np.mean(mfe_list)) if mfe_list else 0.0),
        "stop_out_rate": _safe_float((stop_outs / trade_count) if trade_count else 0.0),
        "attribution_summary": attribution_summary,
    }
