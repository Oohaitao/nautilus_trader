"""Read-only ClickHouse -> Nautilus v2 ParquetDataCatalog sync."""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import clickhouse_connect
import pandas as pd

from sim_service.config import SimSettings, build_btcusdt_perp_instrument

SYMBOL_MAP: dict[str, tuple[str, str]] = {
    "BTCUSDT-PERP.BINANCE": ("binance", "BTC"),
}


def resolve_clickhouse_symbol(nautilus_symbol: str) -> tuple[str, str]:
    key = nautilus_symbol.strip().upper()
    if key not in SYMBOL_MAP:
        raise ValueError(f"Unsupported symbol for ClickHouse sync: {nautilus_symbol}")
    return SYMBOL_MAP[key]


def _q_price(val: float) -> str:
    d = (Decimal(str(val)) / Decimal("0.10")).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * Decimal("0.10")
    return f"{max(Decimal('0.10'), d):.2f}"


def _q_size(val: float) -> str:
    d = Decimal(str(max(0.001, float(val)))).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
    return f"{max(Decimal('0.001'), d):.3f}"


def _dt_to_ns(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp() * 1_000_000_000)


def _parse_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def check_clickhouse_health(settings: SimSettings) -> dict[str, Any]:
    try:
        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
            secure=settings.clickhouse_secure,
            connect_timeout=4,
            send_receive_timeout=6,
        )
        ver = client.query("SELECT version()").result_rows[0][0]
        return {"ok": True, "version": str(ver), "database": settings.clickhouse_database}
    except Exception as exc:
        return {"ok": False, "error": type(exc).__name__}


def write_catalog_slice(
    *,
    catalog_dir: Path,
    symbol: str,
    kline_rows: list[tuple[Any, ...]],
    ob_rows: list[tuple[Any, ...]] | None = None,
    feature_rows: list[dict[str, Any]] | None = None,
    leverage: Decimal = Decimal("5.0"),
) -> dict[str, int]:
    """Write normalized 1m Bars, QuoteTicks, Instrument, and aligned features into ParquetDataCatalog."""
    from nautilus_trader.model import Bar, BarType, Price, Quantity, QuoteTick
    from nautilus_trader.persistence import ParquetDataCatalog

    catalog_dir.mkdir(parents=True, exist_ok=True)
    instrument = build_btcusdt_perp_instrument(leverage=leverage)
    bar_type = BarType.from_str(f"{symbol}-1-MINUTE-LAST-EXTERNAL")

    bars: list[Bar] = []
    seen_ts: set[int] = set()
    for row in sorted(kline_rows, key=lambda r: r[0]):
        ts_dt, o, h, l, c, v = row[0], float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])
        ts_ns = _dt_to_ns(ts_dt)
        if ts_ns in seen_ts:
            continue
        seen_ts.add(ts_ns)
        hi = max(o, h, l, c)
        lo = min(o, h, l, c)
        bars.append(
            Bar(
                bar_type,
                Price.from_str(_q_price(o)),
                Price.from_str(_q_price(hi)),
                Price.from_str(_q_price(lo)),
                Price.from_str(_q_price(c)),
                Quantity.from_str(_q_size(v)),
                ts_ns,
                ts_ns,
            )
        )

    quotes: list[QuoteTick] = []
    seen_qts: set[int] = set()
    for row in sorted(ob_rows or [], key=lambda r: r[0]):
        ts_dt, bid, ask, bid_sz, ask_sz = row[0], float(row[1]), float(row[2]), float(row[3]), float(row[4])
        if bid <= 0 or ask <= 0:
            continue
        ts_ns = _dt_to_ns(ts_dt)
        if ts_ns in seen_qts:
            continue
        seen_qts.add(ts_ns)
        if ask < bid:
            ask = bid
        quotes.append(
            QuoteTick(
                instrument.id,
                Price.from_str(_q_price(bid)),
                Price.from_str(_q_price(ask)),
                Quantity.from_str(_q_size(bid_sz)),
                Quantity.from_str(_q_size(ask_sz)),
                ts_ns,
                ts_ns,
            )
        )

    catalog = ParquetDataCatalog(str(catalog_dir))
    catalog.write_instruments([instrument])
    if bars:
        catalog.write_bars(bars)
    if quotes:
        catalog.write_quotes(quotes)

    feat_count = 0
    if feature_rows:
        feat_dir = catalog_dir / "features"
        feat_dir.mkdir(parents=True, exist_ok=True)
        feat_path = feat_dir / "btcusdt_1m_features.parquet"
        new_df = pd.DataFrame(feature_rows)
        if feat_path.exists():
            old_df = pd.read_parquet(feat_path)
            combined = pd.concat([old_df, new_df], ignore_index=True)
            combined = combined.drop_duplicates(subset=["ts_utc"], keep="last").sort_values("ts_utc")
        else:
            combined = new_df.drop_duplicates(subset=["ts_utc"], keep="last").sort_values("ts_utc")
        combined.to_parquet(feat_path, index=False)
        feat_count = len(new_df)

    return {
        "bars_written": len(bars),
        "quote_ticks_written": len(quotes),
        "feature_rows_written": feat_count,
    }


def sync_from_clickhouse(
    settings: SimSettings,
    *,
    symbol: str = "BTCUSDT-PERP.BINANCE",
    start_utc: str | None = None,
    end_utc: str | None = None,
    days: int = 16,
) -> dict[str, Any]:
    """Read-only sync of closed 1m klines, orderbook averages, flow, and asset metrics."""
    t0 = time.monotonic()
    ch_source, ch_symbol = resolve_clickhouse_symbol(symbol)

    now_utc = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    end_dt = _parse_utc(end_utc) if end_utc else now_utc
    if start_utc:
        start_dt = _parse_utc(start_utc)
    else:
        start_dt = end_dt - timedelta(days=max(1, days))

    if start_dt >= end_dt:
        raise ValueError("start_utc must be strictly earlier than end_utc")

    client = clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_database,
        secure=settings.clickhouse_secure,
        connect_timeout=8,
        send_receive_timeout=60,
    )

    params = {
        "source": ch_source,
        "symbol": ch_symbol,
        "start_ts": start_dt.replace(tzinfo=None),
        "end_ts": end_dt.replace(tzinfo=None),
    }

    kline_rows = client.query(
        """
        SELECT
            ts,
            argMax(open, version) AS o,
            argMax(high, version) AS h,
            argMax(low, version) AS l,
            argMax(close, version) AS c,
            argMax(volume, version) AS v
        FROM market_klines_1m
        WHERE source = {source:String}
          AND symbol = {symbol:String}
          AND is_closed = 1
          AND ts >= {start_ts:DateTime64(3)}
          AND ts <= {end_ts:DateTime64(3)}
        GROUP BY ts
        ORDER BY ts ASC
        """,
        parameters=params,
    ).result_rows

    ob_rows = client.query(
        """
        SELECT
            ts,
            argMax(best_bid_avg, version) AS bid,
            argMax(best_ask_avg, version) AS ask,
            argMax(bid_depth_avg, version) AS bid_sz,
            argMax(ask_depth_avg, version) AS ask_sz,
            argMax(spread_avg, version) AS spread_avg,
            argMax(imbalance_avg, version) AS imbalance_avg
        FROM market_orderbook_1m
        WHERE source = {source:String}
          AND symbol = {symbol:String}
          AND ts >= {start_ts:DateTime64(3)}
          AND ts <= {end_ts:DateTime64(3)}
        GROUP BY ts
        ORDER BY ts ASC
        """,
        parameters=params,
    ).result_rows

    flow_rows = client.query(
        """
        SELECT
            ts,
            argMax(taker_buy_volume, version) AS buy_vol,
            argMax(taker_sell_volume, version) AS sell_vol,
            argMax(cvd_delta, version) AS cvd_delta
        FROM market_flow_1m
        WHERE source = {source:String}
          AND symbol = {symbol:String}
          AND ts >= {start_ts:DateTime64(3)}
          AND ts <= {end_ts:DateTime64(3)}
        GROUP BY ts
        ORDER BY ts ASC
        """,
        parameters=params,
    ).result_rows

    metric_rows = client.query(
        """
        SELECT
            toStartOfMinute(ts) AS m_ts,
            argMax(open_interest, version) AS oi,
            argMax(funding_rate, version) AS funding_rate,
            argMax(mark_price, version) AS mark_price
        FROM market_asset_metrics
        WHERE source = {source:String}
          AND symbol = {symbol:String}
          AND ts >= {start_ts:DateTime64(3)}
          AND ts <= {end_ts:DateTime64(3)}
        GROUP BY m_ts
        ORDER BY m_ts ASC
        """,
        parameters=params,
    ).result_rows

    flow_by_ts = {r[0].replace(tzinfo=timezone.utc).isoformat(): r for r in flow_rows}
    metric_by_ts = {r[0].replace(tzinfo=timezone.utc).isoformat(): r for r in metric_rows}
    ob_by_ts = {r[0].replace(tzinfo=timezone.utc).isoformat(): r for r in ob_rows}

    features: list[dict[str, Any]] = []
    for r in kline_rows:
        ts_iso = r[0].replace(tzinfo=timezone.utc).isoformat()
        fl = flow_by_ts.get(ts_iso)
        mt = metric_by_ts.get(ts_iso)
        ob = ob_by_ts.get(ts_iso)
        buy_v = float(fl[1]) if fl and fl[1] is not None else None
        sell_v = float(fl[2]) if fl and fl[2] is not None else None
        taker_ratio = (buy_v / (buy_v + sell_v)) if (buy_v is not None and sell_v is not None and (buy_v + sell_v) > 0) else None
        features.append(
            {
                "ts_utc": ts_iso,
                "taker_buy_ratio": taker_ratio,
                "cvd_delta": float(fl[3]) if fl and fl[3] is not None else None,
                "open_interest": float(mt[1]) if mt and mt[1] is not None else None,
                "funding_rate": float(mt[2]) if mt and mt[2] is not None else None,
                "mark_price": float(mt[3]) if mt and mt[3] is not None else None,
                "spread_avg": float(ob[5]) if ob and ob[5] is not None else None,
                "imbalance_avg": float(ob[6]) if ob and ob[6] is not None else None,
            }
        )

    counts = write_catalog_slice(
        catalog_dir=settings.catalog_dir,
        symbol=symbol.strip().upper(),
        kline_rows=kline_rows,
        ob_rows=ob_rows,
        feature_rows=features,
        leverage=settings.default_leverage,
    )

    watermark = {
        "symbol": symbol.strip().upper(),
        "source": ch_source,
        "ch_symbol": ch_symbol,
        "start_utc": start_dt.isoformat(),
        "end_utc": end_dt.isoformat(),
        "last_bar_utc": kline_rows[-1][0].replace(tzinfo=timezone.utc).isoformat() if kline_rows else None,
        "synced_at_utc": datetime.now(timezone.utc).isoformat(),
        **counts,
    }
    (settings.catalog_dir / "sync_state.json").write_text(json.dumps(watermark, indent=2), encoding="utf-8")

    return {
        "ok": True,
        "elapsed_sec": round(time.monotonic() - t0, 3),
        **watermark,
    }
