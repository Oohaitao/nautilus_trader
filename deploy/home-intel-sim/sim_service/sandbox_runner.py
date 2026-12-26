"""Real-time Binance USD-M public feed + local Nautilus-aligned sandbox execution."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from uuid import uuid4

import httpx
import websockets

from sim_service.config import SimSettings, build_btcusdt_perp_instrument
from sim_service.gbrain_sink import GBrainSimSink
from sim_service.ledger import SimLedger, classify_attribution, fmt_dec, utc_now_iso
from sim_service.security import SimApiError

logger = logging.getLogger("sim_service.sandbox_runner")

BINANCE_REST_BASE = "https://fapi.binance.com"
# Binance USD-M routes depth streams under /public/stream and market streams under /market/stream.
# The combined /stream path silently drops markPrice, aggTrade, and kline channels.
BINANCE_DEPTH_WS_URL = (
    "wss://fstream.binance.com/public/stream?streams=btcusdt@depth20@100ms"
)
BINANCE_MARKET_WS_URL = (
    "wss://fstream.binance.com/market/stream?streams="
    "btcusdt@markPrice@1s/btcusdt@aggTrade/"
    "btcusdt@kline_1m/btcusdt@kline_3m/btcusdt@kline_15m"
)
BINANCE_WS_URL = BINANCE_MARKET_WS_URL

CHANNEL_STALE_THRESHOLDS_SEC: dict[str, float] = {
    "depth": 10.0,
    "mark_price": 10.0,
    "agg_trade": 30.0,
    "kline_1m": 15.0,
    "kline_3m": 15.0,
    "kline_15m": 15.0,
}

CHANNEL_GROUPS: dict[str, str] = {
    "depth": "public_depth",
    "mark_price": "market_stream",
    "agg_trade": "market_stream",
    "kline_1m": "market_stream",
    "kline_3m": "market_stream",
    "kline_15m": "market_stream",
}

FRESH_PRICE_SOURCES = frozenset({"mark_price", "depth_mid_fallback", "agg_trade_fallback"})


@dataclass
class ChannelState:
    """Tracks per-channel clock, latency, ordering, and post-reconnect freshness."""

    name: str
    stream_group: str
    stale_threshold_sec: float
    connected: bool = False
    source: str | None = None
    last_event_ts_ms: int | None = None
    last_recv_ts_ns: int | None = None
    event_count: int = 0
    out_of_order_count: int = 0
    stale_dropped_count: int = 0
    last_lag_ms: int | None = None
    max_lag_ms: int | None = None
    reconnect_count: int = 0
    needs_fresh_after_reconnect: bool = False

    def record_event(
        self,
        event_ms: int | None,
        now_ns: int,
        *,
        source: str,
        reject_stale: bool = False,
    ) -> bool:
        ev_ms = int(event_ms) if event_ms is not None else int(now_ns // 1_000_000)
        if self.last_event_ts_ms is not None and ev_ms < self.last_event_ts_ms:
            self.out_of_order_count += 1
            return False

        age = (now_ns / 1e9) - (ev_ms / 1000.0)
        if (reject_stale or self.needs_fresh_after_reconnect) and age > self.stale_threshold_sec:
            self.stale_dropped_count += 1
            return False

        lag_ms = int(now_ns // 1_000_000) - ev_ms
        self.last_event_ts_ms = ev_ms
        self.last_recv_ts_ns = now_ns
        self.event_count += 1
        self.source = source
        self.last_lag_ms = lag_ms
        self.max_lag_ms = lag_ms if self.max_lag_ms is None else max(self.max_lag_ms, lag_ms)
        self.needs_fresh_after_reconnect = False
        return True

    def age_sec(self, now_ns: int | None = None) -> float | None:
        if self.last_event_ts_ms is None:
            return None
        ref_ns = time.time_ns() if now_ns is None else now_ns
        return round(max(0.0, (ref_ns / 1e9) - (self.last_event_ts_ms / 1000.0)), 3)

    def raw_age_sec(self, now_ns: int | None = None) -> float | None:
        if self.last_event_ts_ms is None:
            return None
        ref_ns = time.time_ns() if now_ns is None else now_ns
        return (ref_ns / 1e9) - (self.last_event_ts_ms / 1000.0)

    def is_fresh(self, now_ns: int | None = None) -> bool:
        age = self.raw_age_sec(now_ns)
        if age is None:
            return False
        return -5.0 <= age <= self.stale_threshold_sec

    def to_dict(self, now_ns: int | None = None) -> dict[str, Any]:
        ts_utc = (
            datetime.fromtimestamp(self.last_event_ts_ms / 1000.0, timezone.utc).isoformat()
            if self.last_event_ts_ms is not None
            else None
        )
        return {
            "stream_group": self.stream_group,
            "connected": self.connected,
            "source": self.source,
            "fresh": self.is_fresh(now_ns),
            "stale_threshold_sec": self.stale_threshold_sec,
            "age_sec": self.age_sec(now_ns),
            "last_event_ts_utc": ts_utc,
            "last_event_ts_ms": self.last_event_ts_ms,
            "event_count": self.event_count,
            "out_of_order_count": self.out_of_order_count,
            "stale_dropped_count": self.stale_dropped_count,
            "last_lag_ms": self.last_lag_ms,
            "max_lag_ms": self.max_lag_ms,
            "reconnect_count": self.reconnect_count,
        }


def _classify_stream_channel(stream: str) -> str | None:
    if "depth20" in stream:
        return "depth"
    if "markPrice" in stream:
        return "mark_price"
    if "aggTrade" in stream:
        return "agg_trade"
    for interval in ("1m", "3m", "15m"):
        if f"kline_{interval}" in stream:
            return f"kline_{interval}"
    return None
PRICE_TICK = Decimal("0.10")
QTY_STEP = Decimal("0.001")
FUNDING_HOURS_UTC = (0, 8, 16)


def quantize_price(value: Decimal) -> Decimal:
    return (value / PRICE_TICK).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * PRICE_TICK


def validate_pre_trade_risk(
    *,
    side: str,
    order_type: str,
    quantity: Decimal,
    ref_price: Decimal,
    stop_price: Decimal | None,
    leverage: Decimal | None,
    reduce_only: bool,
    equity: Decimal,
    available_margin: Decimal,
    current_position_side: str | None,
    current_position_qty: Decimal,
    settings: SimSettings,
) -> Decimal:
    """Hard pre-trade risk checks shared by runtime and unit tests."""
    if quantity <= Decimal("0"):
        raise SimApiError(400, "invalid_quantity", "Order quantity must be positive.")
    if ref_price <= Decimal("0"):
        raise SimApiError(400, "invalid_price", "Reference price must be positive.")

    eff_lev = settings.default_leverage if leverage is None else leverage
    if eff_lev < settings.min_leverage or eff_lev > settings.max_leverage:
        raise SimApiError(
            400,
            "risk_limit_exceeded",
            f"Leverage {eff_lev}x outside allowed range [{settings.min_leverage}x, {settings.max_leverage}x].",
        )

    is_closing = reduce_only or (
        current_position_side is not None
        and current_position_side != side
        and quantity <= current_position_qty
    )
    if is_closing:
        return eff_lev

    if stop_price is None or stop_price <= Decimal("0"):
        raise SimApiError(
            400,
            "stop_loss_required",
            "Opening or increasing a position requires an explicit stop_price.",
        )
    if side == "BUY" and stop_price >= ref_price:
        raise SimApiError(
            400,
            "stop_loss_required",
            "BUY order stop_price must be strictly below reference price.",
        )
    if side == "SELL" and stop_price <= ref_price:
        raise SimApiError(
            400,
            "stop_loss_required",
            "SELL order stop_price must be strictly above reference price.",
        )

    max_risk_usdt = equity * settings.max_risk_pct
    stop_risk_usdt = abs(ref_price - stop_price) * quantity
    if stop_risk_usdt > max_risk_usdt:
        raise SimApiError(
            400,
            "risk_limit_exceeded",
            f"Stop risk {stop_risk_usdt:.2f} USDT exceeds max {max_risk_usdt:.2f} USDT ({settings.max_risk_pct * 100:.2f}% equity).",
        )

    notional = ref_price * quantity
    est_fee_rate = settings.taker_fee if order_type == "MARKET" else settings.maker_fee
    req_margin = (notional / eff_lev) + (notional * est_fee_rate)
    if req_margin > available_margin:
        raise SimApiError(
            400,
            "risk_limit_exceeded",
            f"Required margin {req_margin:.2f} USDT exceeds available {available_margin:.2f} USDT.",
        )

    return eff_lev


def simulate_l2_fill(
    *,
    side: str,
    quantity: Decimal,
    bids: list[tuple[Decimal, Decimal]],
    asks: list[tuple[Decimal, Decimal]],
    fallback_price: Decimal,
) -> tuple[Decimal, Decimal, Decimal]:
    """Walk top-20 L2 book to compute (expected_top_price, vwap_fill_price, slippage_bps)."""
    levels = asks if side == "BUY" else bids
    if not levels:
        return fallback_price, fallback_price, Decimal("0")

    expected = levels[0][0]
    remaining = quantity
    cost = Decimal("0")
    filled = Decimal("0")
    for price, size in levels:
        take = min(remaining, size)
        cost += take * price
        filled += take
        remaining -= take
        if remaining <= Decimal("0"):
            break

    if remaining > Decimal("0"):
        # Residual beyond top-20 consumes worst level + 1 tick adverse impact
        tail_price = levels[-1][0] + (PRICE_TICK if side == "BUY" else -PRICE_TICK)
        cost += remaining * max(PRICE_TICK, tail_price)
        filled += remaining

    avg_fill = cost / filled
    if side == "BUY":
        slip_bps = ((avg_fill - expected) / expected) * Decimal("10000")
    else:
        slip_bps = ((expected - avg_fill) / expected) * Decimal("10000")
    return expected, avg_fill, slip_bps


@dataclass
class OpenPosition:
    trade_id: str
    symbol: str
    side: str  # "BUY" (long) or "SELL" (short)
    quantity: Decimal
    leverage: Decimal
    expected_price: Decimal
    avg_fill_price: Decimal
    entry_commission_usdt: Decimal
    slippage_bps: Decimal
    stop_price: Decimal | None
    take_profit_price: Decimal | None
    stop_order_id: str | None = None
    tp_order_id: str | None = None
    funding_usdt: Decimal = Decimal("0")
    mae_pct: Decimal = Decimal("0")
    mfe_pct: Decimal = Decimal("0")
    thesis_ref: str | None = None
    thesis_fact_id: str | None = None
    opened_at_utc: str = field(default_factory=utc_now_iso)
    last_funding_slot: str | None = None

    def update_excursion(self, price: Decimal) -> None:
        if self.avg_fill_price <= Decimal("0"):
            return
        if self.side == "BUY":
            move_pct = ((price - self.avg_fill_price) / self.avg_fill_price) * Decimal("100")
        else:
            move_pct = ((self.avg_fill_price - price) / self.avg_fill_price) * Decimal("100")
        if move_pct < Decimal("0"):
            adv = abs(move_pct)
            if adv > self.mae_pct:
                self.mae_pct = adv
        elif move_pct > self.mfe_pct:
            self.mfe_pct = move_pct

    def unrealized_pnl(self, mark_price: Decimal) -> Decimal:
        if self.side == "BUY":
            return (mark_price - self.avg_fill_price) * self.quantity
        return (self.avg_fill_price - mark_price) * self.quantity

    def used_margin(self) -> Decimal:
        return (self.avg_fill_price * self.quantity) / self.leverage


@dataclass
class RestingOrder:
    client_order_id: str
    venue_order_id: str
    symbol: str
    side: str
    order_type: str  # LIMIT | STOP_MARKET | TAKE_PROFIT_MARKET
    quantity: Decimal
    limit_price: Decimal | None
    stop_price: Decimal | None
    take_profit_price: Decimal | None
    leverage: Decimal
    reduce_only: bool
    thesis_ref: str | None
    thesis_fact_id: str | None
    caller_id: str
    created_at_utc: str = field(default_factory=utc_now_iso)


class SandboxRunner:
    """Manages public Binance USD-M market data and local Nautilus-aligned sandbox state."""

    def __init__(self, settings: SimSettings, ledger: SimLedger, gbrain_sink: GBrainSimSink) -> None:
        self.settings = settings
        self.ledger = ledger
        self.gbrain_sink = gbrain_sink
        self._lock = asyncio.Lock()

        # Instantiate Nautilus v2 instrument, fee/fill models, and SandboxExecutionClientConfig
        self.instrument = build_btcusdt_perp_instrument(
            leverage=settings.default_leverage,
            maker_fee=settings.maker_fee,
            taker_fee=settings.taker_fee,
        )
        self.sandbox_config = self._init_nautilus_sandbox_config()

        self.balance_usdt, self.realized_pnl_usdt = self.ledger.get_account_state()
        self.positions: dict[str, OpenPosition] = {}
        self.open_orders: dict[str, RestingOrder] = {}

        # Live market data state
        self.ws_connected: bool = False
        self._ws_group_connected: dict[str, bool] = {
            "public_depth": False,
            "market_stream": False,
        }
        self._ws_group_reconnects: dict[str, int] = {
            "public_depth": 0,
            "market_stream": 0,
        }
        self._ws_group_seen_connect: dict[str, bool] = {
            "public_depth": False,
            "market_stream": False,
        }
        self.channels: dict[str, ChannelState] = {
            name: ChannelState(
                name=name,
                stream_group=CHANNEL_GROUPS[name],
                stale_threshold_sec=threshold,
            )
            for name, threshold in CHANNEL_STALE_THRESHOLDS_SEC.items()
        }
        self.bids: list[tuple[Decimal, Decimal]] = []
        self.asks: list[tuple[Decimal, Decimal]] = []
        self.last_trade_price: Decimal | None = None
        self.mark_price: Decimal | None = None
        self.funding_rate: Decimal = Decimal("0")
        self.klines: dict[str, dict[str, Any]] = {}
        self.last_event_ts_ns: int = 0
        self.last_init_ts_ns: int = 0
        self.last_event_ts_utc: str | None = None
        self._stop_event = asyncio.Event()
        self._depth_task: asyncio.Task[None] | None = None
        self._market_task: asyncio.Task[None] | None = None
        self._feed_task: asyncio.Task[None] | None = None

    def _init_nautilus_sandbox_config(self) -> Any:
        try:
            from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
            from nautilus_trader.execution import MakerTakerFeeModel, OneTickSlippageFillModel
            from nautilus_trader.model import AccountId, AccountType, Currency, Money, OmsType, Venue

            return SandboxExecutionClientConfig(
                venue=Venue.from_str("BINANCE"),
                starting_balances=[Money(float(self.settings.initial_usdt), Currency.from_str("USDT"))],
                account_id=AccountId.from_str(self.settings.account_id),
                oms_type=OmsType.NETTING,
                account_type=AccountType.MARGIN,
                default_leverage=self.settings.default_leverage,
                fee_model=MakerTakerFeeModel(
                    maker_rate=self.settings.maker_fee,
                    taker_rate=self.settings.taker_fee,
                ),
                fill_model=OneTickSlippageFillModel(),
                use_reduce_only=True,
                bar_execution=True,
                trade_execution=True,
            )
        except Exception as exc:
            logger.warning("Failed to build Nautilus SandboxExecutionClientConfig: %s", exc)
            return None

    def _touch_event(self, event_ms: int | None = None) -> None:
        now_ns = time.time_ns()
        ev_ns = (int(event_ms) * 1_000_000) if event_ms else now_ns
        if ev_ns >= self.last_event_ts_ns:
            self.last_event_ts_ns = ev_ns
            self.last_event_ts_utc = datetime.fromtimestamp(ev_ns / 1e9, timezone.utc).isoformat()
        self.last_init_ts_ns = now_ns

    def _set_group_connected(self, group: str, connected: bool, *, is_reconnect: bool = False) -> None:
        self._ws_group_connected[group] = connected
        self.ws_connected = all(self._ws_group_connected.values())
        for ch in self.channels.values():
            if ch.stream_group != group:
                continue
            ch.connected = connected
            if not connected:
                ch.needs_fresh_after_reconnect = True
            elif is_reconnect:
                ch.reconnect_count += 1
                ch.needs_fresh_after_reconnect = True

    def is_mark_price_fresh(self, now_ns: int | None = None) -> bool:
        return (
            self.mark_price is not None
            and self.mark_price > Decimal("0")
            and self.channels["mark_price"].is_fresh(now_ns)
        )

    def is_depth_fresh(self, now_ns: int | None = None) -> bool:
        return bool(self.bids and self.asks and self.channels["depth"].is_fresh(now_ns))

    def resolve_reference_price(self, now_ns: int | None = None) -> tuple[Decimal | None, str | None, bool]:
        """Return (price, price_source, is_fresh_mark) without masking stale mark data."""
        if self.is_mark_price_fresh(now_ns):
            return self.mark_price, "mark_price", True
        if self.is_depth_fresh(now_ns):
            return (self.bids[0][0] + self.asks[0][0]) / Decimal("2"), "depth_mid_fallback", False
        if (
            self.last_trade_price is not None
            and self.last_trade_price > Decimal("0")
            and self.channels["agg_trade"].is_fresh(now_ns)
        ):
            return self.last_trade_price, "agg_trade_fallback", False
        if self.mark_price is not None and self.mark_price > Decimal("0"):
            return self.mark_price, "stale_mark_price", False
        if self.bids and self.asks:
            return (self.bids[0][0] + self.asks[0][0]) / Decimal("2"), "stale_depth_mid", False
        if self.last_trade_price is not None and self.last_trade_price > Decimal("0"):
            return self.last_trade_price, "stale_agg_trade", False
        return None, None, False

    def feed_age_sec(self, now_ns: int | None = None) -> float | None:
        ref_ns = time.time_ns() if now_ns is None else now_ns
        ages = [
            age
            for name in ("mark_price", "depth")
            if (age := self.channels[name].age_sec(ref_ns)) is not None
        ]
        if ages:
            return max(ages)
        if self.last_event_ts_ns <= 0:
            return None
        return round(max(0.0, (ref_ns - self.last_event_ts_ns) / 1e9), 3)

    def feed_health_summary(self, now_ns: int | None = None) -> dict[str, Any]:
        ref_ns = time.time_ns() if now_ns is None else now_ns
        mark_ch = self.channels["mark_price"]
        depth_ch = self.channels["depth"]
        mark_fresh = self.is_mark_price_fresh(ref_ns)
        depth_fresh = self.is_depth_fresh(ref_ns)
        _price, price_source, _is_fresh_mark = self.resolve_reference_price(ref_ns)

        reasons: list[str] = []
        if not self._ws_group_connected["public_depth"]:
            reasons.append("public_depth_disconnected")
        if not self._ws_group_connected["market_stream"]:
            reasons.append("market_stream_disconnected")
        if not mark_fresh:
            reasons.append("mark_price_missing" if mark_ch.last_event_ts_ms is None else "mark_price_stale")
        if not depth_fresh:
            reasons.append("depth_missing" if depth_ch.last_event_ts_ms is None else "depth_stale")

        if not any(self._ws_group_connected.values()):
            feed_status = "disconnected"
        elif self.ws_connected and mark_fresh and depth_fresh:
            feed_status = "healthy"
        else:
            feed_status = "degraded"

        mark_ts_utc = (
            datetime.fromtimestamp(mark_ch.last_event_ts_ms / 1000.0, timezone.utc).isoformat()
            if mark_ch.last_event_ts_ms is not None
            else None
        )
        return {
            "feed_healthy": feed_status == "healthy",
            "feed_status": feed_status,
            "feed_degraded_reasons": reasons,
            "price_source": price_source,
            "mark_price_fresh": mark_fresh,
            "mark_price_age_sec": mark_ch.age_sec(ref_ns),
            "mark_price_ts_utc": mark_ts_utc,
            "depth_fresh": depth_fresh,
            "depth_age_sec": depth_ch.age_sec(ref_ns),
            "ws_connections": {
                group: {
                    "connected": self._ws_group_connected[group],
                    "reconnect_count": self._ws_group_reconnects[group],
                }
                for group in ("public_depth", "market_stream")
            },
            "channels": {name: ch.to_dict(ref_ns) for name, ch in self.channels.items()},
        }

    def current_ref_price(self) -> Decimal | None:
        return self.resolve_reference_price()[0]

    async def start(self) -> None:
        self._stop_event.clear()
        await self._warmup_rest()
        self._depth_task = asyncio.create_task(
            self._run_ws_loop("public_depth", BINANCE_DEPTH_WS_URL),
            name="binance-public-depth-ws",
        )
        self._market_task = asyncio.create_task(
            self._run_ws_loop("market_stream", BINANCE_MARKET_WS_URL),
            name="binance-market-stream-ws",
        )
        self._feed_task = self._market_task

    async def stop(self) -> None:
        self._stop_event.set()
        for task in (self._depth_task, self._market_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._depth_task = None
        self._market_task = None
        self._feed_task = None

    async def _warmup_rest(self) -> None:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                depth_resp, prem_resp = await asyncio.gather(
                    client.get(f"{BINANCE_REST_BASE}/fapi/v1/depth", params={"symbol": "BTCUSDT", "limit": 20}),
                    client.get(f"{BINANCE_REST_BASE}/fapi/v1/premiumIndex", params={"symbol": "BTCUSDT"}),
                )
                now_ns = time.time_ns()
                if depth_resp.status_code == 200:
                    d = depth_resp.json()
                    ev_ms = d.get("E") or d.get("T")
                    if self.channels["depth"].record_event(ev_ms, now_ns, source="rest_warmup"):
                        self.bids = [(Decimal(p), Decimal(q)) for p, q in d.get("bids", [])[:20]]
                        self.asks = [(Decimal(p), Decimal(q)) for p, q in d.get("asks", [])[:20]]
                        self._touch_event(ev_ms)
                if prem_resp.status_code == 200:
                    p = prem_resp.json()
                    ev_ms = p.get("time")
                    if self.channels["mark_price"].record_event(ev_ms, now_ns, source="rest_warmup"):
                        if p.get("markPrice"):
                            self.mark_price = Decimal(str(p["markPrice"]))
                        if p.get("lastFundingRate"):
                            self.funding_rate = Decimal(str(p["lastFundingRate"]))
                        self._touch_event(ev_ms)
            logger.info("Warmed up BTCUSDT public REST snapshot mark=%s", self.mark_price)
        except Exception as exc:
            logger.warning("REST warmup failed: %s", type(exc).__name__)

    async def _run_ws_loop(self, group: str, url: str) -> None:
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2**22,
                ) as ws:
                    is_reconnect = self._ws_group_seen_connect[group]
                    self._ws_group_seen_connect[group] = True
                    if is_reconnect:
                        self._ws_group_reconnects[group] += 1
                    self._set_group_connected(group, True, is_reconnect=is_reconnect)
                    backoff = 1.0
                    logger.info("Connected to Binance USD-M %s stream (reconnect=%s)", group, is_reconnect)
                    async for raw in ws:
                        if self._stop_event.is_set():
                            break
                        await self._handle_ws_message(raw, group=group)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._set_group_connected(group, False)
                logger.warning("Binance %s WS disconnected (%s); reconnecting in %.1fs", group, type(exc).__name__, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)
        self._set_group_connected(group, False)

    async def _handle_ws_message(self, raw: str | bytes, *, group: str | None = None) -> None:
        try:
            msg = json.loads(raw)
        except ValueError:
            return
        stream = str(msg.get("stream") or "")
        data = msg.get("data") or {}
        if not isinstance(data, dict):
            return
        channel_name = _classify_stream_channel(stream)
        if channel_name is None:
            return

        event_ms = data.get("E") or data.get("T")
        now_ns = time.time_ns()
        async with self._lock:
            ch = self.channels[channel_name]
            if group is not None and ch.stream_group != group:
                return
            if not ch.record_event(event_ms, now_ns, source="ws", reject_stale=ch.needs_fresh_after_reconnect):
                return

            if channel_name == "depth":
                bids = data.get("b") or data.get("bids") or []
                asks = data.get("a") or data.get("asks") or []
                if bids:
                    self.bids = [(Decimal(p), Decimal(q)) for p, q in bids[:20]]
                if asks:
                    self.asks = [(Decimal(p), Decimal(q)) for p, q in asks[:20]]
            elif channel_name == "agg_trade":
                if data.get("p"):
                    self.last_trade_price = Decimal(str(data["p"]))
            elif channel_name == "mark_price":
                if data.get("p"):
                    self.mark_price = Decimal(str(data["p"]))
                if data.get("r"):
                    self.funding_rate = Decimal(str(data["r"]))
            elif channel_name.startswith("kline_"):
                k = data.get("k") or {}
                interval = str(k.get("i") or "")
                if interval:
                    self.klines[interval] = {
                        "t": k.get("t"),
                        "T": k.get("T"),
                        "o": k.get("o"),
                        "h": k.get("h"),
                        "l": k.get("l"),
                        "c": k.get("c"),
                        "v": k.get("v"),
                        "closed": bool(k.get("x")),
                    }
            self._touch_event(event_ms)
            await self._on_market_update_locked()

    async def _on_market_update_locked(self) -> None:
        ref, price_source, _is_fresh_mark = self.resolve_reference_price()
        if ref is None or ref <= Decimal("0") or price_source not in FRESH_PRICE_SOURCES:
            return

        # 1. Accrue 8h funding boundaries on open positions
        now_dt = datetime.now(timezone.utc)
        if now_dt.hour in FUNDING_HOURS_UTC and now_dt.minute == 0:
            slot = now_dt.strftime("%Y-%m-%d-%H")
            for pos in self.positions.values():
                if pos.last_funding_slot != slot:
                    notional = ref * pos.quantity
                    # Positive funding: longs pay shorts; negative: shorts pay longs
                    fee = notional * self.funding_rate if pos.side == "BUY" else -notional * self.funding_rate
                    pos.funding_usdt += fee
                    pos.last_funding_slot = slot

        # 2. Check resting limit orders for passive fills
        best_bid = self.bids[0][0] if self.bids else ref
        best_ask = self.asks[0][0] if self.asks else ref
        for oid, order in list(self.open_orders.items()):
            if order.order_type != "LIMIT" or order.limit_price is None:
                continue
            crossed = (order.side == "BUY" and best_ask <= order.limit_price) or (
                order.side == "SELL" and best_bid >= order.limit_price
            )
            if crossed:
                self.open_orders.pop(oid, None)
                await self._execute_fill_locked(
                    order=order,
                    expected_price=order.limit_price,
                    fill_price=order.limit_price,
                    slippage_bps=Decimal("0"),
                    is_maker=True,
                    close_reason="limit_fill",
                )

        # 3. Update live MAE/MFE and check protective SL / TP orders
        for symbol, pos in list(self.positions.items()):
            pos.update_excursion(ref)
            hit_stop = False
            hit_tp = False
            if pos.stop_price is not None:
                hit_stop = (pos.side == "BUY" and ref <= pos.stop_price) or (
                    pos.side == "SELL" and ref >= pos.stop_price
                )
            if pos.take_profit_price is not None:
                hit_tp = (pos.side == "BUY" and ref >= pos.take_profit_price) or (
                    pos.side == "SELL" and ref <= pos.take_profit_price
                )
            if hit_stop or hit_tp:
                close_side = "SELL" if pos.side == "BUY" else "BUY"
                reason = "stop_loss" if hit_stop else "take_profit"
                exp_p, fill_p, slip_bps = simulate_l2_fill(
                    side=close_side,
                    quantity=pos.quantity,
                    bids=self.bids,
                    asks=self.asks,
                    fallback_price=ref,
                )
                prot_oid = (pos.stop_order_id if hit_stop else pos.tp_order_id) or f"prot-{uuid4().hex[:12]}"
                existing_prot = self.ledger.get_order(prot_oid)
                if existing_prot is not None and existing_prot.get("status") == "FILLED":
                    continue
                synth = RestingOrder(
                    client_order_id=prot_oid,
                    venue_order_id=(existing_prot.get("venue_order_id") if existing_prot else None) or f"SIM-{uuid4().hex[:10].upper()}",
                    symbol=symbol,
                    side=close_side,
                    order_type="STOP_MARKET" if hit_stop else "TAKE_PROFIT_MARKET",
                    quantity=pos.quantity,
                    limit_price=None,
                    stop_price=pos.stop_price,
                    take_profit_price=pos.take_profit_price,
                    leverage=pos.leverage,
                    reduce_only=True,
                    thesis_ref=pos.thesis_ref,
                    thesis_fact_id=pos.thesis_fact_id,
                    caller_id="sandbox-protection",
                )
                await self._execute_fill_locked(
                    order=synth,
                    expected_price=exp_p,
                    fill_price=fill_p,
                    slippage_bps=slip_bps,
                    is_maker=False,
                    close_reason=reason,
                )

    def _compute_equity_and_margin_locked(self) -> tuple[Decimal, Decimal, Decimal, Decimal]:
        ref = self.current_ref_price() or Decimal("0")
        unrealized = sum((p.unrealized_pnl(ref) for p in self.positions.values()), Decimal("0"))
        used = sum((p.used_margin() for p in self.positions.values()), Decimal("0"))
        equity = self.balance_usdt + unrealized
        available = max(Decimal("0"), equity - used)
        return equity, unrealized, used, available

    async def submit_order(
        self,
        *,
        client_order_id: str,
        symbol: str,
        side: str,
        order_type: str,
        quantity: Decimal,
        limit_price: Decimal | None,
        stop_price: Decimal | None,
        take_profit_price: Decimal | None,
        leverage: Decimal | None,
        reduce_only: bool,
        thesis_ref: str | None,
        thesis_fact_id: str | None,
        caller_id: str,
    ) -> dict[str, Any]:
        symbol_u = symbol.strip().upper()
        side_u = side.strip().upper()
        otype_u = order_type.strip().upper()
        if symbol_u != self.settings.symbol:
            raise SimApiError(400, "unsupported_symbol", f"Only {self.settings.symbol} is enabled in sandbox.")
        if side_u not in ("BUY", "SELL"):
            raise SimApiError(400, "invalid_side", "side must be BUY or SELL.")
        if otype_u not in ("MARKET", "LIMIT"):
            raise SimApiError(400, "invalid_order_type", "order_type must be MARKET or LIMIT.")
        if otype_u == "LIMIT" and (limit_price is None or limit_price <= Decimal("0")):
            raise SimApiError(400, "invalid_price", "LIMIT orders require a positive limit_price.")

        async with self._lock:
            existing = self.ledger.get_order(client_order_id)
            if existing is not None:
                return {"idempotent": True, "order": existing}

            mkt_ref, _price_source, is_fresh_mark = self.resolve_reference_price()
            if mkt_ref is None or mkt_ref <= Decimal("0"):
                raise SimApiError(503, "market_data_unavailable", "Live BTCUSDT price feed is not ready yet.")

            ref_price = mkt_ref if otype_u == "MARKET" else limit_price
            assert ref_price is not None
            equity, _unr, _used, avail = self._compute_equity_and_margin_locked()
            pos = self.positions.get(symbol_u)
            is_closing = reduce_only or (
                pos is not None
                and pos.side != side_u
                and quantity <= pos.quantity
            )
            eff_lev = validate_pre_trade_risk(
                side=side_u,
                order_type=otype_u,
                quantity=quantity,
                ref_price=ref_price,
                stop_price=stop_price,
                leverage=leverage,
                reduce_only=reduce_only,
                equity=equity,
                available_margin=avail,
                current_position_side=pos.side if pos else None,
                current_position_qty=pos.quantity if pos else Decimal("0"),
                settings=self.settings,
            )

            if reduce_only and (pos is None or pos.side == side_u):
                raise SimApiError(400, "no_position_to_reduce", "No opposite open position to reduce.")

            # Block risk-increasing orders when mark price is stale; always allow risk-reducing closes.
            if not is_closing and not is_fresh_mark:
                raise SimApiError(
                    503,
                    "stale_mark_price",
                    "Mark price feed is stale or unavailable; risk-increasing orders are blocked.",
                )

            venue_order_id = f"SIM-{uuid4().hex[:10].upper()}"
            order = RestingOrder(
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                symbol=symbol_u,
                side=side_u,
                order_type=otype_u,
                quantity=quantity,
                limit_price=limit_price,
                stop_price=stop_price,
                take_profit_price=take_profit_price,
                leverage=eff_lev,
                reduce_only=reduce_only,
                thesis_ref=thesis_ref,
                thesis_fact_id=thesis_fact_id,
                caller_id=caller_id,
            )

            best_bid = self.bids[0][0] if self.bids else mkt_ref
            best_ask = self.asks[0][0] if self.asks else mkt_ref
            is_marketable = otype_u == "MARKET" or (
                (side_u == "BUY" and limit_price is not None and limit_price >= best_ask)
                or (side_u == "SELL" and limit_price is not None and limit_price <= best_bid)
            )

            if not is_marketable:
                self.open_orders[client_order_id] = order
                self.ledger.upsert_order(
                    {
                        "client_order_id": order.client_order_id,
                        "venue_order_id": order.venue_order_id,
                        "symbol": order.symbol,
                        "side": order.side,
                        "order_type": order.order_type,
                        "quantity": order.quantity,
                        "limit_price": order.limit_price,
                        "stop_price": order.stop_price,
                        "take_profit_price": order.take_profit_price,
                        "leverage": order.leverage,
                        "reduce_only": order.reduce_only,
                        "status": "OPEN",
                        "expected_price": order.limit_price,
                        "thesis_ref": order.thesis_ref,
                        "thesis_fact_id": order.thesis_fact_id,
                        "caller_id": order.caller_id,
                        "created_at_utc": order.created_at_utc,
                    }
                )
                return {"idempotent": False, "order": self.ledger.get_order(client_order_id)}

            exp_p, fill_p, slip_bps = simulate_l2_fill(
                side=side_u,
                quantity=quantity,
                bids=self.bids,
                asks=self.asks,
                fallback_price=mkt_ref,
            )
            trade = await self._execute_fill_locked(
                order=order,
                expected_price=exp_p,
                fill_price=fill_p,
                slippage_bps=slip_bps,
                is_maker=False,
                close_reason="manual_close",
            )
            return {
                "idempotent": False,
                "order": self.ledger.get_order(client_order_id),
                "trade": trade,
            }

    async def _execute_fill_locked(
        self,
        *,
        order: RestingOrder,
        expected_price: Decimal,
        fill_price: Decimal,
        slippage_bps: Decimal,
        is_maker: bool,
        close_reason: str,
    ) -> dict[str, Any] | None:
        fee_rate = self.settings.maker_fee if is_maker else self.settings.taker_fee
        commission = (fill_price * order.quantity * fee_rate).quantize(Decimal("0.00000001"))

        self.ledger.upsert_order(
            {
                "client_order_id": order.client_order_id,
                "venue_order_id": order.venue_order_id,
                "symbol": order.symbol,
                "side": order.side,
                "order_type": order.order_type,
                "quantity": order.quantity,
                "limit_price": order.limit_price,
                "stop_price": order.stop_price,
                "take_profit_price": order.take_profit_price,
                "leverage": order.leverage,
                "reduce_only": order.reduce_only,
                "status": "FILLED",
                "expected_price": expected_price,
                "avg_fill_price": fill_price,
                "commission_usdt": commission,
                "slippage_bps": slippage_bps.quantize(Decimal("0.0001")),
                "thesis_ref": order.thesis_ref,
                "thesis_fact_id": order.thesis_fact_id,
                "caller_id": order.caller_id,
                "created_at_utc": order.created_at_utc,
            }
        )

        pos = self.positions.get(order.symbol)
        # Opening new position
        if pos is None:
            trade_id = f"tr-{uuid4().hex[:12]}"
            stop_oid = None
            tp_oid = None
            if order.stop_price is not None:
                stop_oid = f"sl-{trade_id}"
                self._register_protective_order(
                    order_id=stop_oid,
                    symbol=order.symbol,
                    side="SELL" if order.side == "BUY" else "BUY",
                    order_type="STOP_MARKET",
                    qty=order.quantity,
                    trigger=order.stop_price,
                    leverage=order.leverage,
                    thesis_ref=order.thesis_ref,
                    thesis_fact_id=order.thesis_fact_id,
                )
            if order.take_profit_price is not None:
                tp_oid = f"tp-{trade_id}"
                self._register_protective_order(
                    order_id=tp_oid,
                    symbol=order.symbol,
                    side="SELL" if order.side == "BUY" else "BUY",
                    order_type="TAKE_PROFIT_MARKET",
                    qty=order.quantity,
                    trigger=order.take_profit_price,
                    leverage=order.leverage,
                    thesis_ref=order.thesis_ref,
                    thesis_fact_id=order.thesis_fact_id,
                )
            self.positions[order.symbol] = OpenPosition(
                trade_id=trade_id,
                symbol=order.symbol,
                side=order.side,
                quantity=order.quantity,
                leverage=order.leverage,
                expected_price=expected_price,
                avg_fill_price=fill_price,
                entry_commission_usdt=commission,
                slippage_bps=slippage_bps.quantize(Decimal("0.0001")),
                stop_price=order.stop_price,
                take_profit_price=order.take_profit_price,
                stop_order_id=stop_oid,
                tp_order_id=tp_oid,
                thesis_ref=order.thesis_ref,
                thesis_fact_id=order.thesis_fact_id,
            )
            self.balance_usdt -= commission
            self.ledger.set_account_state(self.balance_usdt, self.realized_pnl_usdt)
            return None

        # Adding to same-side position
        if pos.side == order.side:
            total_qty = pos.quantity + order.quantity
            pos.avg_fill_price = (pos.avg_fill_price * pos.quantity + fill_price * order.quantity) / total_qty
            pos.expected_price = (pos.expected_price * pos.quantity + expected_price * order.quantity) / total_qty
            pos.quantity = total_qty
            pos.entry_commission_usdt += commission
            if order.stop_price is not None:
                pos.stop_price = order.stop_price
            if order.take_profit_price is not None:
                pos.take_profit_price = order.take_profit_price
            self._sync_protective_orders(pos)
            self.balance_usdt -= commission
            self.ledger.set_account_state(self.balance_usdt, self.realized_pnl_usdt)
            return None

        # Closing / reducing opposite-side position
        close_qty = min(pos.quantity, order.quantity)
        pos.update_excursion(fill_price)
        if pos.side == "BUY":
            gross_pnl = (fill_price - pos.avg_fill_price) * close_qty
        else:
            gross_pnl = (pos.avg_fill_price - fill_price) * close_qty

        entry_comm_share = pos.entry_commission_usdt * (close_qty / pos.quantity)
        funding_share = pos.funding_usdt * (close_qty / pos.quantity)
        total_comm = entry_comm_share + commission
        net_pnl = gross_pnl - total_comm - funding_share
        slip_usdt = (
            abs(pos.avg_fill_price - pos.expected_price) * close_qty
            + abs(fill_price - expected_price) * close_qty
        )
        bucket = classify_attribution(
            gross_pnl_usdt=gross_pnl,
            net_pnl_usdt=net_pnl,
            slippage_usdt=slip_usdt,
            commission_usdt=total_comm,
            funding_usdt=funding_share,
            close_reason=close_reason,
            mae_pct=pos.mae_pct,
            mfe_pct=pos.mfe_pct,
        )

        # Deduct exit commission, credit gross PnL minus funding
        self.balance_usdt += gross_pnl - commission - funding_share
        self.realized_pnl_usdt += net_pnl
        self.ledger.set_account_state(self.balance_usdt, self.realized_pnl_usdt)

        trade_record = {
            "trade_id": pos.trade_id if close_qty == pos.quantity else f"{pos.trade_id}-{uuid4().hex[:6]}",
            "symbol": pos.symbol,
            "side": pos.side,
            "quantity": close_qty,
            "leverage": pos.leverage,
            "expected_price": pos.expected_price,
            "avg_fill_price": pos.avg_fill_price,
            "exit_price": fill_price,
            "stop_price": pos.stop_price,
            "take_profit_price": pos.take_profit_price,
            "slippage_bps": pos.slippage_bps,
            "commission_usdt": total_comm.quantize(Decimal("0.00000001")),
            "funding_usdt": funding_share.quantize(Decimal("0.00000001")),
            "gross_pnl_usdt": gross_pnl.quantize(Decimal("0.00000001")),
            "net_pnl_usdt": net_pnl.quantize(Decimal("0.00000001")),
            "mae_pct": pos.mae_pct.quantize(Decimal("0.0001")),
            "mfe_pct": pos.mfe_pct.quantize(Decimal("0.0001")),
            "close_reason": close_reason,
            "attribution_bucket": bucket,
            "thesis_ref": pos.thesis_ref,
            "thesis_fact_id": pos.thesis_fact_id,
            "gbrain_sync_status": "pending",
            "gbrain_fact_id": None,
            "opened_at_utc": pos.opened_at_utc,
            "closed_at_utc": utc_now_iso(),
        }
        self.ledger.insert_trade(trade_record)

        if close_qty >= pos.quantity:
            # Preserve FILLED status on a triggered protective order; cancel only its sibling.
            triggered_prot_id = (
                order.client_order_id if close_reason in ("stop_loss", "take_profit") else None
            )
            if triggered_prot_id is not None:
                self.open_orders.pop(triggered_prot_id, None)
            self._cancel_protective_orders(pos, exclude_order_id=triggered_prot_id)
            self.positions.pop(order.symbol, None)
        else:
            pos.quantity -= close_qty
            pos.entry_commission_usdt -= entry_comm_share
            pos.funding_usdt -= funding_share
            self._sync_protective_orders(pos)

        # Non-blocking GBrain sim-domain sync
        asyncio.create_task(self._sync_trade_to_gbrain(trade_record))
        return {k: (fmt_dec(v) if isinstance(v, Decimal) else v) for k, v in trade_record.items()}

    def _register_protective_order(
        self,
        *,
        order_id: str,
        symbol: str,
        side: str,
        order_type: str,
        qty: Decimal,
        trigger: Decimal,
        leverage: Decimal,
        thesis_ref: str | None,
        thesis_fact_id: str | None,
    ) -> None:
        ro = RestingOrder(
            client_order_id=order_id,
            venue_order_id=f"PROT-{uuid4().hex[:8].upper()}",
            symbol=symbol,
            side=side,
            order_type=order_type,
            quantity=qty,
            limit_price=None,
            stop_price=trigger if order_type == "STOP_MARKET" else None,
            take_profit_price=trigger if order_type == "TAKE_PROFIT_MARKET" else None,
            leverage=leverage,
            reduce_only=True,
            thesis_ref=thesis_ref,
            thesis_fact_id=thesis_fact_id,
            caller_id="sandbox-protection",
        )
        self.open_orders[order_id] = ro
        self.ledger.upsert_order(
            {
                "client_order_id": ro.client_order_id,
                "venue_order_id": ro.venue_order_id,
                "symbol": ro.symbol,
                "side": ro.side,
                "order_type": ro.order_type,
                "quantity": ro.quantity,
                "stop_price": ro.stop_price,
                "take_profit_price": ro.take_profit_price,
                "leverage": ro.leverage,
                "reduce_only": True,
                "status": "OPEN",
                "expected_price": trigger,
                "caller_id": ro.caller_id,
                "created_at_utc": ro.created_at_utc,
            }
        )

    def _sync_protective_orders(self, pos: OpenPosition) -> None:
        prot_side = "SELL" if pos.side == "BUY" else "BUY"
        specs = (
            ("stop_order_id", f"sl-{pos.trade_id}", "STOP_MARKET", pos.stop_price),
            ("tp_order_id", f"tp-{pos.trade_id}", "TAKE_PROFIT_MARKET", pos.take_profit_price),
        )
        for attr, default_oid, order_type, trigger in specs:
            if trigger is None:
                continue
            oid = getattr(pos, attr) or default_oid
            setattr(pos, attr, oid)
            ro = self.open_orders.get(oid)
            if ro is None:
                self._register_protective_order(
                    order_id=oid,
                    symbol=pos.symbol,
                    side=prot_side,
                    order_type=order_type,
                    qty=pos.quantity,
                    trigger=trigger,
                    leverage=pos.leverage,
                    thesis_ref=pos.thesis_ref,
                    thesis_fact_id=pos.thesis_fact_id,
                )
                continue
            ro.quantity = pos.quantity
            if order_type == "STOP_MARKET":
                ro.stop_price = trigger
            else:
                ro.take_profit_price = trigger
            self.ledger.upsert_order(
                {
                    "client_order_id": ro.client_order_id,
                    "venue_order_id": ro.venue_order_id,
                    "symbol": ro.symbol,
                    "side": ro.side,
                    "order_type": ro.order_type,
                    "quantity": ro.quantity,
                    "stop_price": ro.stop_price,
                    "take_profit_price": ro.take_profit_price,
                    "leverage": ro.leverage,
                    "reduce_only": True,
                    "status": "OPEN",
                    "expected_price": trigger,
                    "caller_id": ro.caller_id,
                    "created_at_utc": ro.created_at_utc,
                }
            )

    def _cancel_protective_orders(self, pos: OpenPosition, *, exclude_order_id: str | None = None) -> None:
        for oid in (pos.stop_order_id, pos.tp_order_id):
            if not oid or oid == exclude_order_id:
                continue
            ro = self.open_orders.pop(oid, None)
            if ro is not None:
                self.ledger.upsert_order(
                    {
                        "client_order_id": ro.client_order_id,
                        "venue_order_id": ro.venue_order_id,
                        "symbol": ro.symbol,
                        "side": ro.side,
                        "order_type": ro.order_type,
                        "quantity": ro.quantity,
                        "stop_price": ro.stop_price,
                        "take_profit_price": ro.take_profit_price,
                        "leverage": ro.leverage,
                        "reduce_only": True,
                        "status": "CANCELED",
                        "caller_id": ro.caller_id,
                        "created_at_utc": ro.created_at_utc,
                    }
                )

    async def _sync_trade_to_gbrain(self, trade: dict[str, Any]) -> None:
        result = await asyncio.to_thread(self.gbrain_sink.write_trade_review, trade)
        self.ledger.update_trade_sync(
            trade["trade_id"],
            result.get("status", "pending"),
            result.get("fact_id"),
        )

    async def cancel_order(self, client_order_id: str) -> dict[str, Any]:
        async with self._lock:
            ro = self.open_orders.pop(client_order_id, None)
            if ro is None:
                existing = self.ledger.get_order(client_order_id)
                if existing is None:
                    raise SimApiError(404, "order_not_found", f"Order {client_order_id} not found.")
                if existing["status"] == "CANCELED":
                    return {"idempotent": True, "order": existing}
                raise SimApiError(400, "order_not_cancelable", f"Order {client_order_id} is {existing['status']}.")
            self.ledger.upsert_order(
                {
                    "client_order_id": ro.client_order_id,
                    "venue_order_id": ro.venue_order_id,
                    "symbol": ro.symbol,
                    "side": ro.side,
                    "order_type": ro.order_type,
                    "quantity": ro.quantity,
                    "limit_price": ro.limit_price,
                    "stop_price": ro.stop_price,
                    "take_profit_price": ro.take_profit_price,
                    "leverage": ro.leverage,
                    "reduce_only": ro.reduce_only,
                    "status": "CANCELED",
                    "caller_id": ro.caller_id,
                    "created_at_utc": ro.created_at_utc,
                }
            )
            return {"idempotent": False, "order": self.ledger.get_order(client_order_id)}

    def get_state(self) -> dict[str, Any]:
        ref = self.current_ref_price() or Decimal("0")
        equity, unrealized, used, avail = self._compute_equity_and_margin_locked()
        positions = []
        for pos in self.positions.values():
            if ref > Decimal("0"):
                pos.update_excursion(ref)
            positions.append(
                {
                    "trade_id": pos.trade_id,
                    "symbol": pos.symbol,
                    "side": pos.side,
                    "quantity": fmt_dec(pos.quantity),
                    "leverage": fmt_dec(pos.leverage),
                    "expected_price": fmt_dec(pos.expected_price),
                    "avg_fill_price": fmt_dec(pos.avg_fill_price),
                    "mark_price": fmt_dec(ref) if ref > 0 else None,
                    "unrealized_pnl_usdt": fmt_dec(pos.unrealized_pnl(ref).quantize(Decimal("0.00000001"))) if ref > 0 else "0",
                    "used_margin_usdt": fmt_dec(pos.used_margin().quantize(Decimal("0.00000001"))),
                    "stop_price": fmt_dec(pos.stop_price),
                    "take_profit_price": fmt_dec(pos.take_profit_price),
                    "stop_order_id": pos.stop_order_id,
                    "tp_order_id": pos.tp_order_id,
                    "funding_usdt": fmt_dec(pos.funding_usdt.quantize(Decimal("0.00000001"))),
                    "mae_pct": fmt_dec(pos.mae_pct.quantize(Decimal("0.0001"))),
                    "mfe_pct": fmt_dec(pos.mfe_pct.quantize(Decimal("0.0001"))),
                    "thesis_ref": pos.thesis_ref,
                    "opened_at_utc": pos.opened_at_utc,
                }
            )
        open_orders = [
            {
                "client_order_id": ro.client_order_id,
                "venue_order_id": ro.venue_order_id,
                "symbol": ro.symbol,
                "side": ro.side,
                "order_type": ro.order_type,
                "quantity": fmt_dec(ro.quantity),
                "limit_price": fmt_dec(ro.limit_price),
                "stop_price": fmt_dec(ro.stop_price),
                "take_profit_price": fmt_dec(ro.take_profit_price),
                "leverage": fmt_dec(ro.leverage),
                "reduce_only": ro.reduce_only,
                "created_at_utc": ro.created_at_utc,
            }
            for ro in self.open_orders.values()
        ]
        return {
            "account_id": self.settings.account_id,
            "symbol": self.settings.symbol,
            "sandbox_engine": "nautilus_v2_sandbox" if self.sandbox_config is not None else "local_l2_sandbox",
            "balance_usdt": fmt_dec(self.balance_usdt.quantize(Decimal("0.00000001"))),
            "equity_usdt": fmt_dec(equity.quantize(Decimal("0.00000001"))),
            "unrealized_pnl_usdt": fmt_dec(unrealized.quantize(Decimal("0.00000001"))),
            "realized_pnl_usdt": fmt_dec(self.realized_pnl_usdt.quantize(Decimal("0.00000001"))),
            "used_margin_usdt": fmt_dec(used.quantize(Decimal("0.00000001"))),
            "available_margin_usdt": fmt_dec(avail.quantize(Decimal("0.00000001"))),
            "default_leverage": float(self.settings.default_leverage),
            "min_leverage": float(self.settings.min_leverage),
            "max_leverage": float(self.settings.max_leverage),
            "max_risk_pct": float(self.settings.max_risk_pct),
            "mark_price": fmt_dec(ref) if ref > 0 else None,
            "last_trade_price": fmt_dec(self.last_trade_price) if self.last_trade_price else None,
            "best_bid": fmt_dec(self.bids[0][0]) if self.bids else None,
            "best_ask": fmt_dec(self.asks[0][0]) if self.asks else None,
            "funding_rate": fmt_dec(self.funding_rate),
            "feed_age_sec": self.feed_age_sec(),
            "last_event_ts_utc": self.last_event_ts_utc,
            "ws_connected": self.ws_connected,
            **self.feed_health_summary(),
            "positions": positions,
            "open_orders": open_orders,
        }
