"""FastAPI control plane for Home-Intel Nautilus Trader v2 sim service."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import nautilus_trader
from fastapi import Depends, FastAPI, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from sim_service.backtest_runner import run_backtest
from sim_service.ch_catalog_sync import check_clickhouse_health, sync_from_clickhouse
from sim_service.config import SimSettings, load_settings
from sim_service.gbrain_sink import GBrainSimSink
from sim_service.ledger import SimLedger
from sim_service.sandbox_runner import SandboxRunner
from sim_service.security import (
    PrivateNetworkGuardMiddleware,
    SimApiError,
    require_investment_chief,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("sim_service.app")


class OrderRequest(BaseModel):
    client_order_id: str = Field(..., min_length=3, max_length=64)
    symbol: str = "BTCUSDT-PERP.BINANCE"
    side: str
    order_type: str = "MARKET"
    quantity: Decimal = Field(..., gt=0)
    limit_price: Decimal | None = None
    stop_price: Decimal | None = None
    take_profit_price: Decimal | None = None
    leverage: Decimal | None = None
    reduce_only: bool = False
    thesis_ref: str | None = None
    thesis_fact_id: str | None = None


class CatalogSyncRequest(BaseModel):
    symbol: str = "BTCUSDT-PERP.BINANCE"
    start_utc: str | None = None
    end_utc: str | None = None
    days: int = Field(default=16, ge=1, le=90)


class BacktestRequest(BaseModel):
    symbol: str = "BTCUSDT-PERP.BINANCE"
    start_utc: str
    end_utc: str
    initial_usdt: Decimal = Field(default=Decimal("10000"), gt=0)
    leverage: Decimal = Field(default=Decimal("5.0"))
    strategy_name: str = "ema_cross_atr_stop"
    params: dict[str, Any] = Field(default_factory=dict)
    research_window: str | None = None
    holdout_window: str | None = None


def create_app(
    settings: SimSettings | None = None,
    *,
    start_feed: bool = True,
) -> FastAPI:
    cfg = load_settings() if settings is None else settings
    ledger = SimLedger(cfg.ledger_path, cfg.initial_usdt)
    gbrain_sink = GBrainSimSink(cfg.gbrain_internal_url, scope=cfg.gbrain_scope)
    runner = SandboxRunner(cfg, ledger, gbrain_sink)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if start_feed:
            await runner.start()
        try:
            yield
        finally:
            if start_feed:
                await runner.stop()

    app = FastAPI(title="Home-Intel Nautilus Trader v2 Sim Service", lifespan=lifespan)
    app.add_middleware(PrivateNetworkGuardMiddleware)
    app.state.settings = cfg
    app.state.ledger = ledger
    app.state.gbrain_sink = gbrain_sink
    app.state.runner = runner

    @app.exception_handler(SimApiError)
    async def _handle_sim_error(_request, exc: SimApiError):
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.error, "message": exc.message},
        )

    @app.get("/health")
    async def health():
        state = runner.get_state()
        return {
            "ok": True,
            "nautilus_version": getattr(nautilus_trader, "__version__", "unknown"),
            "account_id": cfg.account_id,
            "symbol": cfg.symbol,
            "ws_connected": state["ws_connected"],
            "last_event_ts_utc": state["last_event_ts_utc"],
            "feed_age_sec": state["feed_age_sec"],
            "feed_healthy": state["feed_healthy"],
            "feed_status": state["feed_status"],
            "feed_degraded_reasons": state["feed_degraded_reasons"],
            "price_source": state["price_source"],
            "mark_price_fresh": state["mark_price_fresh"],
            "mark_price_age_sec": state["mark_price_age_sec"],
            "mark_price_ts_utc": state["mark_price_ts_utc"],
            "depth_fresh": state["depth_fresh"],
            "depth_age_sec": state["depth_age_sec"],
            "ws_connections": state["ws_connections"],
            "channels": state["channels"],
            "balance_usdt": state["balance_usdt"],
            "equity_usdt": state["equity_usdt"],
            "default_leverage": float(cfg.default_leverage),
            "min_leverage": float(cfg.min_leverage),
            "max_leverage": float(cfg.max_leverage),
            "clickhouse": check_clickhouse_health(cfg),
            "gbrain": gbrain_sink.check_health(),
            "live_credentials_present": False,
        }

    @app.get("/sim/sandbox/state")
    async def sandbox_state():
        return runner.get_state()

    @app.get("/sim/sandbox/fills")
    async def sandbox_fills(
        limit: int = Query(default=50, ge=1, le=500),
        symbol: str | None = Query(default=None),
    ):
        trades = ledger.list_trades(limit=limit, symbol=symbol)
        orders = ledger.list_orders(limit=limit)
        return {"trades": trades, "orders": orders}

    @app.post("/sim/sandbox/order")
    async def submit_order(
        req: OrderRequest,
        caller_id: str = Depends(require_investment_chief),
    ):
        return await runner.submit_order(
            client_order_id=req.client_order_id,
            symbol=req.symbol,
            side=req.side,
            order_type=req.order_type,
            quantity=req.quantity,
            limit_price=req.limit_price,
            stop_price=req.stop_price,
            take_profit_price=req.take_profit_price,
            leverage=req.leverage,
            reduce_only=req.reduce_only,
            thesis_ref=req.thesis_ref,
            thesis_fact_id=req.thesis_fact_id,
            caller_id=caller_id,
        )

    @app.delete("/sim/sandbox/order/{client_order_id}")
    async def cancel_order(
        client_order_id: str,
        _caller_id: str = Depends(require_investment_chief),
    ):
        return await runner.cancel_order(client_order_id)

    @app.post("/sim/catalog/sync")
    async def catalog_sync(req: CatalogSyncRequest):
        try:
            return sync_from_clickhouse(
                cfg,
                symbol=req.symbol,
                start_utc=req.start_utc,
                end_utc=req.end_utc,
                days=req.days,
            )
        except ValueError as exc:
            raise SimApiError(400, "catalog_sync_invalid", str(exc)) from exc

    @app.post("/sim/backtest")
    async def backtest(req: BacktestRequest):
        return run_backtest(
            cfg,
            symbol=req.symbol,
            start_utc=req.start_utc,
            end_utc=req.end_utc,
            initial_usdt=req.initial_usdt,
            leverage=req.leverage,
            strategy_name=req.strategy_name,
            params=req.params,
            research_window=req.research_window,
            holdout_window=req.holdout_window,
        )

    return app


app = create_app(start_feed=True)
