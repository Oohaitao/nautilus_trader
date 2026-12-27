"""Tests for split Binance USD-M streams, per-channel freshness, protection lifecycle, and GBrain review."""
from __future__ import annotations

import asyncio
import json
import time
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from sim_service.app import create_app
from sim_service.config import SimSettings
from sim_service.gbrain_sink import GBrainSimSink, format_trade_review_en
from sim_service.ledger import SimLedger
from sim_service.sandbox_runner import (
    BINANCE_DEPTH_WS_URL,
    BINANCE_MARKET_WS_URL,
    SandboxRunner,
)
from sim_service.security import SimApiError


def _settings(tmp_path: Path) -> SimSettings:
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
        gbrain_internal_url="http://gbrain.local:30083",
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


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _ws_depth(ev_ms: int, bid: str = "49999.90", ask: str = "50000.10") -> str:
    return json.dumps(
        {
            "stream": "btcusdt@depth20@100ms",
            "data": {"E": ev_ms, "b": [[bid, "5.000"]], "a": [[ask, "5.000"]]},
        }
    )


def _ws_mark(ev_ms: int, price: str = "50000.00", funding: str = "0.0001") -> str:
    return json.dumps(
        {
            "stream": "btcusdt@markPrice@1s",
            "data": {"E": ev_ms, "p": price, "r": funding},
        }
    )


def _ws_agg(ev_ms: int, price: str = "50000.00") -> str:
    return json.dumps(
        {
            "stream": "btcusdt@aggTrade",
            "data": {"E": ev_ms, "p": price},
        }
    )


def _ws_kline(ev_ms: int, interval: str = "1m", close: str = "50000.00") -> str:
    return json.dumps(
        {
            "stream": f"btcusdt@kline_{interval}",
            "data": {
                "E": ev_ms,
                "k": {"t": ev_ms - 60000, "T": ev_ms, "i": interval, "o": close, "h": close, "l": close, "c": close, "v": "1.5", "x": False},
            },
        }
    )


def _mock_gbrain_client() -> tuple[httpx.Client, list[tuple[str, dict]]]:
    calls: list[tuple[str, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        calls.append((request.url.path, body))
        if request.url.path == "/internal/v1/memories/write":
            return httpx.Response(200, json={"ok": True, "fact_id": "901"})
        if request.url.path == "/internal/v1/memories/writes/check":
            return httpx.Response(200, json={"ok": True, "found": True, "write_status": "committed"})
        if request.url.path == "/internal/v1/memories/withdraw":
            return httpx.Response(200, json={"ok": True, "state": "committed", "expired": True})
        return httpx.Response(200, json={"ok": True})

    return httpx.Client(transport=httpx.MockTransport(handler)), calls


def _make_runner(tmp_path: Path) -> tuple[SandboxRunner, list[tuple[str, dict]]]:
    cfg = _settings(tmp_path)
    ledger = SimLedger(cfg.ledger_path, cfg.initial_usdt)
    client, calls = _mock_gbrain_client()
    sink = GBrainSimSink(cfg.gbrain_internal_url, scope=cfg.gbrain_scope, client=client)
    return SandboxRunner(cfg, ledger, sink), calls


def test_split_binance_ws_urls() -> None:
    assert "/public/stream?streams=" in BINANCE_DEPTH_WS_URL
    assert "btcusdt@depth20@100ms" in BINANCE_DEPTH_WS_URL
    assert "markPrice" not in BINANCE_DEPTH_WS_URL

    assert "/market/stream?streams=" in BINANCE_MARKET_WS_URL
    for ch in ("btcusdt@markPrice@1s", "btcusdt@aggTrade", "btcusdt@kline_1m", "btcusdt@kline_3m", "btcusdt@kline_15m"):
        assert ch in BINANCE_MARKET_WS_URL
    assert "depth20" not in BINANCE_MARKET_WS_URL


def test_depth_updates_cannot_mask_stale_mark_price(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, _ = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("public_depth", True)
        runner._set_group_connected("market_stream", True)
        # Mark price is 60s old (stale), while depth is fresh.
        await runner._handle_ws_message(_ws_mark(now_ms - 60_000, "48896.00"), group="market_stream")
        await runner._handle_ws_message(_ws_depth(now_ms, "49674.90", "49675.00"), group="public_depth")

        health = runner.feed_health_summary()
        assert health["mark_price_fresh"] is False
        assert health["depth_fresh"] is True
        assert health["feed_healthy"] is False
        assert health["feed_status"] == "degraded"
        assert "mark_price_stale" in health["feed_degraded_reasons"]
        assert health["price_source"] == "depth_mid_fallback"
        assert runner.feed_age_sec() is not None and runner.feed_age_sec() >= 55.0

    asyncio.run(_run())


def test_out_of_order_and_post_reconnect_stale_events_rejected(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, _ = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("market_stream", True)
        runner._set_group_connected("public_depth", True)

        await runner._handle_ws_message(_ws_mark(now_ms - 1000, "50100.00"), group="market_stream")
        await runner._handle_ws_message(_ws_depth(now_ms - 1000, "50099.90", "50100.10"), group="public_depth")
        await runner._handle_ws_message(_ws_agg(now_ms - 1000, "50100.00"), group="market_stream")
        await runner._handle_ws_message(_ws_kline(now_ms - 1000, "1m", "50100.00"), group="market_stream")

        # Older out-of-order events must be dropped.
        await runner._handle_ws_message(_ws_mark(now_ms - 2000, "45000.00"), group="market_stream")
        await runner._handle_ws_message(_ws_depth(now_ms - 2000, "44999.00", "45001.00"), group="public_depth")
        await runner._handle_ws_message(_ws_agg(now_ms - 2000, "45000.00"), group="market_stream")
        await runner._handle_ws_message(_ws_kline(now_ms - 2000, "1m", "45000.00"), group="market_stream")

        assert runner.mark_price == Decimal("50100.00")
        assert runner.bids[0][0] == Decimal("50099.90")
        assert runner.last_trade_price == Decimal("50100.00")
        assert runner.klines["1m"]["c"] == "50100.00"
        assert runner.channels["mark_price"].out_of_order_count == 1
        assert runner.channels["depth"].out_of_order_count == 1

        # Simulate disconnect + reconnect: stale buffered mark must be dropped; fresh ordered accepted.
        runner._set_group_connected("market_stream", False)
        runner._set_group_connected("market_stream", True, is_reconnect=True)
        assert runner.channels["mark_price"].reconnect_count == 1

        stale_ev = _now_ms() - 25_000
        # Even if timestamp is reset lower? Use a brand-new runner to test stale > threshold after reconnect cleanly.
        runner2, _ = _make_runner(tmp_path / "r2")
        runner2._set_group_connected("market_stream", False)
        runner2._set_group_connected("market_stream", True, is_reconnect=True)
        await runner2._handle_ws_message(_ws_mark(stale_ev, "47000.00"), group="market_stream")
        assert runner2.mark_price is None
        assert runner2.channels["mark_price"].stale_dropped_count == 1

        fresh_ev = _now_ms()
        await runner2._handle_ws_message(_ws_mark(fresh_ev, "50200.00"), group="market_stream")
        assert runner2.mark_price == Decimal("50200.00")
        assert runner2.is_mark_price_fresh() is True

    asyncio.run(_run())


def test_stale_mark_blocks_risk_increase_but_allows_reduce_only_close(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, _ = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("public_depth", True)
        runner._set_group_connected("market_stream", True)
        await runner._handle_ws_message(_ws_depth(now_ms, "49999.90", "50000.10"), group="public_depth")
        await runner._handle_ws_message(_ws_mark(now_ms, "50000.00"), group="market_stream")

        # Open a position while mark price is fresh
        await runner.submit_order(
            client_order_id="open-fresh-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=Decimal("49500.00"),
            take_profit_price=Decimal("51000.00"),
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="thesis-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        assert "BTCUSDT-PERP.BINANCE" in runner.positions

        # Expire mark price while keeping depth fresh
        runner.channels["mark_price"].last_event_ts_ms = now_ms - 60_000
        assert runner.is_mark_price_fresh() is False
        assert runner.is_depth_fresh() is True

        # Risk-increasing order MUST fail closed with 503 stale_mark_price
        with pytest.raises(SimApiError) as exc_info:
            await runner.submit_order(
                client_order_id="add-stale-1",
                symbol="BTCUSDT-PERP.BINANCE",
                side="BUY",
                order_type="MARKET",
                quantity=Decimal("0.005"),
                limit_price=None,
                stop_price=Decimal("49500.00"),
                take_profit_price=None,
                leverage=Decimal("5.0"),
                reduce_only=False,
                thesis_ref="thesis-1",
                thesis_fact_id=None,
                caller_id="4cdd601e",
            )
        assert exc_info.value.status_code == 503
        assert exc_info.value.error == "stale_mark_price"

        # Risk-reducing close MUST still succeed using fresh L2 depth
        close_res = await runner.submit_order(
            client_order_id="close-stale-mark-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="SELL",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=None,
            take_profit_price=None,
            leverage=Decimal("5.0"),
            reduce_only=True,
            thesis_ref="thesis-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        assert close_res["trade"]["close_reason"] == "manual_close"
        assert close_res["trade"]["exit_price"] == "49999.90"
        assert runner.positions == {}
        assert runner.open_orders == {}

    asyncio.run(_run())


def test_natural_stop_loss_preserves_filled_status_and_cancels_tp(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, calls = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("public_depth", True)
        runner._set_group_connected("market_stream", True)
        await runner._handle_ws_message(_ws_depth(now_ms, "49999.90", "50000.10"), group="public_depth")
        await runner._handle_ws_message(_ws_mark(now_ms, "50000.00"), group="market_stream")

        await runner.submit_order(
            client_order_id="open-sl-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=Decimal("49500.00"),
            take_profit_price=Decimal("51000.00"),
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="thesis-sl-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        pos = runner.positions["BTCUSDT-PERP.BINANCE"]
        stop_oid, tp_oid = pos.stop_order_id, pos.tp_order_id
        assert stop_oid is not None and tp_oid is not None

        # Move market down through stop price
        await runner._handle_ws_message(_ws_depth(now_ms + 500, "49490.00", "49490.50"), group="public_depth")
        await runner._handle_ws_message(_ws_mark(now_ms + 600, "49490.00"), group="market_stream")
        await asyncio.sleep(0.05)

        assert runner.positions == {}
        assert runner.open_orders == {}
        stop_row = runner.ledger.get_order(stop_oid)
        tp_row = runner.ledger.get_order(tp_oid)
        assert stop_row is not None and stop_row["status"] == "FILLED"
        assert tp_row is not None and tp_row["status"] == "CANCELED"

        trades = runner.ledger.list_trades()
        assert len(trades) == 1
        assert trades[0]["close_reason"] == "stop_loss"
        assert trades[0]["gbrain_sync_status"] == "synced"
        assert trades[0]["gbrain_fact_id"] == "901"

        # Verify exact Decimal accounting: gross = (49490.00 - 50000.10) * 0.010 = -5.1010
        assert Decimal(trades[0]["gross_pnl_usdt"]) == Decimal("-5.10100000")
        assert Decimal(trades[0]["net_pnl_usdt"]) == (
            Decimal(trades[0]["gross_pnl_usdt"])
            - Decimal(trades[0]["commission_usdt"])
            - Decimal(trades[0]["funding_usdt"])
        )

        # Verify GBrain payload has explicit kind/visibility and no scientific notation (0E-8)
        write_calls = [c for c in calls if c[0] == "/internal/v1/memories/write"]
        assert len(write_calls) == 1
        body = write_calls[0][1]
        assert body["kind"] == "fact"
        assert body["visibility"] == "private"
        assert body["scope"]["entity"] == "sim-nautilus-account-1"
        assert "0E-" not in body["fact"]
        assert "funding_usdt=0" in body["fact"]

        # Duplicate order replay is idempotent and does not double-record trades
        replay = await runner.submit_order(
            client_order_id="open-sl-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=Decimal("49500.00"),
            take_profit_price=Decimal("51000.00"),
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="thesis-sl-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        assert replay["idempotent"] is True
        assert len(runner.ledger.list_trades()) == 1

    asyncio.run(_run())


def test_scale_in_and_partial_close_sync_protective_orders(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, _ = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("public_depth", True)
        runner._set_group_connected("market_stream", True)
        await runner._handle_ws_message(_ws_depth(now_ms, "49999.90", "50000.10"), group="public_depth")
        await runner._handle_ws_message(_ws_mark(now_ms, "50000.00"), group="market_stream")

        await runner.submit_order(
            client_order_id="open-sync-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=Decimal("49500.00"),
            take_profit_price=Decimal("51000.00"),
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="sync-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        pos = runner.positions["BTCUSDT-PERP.BINANCE"]
        stop_oid, tp_oid = pos.stop_order_id, pos.tp_order_id
        assert stop_oid is not None and tp_oid is not None

        # Scale in +0.005 with tightened stop
        await runner.submit_order(
            client_order_id="add-sync-2",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.005"),
            limit_price=None,
            stop_price=Decimal("49600.00"),
            take_profit_price=Decimal("51200.00"),
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="sync-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        assert runner.open_orders[stop_oid].quantity == Decimal("0.015")
        assert runner.open_orders[stop_oid].stop_price == Decimal("49600.00")
        assert runner.open_orders[tp_oid].take_profit_price == Decimal("51200.00")
        assert Decimal(runner.ledger.get_order(stop_oid)["quantity"]) == Decimal("0.015")

        # Partial close -0.006
        await runner.submit_order(
            client_order_id="reduce-sync-3",
            symbol="BTCUSDT-PERP.BINANCE",
            side="SELL",
            order_type="MARKET",
            quantity=Decimal("0.006"),
            limit_price=None,
            stop_price=None,
            take_profit_price=None,
            leverage=Decimal("5.0"),
            reduce_only=True,
            thesis_ref="sync-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        assert runner.open_orders[stop_oid].quantity == Decimal("0.009")
        assert runner.open_orders[tp_oid].quantity == Decimal("0.009")
        assert Decimal(runner.ledger.get_order(stop_oid)["quantity"]) == Decimal("0.009")

    asyncio.run(_run())


def test_stale_mark_does_not_corrupt_mae_or_trigger_false_stop(tmp_path: Path) -> None:
    async def _run() -> None:
        runner, _ = _make_runner(tmp_path)
        now_ms = _now_ms()
        runner._set_group_connected("public_depth", True)
        runner._set_group_connected("market_stream", True)
        await runner._handle_ws_message(_ws_depth(now_ms, "49999.90", "50000.10"), group="public_depth")
        await runner._handle_ws_message(_ws_mark(now_ms, "50000.00"), group="market_stream")

        await runner.submit_order(
            client_order_id="open-mae-1",
            symbol="BTCUSDT-PERP.BINANCE",
            side="BUY",
            order_type="MARKET",
            quantity=Decimal("0.010"),
            limit_price=None,
            stop_price=Decimal("49500.00"),
            take_profit_price=None,
            leverage=Decimal("5.0"),
            reduce_only=False,
            thesis_ref="mae-1",
            thesis_fact_id=None,
            caller_id="4cdd601e",
        )
        # Set both mark and depth stale with a low mark price below stop; _on_market_update_locked must NOT fire.
        runner.mark_price = Decimal("48000.00")
        runner.channels["mark_price"].last_event_ts_ms = now_ms - 120_000
        runner.channels["depth"].last_event_ts_ms = now_ms - 120_000
        await runner._on_market_update_locked()

        assert "BTCUSDT-PERP.BINANCE" in runner.positions
        assert runner.positions["BTCUSDT-PERP.BINANCE"].mae_pct == Decimal("0")

    asyncio.run(_run())


def test_health_and_state_schema_compatibility_and_gbrain_lifecycle(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path), start_feed=False)
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    for field in (
        "ok",
        "nautilus_version",
        "account_id",
        "symbol",
        "ws_connected",
        "last_event_ts_utc",
        "feed_age_sec",
        "balance_usdt",
        "equity_usdt",
        "default_leverage",
        "min_leverage",
        "max_leverage",
        "clickhouse",
        "gbrain",
        "live_credentials_present",
        "feed_healthy",
        "feed_status",
        "feed_degraded_reasons",
        "price_source",
        "mark_price_fresh",
        "mark_price_age_sec",
        "mark_price_ts_utc",
        "depth_fresh",
        "depth_age_sec",
        "ws_connections",
        "channels",
    ):
        assert field in body, f"missing /health field: {field}"

    rs = client.get("/sim/sandbox/state")
    assert rs.status_code == 200
    st = rs.json()
    for field in ("feed_healthy", "feed_status", "price_source", "mark_price_fresh", "channels", "ws_connections"):
        assert field in st

    # GBrain decimal formatting + check/withdraw under same 5D scope
    text = format_trade_review_en(
        {
            "trade_id": "tr-fmt-1",
            "symbol": "BTCUSDT-PERP.BINANCE",
            "side": "BUY",
            "leverage": Decimal("5"),
            "expected_price": Decimal("50000.00"),
            "avg_fill_price": Decimal("50000.00"),
            "exit_price": Decimal("49990.00"),
            "quantity": Decimal("0.001"),
            "slippage_bps": Decimal("0.0000"),
            "commission_usdt": Decimal("0.05000000"),
            "funding_usdt": Decimal("0E-8"),
            "gross_pnl_usdt": Decimal("-0.01000000"),
            "net_pnl_usdt": Decimal("-0.06000000"),
            "mae_pct": Decimal("0.0200"),
            "mfe_pct": Decimal("0.0000"),
            "close_reason": "manual_close",
            "attribution_bucket": "cost_drag",
        }
    )
    assert "0E-" not in text
    assert "funding_usdt=0" in text

    http_client, calls = _mock_gbrain_client()
    sink = GBrainSimSink("http://gbrain.local:30083", client=http_client)
    chk = sink.check_trade_review("tr-fmt-1")
    wd = sink.withdraw_trade_review(901, reason="test_cleanup")
    assert chk["ok"] is True and chk["found"] is True
    assert wd["ok"] is True and wd["expired"] is True
    assert calls[0][0] == "/internal/v1/memories/writes/check"
    assert calls[0][1]["scope"]["entity"] == "sim-nautilus-account-1"
    assert calls[1][0] == "/internal/v1/memories/withdraw"
    assert calls[1][1]["scope"]["entity"] == "sim-nautilus-account-1"
