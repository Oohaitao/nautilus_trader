"""Tests for GBrain 5D sim-domain isolation, counterexample marking, and fallback."""
from __future__ import annotations

import httpx
import pytest

from sim_service.config import SIM_GBRAIN_SCOPE
from sim_service.gbrain_sink import GBrainSimSink, assert_sim_scope, is_counterexample_trade


def _sample_trade(**overrides):
    base = {
        "trade_id": "tr-test-001",
        "symbol": "BTCUSDT-PERP.BINANCE",
        "side": "BUY",
        "quantity": "0.002",
        "leverage": "5.0",
        "expected_price": "50000.00",
        "avg_fill_price": "50000.50",
        "exit_price": "49500.00",
        "slippage_bps": "0.1",
        "commission_usdt": "0.0995",
        "funding_usdt": "0.0",
        "gross_pnl_usdt": "-1.001",
        "net_pnl_usdt": "-1.1005",
        "mae_pct": "1.05",
        "mfe_pct": "0.12",
        "close_reason": "stop_loss",
        "attribution_bucket": "direction_wrong",
        "thesis_ref": "thesis-abc",
        "thesis_fact_id": "42",
    }
    base.update(overrides)
    return base


def test_scope_guard_blocks_production_and_shared_domains() -> None:
    assert assert_sim_scope(SIM_GBRAIN_SCOPE)["entity"] == "sim-nautilus-account-1"
    for bad in (
        {**SIM_GBRAIN_SCOPE, "entity": "alpha-adaptive-account-1"},
        {**SIM_GBRAIN_SCOPE, "account_id": "alpha-adaptive-account-1"},
        {**SIM_GBRAIN_SCOPE, "domain": "shared_knowledge", "visibility": "world"},
        {**SIM_GBRAIN_SCOPE, "visibility": "world"},
        {**SIM_GBRAIN_SCOPE, "entity": "other-bot"},
    ):
        with pytest.raises(ValueError, match="GBRAIN_SIM_SCOPE_VIOLATION"):
            assert_sim_scope(bad)


def test_counterexample_write_and_utility_report() -> None:
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        calls.append((request.url.path, json.loads(request.content.decode("utf-8"))))
        if request.url.path == "/internal/v1/memories/write":
            return httpx.Response(200, json={"ok": True, "fact_id": "777"})
        return httpx.Response(200, json={"ok": True})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = GBrainSimSink("http://gbrain.local:30083", client=client)
    res = sink.write_trade_review(_sample_trade())
    assert res["status"] == "synced"
    assert res["fact_id"] == "777"
    assert res["is_counterexample"] is True
    assert res["utility_status"] == "reported"

    assert len(calls) == 2
    write_path, write_body = calls[0]
    assert write_path == "/internal/v1/memories/write"
    assert write_body["scope"]["entity"] == "sim-nautilus-account-1"
    assert write_body["scope"]["account_id"] == "sim-nautilus-account-1"
    assert write_body["reconcile"] is False
    assert write_body["is_counterexample"] is True
    assert write_body["provenance"] == "nautilus-sim/trade/tr-test-001"

    util_path, util_body = calls[1]
    assert util_path == "/internal/v1/memories/utility/report"
    assert util_body["events"][0]["event_type"] == "refuted"
    assert util_body["events"][0]["fact_id"] == 42


def test_timeout_degrades_gracefully_to_pending() -> None:
    def failing_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timeout")

    client = httpx.Client(transport=httpx.MockTransport(failing_handler))
    sink = GBrainSimSink("http://gbrain.local:30083", client=client)
    res = sink.write_trade_review(_sample_trade())
    assert res["status"] == "pending"
    assert res["fact_id"] is None


def test_clean_win_not_marked_counterexample() -> None:
    assert (
        is_counterexample_trade(
            _sample_trade(
                close_reason="take_profit",
                gross_pnl_usdt="5.0",
                net_pnl_usdt="4.8",
                attribution_bucket="clean_win",
            )
        )
        is False
    )
