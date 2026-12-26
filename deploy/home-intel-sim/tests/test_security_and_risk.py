"""Tests for live-credential guard, private network middleware, caller roles, and risk rules."""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from sim_service.app import create_app
from sim_service.config import SimSettings, load_settings, validate_no_live_credentials
from sim_service.sandbox_runner import validate_pre_trade_risk
from sim_service.security import SimApiError, is_private_ip


def _test_settings(tmp_path: Path) -> SimSettings:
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


def test_live_credentials_forbidden() -> None:
    for var in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_FUTURES_API_KEY"):
        with pytest.raises(RuntimeError, match="SIM_LIVE_CREDENTIALS_FORBIDDEN"):
            validate_no_live_credentials({var: "sk-live-secret"})
    validate_no_live_credentials({"BINANCE_API_KEY": "", "SIM_ACCOUNT_ID": "sim-nautilus-1"})


def test_default_leverage_and_bounds() -> None:
    cfg = load_settings({})
    assert cfg.default_leverage == Decimal("5.0")
    assert cfg.min_leverage == Decimal("5.0")
    assert cfg.max_leverage == Decimal("10.0")
    assert cfg.max_risk_pct == Decimal("0.02")


def test_private_ip_classification() -> None:
    assert is_private_ip("127.0.0.1") is True
    assert is_private_ip("192.168.2.110") is True
    assert is_private_ip("172.18.0.5") is True
    assert is_private_ip("100.64.0.10") is True
    assert is_private_ip("::1") is True
    assert is_private_ip("8.8.8.8") is False
    assert is_private_ip("1.1.1.1") is False


def test_middleware_and_role_guards(tmp_path: Path) -> None:
    app = create_app(_test_settings(tmp_path), start_feed=False)
    app.state.runner.mark_price = Decimal("50000.00")
    app.state.runner.bids = [(Decimal("49999.90"), Decimal("5.000"))]
    app.state.runner.asks = [(Decimal("50000.10"), Decimal("5.000"))]
    client = TestClient(app)

    # Public proxy headers blocked
    r = client.get("/health", headers={"CF-Connecting-IP": "1.1.1.1"})
    assert r.status_code == 403
    assert r.json()["error"] == "private_network_only"

    r2 = client.get("/health", headers={"True-Client-IP": "8.8.8.8"})
    assert r2.status_code == 403
    assert r2.json()["error"] == "private_network_only"

    r3 = client.get("/health", headers={"X-Forwarded-For": "192.168.1.2, 8.8.8.8"})
    assert r3.status_code == 403
    assert r3.json()["error"] == "private_network_only"

    # Non-chief roles blocked on write endpoints
    payload = {
        "client_order_id": "ord-role-check-1",
        "side": "BUY",
        "order_type": "MARKET",
        "quantity": "0.002",
        "stop_price": "49500",
    }
    for role in ("market_scout", "intelligence", "research_runner", ""):
        res = client.post(
            "/sim/sandbox/order",
            json=payload,
            headers={"X-Sim-Caller-Role": role, "X-Sim-Caller-Id": "bot-123"},
        )
        assert res.status_code == 403
        assert res.json()["error"] == "sim_write_denied"

    # Missing stop_price -> 400 stop_loss_required
    res_no_stop = client.post(
        "/sim/sandbox/order",
        json={
            "client_order_id": "ord-no-stop-1",
            "side": "BUY",
            "order_type": "MARKET",
            "quantity": "0.002",
        },
        headers={"X-Sim-Caller-Role": "investment_chief", "X-Sim-Caller-Id": "4cdd601e"},
    )
    assert res_no_stop.status_code == 400
    assert res_no_stop.json()["error"] == "stop_loss_required"

    # Leverage > 10 -> 400 risk_limit_exceeded
    res_high_lev = client.post(
        "/sim/sandbox/order",
        json={
            "client_order_id": "ord-lev-12",
            "side": "BUY",
            "order_type": "MARKET",
            "quantity": "0.002",
            "stop_price": "49500",
            "leverage": "12",
        },
        headers={"X-Sim-Caller-Role": "investment_chief", "X-Sim-Caller-Id": "4cdd601e"},
    )
    assert res_high_lev.status_code == 400
    assert res_high_lev.json()["error"] == "risk_limit_exceeded"


def test_pre_trade_risk_leverage_and_stop_rules(tmp_path: Path) -> None:
    cfg = _test_settings(tmp_path)
    base = dict(
        side="BUY",
        order_type="MARKET",
        quantity=Decimal("0.010"),
        ref_price=Decimal("50000"),
        stop_price=Decimal("49500"),
        reduce_only=False,
        equity=Decimal("10000"),
        available_margin=Decimal("10000"),
        current_position_side=None,
        current_position_qty=Decimal("0"),
        settings=cfg,
    )
    # Default leverage = 5x
    assert validate_pre_trade_risk(**base, leverage=None) == Decimal("5.0")
    assert validate_pre_trade_risk(**base, leverage=Decimal("10.0")) == Decimal("10.0")

    # Outside [5x, 10x]
    with pytest.raises(SimApiError) as e_low:
        validate_pre_trade_risk(**base, leverage=Decimal("4.0"))
    assert e_low.value.error == "risk_limit_exceeded"

    with pytest.raises(SimApiError) as e_high:
        validate_pre_trade_risk(**base, leverage=Decimal("10.5"))
    assert e_high.value.error == "risk_limit_exceeded"

    # Wrong-direction stop
    with pytest.raises(SimApiError) as e_dir:
        validate_pre_trade_risk(**{**base, "stop_price": Decimal("50500")}, leverage=Decimal("5.0"))
    assert e_dir.value.error == "stop_loss_required"

    # Risk > 2% equity ($200): 0.5 BTC * $500 = $250
    with pytest.raises(SimApiError) as e_risk:
        validate_pre_trade_risk(**{**base, "quantity": Decimal("0.500")}, leverage=Decimal("5.0"))
    assert e_risk.value.error == "risk_limit_exceeded"
