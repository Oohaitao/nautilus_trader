"""Configuration and live-credential safety guards for the Nautilus sim service."""
from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Mapping

FORBIDDEN_LIVE_ENV_VARS: tuple[str, ...] = (
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "BINANCE_FUTURES_API_KEY",
    "BINANCE_FUTURES_API_SECRET",
    "OKX_API_KEY",
    "HYPERLIQUID_PRIVATE_KEY",
)

SIM_GBRAIN_SCOPE: dict[str, str] = {
    "subject_id": "sim-nautilus-account-1",
    "account_id": "sim-nautilus-account-1",
    "domain": "account_private",
    "visibility": "private",
    "source_id": "default",
    "entity": "sim-nautilus-account-1",
}


def validate_no_live_credentials(env: Mapping[str, str] | None = None) -> None:
    """Fail fast if any live exchange credential is present in the environment."""
    source = os.environ if env is None else env
    found = [name for name in FORBIDDEN_LIVE_ENV_VARS if (source.get(name) or "").strip()]
    if found:
        raise RuntimeError(f"SIM_LIVE_CREDENTIALS_FORBIDDEN: {', '.join(found)}")


@dataclass(frozen=True)
class SimSettings:
    account_id: str
    initial_usdt: Decimal
    default_leverage: Decimal
    min_leverage: Decimal
    max_leverage: Decimal
    max_risk_pct: Decimal
    maker_fee: Decimal
    taker_fee: Decimal
    symbol: str
    data_dir: Path
    port: int
    redis_url: str
    gbrain_internal_url: str
    gbrain_sim_entity: str
    gbrain_sim_account_id: str
    gbrain_sim_subject_id: str
    clickhouse_host: str
    clickhouse_port: int
    clickhouse_user: str
    clickhouse_password: str
    clickhouse_database: str
    clickhouse_secure: bool

    @property
    def catalog_dir(self) -> Path:
        return self.data_dir / "catalog"

    @property
    def ledger_path(self) -> Path:
        return self.data_dir / "ledger" / "sim_ledger.sqlite"

    @property
    def logs_dir(self) -> Path:
        return self.data_dir / "logs"

    @property
    def gbrain_scope(self) -> dict[str, str]:
        return {
            "subject_id": self.gbrain_sim_subject_id,
            "account_id": self.gbrain_sim_account_id,
            "domain": "account_private",
            "visibility": "private",
            "source_id": "default",
            "entity": self.gbrain_sim_entity,
        }


def load_settings(env: Mapping[str, str] | None = None) -> SimSettings:
    source = os.environ if env is None else env
    validate_no_live_credentials(source)

    default_lev = Decimal(source.get("SIM_DEFAULT_LEVERAGE", "5.0"))
    min_lev = Decimal(source.get("SIM_MIN_LEVERAGE", "5.0"))
    max_lev = Decimal(source.get("SIM_MAX_LEVERAGE", "10.0"))
    if not (Decimal("1") <= min_lev <= default_lev <= max_lev <= Decimal("10")):
        raise ValueError("Invalid leverage bounds: require 1 <= min <= default <= max <= 10")

    return SimSettings(
        account_id=source.get("SIM_ACCOUNT_ID", "sim-nautilus-1").strip() or "sim-nautilus-1",
        initial_usdt=Decimal(source.get("SIM_INITIAL_USDT", "10000")),
        default_leverage=default_lev,
        min_leverage=min_lev,
        max_leverage=max_lev,
        max_risk_pct=Decimal(source.get("SIM_MAX_RISK_PCT", "0.02")),
        maker_fee=Decimal(source.get("SIM_MAKER_FEE", "0.0002")),
        taker_fee=Decimal(source.get("SIM_TAKER_FEE", "0.0005")),
        symbol=source.get("SIM_SYMBOL", "BTCUSDT-PERP.BINANCE").strip().upper(),
        data_dir=Path(source.get("SIM_DATA_DIR", "/data")),
        port=int(source.get("SIM_PORT", "30090")),
        redis_url=source.get("REDIS_URL", "redis://nautilus-redis:6379/0"),
        gbrain_internal_url=source.get("GBRAIN_INTERNAL_URL", "http://host.docker.internal:30083").rstrip("/"),
        gbrain_sim_entity=source.get("GBRAIN_SIM_ENTITY", "sim-nautilus-account-1").strip(),
        gbrain_sim_account_id=source.get("GBRAIN_SIM_ACCOUNT_ID", "sim-nautilus-account-1").strip(),
        gbrain_sim_subject_id=source.get("GBRAIN_SIM_SUBJECT_ID", "sim-nautilus-account-1").strip(),
        clickhouse_host=source.get("CLICKHOUSE_HOST", "192.168.2.110").strip(),
        clickhouse_port=int(source.get("CLICKHOUSE_PORT", "18123")),
        clickhouse_user=source.get("CLICKHOUSE_USER", "default"),
        clickhouse_password=source.get("CLICKHOUSE_PASSWORD", ""),
        clickhouse_database=source.get("CLICKHOUSE_DATABASE", "alpha_market").strip(),
        clickhouse_secure=source.get("CLICKHOUSE_SECURE", "false").strip().lower() == "true",
    )


def build_btcusdt_perp_instrument(
    *,
    leverage: Decimal = Decimal("5.0"),
    maker_fee: Decimal = Decimal("0.0002"),
    taker_fee: Decimal = Decimal("0.0005"),
    ts_event: int = 0,
    ts_init: int = 0,
):
    """Build exact Binance USD-M BTCUSDT-PERP.BINANCE CryptoPerpetual for Nautilus v2."""
    from nautilus_trader.model import (
        CryptoPerpetual,
        Currency,
        InstrumentId,
        Price,
        Quantity,
        Symbol,
    )

    _ = (maker_fee, taker_fee)  # Applied via MakerTakerFeeModel in Nautilus v2
    margin_init = (Decimal("1") / leverage).quantize(Decimal("0.0001"))
    margin_maint = (margin_init / Decimal("2")).quantize(Decimal("0.0001"))

    return CryptoPerpetual(
        instrument_id=InstrumentId.from_str("BTCUSDT-PERP.BINANCE"),
        raw_symbol=Symbol("BTCUSDT"),
        base_currency=Currency.from_str("BTC"),
        quote_currency=Currency.from_str("USDT"),
        settlement_currency=Currency.from_str("USDT"),
        is_inverse=False,
        price_precision=2,
        size_precision=3,
        price_increment=Price.from_str("0.10"),
        size_increment=Quantity.from_str("0.001"),
        max_quantity=Quantity.from_str("1000.000"),
        min_quantity=Quantity.from_str("0.001"),
        max_notional=None,
        min_notional=None,
        max_price=Price.from_str("4529764.00"),
        min_price=Price.from_str("556.80"),
        margin_init=margin_init,
        margin_maint=margin_maint,
        ts_event=ts_event,
        ts_init=ts_init,
    )
