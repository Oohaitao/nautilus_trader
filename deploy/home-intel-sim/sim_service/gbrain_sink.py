"""Isolated GBrain :30083 sink for simulation-only trade reviews."""
from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import httpx

from sim_service.config import SIM_GBRAIN_SCOPE

logger = logging.getLogger("sim_service.gbrain_sink")

COUNTEREXAMPLE_BUCKETS = frozenset({"direction_wrong", "cost_drag", "stop_too_tight"})


def assert_sim_scope(scope: dict[str, str]) -> dict[str, str]:
    """Fail closed if a caller ever attempts to write outside the isolated sim domain."""
    entity = str(scope.get("entity") or "").strip().lower()
    account_id = str(scope.get("account_id") or "").strip().lower()
    subject_id = str(scope.get("subject_id") or "").strip().lower()
    domain = str(scope.get("domain") or "").strip()
    visibility = str(scope.get("visibility") or "").strip()
    source_id = str(scope.get("source_id") or "").strip()

    if domain != "account_private" or visibility != "private" or source_id != "default":
        raise ValueError("GBRAIN_SIM_SCOPE_VIOLATION: require account_private/private/default")
    for val in (entity, account_id, subject_id):
        if "alpha-adaptive-account" in val or "shared" in val:
            raise ValueError(f"GBRAIN_SIM_SCOPE_VIOLATION: forbidden target {val}")
    if not entity.startswith("sim-") or not account_id.startswith("sim-"):
        raise ValueError("GBRAIN_SIM_SCOPE_VIOLATION: entity and account_id must use sim-* prefix")
    return dict(scope)


def is_counterexample_trade(trade: dict[str, Any]) -> bool:
    net_pnl = Decimal(str(trade.get("net_pnl_usdt", "0")))
    close_reason = str(trade.get("close_reason") or "")
    bucket = str(trade.get("attribution_bucket") or "")
    if close_reason == "stop_loss" and net_pnl < Decimal("0"):
        return True
    if bucket in COUNTEREXAMPLE_BUCKETS:
        return True
    return False


def format_trade_review_en(trade: dict[str, Any]) -> str:
    """Concise pure-English structured trade review for GBrain storage."""
    lines = [
        f"SIM_TRADE_REVIEW id={trade['trade_id']} symbol={trade['symbol']} side={trade['side']} leverage={trade['leverage']}x",
        f"entry_expected={trade['expected_price']} entry_fill={trade['avg_fill_price']} exit={trade['exit_price']} qty={trade['quantity']}",
        f"costs: slippage_bps={trade['slippage_bps']} commission_usdt={trade['commission_usdt']} funding_usdt={trade['funding_usdt']}",
        f"pnl: gross_usdt={trade['gross_pnl_usdt']} net_usdt={trade['net_pnl_usdt']} mae_pct={trade['mae_pct']} mfe_pct={trade['mfe_pct']}",
        f"outcome: close_reason={trade['close_reason']} attribution={trade['attribution_bucket']}",
    ]
    if trade.get("thesis_ref"):
        lines.append(f"thesis_ref={trade['thesis_ref']}")
    return "\n".join(lines)


class GBrainSimSink:
    """Non-blocking GBrain direct HTTP client strictly pinned to sim-nautilus-1."""

    def __init__(
        self,
        base_url: str,
        *,
        scope: dict[str, str] | None = None,
        timeout_sec: float = 5.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.scope = assert_sim_scope(dict(SIM_GBRAIN_SCOPE if scope is None else scope))
        self.timeout_sec = timeout_sec
        self._client = client

    def _headers(self) -> dict[str, str]:
        return {
            "Content-Type": "application/json",
            "X-Gbrain-Internal-Caller": "nautilus-sim",
        }

    def _post(self, path: str, payload: dict[str, Any]) -> httpx.Response:
        url = f"{self.base_url}{path}"
        if self._client is not None:
            return self._client.post(url, json=payload, headers=self._headers(), timeout=self.timeout_sec)
        with httpx.Client(timeout=self.timeout_sec) as client:
            return client.post(url, json=payload, headers=self._headers())

    def _get(self, path: str) -> httpx.Response:
        url = f"{self.base_url}{path}"
        if self._client is not None:
            return self._client.get(url, headers=self._headers(), timeout=self.timeout_sec)
        with httpx.Client(timeout=self.timeout_sec) as client:
            return client.get(url, headers=self._headers())

    def check_health(self) -> dict[str, Any]:
        try:
            resp = self._get("/internal/v1/health")
            if resp.status_code == 200:
                data = resp.json()
                return {
                    "ok": bool(data.get("ok", True)),
                    "status": data.get("status", "ok"),
                    "version": data.get("version"),
                }
            return {"ok": False, "status": f"http_{resp.status_code}"}
        except Exception as exc:
            return {"ok": False, "status": "unreachable", "error": type(exc).__name__}

    def write_trade_review(self, trade: dict[str, Any]) -> dict[str, Any]:
        """Persist a closed simulated trade review to sim-nautilus-1; never raises."""
        scope = assert_sim_scope(self.scope)
        trade_id = str(trade["trade_id"])
        counterexample = is_counterexample_trade(trade)
        request_id = str(uuid5(NAMESPACE_URL, f"nautilus-sim:trade:{trade_id}"))
        payload = {
            "scope": scope,
            "request_id": request_id,
            "reconcile": False,
            "entity": scope["entity"],
            "fact": format_trade_review_en(trade),
            "provenance": f"nautilus-sim/trade/{trade_id}",
            "memory_category": "experience",
            "trigger_cue": f"{trade['symbol']} {trade['attribution_bucket']} {trade['close_reason']}",
            "is_counterexample": counterexample,
        }
        try:
            resp = self._post("/internal/v1/memories/write", payload)
            if resp.status_code != 200:
                logger.warning("GBrain write failed trade=%s status=%s", trade_id, resp.status_code)
                return {"status": "pending", "fact_id": None, "error": f"http_{resp.status_code}"}
            data = resp.json()
            fact_id = str(data.get("fact_id") or data.get("id") or "")
            if not fact_id:
                return {"status": "pending", "fact_id": None, "error": "missing_fact_id"}

            utility_status = None
            thesis_fact_id = trade.get("thesis_fact_id")
            if counterexample and thesis_fact_id is not None and str(thesis_fact_id).isdigit():
                utility_status = self.report_thesis_refuted(int(str(thesis_fact_id)), trade_id)

            return {
                "status": "synced",
                "fact_id": fact_id,
                "request_id": request_id,
                "is_counterexample": counterexample,
                "utility_status": utility_status,
            }
        except Exception as exc:
            logger.warning("GBrain unreachable trade=%s err=%s", trade_id, type(exc).__name__)
            return {"status": "pending", "fact_id": None, "error": type(exc).__name__}

    def report_thesis_refuted(self, thesis_fact_id: int, trade_id: str) -> str:
        scope = assert_sim_scope(self.scope)
        payload = {
            "scope": scope,
            "events": [
                {
                    "fact_id": int(thesis_fact_id),
                    "event_type": "refuted",
                    "task_id": f"sim-trade-{trade_id}",
                }
            ],
        }
        try:
            resp = self._post("/internal/v1/memories/utility/report", payload)
            return "reported" if resp.status_code == 200 else f"http_{resp.status_code}"
        except Exception as exc:
            logger.warning("GBrain utility report failed trade=%s err=%s", trade_id, type(exc).__name__)
            return "pending"
