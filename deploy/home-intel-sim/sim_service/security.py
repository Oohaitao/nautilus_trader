"""Private-network middleware and caller-role write guards."""
from __future__ import annotations

import ipaddress
import re
from typing import Callable

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

CALLER_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{3,64}$")
CGNAT_NETWORK = ipaddress.ip_network("100.64.0.0/10")
FORBIDDEN_PROXY_HEADERS = ("cf-connecting-ip", "true-client-ip")


class SimApiError(Exception):
    """Domain error serialized cleanly with a concise English error code."""

    def __init__(self, status_code: int, error: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error = error
        self.message = message


def is_private_ip(raw: str) -> bool:
    candidate = raw.strip()
    if not candidate:
        return False
    if candidate.startswith("[") and "]" in candidate:
        candidate = candidate[1 : candidate.index("]")]
    if "%" in candidate:
        candidate = candidate.split("%", 1)[0]
    try:
        addr = ipaddress.ip_address(candidate)
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    if addr.is_loopback or addr.is_private or addr.is_link_local:
        return True
    if isinstance(addr, ipaddress.IPv4Address) and addr in CGNAT_NETWORK:
        return True
    return False


def check_private_request(
    client_host: str | None,
    headers: dict[str, str],
) -> tuple[bool, str]:
    lowered = {k.lower(): v for k, v in headers.items()}
    for hdr in FORBIDDEN_PROXY_HEADERS:
        if lowered.get(hdr, "").strip():
            return False, f"Forbidden public proxy header: {hdr}"

    xff = lowered.get("x-forwarded-for", "").strip()
    if xff:
        for hop in xff.split(","):
            hop_ip = hop.strip()
            if not hop_ip or not is_private_ip(hop_ip):
                return False, "Public hop detected in X-Forwarded-For"

    if client_host and client_host not in ("testclient",):
        if not is_private_ip(client_host):
            return False, "Client address is outside private networks"

    return True, ""


class PrivateNetworkGuardMiddleware(BaseHTTPMiddleware):
    """Rejects requests carrying public proxy headers or originating from public IPs."""

    async def dispatch(self, request: Request, call_next: Callable):
        client_host = request.client.host if request.client else None
        allowed, reason = check_private_request(client_host, dict(request.headers))
        if not allowed:
            return JSONResponse(
                status_code=403,
                content={
                    "error": "private_network_only",
                    "message": reason or "Private network access only.",
                },
            )
        return await call_next(request)


async def require_investment_chief(request: Request) -> str:
    """Only `investment_chief` with a valid caller ID may mutate sandbox orders."""
    role = (request.headers.get("x-sim-caller-role") or "").strip()
    caller_id = (request.headers.get("x-sim-caller-id") or "").strip()
    if role != "investment_chief" or not CALLER_ID_RE.match(caller_id):
        raise SimApiError(
            status_code=403,
            error="sim_write_denied",
            message="Write access requires X-Sim-Caller-Role: investment_chief and a valid X-Sim-Caller-Id.",
        )
    return caller_id
