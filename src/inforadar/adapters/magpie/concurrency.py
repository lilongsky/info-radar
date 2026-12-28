"""Magpie transient error classification, Retry-After backoff, TLS helper, and pooled HTTP clients."""

from __future__ import annotations

import email.utils
import os
import random
import ssl
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from urllib.parse import urlsplit

import httpx

TRANSIENT_HTTP_STATUS_CODES: frozenset[int] = frozenset({429, 502, 503, 504})
NON_RETRYABLE_HTTP_STATUS_CODES: frozenset[int] = frozenset({400, 401, 403})
MAX_RETRY_AFTER_S: float = 30.0
POOL_MAX_CONNECTIONS: int = 32
POOL_MAX_KEEPALIVE_CONNECTIONS: int = 16


class MagpieTransientError(RuntimeError):
    """Raised on retryable gateway errors (429, 5xx, timeout, transport, empty content)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after_s = retry_after_s


def build_outbound_ssl_context(
    url: str,
    *,
    ca_file: str | Path | None = None,
    ca_hosts: Sequence[str] | None = None,
) -> ssl.SSLContext | None:
    """Create custom SSLContext when host matches OUTBOUND_CA_HOSTS and CA file exists."""
    host = (urlsplit(url).hostname or "").strip().lower()
    if not host:
        return None
    if ca_hosts is None:
        raw_hosts = os.environ.get(
            "OUTBOUND_CA_HOSTS", "api.bilibili.com,api.coolapk.com,api.xiaoheihe.cn"
        )
        hosts = {h.strip().lower() for h in raw_hosts.split(",") if h.strip()}
    else:
        hosts = {h.strip().lower() for h in ca_hosts if h.strip()}
    if host not in hosts:
        return None
    resolved_ca = Path(ca_file) if ca_file else Path(os.environ.get("OUTBOUND_CA_FILE", ""))
    if not str(resolved_ca) or not resolved_ca.is_file():
        return None
    ctx = ssl.create_default_context()
    ctx.load_verify_locations(cafile=str(resolved_ca))
    return ctx


def parse_retry_after(header_value: str | None) -> float | None:
    """Parse an HTTP Retry-After header into bounded seconds [0, MAX_RETRY_AFTER_S]."""
    if not header_value or not header_value.strip():
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
    except ValueError:
        try:
            dt = email.utils.parsedate_to_datetime(raw)
            seconds = dt.timestamp() - time.time()
        except (TypeError, ValueError):
            return None
    if seconds < 0.0:
        return 0.0
    return min(MAX_RETRY_AFTER_S, seconds)


def compute_backoff_s(
    attempt: int,
    *,
    retry_after_s: float | None = None,
    base_s: float = 0.5,
    max_s: float = 16.0,
    jitter_fn: Callable[[float, float], float] | None = None,
) -> float:
    """Compute bounded retry delay respecting Retry-After or exponential backoff + jitter."""
    if retry_after_s is not None:
        return min(MAX_RETRY_AFTER_S, max(0.0, retry_after_s))
    exp = min(max_s, base_s * (2 ** max(0, attempt)))
    rand_u = jitter_fn if jitter_fn is not None else random.uniform
    jitter = rand_u(0.0, exp * 0.25) if exp > 0.0 else 0.0
    return min(MAX_RETRY_AFTER_S, exp + jitter)


def build_pooled_http_client(
    *,
    timeout: float,
    verify: ssl.SSLContext | bool = True,
) -> httpx.Client:
    """Build a persistent keep-alive httpx.Client for bounded Magpie concurrency."""
    return httpx.Client(
        timeout=timeout,
        trust_env=False,
        verify=verify,
        limits=httpx.Limits(
            max_connections=POOL_MAX_CONNECTIONS,
            max_keepalive_connections=POOL_MAX_KEEPALIVE_CONNECTIONS,
        ),
    )
