"""Least-connections load balancer for the remote Shopify checkout engines.

Each upstream host gets its own concurrency limit (200 by default).  Selection
is least-connections with a round-robin tie-break, so a fast endpoint keeps
receiving work while a slow one naturally sheds load.  Hosts that fail
repeatedly are parked for a cooldown instead of burning every card on a dead
dyno.

The pool is deliberately dependency-free and is safe to import from both the
single-process bot and every sharded worker.  All counters are mutated from
the event-loop thread; the class is not intended for cross-thread use.
"""

from __future__ import annotations

import asyncio
import logging
import time

logger = logging.getLogger(__name__)


class EngineEndpoint:
    """Runtime state for one Shopify checkout host."""

    __slots__ = (
        "url",
        "index",
        "limit",
        "inflight",
        "requests",
        "errors",
        "successes",
        "failures",
        "cooldown_until",
        "last_error",
        "last_success",
        "last_failure",
        "last_latency_ms",
        "latency_ewma_ms",
    )

    def __init__(self, url: str, limit: int, index: int) -> None:
        self.url = url
        self.index = index
        self.limit = max(1, int(limit))
        self.inflight = 0
        self.requests = 0
        self.errors = 0
        self.successes = 0
        # Consecutive failures since the last success.  A success resets it.
        self.failures = 0
        self.cooldown_until = 0.0
        self.last_error = ""
        self.last_success = 0.0
        self.last_failure = 0.0
        self.last_latency_ms = 0
        self.latency_ewma_ms = 0.0

    def cooldown_remaining(self, now: float | None = None) -> float:
        current = time.monotonic() if now is None else now
        return max(0.0, self.cooldown_until - current)

    @property
    def load(self) -> float:
        """Utilisation in the 0..1 range (can exceed 1 only during a race)."""
        return self.inflight / self.limit


class ShopifyEnginePool:
    """Least-connections pool with per-endpoint hard caps and passive health.

    ``per_endpoint_limit`` is the concurrency one host may serve.  The global
    ``total_limit`` is a second, aggregate ceiling; normally it equals
    ``len(endpoints) * per_endpoint_limit``.
    """

    def __init__(
        self,
        urls: list[str],
        *,
        per_endpoint_limit: int = 200,
        total_limit: int | None = None,
        failure_threshold: int = 3,
        cooldown: float = 90.0,
    ) -> None:
        unique: list[str] = []
        seen: set[str] = set()
        for url in urls:
            if url and url not in seen:
                seen.add(url)
                unique.append(url)
        if not unique:
            raise ValueError("ShopifyEnginePool needs at least one endpoint")

        self.per_endpoint_limit = max(1, int(per_endpoint_limit))
        self.total_limit = max(
            1, int(total_limit)
            if total_limit is not None
            else len(unique) * self.per_endpoint_limit,
        )
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown = max(1.0, float(cooldown))
        self.endpoints = [
            EngineEndpoint(url, self.per_endpoint_limit, index)
            for index, url in enumerate(unique)
        ]
        self._cursor = 0
        self._sems: dict[str, asyncio.Semaphore] = {}

    @property
    def urls(self) -> list[str]:
        return [endpoint.url for endpoint in self.endpoints]

    def semaphore(self, endpoint: EngineEndpoint) -> asyncio.Semaphore:
        """Return the endpoint's semaphore, created on the running loop."""
        sem = self._sems.get(endpoint.url)
        if sem is None:
            sem = asyncio.Semaphore(endpoint.limit)
            self._sems[endpoint.url] = sem
        return sem

    def pick(self) -> EngineEndpoint:
        """Choose the healthiest endpoint with the fewest requests in flight.

        Ties break in round-robin order, so a burst of idle endpoints is filled
        evenly instead of always favouring the first one.  If every endpoint is
        cooling down, the one whose cooldown expires first is probed rather
        than failing the card without sending a request.
        """
        now = time.monotonic()
        count = len(self.endpoints)
        start = self._cursor % count
        live = [
            endpoint for endpoint in self.endpoints
            if now >= endpoint.cooldown_until
        ]
        if live:
            endpoint = min(
                live,
                key=lambda ep: (ep.inflight, (ep.index - start) % count),
            )
        else:
            endpoint = min(
                self.endpoints,
                key=lambda ep: (ep.cooldown_until, ep.index),
            )
        self._cursor = (endpoint.index + 1) % count
        endpoint.requests += 1
        return endpoint

    def note_success(self, endpoint: EngineEndpoint,
                     latency_ms: int | None = None) -> None:
        now = time.monotonic()
        endpoint.failures = 0
        endpoint.cooldown_until = 0.0
        endpoint.successes += 1
        endpoint.last_success = now
        if latency_ms is not None:
            latency = max(0, int(latency_ms))
            endpoint.last_latency_ms = latency
            if endpoint.latency_ewma_ms <= 0:
                endpoint.latency_ewma_ms = float(latency)
            else:
                endpoint.latency_ewma_ms = (
                    endpoint.latency_ewma_ms * 0.8 + latency * 0.2
                )

    def note_failure(self, endpoint: EngineEndpoint, reason: str) -> bool:
        """Record a failed request.  Returns True when the host was parked."""
        now = time.monotonic()
        endpoint.failures += 1
        endpoint.errors += 1
        endpoint.last_error = str(reason)[:160]
        endpoint.last_failure = now
        if endpoint.failures < self.failure_threshold:
            return False
        endpoint.cooldown_until = now + self.cooldown
        logger.warning(
            "Engine %s parked for %.0fs after %d consecutive failures: %s",
            endpoint.url, self.cooldown, endpoint.failures, endpoint.last_error,
        )
        return True

    def snapshot(self) -> list[dict]:
        now = time.monotonic()
        rows = []
        for endpoint in self.endpoints:
            rows.append({
                "url": endpoint.url,
                "limit": endpoint.limit,
                "inflight": endpoint.inflight,
                "load": round(endpoint.load, 3),
                "requests": endpoint.requests,
                "errors": endpoint.errors,
                "successes": endpoint.successes,
                "failures": endpoint.failures,
                "cooldown": round(endpoint.cooldown_remaining(now), 1),
                "latency_ms": round(endpoint.latency_ewma_ms, 1),
                "last_error": endpoint.last_error,
            })
        return rows

    def summary(self) -> dict:
        now = time.monotonic()
        return {
            "endpoints": len(self.endpoints),
            "per_endpoint_limit": self.per_endpoint_limit,
            "total_limit": self.total_limit,
            "inflight": sum(ep.inflight for ep in self.endpoints),
            "requests": sum(ep.requests for ep in self.endpoints),
            "errors": sum(ep.errors for ep in self.endpoints),
            "cooling": sum(
                1 for ep in self.endpoints if now < ep.cooldown_until
            ),
        }
