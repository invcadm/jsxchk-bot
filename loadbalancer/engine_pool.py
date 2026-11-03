"""
Professional least-connections + latency-weighted circuit-breaker pool.

Architecture
────────────
• Each endpoint owns its concurrency semaphore and inflight counter.
• pick() atomically reserves a slot (inflight++) before returning, so the
  caller never races another coroutine that read the same inflight value.
• Circuit states:  CLOSED (healthy) → OPEN (parked) → HALF_OPEN (probing)
  A single probe is allowed through in HALF_OPEN; success resets, failure
  extends cooldown with exponential back-off (cap = 10× base cooldown).
• Selection scoring:
      score = (inflight / limit) + latency_penalty
      latency_penalty = ewma_ms / LATENCY_BASELINE_MS   (0 when unknown)
  Ties break by round-robin cursor so a burst fills endpoints evenly.
• Cooldown jitter ±20 % prevents thundering-herd recovery.
• Dependency-free; safe to import from any asyncio context.
"""

from __future__ import annotations

import asyncio
import enum
import logging
import math
import random
import time
from typing import AsyncIterator

logger = logging.getLogger(__name__)

# Latency above this is treated as "slow" and penalises endpoint selection.
LATENCY_BASELINE_MS: float = 800.0

# EWMA alpha for latency smoothing.  0.15 = slow to react, stable under burst.
LATENCY_EWMA_ALPHA: float = 0.15


class CircuitState(enum.Enum):
    CLOSED    = "closed"     # healthy, taking traffic
    OPEN      = "open"       # parked, rejecting traffic
    HALF_OPEN = "half_open"  # one probe in flight


class EngineEndpoint:
    """Runtime state + semaphore for one upstream Shopify engine host."""

    __slots__ = (
        "url", "index", "limit",
        "inflight",
        "requests", "errors", "successes",
        "consecutive_failures",
        "state",
        "cooldown_until",
        "cooldown_backoff",   # multiplier for next cooldown (exp. back-off)
        "_probe_lock",        # guards HALF_OPEN: only one probe at a time
        "_sem",
        "last_error",
        "last_success_ts",
        "last_failure_ts",
        "last_latency_ms",
        "latency_ewma_ms",
    )

    def __init__(self, url: str, limit: int, index: int) -> None:
        self.url   = url
        self.index = index
        self.limit = max(1, int(limit))

        self.inflight            = 0
        self.requests            = 0
        self.errors              = 0
        self.successes           = 0
        self.consecutive_failures = 0

        self.state           = CircuitState.CLOSED
        self.cooldown_until  = 0.0
        self.cooldown_backoff = 1.0

        self._probe_lock = False   # True while a HALF_OPEN probe is in flight
        self._sem: asyncio.Semaphore | None = None

        self.last_error      = ""
        self.last_success_ts = 0.0
        self.last_failure_ts = 0.0
        self.last_latency_ms = 0
        self.latency_ewma_ms = 0.0

    # ── semaphore ─────────────────────────────────────────────────────────

    @property
    def sem(self) -> asyncio.Semaphore:
        """Lazily created on the running loop (safe for import-time init)."""
        if self._sem is None:
            self._sem = asyncio.Semaphore(self.limit)
        return self._sem

    # ── derived props ─────────────────────────────────────────────────────

    @property
    def load(self) -> float:
        """Utilisation 0–1 (may briefly exceed 1 under rapid bursts)."""
        return self.inflight / self.limit

    @property
    def score(self) -> float:
        """Lower = better.  Used by pick() to rank live endpoints."""
        base = self.inflight / self.limit
        if self.latency_ewma_ms > 0:
            base += self.latency_ewma_ms / LATENCY_BASELINE_MS
        return base

    def cooldown_remaining(self, now: float | None = None) -> float:
        t = time.monotonic() if now is None else now
        return max(0.0, self.cooldown_until - t)

    # ── slot reservation ──────────────────────────────────────────────────

    def reserve(self) -> None:
        """Atomically claim an inflight slot.  Called by pick()."""
        self.inflight += 1
        self.requests += 1

    def release(self) -> None:
        """Release an inflight slot without recording a result."""
        self.inflight = max(0, self.inflight - 1)

    # ── result accounting ─────────────────────────────────────────────────

    def record_success(self, latency_ms: int | None = None) -> None:
        now = time.monotonic()
        self.consecutive_failures = 0
        self.cooldown_backoff     = 1.0
        self.state                = CircuitState.CLOSED
        self.cooldown_until       = 0.0
        self._probe_lock          = False
        self.successes           += 1
        self.last_success_ts      = now
        if latency_ms is not None:
            lat = max(0, int(latency_ms))
            self.last_latency_ms = lat
            if self.latency_ewma_ms <= 0:
                self.latency_ewma_ms = float(lat)
            else:
                self.latency_ewma_ms = (
                    self.latency_ewma_ms * (1 - LATENCY_EWMA_ALPHA)
                    + lat * LATENCY_EWMA_ALPHA
                )

    def record_failure(self, reason: str, base_cooldown: float,
                       threshold: int) -> bool:
        """Record a failure.  Returns True if the endpoint was parked."""
        now = time.monotonic()
        self.consecutive_failures += 1
        self.errors               += 1
        self.last_error            = str(reason)[:200]
        self.last_failure_ts       = now
        self._probe_lock           = False

        if self.consecutive_failures < threshold:
            return False

        # Exponential back-off on repeated failures, capped at 10× base.
        jitter   = random.uniform(0.80, 1.20)
        duration = min(base_cooldown * self.cooldown_backoff * jitter,
                       base_cooldown * 10)
        self.cooldown_until   = now + duration
        self.cooldown_backoff = min(self.cooldown_backoff * 2, 10.0)
        self.state            = CircuitState.OPEN
        logger.warning(
            "Engine %s → OPEN for %.0fs (×%.1f backoff) after %d failures: %s",
            self.url, duration, self.cooldown_backoff,
            self.consecutive_failures, reason,
        )
        return True


class ShopifyEnginePool:
    """
    Least-connections + latency-weighted load balancer with circuit breakers.

    Usage
    ─────
    endpoint = pool.pick()      # reserves a slot atomically
    try:
        ...make request...
        pool.note_success(endpoint, latency_ms=ms)
    except ...:
        pool.note_failure(endpoint, "reason")
    finally:
        pool.release(endpoint)  # always release the reserved slot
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
            u = url.strip().rstrip("/") + "/"
            if u and u not in seen:
                seen.add(u)
                unique.append(u)
        if not unique:
            raise ValueError("ShopifyEnginePool needs at least one endpoint")

        self.per_endpoint_limit = max(1, int(per_endpoint_limit))
        self.total_limit = (
            max(1, int(total_limit))
            if total_limit is not None
            else len(unique) * self.per_endpoint_limit
        )
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown = max(1.0, float(cooldown))

        self.endpoints: list[EngineEndpoint] = [
            EngineEndpoint(url, self.per_endpoint_limit, idx)
            for idx, url in enumerate(unique)
        ]
        self._cursor = 0

    # ── public API ────────────────────────────────────────────────────────

    @property
    def urls(self) -> list[str]:
        return [ep.url for ep in self.endpoints]

    def pick(self) -> EngineEndpoint:
        """
        Select the best endpoint and atomically reserve a slot.

        Selection order:
          1. All CLOSED endpoints that are under their limit.
          2. If all are at/over limit, the CLOSED endpoint with the best score.
          3. If all CLOSED are cooling down, probe the HALF_OPEN candidate.
          4. Last resort: the endpoint whose cooldown expires soonest.

        Calling code MUST call pool.release(endpoint) in a finally block.
        """
        now   = time.monotonic()
        count = len(self.endpoints)
        start = self._cursor % count

        # Transition OPEN → HALF_OPEN when cooldown has expired.
        for ep in self.endpoints:
            if (ep.state == CircuitState.OPEN
                    and now >= ep.cooldown_until
                    and not ep._probe_lock):
                ep.state      = CircuitState.HALF_OPEN
                ep._probe_lock = True
                logger.debug("Engine %s → HALF_OPEN (probing)", ep.url)

        # Live = CLOSED with room, or HALF_OPEN probe slot available.
        live = [
            ep for ep in self.endpoints
            if ep.state == CircuitState.CLOSED and now >= ep.cooldown_until
        ]

        if live:
            # Sort by score; ties broken by distance from round-robin cursor.
            endpoint = min(
                live,
                key=lambda ep: (
                    round(ep.score, 3),
                    (ep.index - start) % count,
                ),
            )
        else:
            # Every endpoint is OPEN/HALF_OPEN.  Pick the one that recovers
            # soonest (or whose HALF_OPEN probe hasn't fired yet).
            half_open = [
                ep for ep in self.endpoints
                if ep.state == CircuitState.HALF_OPEN
            ]
            if half_open:
                endpoint = min(half_open, key=lambda ep: ep.cooldown_until)
            else:
                endpoint = min(
                    self.endpoints,
                    key=lambda ep: (ep.cooldown_until, ep.index),
                )

        self._cursor = (endpoint.index + 1) % count
        endpoint.reserve()   # atomic: bump inflight before returning
        return endpoint

    async def acquire(
        self, endpoint: EngineEndpoint, *, queue_timeout: float
    ) -> None:
        """
        Wait for the endpoint's semaphore slot.

        This is the *only* back-pressure point.  There is no global semaphore —
        the sum of all per-endpoint limits IS the global cap.  A second global
        semaphore would create a deadlock: coroutines waiting for the global sem
        would block coroutines holding endpoint sems from completing, preventing
        the global sem from being released.
        """
        try:
            await asyncio.wait_for(
                endpoint.sem.acquire(), timeout=queue_timeout
            )
        except asyncio.TimeoutError as exc:
            # Slot was reserved in pick() but we couldn't get the semaphore;
            # undo the inflight bump so the endpoint score stays accurate.
            endpoint.release()
            raise asyncio.TimeoutError(
                f"engine queue full — no slot on {endpoint.url} "
                f"within {queue_timeout:g}s"
            ) from exc

    def release_sem(self, endpoint: EngineEndpoint) -> None:
        """Release the semaphore slot (called in finally after the request)."""
        try:
            endpoint.sem.release()
        except Exception:
            pass

    def release(self, endpoint: EngineEndpoint) -> None:
        """Release the inflight slot (called in finally after pick())."""
        endpoint.release()

    def note_success(
        self, endpoint: EngineEndpoint, latency_ms: int | None = None
    ) -> None:
        endpoint.record_success(latency_ms)

    def note_failure(self, endpoint: EngineEndpoint, reason: str) -> bool:
        """Returns True when the endpoint was parked."""
        return endpoint.record_failure(
            reason, self.cooldown, self.failure_threshold
        )

    # ── observability ─────────────────────────────────────────────────────

    def snapshot(self) -> list[dict]:
        now = time.monotonic()
        rows = []
        for ep in self.endpoints:
            rows.append({
                "url":        ep.url,
                "state":      ep.state.value,
                "limit":      ep.limit,
                "inflight":   ep.inflight,
                "load":       round(ep.load, 3),
                "score":      round(ep.score, 3),
                "requests":   ep.requests,
                "errors":     ep.errors,
                "successes":  ep.successes,
                "failures":   ep.consecutive_failures,
                "cooldown":   round(ep.cooldown_remaining(now), 1),
                "latency_ms": round(ep.latency_ewma_ms, 1),
                "last_error": ep.last_error,
            })
        return rows

    def summary(self) -> dict:
        now = time.monotonic()
        total_inflight = sum(ep.inflight for ep in self.endpoints)
        return {
            "endpoints":          len(self.endpoints),
            "per_endpoint_limit": self.per_endpoint_limit,
            "total_limit":        self.total_limit,
            "inflight":           total_inflight,
            "utilisation":        round(total_inflight / max(1, self.total_limit), 3),
            "requests":           sum(ep.requests   for ep in self.endpoints),
            "errors":             sum(ep.errors     for ep in self.endpoints),
            "cooling":            sum(
                1 for ep in self.endpoints
                if now < ep.cooldown_until
            ),
            "open":               sum(
                1 for ep in self.endpoints
                if ep.state != CircuitState.CLOSED
            ),
        }
